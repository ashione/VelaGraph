"""Exercise the graph consumer against the disposable source's real log."""
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import uuid


def check(actual, expected, label):
    if actual != expected:
        raise ValueError(f"{label}: expected {expected}, got {actual}")


def projection_handoff(run, work, prefix, data, source, decode):
    # A fresh fixture/source incarnation owns this binlog filename sequence.
    incarnation = list(uuid.uuid4().bytes)

    def offset(coord):
        name, pos = coord
        match = re.fullmatch(r"probe-bin\.([0-9]{6})", name)
        if not match or not 4 <= pos < 2**32:
            raise ValueError(f"unsupported fixture coordinate: {coord}")
        return (int(match[1]) << 32) | pos

    def coordinate(value):
        return (f"probe-bin.{value >> 32:06}", value & 0xffffffff)

    def request(op, *, directory=work, reject=None, **fields):
        return run("projection", dict(source=incarnation, op=op, **fields),
                   exit_code=1 if reject else 0, directory=directory, expected_error=reject)

    cut = source["snapshot_cut"]
    def build(directory):
        request("build", directory=directory, opening=offset(cut), closing=offset(source["closing_cut"]),
                count=source["snapshot_count"], rows=source["frozen"])
        shutil.copytree(directory / "projection-checkpoint", directory / "projection-replica")

    build(work)

    def read(target, lineage):
        return json.loads(request("read", target=offset(target), lineage=lineage))

    initial = read(cut, None)
    lineage = initial["lineage"]

    def verify(state, expected_cut, sql_rows):
        check(state["ready"], True, "projection admission")
        check(coordinate(state["applied"]), expected_cut, "published projection cursor")
        check(state["lineage"], lineage, "physical projection identity")
        check(state["rows"], [list(row) for row in sql_rows], "projection vs pinned SQL rows")

    verify(initial, cut, source["frozen"])

    def apply(event, expected=lineage, reject=None):
        request("apply", previous=offset(event["cut"]), end=offset(event["end"]), rows=event["rows"],
                lineage=expected, reject=reject)

    def advance(archive, target):
        # Each invocation reopens the replica. Seek the binlog from the actual
        # durable cursor reported by the serving API when admission is pending.
        pending = read(target, lineage)
        check(pending["ready"], False, "unapplied source commit")
        previous = coordinate(pending["applied"])
        event = decode(prefix, archive, previous, target)
        apply(event)
        return event

    end = source["writer_commit"]
    # Same source, mapping, rows and cut, but a separately built physical database.
    with tempfile.TemporaryDirectory(dir=work) as directory:
        other = Path(directory)
        build(other)
        foreign = json.loads(request("read", directory=other, target=offset(cut)))["lineage"]
        if lineage == foreign:
            raise ValueError("independent projection builds share a physical identity")
        mismatch = "projection checkpoint lineage differs"
        request("read", target=offset(end), lineage=foreign, reject=mismatch)
        apply(decode(prefix, data, cut, end), foreign, reject=mismatch)
        check(read(cut, lineage), initial, "foreign pending read and delivery")

    advance(data, end)
    first = read(end, lineage)
    verify(first, end, source["fresh"])
    check(first["version"], initial["version"] + 1, "one complete first transaction")

    rotated = source["rotated_commit"]
    with tempfile.TemporaryDirectory(dir=work) as directory:
        archive = Path(directory)
        shutil.copyfile(data / end[0], archive / end[0])
        try:
            advance(archive, rotated)
        except subprocess.CalledProcessError as error:
            check(error.cmd[-1], archive / rotated[0], "missing required projection binlog")
        else:
            raise ValueError("projection advanced across a missing binlog")
        check(read(end, lineage), first, "last serving state after retention gap")
        check(read(rotated, lineage), {"applied": offset(end), "ready": False},
              "newer projection floor during retention gap")

    event = advance(data, rotated)
    final = read(rotated, lineage)
    verify(final, rotated, source["rotated_rows"])
    check(final["version"], first["version"] + 1, "one complete rotated transaction")
    apply(event)
    check(read(rotated, lineage), final, "reopened projection after duplicate delivery")
    return dict(snapshot=cut, first=end, missing_file_floor=end, final=rotated,
                source=incarnation, lineage=lineage, versions=[state["version"] for state in (initial, first, final)],
                rows=final["rows"])


def replay(binary, root, prefix, data, source, decode):
    work = root / "consumer"
    work.mkdir()
    cut, end = source["snapshot_cut"], source["writer_commit"]

    def run(mode, payload=None, exit_code=0, directory=work, expected_error=None):
        process = subprocess.run([binary, mode, directory], input=json.dumps(payload), text=True,
                                 capture_output=True, timeout=30)
        check(process.returncode, exit_code, f"{mode} ({process.stderr.strip()})")
        if expected_error and expected_error not in process.stderr:
            raise ValueError(f"{mode}: expected {expected_error!r}, got {process.stderr!r}")
        return process.stdout

    def inspect():
        return json.loads(run("inspect"))

    def cursor():
        return json.loads((work / "cursor.json").read_text())

    def read(directory, target):
        # Every delivery (including retry) starts at the actual persisted consumer cursor.
        return decode(prefix, directory, cursor(), target)

    run("seed", {"cut": cut, "rows": source["frozen"]})
    initial = inspect()
    check(initial["rows"], [list(row) for row in source["frozen"]], "snapshot graph")
    check(initial["receipt"], None, "initial transaction")
    check(cursor(), list(cut), "initial cursor")

    # Missing log and a real binary log cut short inside the terminal commit.
    broken = root / "broken"
    broken.mkdir()
    for truncated in (False, True):
        if truncated:
            with (data / cut[0]).open("rb") as log:
                (broken / cut[0]).write_bytes(log.read(end[1] - 1))
        try:
            read(broken, end)
        except (subprocess.CalledProcessError, ValueError):
            pass
        else:
            raise ValueError(f"accepted unavailable transaction (truncated={truncated})")
        check((inspect(), cursor()), (initial, list(cut)), "failed source read")

    delivery = read(data, end)
    check((delivery["gtid"], delivery["xid"]), (source["gtid"], source["xid"]), "source identity")
    # A bad second row must abort the first staged update and the receipt.
    invalid = json.loads(json.dumps(delivery))
    invalid["rows"][1][1] += 1
    run("apply", invalid, 1)
    check((inspect(), cursor()), (initial, list(cut)), "failed graph transaction")

    def commit_and_restart(event, expected_rows, previous):
        run("crash-after-commit", event, 73)
        committed = inspect()
        check(committed["receipt"], event, "graph receipt after crash")
        check(committed["rows"], expected_rows, "graph query after crash")
        if committed["sequence"] <= previous["sequence"]:
            raise ValueError("graph sequence did not advance")
        check(cursor(), event["cut"], "external offset after crash")

        conflicting = json.loads(json.dumps(event))
        conflicting["rows"][1][2] += 1
        run("apply", conflicting, 1)
        check((inspect(), cursor()), (committed, event["cut"]), "conflicting redelivery")
        redelivery = read(data, event["end"])
        check(redelivery, event, "decoded transaction on restart")
        run("apply", redelivery)
        check(inspect(), committed, "rows, local graph sequence and receipt after restart")
        check(cursor(), event["end"], "acknowledged source commit")
        return dict(seed_sequence=previous["sequence"], committed_sequence=committed["sequence"],
                    replayed_sequence=inspect()["sequence"], rows=committed["rows"],
                    receipt=committed["receipt"], cursor_after_crash=event["cut"],
                    cursor_after_replay=cursor())

    first = commit_and_restart(delivery, [list(row) for row in source["fresh"]], initial)
    checkpoint = inspect()
    rotated = source["rotated_commit"]
    # Retain the complete predecessor (including its Rotate event), but omit the successor.
    archive = root / "incomplete-archive"
    archive.mkdir()
    shutil.copyfile(data / end[0], archive / end[0])
    try:
        run("apply", read(archive, rotated))
    except subprocess.CalledProcessError as error:
        check(error.cmd[-1], archive / rotated[0], "missing successor during decoding")
    else:
        raise ValueError("accepted a missing rotated file")
    check((inspect(), cursor()), (checkpoint, list(end)), "missing successor")

    # Conversely, an intact successor is insufficient without the Rotate at the
    # old cursor. Start from the same archive and remove just the old file's tail.
    shutil.copyfile(data / rotated[0], archive / rotated[0])
    with (archive / end[0]).open("r+b") as old:
        old.truncate(end[1])
    try:
        run("apply", read(archive, rotated))
    except ValueError as error:
        check(str(error), "missing rotation at the acknowledged transaction boundary",
              "absent Rotate rejection")
    else:
        raise ValueError("accepted a successor without its predecessor's Rotate event")
    check((inspect(), cursor()), (checkpoint, list(end)), "missing predecessor Rotate")

    shutil.copyfile(data / end[0], archive / end[0])
    second_event = read(archive, rotated)
    check(second_event, read(data, rotated), "restored complete archive")
    check(second_event["rows"], [[1, 85, 70], [2, 115, 130]], "rotated before/after images")
    # The coordinate alone cannot authorize a gap in this source's GTID sequence.
    stream, counter = second_event["gtid"].rsplit("-", 1)
    skipped = dict(second_event, gtid=f"{stream}-{int(counter) + 1}")
    run("apply", skipped, 1)
    check((inspect(), cursor()), (checkpoint, list(end)), "missing intervening GTID")
    second = commit_and_restart(second_event, [[1, 70], [2, 130]], checkpoint)
    # An old delivery must never rewind a cursor already in the second file.
    final = inspect()
    run("apply", delivery, 1)
    check((inspect(), cursor()), (final, list(rotated)), "stale first delivery")
    projection = projection_handoff(run, work, prefix, data, source, decode)
    return dict(first=first, second=second, projection=projection, missing_successor_cursor=list(end),
                missing_rotate_cursor=list(end))
