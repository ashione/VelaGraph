"""Exercise the graph consumer against the disposable source's real log."""
import json
import shutil
import subprocess


def check(actual, expected, label):
    if actual != expected:
        raise ValueError(f"{label}: expected {expected}, got {actual}")


def replay(binary, root, prefix, data, source, decode):
    work = root / "consumer"
    work.mkdir()
    cut, end = source["snapshot_cut"], source["writer_commit"]

    def run(mode, payload=None, exit_code=0):
        process = subprocess.run([binary, mode, work], input=json.dumps(payload), text=True,
                                 capture_output=True, timeout=30)
        check(process.returncode, exit_code, f"{mode} ({process.stderr.strip()})")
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
    return dict(first=first, second=second, missing_successor_cursor=list(end),
                missing_rotate_cursor=list(end))
