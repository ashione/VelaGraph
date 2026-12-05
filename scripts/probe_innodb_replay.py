"""Exercise the single-transaction graph consumer against the disposable source's real log."""
import json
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

    def read(directory):
        # Every delivery (including retry) starts at the actual persisted consumer cursor.
        return decode(prefix, directory, cursor(), end)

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
            read(broken)
        except (subprocess.CalledProcessError, ValueError):
            pass
        else:
            raise ValueError(f"accepted unavailable transaction (truncated={truncated})")
        check((inspect(), cursor()), (initial, list(cut)), "failed source read")

    delivery = read(data)
    check((delivery["gtid"], delivery["xid"]), (source["gtid"], source["xid"]), "source identity")
    # A bad second row must abort the first staged update and the receipt.
    invalid = json.loads(json.dumps(delivery))
    invalid["rows"][1][1] += 1
    run("apply", invalid, 1)
    check((inspect(), cursor()), (initial, list(cut)), "failed graph transaction")

    run("crash-after-commit", delivery, 73)
    committed = inspect()
    check(committed["receipt"], delivery, "graph receipt after crash")
    check(committed["rows"], [list(row) for row in source["fresh"]], "graph query after crash")
    if committed["sequence"] <= initial["sequence"]:
        raise ValueError("graph sequence did not advance")
    check(cursor(), list(cut), "external offset after crash")

    # Same transaction identity with altered payload cannot acknowledge the source.
    run("apply", invalid, 1)
    check((inspect(), cursor()), (committed, list(cut)), "conflicting redelivery")
    redelivery = read(data)
    check(redelivery, delivery, "decoded transaction on restart")
    run("apply", redelivery)
    recovered = inspect()
    check(recovered, committed, "rows, local graph sequence and receipt after restart")
    check(cursor(), list(end), "acknowledged source commit")
    return dict(seed_sequence=initial["sequence"], committed_sequence=committed["sequence"],
                replayed_sequence=recovered["sequence"], rows=recovered["rows"],
                receipt=recovered["receipt"], cursor_after_crash=cut, cursor_after_replay=cursor())
