"""Retain and import only the two-account disposable InnoDB test fixture."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

from probe_innodb_snapshot import decode_binlog, require


def coordinate(value):
    name, pos = value
    require(isinstance(name, str) and re.fullmatch(r"probe-bin\.[0-9]{6}", name)
            and type(pos) is int and 4 <= pos < 2**32, "invalid fixture coordinate")
    return (int(name[-6:]) << 32) | pos


def save(path, data):
    path.write_text(json.dumps(data, sort_keys=True) + "\n")


def digests(root):
    with_paths = sorted(p for p in root.rglob("*") if p.is_file() and p != root / "sha256.json")
    result = {}
    for path in with_paths:
        with path.open("rb") as handle:
            result[path.relative_to(root).as_posix()] = hashlib.file_digest(handle, "sha256").hexdigest()
    return result


def capture(archive, data, evidence, checkpoint):
    """Copy the stopped fixture before the temporary datadir and sealed checkpoint are removed."""
    archive.mkdir()
    for key in ("snapshot_cut", "rotated_commit"):
        coord = evidence[key]
        coordinate(coord)
        shutil.copyfile(data / coord[0], archive / coord[0])
    shutil.copytree(checkpoint, archive / "stage/accounts/db")
    save(archive / "sql-and-receipts.json", evidence)
    save(archive / "sha256.json", digests(archive))


def import_archive(archive, output, prefix):
    require(digests(archive) == json.loads((archive / "sha256.json").read_text()),
            "archive inventory or SHA-256 mismatch")
    sql = json.loads((archive / "sql-and-receipts.json").read_text())
    cut, first, last = (sql[k] for k in ("snapshot_cut", "writer_commit", "rotated_commit"))
    offsets = [coordinate(c) for c in (cut, first, last)]
    require(offsets[0] < offsets[1] < offsets[2] and cut[0] == first[0] != last[0],
            "expected two transactions across rotation")
    require(sql["closing_cut"] == cut == sql["pinned_cut_after_write"]
            and sql["snapshot_count"] == len(sql["frozen"]) == 2, "inconsistent snapshot seal")
    graph = sql["graph"]
    projection = graph["projection"]

    def delivery(directory, index):
        begin, end = [(cut, first), (first, last)][index]
        event = decode_binlog(prefix, directory, begin, end)
        require(event == graph[("first", "second")[index]]["receipt"], "source receipt mismatch")
        before, after = [(sql["frozen"], sql["fresh"]), (sql["fresh"], sql["rotated_rows"])][index]
        require([[r[0], r[1]] for r in event["rows"]] == before and
                [[r[0], r[2]] for r in event["rows"]] == after and
                [r[0] for r in event["rows"]] == [1, 2], "decoded row images differ from SQL")
        return [r[2] for r in event["rows"]]

    # Import again with only the original file. The real decoder must reach its
    # missing successor, having verified the predecessor's terminal Rotate.
    with tempfile.TemporaryDirectory() as temp:
        incomplete = Path(temp)
        shutil.copyfile(archive / first[0], incomplete / first[0])
        gap = [delivery(incomplete, 0)]
        try:
            delivery(incomplete, 1)
        except subprocess.CalledProcessError as error:
            require(error.cmd[-1] == incomplete / last[0] and not (incomplete / last[0]).exists(),
                    "failure did not identify the missing successor")
        else:
            raise ValueError("decoder accepted a missing successor")
    complete = [delivery(archive, i) for i in range(2)]
    require(projection["versions"] == [2, 3, 4], "unexpected reference versions")
    save(output, dict(source=projection["source"], lineage=projection["lineage"],
                      positions=[cut, first, last], gap=gap, complete=complete,
                      expected=[sql["fresh"], sql["rotated_rows"]], versions=projection["versions"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--basedir", type=Path, default=Path("/usr"))
    args = parser.parse_args()
    if args.output.exists():
        parser.error("use a fresh output path")
    import_archive(args.archive, args.output, args.basedir)
