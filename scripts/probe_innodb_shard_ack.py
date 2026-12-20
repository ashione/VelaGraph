"""One disposable two-shard delivery. Each invocation starts from the on-disk cursor."""
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile

from probe_innodb_managed import coordinate
from probe_innodb_snapshot import decode_binlog, require


def row(partition, vertex, field, before, after):
    def integer(n):
        return {"type": "integer", "value": str(n)}
    return {"vertex": {"partition": partition, "id": str(vertex)},
            "conditions": {field: {"type": "value", "value": integer(before)}},
            "patch": {"set": {field: integer(after)}, "remove": []}}


def post(address, operation, request):
    connection = http.client.HTTPConnection(address, timeout=15)
    try:
        connection.request("POST", "/preview1/writes:" + operation, json.dumps(request),
                           {"Content-Type": "application/json"})
        response = connection.getresponse()
        return response.status, json.load(response)
    finally:
        connection.close()


def deliver(args):
    sql = json.loads((args.archive / "sql-and-receipts.json").read_text())
    start = json.loads(args.cursor.read_text())
    if args.redeliver_applied:
        # Rebuild the last acknowledged delivery from its retained predecessor.
        # The real cursor stays at the end throughout this audit and duplicate.
        require(start == sql["rotated_commit"], "cursor has not reached the retained commit")
        start = sql["writer_commit"]
    successor = args.archive / sql["rotated_commit"][0]
    try:
        tx = decode_binlog(args.basedir, args.archive, start, sql["rotated_commit"])
    except subprocess.CalledProcessError as error:
        if error.cmd[-1] != successor or successor.exists():
            raise
        raise SystemExit("missing rotated suffix: " + successor.name) from error
    require(tx == sql["graph"]["second"]["receipt"], "unexpected fixture transaction")
    requests = []
    for shard_index, (source_id, before, after) in enumerate(tx["rows"]):
        partition = 7 + shard_index
        vertex = args.root_vertex + shard_index
        key = [sql["graph"]["projection"]["source"], args.root_vertex, tx["gtid"], partition]
        external_id = hashlib.sha256(json.dumps(key).encode()).hexdigest()[:32]
        marker = args.marker
        if shard_index == 1 and args.second_marker is not None:
            marker = args.second_marker
        rows = [row(partition, vertex, "amount", before, after),
                row(partition, marker, "source_cut", coordinate(start), coordinate(tx["end"]))]
        dataset = bytes(sql["graph"]["projection"]["source"]).hex()
        rows[1]["conditions"]["dataset"] = {"type": "value", "value": {"type": "text", "value": dataset}}
        require(source_id == shard_index + 1, "unexpected source row")
        request = {"external_id": external_id, "mutation": {"type": "patch_vertices_if", "rows": rows}}
        requests.append(request)

    observed = []
    if args.redeliver_applied:
        # Never let a duplicate repair an absent write before we observe it.
        for request in requests:
            code, body = post(args.address, "status", request)
            require(code == 200, f"status HTTP {code}: {body}")
            receipt = body["result"]
            if receipt["status"] == {"type": "absent"}:
                if observed:
                    # Keep the partial status evidence separate from successful Submit output.
                    raise SystemExit(json.dumps({"confirmed": observed, "absent": receipt}))
                raise SystemExit("retained delivery has no original receipt")
            require(receipt["external_id"] == request["external_id"] and receipt["transaction_id"]
                    and receipt["status"]["type"] == "committed" and receipt["status"]["visible"],
                    f"unconfirmed retained delivery: {receipt}")
            observed.append(receipt)

    for shard_index, request in enumerate(requests):
        external_id = request["external_id"]
        code, body = post(args.address, "submit", request)
        if code == 409 and body["error"]["code"] == "identity_mismatch":
            target = request["mutation"]["rows"][1]["vertex"]
            raise SystemExit(json.dumps({"external_id": external_id, "marker": target,
                                         "http": code, "response": body}))
        if code == 409 and body["error"]["code"] == "precondition_failed":
            status, lookup = post(args.address, "status", request)
            require(status == 200 and lookup["result"]["status"] == {"type": "absent"},
                    f"rejected command retained a receipt: {lookup}")
            raise SystemExit("HTTP 409 precondition_failed; original ID absent")
        require(code == 200, f"HTTP {code}: {body}")
        receipt = body["result"]
        require(receipt["external_id"] == external_id and receipt["transaction_id"]
                and receipt["status"]["type"] == "committed" and receipt["status"]["visible"],
                f"batch not visibly committed: {receipt}")
        if args.redeliver_applied:
            require(receipt == observed[shard_index], "duplicate changed the observed receipt")
        # Stdout is evidence for the supervising test only. Recovery reads the cursor and binlog.
        print(json.dumps(receipt), flush=True)
        if args.kill_after == shard_index + 1:
            os.kill(os.getpid(), signal.SIGKILL)
    if args.redeliver_applied:
        return
    with tempfile.NamedTemporaryFile(dir=args.cursor.parent, mode="w", delete=False) as tmp:
        json.dump(tx["end"], tmp)
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, args.cursor)
    parent = os.open(args.cursor.parent, os.O_RDONLY)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("cursor", type=Path)
    parser.add_argument("address")
    parser.add_argument("root_vertex", type=int)
    parser.add_argument("marker", type=int)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--second-marker", type=int,
                      help="override shard 8 marker for the recovery mapping control")
    mode.add_argument("--redeliver-applied", action="store_true")
    mode.add_argument("--kill-after", type=int, choices=[1, 2])
    parser.add_argument("--basedir", type=Path, default=Path("/usr"))
    deliver(parser.parse_args())
