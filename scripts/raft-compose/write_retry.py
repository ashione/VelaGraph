"""Single-shard D1 write fixture for the Compose graph failover regression."""

import json
import os
import subprocess
import time
import uuid

from graph_client_demo import record_client_result


KEY = "compose-retry-witness"
VALUE = "applied-before-election"


def read_witness(cluster, voter):
    address = cluster.control[f"voter{voter}"]
    result = subprocess.run([cluster.ctl, address, "read", KEY], check=True,
                            capture_output=True, text=True, timeout=6)
    return json.loads(result.stdout)


def build_compose_helper(repo, root):
    target = "grpc_shard_operations_process"
    with (root / "reply-gate-build.log").open("w") as log:
        result = subprocess.run(["cargo", "test", "--locked", "-p", "replicated-graph",
                                 "--test", target, "--no-run", "--message-format=json"],
                                cwd=repo, stdout=subprocess.PIPE, stderr=log, text=True, check=True)
    for line in result.stdout.splitlines():
        artifact = json.loads(line)
        if (artifact["reason"] == "compiler-artifact" and artifact["target"]["name"] == target
                and artifact.get("executable")):
            return artifact["executable"]
    raise RuntimeError(f"Cargo did not report the {target} executable")


def submit_with_lost_reply(cluster, root, gate, voter):
    if read_witness(cluster, voter) != {"Value": None}:
        raise RuntimeError("expected an empty write witness before submission")
    request = dict(shard=102, epoch=1, request_id=list(uuid.uuid4().bytes), expected_sequence=4,
                   operations=[{"Put": {"key": list(KEY.encode()), "value": list(VALUE.encode())}}])
    path = root / "prepared-write.json"
    path.write_text(json.dumps(request))
    env = dict(os.environ, VELAGRAPH_COMPOSE_WRITE_FILE=str(path),
               VELAGRAPH_COMPOSE_WRITE_ENDPOINT=cluster.graph[f"voter{voter}"],
               VELAGRAPH_COMPOSE_WRITE_IDENTITY=json.dumps(dict(group=2, node=voter)))
    # Warm the real typed client channel, hold its response and require Timeout
    # carrying the original request ID. Keep this preparation outside the election timer.
    with (root / "withheld-write.log").open("w") as log:
        subprocess.run([gate, "compose_withhold_write_response", "--exact", "--ignored", "--nocapture"],
                       env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=20)
    deadline = time.monotonic() + 10
    while True:
        observed = read_witness(cluster, voter)
        if observed == {"Value": VALUE}:
            break
        if observed != {"Value": None} or time.monotonic() >= deadline:
            raise RuntimeError(f"original write was not visible before leader loss: {observed}")
        time.sleep(0.05)
    return request["request_id"]


def direct_call(cluster, root, client, voter, operation, *args, timeout=6):
    address = cluster.graph[f"voter{voter}"]
    argv = [str(client), "--allow-insecure-development", "rpc", operation, "--endpoint", address,
            "--group", "2", "--node", str(voter), "--shard", "102", *map(str, args)]
    result = subprocess.run(argv, text=True, capture_output=True, timeout=timeout)
    record_client_result(root / "client-results.jsonl", dict(args=argv, exit=result.returncode,
                         stdout=result.stdout, stderr=result.stderr))
    reply = json.loads(result.stdout)
    if (result.returncode not in (0, 1) or not isinstance(reply, dict)
            or type(reply.get("version")) is not int or reply["version"] != 1
            or reply.get("ok") is not (result.returncode == 0)):
        raise RuntimeError(f"unexpected {operation} outcome: {reply}")
    return reply


def transient_write_error(reply, request_id):
    error = reply.get("error", {})
    if not isinstance(error, dict) or error.get("kind") != "rpc_error":
        return False
    details = error.get("details")
    if details == "Unavailable":
        return True
    if details == {"Timeout": {"request_id": request_id}}:
        return all(type(byte) is int for byte in details["Timeout"]["request_id"])
    if isinstance(details, dict) and set(details) == {"NotLeader"}:
        redirect = details["NotLeader"]
        if isinstance(redirect, dict) and set(redirect) == {"leader"}:
            leader = redirect["leader"]
            return leader is None or (type(leader) is int and 0 <= leader < 2**64)
    return False


def retry_original(cluster, root, client, voter, start, deadline, request_id):
    remaining = deadline - time.monotonic()
    timeout_ms = min(3000, int(remaining * 1000))
    if timeout_ms < 1:
        return None
    replay = direct_call(cluster, root, client, voter, "write", "--file", root / "prepared-write.json",
                         "--timeout-ms", timeout_ms, timeout=min(6, remaining))
    elapsed = time.monotonic() - start
    if not replay["ok"] and transient_write_error(replay, request_id):
        return None
    expected = {"Write": {"sequence": 5, "status": "Duplicate", "applied_operations": 1}}
    if (not replay["ok"] or replay.get("output") != expected
            or type(replay["output"]["Write"]["applied_operations"]) is not int
            or type(replay["output"]["Write"]["sequence"]) is not int or elapsed > deadline - start):
        raise RuntimeError(f"original retry at {elapsed:.3f}s: {replay}")

    return {"kill_to_duplicate_seconds": elapsed, "retry": replay}


def verify_retry_state(cluster, root, client, voter):
    changed = json.loads((root / "prepared-write.json").read_text())
    changed["operations"][0]["Put"]["value"] = list(b"conflicting-payload")
    conflict_path = root / "conflicting-write.json"
    conflict_path.write_text(json.dumps(changed))
    conflict = direct_call(cluster, root, client, voter, "write", "--file", conflict_path)
    if conflict["ok"] or conflict.get("error", {}).get("details") != {"Application": "IdempotencyConflict"}:
        raise RuntimeError(f"same ID with changed bytes: {conflict}")
    metadata = direct_call(cluster, root, client, voter, "metadata")["output"]
    witness = read_witness(cluster, voter)
    if metadata["sequence"] != 5 or witness != {"Value": VALUE}:
        raise RuntimeError(f"retry or conflict changed committed state: {metadata}, {witness}")
    return {"conflict": conflict, "metadata": metadata, "witness": witness}
