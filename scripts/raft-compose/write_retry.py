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


def build_reply_gate(repo, root):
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
               VELAGRAPH_COMPOSE_WRITE_ENDPOINT=cluster.port(f"voter{voter}", 7002),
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


def direct_call(cluster, root, client, voter, operation, *args, success=True):
    address = cluster.port(f"voter{voter}", 7002)
    argv = [str(client), "--allow-insecure-development", "rpc", operation, "--endpoint", address,
            "--group", "2", "--node", str(voter), "--shard", "102", *map(str, args)]
    result = subprocess.run(argv, text=True, capture_output=True, timeout=6)
    record_client_result(root / "client-results.jsonl", dict(args=argv, exit=result.returncode,
                         stdout=result.stdout, stderr=result.stderr))
    reply = json.loads(result.stdout)
    if (result.returncode == 0) != success or reply.get("ok") is not success:
        raise RuntimeError(f"unexpected {operation} outcome: {reply}")
    return reply


def retry_original(cluster, root, client, voter, start):
    path = root / "prepared-write.json"
    replay = direct_call(cluster, root, client, voter, "write", "--file", path)
    elapsed = time.monotonic() - start
    expected = {"Write": {"sequence": 5, "status": "Duplicate", "applied_operations": 1}}
    if replay["output"] != expected or elapsed > 30:
        raise RuntimeError(f"original retry at {elapsed:.3f}s: {replay}")

    return {"kill_to_duplicate_seconds": elapsed, "retry": replay}


def verify_retry_state(cluster, root, client, voter):
    changed = json.loads((root / "prepared-write.json").read_text())
    changed["operations"][0]["Put"]["value"] = list(b"conflicting-payload")
    conflict_path = root / "conflicting-write.json"
    conflict_path.write_text(json.dumps(changed))
    conflict = direct_call(cluster, root, client, voter, "write", "--file", conflict_path, success=False)
    if conflict.get("error", {}).get("details") != {"Application": "IdempotencyConflict"}:
        raise RuntimeError(f"same ID with changed bytes: {conflict}")
    metadata = direct_call(cluster, root, client, voter, "metadata")["output"]
    witness = read_witness(cluster, voter)
    if metadata["sequence"] != 5 or witness != {"Value": VALUE}:
        raise RuntimeError(f"retry or conflict changed committed state: {metadata}, {witness}")
    return {"conflict": conflict, "metadata": metadata, "witness": witness}
