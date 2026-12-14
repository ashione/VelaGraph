"""One host, five independent RocksDB processes and a fixed-session graph-service."""
import argparse
from contextlib import ExitStack
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

import fixed_read as f
from fixed_overlap import Native, check, stop, witness


def gateway(stack, args, root, name, config):
    path = root / (name + ".json")
    path.write_text(json.dumps(config))
    ready = root / (name + ".out")
    proc = subprocess.Popen([args.gateway, "--allow-insecure-development", "--config", path,
                             "--http", "127.0.0.1:0", "--grpc", "127.0.0.1:0", "--timeout-ms", "5000"],
                            stdout=stack.enter_context(ready.open("w")),
                            stderr=stack.enter_context((root / (name + ".log")).open("w")))
    stack.callback(stop, proc)

    def bound():
        if proc.poll() is not None:
            raise RuntimeError(f"{name} exited before readiness")
        line = ready.read_text()
        return json.loads(line) if line.endswith("\n") else None

    info = f.until(bound, name, time.monotonic() + 15)
    check(info["pid"] == proc.pid, info)
    return info


def check_read(args, service, path, mode):
    env = dict(os.environ, PROOF_GATEWAY=service["grpc"], PROOF_READ=mode, PROOF_SESSION=str(path))
    result = subprocess.run([args.member, "compose_fixed::proof_source_read", "--exact", "--ignored",
                             "--nocapture"], env=env, text=True, capture_output=True, timeout=20)
    if result.returncode or "1 passed" not in result.stdout:
        raise RuntimeError(result.stdout + result.stderr)
    print(result.stdout.strip(), flush=True)


def run(args, root):
    with ExitStack() as stack:
        cluster = Native(stack, root, args.member)
        old, before, cfg = f.routes(cluster, None, 0)
        old_data = cfg["members"][0]
        source = {k: old_data[k] for k in ("identity", "endpoint")}
        services, controls, traces = {}, {}, {}
        for name, shard, node in f.MEMBERS:
            if shard != 7 or name == old:
                continue
            alt = dict(endpoint=cluster.port(name, 7001), identity=dict(source["identity"], node=node))
            g = deepcopy(cfg)
            g["fixed_read_membership"] = dict(source=source, alternate=alt)
            controls[name] = gateway(stack, args, root, name + "-single", g)
            directory, _, probe = witness(stack, root, args.member, name + "-proof",
                                           alt["endpoint"], trace_voters=True)
            traces[name] = directory
            g["fixed_read_membership"]["fallback_source"] = dict(identity=alt["identity"], endpoint=probe)
            services[name] = gateway(stack, args, root, name, g)
        first = next(iter(services.values()))
        for i, v in enumerate([f.SOURCE, f.TARGET], 1):
            mutation = dict(type="create_vertex", partition=v["partition"],
                            vertex=dict(id=v["id"], labels=[], properties={}))
            check(f.submit(first["http"], i, mutation) == i, ("create_vertex", i))
        for i, edge_id, label in [(3, 10, "knows"), (4, 11, "ignores"), (5, 12, "knows")]:
            check(f.submit(first["http"], i, f.edge(edge_id, f.SOURCE, f.TARGET, label)) == i,
                  ("create_edge", i))
        for name, g in services.items():
            check_read(args, g, root / (name + ".session"), "open")
            check(not list(traces[name].glob("attempt-*.json")), "fallback used on healthy primary")
        start = time.monotonic()
        cluster.kill(old)
        winner, after, new_cfg = f.routes(cluster, old, before["term"])
        g = services[winner]
        print(f"old={old} winner={winner} terms={before['term']}/{after['term']} "
              f"original_gateway={g['pid']} election_witness_ms={(time.monotonic()-start)*1000:.1f}",flush=True)
        check_read(args, g, root / "fresh.session", "open")
        print(f"first_full_after_kill_ms={(time.monotonic()-start)*1000:.1f}", flush=True)
        events = [json.loads(p.read_text()) for p in traces[winner].glob("proof-*.json")]
        check(len(events) == 1, events)
        proof = events[0]
        node = next(n for name, _, n in f.MEMBERS if name == winner)
        check(proof["node"] == node and proof["voters"] == [1, 2, 3]
              and isinstance(proof["index"], int) and proof["nonce"] > 0, proof)
        attempts = [json.loads(p.read_text()) for p in traces[winner].glob("attempt-*.json")]
        check(attempts == [proof["nonce"]], (attempts, events))
        print(f"fallback attempts={len(attempts)} correlated proofs={events}", flush=True)
        check_read(args, controls[winner], root / "single.session", "refused")
        check_read(args, g, root / (winner + ".session"), "held")
        other = next(n for n in services if n != winner)
        check_read(args, services[other], root / "unelected.session", "refused")
        cluster.kill(other)
        check_read(args, g, root / "minority.session", "refused")
        check_read(args, g, root / (winner + ".session"), "held")
        check(len(list(traces[winner].glob("proof-*.json"))) == 1, "unexpected additional proof")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--member", required=True, type=Path)
    parser.add_argument("--gateway", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        run(args, Path(directory))
