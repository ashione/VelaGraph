#!/usr/bin/env python3
"""Run the fixed-read election fixture with structured public Go queries."""
import argparse
from contextlib import ExitStack
import json
import os
import signal
from pathlib import Path
import subprocess
import tempfile

from fixed_overlap import Native
from fixed_read import gateway, routes, scenario
from placement import graph_keys
from run import sha256


def local_paths(keys):
    # Enumerate real local vertex/edge records, then join their two labeled
    # indexes. A source-owned edge alone does not certify its destination.
    prefix = b"graph/v2/p/" + (8).to_bytes(4, "big") + b"/"
    def ids(kind):
        start = prefix + kind + b"/"
        return sorted(int.from_bytes(k[-8:], "big") for k in keys
                      if k.startswith(start) and len(k) == len(start) + 8)

    found = []
    inventory = {key.hex() for key in keys}
    for edge in ids(b"edge"):
        for end in ids(b"vertex"):
            required = graph_keys(8, [(8, 1), (8, end)], [(8, 1, "links", edge, 8, end)])
            if set(required) <= inventory:
                found.append(["v8/1", f"e8/{edge}", f"v8/{end}"])
    return found


def local_links(member, root, config, version):
    # The coordinator certifies the original cut. Only physical shard 8 is read.
    route, = [r for r in config["members"] if r["identity"]["group"] == 8]
    selected = dict(coordinator=config["coordinator"], members=[route])
    output = root / "mixed-local-shard8.json"
    env = dict(os.environ, FIXED_PLACEMENT_ROUTES=json.dumps(selected),
               FIXED_PLACEMENT_VERSION=str(version), FIXED_PLACEMENT_OUTPUT=str(output))
    with (root / "mixed-local-shard8.log").open("x") as log:
        subprocess.run([member, "compose_fixed::placement", "--exact", "--ignored", "--nocapture"],
                       env=env, stdout=log, stderr=log, timeout=20, check=True)
    report, = json.loads(output.read_text())
    if (report["identity"] != route["identity"] or report["endpoint"] != route["endpoint"]
            or report["shard"] != 8 or report["epoch"] != route["identity"]["target"]["epoch"]
            or report["version"] != version or report["applied_prefix"] < version):
        raise RuntimeError(f"unexpected participant or cut at V{version}: {report}")
    paths = local_paths({bytes(k) for k in report["keys"]})
    if paths != [["v8/1", "e8/11", "v8/2"]]:
        raise RuntimeError(f"unexpected shard-local links paths at V{version}: {paths}")
    return dict(version=version, route=route, paths=paths)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("member", "gateway", "go-client"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--mixed-links", action="store_true", help="probe the mixed local and cross-shard links query")
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="go-fixed-"))
    print(f"Evidence directory: {root}", flush=True)

    def query(phase, gateway_phase):
        ready = json.loads((root / f"{gateway_phase}-gateway.json").read_text())
        cmd = [args.go_client.resolve(), "-endpoint", ready["grpc"]]
        if phase == "minority":
            cmd.append("-minority")
        with (root / f"go-{phase}.jsonl").open("x") as log:
            subprocess.run(cmd, stdout=log, check=True, timeout=25)

    with ExitStack() as stack:
        nodes = Native(stack, root, args.member.resolve())
        if args.mixed_links:
            proof = {}
            def mixed(phase, version, gateway_phase="after"):
                ready = json.loads((root / f"{gateway_phase}-gateway.json").read_text())
                cmd = [args.go_client.resolve(), "-endpoint", ready["grpc"], "-mixed-version", str(version)]
                if phase == "minority":
                    config = json.loads((root / "after-config.json").read_text())
                    proof.update(local_links(args.member.resolve(), root, config, version))
                    cmd.append("-minority")
                with (root / f"go-mixed-{phase}.jsonl").open("x") as log:
                    subprocess.run(cmd, stdout=log, check=True, timeout=15)

            def suspend(name):
                proc = nodes.children[name]
                proc.send_signal(signal.SIGSTOP)
                pid, status = os.waitpid(proc.pid, os.WUNTRACED)
                if pid != proc.pid or not os.WIFSTOPPED(status) or os.WSTOPSIG(status) != signal.SIGSTOP:
                    raise RuntimeError(f"follower did not stop: {name}, {status}")
                stack.callback(proc.send_signal, signal.SIGCONT)

            result = scenario(args.gateway.resolve(), root, nodes, mixed_probe=mixed, suspend=suspend)
            loss = result["quorum_loss"]
            nodes.children[loss["suspended_follower"]].send_signal(signal.SIGCONT)
            name, status, config = routes(nodes, None, 0)
            with gateway(args.gateway.resolve(), config, root, "restored", "127.0.0.1:0", grpc=True):
                mixed("restored", loss["version"], "restored")
            result["mixed_links"] = dict(local_proof=proof, restored_leader=name, restored_term=status["term"])
        else:
            result = scenario(args.gateway.resolve(), root, nodes, go_probe=query)
        result["process_ids"] = {name: child.pid for name, child in nodes.children.items()}
    result["binaries"] = {key: sha256(getattr(args, key)) for key in ("member", "gateway", "go_client")}
    (root / "result.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
