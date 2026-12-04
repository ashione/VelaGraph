#!/usr/bin/env python3
"""Run the fixed-read election scenario against an explicitly provisioned test fixture."""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from fixed_read import MEMBERS, scenario
from run import ROOT, sha256


def endpoint(address):
    # graph-service deserializes a Rust SocketAddr and requires loopback routes.
    match = re.fullmatch(r"(?:\[([0-9a-fA-F:.]+)\]|([0-9.]+)):([0-9]+)", address)
    if match:
        host = ipaddress.ip_address(match[1] or match[2])
        port = int(match[3])
        if host.is_loopback and host.version == (6 if match[1] else 4) and 0 < port < 65536:
            return f"[{host}]:{port}" if host.version == 6 else f"{host}:{port}"
    raise ValueError(f"expected a loopback IP:port (use a local forward for remote members): {address}")


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate JSON field")
    return fields


def load_manifest(path):
    manifest = json.loads(path.read_text(), object_pairs_hook=unique_fields)
    if set(manifest) != {"run_id", "nodes"} or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", manifest["run_id"]):
        raise ValueError("expected run_id and nodes for a disposable fixture")
    nodes = manifest["nodes"]
    if set(nodes) != {name for name, _, _ in MEMBERS}:
        raise ValueError("expected exactly meta, voter1, voter2, voter3 and other")
    used = set()
    for name, shard, _ in MEMBERS:
        fields = {"managed"} if shard == 9 else {"managed", "graph"}
        if set(nodes[name]) != fields:
            raise ValueError(f"{name} requires {sorted(fields)}")
        for field in fields:
            address = endpoint(nodes[name][field])
            if address in used:
                raise ValueError(f"duplicate endpoint {address}")
            nodes[name][field] = address
            used.add(address)
    return manifest


class ExternalMembers:
    def __init__(self, manifest, control, evidence):
        self.run_id = manifest["run_id"]
        self.nodes = manifest["nodes"]
        self.control = control
        self.log = evidence / "lifecycle.jsonl"

    def port(self, name, port):
        return self.nodes[name][{7001: "managed", 7002: "graph"}[port]]

    def call(self, action, name):
        reply = subprocess.run([self.control, action, self.run_id, name], stdin=subprocess.DEVNULL,
                               capture_output=True, text=True, timeout=4)
        if reply.returncode:
            raise RuntimeError(f"controller {action} {name} exited {reply.returncode}: {reply.stderr.strip()}")
        return json.loads(reply.stdout, object_pairs_hook=unique_fields)

    def ready(self, name):
        reply = self.call("ready", name)
        if (not isinstance(reply, dict) or set(reply) != {"run_id", "node", "endpoints", "sample"}
                or reply["run_id"] != self.run_id or reply["node"] != name):
            raise RuntimeError(f"controller returned readiness for the wrong fixture or node: {name}")
        if reply["endpoints"] != self.nodes[name]:
            raise RuntimeError(f"controller endpoints disagree with manifest for {name}")
        return reply["sample"]

    def kill(self, name):
        if name not in {n for n, shard, _ in MEMBERS if shard == 7}:
            raise ValueError(f"unexpected kill target {name}")
        request = dict(run_id=self.run_id, node=name)
        with self.log.open("a") as out:
            print(json.dumps(dict(action="kill", **request)), file=out, flush=True)
            reply = self.call("kill", name)
            if reply != dict(**request, stopped=True) or reply["stopped"] is not True:
                raise RuntimeError(f"controller did not confirm {name} stopped in {self.run_id}")
            print(json.dumps(reply), file=out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--control", required=True, type=Path, help="operator-supplied fixture controller")
    parser.add_argument("--gateway", required=True, type=Path)
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="velagraph-fixed-external-"))
    print(f"Evidence directory: {root}", flush=True)
    result = dict(environment="externally managed fixture", physical_hosts_verified=False)
    try:
        if not all(p.is_file() and os.access(p, os.X_OK) for p in (args.control, args.gateway)):
            raise ValueError("control and gateway must be executable files")
        manifest = load_manifest(args.manifest)
        result.update(topology=manifest, gateway_sha256=sha256(args.gateway),
                      revision=subprocess.check_output(["git", "-C", ROOT, "rev-parse", "HEAD"], text=True).strip())
        cluster = ExternalMembers(manifest, args.control.resolve(), root)
        for name, _, _ in MEMBERS:
            cluster.ready(name)
        result.update(scenario(args.gateway.resolve(), root, cluster))
        result["status"] = "passed"
    except Exception as exc:
        result.update(status="failed", error=str(exc))
        raise
    finally:
        (root / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    print(f"PASS: fixed V={result['before']['version']}, newer V={result['current']['version']}")


if __name__ == "__main__":
    main()
