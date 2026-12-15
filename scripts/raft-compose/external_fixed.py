#!/usr/bin/env python3
"""Run the fixed-read election scenario against an explicitly provisioned test fixture."""
import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from fixed_overlap import run as run_overlap
from fixed_read import MEMBERS, fixed_inventory, scenario
from fixed_two_gateways import drill as session_ownership_scenario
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


class ExternalPlacement:
    """Collect a fixed cut from the disposable fixture, not from saved reports."""

    def __init__(self, helper, root, cluster):
        self.helper = helper
        self.helper_sha256 = sha256(helper)
        self.root = root
        self.cluster = cluster
        self.receipts = {}

    def __call__(self, phase, routes, version):
        if phase not in {"before", "after"} or phase in self.receipts:
            raise ValueError(f"unexpected placement phase: {phase}")
        if phase == "after" and self.receipts.get("before", {}).get("version") != version:
            raise ValueError("after placement requires before placement at the same version")

        roles = {(shard, node): name for name, shard, node in MEMBERS}
        names = {}
        for route in (routes["coordinator"], *routes["members"]):
            identity = route["identity"]
            shard = identity["group"]
            name = roles.get((shard, identity["node"]))
            expected = self.cluster.nodes.get(name)
            if (shard in names or not expected or identity["target"]["shard"] != shard
                    or route["endpoint"] != expected["managed"]
                    or route.get("graph_endpoint") != expected.get("graph")):
                raise ValueError(f"placement routes disagree with the fixture inventory: shard {shard}")
            names[shard] = name
        if set(names) != {7, 8, 9}:
            raise ValueError("placement requires coordinator and both participants")

        # A successful process must create its own report below an empty,
        # exclusive phase directory. Do not pass a path to a previous report.
        stage = self.root / f"placement-{phase}"
        stage.mkdir()
        raw = stage / "participants.json"
        receipt = dict(run_id=self.cluster.run_id, phase=phase,
                       invocation_id=self.root.name, routes=routes, version=version,
                       probe_sha256=self.helper_sha256)
        (stage / "request.json").write_text(json.dumps(receipt, indent=2) + "\n")
        if sha256(self.helper) != self.helper_sha256:
            raise RuntimeError("placement probe executable changed during the fixture")
        env = dict(os.environ, FIXED_PLACEMENT_ROUTES=json.dumps(routes),
                   FIXED_PLACEMENT_VERSION=str(version), FIXED_PLACEMENT_OUTPUT=str(raw))
        with (stage / "probe.log").open("w") as log:
            subprocess.run([self.helper, "compose_fixed::placement", "--exact", "--ignored", "--nocapture"],
                           env=env, stdout=log, stderr=subprocess.STDOUT, timeout=25, check=True)
        if not raw.is_file() or raw.is_symlink():
            raise RuntimeError(f"placement probe did not create a participant report: {phase}")
        if sha256(self.helper) != self.helper_sha256:
            raise RuntimeError("placement probe executable changed during the fixture")
        # Hash the same bytes used for verification. Configured services are
        # logical test roles, not proof of a container or physical host.
        raw_bytes = raw.read_bytes()
        reports = json.loads(raw_bytes, object_pairs_hook=unique_fields)
        inventory = fixed_inventory(reports, routes, {name: name for name in names.values()}, version)
        for item in inventory:
            del item["container"]
        self.receipts[phase] = dict(
            **receipt, report=f"{stage.name}/{raw.name}",
            report_sha256=hashlib.sha256(raw_bytes).hexdigest(), participants=inventory)
        return self.receipts[phase]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--control", required=True, type=Path, help="operator-supplied fixture controller")
    parser.add_argument("--gateway", required=True, type=Path)
    parser.add_argument("--placement-probe", type=Path,
                        help="host managed_process executable for exact-version key checks")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--session-ownership", action="store_true",
                      help="check old and replacement gateway ownership in the same placement fixture")
    mode.add_argument("--prepared-overlap", action="store_true",
                      help="hold real Terminal and Prepared replies across the same placement election")
    args = parser.parse_args()
    if args.prepared_overlap and not args.placement_probe:
        parser.error("--prepared-overlap requires --placement-probe")
    if args.session_ownership and not args.placement_probe:
        parser.error("--session-ownership requires --placement-probe")
    root = Path(tempfile.mkdtemp(prefix="velagraph-fixed-external-"))
    print(f"Evidence directory: {root}", flush=True)
    result = dict(environment="externally managed fixture", physical_hosts_verified=False,
                  placement_mode="fixed-version-inventory" if args.placement_probe else "not-requested",
                  scenario="session-ownership" if args.session_ownership else "write-retry")
    if args.prepared_overlap:
        result.update(scenario="prepared-overlap", events=[])
    try:
        if not all(p.is_file() and os.access(p, os.X_OK) for p in (args.control, args.gateway)):
            raise ValueError("control and gateway must be executable files")
        if args.placement_probe and (not args.placement_probe.is_file() or not os.access(args.placement_probe, os.X_OK)):
            raise ValueError("placement probe must be an executable file")
        manifest = load_manifest(args.manifest)
        result.update(topology=manifest, gateway_sha256=sha256(args.gateway),
                      revision=subprocess.check_output(["git", "-C", ROOT, "rev-parse", "HEAD"], text=True).strip())
        cluster = ExternalMembers(manifest, args.control.resolve(), root)
        for name, _, _ in MEMBERS:
            cluster.ready(name)
        placement = ExternalPlacement(args.placement_probe.resolve(), root, cluster) if args.placement_probe else None
        if args.prepared_overlap:
            opts = argparse.Namespace(member=placement.helper, gateway=args.gateway.resolve(), image=None,
                                      write_load=False, retained_page=False, read_traffic=False, late_replies=False)
            run_overlap(opts, root, cluster, result, placement=placement)
            if not {"before", "recovered_v8", "reread_v8", "v9", "duplicate_receipt", "minority",
                    "labels_recovered_ms", "label_paths"} <= result.keys():
                raise RuntimeError("incomplete prepared overlap receipts")
            verification = dict(placement=result["placement"])
        elif args.session_ownership:
            verification = session_ownership_scenario(root, args.gateway.resolve(), cluster, placement)
        else:
            verification = scenario(args.gateway.resolve(), root, cluster, placement)
        if placement and (set(placement.receipts) != {"before", "after"}
                          or verification.get("placement") != placement.receipts):
            raise RuntimeError("scenario did not return both verified placement receipts")
        if args.session_ownership and not {
            "old_new_open", "old_cursor_to_replacement", "replacement_cursor_to_old",
            "quorum_loss", "retained_after_quorum_loss",
        } <= verification.keys():
            raise RuntimeError("scenario did not return all session ownership and quorum receipts")
        result.update(verification)
        result["status"] = "passed"
    except Exception as exc:
        result.update(status="failed", error=str(exc))
        raise
    finally:
        (root / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    current = result["v9"] if args.prepared_overlap else result["current"]
    print(f"PASS: fixed V={result['before']['version']}, newer V={current['version']}")


if __name__ == "__main__":
    main()
