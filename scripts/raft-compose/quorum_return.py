#!/usr/bin/env python3
"""Native five-member drill: one same-disk return restores the original three-voter group."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from urllib.error import HTTPError

import fixed_read as f
from fixed_overlap import Native, check


def rejected(address, query):
    try:
        result = f.open_query(address, 9, query)
    except HTTPError as error:
        body = json.load(error)
        code = body.get("error", {}).get("code")
        check((error.code, code) in {(503, "outcome_unknown"), (503, "query_unavailable"),
                                    (504, "query_deadline")} and
              body == {"api": "velagraph.http.preview1", "error": {"code": code}}, body)
        return {"http": error.code, "body": body, "query": query}
    raise RuntimeError(f"fresh minority read succeeded: {result}")


def shard8_read(member, root, config):
    """ReadTerminal on shard 8 only, after obtaining the coordinator certificate."""
    route, = [r for r in config["members"] if r["identity"]["group"] == 8]
    path = root / "healthy-shard.json"
    env = dict(os.environ, FIXED_PLACEMENT_ROUTES=json.dumps(dict(coordinator=config["coordinator"],
               members=[route])), FIXED_PLACEMENT_VERSION="9", FIXED_PLACEMENT_OUTPUT=str(path))
    subprocess.run([member, "compose_fixed::placement", "--exact", "--ignored"], env=env,
                   check=True, timeout=25)
    report, = json.loads(path.read_text())
    vertices = [(v["partition"], int(v["id"])) for _, v, _ in f.LABEL_VERTICES]
    edges = [(s["partition"], int(s["id"]), label, eid, t["partition"], int(t["id"]))
             for _, eid, s, t, label in f.LABEL_EDGES] + [(7, 1, "knows", 21, 8, 1)]
    expected = f.graph_keys(8, vertices, edges)
    check(report["identity"] == route["identity"] and report["endpoint"] == route["endpoint"]
          and report["shard"] == 8 and report["epoch"] == route["identity"]["target"]["epoch"]
          and report["version"] == 9 and report["applied_prefix"] == 9 and expected
          and sorted(bytes(k).hex() for k in report["keys"]) == expected, report)
    return dict(report=report, expected_keys=expected)


def progress(cluster, name, version, leader, term):
    _, _, node = next(row for row in f.MEMBERS if row[0] == name)
    child = cluster.children[name]
    def observed():
        check(child.poll() is None, f"{name} exited")
        path = cluster.state / name / "local-progress.json"
        if not path.exists():
            return None
        record = json.loads(path.read_text())
        check((record["pid"], record["shard"], record["node"]) == (child.pid, 7, node)
              and record["voters"] == [1, 2, 3], record)
        if (record["leader"] == leader and record["term"] == term and
                record["prefix"] == version and (record["last_applied"] or 0) > 0):
            return record
    return f.until(observed, f"{name} applied V{version}", time.monotonic() + 12)


def receipt(address, body, version):
    reply = f.post(address, "writes:submit", body)
    check(reply["external_id"] == body["external_id"] and reply["transaction_id"]
          and reply["status"] == dict(type="committed", ordinal=str(version), visible=True), reply)
    return reply


def drill(stack, cluster, member, gateway, root, out):
    leader, before, config = f.routes(cluster, None, 0)
    initial = stack.enter_context(f.gateway(gateway, config, root, "before", "127.0.0.1:0"))
    check(f.seed_label_fixture(initial) == 8, "expected V8")
    out["v8_before"] = f.read_label_paths(initial, 8)
    original = dict(external_id="15"*16, mutation=f.edge(21))
    out["receipt_before"] = receipt(initial, original, 9)
    out["v9_before"] = f.read_cut(initial, 9, [10, 21])
    voters = [name for name, shard, _ in f.MEMBERS if shard == 7]
    returning, offline = [name for name in voters if name != leader]
    out["pre_fault"] = {n: progress(cluster, n, 9, before["leader"], before["term"]) for n in voters}
    old_dirs = cluster.db_identity(returning)
    old_ports = [cluster.port(returning, p) for p in (7000, 7001, 7002)]
    out["original_member_storage"] = dict(db_device_inode=old_dirs, endpoints=old_ports)
    out["original_leader"] = before
    for name in (offline, returning):
        cluster.kill(name)
    out["exits"] = {n: dict(pid=cluster.children[n].pid, exit=cluster.children[n].poll())
                    for n in (returning, offline)}
    out["minority"] = [rejected(initial, q) for q in (f.OUTGOING, f.INCOMING)]
    out["healthy_shard8"] = shard8_read(member, root, config)
    started = time.monotonic()
    out["restart"] = cluster.restart_voter(returning)
    out["returning"], out["still_offline"] = returning, offline
    check(old_dirs == cluster.db_identity(returning) and old_ports == out["restart"]["endpoints"],
          "member data directory or endpoint changed")
    current, proof, routes = f.routes(cluster, offline, 0)
    check(proof["voters"] == before["voters"] == [1, 2, 3] and
          (proof["term"] >= before["term"] if current == leader else proof["term"] > before["term"]), proof)
    address = initial if current == leader else stack.enter_context(
        f.gateway(gateway, routes, root, "explicit-rebind", "127.0.0.1:0"))
    out["serving"] = dict(name=current, proof=proof, original_gateway=(address == initial))
    out["v8_after"] = f.read_label_paths(address, 8)
    out["restart_to_verified_v8_seconds"] = time.monotonic() - started
    out["v9_after"] = f.read_cut(address, 9, [10, 21])
    if address == initial:
        check(out["v9_after"]["incarnation"] == out["v9_before"]["incarnation"], "gateway changed")
    out["after_return"] = {n: progress(cluster, n, 9, proof["leader"], proof["term"])
                           for n in (leader, returning)}
    for n, sample in out["after_return"].items():
        check(sample["last_applied"] >= out["pre_fault"][n]["last_applied"], sample)
    out["receipt_retry"] = receipt(address, original, 9)
    check(out["receipt_retry"] == out["receipt_before"], "same-ID retry changed stored receipt")
    new = dict(external_id="16"*16, mutation=f.edge(22))
    out["next_receipt"] = receipt(address, new, 10)
    check(out["next_receipt"]["transaction_id"] != out["receipt_retry"]["transaction_id"], "reused transaction")
    out["v10"] = f.read_cut(address, 10, [10, 21, 22])
    out["v9_after_v10"] = f.read_cut(address, 9, [10, 21])
    out["v8_after_v10"] = f.read_label_paths(address, 8)
    out["final_pair"] = {n: progress(cluster, n, 10, proof["leader"], proof["term"])
                         for n in (leader, returning)}
    for n, sample in out["final_pair"].items():
        check(sample["last_applied"] > out["after_return"][n]["last_applied"], sample)
    absent = cluster.children[offline]
    check(absent.pid == out["exits"][offline]["pid"] and absent.poll() == -9
          and cluster.db_identity(returning) == old_dirs, "absent member or disk changed")
    out["final_offline"] = dict(name=offline, pid=absent.pid, exit=absent.returncode)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--member", required=True, type=Path)
    parser.add_argument("--gateway", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path, help="fresh evidence directory")
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir(exist_ok=False)
    member, gateway = args.member.resolve(), args.gateway.resolve()
    out = dict(member_sha256=f.sha256(member), gateway_sha256=f.sha256(gateway),
               physical_hosts_verified=False, passed=False)
    try:
        with ExitStack() as stack:
            cluster = Native(stack, root, member, progress=True)
            check(len({c.pid for c in cluster.children.values()}) == 5, "expected five distinct members")
            drill(stack, cluster, member, gateway, root, out)
        out["passed"] = True
    finally:
        (root / "quorum-return.json").write_text(json.dumps(out, indent=2))
    print("PASS", root / "quorum-return.json")


if __name__ == "__main__":
    main()
