#!/usr/bin/env python3
"""Kill a replicated coordinator after a durable commit but before its client ACK."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import time

import fixed_read as f
from fixed_overlap import Native, check, http_outcome, marker, witness

MEMBERS = [("meta2", 9, 2), ("meta3", 9, 3), *f.MEMBERS]
MEMBERS.sort(key=lambda member: (member[1], member[2]))
READ_ERRORS = {(503, "outcome_unknown"), (503, "query_unavailable"), (504, "query_deadline")}


def route(cluster, shard, until_at, killed=(), previous_term=0):
    observed = {}

    def progressing():
        voters = [node for _, group, node in MEMBERS if group == shard]
        for name, group, node in MEMBERS:
            if group != shard or name in killed:
                continue
            status = cluster.ready(name)
            if not status:
                continue
            check((status["identity"]["group"], status["identity"]["node"],
                   status["leader"], status["voters"]) == (shard, node, node, voters), status)
            previous = observed.get(name)
            observed[name] = status
            if (previous and status["term"] > previous_term and status["term"] == previous["term"]
                    and status["identity"] == previous["identity"]
                    and status["sequence"] > previous["sequence"]):
                return name, status
        return None

    return f.until(progressing, f"shard {shard} fresh quorum after term {previous_term}", until_at)


def endpoint(cluster, leader, graph=False):
    name, status = leader
    result = dict(identity=status["identity"], endpoint=cluster.port(name, 7001))
    if graph:
        result["graph_endpoint"] = cluster.port(name, 7002)
    return result


def confirm_data_quorums(cluster, data, deadline):
    for name, original in data:
        later = f.until(lambda: f.find_live(cluster, name, original), f"unchanged {name} quorum", deadline)
        yield dict(name=name, before=original, after=later)


def validate_error(response, allowed):
    body = response.get("error", {})
    code = body.get("error", {}).get("code")
    check((response["http"], code) in allowed
          and response == dict(http=response["http"],
                               error={"api": "velagraph.http.preview1", "error": {"code": code}}),
          response)
    return response


def validate_receipt(receipt, external_id, transaction, expected_visible=None):
    visible = receipt.get("status", {}).get("visible")
    check(type(visible) is bool and (expected_visible is None or visible is expected_visible)
          and receipt == dict(type="write", external_id=external_id, transaction_id=transaction,
                              status=dict(type="committed", ordinal="9", visible=visible)), receipt)
    return receipt


def reject_cut(address):
    return {
        way: validate_error(http_outcome(f.open_query, address, 8, query), READ_ERRORS)
        for way, query in (("out", f.OUTGOING), ("in", f.INCOMING))
    }


def check_unaffected_quorums(cluster, controls):
    baselines = []
    for name, original in controls:
        current = cluster.ready(name)
        check(current and current["term"] == original["term"]
              and current["identity"] == original["identity"]
              and current["voters"] == original["voters"], current)
        baselines.append((name, current))
    # Require advancement from observations sampled after the failed requests.
    return list(confirm_data_quorums(cluster, baselines, time.monotonic() + 5))


def remove_data_quorum(addr, cluster, body, txn, old_data, new_data, controls, record):
    follower, = [name for name, group, _ in MEMBERS
                 if group == 7 and name not in (old_data[0], new_data[0])]
    cluster.kill(follower)
    record("data_quorum_removed", target=follower, exit_code=cluster.children[follower].returncode)
    rejected = reject_cut(addr)
    # A surviving coordinator can still distinguish a durable decision from
    # whole-cohort read availability, even for a previously visible edge.
    status = validate_receipt(f.post(addr, "writes:status", body), body["external_id"], txn, False)
    living = check_unaffected_quorums(cluster, controls)
    check(cluster.children[new_data[0]].poll() is None, "data minority process stopped")
    record("data_minority_known_commit")
    return dict(read=rejected, status=status, controls=living, minority=new_data[0])


def run(args, root, cluster, evidence):
    def record(stage, **details):
        stamp = time.monotonic_ns()
        evidence["events"].append(dict(stage=stage, monotonic_ns=stamp, **details))
        return stamp

    start = time.monotonic() + 30
    old = route(cluster, 9, start)
    data = [route(cluster, shard, start) for shard in (7, 8)]
    config = dict(binding=old[1]["binding"], coordinator=endpoint(cluster, old),
                  members=[endpoint(cluster, member, graph=True) for member in data])
    evidence["old"] = dict(name=old[0], status=old[1], routes=config)
    with f.gateway(args.gateway, config, root, "seed", "127.0.0.1:0") as addr:
        check(f.seed_label_fixture(addr) == 8, "unexpected seed version")
        evidence["before"] = f.read_label_paths(addr, 8)

    body = dict(external_id="15" * 16, mutation=f.edge(21))
    evidence["request"] = body
    with ExitStack() as stack:
        witness_dir, process, address = witness(
            stack, root, args.member, "commit-witness", config["coordinator"]["endpoint"],
            coordinator_decision=True,
        )
        proxied = deepcopy(config)
        proxied["coordinator"]["endpoint"] = address
        old_gateway = stack.enter_context(f.gateway(args.gateway, proxied, root, "original", "127.0.0.1:0"))
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        (witness_dir / "armed").touch()
        pending = pool.submit(http_outcome, f.post, old_gateway, "writes:submit", body)
        committed = marker(witness_dir / "held.json", process, pending)
        check((committed["stage"], committed["node"], committed["shard"])
              == ("coordinator_commit", old[1]["leader"], 9), committed)
        txn = bytes(committed["transaction"]).hex()
        check(len(txn) == 32, committed)
        record("commit_held", witness=committed)
        current = cluster.ready(old[0])
        check(current is not None and current["term"] == old[1]["term"], current)
        f.until(lambda: f.find_live(cluster, old[0], current), "old coordinator quorum", time.monotonic() + 2)
        check(not pending.done(), "original Submit already finished before fault")
        fault = record("kill_begin", target=old[0])
        recovery_limit = fault / 1e9 + 30
        cluster.kill(old[0])
        record("coordinator_exited", target=old[0], exit_code=cluster.children[old[0]].returncode)
        check(not pending.done(), "original Submit completed before exit was verified")
        (witness_dir / "release").touch()
        check(marker(witness_dir / "released.json", process) == committed, "lost commit witness")
        record("commit_reply_released")
        evidence["original_submit"] = validate_error(pending.result(timeout=7), {(503, "outcome_unknown")})
        record("original_submit_unknown")
        evidence["old_route_read"] = validate_error(http_outcome(f.open_query, old_gateway, 8, f.OUTGOING),
                                                   READ_ERRORS)

    new = route(cluster, 9, recovery_limit, killed=(old[0],), previous_term=old[1]["term"])
    check(new[1]["binding"] == config["binding"], new)
    replacement = dict(config, coordinator=endpoint(cluster, new))
    evidence["replacement"] = dict(name=new[0], status=new[1], routes=replacement)
    record("replacement_coordinator")

    if args.dual_leader:
        # Start with both live routes, then stop the still-serving data leader
        # while the original durable decision has not been driven to visibility.
        evidence["coordinator_only_routes"] = deepcopy(replacement)
        with f.gateway(args.gateway, replacement, root, "coordinator-only", "127.0.0.1:0") as addr:
            evidence["coordinator_only_before_fault"] = f.read_cut(addr, 8, [10])
            data_leader, known = data[0]
            live = f.until(lambda: f.find_live(cluster, data_leader, known),
                           "data leader still healthy", recovery_limit)
            record("data_kill_begin", target=data_leader, term=live["term"], sequence=live["sequence"])
            cluster.kill(data_leader)
            record("data_leader_exited", target=data_leader, exit_code=cluster.children[data_leader].returncode)
            status = validate_receipt(f.post(addr, "writes:status", body), body["external_id"], txn, False)
            evidence["coordinator_only_status"] = status
            record("coordinator_only_owned_commit")
            evidence["coordinator_only_read"] = reject_cut(addr)
            evidence["coordinator_only_controls"] = check_unaffected_quorums(cluster, [new, data[1]])
            record("coordinator_only_rejected")
        new_data = route(cluster, 7, recovery_limit, killed=(data[0][0],), previous_term=data[0][1]["term"])
        check(new_data[1]["binding"] == config["binding"], new_data)
        replacement = dict(replacement, members=[endpoint(cluster, new_data, graph=True), config["members"][1]])
        evidence["data_leaders"] = {"old": dict(name=data[0][0], status=data[0][1]),
                                    "new": dict(name=new_data[0], status=new_data[1])}
        record("replacement_data_leader")
        evidence["replacement"]["routes"] = replacement
        live_data = [new_data, data[1]]
    else:
        live_data = data
    evidence["data_quorums_after_election"] = list(confirm_data_quorums(cluster, live_data, recovery_limit))
    check(all(cluster.children[name].poll() is None for name, _ in live_data), "a selected data leader exited")

    def elapsed(stage):
        stamp = record(stage)
        check(stamp <= fault + 30_000_000_000, f"{stage} exceeded 30 s from fault")
        return (stamp - fault) / 1e6

    with f.gateway(args.gateway, replacement, root, "replacement", "127.0.0.1:0") as addr:
        # Status is read-only. Check the durable V9 decision before any retry can finish the write.
        status = f.post(addr, "writes:status", body)
        evidence["status_before_retry"] = validate_receipt(status, body["external_id"], txn)
        evidence["decision_recovered_ms"] = elapsed("original_decision_recovered")
        evidence["original_v8"] = f.read_label_paths(addr, 8)
        evidence["v8_recovered_ms"] = elapsed("v8_exact")
        receipt = f.post(addr, "writes:submit", body)
        evidence["visible"] = validate_receipt(receipt, body["external_id"], txn, expected_visible=True)
        evidence["visible_recovered_ms"] = elapsed("original_id_visible")
        check(f.post(addr, "writes:submit", body) == receipt, "duplicate changed original receipt")
        evidence["v9"] = f.read_cut(addr, 9, [10, 21])
        evidence["v8_after_retry"] = f.read_label_paths(addr, 8)
        latest = f.post(addr, "queries:open", dict(read=dict(type="latest"), ttl_millis=60000,
                                                  query=f.OUTGOING, page_size=64))
        check(latest["session"]["version"] == "9" and latest["page"] == evidence["v9"]["outgoing"]["actual"],
              latest)
        f.post(addr, "queries:close", dict(session=latest["session"]))
        evidence["latest_version"] = latest["session"]["version"]

        if args.dual_leader:
            controls = [new, data[1]]
            evidence["data_minority"] = remove_data_quorum(
                addr, cluster, body, txn, data[0], new_data, controls, record)
            return

        follower, = [name for name, group, _ in MEMBERS if group == 9 and name not in (old[0], new[0])]
        cluster.kill(follower)
        record("coordinator_quorum_removed", target=follower, exit_code=cluster.children[follower].returncode)
        evidence["minority_read"] = {
            direction: validate_error(http_outcome(f.open_query, addr, 8, query), READ_ERRORS)
            for direction, query in (("out", f.OUTGOING), ("in", f.INCOMING))
        }
        evidence["minority_status"] = validate_error(
            http_outcome(f.post, addr, "writes:status", body), {(503, "outcome_unknown")})
        evidence["data_quorums_after_rejection"] = list(
            confirm_data_quorums(cluster, [(x["name"], x["after"]) for x in evidence["data_quorums_after_election"]],
                                 time.monotonic() + 5))
        check(cluster.children[new[0]].poll() is None, "coordinator minority process stopped unexpectedly")
        record("minority_rejected")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--member", required=True, type=Path)
    parser.add_argument("--gateway", required=True, type=Path)
    parser.add_argument("--dual-leader", action="store_true",
                        help="also terminate shard 7 leader after coordinator recovery, before any write retry")
    args = parser.parse_args()
    args.member, args.gateway = args.member.resolve(), args.gateway.resolve()
    root = Path(tempfile.mkdtemp(prefix="fixed-coordinator-"))
    print(f"Evidence: {root}", flush=True)
    evidence = dict(environment="single-host loopback processes", events=[], passed=False,
                    member_sha256=f.sha256(args.member), gateway_sha256=f.sha256(args.gateway))
    if args.dual_leader:
        evidence["dual_leader"] = True
    try:
        with ExitStack() as stack:
            cluster = Native(stack, root, args.member, members=MEMBERS)
            evidence["topology"] = [dict(name=name, shard=group, node=node, pid=cluster.children[name].pid,
                                         raft=cluster.port(name, 7000), managed=cluster.port(name, 7001))
                                    for name, group, node in MEMBERS]
            run(args, root, cluster, evidence)
        evidence["passed"] = True
    except Exception as error:
        evidence["failure"] = str(error)
        raise
    finally:
        (root / "coordinator.json").write_text(json.dumps(evidence, indent=2))
    print("PASS", flush=True)


if __name__ == "__main__":
    main()
