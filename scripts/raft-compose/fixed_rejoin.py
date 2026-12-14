#!/usr/bin/env python3
"""Prove a second leader loss after the first voter reopens its original disk."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import tempfile
import time
from urllib.error import HTTPError

import fixed_read as f
from fixed_overlap import Native, check


def accept_rejoin(sample, previous, old_status, serving, pid, version):
    """Accept progressing local evidence only for the expected restarted follower."""
    if sample is None:
        return None, False
    check(sample["pid"] == pid and sample["identity"] == old_status["identity"]
          and sample["voters"] == old_status["voters"], f"wrong reopened voter: {sample}")
    check(type(sample["sequence"]) is int and sample["sequence"] > 0
          and type(sample["prefix"]) is int and sample["prefix"] <= version,
          f"invalid local sample: {sample}")
    if sample["term"] < serving["term"]:
        return None, False
    check(sample["term"] == serving["term"] and sample["leader"] == serving["leader"],
          f"unexpected election before second fault: {sample}")
    if sample["prefix"] < version:
        return None, False
    if previous is not None:
        check(sample["sequence"] >= previous["sequence"], f"local sequence regressed: {sample}")
    return sample, previous is not None and sample["sequence"] > previous["sequence"]


def wait_rejoin(cluster, old, old_status, serving, pid, version):
    previous = None

    def probe():
        nonlocal previous
        earlier = previous
        previous, advanced = accept_rejoin(cluster.rejoin(old), previous,
                                           old_status, serving, pid, version)
        return [earlier, previous] if advanced else None

    return f.until(probe, "reopened follower at exact prefix", time.monotonic() + 15)


def reject_dead_route(address):
    try:
        result = f.open_query(address, 9, f.OUTGOING)
    except HTTPError as error:
        body = json.load(error)
        code = body.get("error", {}).get("code")
        allowed = {(503, "outcome_unknown"), (503, "query_unavailable"), (504, "query_deadline")}
        check((error.code, code) in allowed and
              body == {"api": "velagraph.http.preview1", "error": {"code": code}}, body)
        return dict(http=error.code, error=body)
    raise RuntimeError(f"fresh V9 read succeeded via the killed route: {result}")


def run(gateway, root, cluster, evidence):
    old, before, config = f.routes(cluster, None, 0)
    evidence["original"] = dict(name=old, sample=before, config=config)
    with f.gateway(gateway, config, root, "before", "127.0.0.1:0") as address:
        check(f.seed_label_fixture(address) == 8, "expected V8")
        evidence["v8_before"] = f.read_label_paths(address, 8)
        hot = f.until(lambda: f.find_live(cluster, old, before), "original leader", time.monotonic() + 5)
        evidence["original"]["before_stop"] = hot
    first_stop = time.monotonic()
    cluster.kill(old)
    receipt_body = dict(external_id="15" * 16, mutation=f.edge(21))
    middle, serving, config = f.routes(cluster, old, before["term"])
    check(old != middle and serving["voters"] == before["voters"], "initial replacement changed roster")
    evidence["first_replacement"] = dict(name=middle, sample=serving, config=config)
    with f.gateway(gateway, config, root, "first-change", "127.0.0.1:0") as address:
        evidence["v8_first"] = f.read_label_paths(address, 8)
        evidence["first_stop_to_v8_seconds"] = time.monotonic() - first_stop
        receipt = f.post(address, "writes:submit", receipt_body)
        check(receipt["external_id"] == receipt_body["external_id"] and receipt["transaction_id"]
              and receipt["status"] == dict(type="committed", ordinal="9", visible=True), receipt)
        evidence["between_failures_write"] = receipt
        evidence["v9_first"] = f.read_cut(address, 9, [10, 21])
        restarted = cluster.restart_voter(old)
        evidence["reopen"] = restarted
        evidence["reopened_follower"] = wait_rejoin(cluster, old, before, serving, restarted["new_pid"], 9)
        # Before the second fault, establish that the original second leader is
        # still in charge. The restarted voter is necessary for any next quorum.
        hot = f.until(lambda: f.find_live(cluster, middle, serving),
                      "second victim still leads", time.monotonic() + 5)
        evidence["first_replacement"]["before_stop"] = hot
        second_stop = time.monotonic()
        cluster.kill(middle)
        # Reject partial success without adding this dead-route round trip to
        # the measurement for recovery. Keep the old gateway running for the probe.
        with ExitStack() as after:
            last, final, config = f.routes(cluster, middle, serving["term"])
            check(last != middle and final["voters"] == before["voters"], "second replacement changed roster")
            evidence["second_replacement"] = dict(name=last, sample=final, config=config)
            recovered = after.enter_context(f.gateway(gateway, config, root, "second-change", "127.0.0.1:0"))
            evidence["v9_second"] = f.read_cut(recovered, 9, [10, 21])
            evidence["second_stop_to_v9_seconds"] = time.monotonic() - second_stop
            evidence["dead_route"] = reject_dead_route(address)
            evidence["v8_second"] = f.read_label_paths(recovered, 8)
            retry = f.post(recovered, "writes:submit", receipt_body)
            check(retry == receipt, f"replay changed original receipt: {retry}")
            evidence["same_id_retry"] = retry
            latest = f.post(recovered, "queries:open", dict(read=dict(type="latest"),
                            ttl_millis=60000, query=f.OUTGOING, page_size=64))
            check(latest["session"]["version"] == "9"
                  and latest["page"] == evidence["v9_second"]["outgoing"]["actual"], latest)
            f.post(recovered, "queries:close", dict(session=latest["session"]))
            evidence["minority"] = f.verify_quorum_loss(recovered, cluster, middle, last)
    check(all(0 < evidence[key] <= 30 for key in
              ("first_stop_to_v8_seconds", "second_stop_to_v9_seconds")), "recovery exceeded 30 s")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--member", required=True, type=Path)
    parser.add_argument("--gateway", required=True, type=Path)
    args = parser.parse_args()
    member, gateway = args.member.resolve(), args.gateway.resolve()
    root = Path(tempfile.mkdtemp(prefix="fixed-rejoin-"))
    print(f"Evidence: {root}", flush=True)
    evidence = dict(environment="single-host loopback processes", physical_hosts_verified=False,
                    member_sha256=f.sha256(member), gateway_sha256=f.sha256(gateway), passed=False)
    try:
        with ExitStack() as stack:
            cluster = Native(stack, root, member)
            evidence["initial_processes"] = {n: process.pid for n, process in cluster.children.items()}
            check(len(set(evidence["initial_processes"].values())) == 5, "need five isolated processes")
            run(gateway, root, cluster, evidence)
        evidence["passed"] = True
    except Exception as error:
        evidence["failure"] = str(error)
        raise
    finally:
        (root / "rejoin-evidence.json").write_text(json.dumps(evidence, indent=2))
    print("PASS", flush=True)


if __name__ == "__main__":
    main()
