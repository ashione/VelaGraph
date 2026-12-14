#!/usr/bin/env python3
"""Recover a prepared, undecided cross-shard edge after its submitting gateway exits."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from copy import deepcopy
from http.client import RemoteDisconnected
import json
from pathlib import Path
import signal
import tempfile
import time

import fixed_read as f
from fixed_overlap import Native, check, http_outcome, marker, witness


def latest(peer, version, ids):
    for query, origin, end in [(f.OUTGOING, f.SOURCE, f.TARGET), (f.INCOMING, f.TARGET, f.SOURCE)]:
        result = f.post(peer, "queries:open", dict(read=dict(type="latest"), ttl_millis=60000,
                                                  query=query, page_size=64))
        check(result["session"]["version"] == str(version) and result["query"] == query, result)
        expected = dict(rows=f.paths(ids, origin, end), total=len(ids), offset=0,
                        next=None, completeness="unverified")
        check(result["page"] == expected, result)
        f.post(peer, "queries:close", dict(session=result["session"]))


def run(member, gateway, root):
    with ExitStack() as stack:
        cluster = Native(stack, root, member)
        _, leader, config = f.routes(cluster, None, 0)
        peer = stack.enter_context(f.gateway(gateway, config, root, "peer", "127.0.0.1:0"))
        check(f.seed_label_fixture(peer) == 8, "seed must be visible through V8")
        pinned = f.open_query(peer, 8, f.OUTGOING)
        f.read_cut(peer, 8, [10])
        check(pinned["session"]["version"] == "8" and
              pinned["page"]["rows"] == f.paths([10], f.SOURCE, f.TARGET), pinned)

        routed = deepcopy(config)
        directory, proxy, routed["members"][0]["endpoint"] = witness(
            stack, root, member, "participant", config["members"][0]["endpoint"])
        owner, process = stack.enter_context(
            f.gateway_process(gateway, routed, root, "owner", "127.0.0.1:0"))
        write = dict(external_id="15" * 16, mutation=f.edge(21))
        (directory / "armed").touch()
        with ThreadPoolExecutor(max_workers=1) as pool:
            started = time.monotonic()
            call = pool.submit(f.post, owner, "writes:submit", write)
            held = marker(directory / "held.json", proxy, call)
            check(held["stage"] == "prepared" and held["shard"] == 7
                  and held["node"] == leader["leader"], held)
            pending = dict(type="write", external_id=write["external_id"],
                           transaction_id=bytes(held["transaction"]).hex(), status=dict(type="pending"))
            check(f.post(peer, "writes:status", write) == pending, "expected same admitted undecided plan")
            check(not call.done(), "submit returned before the cut")
            process.kill()
            check(process.wait(timeout=3) == -signal.SIGKILL, "owner did not exit on SIGKILL")
            elapsed = time.monotonic() - started
            # The witness cannot return the reply or hit its own four-second deadline before this cut.
            check(elapsed < 4 and not (directory / "released.json").exists(), "prepare barrier expired")
            (directory / "release").touch()
            try:
                result = call.result(timeout=6)
            except (RemoteDisconnected, ConnectionResetError) as error:
                disconnect = type(error).__name__
            else:
                raise AssertionError(f"original Submit unexpectedly returned {result}")

        check(f.post(peer, "writes:status", write) == pending, "owner exit changed the decision")
        latest(peer, 8, [10])
        changed = dict(external_id=write["external_id"], mutation=f.edge(22))
        conflict = http_outcome(f.post, peer, "writes:submit", changed)
        check(conflict == dict(http=409, error={"api": "velagraph.http.preview1",
                                                "error": {"code": "identity_mismatch"}}), conflict)
        check(f.post(peer, "writes:status", write) == pending, "conflict changed the original plan")
        receipt = dict(pending, status=dict(type="committed", ordinal="9", visible=True))
        for action in ["writes:submit", "writes:status", "writes:submit"]:
            actual = f.post(peer, action, write)
            check(actual == receipt, (action, actual, receipt))
        latest(peer, 9, [10, 21])
        f.read_cut(peer, 9, [10, 21])
        fetch = dict(session=pinned["session"], query=f.OUTGOING, cursor=None, page_size=64)
        old = f.post(peer, "queries:fetch", fetch)
        check(old["session"] == pinned["session"] and old["page"] == pinned["page"], old)
        f.post(peer, "queries:close", dict(session=pinned["session"]))
        return dict(ready=held, original_client=disconnect, kill_signal="SIGKILL",
                    submit_to_exit_ms=round(elapsed*1000, 2), pending_before_and_after=pending,
                    conflict=conflict, receipt_after_retry_status_replay=receipt,
                    pinned_v8_edges=[10], latest_v9_out_and_in=[10, 21])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("member", "gateway"):
        parser.add_argument("--" + arg, required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="vela-prepared-exit-") as temporary:
        print(json.dumps(run(args.member.resolve(), args.gateway.resolve(), Path(temporary)), sort_keys=True))
