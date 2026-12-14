#!/usr/bin/env python3
"""Check fixed-read ownership during a real leader change on one test host."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import tempfile
from threading import Barrier
import time
from urllib.error import HTTPError

import fixed_read as f
from fixed_overlap import Native

QUERY = dict(partition=7, text="g.V(1).out('knows').out('mentors').path()")
STALE_ROUTE = {(503, "query_unavailable"), (503, "outcome_unknown"), (504, "query_deadline")}
WRONG_OWNER = {(410, "session_unavailable")}


def exact_rows(edge_ids):
    return [
        dict(type="path", elements=[
            dict(type="vertex", **f.SOURCE), dict(type="edge", partition=7, id="10"),
            dict(type="vertex", **f.TARGET), dict(type="edge", partition=8, id=str(i)),
            dict(type="vertex", **f.TEAM),
        ]) for i in edge_ids
    ]


def open_fixed(address, version, page_size):
    return f.post(address, "queries:open", dict(read=dict(type="exact", version=str(version)),
                  ttl_millis=60000, query=QUERY, page_size=page_size))


def continuation(reply):
    return dict(session=reply["session"], query=QUERY, cursor=reply["page"]["next"], page_size=1)


def page_receipt(reply, version, rows, offset, size):
    page = reply["page"]
    next_cursor = page["next"]
    expected = dict(rows=rows[offset:offset + size], total=len(rows),
                    offset=offset, next=next_cursor, completeness="unverified")
    if (reply["session"]["version"] != str(version) or reply["query"] != QUERY or page != expected
            or (offset + size < len(rows)) != (isinstance(next_cursor, str) and bool(next_cursor))
            or (offset + size >= len(rows) and next_cursor is not None)):
        raise RuntimeError(f"wrong fixed page at V{version}, offset {offset}, expected {expected}")
    return dict(version=version, rows=page["rows"], offset=offset,
                total=page["total"], has_next=next_cursor is not None)


def rejected(action, allowed):
    try:
        action()
    except HTTPError as error:
        with error:
            body = json.load(error)
        code = body.get("error", {}).get("code")
        if ((error.code, code) not in allowed
                or body != {"api": "velagraph.http.preview1", "error": {"code": code}}):
            raise RuntimeError(f"wrong typed query rejection: {error.code} {body}") from error
        return dict(http=error.code, code=code)
    raise RuntimeError("query succeeded instead of rejecting the route or owner")


def drill(root, service, cluster, placement=None):
    old_rows = exact_rows([10, 14])
    new_rows = exact_rows([10, 14, 16])
    with ExitStack() as stack, ExitStack() as first_owner:
        leader, old_status, old_routes = f.routes(cluster, None, 0)
        old = first_owner.enter_context(f.gateway(service, old_routes, root, "before", "127.0.0.1:0"))
        version = f.seed_label_fixture(old)
        opened_a = open_fixed(old, version, 1)
        before = page_receipt(opened_a, version, old_rows, 0, 1)
        if placement:
            inventory_before = placement("before", old_routes, version)
            labels_before = f.read_label_paths(old, version)

        # Check that the run is killing the exact original live leader.
        last_status = f.until(lambda: f.find_live(cluster, leader, old_status),
                              "original leader in its observed term", time.monotonic() + 5)
        if last_status["identity"] != old_status["identity"]:
            raise RuntimeError("serving identity changed before the failure")
        cluster.kill(leader)
        killed = time.monotonic()
        replacement, new_status, new_routes = f.routes(cluster, leader, old_status["term"])
        if (replacement == leader or old_routes["members"][1] != new_routes["members"][1]
                or old_routes["coordinator"] != new_routes["coordinator"]
                or old_routes["binding"] != new_routes["binding"]):
            raise RuntimeError("expected only the required shard leader route to change")
        new = stack.enter_context(f.gateway(service, new_routes, root, "replacement", "127.0.0.1:0"))
        # Both gateways listen on separate sockets, one with the unchanged stale
        # configured route, the other with the independently witnessed leader.
        pair = Barrier(2)

        def at_same_gate(action):
            pair.wait(timeout=3)
            return action()

        with ThreadPoolExecutor(max_workers=2) as worker:
            stale = worker.submit(at_same_gate, lambda: rejected(lambda: open_fixed(old, version, 1), STALE_ROUTE))
            fresh = worker.submit(at_same_gate, lambda: (open_fixed(new, version, 1), time.monotonic()))
            opened_b, opened_at = fresh.result(timeout=10)
            stale_open = stale.result(timeout=10)
        first = page_receipt(opened_b, version, old_rows, 0, 1)
        if old == new or opened_a["session"]["incarnation"] == opened_b["session"]["incarnation"]:
            raise RuntimeError("expected two distinct gateway incarnations")
        a_to_b = rejected(lambda: f.post(new, "queries:fetch", continuation(opened_a)), WRONG_OWNER)
        b_to_a = rejected(lambda: f.post(old, "queries:fetch", continuation(opened_b)), WRONG_OWNER)
        first_owner.close()

        newer = f.submit(new, 16, f.edge(16, f.TARGET, f.TEAM, "mentors"))
        if newer != version + 1:
            raise RuntimeError(f"unexpected next version: {newer}")
        now = open_fixed(new, newer, 64)
        current = page_receipt(now, newer, new_rows, 0, 64)
        again = f.post(new, "queries:fetch", continuation(opened_b))
        if again["session"] != opened_b["session"]:
            raise RuntimeError("replacement gateway changed the pinned session")
        second = page_receipt(again, version, old_rows, 1, 1)
        combined = {}
        if placement:
            labels_after = f.read_label_paths(new, version)
            inventory_after = placement("after", new_routes, version)
            # The held cursor was already verified against the same V8 page
            # before removing quorum. Check it again only after a new open
            # fails, while the healthy shard still proves fresh readiness.
            quorum_loss = f.verify_quorum_loss(new, cluster, leader, replacement)
            held = f.post(new, "queries:fetch", continuation(opened_b))
            if held["session"] != opened_b["session"]:
                raise RuntimeError("quorum loss changed the pinned session")
            after_loss = page_receipt(held, version, old_rows, 1, 1)
            combined = dict(placement=dict(before=inventory_before, after=inventory_after),
                            label_paths=dict(before=labels_before, after=labels_after),
                            quorum_loss=quorum_loss, retained_after_quorum_loss=after_loss)
        f.post(new, "queries:close", dict(session=opened_b["session"]))
        f.post(new, "queries:close", dict(session=now["session"]))
        return dict(
            old_node=leader, new_node=replacement, old_term=old_status["term"], new_term=new_status["term"],
            distinct_ingress=True, same_retained_shard_route=True, routes_before=old_routes, routes_after=new_routes,
            old_new_open=stale_open, old_cursor_to_replacement=a_to_b, replacement_cursor_to_old=b_to_a,
            before=before, recovered_first=first, recovered_second=second, current=current,
            kill_to_replacement_first_seconds=opened_at - killed, **combined,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--member", type=Path, required=True)
    parser.add_argument("--gateway", type=Path, required=True)
    options = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="velagraph-fixed-two-ingress-"))
    print(f"Evidence directory: {root}", flush=True)
    result = dict(environment="single-host loopback", physical_hosts_verified=False,
                  automatic_gateway_routing_verified=False)
    try:
        result.update(revision=subprocess.check_output(
            ["git", "-C", Path(__file__).resolve().parent, "rev-parse", "HEAD"], text=True).strip(),
            member_sha256=f.sha256(options.member), gateway_sha256=f.sha256(options.gateway))
        with ExitStack() as members:
            cluster = Native(members, root, options.member.resolve())
            result.update(drill(root, options.gateway.resolve(), cluster))
        result["status"] = "passed"
    except Exception as exc:
        result.update(status="failed", error=str(exc))
        raise
    finally:
        (root / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    print(f"PASS: stale route {result['old_new_open']['http']}, wrong owners 410, pinned V{result['before']['version']}")


if __name__ == "__main__":
    main()
