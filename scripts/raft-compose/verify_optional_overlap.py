#!/usr/bin/env python3
"""Check both optional five-container overlap runs against independent CI inputs."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re

import fixed_overlap as scenario
import verify_hosted_evidence as gate
from verify_hosted_evidence import require

DIRECTIONS = ("outgoing", "incoming")


def traffic(r, times):
    window = r["traffic_recovery"]
    start, stop = window["retry_start_ns"], window["retry_finish_ns"]
    require(type(start) is int and type(stop) is int and
            times["replacement_leader"] <= start < stop == times["original_id_visible"], "retry interval")
    require(set(window["first_ms"]) == set(r["traffic_fixture"]) == set(DIRECTIONS), "directions")
    stages = ("before", "old_exited", "recovered", "minority")
    addresses, owners = {}, {}
    counts, overlaps = {}, {}
    for direction in DIRECTIONS:
        query, rows = scenario.page_case([10], reverse=direction == "incoming")
        require(r["traffic_fixture"][direction] == dict(query=query, expected=rows), "fixture")
        samples = [s for s in r["read_traffic"] if s["direction"] == direction]
        require(0 < len(samples) <= 1024, "attempt bound")
        last, position = 0, -1
        tally = Counter()
        first, concurrent = [], 0
        for s in samples:
            phase, status = s["stage"], s["http"]
            t0, t1 = s["start_ns"], s["finish_ns"]
            opened, responded = s.get("open_start_ns"), s.get("open_finish_ns")
            require(all(type(t) is int for t in (t0, opened, responded, t1))
                    and stages.index(phase) >= position and last <= t0 <= opened < responded <= t1,
                    "missing or inconsistent open interval")
            position, last = stages.index(phase), t1
            require(addresses.setdefault(phase, s["address"]) == s["address"], "traffic endpoint")
            lo = times[("original_leader", "leader_exited", "replacement_leader", "minority_rejected")[position]]
            require(t0 >= lo, "premature stage")
            if status == 200:
                require(phase in ("before", "recovered") and s["page"] == gate.page(rows)
                        and s["incarnation"] and "error" not in s, "unexpected or partial page")
                require(owners.setdefault(phase, s["incarnation"]) == s["incarnation"],
                        "loaded read gateway changed during phase")
                closing, closed = s.get("close_start_ns"), s.get("close_finish_ns")
                require(type(closing) is int and type(closed) is int and responded <= closing < closed <= t1,
                        "missing or inconsistent close interval")
                if phase == "recovered":
                    if not first:
                        require(t1 <= times["quorum_loss_check_started"], "first response after quorum-loss check")
                        require(t1 - times["kill_begin"] < 30_000_000_000, "session recovery time")
                    first.append(responded)
                    concurrent += int(max(start, opened) < min(stop, responded))
                elif t1 < times["kill_begin"]:
                    tally["before_kill"] += 1
            else:
                require(set(s) == {"stage", "address", "direction", "start_ns", "finish_ns",
                                   "open_start_ns", "open_finish_ns", "http", "error"}
                        and gate.error_only(status, s["error"]), "capacity, partial reply or unexpected HTTP error")
                if phase == "old_exited" and t1 <= times["replacement_leader"]:
                    tally["rejected_before_rebind"] += 1
            tally[f"{phase}/{status}"] += 1
        require(tally["before_kill"] and first and concurrent, "no successful read overlapping original-ID retry")
        elapsed = (min(first) - times["kill_begin"]) / 1e6
        require(0 < elapsed < 30000 and elapsed == window["first_ms"][direction], "loaded recovery time")
        require(tally["rejected_before_rebind"] and any(s["stage"] == "minority" for s in samples),
                "missing rejected phase")
        counts[direction], overlaps[direction] = dict(tally), concurrent
    require(all(s["direction"] in DIRECTIONS for s in r["read_traffic"]), "unrecognized direction")
    require(addresses["before"] == addresses["old_exited"] != addresses["recovered"]
            == addresses["minority"], "missing or mixed routes")
    return dict(counts=counts, overlapping_successes=overlaps, first_ms=window["first_ms"])


def retained(r, events):
    old = r["retained_page_after_exit"]
    require(old == r["retained_page_after_commit"] == r["retained_page_at_minority"], "retained V8 changed")
    owner = events["v8_page_owner_open"]["incarnation"]
    require(owner and owner != r["v9"]["incarnation"], "page owners")
    for d in DIRECTIONS:
        for version, ids, data, incarnation in ((8, [10], old, owner), (9, [9, 10], r["v9_pages"], r["v9"]["incarnation"])):
            query, rows = scenario.page_case(ids, reverse=d == "incoming")
            pages = data[d]["pages"]
            require(data[d]["expected"] == rows and len(pages) == len(rows), "missing pages")
            session, cursor = pages[0]["session"], None
            require(session["version"] == str(version) and session["incarnation"] == incarnation, "session")
            for index, reply in enumerate(pages):
                cursor = scenario.verify_page(reply, query, session, rows, index, cursor)
        for key in ("old_token_on_replacement", "new_token_on_original"):
            require(r[key][d] == dict(http=410, error=dict(api="velagraph.http.preview1",
                                                           error=dict(code="session_unavailable"))), "foreign cursor")
    return dict(v8_pages_per_direction=2, v9_pages_per_direction=4, foreign_cursor_http=410)


def audit(path, mode, build):
    r = gate.load(path)
    is_load = mode == "read-traffic"
    require(r["environment"] == "single-host Docker Compose" and "failure" not in r,
            "failed or non-Compose run")
    load_keys = {"read_traffic", "traffic_recovery", "traffic_fixture"}
    page_keys = {"retained_page", "retained_page_after_exit", "retained_page_after_commit",
                 "retained_page_at_minority", "v9_pages", "new_token_on_original", "old_token_on_replacement"}
    require((load_keys | page_keys | {"reply_schedule"}) & r.keys() == (load_keys if is_load else page_keys)
            and (is_load or r["retained_page"] is True), "wrong overlap variant")
    gate.verify_build([r], build.revision, build.tree, build.actions_run,
                      build.member_sha256, build.gateway_sha256)
    require(r["image_id"] == build.image_id, "unexpected runtime image")
    containers = gate.containers(r["members"])
    read, write = gate.overlap(r, path.parent, variant=mode)
    events = {e["stage"]: e for e in r["events"]}
    receipt = events["original_id_visible"]["receipt"]
    require(receipt == r["duplicate_receipt"], "duplicate changed receipt")
    require(r["minority"]["version"] == 12, "wrong minority cut")
    times = {key: event["monotonic_ns"] for key, event in events.items()}
    extra = traffic(r, times) if is_load else retained(r, events)
    return containers, dict(read_seconds=read, retry_seconds=write,
                            minority_http=r["minority"]["rejected"]["http"], **extra)


def verify(args, *, default_root=None):
    require(re.fullmatch("[0-9a-f]{40}", args.revision), "invalid revision")
    require(re.fullmatch("sha256:[0-9a-f]{64}", args.image_id), "invalid image")
    seen, results = set(), {}
    for mode in ("read-traffic", "retained-page"):
        path = gate.only(args.folder / mode, "fixed-overlap-*/overlap.json")
        ids, results[mode] = audit(path, mode, args)
        require(ids.isdisjoint(seen), "reused containers")
        seen.update(ids)
    summary = dict(revision=args.revision, tree=args.tree, actions_run=args.actions_run,
                   member_sha256=args.member_sha256, gateway_sha256=args.gateway_sha256,
                   image_id=args.image_id, physical_hosts_verified=False, results=results)
    if default_root is not None:
        require(not default_root.samefile(args.folder), "extract the two artifacts separately")
        default = gate.verify(default_root, args.revision, tree=args.tree, actions_run=args.actions_run,
                              member_sha=args.member_sha256, gateway_sha=args.gateway_sha256,
                              image_id=args.image_id, excluded_containers=seen)
        default["network_cut"] = gate.network_cut(default_root, args.revision, args.tree, args.actions_run,
                                                  args.member_sha256, args.gateway_sha256)
        summary["default"] = default
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="extracted fixed-variants artifact")
    parser.add_argument("--with-default", type=Path, metavar="DIR",
                        help="also require the same job's fixed-compose artifact including native network cut")
    for flag in ("revision", "tree", "member-sha256", "gateway-sha256", "image-id"):
        parser.add_argument("--" + flag, required=True)
    parser.add_argument("--actions-run", nargs=2, required=True, metavar=("RUN", "ATTEMPT"))
    args = parser.parse_args()
    try:
        print(json.dumps(verify(args, default_root=args.with_default), indent=2))
    except (OSError, ValueError, KeyError, TypeError, IndexError, StopIteration, OverflowError) as exc:
        parser.exit(1, f"Invalid overlap evidence: {exc}\n")


if __name__ == "__main__":
    main()
