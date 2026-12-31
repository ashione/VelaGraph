#!/usr/bin/env python3
"""Audit a temporal mixed benchmark. Exit 0 for a qualifying measurement,
1 for a failed or diagnostic run, 2 for inconsistent data or parameters.
Use --hour to enforce the complete 10k+50 one-hour profile.
"""
import argparse
import csv
import json
import math
import sys
from pathlib import Path

SECOND = 10**9
MS = 10**6


def check(ok, message):
    if not ok:
        raise ValueError(message)


def arrivals(rate, ns):
    return (rate * ns + SECOND - 1) // SECOND


def distribution(q, n, where):
    if not n:
        check(q is None, where + " should be empty")
        return
    check(q and q["N"] == n and q["P50"] <= q["P95"] <= q["P99"], where)


def audit_stream(m, duration, cfg, reads):
    kind = "reads" if reads else "updates"
    t = m[kind]
    windows = m["read_seconds" if reads else "update_seconds"] or []
    rate = cfg["ReadRate" if reads else "UpdateRate"]
    workers = cfg["Concurrency"] if reads else 1
    schedule = t["Schedule"]
    n = arrivals(rate, duration)
    good = t["Successful"]
    check(t["Offered"] == n == t["Attempted"] + t["Unserved"] == good + t["Failed"], kind)
    check(t["Checked"] == good + t["Mismatches"], kind + " checks")
    check(t["Failed"] == sum(t[k] for k in ("Unserved", "Errors", "Timeouts", "Mismatches")), kind + " failures")
    rejected = ("QueueFull", "ExpiredAtRelease", "ExpiredInQueue", "StoppedWriter")
    check(t["Unserved"] == sum(schedule[k] for k in rejected), kind + " rejections")
    check(schedule["Slots"] == max(2 * workers, arrivals(rate, cfg["QueueWindow"])), kind + " queue size")
    check(0 <= schedule["PeakQueued"] <= schedule["Slots"], kind + " queue depth")
    check(len(windows) == (math.ceil(duration / SECOND) if rate else 0), kind + " windows")
    check(sum(x["Verified"] for x in windows) == good, kind + " successes")
    for k in ("Offered", "Errors", "Timeouts", "Mismatches", "Unserved"):
        check(sum(x[k] for x in windows) == t[k], kind + " " + k)
    for k in rejected:
        check(sum(x[k] for x in windows) == schedule[k], kind + " " + k)
    for k in ("MaxScheduleLagNS", "MaxReleaseLagNS"):
        check(max((x[k] for x in windows), default=0) == schedule[k], kind + " " + k)
    attempted_metrics = ("ScheduleLagNS", "QueueWaitNS", "CallNS", "ArrivalToResponseNS")
    distribution(t["ReleaseLagNS"], n, kind + " releases")
    for k in attempted_metrics:
        distribution(t[k], t["Attempted"], kind + " " + k)
    if reads:
        for k in ("PairedGoNS", "PairedRustNS", "PairedDifferenceNS", "EncodeNS", "RoundTripNS", "DecodeNS", "VerifyNS"):
            distribution(t[k], good, k)
        for pair in t.get("FirstPairs", []):
            check(pair["GoNS"] - pair["RustNS"] == pair["DifferenceNS"], "paired difference")
    else:
        check(t["CommitsAcknowledged"] == t["VisibilityProbes"] == sum(x["Probes"] for x in windows), "probes")
        check(good <= t["VisibilityProbes"] <= t["Attempted"], "probe bounds")
        distribution(t["VisibilityNS"], good, "visibility")
        stages = m["write_stages"]
        for k in ("CommitRustNS", "CommitDispatchNS", "CommitRoundTripNS", "ProbeGoNS",
                  "ProbeRustNS", "ProbeDispatchNS", "ProbeRoundTripNS", "ArrivalToVisibleNS"):
            distribution(stages[k], good, k)
        for w in stages["Slowest"] or []:
            check(w["CommitGoNS"] + w["BetweenNS"] + w["ProbeGoNS"] == w["VisibilityNS"], "write pairing")
        if stages["MissedRuns"] <= 8:
            check(sum(x["Count"] for x in stages["FirstMisses"] or []) == t["Unserved"], "miss groups")
    for i, x in enumerate(windows):
        start = i * rate
        label = f"{kind} at second {i}"
        count = min(rate, n - start)
        attempted = count - x["Unserved"]
        check(x["First"] == start and x["Offered"] == count, label + " shape")
        check(x["Unserved"] == sum(x[k] for k in rejected), label + " rejections")
        check(attempted == sum(x[k] for k in ("Verified", "Errors", "Timeouts", "Mismatches")), label + " attempts")
        distribution(x["ReleaseLagNS"], count, label + " releases")
        for k in attempted_metrics:
            distribution(x[k], attempted, label + " " + k)
        for k in (("PairedRustNS",) if reads else ("VisibilityNS", "ArrivalToVisibleNS", "CommitRustNS", "ProbeGoNS", "ProbeRustNS")):
            distribution(x[k], x["Verified"], label + " " + k)
        if reads:
            check(x["DispatchSamples"] == x["Verified"], label + " dispatch")
        if attempted:
            for key, field, rank, limit in (("ScheduleLagNS", "ScheduleOver5ms", 50, 5),
                                            ("ScheduleLagNS", "ScheduleOver50ms", 99, 50),
                                            ("ArrivalToResponseNS", "ResponseOver50ms", 99, 50)):
                within = attempted - x[field]
                check(0 <= within <= attempted and (x[key]["P"+str(rank)] <= limit*MS) ==
                      (within >= (attempted*rank+99)//100), label + " " + field)
    # For whole-second quarter boundaries cross-check both pass/fail decisions
    # with independent exceedance counts, including unstarted requests.
    for name, lo, hi in (("First", 0, duration//4), ("Last", 3*duration//4, duration)):
        q = schedule[name+"QuarterLagNS"]
        if lo % SECOND == hi % SECOND == 0:
            section = windows[lo//SECOND:hi//SECOND]
            size = sum(x["Offered"]-x["Unserved"] for x in section)
            distribution(q, size, kind+" "+name)
            if size:
                for rank, limit in ((50, 5), (99, 50)):
                    within = size-sum(x[f"ScheduleOver{limit}ms"] for x in section)
                    check((q[f"P{rank}"] <= limit*MS) == (within >= (size*rank+99)//100), kind+" quarter threshold")
        elif not t["Unserved"]:
            distribution(q, arrivals(rate, hi)-arrivals(rate, lo), kind+" "+name)
    return {
        "offered": n, "successful": good, "unserved": t["Unserved"],
        "response_over_50ms": sum(x["ResponseOver50ms"] for x in windows),
        "seconds_response_p99_over_50ms": sum(1 for x in windows if (x["ArrivalToResponseNS"] or {}).get("P99", 0) > 50*MS),
        "seconds_schedule_p99_over_50ms": sum(1 for x in windows if (x["ScheduleLagNS"] or {}).get("P99", 0) > 50*MS),
        "last_quarter_lag_ns": schedule["LastQuarterLagNS"], "response_ns": t["ArrivalToResponseNS"],
    }


def audit(data, hour=False):
    w = data["workload"]
    cfg = w["config"]
    issues = []
    if hour:
        check(cfg == dict(Seed=364, Roots=32, Fanout=64, Selectivity=50, FilteredPct=80,
                          HistoricalPct=20, Concurrency=8, ReadRate=10000, UpdateRate=50,
                          Warmup=3*SECOND, Duration=3600*SECOND, Timeout=2*SECOND, QueueWindow=250*MS), "hour profile")
        check(w["matching_per_root"] == 32 and w["initial_edges"] == 2048 and w["initial_vertices"] == 2080, "fixture")
        client = data["resources"]["client"]
        if "max_clock_divergence_s" not in client:
            issues.append("missing wall-clock continuity samples")
        else:
            gap = client["max_clock_divergence_s"]
            check(abs(client["wall_elapsed_s"]-client["elapsed_s"]) <= gap+1e-6, "clock samples")
            check(client["elapsed_s"] >= 3603, "client lifetime")
            if gap > .250:
                issues.append("wall-clock discontinuity")
    if "pause" in data:
        issues.append("diagnostic pause")
    if "error" in data or data["resources"]["client"]["exit_code"] != 0:
        issues.append("runner or client failure")
    start = w["base_version"]
    result = {}
    for phase, duration in (("warmup", cfg["Warmup"]), ("measurement", cfg["Duration"])):
        if not duration:
            continue
        m = w[phase]
        check(not m.get("statistics_error") and m["statistics_stalls"] >= 0, "invalid statistics")
        if m["statistics_stalls"]:
            issues.append(phase+" statistics stalls")
        check(m["peak_read_workers"] <= cfg["Concurrency"], "read concurrency")
        check(abs(m["elapsed_s"]*SECOND-duration-m["drain_ns"]) < 1 and m["drain_ns"] >= 0, "drain")
        check(m["offered"] == m["reads"]["Offered"]+m["updates"]["Offered"], "total arrivals")
        check(abs(m["offered_per_s"] * duration / SECOND - m["offered"]) < 1e-5, "offered rate")
        check(m["failed"] == m["reads"]["Failed"]+m["updates"]["Failed"], "total failures")
        check(abs(m["achieved_per_s"]*m["elapsed_s"]-(m["offered"]-m["failed"])) < 1e-5, "throughput")
        if m["failed"]:
            issues.append(phase+" failures")
        if phase == "measurement":
            check(start == w["measurement_start_version"], "warmup version")
        start += m["updates"]["CommitsAcknowledged"]
        result[phase] = dict(reads=audit_stream(m, duration, cfg, True), updates=audit_stream(m, duration, cfg, False),
                             failed=m["failed"], achieved_per_s=m["achieved_per_s"])
    check(start == w["last_ack_version"], "final version")
    # Each stream rounds its own partial window up. Compare successes per
    # elapsed ns with 99% of planned arrivals per requested ns, exactly.
    requested = cfg["Duration"]
    elapsed = requested + m["drain_ns"]
    if 100 * (m["offered"] - m["failed"]) * requested < 99 * m["offered"] * elapsed:
        issues.append("throughput")
    for kind in ("reads", "updates"):
        if m[kind]["Offered"]:
            lag = m[kind]["Schedule"]["LastQuarterLagNS"]
            if not lag or lag["P50"] > 5*MS or lag["P99"] > 50*MS:
                issues.append(kind+" last quarter")
    result["issues"] = issues
    return result


def timeline(w, out):
    writer = csv.writer(out)
    writer.writerow(["second", "read_ok", "read_missed", "read_failed", "read_gt50ms", "release_p99_ms",
                     "queue_p99_ms", "lag_p99_ms", "arrival_p99_ms", "call_p99_ms", "rust_p99_ms",
                     "mean_go_us", "mean_rust_us", "mean_hist_rust_us", "mean_current_rust_us", "mean_dispatch_us",
                     "go_heap_bytes", "go_gc_cycles", "gc_pause_ge1ms", "runnable_ge1ms",
                     "write_ok", "write_missed", "write_lag_p99_ms", "commit_rust_p99_ms", "probe_go_p99_ms", "visibility_p99_ms"])
    def p99(x, key):
        return x[key]["P99"]/MS if x.get(key) else ""
    updates = w["update_seconds"] or []
    for i, r in enumerate(w["read_seconds"]):
        u = updates[i] if updates else {}
        g = r["Runtime"]
        writer.writerow([i, r["Verified"], r["Unserved"], r["Offered"]-r["Verified"], r["ResponseOver50ms"],
                         *(p99(r, k) for k in ("ReleaseLagNS", "QueueWaitNS", "ScheduleLagNS", "ArrivalToResponseNS", "CallNS", "PairedRustNS")),
                         *(r[k]/1000 for k in ("MeanGoNS", "MeanRustNS", "MeanHistoricalRustNS", "MeanCurrentRustNS", "MeanDispatchNS")),
                         g["HeapObjectsBytes"], g["GCCycles"], g["GCPausesGE1ms"], g["RunnableWaitGE1ms"],
                         u.get("Verified", 0), u.get("Unserved", 0),
                         *(p99(u, k) for k in ("ScheduleLagNS", "CommitRustNS", "ProbeGoNS", "VisibilityNS"))])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--hour", action="store_true", help="require the unmodified 10,000/50 profile and duration")
    parser.add_argument("--timeline", type=Path, help="write per-second CSV to a new file")
    args = parser.parse_args()
    try:
        data = json.loads(args.input.read_text())
        result = audit(data, args.hour)
        if args.timeline:
            with args.timeline.open("x", newline="") as output:
                timeline(data["workload"]["measurement"], output)
        print(json.dumps(result, indent=2))
        return int(bool(result["issues"]))
    except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
        print("invalid data:", error, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
