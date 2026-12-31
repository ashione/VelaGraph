#!/usr/bin/env python3
"""Cross-check bounded trace evidence against an unchanged soak audit."""
import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path

from check_temporal_soak import audit, check, SECOND

HTTP = ("GetConnNS", "WriteNS", "FirstByteNS", "DownloadNS")
RUST = ("DispatchNS", "RustParseNS", "RustNS", "RustSerializeNS", "RustResumeNS")
REJECTIONS = {"full": "QueueFull", "expired-at-release": "ExpiredAtRelease",
              "expired-in-queue": "ExpiredInQueue", "stopped": "StoppedWriter"}


def partitions(p):
    check(sum(p[k] for k in HTTP) == p["RoundTripNS"], "HTTP partition")
    check(p["GoNS"] >= p["EncodeNS"] + p["RoundTripNS"] + p["DecodeNS"], "SDK partition")


def due_second(p, m, config, offset):
    read = p["Kind"] == "read"
    base = offset if read else offset + m["reads"]["Offered"]
    rate = config["ReadRate" if read else "UpdateRate"]
    i = p["RequestID"] - base - 1
    check(0 <= i < m["reads" if read else "updates"]["Offered"], "request ID")
    check(p["DueNS"] == i * SECOND // rate, "request schedule")
    return i // rate


def validate_sample(p, lane, m, config, offset):
    check((p["Kind"], p["Worker"]) == lane, "cross-worker sample")
    token = p["RequestID"] * 2 + (p["Kind"] == "commit")
    check(p["ID"] == token and p["ServerID"] in (0, token), "trace echo")
    if p["ReceiptID"]:
        check(p["ServerID"] == p["ReceiptID"] == token, "send receipt")
        check(min(p["ToWriteNS"], p["SendNS"]) >= 0, "socket intervals")
    else:
        check(p["ToWriteNS"] == p["SendNS"] == -1, "invented send")
    check(p["ReleaseLagNS"] >= 0 and p["QueueNS"] >= 0 and
          p["StartLagNS"] >= p["ReleaseLagNS"] + p["QueueNS"], "pickup timeline")
    if min(p[k] for k in HTTP) >= 0:
        partitions(p)
    if p["RustHandlerNS"] >= 0:
        check(p["RustStartUnixNS"] > 0 and p["ServerID"] == token, "handler anchor")
        if min(p[k] for k in RUST) >= 0:
            check(sum(p[k] for k in RUST) <= p["RustHandlerNS"], "handler partition")
    return due_second(p, m, config, offset)


def validate_phase(m, cfg, offset):
    t = m["trace"]
    r, u = m["reads"], m["updates"]
    lanes, selected, misses = t["Lanes"], t["Seconds"], t["FirstMisses"] or []
    count = cfg["Concurrency"]
    expected = {("read", i) for i in range(count)}
    if cfg["UpdateRate"]:
        expected.update({("commit", count), ("probe", count)})
    check(len(lanes) == len(expected) and {(l["Kind"], l["Worker"]) for l in lanes} == expected,
          "trace lanes")
    n = len(m["read_seconds"])
    check(t["StartUnixNS"] > 0 and selected == sorted(set(selected)) and
          selected[0] == 0 and selected[-1] == n-1 and len(selected) <= 66+len(lanes), "trace bounds")

    def rank(i):
        b = m["read_seconds"][i]
        lost = b["Unserved"] + (m["update_seconds"][i]["Unserved"] if cfg["UpdateRate"] else 0)
        return -lost, -(b["ArrivalToResponseNS"] or {}).get("P99", 0)

    check(set(sorted(range(n), key=rank)[:64]).issubset(selected), "loss and P99 priority")
    totals = {k: Counter() for k in ("read", "commit", "probe")}
    samples = {}
    for l in lanes:
        lane = l["Kind"], l["Worker"]
        c = l["Counts"]
        check(all(v >= 0 for v in c.values()), "negative aggregate")
        check(c["Complete"] <= c["Receipts"] <= c["ServerMatched"] <= c["Succeeded"] <= c["Calls"]
              and c["Complete"] <= c["HTTPComplete"] <= c["Succeeded"]
              and c["WrongReceipt"]+c["Receipts"] <= c["ServerMatched"], "trace coverage")
        totals[lane[0]].update(c)
        partitions(c)
        seen = set()
        for category in ("Samples", "LongestArrival", "LongestSend"):
            points = (l[category] or []) if category == "Samples" else [l[category]]
            for p in points:
                if category != "Samples" and not p["ID"]:
                    check(not c["Receipts" if category == "LongestSend" else "Succeeded"], "missing maximum")
                    continue
                i = validate_sample(p, lane, m, cfg, offset)
                if category == "Samples":
                    check(i in selected and i not in seen, "invalid scheduled second")
                    seen.add(i)
                if category == "LongestSend":
                    check(p["ReceiptID"], "unpaired send maximum")
                check(samples.setdefault(p["ID"], p) == p, "inconsistent sample identity")
    for kind, calls, good in (("read", r["Attempted"], r["Successful"]),
                              ("commit", u["Attempted"], u["CommitsAcknowledged"]),
                              ("probe", u["VisibilityProbes"], u["Successful"])):
        check(totals[kind]["Calls"] == calls and totals[kind]["Succeeded"] == good, kind + " calls")
    for pair in r.get("FirstPairs", []):
        point = samples.get(pair["RequestID"] * 2)
        if point is not None:
            check(all(point.get(k) == pair[k] for k in ("Version", "GoNS", "RustNS")), "trace pair")
    missed = Counter()
    ids = {p["RequestID"] for p in r.get("FirstPairs", [])}
    for p in misses:
        kind, reason = p["Kind"], p["Reason"]
        check(kind in ("read", "commit") and reason in REJECTIONS, "unknown rejection")
        sec = due_second(p, m, cfg, offset)
        check(p["RequestID"] not in ids and not any(p["RequestID"]*2 + j in samples for j in (0, 1)),
              "missed request also served")
        ids.add(p["RequestID"])
        missed[kind, sec, reason] += 1
        series = m["read_seconds" if kind == "read" else "update_seconds"]
        check(missed[kind, sec, reason] <= series[sec][REJECTIONS[reason]], "miss count")
        late = p["ReleaseLagNS"] if reason == "expired-at-release" else p["PickupLagNS"]
        if reason.startswith("expired"):
            check(0 < cfg["QueueWindow"] <= late, "age bound")
    for kind, stream in (("read", r), ("commit", u)):
        check(sum(1 for p in misses if p["Kind"] == kind) == min(128, stream["Unserved"]), "miss cap")
    return totals, sorted(samples.values(), key=lambda p: (p["DueNS"], p["ID"]))


# These supplemental checks do not affect the latency or loss qualification.
PHASE_NAMES = ("Encode", "WriterLock", "Prepare", "Write", "IntervalIndex", "RevisionCache")
EXTRA = ("WALSync", "IndexLock", "Other")
# Raw counters in X-Velagraph-Rocks-Ns order. WalNonSync is derived in Go.
ROCKS = ("WalGroup", "WriteThreadWait", "MemTable", "WriteDelay", "ScheduleFlushCompaction",
         "PrePost", "DBMutex", "DBCondition", "FileWrite", "FileSync", "PrepareWrite",
         "RangeSync", "Allocate", "FileOpen", "FileRead", "BytesWritten", "BytesRead", "FileWriteCPU")
NON_SYNC = "WalNonSync"


def check_profile_point(p):
    c = p["Commit"]
    wall, cpu = c["WallNS"], c["CPUNS"]
    check(len(wall) == len(cpu) == len(PHASE_NAMES), "commit stage arity")
    check(min(wall+cpu) >= 0 and sum(wall) <= p["RustNS"] and p["RustCPUNS"] >= 0, "commit stages")
    check(0 <= c["IndexLockNS"] <= wall[4], "publication lock interval")
    check(c["WALSyncNS"] >= 0 and c["WALSyncNS"] % 1000 == 0, "missing WAL histogram delta")
    # RocksDB reports elapsed microseconds. Allow one unit for rounding,
    # but do not attribute a larger, clock-inconsistent interval to sync.
    check(c["WALSyncNS"] <= wall[3]+1000, "WAL sync exceeds write interval")
    components = dict(zip(PHASE_NAMES, wall))
    components.update(IndexLock=c["IndexLockNS"], WALSync=c["WALSyncNS"], Other=p["RustNS"]-sum(wall))
    return components


def check_cpu(cpu, n):
    check(cpu["Count"] == n and min(cpu.values()) >= 0, "CPU coverage")
    check(cpu["WallOver5msCPUUnder1ms"] <= cpu["WallOver5ms"] <= n and
          cpu["CPUOver5ms"] <= n, "CPU tail counts")


def check_stage_distribution(h, n):
    check(h["Count"] == n, "incomplete stage coverage")
    if n:
        check(0 <= h["P50UpperNS"] <= h["P99UpperNS"] <= h["MaxNS"] <= h["SumNS"],
              "invalid diagnostic upper endpoints")
        check(h["MaxRequestID"] > 0, "missing stage maximum")
    else:
        check(h["MaxRequestID"] == h["SumNS"] == 0 and
              h["P50UpperNS"] == h["P99UpperNS"] == h["MaxNS"] == -1, "empty distribution")


def lane_points(lane):
    # A lane maximum need not coincide with any selected per-second sample.
    return list(lane["Samples"] or []) + [
        lane[key] for key in ("LongestArrival", "LongestSend") if lane[key]["ID"]
    ]


def check_rocks(lane, m, cfg, offset):
    profile = lane["CommitProfile"]
    n = lane["Counts"]["Succeeded"]
    metrics = profile.get("Rocks", {})
    worst = profile.get("RocksSlowest", {})
    sync = profile["Wall"]["WALSync"]
    check("WalNonSyncMissingSync" in profile and "WalNonSyncUnderflow" in profile,
          "missing RocksDB counters")
    missing = profile["WalNonSyncMissingSync"]
    underflow = profile["WalNonSyncUnderflow"]
    check(type(missing) is int and type(underflow) is int and
          0 <= missing == n - sync["Count"] and 0 <= underflow <= n - missing,
          "RocksDB WAL exception counts")
    if n == 0:
        check(not metrics and not worst, "unexpected RocksDB data")
        return
    valid = n - missing - underflow
    check(set(metrics) == set(ROCKS + (NON_SYNC,)), "RocksDB metric set")
    check(set(worst) == set(ROCKS + ((NON_SYNC,) if valid else ())), "RocksDB maximum set")
    for k, h in metrics.items():
        unit = "bytes" if k in ("BytesWritten", "BytesRead") else "ns"
        check(h["Unit"] == unit, k + " unit")
        check(all(type(h[x]) is int for x in ("Count", "MaxRequestID", "Sum", "P50Upper", "P99Upper", "Max")),
              k + " integer statistics")
        check_stage_distribution(dict(Count=h["Count"], MaxRequestID=h["MaxRequestID"],
                                      SumNS=h["Sum"], MaxNS=h["Max"],
                                      P50UpperNS=h["P50Upper"], P99UpperNS=h["P99Upper"]),
                                 valid if k == NON_SYNC else n)

    # One completed commit can appear in several independently ranked lists.
    # Check every retained copy, but count it only once in the lower bounds.
    points = lane_points(lane)
    points += list(profile["Slowest"].values()) + list(worst.values())
    seen = {}
    values = {}
    inverted = 0
    deficit = 0
    for p in points:
        if not p["ID"]:
            continue
        validate_sample(p, ("commit", cfg["Concurrency"]), m, cfg, offset)
        rid = p["RequestID"]
        check(p["ServerID"] == p["ID"], "RocksDB token mismatch")
        if rid in seen:
            check(seen[rid] == p, "RocksDB conflicting copies")
            continue
        seen[rid] = p
        check_profile_point(p)
        raw = p["Commit"].get("Rocks")
        check(isinstance(raw, list) and len(raw) == len(ROCKS) and
              all(type(v) is int and 0 <= v < 2**63 for v in raw), "invalid RocksDB counters")
        values[rid] = dict(zip(ROCKS, raw))
        delta = raw[0] - p["Commit"]["WALSyncNS"]
        if delta < 0:
            inverted += 1
            deficit -= delta
        else:
            values[rid][NON_SYNC] = delta
    for k, h in metrics.items():
        if not h["Count"]:
            check(all(k not in v for v in values.values()), k + " unexpected sample")
            continue
        p = worst[k]
        rid = h["MaxRequestID"]
        check(p["ID"] and p["RequestID"] == rid and values[rid].get(k) == h["Max"],
              k + " maximum identity")
        retained = [v[k] for v in values.values() if k in v]
        remaining = h["Count"] - len(retained)
        check(remaining >= 0 and max(retained) == h["Max"] and
              sum(retained) <= h["Sum"] <= sum(retained) + remaining*h["Max"],
              k + " inconsistent retained samples")

    # D = sum(max(group_i - sync_i, 0)) for complete pairs. Every
    # inverted pair contributes its positive deficit to D + sum(sync) - sum(group).
    group, nonsync = metrics["WalGroup"], metrics[NON_SYNC]
    check(inverted <= underflow and nonsync["Sum"] <= group["Sum"], "RocksDB WAL pairing")
    if not missing:
        residual = nonsync["Sum"] + sync["SumNS"] - group["Sum"] - deficit
        check(underflow - inverted <= residual <= (underflow - inverted)*sync["MaxNS"],
              "RocksDB non-sync total")


def check_profiles(m, cfg, offset, rocks=False):
    lanes = m["trace"]["Lanes"]
    by_kind = {kind: Counter() for kind in ("read", "commit", "probe")}
    out = {"cpu": by_kind}
    for lane in lanes:
        c, cpu = lane["Counts"], lane["CPU"]
        check(c["ServerMatched"] == c["Succeeded"] and c["WrongReceipt"] == 0, "CPU trace identity")
        check_cpu(cpu, c["Succeeded"])
        by_kind[lane["Kind"]].update(cpu)
        for p in lane_points(lane):
            check(p["RustCPUNS"] >= 0 and p["ServerID"] == p["ID"], "sample CPU")
            if lane["Kind"] == "commit":
                check_profile_point(p)
            else:
                check(p["Commit"] is None, "misplaced commit")
        if lane["Kind"] != "commit":
            continue
        profile = lane["CommitProfile"]
        n = c["Succeeded"]
        check(profile["Invalid"] == 0, "invalid commit samples")
        for k in PHASE_NAMES:
            check_stage_distribution(profile["CPU"][k], n)
        for k in PHASE_NAMES+EXTRA:
            h = profile["Wall"][k]
            check_stage_distribution(h, n)
            if n:
                p = profile["Slowest"][k]
                validate_sample(p, ("commit", cfg["Concurrency"]), m, cfg, offset)
                check(h["MaxRequestID"] == p["RequestID"] and h["MaxNS"] == check_profile_point(p)[k],
                      "stage maximum identity")
        check(sum(profile["Wall"][k]["SumNS"] for k in PHASE_NAMES+("Other",)) == cpu["WallNS"],
              "exclusive commit phases")
        check(profile["Wall"]["IndexLock"]["SumNS"] <= profile["Wall"]["IntervalIndex"]["SumNS"],
              "aggregate lock interval")
        check(profile["Wall"]["WALSync"]["SumNS"] <= profile["Wall"]["Write"]["SumNS"]+1000*n,
              "aggregate WAL duration")
        if rocks:
            check_rocks(lane, m, cfg, offset)
        out["commit"] = profile
    windowed = Counter()
    for r in m["read_seconds"]:
        check_cpu(r["CPU"], r["Verified"])
        windowed.update(r["CPU"])
    check(windowed == by_kind["read"], "per-worker and per-second CPU totals")
    return out


def check_watch(data, offset, hour):
    """Validate optional observations without using timing gaps as a gate."""
    w = data["workload"]
    ranges = []
    phases = [(offset, w["measurement"])]
    if w["config"]["Warmup"]:
        phases.append((0, w["warmup"]))
    for base, phase in phases:
        t = phase["trace"]
        check(t["HeartbeatPeriodNS"] == 5_000_000 and
              len(t["Heartbeat"]) == len(phase["read_seconds"]), "Go heartbeat shape")
        for item in t["Heartbeat"]:
            gap, end = item["GapNS"], item["EndUnixNS"]
            check(type(gap) is int and type(end) is int and
                  ((gap == end == 0) or (gap > 0 and end > 0)), "Go heartbeat gap")
        lo = base + phase["reads"]["Offered"]
        ranges.append(range(lo+1, lo+phase["updates"]["Offered"]+1))

    windows = data.get("watch")
    check(isinstance(windows, list) and len(windows) <= 8192, "watch window bound")
    check(not hour or windows, "missing hour observations")
    previous = -1
    for row in windows:
        second = row["second"]
        check(type(second) is int and previous < second < 8192, "watch window order")
        previous = second
        for k in ("dedicated", "runtime"):
            gap, end = row[k]["gap_ns"], row[k]["end_unix_ns"]
            check(type(gap) is int and type(end) is int and
                  ((gap == end == 0) or (gap > 0 and end > 0)), "Rust wakeup gap")
        check(isinstance(row["samples"], list) and len(row["samples"]) <= 201, "writer sample bound")
        for point in row["samples"]:
            token = point["token"]
            check(type(token) is int and token % 2 and any(token//2 in ids for ids in ranges),
                  "writer sample token")
            check(point["state"] in ("running_or_runnable", "uninterruptible", "waiting", "other", "unknown")
                  and point["age_ns"] >= 5_000_000 and point["unix_ns"] > 0, "writer sample")


def validate(data, hour=False, profile=False, rocks=False):
    check(not rocks or profile, "--rocks requires --profile")
    summary = audit(data, hour)
    w = data["workload"]
    if rocks:
        check(w["config"]["UpdateRate"] > 0, "--rocks requires updates")
    if profile:
        check(data["environment"]["profile_commits"], "missing RocksDB statistics")
    offset = 1_000_000
    if w["config"]["Warmup"]:
        summary["warmup"]["trace"], _ = validate_phase(w["warmup"], w["config"], 0)
        if profile:
            summary["warmup"]["profile"] = check_profiles(w["warmup"], w["config"], 0, rocks)
        offset = max(offset, w["warmup"]["offered"])
    totals, points = validate_phase(w["measurement"], w["config"], offset)
    summary["measurement"]["trace"] = totals
    if profile:
        summary["measurement"]["profile"] = check_profiles(w["measurement"], w["config"], offset, rocks)
    if data.get("environment", {}).get("watch_stalls"):
        check_watch(data, offset, hour)
    return summary, points


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--hour", action="store_true")
    parser.add_argument("--profile", action="store_true", help="also require matching CPU and WAL coverage")
    parser.add_argument("--rocks", action="store_true", help="require RocksDB counters and paired maxima with --profile")
    parser.add_argument("--samples", type=Path, help="write unique selected measurement calls to a new CSV")
    args = parser.parse_args()
    if args.rocks and not args.profile:
        parser.error("--rocks requires --profile")
    try:
        summary, points = validate(json.loads(args.input.read_text()), args.hour, args.profile, args.rocks)
        if args.samples:
            with args.samples.open("x", newline="") as out:
                if points:
                    writer = csv.DictWriter(out, fieldnames=list(points[0]))
                    writer.writeheader()
                    writer.writerows(points)
        print(json.dumps(summary, indent=2))
        return int(bool(summary["issues"]))
    except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
        print("invalid data:", error, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
