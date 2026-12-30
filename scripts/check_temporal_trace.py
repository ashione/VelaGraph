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
    missed = Counter()
    ids = set()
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


def validate(data, hour=False):
    summary = audit(data, hour)
    w = data["workload"]
    offset = 1_000_000
    if w["config"]["Warmup"]:
        summary["warmup"]["trace"], _ = validate_phase(w["warmup"], w["config"], 0)
        offset = max(offset, w["warmup"]["offered"])
    totals, points = validate_phase(w["measurement"], w["config"], offset)
    summary["measurement"]["trace"] = totals
    return summary, points


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--hour", action="store_true")
    parser.add_argument("--samples", type=Path, help="write unique selected measurement calls to a new CSV")
    args = parser.parse_args()
    try:
        summary, points = validate(json.loads(args.input.read_text()), args.hour)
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
