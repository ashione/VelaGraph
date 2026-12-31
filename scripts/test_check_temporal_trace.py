import unittest
from copy import deepcopy

from check_temporal_trace import (NON_SYNC, PHASE_NAMES, ROCKS, SECOND, check_cpu, check_profile_point,
                                  check_stage_distribution, validate)
from test_check_temporal_soak import profile


def traced(rust=4):
    d = profile()
    m = d["workload"]["measurement"]
    for pair in m["reads"]["FirstPairs"]:
        pair.update(GoNS=24+rust, RustNS=rust, DifferenceNS=24)
    for key, ns in (("CallNS", 24+rust), ("PairedGoNS", 24+rust), ("PairedRustNS", rust), ("PairedDifferenceNS", 24)):
        m["reads"][key].update(P50=ns, P95=ns, P99=ns)
    for w in m["read_seconds"]:
        for key in ("CallNS", "PairedRustNS"):
            w[key] = dict(m["reads"][key], N=100)
        w["SlowestCall"].update(GoNS=25+rust, RustNS=rust)
    lanes = []
    for i, kind in [(j, "read") for j in range(8)] + [(8, "commit"), (8, "probe")]:
        n = 50 if i < 8 else 400
        rid = 1_000_001 + (i if i < 8 else 400)
        token = 2*rid + (kind == "commit")
        intervals = dict(GoNS=24+rust, EncodeNS=4, RoundTripNS=16+rust, DecodeNS=3,
                         GetConnNS=2, WriteNS=2, FirstByteNS=11+rust, DownloadNS=1,
                         DispatchNS=1, RustParseNS=1, RustNS=rust, RustSerializeNS=1,
                         RustResumeNS=2, ToWriteNS=1, SendNS=2)
        p = dict(intervals, RequestID=rid, Version=1, ID=token, ServerID=token, ReceiptID=token, Worker=i,
                 DueNS=i*SECOND//100 if i < 8 else 0, Kind=kind, StartLagNS=7, ReleaseLagNS=2,
                 QueueNS=4, RustStartUnixNS=100, RustHandlerNS=6+rust)
        complete = n - int(kind != "commit")
        counts = dict(Calls=n, Succeeded=n, HTTPComplete=n, ServerMatched=n, Receipts=complete,
                      Complete=complete, WrongReceipt=0, **{k: v*complete for k, v in intervals.items()})
        lanes.append(dict(Worker=i, Kind=kind, Counts=counts, Samples=[p], LongestSend=p, LongestArrival=p))
    m["trace"] = dict(Lanes=lanes, StartUnixNS=10, Seconds=[0, 1, 2, 3], FirstMisses=None)
    return d


class TraceTests(unittest.TestCase):
    def test_shared_ids_and_terminal_gaps(self):
        audit, points = validate(traced())
        self.assertEqual(audit["issues"], [])
        self.assertEqual(len(points), 10)
        self.assertEqual(audit["measurement"]["trace"]["read"]["Receipts"], 392)

    def test_sample_must_match_retained_read_pair(self):
        for change in (dict(Version=2), dict(GoNS=29, DifferenceNS=25)):
            d = traced()
            d["workload"]["measurement"]["reads"]["FirstPairs"][0].update(change)
            with self.assertRaisesRegex(ValueError, "trace pair"):
                validate(d)

    def test_invalid_sample(self):
        for key, value in (("Worker", 3), ("RequestID", 0), ("ServerID", 9),
                           ("ReceiptID", 1), ("DueNS", 1), ("QueueNS", 8),
                           ("FirstByteNS", 5), ("RustHandlerNS", 8), ("SendNS", -1)):
            with self.subTest(key=key):
                d = traced()
                d["workload"]["measurement"]["trace"]["Lanes"][0]["Samples"][0][key] = value
                with self.assertRaises(ValueError):
                    validate(d)

    def test_removed_or_inconsistent_evidence(self):
        for key, value in (("Complete", 50), ("Succeeded", 42), ("FirstByteNS", 0)):
            d = traced()
            d["workload"]["measurement"]["trace"]["Lanes"][0]["Counts"][key] = value
            with self.assertRaises(ValueError):
                validate(d)
        d = traced()
        del d["workload"]["measurement"]["trace"]["Seconds"][1]
        with self.assertRaises(ValueError):
            validate(d)

class ProfileTests(unittest.TestCase):
    def test_nested_stages_and_cpu_are_independent(self):
        c = dict(WallNS=[100, 5, 900, 8000, 500, 50], CPUNS=[120, 0, 910, 100, 450, 50],
                 WALSyncNS=7000, IndexLockNS=100)
        p = dict(RustNS=10000, RustCPUNS=1700, Commit=c)
        self.assertEqual(check_profile_point(p)["Other"], 445)
        for key, value in (("IndexLockNS", 501), ("WALSyncNS", -1), ("WALSyncNS", 7001),
                           ("WALSyncNS", 10000),
                           ("WallNS", [10000]*6), ("CPUNS", [1, 2, 3, 4, 5, -1])):
            with self.subTest(key=key), self.assertRaises(ValueError):
                check_profile_point(dict(p, Commit=dict(c, **{key: value})))

    def test_counts_and_histogram_endpoints(self):
        cpu = dict(Count=3, WallNS=30000000, ThreadNS=1000, WallOver5ms=2,
                   WallOver5msCPUUnder1ms=2, CPUOver5ms=0)
        check_cpu(cpu, 3)
        with self.assertRaises(ValueError):
            check_cpu(cpu, 4)
        with self.assertRaises(ValueError):
            check_cpu(dict(cpu, WallOver5ms=1), 3)
        h = dict(Count=3, MaxRequestID=10, SumNS=40, P50UpperNS=9, P99UpperNS=24, MaxNS=24)
        check_stage_distribution(h, 3)
        with self.assertRaises(ValueError):
            check_stage_distribution(dict(h, P99UpperNS=25), 3)
        with self.assertRaises(ValueError):
            check_stage_distribution(h, 4)


def profiled(wal_group=1500):
    data = traced(4000)
    data["environment"] = dict(profile_commits=True)
    m = data["workload"]["measurement"]

    def cpu(n):
        return dict(Count=n, WallNS=n*4000, ThreadNS=n*1200, WallOver5ms=0,
                    WallOver5msCPUUnder1ms=0, CPUOver5ms=0)

    for window in m["read_seconds"]:
        window["CPU"] = cpu(100)
    for lane in m["trace"]["Lanes"]:
        n = lane["Counts"]["Succeeded"]
        lane["CPU"] = cpu(n)
        p = lane["Samples"][0]
        p.update(RustCPUNS=1200, Commit=None)
        if lane["Kind"] != "commit":
            continue
        raw = [wal_group] + list(range(1, 18))
        c = p["Commit"] = dict(WallNS=[10, 20, 30, 2000, 40, 50], CPUNS=[100]*6,
                               IndexLockNS=10, WALSyncNS=1000, Rocks=raw)
        rid = p["RequestID"]

        def stages(v):
            return dict(Count=n, MaxRequestID=rid, P50UpperNS=v, P99UpperNS=v, MaxNS=v, SumNS=n*v)

        wall = {k: stages(v) for k, v in check_profile_point(p).items()}
        counters = dict(zip(ROCKS, raw))
        counters[NON_SYNC] = wal_group - c["WALSyncNS"]
        metrics, worst = {}, {}
        for key, v in counters.items():
            unit = "bytes" if key in ("BytesWritten", "BytesRead") else "ns"
            if v >= 0:
                metrics[key] = dict(Unit=unit, Count=n, Sum=n*v, P50Upper=v, P99Upper=v,
                                    Max=v, MaxRequestID=rid)
                worst[key] = deepcopy(p)
            else:
                metrics[key] = dict(Unit=unit, Count=0, Sum=0, P50Upper=-1, P99Upper=-1,
                                    Max=-1, MaxRequestID=0)
        lane["CommitProfile"] = dict(Wall=wall, CPU={k: stages(100) for k in PHASE_NAMES},
                                     Slowest={k: p for k in wall}, Invalid=0,
                                     Rocks=metrics, RocksSlowest=worst,
                                     WalNonSyncUnderflow=n if wal_group < 1000 else 0,
                                     WalNonSyncMissingSync=0)
    return data


def commit_lane(data):
    return next(l for l in data["workload"]["measurement"]["trace"]["Lanes"] if l["Kind"] == "commit")


class RocksTests(unittest.TestCase):
    def test_opt_in_and_unchanged_qualification(self):
        data = profiled()
        with self.assertRaisesRegex(ValueError, "--rocks requires --profile"):
            validate(data, rocks=True)
        validate(data, profile=True, rocks=True)
        data["workload"]["measurement"]["statistics_stalls"] = 1
        self.assertEqual(validate(data, profile=True, rocks=True)[0]["issues"],
                         ["measurement statistics stalls"])
        lane = commit_lane(data)
        for k in ("Rocks", "RocksSlowest", "WalNonSyncUnderflow", "WalNonSyncMissingSync"):
            del lane["CommitProfile"][k]
        del lane["Samples"][0]["Commit"]["Rocks"]
        validate(data, profile=True)
        with self.assertRaisesRegex(ValueError, "missing RocksDB counters"):
            validate(data, profile=True, rocks=True)

    def test_profile_checks_independent_arrival_and_send_maxima(self):
        for kind in ("read", "probe"):
            for key in ("LongestArrival", "LongestSend"):
                data = profiled()
                lanes = data["workload"]["measurement"]["trace"]["Lanes"]
                lane = next(l for l in lanes if l["Kind"] == kind)
                # A separate successful request outside the per-second samples.
                p = lane[key] = deepcopy(lane["Samples"][0])
                p["RequestID"] += 100
                p["DueNS"] += SECOND
                p["ID"] = p["ServerID"] = p["ReceiptID"] = 2 * p["RequestID"]
                validate(data, profile=True, rocks=True)
                p["RustCPUNS"] = -1
                for rocks in (False, True):
                    with self.subTest(kind=kind, key=key, rocks=rocks):
                        with self.assertRaisesRegex(ValueError, "sample CPU"):
                            validate(data, profile=True, rocks=rocks)

    def test_missing_clock_never_qualifies_as_a_profile(self):
        for field, error in (("RustCPUNS", "sample CPU"), ("CPUNS", "commit stages")):
            data = profiled()
            sample = commit_lane(data)["Samples"][0]
            if field == "RustCPUNS":
                sample[field] = -1
            else:
                sample["Commit"][field] = [-1] * 6
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, error):
                validate(data, profile=True, rocks=True)

    def test_units_counts_and_extrema(self):
        for change in (
                lambda r: r["Rocks"]["BytesRead"].update(Unit="ns"),
                lambda r: r["Rocks"]["FileWriteCPU"].update(Unit="bytes"),
                lambda r: r["Rocks"]["FileRead"].update(Count=399),
                lambda r: r["Rocks"]["FileRead"].update(P99Upper=99),
                lambda r: r["Rocks"]["BytesWritten"].update(MaxRequestID=1),
                lambda r: r["RocksSlowest"]["FileWrite"].update(Worker=1),
                lambda r: r["RocksSlowest"]["WalGroup"].update(ServerID=0),
                lambda r: r["RocksSlowest"]["FileRead"]["Commit"]["Rocks"].pop(),
                lambda r: r["RocksSlowest"][NON_SYNC]["Commit"].update(Rocks=[999]+list(range(1, 18))),
                lambda r: r["Rocks"].pop("ScheduleFlushCompaction"),
                lambda r: r["RocksSlowest"].pop("WriteThreadWait"),
                lambda r: r["Rocks"][NON_SYNC].update(Max=501),
                lambda r: r["Rocks"][NON_SYNC].update(Sum=199999),
                lambda r: r.update(WalNonSyncMissingSync=1),
                lambda r: r.update(WalNonSyncUnderflow=1)):
            data = profiled()
            change(commit_lane(data)["CommitProfile"])
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate(data, profile=True, rocks=True)

    def test_inverted_and_missing_pairs_never_become_zeroes(self):
        validate(profiled(1000), profile=True, rocks=True)  # equal clocks yield a real zero
        data = profiled(999)
        validate(data, profile=True, rocks=True)
        r = commit_lane(data)["CommitProfile"]
        r["RocksSlowest"][NON_SYNC] = r["RocksSlowest"]["WalGroup"]
        with self.assertRaises(ValueError):
            validate(data, profile=True, rocks=True)
        del r["RocksSlowest"][NON_SYNC]
        r["Wall"]["WALSync"]["SumNS"] = 399000
        with self.assertRaisesRegex(ValueError, "non-sync total"):
            validate(data, profile=True, rocks=True)
        data = profiled()
        r = commit_lane(data)["CommitProfile"]
        r["Wall"]["WALSync"]["Count"] -= 1
        r["WalNonSyncMissingSync"] = 1
        r["Rocks"][NON_SYNC]["Count"] -= 1
        # A consistent missing-pair counter cannot waive the --profile gate.
        with self.assertRaisesRegex(ValueError, "incomplete stage coverage"):
            validate(data, profile=True, rocks=True)
