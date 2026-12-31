import io
import unittest
from copy import deepcopy

from check_temporal_soak import audit, audit_pairs, timeline, MS, SECOND


def profile():
    """A four-second report with 100 operations of each kind per second."""
    def ranks(n, median=MS, tail=MS):
        return dict(N=n, P50=median, P95=median, P99=tail)

    def streams(reads):
        common = ("ScheduleLagNS", "QueueWaitNS", "CallNS", "ArrivalToResponseNS", "ReleaseLagNS")
        reasons = dict(ExpiredAtRelease=0, QueueFull=0, ExpiredInQueue=0, StoppedWriter=0)
        empty = dict(Errors=0, Timeouts=0, Mismatches=0, Unserved=0)
        schedule = dict(reasons, Slots=25, PeakQueued=3, FirstQuarterLagNS=ranks(100),
                        LastQuarterLagNS=ranks(100), MaxReleaseLagNS=MS, MaxScheduleLagNS=MS)
        total = dict(empty, Schedule=schedule, Offered=400, Failed=0, Successful=400, Checked=400, Attempted=400)
        keys = ("PairedGoNS", "PairedRustNS", "PairedDifferenceNS", "EncodeNS",
                "RoundTripNS", "DecodeNS", "VerifyNS") if reads else ("VisibilityNS",)
        total.update({k: ranks(400) for k in common + keys})
        if reads:
            total["FirstPairs"] = [dict(RequestID=1_000_001+i, Version=1, GoNS=MS, RustNS=MS,
                                        DifferenceNS=0) for i in range(16)]
            total["PairedDifferenceNS"] = ranks(400, 0, 0)
        else:
            total.update(CommitsAcknowledged=400, VisibilityProbes=400)
        extra = ("PairedRustNS",) if reads else ("VisibilityNS", "ArrivalToVisibleNS", "CommitRustNS", "ProbeGoNS", "ProbeRustNS")
        windows = []
        for second in range(4):
            x = dict(empty, First=second*100, Offered=100, Verified=100, ScheduleOver5ms=0, ScheduleOver50ms=0,
                     ResponseOver50ms=0, MaxReleaseLagNS=MS, MaxScheduleLagNS=MS, Probes=100, DispatchSamples=100)
            x.update(reasons)
            x.update({k: ranks(100) for k in common + extra})
            if reads:
                slow = dict(RequestID=1_000_100+second*100, Version=1, GoNS=MS, RustNS=MS)
                x.update(SlowestCall=slow, SlowestResponse=slow)
            x.update(MeanGoNS=MS, MeanRustNS=0, MeanHistoricalRustNS=0, MeanCurrentRustNS=0, MeanDispatchNS=0,
                     Runtime=dict(HeapObjectsBytes=123, GCCycles=0, GCPausesGE1ms=0, RunnableWaitGE1ms=0))
            windows.append(x)
        return total, windows

    reads, rs = streams(True)
    updates, us = streams(False)
    stages = {key: ranks(400) for key in ("CommitRustNS", "CommitDispatchNS", "CommitRoundTripNS", "ProbeGoNS",
                                         "ProbeRustNS", "ProbeDispatchNS", "ProbeRoundTripNS", "ArrivalToVisibleNS")}
    stages.update(Slowest=[], MissedRuns=0, FirstMisses=[])
    m = dict(reads=reads, updates=updates, read_seconds=rs, update_seconds=us, write_stages=stages, failed=0,
             peak_read_workers=8, statistics_stalls=0, offered=800, offered_per_s=200, elapsed_s=4, drain_ns=0, achieved_per_s=200)
    cfg = dict(ReadRate=100, UpdateRate=100, Concurrency=8, QueueWindow=250*MS, Duration=4*SECOND, Warmup=0)
    usage = dict(elapsed_s=8, user_cpu_s=1.5, system_cpu_s=0.5, cpu_s=2,
                 cpu_s_per_elapsed_s=0.25, peak_rss_bytes=4096)
    return dict(workload=dict(config=cfg, base_version=1, measurement_start_version=1, last_ack_version=401, measurement=m),
                resources=dict(client=dict(usage, exit_code=0), server=dict(usage, exit_code=-15)))


class SoakTests(unittest.TestCase):
    def test_valid_measurement_and_diagnostic(self):
        d = profile()
        self.assertEqual(audit(d)["issues"], [])
        csv = io.StringIO()
        timeline(d["workload"]["measurement"], csv)
        self.assertEqual(len(csv.getvalue().splitlines()), 5)
        with self.assertRaises(ValueError):
            audit(d, hour=True)
        d["pause"] = {"process": "client"}
        self.assertIn("diagnostic pause", audit(d)["issues"])

    def test_pair_identity_and_same_calls(self):
        for change in (
                lambda r: r.pop("FirstPairs"),
                lambda r: r["FirstPairs"].pop(),
                lambda r: r["FirstPairs"].append(r["FirstPairs"][-1]),
                lambda r: r["FirstPairs"][0].update(RequestID=1),
                lambda r: r["FirstPairs"][1].update(RequestID=1_000_001),
                lambda r: r["FirstPairs"][-1].update(RequestID=1_000_017),
                lambda r: r["FirstPairs"][0].update(Version=402),
                lambda r: r["FirstPairs"][0].update(GoNS=2**63, RustNS=2**63),
                lambda r: r["CallNS"].update(N=400.0),
                lambda r: r["FirstPairs"][0].update(RustNS=-1, DifferenceNS=MS+1),
                lambda r: r["FirstPairs"][0].update(DifferenceNS=1),
                lambda r: r["PairedGoNS"].update(P99=2*MS),
                lambda r: r["CallNS"].update(P50=0)):
            d = profile()
            change(d["workload"]["measurement"]["reads"])
            with self.assertRaises(ValueError):
                audit(d)

    def test_window_contradictions(self):
        m = profile()["workload"]["measurement"]
        w = m["read_seconds"][0]
        r = m["reads"]
        r["FirstPairs"][0].update(GoNS=2*MS, RustNS=2*MS)
        with self.assertRaisesRegex(ValueError, "paired call maximum"):
            audit_pairs(m, 1_000_000, 1, 401)
        w["SlowestCall"].update(GoNS=2*MS, RustNS=2*MS)
        r["FirstPairs"][1].update(GoNS=2*MS, RustNS=2*MS)
        with self.assertRaisesRegex(ValueError, "paired sample rank"):
            audit_pairs(m, 1_000_000, 1, 401)
        for key in ("CallNS", "PairedGoNS"):
            r[key]["P99"] = 2*MS
        with self.assertRaisesRegex(ValueError, "window ranks"):
            audit_pairs(m, 1_000_000, 1, 401)

    def test_small_prefix_with_failures_and_skipped_ids(self):
        m = profile()["workload"]["measurement"]
        r = m["reads"]
        r.update(Successful=2, Attempted=3)
        r["CallNS"].update(N=3, P95=3*MS, P99=3*MS)
        for key in ("PairedGoNS", "PairedRustNS", "PairedDifferenceNS"):
            r[key]["N"] = 2
        r["FirstPairs"] = r["FirstPairs"][:2]
        slow = dict(RequestID=1, Version=2, GoNS=MS, RustNS=MS)
        m["read_seconds"] = [dict(First=0, Offered=3, Verified=2, SlowestCall=slow, SlowestResponse=slow,
                                  CallNS=r["CallNS"], PairedRustNS=r["PairedRustNS"])]
        r["FirstPairs"][0].update(RequestID=1, Version=2)
        r["FirstPairs"][1].update(RequestID=3, Version=1)
        audit_pairs(m, 0, 1, 2)
        r["CallNS"]["P95"] = MS  # both upper percentiles select the third observation
        with self.assertRaisesRegex(ValueError, "paired sample rank"):
            audit_pairs(m, 0, 1, 2)
        r["CallNS"]["P95"] = 3*MS
        r["PairedGoNS"]["P99"] += 1
        with self.assertRaisesRegex(ValueError, "paired sample rank"):
            audit_pairs(m, 0, 1, 2)
        r.update(Successful=0, Attempted=0, CallNS=None, PairedGoNS=None, PairedRustNS=None)
        del r["FirstPairs"]
        audit_pairs(m, 0, 1, 2)

    def test_warmup_and_measurement_use_separate_ids(self):
        d = profile()
        w = d["workload"]
        w["config"]["Warmup"] = 4*SECOND
        w["warmup"] = deepcopy(w["measurement"])
        w.update(measurement_start_version=401, last_ack_version=801)
        for pair in w["warmup"]["reads"]["FirstPairs"]:
            pair["RequestID"] -= 1_000_000
        for pair in w["measurement"]["reads"]["FirstPairs"]:
            pair["Version"] = 401
        self.assertEqual(audit(d)["issues"], [])
        w["measurement"]["reads"]["FirstPairs"] = w["warmup"]["reads"]["FirstPairs"]
        with self.assertRaisesRegex(ValueError, "paired request ID"):
            audit(d)

    def test_process_resources(self):
        for who in ("server", "client"):
            for key, value in (("peak_rss_bytes", 0), ("peak_rss_bytes", True),
                               ("elapsed_s", 0), ("user_cpu_s", -1), ("system_cpu_s", None),
                               ("cpu_s", 3), ("cpu_s_per_elapsed_s", 0.5),
                               ("cpu_s", float("inf")), ("user_cpu_s", float("nan"))):
                with self.subTest(process=who, field=key, value=value):
                    d = profile()
                    d["resources"][who][key] = value
                    with self.assertRaises(ValueError):
                        audit(d)
            d = profile()
            d["resources"][who].update(elapsed_s=1, cpu_s_per_elapsed_s=2)
            with self.assertRaisesRegex(ValueError, "process lifetime"):
                audit(d)
            for key in ("peak_rss_bytes", "cpu_s", "user_cpu_s", "system_cpu_s", "cpu_s_per_elapsed_s"):
                d = profile()
                del d["resources"][who][key]
                with self.assertRaises(ValueError):
                    audit(d)
        d = profile()
        del d["resources"]["server"]
        with self.assertRaises(ValueError):
            audit(d)

    def test_refuse_partial_or_altered_statistics(self):
        for change in (lambda m: m.update(statistics_error="disk full"),
                       lambda m: m["read_seconds"].pop(), lambda m: m["updates"]["Schedule"].update(Slots=26),
                       lambda m: m["reads"]["Schedule"].update(Slots=24), lambda m: m["updates"].update(VisibilityProbes=399),
                       lambda m: m["updates"]["Schedule"]["LastQuarterLagNS"].update(P99=50*MS+1),
                       lambda m: m["read_seconds"][2].update(First=3), lambda m: m["reads"]["PairedRustNS"].update(N=399)):
            d = profile()
            change(d["workload"]["measurement"])
            with self.assertRaises(ValueError):
                audit(d)

    def test_exact_thresholds_and_last_quarter_gates(self):
        for stream, windows in (("reads", "read_seconds"), ("updates", "update_seconds")):
            for delta in (0, 1):
                d = profile()
                m = d["workload"]["measurement"]
                q = dict(N=100, P50=5*MS, P95=5*MS, P99=50*MS+delta)
                m[stream]["Schedule"].update(LastQuarterLagNS=q, MaxScheduleLagNS=q["P99"])
                m[windows][-1].update(ScheduleLagNS=q, ScheduleOver5ms=5, ScheduleOver50ms=2*delta,
                                      MaxScheduleLagNS=q["P99"])
                self.assertEqual(audit(d)["issues"], [stream+" last quarter"] if delta else [])

    def test_stalls_disqualify_even_if_every_slot_was_recovered(self):
        d = profile()
        d["workload"]["measurement"]["statistics_stalls"] = 1
        self.assertIn("measurement statistics stalls", audit(d)["issues"])

    def test_fractional_window_uses_actual_offered_rate(self):
        # Each stream rounds up to 400 arrivals. 3.9996 / 4.04 is exactly 99%.
        for duration, qualifies in ((3_991_000_000, False), (3_999_599_999, False),
                                    (3_999_600_000, True), (3_999_600_001, True)):
            with self.subTest(duration=duration):
                d = profile()
                d["workload"]["config"]["Duration"] = duration
                m = d["workload"]["measurement"]
                m.update(offered_per_s=800*SECOND/duration, elapsed_s=4.04,
                         drain_ns=4_040_000_000-duration, achieved_per_s=800/4.04)
                self.assertEqual(audit(d)["issues"], [] if qualifies else ["throughput"])
                m["offered_per_s"] = 200
                with self.assertRaisesRegex(ValueError, "offered rate"):
                    audit(d)

    def test_drain_is_included(self):
        d = profile()
        d["workload"]["measurement"].update(elapsed_s=5, drain_ns=SECOND, achieved_per_s=160)
        self.assertIn("throughput", audit(d)["issues"])


if __name__ == "__main__":
    unittest.main()
