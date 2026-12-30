import io
import unittest

from check_temporal_soak import audit, timeline, MS, SECOND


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
        if not reads:
            total.update(CommitsAcknowledged=400, VisibilityProbes=400)
        extra = ("PairedRustNS",) if reads else ("VisibilityNS", "ArrivalToVisibleNS", "CommitRustNS", "ProbeGoNS", "ProbeRustNS")
        windows = []
        for second in range(4):
            x = dict(empty, First=second*100, Offered=100, Verified=100, ScheduleOver5ms=0, ScheduleOver50ms=0,
                     ResponseOver50ms=0, MaxReleaseLagNS=MS, MaxScheduleLagNS=MS, Probes=100, DispatchSamples=100)
            x.update(reasons)
            x.update({k: ranks(100) for k in common + extra})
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
    return dict(workload=dict(config=cfg, base_version=1, measurement_start_version=1, last_ack_version=401, measurement=m),
                resources=dict(client=dict(exit_code=0)))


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
