import json
import tempfile
import unittest
from pathlib import Path

from bench_temporal_mixed import read_watch
from check_temporal_trace import check_watch


def observation():
    gap = dict(gap_ns=6_000_000, end_unix_ns=100_000_000)
    sample = dict(token=23, age_ns=5_000_000, unix_ns=99_000_000, state="uninterruptible")
    return dict(second=0, dedicated=gap, runtime=gap, samples=[sample])


class ObservationTests(unittest.TestCase):
    def test_incomplete_tail_and_bounded_lines(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "server.out"
            prefix = 'http://127.0.0.1:1234\n'
            path.write_text(prefix + json.dumps(observation()) + '\n{"sec')
            self.assertEqual(read_watch(path), [observation()])
            for text in ["x"*32769, json.dumps(dict(samples=[{}]*202))+"\n"]:
                path.write_text(prefix+text)
                with self.assertRaises(ValueError):
                    read_watch(path)

    def test_warmup_and_measurement_tokens_and_missing_heartbeat(self):
        report = dict(trace=dict(HeartbeatPeriodNS=5_000_000,
                                 Heartbeat=[dict(GapNS=0, EndUnixNS=0)]),
                      reads=dict(Offered=10), updates=dict(Offered=1), read_seconds=[{}])
        window = observation()
        data = dict(watch=[window], workload=dict(config=dict(Warmup=1), warmup=report, measurement=report))
        for token in (23, 2_000_023):
            window["samples"][0]["token"] = token
            check_watch(data, 1_000_000, True)
        for token in (22, 25, 2_000_021, 2_000_022):
            window["samples"][0]["token"] = token
            with self.assertRaisesRegex(ValueError, "writer sample token"):
                check_watch(data, 1_000_000, True)
        window["samples"] = []
        data["watch"].append(window)
        with self.assertRaisesRegex(ValueError, "window order"):
            check_watch(data, 1_000_000, True)
        report["trace"]["Heartbeat"] = []
        with self.assertRaisesRegex(ValueError, "heartbeat shape"):
            check_watch(data, 1_000_000, False)
