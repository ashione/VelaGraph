import unittest

from check_temporal_trace import SECOND, validate
from test_check_temporal_soak import profile


def traced():
    d = profile()
    m = d["workload"]["measurement"]
    lanes = []
    for i, kind in [(j, "read") for j in range(8)] + [(8, "commit"), (8, "probe")]:
        n = 50 if i < 8 else 400
        rid = 1_000_001 + (i if i < 8 else 400)
        token = 2*rid + (kind == "commit")
        intervals = dict(GoNS=28, EncodeNS=4, RoundTripNS=20, DecodeNS=3,
                         GetConnNS=2, WriteNS=2, FirstByteNS=15, DownloadNS=1,
                         DispatchNS=1, RustParseNS=1, RustNS=4, RustSerializeNS=1,
                         RustResumeNS=2, ToWriteNS=1, SendNS=2)
        p = dict(intervals, RequestID=rid, ID=token, ServerID=token, ReceiptID=token, Worker=i,
                 DueNS=i*SECOND//100 if i < 8 else 0, Kind=kind, StartLagNS=7, ReleaseLagNS=2,
                 QueueNS=4, RustStartUnixNS=100, RustHandlerNS=10)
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
