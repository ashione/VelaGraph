import json
from io import BytesIO
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from fixed_rejoin import accept_rejoin, check_times, reject_read
from rejoin_compose import check_restart


class RejoinObservationTest(unittest.TestCase):
    def setUp(self):
        self.identity = {"group": 7, "node": 1}
        self.old = dict(identity=self.identity, voters=[1, 2, 3], term=1, leader=1)
        self.serving = dict(term=2, leader=2)
        self.sample = dict(identity=self.identity, voters=[1, 2, 3], term=2,
                           leader=2, sequence=1, prefix=9, pid=123)

    def accepts(self, sample, previous=None):
        return accept_rejoin(sample, previous, self.old, self.serving, 123, 9)

    def test_requires_two_samples_that_progress_at_the_same_prefix(self):
        self.assertEqual(self.accepts(None), (None, False))
        self.assertEqual(self.accepts(self.sample), (self.sample, False))
        self.assertEqual(self.accepts(self.sample, self.sample), (self.sample, False))
        advanced = dict(self.sample, sequence=2)
        self.assertEqual(self.accepts(advanced, self.sample), (advanced, True))

    def test_lagging_and_prior_term_do_not_authorize_second_fault(self):
        for sample in [dict(self.sample, prefix=8), dict(self.sample, term=1, leader=1)]:
            self.assertEqual(self.accepts(sample, self.sample), (None, False))

    def test_bad_identity_roster_incarnation_or_cut_fail_closed(self):
        for fields in [dict(pid=124), dict(identity={"group": 7, "node": 3}),
                       dict(voters=[2, 3]), dict(prefix=10), dict(prefix=True),
                       dict(term=3), dict(leader=3), dict(sequence=0)]:
            with self.subTest(fields=fields), self.assertRaises(RuntimeError):
                self.accepts(dict(self.sample, **fields))

    def test_progress_may_not_regress_in_the_same_term(self):
        with self.assertRaisesRegex(RuntimeError, "regressed"):
            self.accepts(self.sample, dict(self.sample, sequence=2))



class DoubleRecoveryTest(unittest.TestCase):
    def test_second_v8_has_its_own_budget(self):
        samples = dict(first_stop_to_v8_seconds=1, second_stop_to_v9_seconds=2,
                       second_stop_to_v8_seconds=3, second_stop_to_retry_seconds=4)
        check_times(samples)
        with self.assertRaises(RuntimeError):
            check_times(dict(samples, second_stop_to_v8_seconds=31))

    def test_reopen_requires_the_same_disk_and_a_new_lifetime(self):
        before = dict(container="a", volume="original", db=["1:2", "1:3"],
                      started="first", running=True)
        stopped = dict(before, running=False, exit=137, oom=False)
        after = dict(before, started="next")
        check_restart(before, stopped, after)
        for change in [dict(container="b"), dict(volume="fresh"), dict(db=["1:2", "1:4"]),
                       dict(started="first"), dict(running=False)]:
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                check_restart(before, stopped, dict(after, **change))
        with self.assertRaises(RuntimeError):
            check_restart(before, dict(stopped, oom=True), after)

    def test_minority_rejects_empty_success_and_error_with_rows(self):
        error = {"api": "velagraph.http.preview1", "error": {"code": "outcome_unknown"}}
        for reply in ({}, dict(error, result={"rows": []}), error):
            with self.subTest(reply=reply), patch("fixed_read.open_query") as send:
                if reply:
                    send.side_effect = HTTPError("unused", 503, "", {}, BytesIO(json.dumps(reply).encode()))
                else:
                    send.return_value = {"rows": []}
                if reply == error:
                    self.assertEqual(reject_read("unused", 8, {})["http"], 503)
                else:
                    with self.assertRaises(RuntimeError):
                        reject_read("unused", 8, {})


if __name__ == "__main__":
    unittest.main()
