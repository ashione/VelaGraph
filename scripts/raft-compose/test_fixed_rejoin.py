import unittest

from fixed_rejoin import accept_rejoin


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


if __name__ == "__main__":
    unittest.main()
