"""Disallow mismatched durable receipts and error envelopes with partial data."""
import unittest

from fixed_coordinator import MEMBERS, READ_ERRORS, validate_error, validate_receipt


class CoordinatorEvidenceTest(unittest.TestCase):
    def test_fixture_has_independent_quorums(self):
        self.assertEqual(len({name for name, _, _ in MEMBERS}), 7)
        self.assertEqual({shard: [node for _, group, node in MEMBERS if group == shard]
                          for shard in (7, 8, 9)}, {7: [1, 2, 3], 8: [1], 9: [1, 2, 3]})

    def test_only_exact_commit_is_accepted_and_visibility_can_be_pending(self):
        external, txn = "15" * 16, "13" * 16
        receipt = dict(type="write", external_id=external, transaction_id=txn,
                       status=dict(type="committed", ordinal="9", visible=False))
        validate_receipt(receipt, external, txn)
        with self.assertRaises(RuntimeError):
            validate_receipt(receipt, external, txn, expected_visible=True)
        for bad in (dict(receipt, transaction_id="14" * 16),
                    dict(receipt, external_id="16" * 16),
                    dict(receipt, status=dict(receipt["status"], ordinal="10")),
                    dict(receipt, status=dict(receipt["status"], visible=0))):
            with self.subTest(receipt=bad), self.assertRaises(RuntimeError):
                validate_receipt(bad, external, txn)

    def test_unknown_read_never_contains_data_and_throttling_is_not_failover(self):
        msg = dict(http=503, error={"api": "velagraph.http.preview1", "error": {"code": "outcome_unknown"}})
        validate_error(msg, READ_ERRORS)
        for bad in (dict(msg, result={"rows": []}), dict(msg, http=429),
                    dict(msg, error=dict(msg["error"], rows=[]))):
            with self.subTest(response=bad), self.assertRaises(RuntimeError):
                validate_error(bad, READ_ERRORS)
