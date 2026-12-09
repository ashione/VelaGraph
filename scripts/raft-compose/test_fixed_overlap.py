"""Fault-time Submit outcomes must agree with the eventual visible receipt."""
import unittest

from fixed_overlap import check_submit_outcome


class SubmitOutcomeTest(unittest.TestCase):
    receipt = dict(type="write", external_id="15" * 16, transaction_id="27" * 16,
                   status=dict(type="committed", ordinal="9", visible=True))

    def test_only_visibility_can_change_on_retry(self):
        for visible in (True, False):
            status = dict(self.receipt["status"], visible=visible)
            check_submit_outcome(dict(http=200, result=dict(self.receipt, status=status)), self.receipt)
        for change in (dict(type="aborted"), dict(visible=1), dict(ordinal="10")):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                status = dict(self.receipt["status"], **change)
                check_submit_outcome(dict(http=200, result=dict(self.receipt, status=status)), self.receipt)

    def test_query_failures_do_not_explain_a_submit(self):
        def failure(http, code):
            return dict(http=http, error={"api": "velagraph.http.preview1", "error": {"code": code}})
        check_submit_outcome(failure(503, "outcome_unknown"), self.receipt)
        for response in (failure(503, "query_unavailable"), failure(504, "query_deadline")):
            with self.subTest(response=response), self.assertRaises(RuntimeError):
                check_submit_outcome(response, self.receipt)
