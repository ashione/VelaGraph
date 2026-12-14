"""Fault-time Submit outcomes must agree with the eventual visible receipt."""
import unittest

from fixed_overlap import check_submit_outcome, page_case, verify_page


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


class RetainedPageTest(unittest.TestCase):
    def test_versions_disagree_at_the_same_page_number_in_both_directions(self):
        for reverse in (False, True):
            query, old = page_case([10], reverse)
            current_query, fresh = page_case([9, 10], reverse)
            self.assertEqual(query, current_query)
            self.assertEqual(len(old), 2)
            self.assertEqual(len(fresh), 4)
            self.assertNotEqual(old[1], fresh[1])
            self.assertTrue(all(row in fresh for row in old))
            for row in fresh:
                self.assertEqual([7, 8] if not reverse else [8, 7],
                                 [e["partition"] for e in row["elements"] if e["type"] == "edge"])

    def test_rejects_a_relabelled_or_incomplete_continuation(self):
        query, rows = page_case([10])
        session = dict(version="8", incarnation="11" * 16, token="12" * 16)
        cursor = "13" * 32
        correct = dict(type="query_page", session=session, query=query, cursor=cursor, page_size=1,
                       page=dict(rows=[rows[1]], total=2, offset=1, next=None, completeness="unverified"))
        self.assertIsNone(verify_page(correct, query, session, rows, 1, cursor))
        for wrong in (dict(rows=[rows[0]]), dict(total=1), dict(offset=True),
                      dict(next=""), dict(completeness="complete")):
            with self.subTest(wrong=wrong), self.assertRaises(RuntimeError):
                verify_page(dict(correct, page=dict(correct["page"], **wrong)), query, session, rows, 1, cursor)
        with self.assertRaises(RuntimeError):
            verify_page(dict(correct, session=dict(session, version="9")), query, session, rows, 1, cursor)
        with self.assertRaises(RuntimeError):
            verify_page(dict(correct, cursor="14" * 32), query, session, rows, 1, cursor)
