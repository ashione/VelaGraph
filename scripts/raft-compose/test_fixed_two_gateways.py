"""Oracle and typed-failure controls for the two-ingress fixture."""
from io import BytesIO
import json
import unittest
from urllib.error import HTTPError

from fixed_two_gateways import QUERY, WRONG_OWNER, exact_rows, page_receipt, rejected


class TwoIngressOracleTest(unittest.TestCase):
    def test_page_rejects_wrong_version_row_owner_and_missing_cursor(self):
        rows = exact_rows([10, 14])
        reply = dict(query=QUERY, session=dict(version="8"),
                     page=dict(rows=[rows[0]], offset=0, total=2, next="aa", completeness="unverified"))
        self.assertEqual(page_receipt(reply, 8, rows, 0, 1)["rows"], rows[:1])
        for changed in (
            dict(reply, session=dict(version="9")),
            dict(reply, page=dict(reply["page"], next=None)),
            dict(reply, page=dict(reply["page"], total=1)),
            dict(reply, page=dict(reply["page"], rows=[rows[1]])),
        ):
            with self.assertRaisesRegex(RuntimeError, "wrong fixed page"):
                page_receipt(changed, 8, rows, 0, 1)

    def test_wrong_owner_response_must_not_return_even_empty_result(self):
        def answer(body):
            def response():
                raise HTTPError("http://127.0.0.1", 410, "Gone", None,
                                BytesIO(json.dumps(body).encode()))
            return response

        correct = {"api": "velagraph.http.preview1", "error": {"code": "session_unavailable"}}
        self.assertEqual(rejected(answer(correct), WRONG_OWNER), dict(http=410, code="session_unavailable"))
        with self.assertRaisesRegex(RuntimeError, "wrong typed query rejection"):
            rejected(answer(dict(correct, result={"rows": []})), WRONG_OWNER)
        with self.assertRaisesRegex(RuntimeError, "query succeeded"):
            rejected(lambda: {"rows": []}, WRONG_OWNER)
