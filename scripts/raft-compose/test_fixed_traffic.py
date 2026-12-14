import io
import json
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from fixed_traffic import ReadTraffic, check_page, query_page

QUERY = dict(partition=7, text="g.V(1).out('knows').out('mentors').path()")
ROWS = [dict(type="path", elements=[dict(type="edge", partition=7, id="10")]),
        dict(type="path", elements=[dict(type="edge", partition=8, id="10")])]
SESSION = dict(version="8", incarnation="test")
PAGE = dict(rows=ROWS, total=2, offset=0, next=None, completeness="unverified")


def http_error(body, code=503):
    return HTTPError("http://127.0.0.1", code, "test response", {}, io.BytesIO(json.dumps(body).encode()))


class FixedTrafficTest(unittest.TestCase):
    def test_success_checks_every_path_and_its_owner(self):
        self.assertEqual(check_page(dict(session=SESSION, query=QUERY, page=PAGE), QUERY, ROWS, 8), SESSION)
        wrong_owner = dict(type="path", elements=[dict(type="edge", partition=8, id="10")])
        for bad in (dict(PAGE, rows=ROWS[:1], total=1), dict(PAGE, rows=[wrong_owner, ROWS[1]]),
                    dict(PAGE, rows=ROWS[::-1]), dict(PAGE, next={"offset": 2})):
            with self.subTest(bad=bad), self.assertRaises(RuntimeError):
                check_page(dict(session=SESSION, query=QUERY, page=bad), QUERY, ROWS, 8)

    def test_open_and_close_have_separate_client_intervals(self):
        calls = []

        def opened(*args):
            calls.append(time.monotonic_ns())
            return dict(session=SESSION, query=QUERY, page=PAGE)

        def closed(address, action, body):
            calls.append(time.monotonic_ns())
            self.assertEqual((action, body), ("queries:close", dict(session=SESSION)))

        with patch("fixed_traffic.f.open_query", side_effect=opened), patch("fixed_traffic.f.post", side_effect=closed):
            result = query_page("127.0.0.1:0", QUERY, ROWS, 8)
        self.assertTrue(result["open_start_ns"] <= calls[0] <= result["open_finish_ns"]
                        <= result["close_start_ns"] <= calls[1] <= result["close_finish_ns"])

    def test_structured_error_cannot_carry_partial_result(self):
        body = dict(api="velagraph.http.preview1", error=dict(code="query_unavailable"))
        with patch("fixed_traffic.f.open_query", side_effect=http_error(body)):
            result = query_page("127.0.0.1:0", QUERY, ROWS, 8)
            self.assertLess(result.pop("open_start_ns"), result.pop("open_finish_ns"))
            self.assertEqual(result, dict(http=503, error=body))
        with patch("fixed_traffic.f.open_query", side_effect=http_error(dict(body, rows=ROWS[:1]))):
            with self.assertRaisesRegex(RuntimeError, "unexpected loaded query response"):
                query_page("127.0.0.1:0", QUERY, ROWS, 8)

    def test_capacity_response_does_not_qualify_as_failover(self):
        body = dict(api="velagraph.http.preview1", error=dict(code="query_resource_exhausted"))
        with patch("fixed_traffic.f.open_query", side_effect=http_error(body, 429)):
            with self.assertRaisesRegex(RuntimeError, "unexpected loaded query response: HTTP 429"):
                query_page("127.0.0.1:0", QUERY, ROWS, 8)

    def test_closing_failure_never_counts_as_rejected_open(self):
        body = dict(api="velagraph.http.preview1", error=dict(code="query_unavailable"))
        with patch("fixed_traffic.f.open_query", return_value=dict(session=SESSION, query=QUERY, page=PAGE)):
            with patch("fixed_traffic.f.post", side_effect=http_error(body)):
                with self.assertRaises(HTTPError):
                    query_page("127.0.0.1:0", QUERY, ROWS, 8)

    def test_worker_rejects_any_success_on_fresh_minority_request(self):
        evidence = []
        with patch("fixed_traffic.query_page", return_value=dict(http=200, page=PAGE)):
            traffic = ReadTraffic({"outgoing": dict(query=QUERY, expected=ROWS)}, evidence)
            traffic.route("minority", "127.0.0.1:0")
            try:
                with self.assertRaisesRegex(RuntimeError, "minority concurrent read failed"):
                    traffic.wait("minority", {503, 504})
            finally:
                with self.assertRaisesRegex(RuntimeError, "served unexpectedly"):
                    traffic.stop()
        self.assertEqual(evidence[0]["http"], 200)
