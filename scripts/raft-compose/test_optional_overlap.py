"""Synthetic unit fixtures. These tests never start or certify containers."""
from argparse import Namespace
from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from verify_optional_overlap import DIRECTIONS, gate, retained, scenario, traffic, verify


class Checks(unittest.TestCase):
    def test_evidence_selection(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            build = dict(revision="a"*40, tree="b"*40, member_sha256="c"*64, gateway_sha256="d"*64,
                         image_id="sha256:" + "e"*64)
            args = Namespace(folder=root, actions_run=["21", "1"], **build)
            with self.assertRaisesRegex(ValueError, "exactly one"):
                verify(args)
            path = root / "read-traffic" / "fixed-overlap-one" / "overlap.json"
            path.parent.mkdir(parents=True)
            report = dict(environment="single-host Docker Compose", run_id="21", attempt="1", **build)
            path.write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, "wrong overlap variant"):
                verify(args)
            report.update(read_traffic=[], traffic_recovery={}, traffic_fixture={})
            for key in (*build, "attempt", "run_id", "environment"):
                with self.subTest(field=key), self.assertRaises(ValueError):
                    path.write_text(json.dumps({**report, key: "wrong"}))
                    verify(args)
            duplicate = path.parent.with_name("fixed-overlap-two") / path.name
            duplicate.parent.mkdir()
            duplicate.write_text("{}")
            with self.assertRaisesRegex(ValueError, "exactly one"):
                verify(args)

    def traffic_fixture(self):
        t = dict(original_leader=1, kill_begin=10, leader_exited=11, replacement_leader=20,
                 original_id_visible=30, quorum_loss_check_started=36, minority_rejected=41)
        r = dict(traffic_recovery=dict(retry_start_ns=22, retry_finish_ns=30, first_ms={}),
                 traffic_fixture={}, read_traffic=[])
        for d in DIRECTIONS:
            q, rows = scenario.page_case([10], reverse=d == "incoming")
            r["traffic_fixture"][d] = dict(query=q, expected=rows)
            r["traffic_recovery"]["first_ms"][d] = 15 / 1e6
            for stage, start, addr, code in (("before", 2, "old", 200), ("old_exited", 12, "old", 503),
                                             ("recovered", 24, "new", 200), ("minority", 42, "new", 504)):
                sample = dict(stage=stage, start_ns=start, finish_ns=start+2, address=addr, direction=d, http=code)
                sample.update(open_start_ns=start, open_finish_ns=start+1)
                if code == 200:
                    sample.update(page=gate.page(rows), incarnation=addr,
                                  close_start_ns=start+1, close_finish_ns=start+2)
                else:
                    sample.update(error=dict(api="velagraph.http.preview1",
                                             error=dict(code="outcome_unknown" if code == 503 else "query_deadline")))
                r["read_traffic"].append(sample)
        return r, t

    def test_traffic(self):
        r, t = self.traffic_fixture()
        self.assertEqual(traffic(r, t)["overlapping_successes"], dict(outgoing=1, incoming=1))
        for i, changes in [(1, dict(http=429)), (3, dict(page={})), (2, dict(page=gate.page([]))),
                           (6, dict(start_ns=31, finish_ns=33)), (7, dict(stage="recovered"))]:
            bad = deepcopy(r)
            bad["read_traffic"][i].update(changes)
            with self.subTest(index=i), self.assertRaises(ValueError):
                traffic(bad, t)

    def test_only_open_can_overlap_retry(self):
        # Retry [22,30]. Both workers finish cleanup at 26 regardless of the response time.
        for finish in (21, 22, 23):
            r, t = self.traffic_fixture()
            for s in r["read_traffic"]:
                if s["stage"] == "recovered":
                    s.update(start_ns=20, open_start_ns=20, open_finish_ns=finish, close_start_ns=finish)
                    r["traffic_recovery"]["first_ms"][s["direction"]] = (finish-10) / 1e6
            with self.subTest(finish=finish):
                if finish <= 22:
                    with self.assertRaisesRegex(ValueError, "overlapping"):
                        traffic(r, t)
                else:
                    self.assertEqual(traffic(r, t)["overlapping_successes"], dict(outgoing=1, incoming=1))
                    r["traffic_recovery"]["first_ms"]["incoming"] = 16 / 1e6
                    with self.assertRaisesRegex(ValueError, "loaded recovery time"):
                        traffic(r, t)

    def test_incomplete_or_out_of_order_timings(self):
        for field, invalid in (("open_start_ns", 23), ("open_finish_ns", 24),
                               ("close_start_ns", 24), ("close_finish_ns", 27)):
            for value in (None, invalid):
                r, t = self.traffic_fixture()
                s = r["read_traffic"][6]
                if value is None:
                    del s[field]
                else:
                    s[field] = value
                with self.subTest(field=field, value=value), self.assertRaisesRegex(ValueError, "interval"):
                    traffic(r, t)

    def test_worker_dispatch_and_rejected_phase_cannot_substitute_for_open(self):
        r, t = self.traffic_fixture()
        sample = r["read_traffic"][6]
        sample.update(start_ns=24, open_start_ns=30, open_finish_ns=31,
                      close_start_ns=31, close_finish_ns=32, finish_ns=32)
        r["traffic_recovery"]["first_ms"]["incoming"] = 21 / 1e6
        with self.assertRaisesRegex(ValueError, "overlapping"):
            traffic(r, t)
        r, t = self.traffic_fixture()
        r["read_traffic"][1].update(start_ns=21, open_start_ns=21, open_finish_ns=22, finish_ns=22)
        with self.assertRaisesRegex(ValueError, "missing rejected phase"):
            traffic(r, t)

    def test_pages(self):
        def make(version, edges, owner):
            result = {}
            for d in DIRECTIONS:
                q, rows = scenario.page_case(edges, reverse=d == "incoming")
                pages = []
                for i, row in enumerate(rows):
                    body = dict(type="query_page" if i else "query_opened", query=q, page_size=1,
                                session=dict(version=str(version), incarnation=owner, token=d),
                                page=dict(rows=[row], total=len(rows), offset=i, completeness="unverified",
                                          next=str(i+1) if i+1 < len(rows) else None))
                    if i:
                        body["cursor"] = str(i)
                    pages.append(body)
                result[d] = dict(expected=rows, pages=pages)
            return result
        t = dict(v8_page_owner_open=dict(incarnation="old"))
        r = dict(v9=dict(incarnation="new"), v9_pages=make(9, [9, 10], "new"))
        for k in ("retained_page_after_exit", "retained_page_after_commit", "retained_page_at_minority"):
            r[k] = make(8, [10], "old")
        for k in ("old_token_on_replacement", "new_token_on_original"):
            r[k] = {d: dict(http=410, error=dict(api="velagraph.http.preview1",
                                                 error=dict(code="session_unavailable"))) for d in DIRECTIONS}
        self.assertEqual(retained(r, t)["foreign_cursor_http"], 410)
        for k in ("retained_page_at_minority", "v9_pages"):
            bad = deepcopy(r)
            bad[k]["incoming"]["pages"].pop()
            with self.assertRaises(ValueError):
                retained(bad, t)
        r["new_token_on_original"]["outgoing"]["http"] = 200
        with self.assertRaises(ValueError):
            retained(r, t)


if __name__ == "__main__":
    unittest.main()
