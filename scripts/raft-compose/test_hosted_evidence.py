import copy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import fixed_read as f
import verify_hosted_evidence as audit


class HostedEvidenceTests(unittest.TestCase):
    def test_five_distinct_instances(self):
        ids = {name: f"{i:064x}" for i, (name, _, _) in enumerate(f.MEMBERS, 1)}
        self.assertEqual(audit.containers(ids), set(ids.values()))
        ids["other"] = ids["voter1"]
        with self.assertRaisesRegex(ValueError, "distinct"):
            audit.containers(ids)

    def test_exact_rows_in_both_directions(self):
        out_path = f.paths([10, 21], f.SOURCE, f.TARGET)
        in_path = f.paths([10, 21], f.TARGET, f.SOURCE)
        cut = dict(version=9, incarnation="fixture",
                   outgoing=dict(version=9, incarnation="fixture", query=f.OUTGOING, actual=audit.page(out_path)),
                   incoming=dict(version=9, incarnation="fixture", query=f.INCOMING, actual=audit.page(in_path)))
        audit.fixed_cut(cut, 9, [10, 21])
        wrong = copy.deepcopy(cut)
        wrong["incoming"]["actual"] = audit.page(out_path)
        with self.assertRaisesRegex(ValueError, "incoming result"):
            audit.fixed_cut(wrong, 9, [10, 21])
        wrong = copy.deepcopy(cut)
        wrong["outgoing"]["version"] = 8
        with self.assertRaisesRegex(ValueError, "identity drifted"):
            audit.fixed_cut(wrong, 9, [10, 21])

    def test_quorum_loss_requires_exact_error_without_results(self):
        local = f.paths([11], f.TARGET, dict(partition=8, id="2"), owner=8)
        remote = f.paths([12], f.TARGET, f.SOURCE, owner=8)
        query = dict(partition=8, text="g.V(1).out('links').path()")
        loss = dict(version=12, query=query, baseline=dict(version=12, query=query, actual=audit.page(local + remote)),
                    healthy_path=local[0], minority="voter3", killed_follower="voter2", healthy={name: dict(identity=dict(group=shard, node=1), leader=1, voters=[1], sequence=3)
                            for name, shard in (("meta", 9), ("other", 8))},
                    rejected=dict(http=503, body=dict(api="velagraph.http.preview1", error=dict(code="outcome_unknown"))))
        audit.quorum(loss, "voter1", "voter3")
        loss["rejected"]["body"]["rows"] = local
        with self.assertRaisesRegex(ValueError, "error-only"):
            audit.quorum(loss, "voter1", "voter3")

    def test_both_producers_must_match_independent_build_and_attempt(self):
        rev, tree, member, gateway = "a"*40, "b"*40, "c"*64, "d"*64
        a = dict(revision=rev, tree=tree, run_id="12", attempt="1", member_sha256=member, gateway_sha256=gateway)
        def check(reports):
            audit.verify_build(reports, rev, tree, ("12", "1"), member, gateway)
        check([a, a.copy()])
        for field, value in (("tree", rev), ("attempt", "2"), ("run_id", "21"), ("member_sha256", gateway)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                wrong = dict(a, **{field: value})
                check([wrong, wrong.copy()])
        with self.assertRaises(ValueError):
            check([a, dict(a, attempt="2")])

    def test_network_cut_requires_one_report_from_this_job(self):
        rev, tree, member, gateway = "a"*40, "b"*40, "c"*64, "d"*64
        report = dict(revision=rev, tree=tree, run_id="12", attempt="1",
                      member_sha256=member, gateway_sha256=gateway)
        with TemporaryDirectory() as t:
            root = Path(t)
            path = root / "fixed-network-cut-test" / "network-cut.json"
            path.parent.mkdir()

            def check():
                audit.network_cut(root, rev, tree, ("12", "1"), member, gateway)

            with self.assertRaisesRegex(ValueError, "exactly one"):
                check()
            for key in report:
                with self.subTest(field=key), self.assertRaisesRegex(ValueError, "mismatch"):
                    path.write_text(json.dumps({**report, key: "wrong"}))
                    check()
            duplicate = root / "fixed-network-cut-other" / path.name
            duplicate.parent.mkdir()
            duplicate.write_text("{}")
            with self.assertRaisesRegex(ValueError, "exactly one"):
                check()

    def test_network_cut_binds_raw_prepare_to_both_recoveries(self):
        marker = dict(stage="before_prepare", node=1, shard=7, nonce=91, transaction=list(range(16)))
        pending = dict(type="write", external_id="15"*16, transaction_id=bytes(range(16)).hex(),
                       status=dict(type="pending"))
        visible = dict(pending, status=dict(type="committed", ordinal="9", visible=True))
        report = dict(request=dict(external_id="15"*16, mutation=f.edge(21)), held_prepare=marker,
                      status_during_cut=pending, status_before_retry=pending, original_retry=visible,
                      duplicate_retry=visible, restored_retry=visible)
        with TemporaryDirectory() as t:
            root = Path(t)
            gate = root / "prepare-witness"
            gate.mkdir()
            for phase in ("held", "released"):
                path = gate / f"{phase}.json"
                path.write_text(json.dumps(marker))
                report[f"{phase}_sha256"] = f.sha256(path)
            audit.network_prepare(report, root, 1)
            for phase in ("held", "released"):
                path = gate / f"{phase}.json"
                path.unlink()
                with self.assertRaises(FileNotFoundError):
                    audit.network_prepare(report, root, 1)
                path.write_text(json.dumps(dict(marker, nonce=92)))
                with self.assertRaisesRegex(ValueError, "witness"):
                    audit.network_prepare({**report, f"{phase}_sha256": f.sha256(path)}, root, 1)
                path.write_text(json.dumps(marker))
            for change in (dict(stage="prepared"), dict(node=2), dict(nonce=True),
                           dict(shard=8), dict(transaction=[0]*16)):
                with self.subTest(change=change), self.assertRaisesRegex(ValueError, "identity"):
                    audit.network_prepare(dict(report, held_prepare=dict(marker, **change)), root, 1)
            for key in ("status_during_cut", "status_before_retry", "original_retry",
                        "duplicate_retry", "restored_retry"):
                with self.subTest(receipt=key), self.assertRaises(ValueError):
                    audit.network_prepare({**report, key: dict(report[key], transaction_id="ff"*16)}, root, 1)

    def test_duplicate_json_fields(self):
        with TemporaryDirectory() as t:
            path = Path(t) / "result.json"
            path.write_text('{"phase":{"node":1,"node":2}}')
            with self.assertRaisesRegex(ValueError, "duplicate JSON key"):
                audit.load(path)

    def test_ambiguity_is_not_a_pass(self):
        with TemporaryDirectory() as t:
            root = Path(t)
            with self.assertRaisesRegex(ValueError, "exactly one"):
                audit.only(root, "fixed-overlap-*/overlap.json")
            for n in range(2):
                path = root / f"fixed-overlap-{n}" / "overlap.json"
                path.parent.mkdir()
                path.write_text("{}")
            with self.assertRaisesRegex(ValueError, "exactly one"):
                audit.only(root, "fixed-overlap-*/overlap.json")
