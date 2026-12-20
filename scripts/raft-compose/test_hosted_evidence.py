import copy
import json
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import fixed_read as f
import verify_hosted_evidence as audit


class HostedEvidenceTests(unittest.TestCase):
    def test_five_distinct_instances(self):
        ids = {name: f"{i:064x}" for i, (name, _, _) in enumerate(f.MEMBERS, 1)}
        self.assertEqual(audit.containers(ids), set(ids.values()))
        ids["other"] = ids["voter1"]
        with self.assertRaisesRegex(ValueError, "distinct"):
            audit.containers(ids)

    def test_overlap_fixture_needs_its_own_routes_keys_and_sessions(self):
        ids = {name: f"{i:064x}" for i, (name, _, _) in enumerate(f.MEMBERS, 1)}
        receipt = dict(status=dict(visible=True))
        run = dict(members=ids, duplicate_receipt=receipt, placement={}, label_paths={}, labels_recovered_ms=30,
                   minority=dict(version=12, baseline=dict(incarnation="after")),
                   events=[dict(stage="v8_complete", elapsed_ms=10),
                           dict(stage="original_id_visible", elapsed_ms=20, receipt=receipt),
                           dict(stage="kill_begin", monotonic_ns=10),
                           dict(stage="minority_rejected", monotonic_ns=40_000_010)])
        vertices = [(7, 1), (7, 2), (8, 1)]
        edges = [(7, 1, "knows", 10, 8, 1), (7, 1, "ignores", 11, 8, 1),
                 (8, 1, "mentors", 10, 7, 2), (8, 1, "mentors", 14, 7, 2), (8, 1, "ignores", 15, 7, 2)]

        def query(session, version, request, rows):
            return dict(incarnation=session, version=version, query=request, actual=audit.page(rows))

        with TemporaryDirectory() as temp, patch.object(f, "read_query", query):
            root = Path(temp)
            run["before"] = f.read_cut("before", 8, [10])
            run["recovered_v8"] = f.read_cut("after", 8, [10])
            for phase, node, key, stage in (("before", 1, "old_leader", "original_leader"),
                                           ("after", 2, "new_leader", "replacement_leader")):
                name = f"voter{node}"
                routes, rows = dict(members=[], binding={}, coordinator={}), []
                for shard, voter in ((7, node), (8, 1)):
                    identity = dict(group=shard, node=voter, target=dict(shard=shard, epoch=1))
                    endpoint = f"127.0.0.1:80{shard}{voter}"
                    routes["members"].append(dict(identity=identity, endpoint=endpoint))
                    rows.append(dict(shard=shard, identity=identity, endpoint=endpoint, version=8,
                                     epoch=1, applied_prefix=8, keys=[list(bytes.fromhex(k))
                                         for k in f.graph_keys(shard, vertices, edges)]))
                run[key] = [name, dict(term=node, leader=node, voters=[1, 2, 3], identity=rows[0]["identity"])]
                run["events"].append(dict(stage=stage, name=name, term=node, routes=routes))
                run["label_paths"][phase] = f.read_label_paths(phase, 8)
                (root / f"{phase}-placement.json").write_text(json.dumps(rows))
                with patch.object(f.subprocess, "run"):
                    run["placement"][phase] = f.collect_placement("probe", root, phase, routes, ids, 8)

            self.assertEqual(audit.verify_fixture(run, root, ("seed", "rebound")), 0.03)
            with self.assertRaisesRegex(ValueError, "borrowed placement session"):
                audit.verify_fixture(run, root, ("before", "rebound"))
            for change in (
                lambda r: r["events"][-1]["routes"].update(binding={"other": 1}),
                lambda r: r.update(labels_recovered_ms=41),
                lambda r: r["placement"]["after"][0].update(container=ids["voter1"]),
                lambda r: r["events"][-1]["routes"]["members"][0].update(endpoint="another-run"),
                lambda r: r["new_leader"][1].update(term=1),
                lambda r: r["label_paths"]["after"]["matching"]["incoming"]["actual"]["rows"].reverse(),
                lambda r: r["label_paths"]["before"]["distractor"]["outgoing"].update(incarnation="after"),
                lambda r: r.update(labels_recovered_ms=19),
            ):
                wrong = copy.deepcopy(run)
                change(wrong)
                with self.assertRaises(ValueError):
                    audit.verify_fixture(wrong, root, ("seed", "rebound"))
            raw = root / "after-placement.json"
            raw.unlink()
            with self.assertRaises(FileNotFoundError):
                audit.verify_fixture(run, root, ("seed", "rebound"))
            raw.write_bytes((root / "before-placement.json").read_bytes())
            with self.assertRaises(ValueError):
                audit.verify_fixture(run, root, ("seed", "rebound"))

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

    def test_cli_rejects_matching_images_that_disagree_with_the_operator(self):
        rev, tree, member, gateway = "a"*40, "b"*40, "c"*64, "d"*64
        build = dict(revision=rev, tree=tree, run_id="12", attempt="1", member_sha256=member,
                     gateway_sha256=gateway, environment="single-host Docker Compose")
        wrong = "sha256:" + "e"*64
        with TemporaryDirectory() as temp:
            root = Path(temp)
            for start, path, image, roster in (
                (1, "velagraph-fixed-compose-test/result.json", "image", "containers"),
                (6, "fixed-overlap-test/overlap.json", "image_id", "members"),
            ):
                ids = {name: f"{i:064x}" for i, (name, _, _) in enumerate(f.MEMBERS, start)}
                (root / path).parent.mkdir()
                (root / path).write_text(json.dumps({**build, image: wrong, roster: ids}))
            proc = subprocess.run(
                [sys.executable, "-B", audit.__file__, str(root), "--revision", rev, "--tree", tree,
                 "--actions-run", "12", "1", "--member-sha256", member, "--gateway-sha256", gateway,
                 "--image-id", "sha256:" + "f"*64], capture_output=True, text=True, check=False)
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(proc.stdout, "")
            self.assertIn("unexpected default runtime image", proc.stderr)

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
