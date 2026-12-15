"""CLI regressions for the external fixed-read harness."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import fixed_read

from external_fixed import ExternalMembers, ExternalPlacement, main
from fixed_read import MEMBERS

HERE = Path(__file__).resolve().parent


class ExternalFixtureTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.control = self.root / "control"
        self.control.write_text("#!/bin/sh\necho called >> \"$TMPDIR/calls\"\nexit 17\n")
        self.control.chmod(0o700)
        self.nodes = {}
        for index, (name, shard, _) in enumerate(MEMBERS):
            self.nodes[name] = dict(managed=f"127.0.0.1:{8000 + index}")
            if shard != 9:
                self.nodes[name]["graph"] = f"[::1]:{9000 + index}"
        self.manifest = dict(run_id="isolated-test", nodes=self.nodes)

    def invoke(self):
        config = self.root / "manifest.json"
        config.write_text(json.dumps(self.manifest))
        result = subprocess.run([sys.executable, HERE / "external_fixed.py", "--manifest", config,
                                 "--control", self.control, "--gateway", sys.executable],
                                env=dict(os.environ, TMPDIR=str(self.root)), capture_output=True, text=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        evidence, = self.root.glob("velagraph-fixed-external-*")
        report = json.loads((evidence / "result.json").read_text())
        self.assertEqual(report["status"], "failed")
        self.assertFalse(report["physical_hosts_verified"])
        return report

    def test_existing_version_closes_latest_session_and_fails(self):
        session = dict(version="1")
        reply = dict(session=session, query=dict(partition=7, text="g.V(1)"),
                     page=dict(rows=[], total=0, offset=0, next=None, completeness="unverified"))
        with patch.object(fixed_read, "post", side_effect=[reply, {}]) as post:
            with self.assertRaisesRegex(RuntimeError, "observed version 1"):
                fixed_read.verify_fresh_fixture("gateway")
        calls = [call.args for call in post.call_args_list]
        self.assertEqual([action for _, action, _ in calls], ["queries:open", "queries:close"])
        self.assertEqual(calls[0][2]["read"], dict(type="latest"))
        self.assertEqual(calls[1][2], dict(session=session))

    def test_duplicate_endpoint_fails_before_control(self):
        self.nodes["other"]["graph"] = self.nodes["meta"]["managed"]
        self.assertIn("duplicate endpoint", self.invoke()["error"])
        self.assertFalse((self.root / "calls").exists())

    def test_network_route_requires_local_forward(self):
        self.nodes["other"]["graph"] = "192.0.2.7:9000"
        self.assertIn("loopback", self.invoke()["error"])
        self.assertFalse((self.root / "calls").exists())

    def test_controller_failure_is_not_missing_readiness(self):
        report = self.invoke()
        self.assertIn("controller ready meta exited 17", report["error"])
        self.assertEqual(report["topology"], self.manifest)
        self.assertEqual((self.root / "calls").read_text().splitlines(), ["called"])

    def test_controller_receipts_for_live_voter(self):
        sample = dict(identity=dict(group=7, node=2), term=5, leader=2, sequence=9)
        receipt = dict(run_id="isolated-test", node="voter2")
        ready = json.dumps(dict(**receipt, endpoints=self.nodes["voter2"], sample=sample))
        stopped = json.dumps(dict(**receipt, stopped=True))
        self.control.write_text(
            "#!/bin/sh\n"
            'case "$#/$1/$2/$3" in\n'
            f"  3/ready/isolated-test/voter2) echo '{ready}' ;;\n"
            f"  3/kill/isolated-test/voter2) echo '{stopped}' ;;\n"
            "  *) exit 1 ;;\nesac\n")
        cluster = ExternalMembers(self.manifest, self.control, self.root)
        self.assertEqual(cluster.ready("voter2"), sample)
        cluster.kill("voter2")
        entries = [json.loads(line) for line in cluster.log.read_text().splitlines()]
        self.assertEqual(entries, [dict(action="kill", **receipt), dict(**receipt, stopped=True)])

    def test_ready_receipt_must_match_requested_run_and_node(self):
        self.control.write_text("#!/bin/sh\necho '{\"run_id\":\"old\",\"node\":\"meta\",\"sample\":null}'\n")
        self.assertIn("wrong fixture or node", self.invoke()["error"])

    def test_mixed_controller_and_forward_map_is_rejected(self):
        self.control.write_text(
            "#!/bin/sh\necho '{\"run_id\":\"isolated-test\",\"node\":\"meta\","
            '\"endpoints\":{\"managed\":\"127.0.0.1:9999\"},\"sample\":null}\'\n')
        self.assertIn("endpoints disagree with manifest for meta", self.invoke()["error"])
        self.assertFalse(any(self.root.rglob("lifecycle.jsonl")))

    def test_conflicting_stop_receipt_leaves_only_the_dispatch(self):
        self.control.write_text(
            "#!/bin/sh\necho '{\"run_id\":\"isolated-test\",\"node\":\"voter2\",\"stopped\":false,\"stopped\":true}'\n")
        cluster = ExternalMembers(self.manifest, self.control, self.root)
        with self.assertRaisesRegex(ValueError, "duplicate JSON field"):
            cluster.kill("voter2")
        self.assertEqual(json.loads(cluster.log.read_text()), dict(action="kill", run_id="isolated-test", node="voter2"))

    def test_kill_receipt_must_match_requested_run_and_node(self):
        self.control.write_text("#!/bin/sh\necho '{\"run_id\":\"old\",\"node\":\"voter2\",\"stopped\":true}'\n")
        cluster = ExternalMembers(self.manifest, self.control, self.root)
        with self.assertRaisesRegex(ValueError, "unexpected kill target"):
            cluster.kill("meta")
        self.assertFalse(cluster.log.exists())
        with self.assertRaisesRegex(RuntimeError, "did not confirm"):
            cluster.kill("voter2")
        self.assertEqual(json.loads(cluster.log.read_text()), dict(action="kill", run_id="isolated-test", node="voter2"))


class ExternalPlacementTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.fixture = self.root / "fixture"
        self.fixture.mkdir()
        self.helper = self.root / "fake-probe"
        self.cluster = ExternalMembers(
            dict(run_id="separate-phases", nodes={
                name: dict(managed=f"127.0.0.1:{8000 + index}",
                           **({"graph": f"127.0.0.1:{9000 + index}"} if shard != 9 else {}))
                for index, (name, shard, _) in enumerate(MEMBERS)}),
            None, self.fixture)
        self.before = self.routes("voter1")
        self.after = self.routes("voter2")

    def routes(self, leader):
        ids = {name: (shard, node) for name, shard, node in MEMBERS}

        def route(name):
            shard, node = ids[name]
            links = self.cluster.nodes[name]
            identity = dict(group=shard, node=node, target=dict(shard=shard, epoch=1))
            return dict(identity=identity, endpoint=links["managed"],
                        **({"graph_endpoint": links["graph"]} if shard != 9 else {}))

        return dict(coordinator=route("meta"), members=[route(leader), route("other")], binding={})

    def reports(self, routes):
        def keys(partition):
            return fixed_read.graph_keys(
                partition, [(7, 1), (7, 2), (8, 1)],
                [(7, 1, "knows", 10, 8, 1), (7, 1, "ignores", 11, 8, 1),
                 (8, 1, "mentors", 10, 7, 2), (8, 1, "mentors", 14, 7, 2),
                 (8, 1, "ignores", 15, 7, 2)])

        return [dict(shard=r["identity"]["group"], identity=r["identity"], endpoint=r["endpoint"],
                     epoch=1, version=8, applied_prefix=8,
                     keys=[list(bytes.fromhex(k)) for k in keys(r["identity"]["group"])])
                for r in routes["members"]]

    def probe(self, before, after, *, failure=False):
        lines = [
            "#!" + sys.executable,
            "import json, os, pathlib, sys",
            "assert sys.argv[1:] == ['compose_fixed::placement', '--exact', '--ignored', '--nocapture']",
            "output = pathlib.Path(os.environ['FIXED_PLACEMENT_OUTPUT'])",
            "assert not output.exists()",
            "assert os.environ['FIXED_PLACEMENT_VERSION'] == '8'",
            "route = json.loads(os.environ['FIXED_PLACEMENT_ROUTES'])['members'][0]['identity']['node']",
            f"reports = {dict(zip((1, 2), (before, after)))!r}",
            "if reports[route] is not None:",
            "    output.write_text(json.dumps(reports[route]))",
            "raise SystemExit(17)" if failure else "raise SystemExit(0)",
        ]
        self.helper.write_text("\n".join(lines) + "\n")
        self.helper.chmod(0o700)
        return ExternalPlacement(self.helper, self.fixture, self.cluster)

    def test_fresh_after_accepts_unchanged_other_identity_keys_and_prefix(self):
        a, b = self.reports(self.before), self.reports(self.after)
        self.assertEqual(a[1], b[1])
        run = self.probe(a, b)
        prior = run("before", self.before, 8)
        later = run("after", self.after, 8)
        self.assertEqual(prior["run_id"], later["run_id"])
        self.assertEqual(prior["invocation_id"], later["invocation_id"])
        self.assertNotEqual(prior["report"], later["report"])
        self.assertNotEqual(prior["report_sha256"], later["report_sha256"])
        for phase, result, routes in [("before", prior, self.before), ("after", later, self.after)]:
            raw = self.fixture / result["report"]
            self.assertEqual(result["report_sha256"], hashlib.sha256(raw.read_bytes()).hexdigest())
            self.assertEqual(result["routes"], routes)
            self.assertEqual(result["phase"], phase)
            self.assertTrue(raw.with_name("request.json").is_file())
            self.assertEqual(len(result["participants"]), 2)
            self.assertTrue(all("container" not in p for p in result["participants"]))
        with self.assertRaisesRegex(ValueError, "unexpected placement phase"):
            run("after", self.after, 8)

    def test_after_requires_new_output_and_does_not_reuse_preexisting_report(self):
        run = self.probe(self.reports(self.before), None)
        run("before", self.before, 8)
        with self.assertRaisesRegex(RuntimeError, "did not create a participant report: after"):
            run("after", self.after, 8)
        stage = self.fixture / "placement-after"
        (stage / "participants.json").write_text(json.dumps(self.reports(self.after)))
        with self.assertRaises(FileExistsError):
            run("after", self.after, 8)
        self.assertEqual(set(run.receipts), {"before"})

    def test_probe_nonzero_rejects_apparently_valid_report(self):
        run = self.probe(self.reports(self.before), self.reports(self.after), failure=True)
        with self.assertRaises(subprocess.CalledProcessError):
            run("before", self.before, 8)
        self.assertFalse(run.receipts)

    def test_rejects_wrong_endpoint_and_version_before_invoking_probe(self):
        run = self.probe(self.reports(self.before), self.reports(self.after))
        wrong = self.routes("voter1")
        wrong["members"][1]["endpoint"] = "127.0.0.1:19004"
        with self.assertRaisesRegex(ValueError, "disagree with the fixture inventory"):
            run("before", wrong, 8)
        self.assertFalse((self.fixture / "placement-before").exists())
        run("before", self.before, 8)
        with self.assertRaisesRegex(ValueError, "at the same version"):
            run("after", self.after, 9)
        self.assertFalse((self.fixture / "placement-after").exists())

    def test_wrong_owner_same_key_count_wrong_route_and_missing_participant(self):
        a, b = self.reports(self.before), self.reports(self.after)

        def index_edge_10(report):
            key = b"graph/v2/p/" + report["shard"].to_bytes(4, "big") + b"/edge/" + (10).to_bytes(8, "big")
            return report["keys"].index(list(key))

        i, j = (index_edge_10(r) for r in b)
        b[0]["keys"][i], b[1]["keys"][j] = b[1]["keys"][j], b[0]["keys"][i]
        for case, after in (("wrong owner", b), ("old route", a), ("missing", b[:1])):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                run = self.probe(a, after)
                run.root = Path(tmp)
                run("before", self.before, 8)
                with self.assertRaisesRegex(ValueError, "incorrect placement|exactly two participant"):
                    run("after", self.after, 8)
                self.assertEqual(set(run.receipts), {"before"})

    def test_cli_placement_optional_and_fails_when_required_receipts_missing(self):
        run = self.probe(self.reports(self.before), self.reports(self.after))
        manifest = self.root / "manifest.json"
        manifest.write_text(json.dumps(dict(run_id=self.cluster.run_id, nodes=self.cluster.nodes)))
        args = ["external_fixed.py", "--manifest", str(manifest),
                "--control", sys.executable, "--gateway", sys.executable]
        stub = dict(before=dict(version="8"), current=dict(version="9"))
        with patch("external_fixed.tempfile.mkdtemp", return_value=str(self.fixture)), \
             patch.object(ExternalMembers, "ready"), patch("external_fixed.scenario", return_value=stub):
            with patch.object(sys, "argv", args):
                main()
            path = self.fixture / "result.json"
            without = json.loads(path.read_text())
            self.assertEqual(without["placement_mode"], "not-requested")
            self.assertNotIn("placement", without)
            with patch.object(sys, "argv", args + ["--placement-probe", str(run.helper)]):
                with self.assertRaisesRegex(RuntimeError, "did not return both verified"):
                    main()
            required = json.loads(path.read_text())
            self.assertEqual(required["placement_mode"], "fixed-version-inventory")
            self.assertEqual(required["status"], "failed")
            self.assertFalse(required["physical_hosts_verified"])

    def test_session_ownership_requires_placement_before_any_fixture_action(self):
        args = ["external_fixed.py", "--manifest", "unused",
                "--control", "unused", "--gateway", "unused", "--session-ownership"]
        with patch.object(sys, "argv", args), \
             patch("external_fixed.tempfile.mkdtemp") as directory, \
             patch.object(ExternalMembers, "ready") as fixture, \
             patch("sys.stderr") as error:
            with self.assertRaises(SystemExit) as raised:
                main()
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("requires --placement-probe", "".join(str(c) for c in error.write.call_args_list))
        directory.assert_not_called()
        fixture.assert_not_called()

    def test_prepared_overlap_requires_probe_and_its_own_fixture(self):
        args = ["external_fixed.py", "--manifest", "unused", "--control", sys.executable,
                "--gateway", sys.executable, "--prepared-overlap"]
        for extra in ([], ["--placement-probe", sys.executable, "--session-ownership"]):
            with self.subTest(extra=extra), patch.object(sys, "argv", args + extra), patch("sys.stderr"), \
                 patch("external_fixed.load_manifest") as load, self.assertRaises(SystemExit) as error:
                main()
            self.assertEqual(error.exception.code, 2)
            load.assert_not_called()

    def test_placement_alone_cannot_pass_prepared_overlap(self):
        run = self.probe(self.reports(self.before), self.reports(self.after))
        manifest = self.root / "manifest.json"
        manifest.write_text(json.dumps(dict(run_id=self.cluster.run_id, nodes=self.cluster.nodes)))
        args = ["external_fixed.py", "--manifest", str(manifest), "--control", sys.executable,
                "--gateway", sys.executable, "--placement-probe", str(run.helper), "--prepared-overlap"]

        def incomplete(opts, root, cluster, evidence, *, placement):
            self.assertEqual(opts.member, run.helper)
            self.assertEqual(cluster.run_id, self.cluster.run_id)
            self.assertIsNone(opts.image)
            evidence["placement"] = {phase: placement(phase, routes, 8)
                                     for phase, routes in [("before", self.before), ("after", self.after)]}

        with patch("external_fixed.tempfile.mkdtemp", return_value=str(self.fixture)), \
             patch.object(ExternalMembers, "ready"), patch("external_fixed.scenario") as default, \
             patch("external_fixed.run_overlap", side_effect=incomplete), patch.object(sys, "argv", args):
            with self.assertRaisesRegex(RuntimeError, "incomplete prepared overlap"):
                main()
        default.assert_not_called()
        result = json.loads((self.fixture / "result.json").read_text())
        self.assertFalse(result["physical_hosts_verified"])
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["scenario"], "prepared-overlap")

    def test_session_ownership_dispatch_and_required_receipts(self):
        run = self.probe(self.reports(self.before), self.reports(self.after))
        manifest = self.root / "manifest.json"
        manifest.write_text(json.dumps(dict(run_id=self.cluster.run_id, nodes=self.cluster.nodes)))
        args = ["external_fixed.py", "--manifest", str(manifest), "--control", sys.executable,
                "--gateway", sys.executable, "--placement-probe", str(run.helper), "--session-ownership"]

        def stub(root, gateway, cluster, placement):
            self.assertEqual(Path(sys.executable).resolve(), gateway)
            self.assertEqual(root, self.fixture)
            self.assertEqual(cluster.run_id, self.cluster.run_id)
            return dict(before=dict(version="8"), current=dict(version="9"),
                        placement=dict(before=placement("before", self.before, 8),
                                       after=placement("after", self.after, 8)))

        with patch("external_fixed.tempfile.mkdtemp", return_value=str(self.fixture)), \
             patch.object(ExternalMembers, "ready"), patch("external_fixed.scenario") as default, \
             patch("external_fixed.session_ownership_scenario", side_effect=stub) as dual, \
             patch.object(sys, "argv", args):
            with self.assertRaisesRegex(RuntimeError, "session ownership and quorum receipts"):
                main()
        default.assert_not_called()
        dual.assert_called_once()
        result = json.loads((self.fixture / "result.json").read_text())
        self.assertEqual(result["scenario"], "session-ownership")
        self.assertEqual(result["status"], "failed")
        self.assertFalse(result["physical_hosts_verified"])

    def test_cli_retains_both_verified_receipts_when_enabled(self):
        run = self.probe(self.reports(self.before), self.reports(self.after))
        manifest = self.root / "manifest.json"
        manifest.write_text(json.dumps(dict(run_id=self.cluster.run_id, nodes=self.cluster.nodes)))

        def stub(gateway, root, cluster, placement):
            return dict(before=dict(version="8"), current=dict(version="9"),
                        placement=dict(before=placement("before", self.before, 8),
                                       after=placement("after", self.after, 8)))

        with patch("external_fixed.tempfile.mkdtemp", return_value=str(self.fixture)), \
             patch.object(ExternalMembers, "ready"), patch("external_fixed.scenario", side_effect=stub), \
             patch.object(sys, "argv", ["external_fixed.py", "--manifest", str(manifest),
                          "--control", sys.executable, "--gateway", sys.executable,
                          "--placement-probe", str(run.helper)]):
            main()
        result = json.loads((self.fixture / "result.json").read_text())
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["placement_mode"], "fixed-version-inventory")
        self.assertFalse(result["physical_hosts_verified"])
        self.assertEqual(set(result["placement"]), {"before", "after"})
        self.assertTrue(all(len(r["participants"]) == 2 for r in result["placement"].values()))
