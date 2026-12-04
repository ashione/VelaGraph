"""CLI regressions for the external fixed-read harness."""
from contextlib import nullcontext
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import fixed_read

from external_fixed import ExternalMembers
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

    def test_existing_version_closes_session_before_writes_or_faults(self):
        session = dict(version="1")
        reply = dict(session=session, query=dict(partition=7, text="g.V(1)"),
                     page=dict(rows=[], total=0, offset=0, next=None, completeness="unverified"))
        topology = Mock()
        with patch.object(fixed_read, "routes", return_value=("voter1", {}, {})), \
             patch.object(fixed_read, "gateway", return_value=nullcontext("gateway")), \
             patch.object(fixed_read, "post", side_effect=[reply, {}]) as post:
            with self.assertRaisesRegex(RuntimeError, "observed version 1"):
                fixed_read.scenario(None, self.root, topology)
        calls = [call.args for call in post.call_args_list]
        self.assertEqual([action for _, action, _ in calls], ["queries:open", "queries:close"])
        self.assertEqual(calls[0][2]["read"], dict(type="latest"))
        self.assertEqual(calls[1][2], dict(session=session))
        topology.kill.assert_not_called()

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
