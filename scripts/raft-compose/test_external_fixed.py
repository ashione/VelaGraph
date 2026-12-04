"""CLI regressions for the external fixed-read harness."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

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

    def test_ready_receipt_must_match_requested_run_and_node(self):
        self.control.write_text("#!/bin/sh\necho '{\"run_id\":\"old\",\"node\":\"meta\",\"sample\":null}'\n")
        self.assertIn("wrong fixture or node", self.invoke()["error"])

    def test_kill_receipt_must_match_requested_run_and_node(self):
        self.control.write_text("#!/bin/sh\necho '{\"run_id\":\"old\",\"node\":\"voter2\",\"stopped\":true}'\n")
        cluster = ExternalMembers(self.manifest, self.control, self.root)
        with self.assertRaisesRegex(ValueError, "unexpected kill target"):
            cluster.kill("meta")
        self.assertFalse(cluster.log.exists())
        with self.assertRaisesRegex(RuntimeError, "did not confirm"):
            cluster.kill("voter2")
        self.assertEqual(json.loads(cluster.log.read_text()), dict(action="kill", run_id="isolated-test", node="voter2"))
