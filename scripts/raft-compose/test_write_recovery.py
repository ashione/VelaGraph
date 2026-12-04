"""Deterministic cases for the Compose harness's bounded write recovery."""

import json
from pathlib import Path
from queue import Queue
from threading import Event
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import fixed_read
import run


def status(node, leader, term):
    return {"id": node, "leader": leader,
            "raft": {"role": "Leader" if node == leader else "Follower", "term": term}}


class Cluster:
    graph = {"voter2": "127.0.0.1:7002", "voter3": "127.0.0.1:7003"}

    def __init__(self):
        self.observations = {2: status(2, 2, 8), 3: status(3, 2, 8)}

    def status(self, name, timeout=6):
        return self.observations[int(name[-1])]


def failed(details, kind="rpc_error"):
    return {"version": 1, "ok": False, "error": {"kind": kind, "details": details}}


def succeeded(sequence=5, state="Duplicate", operations=1):
    return {"version": 1, "ok": True, "operation": "write", "transport": "grpc",
            "output": {"Write": {"sequence": sequence, "status": state,
                                 "applied_operations": operations}}}


class WriteRecoveryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.cluster = Cluster()
        self.start = 1000
        self.now = self.start + 2
        self.request_id = list(range(16))
        self.path = self.root / "prepared-write.json"
        self.original = json.dumps(dict(shard=102, epoch=1, request_id=self.request_id,
                                        expected_sequence=4,
                                        operations=[{"Put": {"key": [1], "value": [2]}}]),
                                   indent=2).encode()
        self.path.write_bytes(self.original)
        self.calls = []
        self.replies = []
        for target, callback in [("time.monotonic", lambda: self.now), ("time.sleep", self.advance),
                                 ("subprocess.run", self.invoke)]:
            mocked = patch(target, side_effect=callback)
            mocked.start()
            self.addCleanup(mocked.stop)

    def advance(self, seconds):
        self.now += seconds

    def invoke(self, argv, *, timeout, **kwargs):
        node = int(argv[argv.index("--node") + 1])
        path = Path(argv[argv.index("--file") + 1])
        self.assertEqual(argv[2:4], ["rpc", "write"])
        self.assertEqual(argv[argv.index("--endpoint") + 1], self.cluster.graph[f"voter{node}"])
        self.assertEqual(path, self.path)
        self.assertEqual(path.read_bytes(), self.original)
        remaining = self.start + 30 - self.now
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, remaining)
        rpc_ms = int(argv[argv.index("--timeout-ms") + 1])
        self.assertGreaterEqual(rpc_ms, 1)
        self.assertLessEqual(rpc_ms, int(remaining * 1000))
        self.calls.append(node)
        payload = self.replies.pop(0)
        if callable(payload):
            payload = payload()
        if isinstance(payload, str):
            return subprocess.CompletedProcess(argv, 1, payload, "")
        return subprocess.CompletedProcess(argv, 0 if payload["ok"] else 1,
                                           json.dumps(payload), "")

    def recover(self):
        return run.recover_leader(self.cluster, self.root, "graph-client", status(1, 1, 7),
                                  [2, 3], self.start, self.request_id)

    def test_reselects_leader_and_resubmits_original_file_on_typed_transients(self):
        def election():
            self.cluster.observations = {2: status(2, 3, 9), 3: status(3, 3, 9)}
            return failed({"NotLeader": {"leader": 3}})

        self.replies = [election, failed("Unavailable"),
                        failed({"Timeout": {"request_id": self.request_id}}), succeeded()]
        leader, evidence = self.recover()
        self.assertEqual(leader, status(3, 3, 9))
        self.assertEqual(self.calls, [2, 3, 3, 3])
        self.assertEqual(evidence["write_retry"]["retry"], succeeded())

    def test_skips_old_term_leader_observation(self):
        self.cluster.observations = {2: status(2, 2, 7), 3: status(3, 3, 8)}
        self.replies = [succeeded()]
        leader, _ = self.recover()
        self.assertEqual(leader["id"], 3)
        self.assertEqual(self.calls, [3])

    def test_rejects_permanent_errors_and_invalid_responses_without_replay(self):
        invalid = [failed({"Application": "IdempotencyConflict"}),
                   failed({"Timeout": {"request_id": [0] * 16}}),
                   failed({"Timeout": {"request_id": None}}),
                   failed("Unavailable", kind="command_error"), "invalid JSON",
                   succeeded(state="Committed"), succeeded(sequence=6), succeeded(operations=0)]
        for reply in invalid:
            with self.subTest(reply=reply):
                self.calls.clear()
                self.replies = [reply, succeeded()]
                with self.assertRaises((RuntimeError, ValueError)):
                    self.recover()
                self.assertEqual(self.calls, [2])

    def test_late_duplicate_cannot_satisfy_the_original_deadline(self):
        self.now = self.start + 29.5

        def late_duplicate():
            self.advance(0.6)
            return succeeded()

        self.replies = [late_duplicate]
        with self.assertRaises(RuntimeError):
            self.recover()
        self.assertEqual(self.calls, [2])

    def test_transient_cannot_restart_the_original_deadline(self):
        self.now = self.start + 29.8

        def transient():
            self.advance(0.21)
            return failed("Unavailable")

        self.replies = [transient, succeeded()]
        with self.assertRaises(RuntimeError):
            self.recover()
        self.assertEqual(self.calls, [2])


class FixedWriteVisibilityTest(unittest.TestCase):
    def retry(self, final_ordinal):
        stop, commits, interrupted = Event(), Queue(), Queue()
        attempts = []
        replies = iter([(5, False), (final_ordinal, True)])

        def write(*args):
            ordinal, visible = next(replies)
            if visible:
                stop.set()
            return ordinal, visible

        with patch.object(fixed_read, "write_once", side_effect=write) as submit:
            fixed_read.writer("gateway", commits, stop, attempts, interrupted)
        self.assertEqual(submit.call_count, 2)
        self.assertEqual(submit.call_args_list[0], submit.call_args_list[1])
        self.assertIs(interrupted.get_nowait()["visible"], False)
        return commits.get_nowait()

    def test_decided_write_waits_for_global_visibility(self):
        _, edge_id, version = self.retry(5)
        self.assertEqual((edge_id, version), (20, 5))

    def test_retry_cannot_replace_the_decided_ordinal(self):
        self.assertIsInstance(self.retry(6), RuntimeError)


if __name__ == "__main__":
    unittest.main()
