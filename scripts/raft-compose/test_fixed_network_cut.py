"""Tests for the loopback fault harness; not consensus acceptance."""
import asyncio
from contextlib import nullcontext
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

import fixed_network_cut as cut
from fixed_network_cut import RaftLinks, check_query_rejected


class SeedTest(unittest.TestCase):
    def gateway(self, fail_at=None, body=b""):
        writes = []

        class Gateway(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                writes.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                if self.path != "/preview1/writes:submit":
                    self.send_error(404)
                    return
                if len(writes) == fail_at:
                    self.send_response(503, "private-reason")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(200)
                self.end_headers()
                status = dict(type="committed", ordinal=str(len(writes)), visible=True)
                reply = dict(result=dict(external_id=writes[-1]["external_id"], status=status))
                self.wfile.write(json.dumps(reply).encode())

        server = HTTPServer(("127.0.0.1", 0), Gateway)
        self.addCleanup(server.server_close)
        thread = threading.Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        return f"127.0.0.1:{server.server_port}", writes

    def test_seed_error_preserves_actual_write_in_failed_report(self):
        # Fourth write carries ID 03. The position alone cannot identify the request.
        address, writes = self.gateway(4, b'{"api":"velagraph.http.preview1","error":'
                                        b'{"code":"rejected_outcome_uncertain","detail":"private-body"}}')
        # Stub cluster setup only. Exercise the HTTP client and CLI report writer.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with (patch("sys.argv", ["fixed_network_cut.py", "--member", __file__, "--gateway", __file__]),
                  patch.object(cut.tempfile, "mkdtemp", return_value=tmp),
                  patch.object(cut.overlap, "Native"),
                  patch.object(cut.f, "routes", return_value=("voter1", {}, {"members": [{"endpoint": ""}]})),
                  patch.object(cut.overlap, "witness", return_value=(root, None, "")),
                  patch.object(cut.f, "gateway", return_value=nullcontext(address)),
                  self.assertRaisesRegex(RuntimeError, "seed write .* returned HTTP 503")):
                cut.main()
            raw = (root / "network-cut.json").read_text()
            self.assertFalse((root / "armed").exists())
        self.assertNotIn("private-", raw)
        report = json.loads(raw)
        self.assertIs(report["passed"], False)
        self.assertNotIn("request", report)
        self.assertNotIn("cut", report)
        self.assertEqual(len(writes), 4)
        self.assertEqual(writes[-1]["external_id"], "03" * 16)
        self.assertEqual(report["seed_failure"], dict(
            stage="seed", position=4, operation="create_edge", visible_ordinals=[1, 2, 3],
            external_id=writes[-1]["external_id"], http=503, error_code="rejected_outcome_uncertain"))

    def test_unrecognized_body_does_not_mask_seed_failure(self):
        for body in (b"not JSON", b'{"api":"velagraph.http.preview1","error":{"code":"private"}}',
                     b'{"api":"velagraph.http.preview1","error":{"code":"outcome_unknown"}}' + b" " * 4096):
            address, writes = self.gateway(1, body)
            evidence = {}
            with self.assertRaisesRegex(RuntimeError, "HTTP 503"):
                cut.f.seed_label_fixture(address, evidence=evidence)
            self.assertEqual(len(writes), 1)
            self.assertEqual(evidence["seed_failure"], dict(
                stage="seed", position=1, operation="create_vertex", visible_ordinals=[],
                external_id="01" * 16, http=503, error_code=None))

    def test_other_callers_still_receive_original_http_error(self):
        address, writes = self.gateway(1, b"not JSON")
        with self.assertRaises(cut.f.HTTPError) as caught:
            cut.f.seed_label_fixture(address)
        with caught.exception as error:
            self.assertEqual((error.code, error.read()), (503, b"not JSON"))
        self.assertEqual(len(writes), 1)

    def test_success_preserves_seed_order(self):
        address, writes = self.gateway()
        evidence = {}
        self.assertEqual(cut.f.seed_label_fixture(address, evidence=evidence), 8)
        self.assertEqual([w["external_id"] for w in writes],
                         [f"{i:02x}" * 16 for i in (1, 2, 4, 3, 5, 6, 7, 8)])
        self.assertEqual(evidence, {})


class RelayTest(unittest.TestCase):
    def test_cut_aborts_existing_stream_and_refuses_new_connections_until_healed(self):
        links = RaftLinks()
        self.addCleanup(links.close)

        async def exercise():
            async def echo(reader, writer):
                try:
                    while data := await reader.read(1024):
                        writer.write(data)
                        await writer.drain()
                finally:
                    writer.close()
                    await writer.wait_closed()

            async def connect(port):
                return await asyncio.open_connection("127.0.0.1", port)

            async def round_trip(reader, writer):
                writer.write(b"fixture")
                await writer.drain()
                self.assertEqual(await asyncio.wait_for(reader.readexactly(7), 1), b"fixture")

            async def assert_closed(reader):
                try:
                    self.assertEqual(await asyncio.wait_for(reader.read(1), 1), b"")
                except ConnectionResetError:
                    pass

            async with await asyncio.start_server(echo, "127.0.0.1", 0) as end:
                port = end.sockets[0].getsockname()[1]
                address = await links.listen("a>b", f"127.0.0.1:{port}")
                _, relay_port = address.split(":")
                writers = []
                try:
                    reader, writer = await connect(int(relay_port))
                    writers.append(writer)
                    await round_trip(reader, writer)
                    with self.assertRaisesRegex(ValueError, "unknown peer"):
                        await links.set_cut({"other"})
                    await round_trip(reader, writer)
                    evidence = await links.set_cut({"a>b"})
                    self.assertEqual(evidence["links"]["a>b"]["interrupted"], 1)
                    self.assertEqual(evidence["links"]["a>b"]["active"], 0)
                    await assert_closed(reader)
                    rejected, rejected_writer = await connect(int(relay_port))
                    writers.append(rejected_writer)
                    await assert_closed(rejected)
                    self.assertEqual((await links.snapshot())["links"]["a>b"]["rejected"], 1)
                    await links.set_cut(set())
                    healed, healed_writer = await connect(int(relay_port))
                    writers.append(healed_writer)
                    await round_trip(healed, healed_writer)
                    self.assertEqual((await links.snapshot())["links"]["a>b"]["connected"], 2)
                finally:
                    for writer in writers:
                        writer.close()
                    await asyncio.gather(*(w.wait_closed() for w in writers), return_exceptions=True)
        links.call(exercise())

    def test_rejection_forbids_partial_pages_even_with_allowed_status(self):
        error = dict(http=503, error=dict(api="velagraph.http.preview1",
                                           error=dict(code="query_unavailable")))
        check_query_rejected(error)
        with self.assertRaises(RuntimeError):
            check_query_rejected({**error, "result": {"rows": []}})
        with self.assertRaises(RuntimeError):
            check_query_rejected(dict(http=200, result={"rows": []}))


if __name__ == "__main__":
    unittest.main()
