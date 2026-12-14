"""Tests for the loopback fault harness; not consensus acceptance."""
import asyncio
import unittest

from fixed_network_cut import RaftLinks, check_query_rejected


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
