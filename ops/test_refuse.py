"""The proxy refusal contains no request data and never declares success."""

import asyncio
import unittest
from unittest.mock import AsyncMock, Mock

from refuse import MAX_CONNECTIONS, listen, refuse


class Refusal(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.reader = asyncio.StreamReader(limit=512)
        self.writer = Mock(drain=AsyncMock())

    async def test_complete_header(self):
        self.reader.feed_data(b"private " + b"x" * 504 + b"\n")
        await refuse(self.reader, self.writer)
        self.writer.write.assert_called_once_with(b"ERR NOROUTE\n")

    async def test_overlong_or_incomplete_header(self):
        for frame, error in (
            (b"x" * 513 + b"\n", asyncio.LimitOverrunError),
            (b"private", asyncio.IncompleteReadError),
        ):
            with self.subTest(error=error), self.assertRaises(error):
                reader = asyncio.StreamReader(limit=512)
                reader.feed_data(frame)
                reader.feed_eof()
                await refuse(reader, self.writer)
        self.writer.write.assert_not_called()

    async def test_drain_a_fragmented_maximum_upload(self):
        self.reader.feed_data(b"private PUT " + b"0" * 64 + b" 1048576 0 1048576\n")
        task = asyncio.create_task(refuse(self.reader, self.writer))
        await asyncio.sleep(0)
        self.writer.write.assert_called_once_with(b"ERR NOROUTE\n")
        for _ in range(16):
            await asyncio.sleep(0)
            self.assertFalse(task.done())
            self.reader.feed_data(bytes(65536))
        await asyncio.wait_for(task, timeout=1)
        self.writer.write.assert_called_once_with(b"ERR NOROUTE\n")

    async def test_invalid_lengths_never_trigger_a_body_read(self):
        for length in (b"1048577", b"-1", b"x", b"1 1"):
            with self.subTest(length=length):
                reader = asyncio.StreamReader(limit=512)
                reader.feed_data(
                    b"private PUT " + b"0" * 64 + b" 1 0 " + length + b"\n"
                )
                reader.feed_eof()
                await refuse(reader, self.writer)
        self.writer.write.assert_not_called()


class Listener(unittest.IsolatedAsyncioTestCase):
    request = b"0" * 64 + b" STAT " + b"1" * 64 + b"\n"

    async def asyncSetUp(self):
        self.slots = asyncio.Semaphore(MAX_CONNECTIONS)
        server = await listen(0, self.slots)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        self.address = server.sockets[0].getsockname()

    async def connect(self):
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(*self.address), timeout=3
        )
        self.addAsyncCleanup(writer.wait_closed)
        self.addCleanup(writer.close)
        return reader, writer

    async def test_stalled_header_expires_without_reply(self):
        loop = asyncio.get_running_loop()
        start = loop.time()
        reader, writer = await self.connect()
        writer.write(self.request[:-1])
        self.assertEqual(await asyncio.wait_for(reader.read(), timeout=8), b"")
        self.assertGreaterEqual(loop.time() - start, 4)

    async def test_saturation_and_recovery(self):
        # Reserve the slots directly to avoid opening 128 socket pairs in CI.
        self.assertEqual(MAX_CONNECTIONS, 128)
        for _ in range(MAX_CONNECTIONS):
            await self.slots.acquire()
        excess, _ = await self.connect()
        self.assertEqual(await asyncio.wait_for(excess.read(), timeout=2), b"")

        self.slots.release()
        reader, writer = await self.connect()
        writer.write(self.request)
        self.assertEqual(
            await asyncio.wait_for(reader.read(), timeout=3), b"ERR NOROUTE\n"
        )
        self.assertFalse(self.slots.locked())

    async def test_partial_upload_receives_the_refusal_before_drain_timeout(self):
        reader, writer = await self.connect()
        writer.write(b"0" * 64 + b" PUT " + b"1" * 64 + b" 1048576 0 1048576\npartial")
        self.assertEqual(
            await asyncio.wait_for(reader.readline(), timeout=3), b"ERR NOROUTE\n"
        )
        self.assertEqual(await asyncio.wait_for(reader.read(), timeout=6), b"")

    async def test_put_refused_before_body_then_drained(self):
        reader, writer = await self.connect()
        writer.write(b"0" * 64 + b" PUT " + b"1" * 64 + b" 1048576 0 1048576\n")
        self.assertEqual(
            await asyncio.wait_for(reader.readline(), timeout=3), b"ERR NOROUTE\n"
        )
        writer.write(bytes(1 << 20))
        await asyncio.wait_for(writer.drain(), timeout=3)
        self.assertEqual(await asyncio.wait_for(reader.read(), timeout=3), b"")
