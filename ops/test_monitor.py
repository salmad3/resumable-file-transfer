"""Readiness is positive evidence from one specific backend."""

import asyncio
import time
import unittest

from monitor import BACKENDS, PREFIX, Probe, check, metrics, respond


class MonitorTest(unittest.TestCase):
    def test_fail_closed(self):
        probes = {name: Probe() for name in BACKENDS}
        self.assertTrue(respond("/ready/c", probes)[0].startswith("503"))
        self.assertTrue(respond("/ready/other", probes)[0].startswith("404"))
        current = probes["c"]
        current.record(time.monotonic(), "success")
        self.assertTrue(respond("/ready/c", probes)[0].startswith("200"))
        self.assertTrue(respond("/ready/go", probes)[0].startswith("503"))
        current.finished -= 3
        self.assertTrue(respond("/ready/c", probes)[0].startswith("503"))

    def test_delayed_success_is_a_timeout(self):
        probe = Probe()
        probe.record(time.monotonic() - 4, "success")
        self.assertFalse(probe.ready())
        self.assertEqual(probe.last_success, 0)
        self.assertEqual(probe.counts, {"timeout": 1})
        self.assertEqual(probe.late_successes, 1)
        probe.record(time.monotonic() - 4, "timeout")
        self.assertEqual(probe.late_successes, 1)

    def test_metrics_have_a_fixed_label_set(self):
        probes = {name: Probe() for name in BACKENDS}
        labels = {
            line.split()[0]
            for line in metrics(probes).splitlines()
            if not line.startswith("#")
        }
        probes["go"].counts.update({"timeout": 2, "unexpected server text": 1})
        text = metrics(probes)
        self.assertEqual(
            labels,
            {line.split()[0] for line in text.splitlines() if not line.startswith("#")},
        )
        self.assertIn(
            f'{PREFIX}_probes_total{{backend="go",result="timeout"}} 2\n', text
        )
        self.assertNotIn("unexpected server text", text)


class ProbeTest(unittest.IsolatedAsyncioTestCase):
    async def test_only_a_complete_missing_reply_is_healthy(self):
        for line, result in (
            (b"ERR MISSING\n", "success"),
            (b"ERR MISSING", "reply"),
            (b"ERR MISSING\nextra", "reply"),
            (b"ERR AUTH\n", "reply"),
            (b"ERR IO\n", "reply"),
            (b"", "reply"),
        ):

            async def handle(reader, writer, reply=line):
                try:
                    if await reader.readline() == b"request\n":
                        writer.write(reply)
                        await writer.drain()
                finally:
                    writer.close()

            async with await asyncio.start_server(handle, "127.0.0.1", 0) as server:
                port = server.sockets[0].getsockname()[1]
                actual = await asyncio.wait_for(check(port, b"request\n"), timeout=2)
                self.assertEqual(actual, result, line)
