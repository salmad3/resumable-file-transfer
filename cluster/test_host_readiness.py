"""Preflight never discards samples from an active run."""

import io
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import host_readiness as host


class Readiness(unittest.TestCase):
    def test_vm_stat_requires_both_counters(self):
        with patch.object(host.subprocess, "check_output") as output:
            output.return_value = "Compressions:   12.\nSwapouts:  9.\n"
            self.assertEqual(host.counters(), (12, 9))
            output.return_value = "Compressions: 12.\n"
            with self.assertRaises(RuntimeError):
                host.counters()

    def check(self, samples, loads):
        with (
            patch.object(host, "counters", side_effect=samples),
            patch.object(host.os, "getloadavg", side_effect=[(n, 0, 0) for n in loads]),
            patch.object(host.os, "cpu_count", return_value=14),
            patch.object(host.os, "sysconf", return_value=16384),
            patch.object(host.time, "sleep") as sleep,
            redirect_stdout(io.StringIO()),
        ):
            result = host.ready()
            self.assertEqual(sleep.call_count, len(loads))
            return result

    def test_requires_consecutive_quiet_samples(self):
        quiet = (0, 0)
        for pressure, load in [((0, 1), 14), ((65536, 0), 14), (quiet, 15)]:
            self.assertTrue(
                self.check(
                    [quiet, quiet, pressure, pressure, pressure], [14, load, 14, 14]
                )
            )

    def test_busy_or_regressing_host_does_not_pass(self):
        self.assertFalse(self.check([(0, 0)] * 31, [15] * 30))
        for last in [(1, 0), (0, 1)]:
            with self.assertRaises(RuntimeError):
                self.check([(1, 1), last], [0])
