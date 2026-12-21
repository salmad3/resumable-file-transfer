"""Check the textfile through success, missing privileges and lost connectivity."""

import os
import shutil
import subprocess
import sys
import unittest
from pathlib import Path

from replication import PREFIX, parse

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from postgres_contract import database, sql


class ReplicationTest(unittest.TestCase):
    def test_missing_replay_position_is_not_zero_lag(self):
        sample = parse(b"1|2|1|0|10|\n")
        self.assertNotIn("replay_backlog_bytes", sample)
        self.assertEqual(parse(b"1|2|1|4|10|51\n")["replay_backlog_bytes"], 51)
        for invalid in (b"", b"1|1|1|5|20", b"0|1|2|0|10|", b"1|2|1|-1|10|"):
            with self.assertRaises(ValueError):
                parse(invalid)

    @unittest.skipUnless(
        os.geteuid() != 0
        and all(shutil.which(tool) for tool in ("initdb", "pg_ctl", "psql")),
        "requires a non-root PostgreSQL test environment",
    )
    def test_failures_replace_the_last_healthy_snapshot(self):
        with database():
            sql(
                "CREATE ROLE observer LOGIN IN ROLE pg_read_all_stats; CREATE ROLE limited LOGIN"
            )
            output = Path(os.environ["PGHOST"]) / "database.prom"
            self.sample(output, True, PGUSER="observer")
            self.sample(output, False, PGUSER="limited")
            self.sample(output, True, PGUSER="observer")
            self.sample(output, False, PGHOST=str(output.parent / "missing"))

    def sample(self, output, healthy, **settings):
        command = Path(__file__).with_name("replication.py")
        result = subprocess.run(
            [sys.executable, "-B", command, "--output", output],
            env=dict(os.environ, **settings),
            capture_output=True,
            timeout=6,
            check=False,
        )
        self.assertEqual(result.returncode, 0 if healthy else 1)
        metrics = {
            line.split()[0]: int(line.split()[1])
            for line in output.read_text().splitlines()
            if not line.startswith("#")
        }
        self.assertEqual(metrics[f"{PREFIX}_up"], int(healthy))
        self.assertGreater(metrics[f"{PREFIX}_collected_timestamp_seconds"], 0)
        if healthy:
            self.assertEqual(metrics[f"{PREFIX}_primary"], 1)
            self.assertEqual(metrics[f"{PREFIX}_synchronous_standbys"], 0)
            self.assertGreater(metrics[f"{PREFIX}_connection_headroom"], 0)
        else:
            self.assertEqual(len(metrics), 2)
            self.assertEqual(result.stderr, b"Database statistics unavailable.\n")
