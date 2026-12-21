"""A valid archive can still contain the wrong tenant's files."""

import sys
import unittest
from hashlib import sha256, shake_256
from pathlib import Path
from unittest.mock import Mock

sys.path[:0] = [str(Path(__file__).parent), str(Path(__file__).parents[1] / "bench")]

import population  # noqa: E402


class RestoredObjects(unittest.TestCase):
    def test_compare_to_client_payloads(self):
        workload = {"tenants": 2, "scheduled": 2, "run_id": "sample"}
        rows = []
        for i in range(2):
            data = shake_256(f"sample/{i}".encode()).digest(8199)
            digest = sha256(data).hexdigest()
            rows.append(f"fleet{i}|{digest}|8199|t|{digest}|t")
        replica = Mock()
        replica.run.return_value = "\n".join(rows[::-1])
        self.assertEqual(
            population.after_restore(replica, workload),
            {"restored_bytes": 16398, "restored_digests": 2},
        )
        for replacement in (
            rows[0],
            rows[1].replace("fleet1", "fleet2"),
            rows[1].replace("8199|t", "8199|f"),
            rows[1][:-3] + "x|t",
            rows[1][:-1] + "f",
        ):
            replica.run.return_value = "\n".join((rows[0], replacement))
            with self.assertRaises(AssertionError):
                population.after_restore(replica, workload)
