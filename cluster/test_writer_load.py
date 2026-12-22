"""Exercise writer loss accounting without starting a lab."""

import json
import tempfile
import time
import unittest
from pathlib import Path
from threading import Barrier, BrokenBarrierError
from unittest.mock import Mock, patch

from ingress_load import fleet
from paired import PeerUnavailable
from writer_load import (
    Journal,
    audit_standby,
    finish,
    main,
    reconcile,
    record_audit,
    schedule,
    snapshot,
    transition,
)


class WriterLoss(unittest.TestCase):
    def test_recovery_and_availability_are_independent(self):
        healthy = dict(matched_writer=True, mismatches=[])
        baseline = dict(
            passed=True,
            routes_recovered=True,
            ok=10,
            scheduled=10,
            dropped=0,
            failures={},
        )
        for change, all_ok, passed in (
            ({}, True, True),
            (dict(passed=False), True, False),
            (dict(routes_recovered=False), True, False),
            (dict(ok=9, failures={"transport_or_io": 1}), False, False),
            (dict(ok=9, dropped=1, failures={"queue_full": 1}), False, False),
        ):
            with self.subTest(change=change):
                report = baseline | change
                record_audit(report, healthy)
                self.assertTrue(report["receipts_matched"])
                self.assertEqual(report["all_workflows_ok"], all_ok)
                self.assertEqual(report["passed"], passed)
        for audit in (
            dict(matched_writer=False, mismatches=[]),
            dict(matched_writer=True, mismatches=[4]),
            dict(matched_writer=True),
            dict(audit_error="TimeoutError"),
        ):
            with self.subTest(audit=audit):
                report = baseline.copy()
                record_audit(report, audit)
                self.assertFalse(report["receipts_matched"])
                self.assertTrue(report["all_workflows_ok"])
                self.assertFalse(report["passed"])

    def test_both_reports_survive_a_failed_peer(self):
        for local, remote in (
            (True, False),
            (False, False),
            (False, True),
            (True, True),
        ):
            with tempfile.TemporaryDirectory() as folder:
                pair = Mock()
                pair.local = Path(folder) / "local"
                pair.peer = Path(folder) / "peer"
                pair.local.mkdir()
                pair.peer.mkdir()
                (pair.peer / "writer-verdict.json").write_text(str(remote).lower())
                report = {"workload": {"passed": local}}
                finish(pair, report)
                pair.meet.assert_called_once_with("writer-audited")
                self.assertEqual(report["pair_completed"], local and remote)
                self.assertEqual(report["workload"]["passed"], local)
                self.assertFalse((pair.local / "failed").exists())

    def test_missing_or_idle_traffic_cannot_prove_recovery(self):
        first = dict(status="ok", start=5, end=8)
        failed = dict(status="timeout", start=11, end=19)
        last = dict(status="ok", start=21, end=24)
        crossing = dict(status="timeout", start=9, end=22)
        events = [first, crossing, failed, None, last]
        fault = transition(events, 10, 12, 20)
        self.assertTrue(fault["active"])
        self.assertEqual(fault["missed"], 1)
        self.assertEqual(fault["started_during"], 1)
        self.assertEqual(fault["first_rerouted_success_ms"], 14 / 1e6)
        self.assertEqual(fault["in_flight_at_cut"], 1)
        for absent in (first, crossing, failed, last):
            rest = [e for e in events if e != absent]
            self.assertFalse(transition(rest, 10, 12, 20)["active"])
        self.assertFalse(transition(events, 10, 20, 12)["active"])
        self.assertFalse(transition(events, 10, 0, 12)["active"])
        first["end"] -= 1_000_000_000
        self.assertFalse(transition(events, 10, 12, 20)["active"])

    def test_no_retry_or_secret_in_failed_receipt(self):
        client = Mock()
        client.exchange.side_effect = ConnectionResetError
        worker = Journal(client, [b"private-token", b"other-token"])
        worker.run(0, time.monotonic_ns())
        self.assertEqual(client.exchange.call_count, 1)
        self.assertEqual(worker.events[0]["status"], "transport_or_io")
        self.assertNotIn("private-token", str(worker.events))
        self.assertIsNone(worker.events[1])

    def test_unknown_write_can_only_leave_adjacent_states(self):
        events = [dict(status="transport_or_io", steps=["stage", "publish"])]
        for state, counter in (
            ("partial", "unknown_not_applied"),
            ("published", "unknown_applied"),
        ):
            audit = reconcile(events, {0: state})
            self.assertEqual(audit["mismatches"], [])
            self.assertEqual(audit["counts"][counter], 1)
        self.assertEqual(reconcile(events, {})["mismatches"], [0])
        events[0]["status"] = "rejected"
        self.assertEqual(reconcile(events, {0: "published"})["mismatches"], [0])
        events[0]["status"] = "workflow_timeout"
        self.assertEqual(reconcile(events, {0: "partial"})["mismatches"], [0])
        self.assertEqual(reconcile([None], {0: "partial"})["mismatches"], [0])

    def test_later_read_error_cannot_erase_acknowledged_write(self):
        events = [dict(status="timeout", steps=["stage", "publish", "download"])]
        self.assertEqual(reconcile(events, {0: "published"})["mismatches"], [])
        self.assertEqual(reconcile(events, {0: "partial"})["mismatches"], [0])

    def test_standby_requires_exact_partial_bytes(self):
        from hashlib import sha256, shake_256

        node = Mock()
        data = shake_256(b"demo/0").digest(8199)
        prefix = sha256(data[:4099]).hexdigest()
        digest = sha256(data).hexdigest()
        row = f"fleet0|{digest}|4099|f|{prefix}|t"
        node.query.return_value = row
        self.assertEqual(snapshot(node, "demo", 2, None), {0: "partial"})
        self.assertEqual(node.query.call_args.kwargs, {"timeout": 130})
        for bad in (
            "|||||",
            row.replace(prefix, digest),
            row.replace("|f|", "|t|"),
            row + "\n" + row,
        ):
            node.query.return_value = bad
            with self.assertRaises(AssertionError):
                snapshot(node, "demo", 2, None)

    def test_late_write_receipt_does_not_change_the_deadline(self):
        for reply, certainty in (
            (b"OK PART 4099\n", "acknowledged"),
            (b"ERR FULL\n", "refused"),
            (b"ERR NOROUTE\n", "refused"),
            (b"ERR BUSY\n", "refused"),
            (b"ERR IO\n", "unverified"),
            (b"OK ", "unverified"),
        ):
            with self.subTest(reply=reply):
                client = Mock()
                client.exchange.return_value = reply
                worker = Journal(client, [b"secret"])
                worker.run(0, time.monotonic_ns() - 16_000_000_000)
                event = worker.events[0]
                self.assertEqual(event["status"], "timeout")
                self.assertEqual(event["write_reply"], certainty)
                self.assertEqual(
                    reconcile(worker.events, {})["mismatches"],
                    [0] if certainty == "acknowledged" else [],
                )
                self.assertEqual(
                    reconcile(worker.events, {0: "partial"})["mismatches"],
                    [0] if certainty == "refused" else [],
                )

    def test_torn_and_io_replies_are_not_refusals(self):
        for reply in (b"OK ", b"ERR IO\n"):
            client = Mock()
            client.exchange.return_value = reply
            worker = Journal(client, [b"secret"])
            worker.run(0, time.monotonic_ns())
            self.assertNotEqual(worker.events[0]["status"], "ok")
            for rows in ({}, {0: "partial"}):
                self.assertFalse(reconcile(worker.events, rows)["mismatches"])

    @patch("writer_load.snapshot")
    @patch("writer_load.wait_for")
    def test_wait_for_replay_before_comparing_snapshots(self, wait, read):
        lab, worker = Mock(), Mock()
        worker.events = [None]
        worker.keys = [b"secret"]
        lab.b.query.side_effect = ["f", "1/20"]
        lab.c.query.side_effect = ["t", "1/1F", "1/21"]

        def retry(check, reason):
            self.assertFalse(check())
            read.assert_not_called()
            self.assertTrue(check())

        wait.side_effect = retry
        together = Barrier(2, timeout=3)

        def snapshot_of(node, *args):
            together.wait()
            return {0: "partial"} if node is lab.b else {}

        read.side_effect = snapshot_of
        audit = audit_standby(lab, worker, set())
        self.assertEqual(audit["replay_lsn"], "1/21")
        self.assertFalse(audit["matched_writer"])
        self.assertCountEqual(
            [call.args[0] for call in read.call_args_list], [lab.b, lab.c]
        )

    @patch("writer_load.fleet.schedule", side_effect=RuntimeError)
    def test_abort_still_records_receipts(self, _):
        with tempfile.TemporaryDirectory() as tmp:
            worker = Mock(events=[{"status": "timeout"}, None])
            opts = Mock(evidence=Path(tmp), checkpoint=Path(tmp) / "checkpoints")
            with self.assertRaises(RuntimeError):
                schedule(opts, worker)
            records = (Path(tmp) / "events.jsonl").read_text().splitlines()
            self.assertEqual(json.loads(records[0])["status"], "timeout")

    def test_timeout_keeps_the_stage_without_exception_details(self):
        for error, expected in (
            (BrokenBarrierError("private"), "observation_baseline"),
            (fleet.WorkerStartupError("private"), "worker_start"),
        ):
            with (
                self.subTest(stage=expected),
                tempfile.TemporaryDirectory() as tmp,
                patch("writer_load.require_space"),
                patch("writer_load.run", side_effect=error),
                patch("writer_load.os.umask"),
                patch("sys.argv", ["writer_load", "--pair", tmp]),
            ):
                with self.assertRaises(type(error)):
                    main()
                path = next(Path(tmp).glob("*/failure.json"))
                self.assertEqual(
                    json.loads(path.read_text()),
                    {"passed": False, "timeout_stage": expected},
                )
                self.assertTrue((path.parent / "failed").exists())

    def test_peer_crash_persists_local_result(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("writer_load.require_space"),
            patch("writer_load.run", return_value={"passed": True}),
            patch("writer_load.Pair.meet", side_effect=PeerUnavailable),
            patch("writer_load.os.umask"),
            patch("sys.argv", ["writer_load", "--pair", tmp]),
            patch("builtins.print"),
        ):
            self.assertEqual(main(), 1)
            report = json.loads(next(Path(tmp).glob("*/result.json")).read_text())
            self.assertFalse(report["pair_completed"])
            self.assertEqual(report["pair_error"], "PeerUnavailable")

    def test_late_publish_cannot_be_reconciled_as_partial(self):
        with patch("writer_load.fleet.time.monotonic_ns", return_value=0) as clock:
            replies = iter(
                (
                    b"OK PART 4099\n",
                    b"ERR MISSING\n",
                    b"ERR MISSING\n",
                    b"OK PART 4099\n",
                )
            )

            def send(packet, deadline):
                if b" 4099 4100\n" in packet:
                    clock.return_value = deadline + 1
                    return b"OK DONE 8199\n"
                return next(replies)

            client = Mock()
            client.exchange.side_effect = send
            worker = Journal(client, [b"secret", b"neighbor"])
            worker.run(0, 0)
        self.assertEqual(worker.events[0]["status"], "timeout")
        self.assertEqual(reconcile(worker.events, {0: "partial"})["mismatches"], [0])

    def test_complete_refusals_never_permit_a_state_change(self):
        for cause in ("AUTH", "BAD", "MISSING", "EXISTS", "OFFSET"):
            for lag in (0, 16_000_000_000):
                with self.subTest(cause=cause, lag=lag):
                    client = Mock()
                    client.exchange.return_value = f"ERR {cause}\n".encode()
                    worker = Journal(client, [b"secret"])
                    worker.run(0, time.monotonic_ns() - lag)
                    event = worker.events[0]
                    self.assertEqual(event["status"], "timeout" if lag else "mismatch")
                    self.assertEqual(event["write_reply"], "refused")
                    self.assertEqual(
                        reconcile(worker.events, {0: "partial"})["mismatches"], [0]
                    )
                    self.assertEqual(reconcile(worker.events, {})["mismatches"], [])

    def test_digest_failure_discards_the_partial_upload(self):
        client = Mock()
        client.exchange.side_effect = [
            b"OK PART 4099\n",
            b"ERR MISSING\n",
            b"ERR MISSING\n",
            b"OK PART 4099\n",
            b"ERR DIGEST\n",
        ]
        worker = Journal(client, [b"secret", b"neighbor"])
        worker.run(0, time.monotonic_ns())
        self.assertEqual(worker.events[0]["status"], "mismatch")
        self.assertEqual(reconcile(worker.events, {})["mismatches"], [])
        self.assertEqual(reconcile(worker.events, {0: "partial"})["mismatches"], [0])
