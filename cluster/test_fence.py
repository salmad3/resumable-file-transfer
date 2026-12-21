"""Exercise the decision boundary independently of the disposable VM provider."""

import json
import multiprocessing
import os
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

if __package__:
    sys.path.insert(0, str(Path(__file__).parent))

import fence
from hosts import Hosts

PLAN = fence.Plan("A", "B", "C", "123456789", 3, "A/FFFFFFFE")
B = fence.Replica("B", PLAN.system_id, 3, True, "B/1", None, False)
C = fence.Replica("C", PLAN.system_id, 3, True, "B/0", "B", True)


class Clock:
    elapsed = 0.0

    def monotonic(self):
        return self.elapsed

    def sleep(self, seconds):
        self.elapsed += seconds


def model():
    api = Mock(spec=fence.Provider)
    api.authorize.return_value = True
    api.writer_healthy.return_value = False
    api.replica.side_effect = {"B": B, "C": C}.__getitem__
    api.fence.return_value = None
    api.off.return_value = True
    api.promote.return_value = None
    api.ready.return_value = True
    return api


def crash_during_promotion(path):
    api = model()
    api.promote.side_effect = lambda _: os._exit(42)
    fence.watch(api, PLAN, path, timeout=5, interval=0.001)


class Failover(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "watch.jsonl"
        self.api = model()
        self.clock = Clock()

    def watch(self, name=None):
        path = self.path if name is None else self.path.with_name(name)
        with patch.object(fence, "time", self.clock):
            return fence.watch(self.api, PLAN, path, timeout=8)

    def events(self):
        return [
            json.loads(line)["event"] for line in self.path.read_text().splitlines()
        ]

    def test_intent_precedes_each_action(self):
        def shutdown(vm):
            self.assertEqual(vm, "A")
            self.assertEqual(self.events()[-1], "fence_requested")
            self.assertEqual(self.path.stat().st_nlink, 2)

        def promote(vm):
            self.assertEqual(vm, "B")
            self.assertEqual(self.api.off.call_count, 2)
            self.assertEqual(self.events()[-2:], ["fenced", "promotion_requested"])

        self.api.fence.side_effect = shutdown
        self.api.promote.side_effect = promote
        self.api.ready.side_effect = [False, True]
        receipt = self.watch()
        self.assertEqual(receipt["decision"], "promoted")
        self.assertEqual(receipt["source_timeline"], PLAN.timeline)
        self.assertEqual(receipt["candidate_lsn"], "B/1")
        self.assertEqual(self.events()[-1], "ready")
        self.assertEqual(self.api.ready.call_count, 2)
        with self.assertRaises(fence.Refused):
            self.watch()
        self.api.promote.assert_called_once()

    def test_fresh_probe_catches_writer_recovery(self):
        # The final probe sees A return, so the next loss needs a full streak.
        self.api.writer_healthy.side_effect = [False] * 3 + [True] + [False] * 4
        self.assertEqual(self.watch()["failures"], 3)
        self.assertEqual(self.events().count("reset"), 1)
        self.assertEqual(self.api.writer_healthy.call_count, 8)

    def test_one_sided_loss_never_authorizes_a_fence(self):
        self.api.writer_healthy.return_value = True
        with self.assertRaisesRegex(fence.Refused, "deadline"):
            self.watch()
        self.api.fence.assert_not_called()
        self.api.writer_healthy.return_value = False
        self.api.replica.side_effect = {
            "B": replace(B, upstream="A", streaming=True),
            "C": C,
        }.__getitem__
        with self.assertRaisesRegex(fence.Refused, "deadline"):
            self.watch("link-intact")
        self.api.fence.assert_not_called()
        self.api.promote.assert_not_called()

    def test_reconnecting_receiver_resets_failure_count(self):
        changing = replace(B, receiver_transition=True)
        self.api.replica.side_effect = [C, B, C, changing] + [C, B] * 4
        self.watch()
        self.assertEqual(self.events().count("reset"), 1)
        self.assertEqual(self.events().count("corroborated"), 4)

    def test_full_sync_failure_stops_fencing(self):
        with (
            patch.object(fence.fcntl, "F_FULLFSYNC", 51, create=True),
            patch.object(fence.fcntl, "fcntl", side_effect=OSError),
        ):
            with self.assertRaises(fence.Refused):
                self.watch()
        self.api.fence.assert_not_called()

    def test_wrong_identity_role_or_replay_cannot_authorize(self):
        stale = replace(C, replay_lsn="A/FFFFFFFD")
        for i, (b, c) in enumerate(
            [
                (replace(B, vm_id="A"), C),
                (replace(B, in_recovery=False), C),
                (replace(B, system_id="1234"), C),
                (replace(B, timeline=4), C),
                (replace(B, replay_lsn="B/G"), C),
                (B, replace(C, upstream="A")),
                (B, replace(C, streaming=False)),
                (B, replace(C, replay_lsn="B/2")),
                (B, stale),
                (replace(B, replay_lsn=stale.replay_lsn), stale),
            ]
        ):
            with self.subTest(case=i):
                self.api.replica.side_effect = {"B": b, "C": c}.__getitem__
                with self.assertRaises(fence.Refused):
                    self.watch(str(i))
        self.api.fence.assert_not_called()
        self.api.promote.assert_not_called()

    def test_revalidate_after_power_off(self):
        self.api.replica.side_effect = [C, B] * 3 + [C, replace(B, replay_lsn="B/0")]
        with self.assertRaisesRegex(fence.Refused, "regressed"):
            self.watch()
        self.api.fence.assert_called_once_with("A")
        self.api.promote.assert_not_called()

    def test_unknown_and_lost_fence_never_permit_promotion(self):
        self.api.off.side_effect = [True, False]
        with self.assertRaisesRegex(fence.Refused, "fence lost"):
            self.watch()
        self.api.promote.assert_not_called()

    def test_ambiguous_fence_receipt_blocks_retries(self):
        self.api.off.return_value = None
        with self.assertRaises(fence.Refused):
            self.watch()
        with self.assertRaisesRegex(fence.Refused, "already claimed"):
            self.watch("another-process")
        self.api.fence.assert_called_once_with("A")
        self.api.promote.assert_not_called()

    def test_provider_deadline_expires_during_shutdown(self):
        self.api.fence.side_effect = lambda _: self.clock.sleep(9)
        with self.assertRaisesRegex(fence.Refused, "deadline"):
            self.watch()
        self.api.promote.assert_not_called()

    def test_lost_promotion_result_is_never_replayed(self):
        self.api.promote.side_effect = TimeoutError("sensitive error text")
        with self.assertRaises(fence.Refused):
            self.watch()
        self.assertNotIn("sensitive", self.path.read_text())
        with self.assertRaisesRegex(fence.Refused, "already claimed"):
            self.watch("retry")
        self.api.promote.assert_called_once_with("B")
        self.api.ready.assert_not_called()

    def test_crash_leaves_durable_intent_and_claim(self):
        child = multiprocessing.get_context("spawn").Process(
            target=crash_during_promotion, args=(self.path,)
        )
        child.start()
        child.join(10)
        if child.is_alive():
            child.kill()
            child.join()
        self.assertEqual(child.exitcode, 42)
        self.assertEqual(self.events()[-1], "promotion_requested")
        with self.assertRaisesRegex(fence.Refused, "already claimed"):
            self.watch("restart")
        self.api.fence.assert_not_called()
        self.api.promote.assert_not_called()

    def test_no_ready_receipt_if_fence_is_lost_after_promotion(self):
        self.api.off.side_effect = [True, True, False]
        with self.assertRaisesRegex(fence.Refused, "fence lost"):
            self.watch()
        self.assertNotIn("ready", self.events())
        self.api.promote.assert_called_once_with("B")

    def test_no_ready_receipt_without_replacement_standby(self):
        self.api.ready.return_value = False
        with self.assertRaisesRegex(fence.Refused, "deadline"):
            self.watch()
        self.assertNotIn("ready", self.events())
        self.assertEqual(self.events()[-2:], ["promoted", "refused"])
        self.api.promote.assert_called_once_with("B")

    def test_management_timeout_cannot_count_as_probe_loss(self):
        self.api.writer_healthy.side_effect = TimeoutError
        with self.assertRaisesRegex(fence.Refused, "provider"):
            self.watch()
        self.assertEqual(self.events(), ["armed", "refused"])
        self.api.fence.assert_not_called()

    def test_changed_authority_before_claim_prevents_fencing(self):
        self.api.authorize.side_effect = [True, False]
        with self.assertRaisesRegex(fence.Refused, "unarmed"):
            self.watch()
        self.api.fence.assert_not_called()

    def test_failed_journal_sync_stops_promotion(self):
        def fail_at_intent(_):
            if self.events()[-1] == "promotion_requested":
                raise OSError("disk failure")

        with patch.object(fence.os, "fsync", side_effect=fail_at_intent):
            with self.assertRaises(fence.Refused):
                self.watch()
        self.api.fence.assert_called_once_with("A")
        self.api.promote.assert_not_called()

    def test_concurrent_controllers_cannot_both_act(self):
        gate = threading.Barrier(2, timeout=5)
        providers = [model(), model()]

        def attempt(i):
            gate.wait()
            try:
                path = self.path.with_name(str(i))
                fence.watch(providers[i], PLAN, path, timeout=5, interval=0.001)
                return True
            except fence.Refused:
                return False

        with ThreadPoolExecutor(2) as pool:
            self.assertCountEqual(pool.map(attempt, range(2)), [True, False])
        self.assertEqual(sum(p.fence.call_count for p in providers), 1)
        self.assertEqual(sum(p.promote.call_count for p in providers), 1)

    def test_malformed_plan_is_never_armed(self):
        for change in (
            {"candidate": "A"},
            {"barrier_lsn": "0/0"},
            {"timeline": True},
            {"system_id": "-5"},
            {"barrier_lsn": "A/100000000"},
        ):
            with self.subTest(change=change), self.assertRaises(fence.Refused):
                replace(PLAN, **change)


class GuestProvider(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.a, self.b, self.c = [
            SimpleNamespace(
                id=name,
                ip=f"10.91.0.{i}",
                path=self.base / name,
                proc=object(),
                fabric=Mock(),
                run=Mock(),
                kill=Mock(return_value=None),
                off=Mock(return_value=True),
            )
            for i, name in enumerate("ABC", 11)
        ]
        self.hosts = Hosts(self.a, self.b, self.c)
        self.a.run.side_effect = ["t", "123456789|000000030000000A000000FF|A/FFFFFFFE"]
        self.b.run.return_value = (
            "123456789|3|t|B/1|not paused|streaming|10.91.0.11|5432"
        )
        self.c.run.return_value = (
            "123456789|3|t|B/0|not paused|streaming|10.91.0.12|5432"
        )
        self.assertEqual(self.hosts.plan(), PLAN)

    def test_network_harness_failure_blocks_fencing(self):
        self.a.fabric.counters.side_effect = RuntimeError("relay error")
        with self.assertRaises(fence.Refused):
            fence.watch(self.hosts, PLAN, self.base / "attempt")
        self.a.kill.assert_not_called()

    def test_rejects_other_directory_or_barrier(self):
        other = self.base / "stale"
        other.mkdir()
        stale = replace(PLAN, barrier_lsn="A/FFFFFFFD")
        for directory, plan in [(other, PLAN), (self.base, stale)]:
            with self.assertRaisesRegex(fence.Refused, "unarmed"):
                fence.watch(self.hosts, plan, directory / "attempt")
        self.a.kill.assert_not_called()

    def test_rebound_process_must_not_be_killed(self):
        self.a.proc = object()
        with self.assertRaisesRegex(fence.Refused, "binding"):
            self.hosts.fence("A")
        self.a.kill.assert_not_called()

    def test_only_no_response_counts_as_failed_probe(self):
        self.c.run.side_effect = ["0", "1", "2", "3"]
        self.assertTrue(self.hosts.writer_healthy())
        self.assertTrue(self.hosts.writer_healthy())
        self.assertFalse(self.hosts.writer_healthy())
        with self.assertRaises(fence.Refused):
            self.hosts.writer_healthy()

    def test_receiver_transition_cannot_hide_another_sender(self):
        prefix = "123456789|3|t|B/1|not paused|"
        for state in ("starting||", "stopping|10.91.0.11|5432"):
            self.b.run.return_value = prefix + state
            replica = self.hosts.replica("B")
            self.assertTrue(replica.receiver_transition)
            self.assertFalse(replica.streaming)
        self.b.run.return_value = prefix + "stopping|10.91.0.13|5432"
        with self.assertRaisesRegex(fence.Refused, "sender"):
            self.hosts.replica("B")

    def test_wrong_timeline_and_unreplayed_promotion_prevent_routing(self):
        self.hosts.fence("A")
        self.b.run.side_effect = [
            "",
            "B/2",
            "123456789|000000030000000B00000000|off",
            "123456789|000000040000000B00000000|off",
            "t",
            "123456789|000000040000000B00000000|off",
            "t",
        ]
        self.hosts.promote("B")
        with self.assertRaisesRegex(fence.Refused, "writer"):
            self.hosts.ready(PLAN)
        self.c.run.return_value = (
            "123456789|4|t|B/1|not paused|streaming|10.91.0.12|5432"
        )
        self.assertFalse(self.hosts.ready(PLAN))
        self.c.run.return_value = (
            "123456789|4|t|B/2|not paused|streaming|10.91.0.12|5432"
        )
        self.assertTrue(self.hosts.ready(PLAN))
        self.assertEqual(self.hosts.promoted_timeline, PLAN.timeline + 1)
