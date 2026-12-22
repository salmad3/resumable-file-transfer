"""Run pg_ctl stop -m immediate halfway through one uninterrupted TLS fleet run."""

import argparse
import json
import os
import re
import secrets
import subprocess
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from threading import Event
from types import SimpleNamespace

from fence import _position
from guests import require_space
from ingress_load import (
    LIMIT,
    SCHEMA,
    LocalTLS,
    Pair,
    boot,
    configure_dispatcher,
    database,
    fleet,
    population,
    record_timeout,
    until,
)
from lab import wait_for
from observations import complete, observe
from paired import PeerUnavailable


class Journal(fleet.Workflow):
    """One unique tenant per arrival. No tokens, payloads or lease IDs on disk."""

    def __init__(self, endpoint, keys):
        super().__init__(endpoint, keys, secrets.token_hex(12))
        self.events = [None] * len(keys)
        self.receipts = [{} for _ in keys]
        self.midpoint = Event()

    def observe_reply(self, index, label, expected, reply):
        if label not in CHANGES:
            return
        receipt = "unverified"
        if re.fullmatch(
            rb"ERR (AUTH|BAD|BUSY|NOROUTE|FULL|EXISTS|MISSING|OFFSET|STALE|TAKEN)\n",
            reply,
        ):
            receipt = "refused"
        elif reply == b"ERR DIGEST\n":
            # transfer.apply removes the staged object on digest failure.
            receipt = "discarded"
        elif expected and reply == expected.encode("ascii") + b"\n":
            receipt = "acknowledged"
        # Each mutating step occurs once in a workflow. A later transport
        # failure cannot inherit an earlier write's acknowledgement.
        self.receipts[index][label] = receipt

    def run(self, index, due):
        if index >= len(self.events) // 2 and not self.midpoint.is_set():
            self.midpoint.set()
        result = super().run(index, due)
        status, samples, lag, elapsed, _ = result
        self.events[index] = dict(
            due=due,
            start=due + lag,
            end=due + elapsed,
            status=status,
            steps=[name for name, _ in samples],
            durations_ns=[duration for _, duration in samples],
            write_reply=self.receipts[index].get(samples[-1][0]) if samples else None,
            cause=samples.io_cause,
        )
        return result


def schedule(options, worker):
    qos = configure_dispatcher()
    total = fleet.Totals()
    missing = "unrecorded"
    try:
        with fleet.private_file(options.checkpoint) as stream:
            progress = fleet.Checkpoints(stream, False, worker.run_id, total)
            start = time.monotonic()
            report = fleet.schedule(
                options, worker, total, defaultdict(fleet.Totals), progress
            )
            end = time.monotonic()
            report["dispatcher_qos"] = qos
            missing = "missed"
        with (options.evidence / "client.json").open("x") as output:
            json.dump(report, output, sort_keys=True)
    finally:
        with (options.evidence / "events.jsonl").open("x") as output:
            for i, event in enumerate(worker.events):
                print(
                    json.dumps(dict(index=i, **(event or {"status": missing}))),
                    file=output,
                )
    return report, (start, end)


CHANGES = {"stage": "partial", "publish": "published"}


def snapshot(node, run_id, tenants, roster):
    from hashlib import sha256, shake_256

    rows = node.query(
        """SELECT o.tenant,o.digest,o.bytes,o.published,
        encode(sha256(string_agg(p.data,''::bytea ORDER BY p.seq)),'hex'),
        min(p.seq)=0 AND max(p.seq)+1=count(*)
        AND bool_and(octet_length(p.data)=least(65536,o.bytes-65536*p.seq))
        FROM transfer.object o FULL JOIN transfer.page p USING(tenant,digest)
        GROUP BY o.tenant,o.digest,o.bytes,o.published""",
        timeout=130,
    )
    states = {}
    for row in rows.splitlines():
        tenant, digest, length, published, actual, contiguous = row.split("|")
        assert tenant and published in ("t", "f"), "orphan page or invalid object"
        i = int(tenant.removeprefix("fleet"))
        assert tenant == f"fleet{i}" and 0 <= i < tenants and i not in states
        n = fleet.profile.size(i, tenants)
        data = shake_256(f"{run_id}/{i}".encode()).digest(n)
        assert digest == sha256(data).hexdigest() and contiguous == "t"
        expected = data if published == "t" else data[: min(65535, n // 2)]
        assert int(length) == len(expected) and actual == sha256(expected).hexdigest()
        states[i] = "published" if published == "t" else "partial"
    return states


def reconcile(events, rows):
    """Only a final write without a definite reply can have two legal outcomes."""
    counts = Counter()
    mismatches = []
    for i, event in enumerate(events):
        actual = rows.get(i, "missing")
        counts[actual] += 1
        state = "missing"
        possible = None
        if event:
            steps = event["steps"]
            reply = event.get("write_reply")
            if (
                event["status"] not in ("ok", "workflow_timeout")
                and reply != "acknowledged"
            ):
                if (
                    steps
                    and event["status"] in ("timeout", "transport_or_io", "mismatch")
                    and reply not in ("refused", "discarded")
                    and event.get("cause") not in ("refused", "local_address")
                ):
                    possible = CHANGES.get(steps[-1])
                steps = steps[:-1]
            for step in steps:
                state = CHANGES.get(step, state)
            if reply == "discarded":
                state = "missing"
        if actual != state and actual != possible:
            mismatches.append(i)
        elif possible:
            counts[
                "unknown_applied" if actual == possible else "unknown_not_applied"
            ] += 1
    return {"counts": dict(counts), "mismatches": mismatches}


def transition(events, cut, fenced, routed):
    started = [e for e in events if e]
    ok = [e for e in started if e["status"] == "ok"]
    before = [e["end"] for e in ok if e["end"] < cut]
    after = [e["end"] for e in ok if e["start"] >= routed]
    during = sum(cut <= e["start"] < routed for e in started)
    inflight = sum(e["start"] < cut <= e["end"] for e in started)
    failed = Counter()
    for e in started:
        if e["status"] != "ok":
            phase = (
                "before"
                if e["end"] < cut
                else "after"
                if e["start"] >= routed
                else "overlap"
            )
            failed[phase] += 1
    return dict(
        cut=cut,
        fenced=fenced,
        routed=routed,
        ok_before=len(before),
        started_during=during,
        in_flight_at_cut=inflight,
        failures_by_phase=dict(failed),
        ok_after=len(after),
        missed=len(events) - len(started),
        first_rerouted_success_ms=(min(after) - cut) / 1e6 if after else None,
        active=bool(
            before
            and after
            and during
            and inflight
            and cut < fenced < routed
            and cut - max(before) < 1_000_000_000
        ),
    )


def exercise(options, lab, app, worker):
    # observe retains one query callable. Follow the writer symlink on every
    # sample, including the interval when it points at a stopped database.
    def query(sql):
        node = lab.b if lab.writer.samefile(lab.b.path) else lab.a
        return node.query(sql)

    reader = SimpleNamespace(query=query)

    def stopped():
        nonlocal fenced
        if (lab.a.data / "postmaster.pid").exists():
            raise RuntimeError("writer still running")
        fenced = time.monotonic_ns()

    with (
        observe(options.evidence, reader, app) as samples,
        ThreadPoolExecutor(1) as pool,
    ):
        start = time.monotonic()
        job = pool.submit(schedule, options, worker)
        until(job, start + options.seconds / 2)
        # The controller waits for a real dispatch. Workers never wait for
        # the controller. Verify the overlap using completed events below.
        worker.midpoint.wait(1)
        fenced = 0
        cut = time.monotonic_ns()
        lab.failover(stopped)
        routed = time.monotonic_ns()
        report, window = job.result()
    fault = transition(worker.events, cut, fenced, routed)
    if "routed_sessions" in report:
        fault["attempts_minus_sessions"] = report["commands"] - sum(
            report["routed_sessions"].values()
        )
    report.update(writer=fault, observations=samples)
    report["passed"] = (
        report["passed"]
        and report["metrics_verified"]
        and fault["active"]
        and fault["missed"] == report["dropped"] == 0
        and complete(samples, options.seconds)
    )
    return report, window


def audit_standby(lab, worker, roster):
    if not (
        lab.b.synchronous()
        and lab.b.query("SELECT pg_is_in_recovery()") == "f"
        and lab.c.query("SELECT pg_is_in_recovery()") == "t"
        and lab.writer.samefile(lab.b.path)
    ):
        raise RuntimeError("missing promoted writer or synchronous standby")
    barrier = lab.b.query("SELECT pg_current_wal_lsn()")
    target = _position(barrier)
    assert target > 0
    replay = None

    def caught_up():
        nonlocal replay
        replay = lab.c.query("SELECT pg_last_wal_replay_lsn()")
        return _position(replay) >= target

    wait_for(caught_up, "standby replay behind writer")
    args = worker.run_id, len(worker.keys), roster
    # No client mutations remain after the replay barrier. Read the two
    # independent databases concurrently within the peer's audit deadline.
    with ThreadPoolExecutor(2) as pool:
        primary = pool.submit(snapshot, lab.b, *args)
        replica = pool.submit(snapshot, lab.c, *args)
        writer, standby = primary.result(), replica.result()
    audit = reconcile(worker.events, standby)
    audit.update(
        barrier_lsn=barrier, replay_lsn=replay, matched_writer=writer == standby
    )
    return audit


def record_audit(report, audit):
    # A lost reply can leave the correct state on both replicas. That
    # still counts as a failed workflow and must fail the whole trial.
    report["standby"] = audit
    report["receipts_matched"] = (
        "audit_error" not in audit
        and audit.get("matched_writer") is True
        and audit.get("mismatches") == []
    )
    report["all_workflows_ok"] = (
        report["ok"] == report["scheduled"]
        and report["dropped"] == 0
        and not report["failures"]
    )
    report["passed"] = (
        report["passed"]
        and report["all_workflows_ok"]
        and report["receipts_matched"]
        and report.get("routes_recovered") is True
    )


def run(options):
    with database(SCHEMA, LIMIT, group_commit=True) as lab, ExitStack() as resources:
        # Both writers must use the same flush policy across promotion.
        for node in (lab.a, lab.b):
            assert node.query("SHOW commit_delay") == "4000"
            assert node.query("SHOW commit_siblings") == "0"
        private = lab.base / "fleet"
        fleet.provision(private, options.tenants)
        stack = boot(lab, "primary", resources, fleet_dir=private, unix=True)
        roster = population.prepare(stack.app, stack.app.accounts)
        worker = Journal(LocalTLS(stack), fleet.credentials(stack.app.accounts))
        options.proxy_metrics = stack.app.traffic

        def trial(opts):
            return exercise(opts, lab, stack.app, worker)

        if options.pair:
            report = options.pair.concurrent(options, trial)
        else:
            report, _ = trial(options)
        try:
            audit = audit_standby(lab, worker, roster)
        except (
            AssertionError,
            ValueError,
            RuntimeError,
            OSError,
            subprocess.SubprocessError,
        ) as error:
            audit = {"audit_error": type(error).__name__}
        else:
            report["routes_recovered"] = stack.app.all_routed()
        record_audit(report, audit)
        return report


def finish(pair, report):
    # A failed client is a measured outcome. Exchange both verdicts before
    # exiting so neither controller interrupts the other standby audit.
    with (pair.local / "writer-verdict.json").open("x") as output:
        json.dump(report["workload"]["passed"], output)
    try:
        pair.meet("writer-audited")
        peer = json.loads((pair.peer / "writer-verdict.json").read_text())
    except (PeerUnavailable, OSError, ValueError) as error:
        report.update(pair_completed=False, pair_error=type(error).__name__)
        return
    report["pair_completed"] = report["workload"]["passed"] and peer is True


def main():
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=120)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--pair", type=Path, help="fresh private directory shared by both services"
    )
    mode.add_argument(
        "--evidence", type=Path, help="new private directory for this service"
    )
    options = parser.parse_args()
    if not 12 <= options.seconds <= 300:
        parser.error("use 12 to 300 seconds")
    options.rate = 40
    options.workers = 16
    options.tenants = options.seconds * options.rate
    require_space("/tmp", 8 if SCHEMA == "transfer" else 2)
    if (
        sum(fleet.profile.size(i, options.tenants) for i in range(options.tenants))
        > 2**30
    ):
        parser.error("use at most 1 GiB of scheduled uploads")
    if options.pair:
        info = options.pair.stat()
        if info.st_mode & 0o077 or info.st_uid != os.getuid():
            parser.error("use a private pair directory owned by the current user")
        options.pair = Pair(options.pair, SCHEMA, scenario="writer")
        options.evidence = options.pair.local
    else:
        options.evidence.mkdir(mode=0o700)
    options.checkpoint = options.evidence / "checkpoints.jsonl"
    try:
        report = {"workload": run(options)}
        if options.pair:
            finish(options.pair, report)
        with (options.evidence / "result.json").open("x") as output:
            json.dump(report, output, sort_keys=True)
    except BaseException as exc:
        if options.pair:
            (options.pair.local / "failed").touch()
        record_timeout(options.evidence, exc)
        raise
    print(json.dumps(report, sort_keys=True))
    return int(
        not report["workload"]["passed"] or not report.get("pair_completed", True)
    )


if __name__ == "__main__":
    raise SystemExit(main())
