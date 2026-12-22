"""Check a live shard, disrupt it, and validate each response during recovery."""

import argparse
import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from lab import database, wait_for
from limits import check_limits
from observations import SAMPLE
from scenario import SCHEMA, Scenario
from stack import LANGUAGES, LIMIT, running, scrape


def check_wait_counts(primary):
    # Run the actual observation query. PostgreSQL spells the IO wait
    # WalWrite and the lightweight lock WALWrite on the same server.
    fixture = """
    WITH pg_stat_activity(usename, wait_event_type, wait_event, query_start) AS (
        SELECT who, kind, event, statement_timestamp()
        FROM (VALUES
            ('service', 'IO', 'WalSync'),
            ('service', 'IO', 'WalWrite'),
            ('service', 'IO', 'DataFileWrite'),
            ('service', 'LWLock', 'WALWrite'),
            ('service', 'Lock', 'advisory'),
            ('service', 'IPC', 'SyncRep'),
            ('other', 'IO', 'WalSync')
        ) AS waits(who, kind, event)
    )
    """
    row = json.loads(primary.query(fixture + SAMPLE.format(storage="")))
    assert row["sessions"] == 6
    assert row["waiting"] == row["wal_lwlock_waiters"] == row["lock_waiters"] == 1
    assert row["wal_io_waiters"] == 2


def snapshot(app, primary):
    output = app.lab.base / "replication.prom"
    subprocess.run(
        [sys.executable, "-B", "ops/replication.py", "--output", output],
        env=dict(primary.env, PGUSER="observer"),
        check=True,
        timeout=6,
    )
    data = {}
    for line in output.read_text().splitlines():
        if line and not line.startswith("#"):
            name, value = line.split()
            data[name.split("_postgres_")[1]] = int(value)
    assert data["up"] == data["primary"] == 1
    return data


def replica_barrier(app, state):
    """Check mutations, reads and rejected changes while the standby cannot apply."""
    # Start the monitor only after this check. Its probes are transactions
    # and could otherwise be mistaken for one of these nine requests.
    primary, replica = app.lab.a, app.lab.b
    replica.query("SELECT pg_wal_replay_pause()")
    wait_for(
        lambda: replica.query("SELECT pg_get_wal_replay_pause_state()") == "paused",
        "unable to pause replay",
    )
    with ThreadPoolExecutor(max_workers=9) as pool:
        try:
            pending = [
                pool.submit(state.during_pause, lang, i)
                for i, lang in enumerate(LANGUAGES)
            ]

            def waiting():
                value = primary.query(
                    "SELECT count(*) FROM pg_stat_activity WHERE usename='service' AND wait_event='SyncRep'"
                )
                return int(value) == 9

            pending += [pool.submit(state.check, lang) for lang in LANGUAGES]
            # Use independent tenants so that a blocked write cannot mask
            # a missing replay fence on the no-op branch.
            tokens = app.accounts.read_text().splitlines()[: len(LANGUAGES)]
            pending += [
                pool.submit(state.missing_during_pause, lang, token)
                for lang, token in zip(LANGUAGES, tokens, strict=True)
            ]
            wait_for(waiting, "requests bypassed replication", seconds=2)
            health = snapshot(app, primary)
            assert health["sync_waiters"] == 9
            assert health["synchronous_standbys"] == 1
            assert health["replay_backlog_bytes"] > 0
            if any(task.done() for task in pending):
                raise AssertionError("a reply escaped before replay")
        finally:
            replica.query("SELECT pg_wal_replay_resume()")
        for task in pending:
            task.result(timeout=6)


def stalled_replay(app, state, seconds):
    """A connected but stalled standby must also close every route."""
    replica = app.lab.b
    started = time.monotonic()
    replica.query("SELECT pg_wal_replay_pause()")
    try:
        wait_for(lambda: app.routed([]), "stalled replay left routes open")
        metrics = scrape(app.metrics)[1]
        for lang in LANGUAGES:
            assert any(
                "probes_total{" in line
                and f'backend="{lang}"' in line
                and 'result="timeout"' in line
                and int(line.split()[-1]) > 0
                for line in metrics.splitlines()
            )
        # The standby is still streaming. Leave it paused beyond the
        # application deadline and prove the database stops adding waiters.
        time.sleep(max(0, started + 5 - time.monotonic()))
        wait_for(
            lambda: (
                int(
                    app.lab.a.query(
                        "SELECT count(*) FROM pg_stat_activity WHERE usename='service' "
                        "AND wait_event='SyncRep' AND query_start < statement_timestamp() - interval '2 seconds'"
                    )
                )
                >= 3
            ),
            "replication guard did not engage",
            seconds=5,
        )
        held = snapshot(app, app.lab.a)
        assert 3 <= held["sync_waiters"] <= 12 and held["connection_headroom"] > 0
        while True:
            for lang in LANGUAGES:
                assert app.request(lang, state.read) == b"ERR IO\n"
            if time.monotonic() - started >= seconds:
                break
            time.sleep(0.25)
        assert snapshot(app, app.lab.a)["sync_waiters"] == held["sync_waiters"]
    finally:
        replica.query("SELECT pg_wal_replay_resume()")
    wait_for(app.all_routed, "proxy did not recover after replay resumed")
    return held["sync_waiters"]


def restart_apps(app, state):
    timings = {}
    for name in LANGUAGES:
        wait_for(app.all_routed, "missing application replica")
        started = time.monotonic()
        app.backends[name].kill()
        app.backends[name].wait(timeout=5)
        wait_for(
            lambda name=name: app.routed(set(LANGUAGES) - {name}),
            "dead backend stayed ready",
        )
        timings[name] = round((time.monotonic() - started) * 1000, 2)
        # Once removed, every request must reach a survivor.
        for _ in range(12):
            state.check("proxy")
        app.start_node(name)
        wait_for(app.all_routed, "restarted node never rejoined")
        state.check(name)
    return timings


UNAVAILABLE = (b"", b"ERR IO\n", b"ERR BUSY\n", b"ERR NOROUTE\n")


def write_samples(app, state, gate, lang, token):
    # Each sample has a unique name. Never retry a write on a lost reply.
    records = []
    for index in range(32):
        try:
            reply = app.request(lang, *state.mutation(index), token=token)
        except OSError:
            reply = b""
        if index == 0:
            assert reply.startswith(b"OK ")
            gate.wait(timeout=10)
        records.append(None if reply in UNAVAILABLE else reply)
        time.sleep(0.025)
    return records


def verify_writes(app, state, streams):
    acknowledged = uncertain = found = 0
    for i, stream in enumerate(streams):
        other = LANGUAGES[(i + 1) % len(LANGUAGES)]
        for index, ack in enumerate(stream.result()):
            present = state.reconcile(other, app.writers[i], index, ack)
            if ack:
                assert present
                acknowledged += 1
            else:
                uncertain += 1
                found += int(present)
    return dict(
        confirmed_writes_recovered=acknowledged,
        uncertain_writes=uncertain,
        uncertain_writes_found=found,
    )


def promote(app, state):
    # Sample the user-visible interruption, including stale pooled sessions.
    # Only reads can be retried. Never swallow an incorrect successful result.
    with ThreadPoolExecutor(4) as pool:
        gate = Barrier(4)
        streams = [
            pool.submit(write_samples, app, state, gate, lang, token)
            for lang, token in zip(LANGUAGES, app.writers, strict=True)
        ]
        gate.wait(timeout=10)
        started = time.monotonic()

        def while_fenced():
            # Bypass the proxy too. An empty routing table alone cannot
            # prove a server rejects writes while the writer is fenced.
            for name, token in zip(LANGUAGES, app.writers, strict=True):
                assert (
                    app.request(name, *state.mutation(35), token=token) == b"ERR IO\n"
                )
            try:
                reply = app.request("proxy", *state.mutation(32), token=app.writers[0])
            except OSError:
                reply = b""
            assert reply in UNAVAILABLE

        switch = pool.submit(app.lab.failover, while_fenced)
        unavailable = 0
        first_read = None
        successful = 0
        recovered = 0
        while time.monotonic() - started < 35:
            if switch.done():
                switch.result()
            try:
                switched = switch.done()
                reply = app.request("proxy", state.read)
            except OSError:
                reply = b""
            if reply in UNAVAILABLE:
                unavailable += 1
                recovered = 0
            else:
                state.validate(reply)
                successful += 1
                if switched and first_read is None:
                    first_read = round((time.monotonic() - started) * 1000, 2)
                if switched and app.all_routed():
                    recovered += 1
                    if recovered >= 35:
                        break
                else:
                    recovered = 0
            time.sleep(0.05)
        else:
            raise TimeoutError("proxy did not recover after promotion")
        elapsed = round((time.monotonic() - started) * 1000, 2)
    for name in LANGUAGES:
        state.check(name)
    assert not state.reconcile("go", app.writers[0], 32, None)
    for lang, token in zip(LANGUAGES, app.writers, strict=True):
        assert not state.reconcile(lang, token, 35, None)
        ack = app.request("proxy", *state.mutation(33), token=token)
        assert ack.startswith(b"OK ") and state.reconcile(lang, token, 33, ack)
        ack = app.request(lang, *state.mutation(34), token=token)
        assert ack.startswith(b"OK ") and state.reconcile("proxy", token, 34, ack)
    state.after_promotion()
    return dict(
        unavailable_reads=unavailable,
        successful_reads=successful,
        first_read_after_switch_ms=first_read,
        recovery_check_ms=elapsed,
        verified_post_switch_writes=2 * len(LANGUAGES),
        **verify_writes(app, state, streams),
    )


def no_standby(app, state):
    app.lab.c.close()
    wait_for(lambda: not app.lab.b.synchronous(), "departed standby still active")
    for lang in LANGUAGES:
        if app.request(lang, state.read) != b"ERR IO\n":
            raise AssertionError("accepted a read without replication")
        state.refuse(lang)
    wait_for(lambda: app.routed([]), "unsafe backend stayed ready")
    assert snapshot(app, app.lab.b)["synchronous_standbys"] == 0
    app.lab.c.ctl("start")
    wait_for(app.lab.b.synchronous, "standby did not rejoin")
    wait_for(app.all_routed, "proxy did not recover")
    for lang in LANGUAGES:
        state.check(lang)
        state.check_refusal(lang)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=5)
    parser.add_argument("--rate", type=int, default=30)
    parser.add_argument(
        "--tls",
        action="store_true",
        help="run sustained traffic through NGINX with verified TLS",
    )
    parser.add_argument("--stall-seconds", type=int, default=6)
    args = parser.parse_args()
    if not 6 <= args.stall_seconds <= 120:
        parser.error("use a replay stall of 6 to 120 seconds")
    if not __debug__:
        parser.error("tests require Python assertions")
    with database(SCHEMA, LIMIT) as lab, running(lab) as app:
        check_wait_counts(lab.a)
        state = Scenario(app)
        state.prepare()
        print("verified shared state and tenant isolation", flush=True)
        replica_barrier(app, state)
        print("acknowledgments waited for replay", flush=True)
        app.start_routing()
        check_limits(app)
        results = {"stalled_waiters": stalled_replay(app, state, args.stall_seconds)}
        results["backend_removal_ms"] = restart_apps(app, state)
        results["writer_failover"] = promote(app, state)
        no_standby(app, state)
        print("verified promotion, standby loss and rejoin", flush=True)
        status, metrics = scrape(app.metrics)
        if (
            status != 200
            or "probes_total" not in metrics
            or app.probe.read_text().strip() in metrics
        ):
            raise AssertionError("unsafe or missing monitoring output")
        try:
            report = app.load(args.seconds, args.rate, args.tls)
        except subprocess.CalledProcessError as exc:
            # Status 1 is a completed measurement with a failed check.
            # Preserve failover evidence and still fail the drill below.
            if exc.returncode != 1 or not exc.stdout:
                raise
            report = exc.stdout
        results["load"] = json.loads(report)
        print(json.dumps(results, sort_keys=True), flush=True)
        routed = results["load"]["routed_sessions"]
        if min(routed.values()) <= 0 or sum(routed.values()) != results["load"]["sent"]:
            raise AssertionError("HAProxy counts did not match measured traffic")
        if results["load"]["attempted"] != results["load"]["ok"]:
            raise AssertionError("one or more scheduled checks failed")


if __name__ == "__main__":
    main()
