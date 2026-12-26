"""Prove TLS client behavior through two independent sets of native servers."""

import hashlib
import json
import os
import signal
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier
from types import SimpleNamespace

from lab import database, wait_for
from scenario import SCHEMA
from stack import LANGUAGES, LIMIT, ROOT, Stack, stop
from support import NEIGHBOR, TOKEN
from traffic import session_snapshot, sessions

sys.path.insert(0, str(ROOT))
from edge import proxy

from client import Client, ProtocolError, ServerError


def boot(lab, name, resources, source=None, *, fleet_dir=None, unix=False):
    base = lab.base / name
    base.mkdir()
    # Both sets of database clients share a login capped at 96 sessions.
    local = SimpleNamespace(base=base, env=dict(lab.env, DB_SESSIONS="8"))
    runtime = resources.enter_context(ExitStack())
    app = Stack(local, runtime)
    if fleet_dir is not None:
        app.manifest = fleet_dir / "manifest"
        app.probe = fleet_dir / "probe.key"
        app.accounts = fleet_dir / "accounts"
    elif source is not None:
        app.manifest.write_bytes(source.app.manifest.read_bytes())
        app.probe.write_bytes(source.app.probe.read_bytes())
        app.writers = source.app.writers.copy()
        app.accounts.write_bytes(source.app.accounts.read_bytes())
    for lang in LANGUAGES:
        app.start_node(lang)
    app.start_routing(local_stream=unix)
    port = runtime.enter_context(
        proxy(base, app.stream if unix else app.front, unix=unix)
    )
    return SimpleNamespace(
        port=port, app=app, cert=base / "server.crt", runtime=runtime
    )


class TracedClient(Client):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.attempts = []

    def _connect(self, address, deadline):
        self.attempts.append(address[1])
        return super()._connect(address, deadline)


def connect(first, second, token):
    return TracedClient(
        port=first.port,
        ca=token.parent / "trust.pem",
        fallback=("127.0.0.1", second.port),
        timeout=5,
        token_file=token,
    )


def missing(read):
    try:
        read()
    except ServerError as exc:
        assert exc.code == "MISSING"
    else:
        raise AssertionError("unexpected tenant data")


def read_missing(client):
    client.stat("f" * 64)


def handoff(lab, first, second, owner, neighbor):
    initial = sum(sessions(first.app.traffic).values())
    standby = sessions(second.app.traffic)
    data = bytes(range(256)) * 512 + b"z"
    source = lab.base / "source"
    source.write_bytes(data)
    digest = hashlib.sha256(data).hexdigest()
    # Seed one page minus a byte using the first TLS endpoint.
    upload = connect(first, second, owner)
    assert upload._request(f"PUT {digest} {len(data)} 0 65535", data[:65535]) == (
        "OK PART 65535",
        b"",
    )
    assert sum(sessions(first.app.traffic).values()) == initial + 1
    assert sessions(second.app.traffic) == standby
    first.runtime.close()
    status = upload.stat(digest)
    assert status.state == "part" and status.size == 65535
    # Exercise a refused connection on the write itself before asking
    # the public uploader to verify the finished object.
    complete = connect(first, second, owner)
    assert complete._request(
        f"PUT {digest} {len(data)} 65535 {len(data) - 65535}", data[65535:]
    ) == (f"OK DONE {len(data)}", b"")
    assert complete.attempts == [first.port, second.port]
    assert upload.put(source).state == "done"
    dest = lab.base / "download"
    upload.get(digest, dest)
    assert dest.read_bytes() == data
    missing(lambda: connect(first, second, neighbor).stat(digest))
    return {"offset": status.size, "bytes_verified": len(data)}


def write():
    data = b"uncertain"
    digest = hashlib.sha256(data).hexdigest()
    return f"PUT {digest} {len(data)} 0 {len(data)}", data


def reply_category(reply):
    return {
        b"ERR MISSING\n": "missing",
        b"ERR NOROUTE\n": "no_route",
        b"ERR IO\n": "backend_io",
        b"ERR BUSY\n": "busy",
        b"": "empty_reply",
    }.get(reply, "unexpected")


def check_stalled_replies(pending):
    # These calls go straight to each server. No proxy can refuse them.
    failures = Counter()
    for i, future in enumerate(pending):
        lang = LANGUAGES[i % len(LANGUAGES)]
        try:
            reply = future.result()
        except OSError:
            failures[(lang, "transport")] += 1
            continue
        if reply == b"OK DONE 9\n":
            failures[(lang, "acknowledged")] += 1
        elif reply != b"ERR IO\n":
            failures[(lang, reply_category(reply))] += 1
    if failures:
        raise AssertionError(f"expected ERR IO during replay pause {dict(failures)}")


def stalled_read():
    digest = hashlib.sha256(b"uncertain").hexdigest()
    return f"STAT {digest}"


def verify_stalled_writes(app, tokens, waiters):
    # A failed read and a missing mutation require different investigations.
    # Query every tenant exactly once and never include keys or arbitrary replies.
    command = stalled_read()
    failures = Counter()
    for token in tokens:
        try:
            reply = app.request("proxy", command, token=token)
        except OSError:
            failures["transport"] += 1
            continue
        if reply == b"OK DONE 9\n":
            continue
        failures[reply_category(reply)] += 1
    if waiters != len(tokens):
        raise AssertionError(
            f"only {waiters} of {len(tokens)} tenant writes observed in SyncRep"
            f" at once, read failures {dict(failures)}"
        )
    if failures:
        raise AssertionError(f"stalled write verification failed {dict(failures)}")


# Readiness probes use the same login and wait for replay too. Match
# each exclusive tenant lock to its own waiting database session. The
# two halves of a bigint advisory key occupy classid and objid.
STALL_SAMPLE = f"""
WITH expected AS (
    SELECT hashtextextended('{SCHEMA}/work' || n, 0) AS key
    FROM generate_series(0, 35) AS n
), clients AS (
    SELECT pid, wait_event, datname FROM pg_stat_activity WHERE usename = 'service'
)
SELECT (SELECT count(*) FROM clients), count(DISTINCT expected.key)
FROM expected
JOIN pg_locks l ON l.classid::bigint = ((expected.key >> 32) & 4294967295)
               AND l.objid::bigint = (expected.key & 4294967295)
JOIN clients USING (pid)
WHERE datname = current_database() AND wait_event = 'SyncRep'
  AND locktype = 'advisory'
  AND mode = 'ExclusiveLock' AND objsubid = 1 AND granted
"""


def stalled_writes(lab, active, survivor):
    # Stack lists work0 through work35 first in each accounts file.
    # Six distinct tenants per server leave two workers for probes.
    tokens = active.accounts.read_text().splitlines()[:36]
    assert len(tokens) == len(set(tokens)) == 36

    def pause():
        lab.b.query("SELECT pg_wal_replay_pause()")
        wait_for(
            lambda: lab.b.query("SELECT pg_get_wal_replay_pause_state()") == "paused",
            "pause",
        )

    targets = [
        ((active, survivor)[i % 2], LANGUAGES[i % len(LANGUAGES)], token)
        for i, token in enumerate(tokens)
    ]
    ready = Barrier(len(tokens) + 1, timeout=5)
    release = Barrier(len(tokens) + 1, timeout=5)

    def submit(app, lang, token):
        ready.wait()
        release.wait()
        return app.request(lang, *write(), token=token)

    with ThreadPoolExecutor(len(tokens)) as pool:
        # Verify the empty fixture and exercise each backend before the
        # pause. The barrier releases the writes only after replay stops.
        before = [
            pool.submit(app.request, lang, stalled_read(), token=token)
            for app, lang, token in targets
        ]
        for future in before:
            try:
                reply = future.result()
            except OSError:
                raise AssertionError(
                    "stalled write precondition failed: transport"
                ) from None
            if reply != b"ERR MISSING\n":
                raise AssertionError(
                    f"stalled write precondition failed: {reply_category(reply)}"
                )
        pending = [pool.submit(submit, *target) for target in targets]
        try:
            ready.wait()
            pause()
            release.wait()
        except BaseException:
            release.abort()
            raise
        wait_for(
            lambda: active.routed([]) and survivor.routed([]),
            "stalled standby still serving",
        )
        peak = 0
        waits = 0
        for _ in range(12):
            row = lab.a.query(STALL_SAMPLE)
            used, waiting = map(int, row.split("|"))
            peak = max(peak, used)
            waits = max(waits, waiting)
            assert used < 96 and all_down(active) and all_down(survivor)
            time.sleep(0.5)
        check_stalled_replies(pending)
    return tokens, peak, waits


def check(lab, first, second):
    active, survivor = first.app, second.app
    owner, neighbor = lab.base / "owner", lab.base / "neighbor"
    owner.write_text(TOKEN + "\n")
    neighbor.write_text(NEIGHBOR + "\n")
    (lab.base / "trust.pem").write_bytes(
        first.cert.read_bytes() + second.cert.read_bytes()
    )
    client = connect(first, second, owner)
    before = sessions(survivor.traffic)
    # A live process can still be unresponsive. Probe it directly without
    # changing the proxy counters or stopping any application.
    active.refusal.send_signal(signal.SIGSTOP)
    try:
        try:
            active.check_refusal()
        except TimeoutError:
            pass
        else:
            raise AssertionError("frozen refusal listener passed its probe")
    finally:
        active.refusal.send_signal(signal.SIGCONT)
    active.check_refusal()

    # A frozen monitor takes every application route out of rotation.
    # The independent refusal listener can still answer over TLS.
    active.monitor.send_signal(signal.SIGSTOP)
    try:
        wait_for(lambda: all_down(active), "frozen monitor still routable", 8)
        assert survivor.all_routed()
        initial = session_snapshot(active.traffic)[1]
        denied = connect(first, second, owner)
        body = bytes(1 << 20)
        digest = hashlib.sha256(body).hexdigest()
        command = f"PUT {digest} {len(body)} 0 {len(body)}"
        try:
            denied._request(command, body)
        except ServerError as exc:
            assert exc.code == "NOROUTE" and not getattr(exc, "outcome_unknown", False)
        else:
            raise AssertionError("write appeared to succeed without a route")
        assert denied.attempts == [first.port] and sessions(survivor.traffic) == before
        missing(lambda: client.stat(digest))
        assert client.attempts == [first.port, second.port]
        after = session_snapshot(active.traffic)[1]
        assert after == {**initial, "refusal": initial["refusal"] + 2}
        assert sum(sessions(survivor.traffic).values()) == sum(before.values()) + 1

        # If the refusal process is also lost, silence is still ambiguous.
        stop(active.refusal)
        before = sessions(survivor.traffic)
        client = connect(first, second, owner)
        uncertain = connect(first, second, owner)
        try:
            uncertain.abort("d" * 64)
        except (OSError, ProtocolError) as exc:
            assert getattr(exc, "outcome_unknown", False)
        else:
            raise AssertionError("write appeared to succeed without a backend")
        assert (
            uncertain.attempts == [first.port] and sessions(survivor.traffic) == before
        )
        missing(lambda: read_missing(client))
        assert client.attempts == [first.port, second.port]
        assert sum(sessions(survivor.traffic).values()) == sum(before.values()) + 1
        active.start_refusal()
    finally:
        active.monitor.send_signal(signal.SIGCONT)
    wait_for(active.all_routed, "first ingress did not recover")

    # A shared durability failure must suppress *both* paths.
    try:
        tokens, peak_sessions, waits = stalled_writes(lab, active, survivor)
    finally:
        lab.b.query("SELECT pg_wal_replay_resume()")
    wait_for(
        lambda: active.all_routed() and survivor.all_routed(), "replay did not recover"
    )
    before = sessions(survivor.traffic)
    # Every reply was uncertain. Resolve each operation on the original
    # writer after the link heals, without issuing the mutation again.
    verify_stalled_writes(active, tokens, waits)
    result = handoff(lab, first, second, owner, neighbor)
    after = sessions(survivor.traffic)
    assert all(after[k] > before[k] for k in LANGUAGES)
    assert all(
        p.poll() is not None
        for p in (
            active.proxy,
            active.monitor,
            active.refusal,
            *active.backends.values(),
        )
    )
    return {
        "service": SCHEMA,
        "monitor_failover": True,
        "explicit_route_refusal": True,
        "ambiguous_write_retried": False,
        "sampled_peak_stalled_sessions": peak_sessions,
        "sampled_peak_waiters": waits,
        "uncertain_writes_reconciled": len(tokens),
        "replay_blocked_both": True,
        "survivor_sessions": {k: after[k] - before[k] for k in LANGUAGES},
        **result,
    }


def all_down(app):
    # The stopped monitor cannot answer /ready. Query the router alone.
    from traffic import metric

    return metric(app.traffic, "status") == dict.fromkeys(LANGUAGES, 0)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    with database(SCHEMA, LIMIT) as lab, ExitStack() as resources:
        a = boot(lab, "one", resources)
        b = boot(lab, "two", resources, a)
        result = check(lab, a, b)
    print(json.dumps(result, sort_keys=True))
