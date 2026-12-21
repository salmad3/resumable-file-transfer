"""Prove TLS client behavior through two independent sets of native servers."""

import hashlib
import json
import os
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from types import SimpleNamespace

from lab import database, wait_for
from scenario import SCHEMA
from stack import LANGUAGES, LIMIT, ROOT, Stack
from support import NEIGHBOR, TOKEN
from traffic import sessions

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


def committed(app, token):
    digest = hashlib.sha256(b"uncertain").hexdigest()
    return app.request("proxy", f"STAT {digest}", token=token) == b"OK DONE 9\n"


def stalled_writes(lab, active, survivor):
    # Six distinct tenants on each server. No two requests contend for
    # the same tenant lock. Leave two workers per server for probes.
    tokens = active.accounts.read_text().splitlines()[:36]
    assert len(set(tokens)) == 36
    with ThreadPoolExecutor(len(tokens)) as pool:
        pending = [
            pool.submit(
                (active, survivor)[i % 2].request,
                LANGUAGES[i % 3],
                *write(),
                token=token,
            )
            for i, token in enumerate(tokens)
        ]
        wait_for(
            lambda: active.routed([]) and survivor.routed([]),
            "stalled standby still serving",
        )
        peak = 0
        waits = 0
        for _ in range(12):
            row = lab.a.query("""SELECT count(*), count(*) FILTER (WHERE wait_event='SyncRep')
                    FROM pg_stat_activity WHERE usename='service'""")
            used, waiting = map(int, row.split("|"))
            peak = max(peak, used)
            waits = max(waits, waiting)
            assert used < 96 and all_down(active) and all_down(survivor)
            time.sleep(0.5)
        assert waits >= len(tokens)
        assert all(f.result() == b"ERR IO\n" for f in pending)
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
    # NGINX still accepts TLS while HAProxy has no routes. The monitor
    # alone is frozen. A read can safely cross after an empty reply.
    active.monitor.send_signal(signal.SIGSTOP)
    try:
        wait_for(lambda: all_down(active), "frozen monitor still routable", 8)
        assert survivor.all_routed()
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
    finally:
        active.monitor.send_signal(signal.SIGCONT)
    wait_for(active.all_routed, "first ingress did not recover")

    # A shared durability failure must suppress *both* paths.
    lab.b.query("SELECT pg_wal_replay_pause()")
    try:
        wait_for(
            lambda: lab.b.query("SELECT pg_get_wal_replay_pause_state()") == "paused",
            "pause",
        )
        tokens, peak_sessions, waits = stalled_writes(lab, active, survivor)
    finally:
        lab.b.query("SELECT pg_wal_replay_resume()")
    wait_for(
        lambda: active.all_routed() and survivor.all_routed(), "replay did not recover"
    )
    before = sessions(survivor.traffic)
    # Every reply was uncertain. Resolve each operation on the original
    # writer after the link heals, without issuing the mutation again.
    assert all(committed(active, token) for token in tokens)
    result = handoff(lab, first, second, owner, neighbor)
    after = sessions(survivor.traffic)
    assert all(after[k] > before[k] for k in LANGUAGES)
    assert all(
        p.poll() is not None
        for p in (active.proxy, active.monitor, *active.backends.values())
    )
    return {
        "service": SCHEMA,
        "monitor_failover": True,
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
