"""Exercise actual network cuts and a fenced promotion on disposable guests."""

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace

for folder in ("bench", "tests"):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / folder))

import fleet  # noqa: E402
import population  # noqa: E402
from disk_trace import complete_disks, trace_disks  # noqa: E402
from edge import proxy  # noqa: E402
from fence import Refused, watch  # noqa: E402
from guest_restore import RESTORED  # noqa: E402
from guest_restore import run as recover  # noqa: E402
from guests import WAL_CACHE, Fabric, Guest, require_space  # noqa: E402
from hosts import Hosts, Node  # noqa: E402
from lab import ENV, wait_for  # noqa: E402
from observations import complete, observe, reverse  # noqa: E402
from paired import Pair  # noqa: E402
from scenario import SCHEMA, Scenario  # noqa: E402
from stack import LANGUAGES, ROOT, Stack, ports, stop  # noqa: E402


def progress(message):
    print(message, file=sys.stderr, flush=True)


class Route:
    """Expose one private writer socket to the local service processes."""

    def __init__(self, base, gateway):
        self.socket = base / "writer" / ".s.PGSQL.5432"
        self.socket.parent.mkdir()
        self.gateway = gateway
        self.proc = None

    def close(self):
        if self.proc is not None:
            stop(self.proc)
            self.proc = None
        self.socket.unlink(missing_ok=True)

    def __call__(self, writer):
        self.close()
        # Preserve the client-to-A link for the initial partition. After
        # promotion the load generator must not be the database gateway.
        gateway = self.gateway if writer.name == "a" else writer
        args = gateway.ssh(
            "-N",
            "-o",
            "ExitOnForwardFailure=yes",
            "-L",
            f"{self.socket}:{writer.ip}:5432",
        )
        self.proc = subprocess.Popen(
            args, stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )

        def listening():
            if self.proc.poll() is not None:
                raise RuntimeError("writer tunnel failed")
            return self.socket.is_socket()

        wait_for(listening, "writer socket")


def refused(hosts, plan, base, name):
    journal = base / (name + ".jsonl")
    try:
        watch(hosts, plan, journal, interval=0.4, timeout=6)
    except Refused as error:
        if str(error) != "decision deadline expired":
            raise
    else:
        raise AssertionError("promoted on a partial fault")
    events = [json.loads(line)["event"] for line in journal.read_text().splitlines()]
    assert events == ["armed", "refused"], events


def mutation(app, state, entry):
    lang, idx = entry
    return app.request(lang, *state.mutation(idx), token=app.writers[idx % 3])


def interrupts(app, state, start):
    entries = list(zip(LANGUAGES, range(start, start + 3), strict=True))
    with ThreadPoolExecutor(3) as pool:
        replies = list(pool.map(lambda entry: mutation(app, state, entry), entries))
    assert replies == [b"ERR IO\n"] * 3, replies
    return entries


def cut_in_flight(app, state, hosts, lan, *, isolate=False):
    """Park all three transactions after admission, before their first mutation."""
    hold = hosts.a.guest.ssh() + [
        f"sudo -n -u postgres env PGHOST={hosts.a.data} psql -XAtqw -v ON_ERROR_STOP=1 -d postgres"
    ]
    with (
        ThreadPoolExecutor(3) as pool,
        subprocess.Popen(
            hold, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True
        ) as lock,
    ):
        try:
            lock.stdin.write(
                f"SET idle_in_transaction_session_timeout='10s'; BEGIN; SELECT pg_advisory_xact_lock(hashtextextended('{SCHEMA}/writer'||n,0)) FROM generate_series(0,2) n;\n"
            )
            lock.stdin.flush()

            def holders(granted, user):
                rows = hosts.a.query(f"""
                    SELECT pid FROM pg_locks l JOIN pg_stat_activity a USING(pid)
                    WHERE l.locktype='advisory' AND l.granted={granted} AND a.usename='{user}'
                """)
                return [int(pid) for pid in rows.splitlines()]

            wait_for(
                lambda: len(holders("true", "postgres")) == 3,
                "failed to park tenant locks",
                4,
            )
            start = 12 if isolate else 0
            entries = list(zip(LANGUAGES, range(start, start + 3), strict=True))
            pending = [pool.submit(mutation, app, state, entry) for entry in entries]
            wait_for(
                lambda: len(set(holders("false", "service"))) == 3,
                "missing pre-cut writes",
                2,
            )
            pids = set(holders("false", "service"))
            assert len(pids) == 3
            ids = ",".join(map(str, sorted(pids)))
            started = time.monotonic()
            lan.partition(("a", "b"), ("b", "a"))
            lock.stdin.write("ROLLBACK;\n")
            lock.stdin.close()
            assert lock.wait(timeout=3) == 0
            wait_for(
                lambda: (
                    int(
                        hosts.a.query(
                            f"SELECT count(*) FROM pg_stat_activity WHERE pid IN ({ids}) AND usename='service' AND wait_event='SyncRep'"
                        )
                    )
                    == 3
                ),
                "no synchronous commit waiters",
                2,
            )
            if isolate:
                # Local commit has begun. Drop the client path as well so
                # the request cannot receive a later reply from this writer.
                lan.partition(
                    *[
                        (x, y)
                        for n in ("b", "c", "client")
                        for x, y in [("a", n), (n, "a")]
                    ]
                )
            assert [task.result() for task in pending] == [b"ERR IO\n"] * 3
            return entries, started
        finally:
            if lock.poll() is None:
                lock.kill()


def disconnected(pair):
    src, dst = pair
    result = src.run(f"rc=0; pg_isready -q -h {dst.ip} -p 5432 -t 1 || rc=$?; echo $rc")
    assert result == "2"


def faults(base, app, state, hosts, vms, lan, route, *, power_loss=False):
    a, b, c, client = vms
    report = {}
    receipts = []

    def arm():
        index = len(receipts) + 9
        lang = LANGUAGES[index % 3]
        ack = mutation(app, state, (lang, index))
        assert ack.startswith(b"OK ")
        receipts.append((lang, index, ack))
        return hosts.plan()

    progress("dropping replication frames")
    plan = arm()
    partial, _ = cut_in_flight(app, state, hosts, lan)
    wait_for(lambda: not hosts.replica(b.id).streaming, "replication stayed connected")
    wait_for(lambda: app.routed([]), "proxy stayed ready without replication")
    assert hosts.writer_healthy()
    refused(hosts, plan, base, "replication")
    assert not a.off() and hosts.writer_healthy()
    report["replication_cut"] = lan.counters()
    assert set(report["replication_cut"]) == {"a->b", "b->a"}
    lan.partition()
    wait_for(app.all_routed, "replication did not recover", 40)
    report["uncertain_writes_found_after_heal"] = sum(
        state.reconcile(lang, app.writers[i], i, None) for lang, i in partial
    )
    assert report["uncertain_writes_found_after_heal"] == 3
    for i, name in enumerate(LANGUAGES):
        state.during_pause(name, i)
    progress("dropping replies to one observer")
    plan = arm()
    lan.partition(("a", "c"))
    assert not hosts.writer_healthy()
    refused(hosts, plan, base, "observer")
    assert not a.off() and hosts.replica(b.id).streaming
    state.check("proxy")
    report["observer_cut"] = lan.counters()
    assert report["observer_cut"].get("a->c", 0) > 0
    lan.partition()
    wait_for(hosts.writer_healthy, "observer path did not heal")
    plan = arm()
    if power_loss:
        progress("stopping the writer guest immediately after a successful write")
        # This receipt comes after the controller's last WAL barrier.
        # Kill the guest before asking either replica about this write.
        assert not a.off() and not lan.counters()
        ack = mutation(app, state, ("c", 15))
        assert ack.startswith(b"OK ")
        started = time.monotonic()
        a.kill()
        assert a.off() and a.proc.returncode == -signal.SIGKILL
        assert not lan.counters()
        receipts.append(("c", 15, ack))
        report["writer_exit_before_decision"] = True
        wait_for(lambda: app.routed([]), "dead writer remained routable")
        assert not hosts.writer_healthy()
    else:
        progress("isolating the live writer")
        inflight, started = cut_in_flight(app, state, hosts, lan, isolate=True)
        assert hosts.a.query("SELECT pg_is_in_recovery()") == "f"
        wait_for(lambda: app.routed([]), "isolated writer remained routable")
        uncertain = interrupts(app, state, 3)
        assert hosts.a.query("SELECT pg_is_in_recovery()") == "f"
        assert not hosts.writer_healthy()
        assert not a.off()

        links = [(x, y) for n in (b, c, client) for x, y in ((a, n), (n, a))]
        with ThreadPoolExecutor(6) as pool:
            list(pool.map(disconnected, links))
        report["isolation"] = lan.counters()
        for peer in ("b", "c", "client"):
            assert report["isolation"].get(f"{peer}->a", 0) > 0
            assert report["isolation"].get(f"a->{peer}", 0) > 0
    report["decision"] = watch(
        hosts, plan, base / "decision.jsonl", interval=0.5, timeout=60
    )
    assert a.off() and hosts.ready(plan)
    report["decision"]["promoted_timeline"] = hosts.promoted_timeline
    route(b)
    wait_for(app.all_routed, "promoted writer failed health checks", 40)
    state.check("proxy")
    report["cut_to_verified_read_ms"] = round((time.monotonic() - started) * 1000, 2)
    for lang in LANGUAGES:
        state.check(lang)
    if not power_loss:
        report["uncertain_writes_found_after_isolation"] = sum(
            state.reconcile(lang, app.writers[i % 3], i, None) for lang, i in uncertain
        )
        assert report["uncertain_writes_found_after_isolation"] == 0
        report["inflight_writes_lost_with_writer"] = sum(
            not state.reconcile(lang, app.writers[i % 3], i, None)
            for lang, i in inflight
        )
        assert report["inflight_writes_lost_with_writer"] == 3
    for lang, index, ack in receipts:
        assert state.reconcile(lang, app.writers[index % 3], index, ack)
    report["confirmed_before_cut"] = len(receipts)
    state.after_promotion()
    for i, lang in enumerate(LANGUAGES, 6):
        ack = mutation(app, state, (lang, i))
        assert ack.startswith(b"OK ")
        assert state.reconcile("proxy", app.writers[i % 3], i, ack)
    report["cut_to_verified_writes_ms"] = round((time.monotonic() - started) * 1000, 2)
    assert hosts.ready(plan) and a.off()
    # The fourth guest still holds the load generator. Demonstrate that
    # losing its data network no longer cuts the new writer off from the apps.
    lan.partition(("client", "b"), ("b", "client"))
    try:
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(disconnected, ((b, client), (client, b))))
        report["gateway_cut"] = lan.counters()
        for direction in ("client->b", "b->client"):
            assert report["gateway_cut"].get(direction, 0) > 0
        state.check("proxy")
        assert app.all_routed() and a.off()
    finally:
        lan.partition()
    report["events"] = [
        json.loads(line)["event"]
        for line in (base / "decision.jsonl").read_text().splitlines()
    ]
    suffix = ["corroborated"] * report["decision"]["failures"] + [
        "fence_requested",
        "fenced",
        "promotion_requested",
        "promoted",
        "ready",
    ]
    assert report["events"][-len(suffix) :] == suffix
    marker = base / f".fence-{plan.system_id}-{plan.timeline}"
    assert marker.samefile(base / "decision.jsonl")
    return report


def workload(options, guest, app, private, writer, disks):
    progress("starting the TLS workload from a fourth guest")
    base = app.lab.base
    with ExitStack() as resources:
        ingress = resources.enter_context(proxy(base, app.stream, unix=True))
        guest.run("mkdir -m 700 bench")
        for file in ["fleet", "fleet_profile", "sustain", "traffic", "workload"]:
            script = ROOT / "bench" / (file + ".py")
            guest.run(f"cat > bench/{file}.py", script.read_text())
        guest.run(
            "umask 077; cat > accounts", (private / "accounts").read_text(), timeout=30
        )
        guest.run("cat > server.crt", (base / "server.crt").read_text())
        resources.enter_context(reverse(guest, 9443, ingress))
        resources.enter_context(reverse(guest, 9111, f"127.0.0.1:{app.traffic}"))

        def timed(step):
            if not disks:
                return measure(step, guest, writer, app)
            nodes, before = disks
            with trace_disks(step.evidence, nodes, before) as trace:
                report, window = measure(step, guest, writer, app)
            report["disk_samples"] = trace
            if not complete_disks(trace, step.seconds):
                report["passed"] = False
            return report, window

        if options.screen:
            return options.pair.screen(options, timed)
        if options.pair:
            return options.pair.concurrent(options, timed)
        report, _ = timed(options)
        return report


def measure(options, guest, writer, app):
    command = (
        f"timeout -k 5 {options.seconds + 60} python3 -B bench/fleet.py run "
        "--host 127.0.0.1 --port 9443 --ca-file server.crt --accounts accounts "
        f"--proxy-metrics 9111 --rate {options.rate} --seconds {options.seconds} --workers {options.workers}"
    )
    if options.isolate_dispatch:
        command += " --isolate-dispatch"
    folder = options.evidence
    with ExitStack() as resources:
        log = None
        if folder:
            log = resources.enter_context((folder / "client.log").open("x"))
            command += " --checkpoint-stderr"
        with observe(folder, writer, app, storage="guest") as samples:
            start = time.monotonic()
            result = subprocess.run(
                [*guest.ssh(), command],
                check=False,
                text=True,
                stdout=subprocess.PIPE,
                stderr=log,
                timeout=options.seconds + 90,
            )
            end = time.monotonic()
            if folder and result.stdout:
                # The client can finish even when the final scrape fails.
                with (folder / "client.json").open("x") as output:
                    output.write(result.stdout)
        if not result.stdout:
            result.check_returncode()
        report = json.loads(result.stdout)
        if samples:
            report["observations"] = samples
        report["observations_verified"] = bool(folder) and complete(
            samples, options.seconds
        )
        if (
            result.returncode
            or (
                options.isolate_dispatch
                and not isolated(report, options.workers, bool(folder))
            )
            or not report["metrics_verified"]
            or report.get("timed_replies") != report["commands"]
            or (folder and not report["observations_verified"])
        ):
            report["passed"] = False
        return report, (start, end)


def isolated(report, workers, recording):
    return report.get("dispatch_affinity") == {
        "scheduler": [2],
        "workers": [0, 1],
        "worker_count": workers,
        "checkpoint_writer": [0, 1] if recording else None,
    }


def storage_snapshot(node, separate):
    node.check_identity()
    settings = node.check_storage()
    stats = node.guest.storage_stats()
    if separate != (stats["wal"] is not None) or separate != bool(node.wal_directory()):
        raise RuntimeError("unexpected WAL mount")
    if separate and stats["root"]["disk"] == stats["wal"]["disk"]:
        raise RuntimeError("log and data share one virtual device")
    if separate:
        settings["wal_free_mib"] = (
            int(node.run("df -Pk /mnt/drill-wal | awk 'END {print $4}'")) // 1024
        )
    return {**settings, **stats}


def storage_deltas(before, after, *, require_activity=True):
    # Device counts bracket the entire workload, including client setup
    # and the drain barrier. They cover all I/O on each virtual disk.
    result = {}
    for name in ("root", "wal"):
        a, b = before[name], after[name]
        if a is None and b is None:
            continue
        if (
            not a
            or not b
            or any(a[k] != b[k] for k in ("mount", "device", "disk", "fstype"))
        ):
            raise RuntimeError("guest disk changed during the workload")
        counts = {
            k: b[k] - a[k]
            for k in ("writes", "sectors_written", "write_ms", "flushes", "flush_ms")
        }
        if min(counts.values()) < 0:
            raise RuntimeError("guest disk counters regressed")
        if (
            name == "wal"
            and require_activity
            and not all(counts[k] for k in ("flushes", "writes", "sectors_written"))
        ):
            raise RuntimeError("missing dedicated WAL writes or flushes")
        result[name] = counts
    return result


def available_mib(guests):
    return {
        guest.name: int(guest.run("df -Pk /var/lib/postgresql | awk 'END {print $4}'"))
        // 1024
        for guest in guests
    }


def exercise(options, base, cleanup):
    per_lab = 22 if options.separate_wal else 16
    require_space(base, per_lab * (2 if options.pair else 1))
    if options.pair:
        # Both controllers check the shared volume before either boots.
        options.pair.meet("storage")
    lan = Fabric()
    cleanup.callback(lan.close)
    vms = [
        Guest(base, n, i, p)
        for i, (n, p) in enumerate(
            zip(("a", "b", "c", "client"), ports(4), strict=True), 11
        )
    ]
    progress("booting isolated guests")
    for guest in vms:
        cleanup.callback(guest.kill)
        guest.boot(options, lan)
    lan.start()
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(Guest.wait, vms))
    assert len({guest.boot_id for guest in vms}) == 4
    a, b, c, client = vms
    initial = available_mib(vms)
    if min(initial.values()) < 8192:
        raise RuntimeError("need 8 GiB available on each guest volume")
    hosts = Hosts(a, b, c)
    progress("seeding the replicas")
    hosts.setup()
    route = Route(base, client)
    cleanup.callback(route.close)
    route(a)
    lab = SimpleNamespace(
        base=base,
        a=hosts.a,
        env=dict(
            ENV,
            PGHOST=str(route.socket.parent),
            PGUSER="service",
            PGDATABASE="postgres",
            PGPORT="5432",
            PGPASSWORD=hosts.password,
            DB_SESSIONS="8" if not options.reference else "32",
        ),
    )
    app = Stack(lab, cleanup)
    private = base / "fleet"
    fleet.provision(private, options.tenants)
    rows = (private / "manifest").read_bytes().splitlines(keepends=True)
    assert len(rows) == options.tenants + 1 and rows[-1].endswith(b" probe observer\n")
    with app.manifest.open("ab") as manifest:
        manifest.writelines(rows[:-1])
    for name in LANGUAGES:
        app.start_node(name)
    app.start_routing(local_stream=not options.reference)
    state = Scenario(app)
    state.prepare()
    report = {
        "guests": len(vms),
        "guest_memory_mib": a.memory,
        "client_vcpus": client.cpus,
        "replication_mtu": a.data_mtu,
        "guest_disk": "apfs-raw" if options.image.suffix == ".raw" else "qcow2",
        "ssh_cipher": "auto" if options.reference else "aes256-gcm@openssh.com",
        "wal_buffers": hosts.a.query("SHOW wal_buffers"),
        "wal_segment_size": hosts.a.query("SHOW wal_segment_size"),
        "wal_init_zero": hosts.b.query("SHOW wal_init_zero"),
        "wal_recycle": hosts.b.query("SHOW wal_recycle"),
        "wal_receiver_status_interval": hosts.b.query(
            "SHOW wal_receiver_status_interval"
        ),
        "commit_delay_us": int(
            hosts.a.query("SELECT setting FROM pg_settings WHERE name='commit_delay'")
        ),
        "commit_siblings": int(hosts.a.query("SHOW commit_siblings")),
        "dirty_bytes": int(a.run("cat /proc/sys/vm/dirty_bytes")),
        "dirty_background_bytes": int(a.run("cat /proc/sys/vm/dirty_background_bytes")),
        "routing": {
            "ingress": "ssh-to-unix",
            "handoff": "tcp" if options.reference else "unix",
            "proxy_threads": "auto" if options.reference else 1,
            "db_sessions_per_server": int(lab.env["DB_SESSIONS"]),
        },
        "initial_free_mib": initial,
        "postgres": hosts.a.query("SHOW server_version"),
        "faults": faults(
            base, app, state, hosts, vms, lan, route, power_loss=options.power_loss
        ),
    }
    roster = population.prepare(app, private / "accounts")
    report["separate_wal"] = options.separate_wal
    report["no_ext4_batching"] = options.no_ext4_batching
    if options.separate_wal:
        report["wal_cache"] = WAL_CACHE
    report["isolate_dispatch"] = options.isolate_dispatch
    nodes = (hosts.b, hosts.c)
    before = {node.name: storage_snapshot(node, options.separate_wal) for node in nodes}
    trace = options.separate_wal and options.evidence and not options.screen
    report["workload"] = workload(
        options, client, app, private, hosts.b, (nodes, before) if trace else None
    )
    report["disks"] = {}
    for node in nodes:
        start = before[node.name]
        end = storage_snapshot(node, options.separate_wal)
        report["disks"][node.name] = {
            "before": start,
            "after": end,
            "delta": storage_deltas(
                start, end, require_activity=report["workload"]["passed"]
            ),
        }
    lan.counters()
    if options.screen or not report["workload"]["passed"]:
        return report
    if options.separate_wal:
        require_space(base, 16)
    report["population"] = population.inventory(hosts.b, report["workload"], roster)
    assert a.off() and app.all_routed()
    progress("recovering from the backup on the client guest")
    report["restore"] = recover(hosts, app, route, client, report["workload"], roster)
    assert a.off() and app.all_routed()
    if SCHEMA == "directory":
        token = (private / "accounts").read_text().splitlines()[0]
        assert app.request("proxy", "LOOKUP resident", token=token) == b"ERR MISSING\n"
    report["population"].update(
        population.after_restore(Node(b, "b", RESTORED), report["workload"])
    )
    report["final_free_mib"] = available_mib([b, c, client])
    lan.counters()
    return report


def pair_scenario(options):
    fault = "power-loss" if options.power_loss else "partition"
    config = "reference" if options.reference else "tuned"
    disk = "raw" if options.image.suffix == ".raw" else "qcow2"
    mode = "screen" if options.screen else "sustained"
    log = f"split-sparse-{WAL_CACHE}" if options.separate_wal else "shared"
    if options.no_ext4_batching:
        log += "-immediate"
    cpu = "pinned" if options.isolate_dispatch else "shared"
    return f"guest-{fault}-{config}-{disk}-{mode}-{log}-{cpu}-delay{options.commit_delay_us}"


def main():
    if not __debug__:
        raise RuntimeError("assertions required")
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", type=Path, required=True)
    parser.add_argument("--firmware", type=Path, required=True)
    parser.add_argument("--tenants", type=int, default=40)
    parser.add_argument("--rate", type=int, default=8)
    parser.add_argument("--seconds", type=int, default=6)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument(
        "--evidence", type=Path, help="new directory for client and server observations"
    )
    parser.add_argument(
        "--pair",
        type=Path,
        help="fresh private directory shared with the other service",
    )
    parser.add_argument(
        "--screen", action="store_true", help="paired rate comparison without backup"
    )
    parser.add_argument(
        "--power-loss",
        action="store_true",
        help="kill the writer guest after an acknowledgment instead of isolating it",
    )
    parser.add_argument(
        "--reference",
        action="store_true",
        help="restore the earlier memory, WAL, SSH, proxy and database pool settings",
    )
    parser.add_argument(
        "--separate-wal",
        action="store_true",
        help="give each streaming replica a separate virtual disk for WAL",
    )
    parser.add_argument(
        "--isolate-dispatch",
        action="store_true",
        help="pin the guest scheduler and its workers to different virtual CPUs",
    )
    parser.add_argument(
        "--commit-delay-us",
        type=int,
        help="guest PostgreSQL group commit delay in microseconds (default 4000)",
    )
    parser.add_argument(
        "--no-ext4-batching",
        action="store_true",
        help="disable the ext4 batching delay only on separate log disks",
    )
    options = parser.parse_args()
    if options.no_ext4_batching and not options.separate_wal:
        parser.error("use --no-ext4-batching with --separate-wal")
    if options.commit_delay_us is None:
        options.commit_delay_us = 0 if options.reference else 4000
    elif options.reference or not 0 <= options.commit_delay_us <= 100000:
        parser.error("use --commit-delay-us between 0 and 100000 without --reference")
    if options.separate_wal and (options.reference or options.image.suffix != ".raw"):
        parser.error("use --separate-wal with a raw template and without --reference")
    if options.screen and (
        not options.pair or options.tenants != 50 or options.seconds != 10
    ):
        parser.error("use --screen with --pair, --tenants 50 and --seconds 10")
    if options.pair and options.seconds < 10:
        parser.error("use at least 10 seconds for paired trials")
    if options.pair and options.evidence:
        parser.error("--pair already collects evidence")
    if not (
        2 <= options.tenants <= 65000
        and 1 <= options.seconds <= 1800
        and 1 <= options.rate <= 500
        and 1 <= options.workers <= 64
        and options.tenants
        <= options.rate * options.seconds
        <= min(options.tenants * (fleet.profile.MAX_PER_TENANT or 250000), 250000)
    ):
        parser.error("invalid workload or tenant coverage")
    if (
        SCHEMA == "transfer"
        and sum(
            fleet.profile.size(i, options.tenants)
            for i in range(options.rate * options.seconds)
        )
        > 2**30
    ):
        parser.error("use at most 1 GiB of scheduled payload on these guest disks")
    if options.pair:
        if (
            options.pair.stat().st_mode & 0o077
            or options.pair.stat().st_uid != os.getuid()
        ):
            parser.error("use a private pair directory owned by the current user")
        options.pair = Pair(options.pair, SCHEMA, scenario=pair_scenario(options))
        options.evidence = options.pair.local
    elif options.evidence:
        options.evidence.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp, ExitStack() as cleanup:
        try:
            report = exercise(options, Path(tmp), cleanup)
            if options.pair:
                options.pair.finish(report)
        except BaseException:
            if options.pair:
                (options.pair.local / "failed").touch()
            for journal in sorted(Path(tmp).glob("*.jsonl")):
                progress(journal.name)
                progress(journal.read_text())
            raise
    if options.evidence:
        with (options.evidence / "result.json").open("x") as output:
            json.dump(report, output, sort_keys=True)
    print(json.dumps(report, sort_keys=True))
    return int(
        not report["workload"]["passed"] or not report.get("pair_completed", True)
    )


if __name__ == "__main__":
    sys.exit(main())
