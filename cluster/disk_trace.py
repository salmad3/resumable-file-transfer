"""Sample the writer and standby disks through independent guest sessions."""

import json
import re
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from threading import Barrier, Event

from fence import _position
from observations import fixed_writer_sampler, read_sample, record, unique
from stack import stop

# Linux exports whole-disk counters in /sys/block/<disk>/stat. Use shell
# builtins to avoid starting new processes at every observation.
FIELDS = {
    "writes": 4,
    "sectors_written": 6,
    "write_ms": 7,
    "flushes": 15,
    "flush_ms": 16,
}


def command(snapshot):
    devices = [snapshot[name]["disk"] for name in ("root", "wal")]
    if len(set(devices)) != 2 or any(
        not re.fullmatch(r"/dev/vd[a-z]", d) for d in devices
    ):
        raise ValueError("expected separate virtio devices")
    root, wal = (d.removeprefix("/dev/") for d in devices)
    return (
        "set -e; while read -r request; do "
        f"read -r root < /sys/block/{root}/stat; "
        f"read -r wal < /sys/block/{wal}/stat; "
        """printf '%s|%s\\n' "$root" "$wal"; done"""
    )


def decode(line, previous):
    row = {}
    for name, block in zip(("root", "wal"), line.split(b"|"), strict=True):
        fields = block.split()
        if len(fields) < 17 or not all(x.isdigit() for x in fields):
            raise ValueError("invalid block counters")
        row[name] = {key: int(fields[index]) for key, index in FIELDS.items()}
        if any(row[name][key] < previous[name][key] for key in FIELDS):
            raise ValueError("disk counters regressed")
    return row


def reader(stack, node, initial):
    node.check_identity()
    args = [*node.guest.ssh(), command(initial)]
    session = stack.enter_context(ExitStack())
    previous = initial
    process = None

    def sample():
        nonlocal process, previous
        node.check_identity()
        if process is None:
            process = session.enter_context(
                subprocess.Popen(
                    args,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                )
            )
            session.callback(stop, process)
        try:
            process.stdin.write(b"sample\n")
            process.stdin.flush()
            previous = decode(read_sample(process.stdout, 2.5), previous)
        except Exception:
            # The failed tick counts. A fresh connection on the next tick
            # prevents a delayed reply being mistaken for a new sample.
            process = None
            session.close()
            raise
        return previous

    return sample


# The standby can be ahead of the last status message on the writer.
# Observe its own progress separately, without comparing guest wall clocks.
RECEIVER = """
SELECT coalesce((SELECT json_build_object(
    'status', r.status,
    'written', r.written_lsn,
    'flushed', r.flushed_lsn,
    'replayed', pg_last_wal_replay_lsn(),
    'receiver_wait', a.wait_event,
    'startup_wait', (SELECT wait_event FROM pg_stat_activity WHERE backend_type='startup')
) FROM pg_stat_wal_receiver r JOIN pg_stat_activity a USING (pid)), json_build_object('status','absent'));
"""


def standby_reader(stack, standby):
    execute = stack.enter_context(fixed_writer_sampler(standby, guest=True))
    previous = None

    def sample():
        nonlocal previous
        row = json.loads(execute(RECEIVER), object_pairs_hook=unique)
        if row["status"] != "streaming":
            raise ValueError("standby is not streaming")
        # Each function has its own read instant. Never infer a broken
        # ordering from these three positions within the same row.
        current = tuple(_position(row[k]) for k in ("written", "flushed", "replayed"))
        if previous and any(a < b for a, b in zip(current, previous, strict=True)):
            raise ValueError("standby position regressed")
        previous = current
        return row

    return sample


@contextmanager
def trace_disks(folder, nodes, before):
    """Bracket setup, scheduling and drain. Each sample uses host time."""
    summary = {}
    done = Event()
    with ExitStack() as stack:
        readers = {n.name: reader(stack, n, before[n.name]) for n in nodes}
        readers["receiver"] = standby_reader(stack, nodes[1])
        pool = stack.enter_context(ThreadPoolExecutor(len(readers)))
        baseline = Barrier(len(readers) + 1, timeout=5)
        tasks = {
            name: pool.submit(
                record, folder / f"disk-{name}.jsonl", read, done, baseline=baseline
            )
            for name, read in readers.items()
        }
        failure = None
        try:
            baseline.wait()
            yield summary
        except BaseException as exc:
            # Preserve the original failure while all recorders drain.
            failure = exc
        finally:
            done.set()

        for name, task in tasks.items():
            try:
                summary[name] = task.result()
            except BaseException as exc:
                if failure is None:
                    failure = exc
        if failure is not None:
            raise failure


def complete_disks(summary, seconds):
    return summary.keys() == {"b", "c", "receiver"} and all(
        row["errors"] == 0
        and row["samples"] >= seconds - 1
        and 0 <= row["max_gap_s"] <= 2.5
        for row in summary.values()
    )
