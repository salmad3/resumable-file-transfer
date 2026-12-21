"""One armed writer change in a closed, single-controller VM lab.

The provider owns the hypervisor, the private network and all three guests.
It must bound each operation, keep the old guest powered off and have
exclusive authority to promote. Routing happens only after watch returns.
"""

import fcntl
import json
import math
import os
import re
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Protocol


class Refused(RuntimeError):
    """Keep ingress closed. A recorded action might already have happened."""


def _require(condition, reason):
    if not condition:
        raise Refused(reason)


def _position(lsn):
    _require(
        isinstance(lsn, str)
        and re.fullmatch(r"[a-fA-F0-9]{1,8}/[a-fA-F0-9]{1,8}", lsn),
        "invalid WAL position",
    )
    high, low = lsn.split("/")
    return (int(high, 16) << 32) | int(low, 16)


@dataclass(frozen=True)
class Plan:
    writer: str
    candidate: str
    witness: str
    system_id: str
    timeline: int
    barrier_lsn: str

    def __post_init__(self):
        nodes = (self.writer, self.candidate, self.witness)
        _require(
            all(
                isinstance(v, str) and v.isprintable() and v.strip() == v and v
                for v in nodes
            )
            and len(set(nodes)) == 3,
            "require three distinct immutable guest IDs",
        )
        _require(
            isinstance(self.system_id, str)
            and re.fullmatch(r"[1-9][0-9]{0,19}", self.system_id)
            and int(self.system_id) < 2**64,
            "invalid PostgreSQL system identifier",
        )
        _require(
            type(self.timeline) is int and 0 < self.timeline < 2**32 - 1,
            "invalid timeline",
        )
        _require(_position(self.barrier_lsn) > 0, "missing acknowledged WAL barrier")


@dataclass(frozen=True)
class Replica:
    vm_id: str
    system_id: str
    timeline: int
    in_recovery: bool
    replay_lsn: str
    upstream: str | None
    streaming: bool
    receiver_transition: bool = False


class Provider(Protocol):
    """Implementations must use fresh, identity-bound observations with timeouts."""

    def authorize(self, plan: Plan, directory: Path) -> bool:
        """Check the current plan and the one trusted claim directory."""
        ...

    def writer_healthy(self) -> bool:
        """Return False only for a completed no-response probe from C.

        A timeout or other failure on the management path must raise.
        """
        ...

    def replica(self, vm_id: str) -> Replica:
        """Read B or C using its independent management path."""
        ...

    def fence(self, vm_id: str) -> None:
        """Revoke A's ability to run, including automatic restarts."""
        ...

    def off(self, vm_id: str) -> bool:
        """Confirm power-off against the exact original guest identity."""
        ...

    def promote(self, vm_id: str) -> None:
        """Issue one promotion to B. Raise on ambiguous completion."""
        ...

    def ready(self, plan: Plan) -> bool:
        """Confirm B writable on a new timeline and C synchronous on B."""
        ...


def _sync(fd):
    os.fsync(fd)
    if hasattr(fcntl, "F_FULLFSYNC"):
        fcntl.fcntl(fd, fcntl.F_FULLFSYNC)


class _Journal:
    """Keep one durable claim per PostgreSQL system and timeline in this directory."""

    def __init__(self, path, stream, started):
        self.path = path
        self.stream = stream
        self.started = started

    def record(self, event, **data):
        ms = round((time.monotonic() - self.started) * 1000, 2)
        row = {"event": event, "elapsed_ms": ms, **data}
        self.stream.write(json.dumps(row, sort_keys=True) + "\n")
        self.stream.flush()
        _sync(self.stream.fileno())
        return row

    def sync_directory(self):
        fd = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            _sync(fd)
        finally:
            os.close(fd)

    def claim(self, plan):
        # Atomic, no overwrite. Keep this hard link across crashes and restarts,
        # including crashes after the side effect but before its receipt.
        marker = self.path.with_name(f".fence-{plan.system_id}-{plan.timeline}")
        try:
            os.link(self.path, marker)
        except FileExistsError:
            raise Refused("timeline already claimed") from None
        self.sync_directory()


def _replay(node, expected_id, plan):
    _require(
        isinstance(node, Replica)
        and node.vm_id == expected_id
        and node.system_id == plan.system_id
        and type(node.timeline) is int
        and node.timeline == plan.timeline
        and node.in_recovery is True
        and type(node.streaming) is bool
        and type(node.receiver_transition) is bool,
        "unexpected replica identity, timeline or role",
    )
    return _position(node.replay_lsn)


def _run(provider, plan, log, deadline, interval, failures):
    def check_time():
        _require(time.monotonic() < deadline, "decision deadline expired")

    def boolean(fn, *args):
        check_time()
        status = fn(*args)
        check_time()
        _require(type(status) is bool, "ambiguous provider observation")
        return status

    def pause():
        check_time()
        time.sleep(max(0, min(interval, deadline - time.monotonic())))

    barrier = _position(plan.barrier_lsn)
    previous = (0, 0)

    def observe():
        nonlocal previous
        # Sample downstream first so advancing replay cannot make C appear
        # ahead of B merely because of query order.
        check_time()
        c = provider.replica(plan.witness)
        c_lsn = _replay(c, plan.witness, plan)
        check_time()
        b = provider.replica(plan.candidate)
        b_lsn = _replay(b, plan.candidate, plan)
        check_time()
        _require(
            b_lsn >= previous[0] and c_lsn >= previous[1] and b_lsn >= c_lsn,
            "replica WAL regressed or diverged",
        )
        previous = b_lsn, c_lsn
        _require(
            b.upstream in (None, plan.writer) and c.upstream in (None, plan.candidate),
            "replication topology changed",
        )
        if (
            b.receiver_transition
            or c.receiver_transition
            or b.streaming
            or not c.streaming
            or c.upstream != plan.candidate
            or c_lsn < barrier
        ):
            return None
        return {"candidate_lsn": b.replay_lsn, "witness_lsn": c.replay_lsn}

    def authorize():
        _require(
            boolean(provider.authorize, plan, log.path.parent),
            "unarmed plan or untrusted journal directory",
        )

    authorize()
    streak = 0
    while True:
        evidence = None if boolean(provider.writer_healthy) else observe()
        if evidence is None:
            if streak:
                log.record("reset")
            streak = 0
        else:
            streak += 1
            log.record("corroborated", consecutive=streak, **evidence)
            # Do not fence a recovered writer on a delayed last observation.
            if streak == failures:
                if not boolean(provider.writer_healthy):
                    break
                log.record("reset")
                streak = 0
        pause()

    authorize()
    log.claim(plan)
    log.record("fence_requested", vm_id=plan.writer)
    check_time()
    before = time.monotonic()
    _require(provider.fence(plan.writer) is None, "ambiguous fence response")
    _require(boolean(provider.off, plan.writer), "power-off unconfirmed")
    fence_ms = round((time.monotonic() - before) * 1000, 2)
    log.record("fenced", fence_ms=fence_ms)

    evidence = observe()
    _require(evidence is not None, "lost standby agreement after fencing")
    log.record("promotion_requested", vm_id=plan.candidate, **evidence)
    _require(boolean(provider.off, plan.writer), "writer fence lost")
    before = time.monotonic()
    _require(provider.promote(plan.candidate) is None, "ambiguous promotion response")
    log.record("promoted", vm_id=plan.candidate, readiness="pending")
    while not boolean(provider.ready, plan):
        _require(boolean(provider.off, plan.writer), "writer fence lost")
        pause()
    _require(boolean(provider.off, plan.writer), "writer fence lost")
    return log.record(
        "ready",
        decision="promoted",
        failures=streak,
        source_timeline=plan.timeline,
        fence_ms=fence_ms,
        promote_ms=round((time.monotonic() - before) * 1000, 2),
        **evidence,
    )


def watch(
    provider: Provider,
    plan: Plan,
    journal_path: str | Path,
    *,
    timeout: float = 90,
    interval: float = 1,
    failures: int = 3,
) -> dict:
    """Run once with a fresh journal file in the same trusted state directory.

    A timeout never grants permission to promote. The deadline is checked
    between provider calls. The provider must also bound each call itself.
    """
    _require(isinstance(plan, Plan), "missing promotion plan")
    _require(type(failures) is int and failures >= 2, "need consecutive failures")
    _require(
        all(
            type(t) in (int, float) and math.isfinite(t) and t > 0
            for t in (interval, timeout)
        ),
        "invalid sampling policy",
    )
    path = Path(journal_path)
    start = time.monotonic()
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a", encoding="utf-8") as stream:
            log = _Journal(path, stream, start)
            log.record(
                "armed",
                plan=asdict(plan),
                timeout=timeout,
                interval=interval,
                failures=failures,
            )
            log.sync_directory()
            try:
                return _run(provider, plan, log, start + timeout, interval, failures)
            except Refused as exc:
                log.record("refused", reason=str(exc))
                raise
            except Exception as exc:
                log.record("refused", reason=type(exc).__name__)
                raise Refused("provider or journal failed") from exc
    except OSError as exc:
        raise Refused("cannot persist exclusive decision journal") from exc
