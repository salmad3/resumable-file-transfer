"""Coordinate two disposable guest labs on one trusted host."""

import json
import math
import secrets
from copy import copy
from time import monotonic, sleep


class PeerUnavailable(RuntimeError):
    """The other controller failed or stopped responding."""


def overlap(a, b):
    # Both controllers use the Mac's monotonic clock. Within each SSH
    # envelope, the guest scheduler ran for duration seconds. Its latest
    # possible start is close - duration, earliest finish open + duration.
    for start, end, duration in (a, b):
        if (
            not all(map(math.isfinite, (start, end, duration)))
            or not 0 < duration <= end - start
        ):
            raise ValueError("invalid client timing envelope")
    return max(0, min(a[0] + a[2], b[0] + b[2]) - max(a[1] - a[2], b[1] - b[2]))


class Pair:
    def __init__(self, folder, service, *, scenario):
        self.scenario = scenario
        self.local = folder / service
        self.peer = folder / ("transfer" if service == "directory" else "directory")
        self.local.mkdir(mode=0o700)
        (self.local / f"scenario.{scenario}").touch(exist_ok=False)

    def meet(self, name, timeout=180):
        # A stale peer marker cannot acknowledge a fresh random challenge.
        # Different drills can schedule identical traffic. Bind every
        # challenge and acknowledgment to the intended fault and topology.
        name = f"{self.scenario}-{name}"
        challenge = secrets.token_hex(16)
        (self.local / f"{name}.{challenge}").touch(exist_ok=False)
        limit = monotonic() + timeout
        replied = False
        while True:
            if (self.peer / "failed").exists() or monotonic() >= limit:
                raise PeerUnavailable(f"peer unavailable at {name}")
            if not replied:
                if any(
                    p.name != f"scenario.{self.scenario}"
                    for p in self.peer.glob("scenario.*")
                ):
                    raise PeerUnavailable("paired scenarios differ")
                markers = list(self.peer.glob(f"{name}.*"))
                if len(markers) > 1:
                    raise RuntimeError("ambiguous peer")
                if markers and not (self.peer / f"scenario.{self.scenario}").is_file():
                    raise PeerUnavailable("missing peer scenario")
                if markers:
                    (self.local / f"ack-{markers[0].name}").touch(exist_ok=False)
                    replied = True
            if replied and (self.peer / f"ack-{name}.{challenge}").is_file():
                return
            sleep(0.05)

    def finish(self, report):
        # Keep the local recovery audit when only the other lab failed.
        # The enclosing trial must still exit unsuccessfully on both sides.
        report["pair_completed"] = False
        if report["workload"]["passed"]:
            try:
                self.meet("complete", timeout=600)
                report["pair_completed"] = True
                return
            except PeerUnavailable as error:
                report["pair_error"] = str(error)
        (self.local / "failed").touch()

    def concurrent(self, options, run):
        name = f"{options.tenants}-{options.seconds}-{options.rate}-{options.workers}"
        self.meet(f"ready-{name}")
        report, (start, end) = run(options)
        # Draining slow workers after the last arrival cannot extend the
        # interval credited to simultaneous scheduling.
        duration = min(report["elapsed_seconds"], options.seconds - 1 / options.rate)
        window = [start, end, duration]
        with (self.local / f"window-{name}").open("x") as f:
            json.dump(window, f, allow_nan=False)
        # Keep restoration traffic out of both timed runs.
        try:
            self.meet(f"drained-{name}", timeout=options.seconds + 120)
        except PeerUnavailable as error:
            # The client and samplers finished. Preserve their measurements
            # even if the peer exited before confirming the drain.
            report["passed"] = False
            report["pair_error"] = str(error)
            return report
        bounds = json.loads((self.peer / f"window-{name}").read_text())
        try:
            seconds = overlap(window, bounds)
        except ValueError:
            # A guest duration inconsistent with the host clock cannot
            # establish concurrency. Keep the measured client outcomes.
            report["passed"] = False
            report["pair_error"] = "invalid client timing envelope"
            return report
        report["overlap_lower_bound_seconds"] = round(seconds, 6)
        if seconds < 0.9 * options.seconds:
            report["passed"] = False
        return report

    def screen(self, options, run):
        results = []
        for rate in (5, 10, 20, 30, 40):
            for mode in ("transfer", "directory", "both"):
                name = f"{rate:02d}-{mode}"
                self.meet(f"start-{name}-{options.workers}")
                if mode in (self.local.name, "both"):
                    step = copy(options)
                    step.evidence = self.local / name
                    step.evidence.mkdir(mode=0o700)
                    step.rate = rate
                    if mode == "both":
                        result = self.concurrent(step, run)
                    else:
                        result, _ = run(step)
                    with (step.evidence / "result.json").open("x") as file:
                        json.dump(result, file)
                    if not result["passed"]:
                        raise RuntimeError(f"incomplete workload at {name}")
                    results.append(name)
                self.meet("end-" + name)
        return {"passed": True, "screen": results}
