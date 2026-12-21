"""Time checked requests on loopback, then release a separate burst of readers."""

import argparse
import json
import math
import os
import platform
import resource
import secrets
import socket
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from support import SERVER, Server
from workload import publish, read, verify


def distribution(samples):
    samples.sort()
    return {
        label: round(samples[math.ceil(len(samples) * q) - 1], 3)
        for label, q in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99), ("max", 1))
    }


def trial(server, accounts, workers, rounds):
    def visit(job):
        i, stage = job
        token = accounts[i][0]
        durations = []

        def send(command, body=b""):
            started = perf_counter()
            response = server.request(command, body, token)
            durations.append((perf_counter() - started) * 1000)
            return response

        if stage == "publish":
            state = publish(i, send)
        else:
            state = states[i]
            verify(i, len(accounts), state, rounds, send)
        return state, durations

    states = []
    result = {}
    with ThreadPoolExecutor(workers) as pool:
        # The barrier ensures every tenant has data before isolation checks.
        for stage in ("publish", "verify"):
            start = perf_counter()
            times = []
            jobs = ((i, stage) for i in range(len(accounts)))
            for state, group in pool.map(visit, jobs):
                if stage == "publish":
                    states.append(state)
                times.extend(group)
            elapsed = perf_counter() - start
            result[stage] = {
                "requests": len(times),
                "seconds": round(elapsed, 6),
                "latency_ms": distribution(times),
            }
    result["requests"] = sum(row["requests"] for row in result.values())
    result["seconds"] = round(
        result["publish"]["seconds"] + result["verify"]["seconds"], 6
    )
    result["requests_per_second"] = round(result["requests"] / result["seconds"], 1)
    return result


def burst(server, accounts, count):
    """Hold one unfinished header per tenant. Count explicit overload separately."""
    if not count:
        return None
    with ExitStack() as stack:
        prepared = []
        start = perf_counter()
        for i in range(count):
            token = accounts[i][0]
            conn = stack.enter_context(
                socket.create_connection(("127.0.0.1", server.port), 3)
            )
            command, valid = read(i)
            conn.sendall(f"{token} {command}".encode("ascii"))
            prepared.append((conn, command, valid, token))
        probe = perf_counter()
        command, valid = read(count)
        if not valid(server.request(command, token=accounts[count][0])):
            raise AssertionError("independent tenant failed during header pressure")
        probe_ms = (perf_counter() - probe) * 1000
        if perf_counter() - start > 3:
            raise TimeoutError("burst setup took over 3s, reduce --headers")
        released = perf_counter()
        for conn, *_ in prepared:
            conn.sendall(b"\n")
        release_ms = (perf_counter() - released) * 1000
        retry = []
        for conn, command, valid, token in prepared:
            data = bytearray()
            while part := conn.recv(8192):
                data.extend(part)
                if len(data) > 8192:
                    raise AssertionError("oversized burst response")
            if data == b"ERR BUSY\n":
                retry.append((command, valid, token))
            elif not valid(bytes(data)):
                raise AssertionError("invalid response to burst")
        completed_ms = (perf_counter() - released) * 1000
        # Only explicitly rejected, read-only operations are safe to replay here.
        for command, valid, token in retry:
            if not valid(server.request(command, token=token)):
                raise AssertionError("burst retry failed")
        return {
            "first_pass": count - len(retry),
            "busy_then_recovered": len(retry),
            "release_ms": round(release_ms, 3),
            "first_wave_ms": round(completed_ms, 3),
            "probe_ms": round(probe_ms, 3),
        }


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--tenants", type=int, default=2000)
    args.add_argument("--workers", type=int, default=32)
    args.add_argument("--headers", type=int, default=1000)
    args.add_argument("--rounds", type=int, default=2)
    opt = args.parse_args()
    if not (
        2 <= opt.tenants <= 50000
        and 1 <= opt.workers <= 128
        and 0 <= opt.headers <= min(2000, opt.tenants - 1)
        and 1 <= opt.rounds <= 1000
    ):
        args.error(
            "tenants 2..50000, workers 1..128, headers 0..min(2000, tenants-1), rounds 1..1000"
        )
    soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    queue = 32 if soft < 512 else (128 if soft < 4096 else 1024)
    if soft < 256 or soft - 160 - queue <= max(opt.headers, opt.workers):
        args.error(
            "insufficient descriptors for this trial, reduce --headers or --workers"
        )
    accounts = [(secrets.token_hex(32), f"t{i}", "sender") for i in range(opt.tenants)]
    with Server(limit=1, accounts=accounts) as server:
        result = trial(server, accounts, opt.workers, opt.rounds)
        result["rss_after_workload_kib"] = int(
            subprocess.check_output(["ps", "-o", "rss=", "-p", str(server.proc.pid)])
        )
        result["burst"] = burst(server, accounts, opt.headers)
    result.update(
        vars(opt),
        binary=SERVER.name,
        system=platform.system(),
        architecture=platform.machine(),
        logical_cpus=os.cpu_count(),
    )
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
