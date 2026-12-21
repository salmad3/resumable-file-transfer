"""Compare three independent servers, then switch writers on one disk root."""

import hashlib
import random
import secrets
import subprocess
from collections import Counter
from contextlib import ExitStack
from itertools import permutations
from pathlib import Path

from support import NEIGHBOR, Server

BUILD = Path(__file__).resolve().parents[1] / "build"
BINARIES = [BUILD / f"{lang}-server" for lang in ("c", "go", "rust")]
MIB = 1 << 20


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def expected(store, command, body):
    """Predict this generator's cases from bytes in memory, with no disk state."""
    op, key, *args = command.split()
    if any(not n.isdecimal() or str(int(n)) != n for n in args):
        return b"ERR BAD\n"
    numbers = list(map(int, args))
    staged, published = store
    if op == "PUT":
        total, offset, count = numbers
        if count != len(body) or offset + count > total or (total and not count):
            return b"ERR BAD\n"
        if key in published:
            return b"ERR EXISTS\n"
        prefix = staged.get(key, b"")
        if offset != len(prefix):
            return b"ERR OFFSET\n"
        if key not in staged and len(staged) + len(published) == 4:
            return b"ERR FULL\n"
        content = prefix + body
        if len(content) < total:
            staged[key] = content
            return f"OK PART {len(content)}\n".encode()
        staged.pop(key, None)
        if hashlib.sha256(content).hexdigest() != key:
            return b"ERR DIGEST\n"
        published[key] = content
        return f"OK DONE {total}\n".encode()
    if op == "GET":
        offset, length = numbers
        if offset > 64 * MIB or length > MIB:
            return b"ERR BAD\n"
        if key not in published:
            return b"ERR MISSING\n"
        data = published[key]
        if offset > len(data):
            return b"ERR OFFSET\n"
        part = data[offset : offset + length]
        return f"OK DATA {len(data)} {len(part)}\n".encode() + part
    if op == "STAT":
        if key in published:
            return f"OK DONE {len(published[key])}\n".encode()
        if key in staged:
            return f"OK PART {len(staged[key])}\n".encode()
    elif op == "ABORT":
        if key in published:
            return b"ERR EXISTS\n"
        if staged.pop(key, None) is not None:
            return b"OK\n"
    else:
        raise AssertionError("unmodeled command")
    return b"ERR MISSING\n"


def random_request(rng, cases):
    data = rng.choice(cases)
    key = hashlib.sha256(data).hexdigest()
    start = rng.choice([0, len(data) // 2, len(data)])
    op = rng.randrange(8)
    if op < 3:
        end = rng.choice([len(data) // 2, len(data)])
        body = data[start:end]
        if op == 0:
            body = bytes(x ^ 1 for x in body)
        return f"PUT {key} {len(data)} {start} {len(body)}", body
    if op == 3:
        return f"ABORT {key}", b""
    if op == 4:
        return f"STAT {key}", b""
    if op < 7:
        return f"GET {key} {start} {rng.choice([1, 257, MIB])}", b""
    invalid = rng.choice(["01", "-0", "+0", "0.0", "18446744073709551616"])
    return f"GET {key} {invalid} 1", b""


def compare_stream():
    rng = random.Random(8532)
    cases = [rng.randbytes(size) for size in (0, 1, 255, 256, 257, 4097, 16397)]
    # Published objects occupy slots permanently. Rotate tenants so the
    # workload can keep making progress even when earlier tenants are full.
    groups = [tuple(secrets.token_hex(32) for _ in range(3)) for _ in range(15)]
    accounts = []
    models = {}
    for i, (alice, bob, neighbor) in enumerate(groups):
        models[alice] = models[bob] = ({}, {})
        models[neighbor] = ({}, {})
        accounts.extend(
            [
                (alice, f"alpha-{i}", "alice"),
                (bob, f"alpha-{i}", "bob"),
                (neighbor, f"beta-{i}", "alice"),
            ]
        )

    count = 0
    resumed_after_restart = 0
    seen = Counter()
    with ExitStack() as stack:
        servers = [
            stack.enter_context(Server(limit=4, accounts=accounts, binary=exe))
            for exe in BINARIES
        ]

        def compare(owner, command, body=b""):
            nonlocal count
            count += 1
            prediction = expected(models[owner], command, body)
            replies = [server.request(command, body, owner) for server in servers]
            check(
                all(reply == prediction for reply in replies),
                f"trial {count}, model mismatch for {command}",
            )
            outcome = b" ".join(prediction.split(b"\n", 1)[0].split()[:2])
            seen[outcome] += 1
            return prediction

        for group, owners in enumerate(groups, 1):
            alice, bob, _ = owners
            # Keep a distinct upload in flight while other keys compete for slots.
            payload = rng.randbytes(13)
            key = hashlib.sha256(payload).hexdigest()
            part = compare(alice, f"PUT {key} 13 0 7", payload[:7])
            check(part == b"OK PART 7\n", "failed to stage prefix")
            for _ in range(96):
                compare(rng.choice(owners), *random_request(rng, cases))
            restart = group in (5, 10)
            if restart:
                for server in servers:
                    server.restart()
            check(compare(bob, f"STAT {key}") == part, "lost staged prefix")
            check(
                compare(bob, f"PUT {key} 13 7 6", payload[7:]) == b"OK DONE 13\n",
                "failed to resume",
            )
            check(
                compare(alice, f"GET {key} 0 13") == b"OK DATA 13 13\n" + payload,
                "bad readback",
            )
            if restart:
                resumed_after_restart += 1

    check(count == 1500, "comparison length changed")
    check(resumed_after_restart == 2, "partial restart coverage changed")
    check(seen[b"OK DONE"] > len(groups), "no random uploads completed")
    check(b"ERR FULL" in seen, "quota rejection missing")
    check(b"ERR DIGEST" in seen, "digest rejection missing")
    check(b"ERR EXISTS" in seen, "published object conflict missing")
    check(b"ERR OFFSET" in seen, "stale offset rejection missing")
    print(
        f"{count:,} responses matched the byte model across C, Go and Rust, including two restarts"
    )

    print(", ".join(f"{k.decode()} {v}" for k, v in sorted(seen.items())))


def switch_writers():
    payload = bytes(range(256)) + b"\x00"
    key = hashlib.sha256(payload).hexdigest()
    for first, second, third in permutations(BINARIES):
        with Server(binary=first, limit=1) as s:
            check(
                s.request(f"PUT {key} 257 0 256", payload[:256]) == b"OK PART 256\n",
                "prefix",
            )
            cmd = [second, "0", s.manifest, s.root, "1"]
            rival = subprocess.run(cmd, timeout=4, capture_output=True, check=False)
            check(
                rival.returncode > 0 and b"READY" not in rival.stdout,
                "root lock not shared",
            )
            s.stop(crash=True)
            s.binary = second
            s.start()
            check(s.request(f"STAT {key}") == b"OK PART 256\n", "restart offset")
            check(
                s.request(f"PUT {key} 257 256 1", payload[256:]) == b"OK DONE 257\n",
                "suffix",
            )
            s.stop(crash=True)
            s.binary = third
            s.start()
            check(
                s.request(f"GET {key} 0 512") == b"OK DATA 257 257\n" + payload,
                "readback",
            )
            check(
                s.request(f"STAT {key}", token=NEIGHBOR) == b"ERR MISSING\n",
                "tenant isolation",
            )
        print(
            " -> ".join(b.name for b in (first, second, third)),
            "preserved all 257 bytes",
        )


def at_limit():
    # Keep the reference payload independent of the server's buffer boundaries.
    def chunk(index):
        return bytes([index]) * MIB

    h = hashlib.sha256()
    for i in range(64):
        h.update(chunk(i))
    key = h.hexdigest()
    for binary in BINARIES:
        with Server(binary=binary) as s:
            for i in range(64):
                expected = (
                    f"OK {'DONE' if i == 63 else 'PART'} {(i + 1) * MIB}\n".encode()
                )
                check(
                    s.request(f"PUT {key} {64 * MIB} {i * MIB} {MIB}", chunk(i))
                    == expected,
                    "append",
                )
            for i in reversed(range(64)):
                header = f"OK DATA {64 * MIB} {MIB}\n".encode()
                check(
                    s.request(f"GET {key} {i * MIB} {MIB}") == header + chunk(i),
                    "readback",
                )
            print(binary.name, "verified 64 MiB at the object limit")


if __name__ == "__main__":
    compare_stream()
    switch_writers()
    at_limit()
