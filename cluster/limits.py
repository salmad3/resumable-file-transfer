"""Exercise the final tenant slot and a maximum-size object through live adapters."""

import hashlib
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from itertools import cycle
from threading import Barrier

from scenario import key
from stack import LANGUAGES, LIMIT
from support import NEIGHBOR

PAGE = 64 << 10
CHUNK = 1 << 20
TOTAL = 64 << 20


def chunks():
    # Distinct binary data detects page swaps. Split the first page one byte
    # before its end, forcing each subsequent full append to touch 17 pages.
    offset = 0
    while offset < TOTAL:
        size = PAGE - 1 if not offset else min(CHUNK, TOTAL - offset)
        yield offset, hashlib.shake_256(str(offset).encode()).digest(size)
        offset += size


def check_object(call):
    expected = hashlib.sha256()
    for _, data in chunks():
        expected.update(data)
    name = expected.hexdigest()
    writers = cycle(LANGUAGES)
    for offset, data in chunks():
        end = offset + len(data)
        reply = call(
            "proxy" if end == TOTAL else next(writers),
            f"PUT {name} {TOTAL} {offset} {len(data)}",
            data,
        )
        phase = "DONE" if end == TOTAL else "PART"
        assert reply == f"OK {phase} {end}\n".encode(), f"append at {offset}"

    # Read with different boundaries so page assembly cannot depend on the
    # original append sizes. The last read must be clipped at EOF.
    readers = cycle(reversed(LANGUAGES))
    actual = hashlib.sha256()
    offset = 0
    while offset < TOTAL:
        want = PAGE + 1 if not offset else CHUNK
        size = min(want, TOTAL - offset)
        reply = call(next(readers), f"GET {name} {offset} {want}")
        header, _, data = reply.partition(b"\n")
        assert header == f"OK DATA {TOTAL} {size}".encode() and len(data) == size
        actual.update(data)
        offset += size
    assert actual.hexdigest() == name, "64 MiB readback digest mismatch"
    assert call("c", f"GET {name} {TOTAL} 1") == f"OK DATA {TOTAL} 0\n".encode()
    assert call("go", f"ABORT {name}") == b"ERR EXISTS\n"


def check_limits(app):
    call = partial(app.request, token=NEIGHBOR)
    reserved = [key(f"partial-{i}".encode()) for i in range(LIMIT - 1)]
    for lang, name in zip(cycle(LANGUAGES), reserved):
        assert call(lang, f"PUT {name} 2 0 1", b"x") == b"OK PART 1\n"

    gate = Barrier(len(LANGUAGES), timeout=5)

    def compete(lang):
        name = key(lang.encode())
        gate.wait()
        return name, call(lang, f"PUT {name} 2 0 1", b"x")

    with ThreadPoolExecutor(len(LANGUAGES)) as pool:
        replies = list(pool.map(compete, LANGUAGES))
    winners = [name for name, reply in replies if reply == b"OK PART 1\n"]
    assert len(winners) == 1, "exactly one new object should fit"
    for lang, (name, reply) in zip(reversed(LANGUAGES), replies, strict=True):
        if name != winners[0]:
            assert reply == b"ERR FULL\n"
            assert call(lang, f"STAT {name}") == b"ERR MISSING\n"
    # Reuse the released slot. Later chunks must not consume more slots.
    assert call("proxy", f"ABORT {winners[0]}") == b"OK\n"
    check_object(call)
    for lang, name in zip(cycle(reversed(LANGUAGES)), reserved):
        assert call(lang, f"ABORT {name}") == b"OK\n"
