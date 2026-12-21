"""Publish a unique object in two requests and verify the entire download."""

from hashlib import sha256, shake_256
from math import lcm

SCHEMA = "transfer"
MAX_PER_TENANT = 128
UNIT = "verified_bytes"
CHUNK = 1 << 20
MAX_REPLY = CHUNK + 513


def size(index, tenants):
    # The larger uploads resume one byte before a 64 KiB page boundary.
    # The largest also requires two GETs.
    # Rotate after a complete cycle of both schedules. Even if the tenant
    # count is a multiple of 20, each tenant eventually sees every size.
    slot = (index + index // lcm(20, tenants)) % 20
    if slot == 19:
        return CHUNK + 137
    if slot in (4, 9, 14):
        return 128 * 1024 + 37
    return 8192 + 7


def workflow(call, run_id, index, tenants):
    total = size(index, tenants)
    data = shake_256(f"{run_id}/{index}".encode()).digest(total)
    digest = sha256(data).hexdigest()
    split = min(65535, total // 2)
    call("stage", f"PUT {digest} {total} 0 {split}", f"OK PART {split}", data[:split])
    call("unpublished", f"GET {digest} 0 1", "ERR MISSING")
    call("foreign_abort", f"ABORT {digest}", "ERR MISSING", neighbor=True)
    # Resume only at the offset observed through another connection.
    call("resume", f"STAT {digest}", f"OK PART {split}")
    call(
        "publish",
        f"PUT {digest} {total} {split} {total - split}",
        f"OK DONE {total}",
        data[split:],
    )
    call("isolation", f"STAT {digest}", "ERR MISSING", neighbor=True)

    call("foreign_read", f"GET {digest} 0 1", "ERR MISSING", neighbor=True)
    actual = sha256()
    for offset in range(0, total, CHUNK):
        count = min(CHUNK, total - offset)
        block = call(
            "download",
            f"GET {digest} {offset} {CHUNK}",
            f"OK DATA {total} {count}",
            receive=count,
        )
        actual.update(block)
    if actual.hexdigest() != digest:
        raise ValueError("digest mismatch")
    return total
