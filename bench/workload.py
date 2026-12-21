"""Leave one immutable object in each tenant, then probe a neighbor's digest."""

from hashlib import sha256


def content(i):
    return i.to_bytes(4, "big") * 1024


def publish(i, send):
    payload = content(i)
    key = sha256(payload).hexdigest()
    if send(f"PUT {key} 4096 0 4096", payload) != b"OK DONE 4096\n":
        raise AssertionError("publication failed")


def read(i):
    payload = content(i)
    key = sha256(payload).hexdigest()
    return f"GET {key} 0 4096", lambda data: data == b"OK DATA 4096 4096\n" + payload


def verify(i, count, state, rounds, send):
    command, valid = read(i)
    neighbor = sha256(content((i + 1) % count)).hexdigest()
    for _ in range(rounds):
        if not valid(send(command)):
            raise AssertionError("readback mismatch")
        if send(f"GET {neighbor} 0 4096") != b"ERR MISSING\n":
            raise AssertionError("unexpected cross-tenant result")
