"""Carry an unfinished upload and a published object through a writer change."""

import hashlib
from concurrent.futures import ThreadPoolExecutor

from stack import LANGUAGES
from support import NEIGHBOR, OTHER

SCHEMA = "transfer"


def key(data):
    return hashlib.sha256(data).hexdigest()


class Scenario:
    data = bytes(range(256)) * 513 + b"z"
    read = f"GET {key(data)} 65535 9"
    stage = b"new writer completes this upload"

    def __init__(self, app):
        self.app = app

    def validate(self, reply):
        if reply != f"OK DATA {len(self.data)} 9\n".encode() + self.data[65535:65544]:
            raise AssertionError("wrong range across a page boundary")

    def check(self, lang):
        self.validate(self.app.request(lang, self.read))

    def prepare(self):
        call = self.app.request
        data = self.data
        put = f"PUT {key(data)} {len(data)} 0 1"
        with ThreadPoolExecutor(3) as pool:
            responses = list(
                pool.map(lambda name: call(name, put, data[:1]), LANGUAGES)
            )
        assert sorted(responses) == [b"ERR OFFSET\n", b"ERR OFFSET\n", b"OK PART 1\n"]
        for name, start, end in [("go", 1, 65538), ("rust", 65538, len(data))]:
            result = call(
                name,
                f"PUT {key(data)} {len(data)} {start} {end - start}",
                data[start:end],
            )
            expected = "DONE" if end == len(data) else "PART"
            assert result == f"OK {expected} {end}\n".encode()
        for lang in LANGUAGES:
            self.check(lang)
            assert call(lang, self.read, token=NEIGHBOR) == b"ERR MISSING\n"
        assert call("go", f"PUT {key(b'')} 0 0 0") == b"OK DONE 0\n"
        assert call("c", f"GET {key(b'')} 0 1") == b"OK DATA 0 0\n"
        assert call("rust", f"PUT {key(b'wrong')} 1 0 1", b"x") == b"ERR DIGEST\n"
        assert call("c", f"STAT {key(b'wrong')}") == b"ERR MISSING\n"
        assert (
            call("c", f"PUT {key(self.stage)} {len(self.stage)} 0 7", self.stage[:7])
            == b"OK PART 7\n"
        )

    def missing_during_pause(self, lang, token):
        assert (
            self.app.request(lang, "ABORT " + "0" * 64, token=token) == b"ERR MISSING\n"
        )

    def during_pause(self, lang, i):
        body = bytes([i])
        assert (
            self.app.request(
                lang, f"PUT {key(body)} 1 0 1", body, token=self.app.writers[i]
            )
            == b"OK DONE 1\n"
        )

    def after_promotion(self):
        call = self.app.request
        for i, lang in enumerate(LANGUAGES):
            assert call(
                lang, f"GET {key(bytes([i]))} 0 1", token=self.app.writers[i]
            ) == b"OK DATA 1 1\n" + bytes([i])
        n = len(self.stage)
        digest = key(self.stage)
        assert call("go", f"STAT {digest}") == b"OK PART 7\n"
        assert (
            call("rust", f"PUT {digest} {n} 7 {n - 7}", self.stage[7:], OTHER)
            == f"OK DONE {n}\n".encode()
        )
        assert (
            call("c", f"GET {digest} 0 {n}")
            == f"OK DATA {n} {n}\n".encode() + self.stage
        )

    def refuse(self, lang):
        assert self.app.request(lang, f"PUT {key(b'n')} 1 0 1", b"n") == b"ERR IO\n"

    def mutation(self, index):
        body = f"sample-{index}".encode()
        size = len(body)
        return f"PUT {key(body)} {size} 0 {size}", body

    def reconcile(self, lang, token, index, ack):
        _, body = self.mutation(index)
        n = len(body)
        reply = self.app.request(lang, f"GET {key(body)} 0 {n}", token=token)
        if ack:
            assert ack == f"OK DONE {n}\n".encode()
        elif reply == b"ERR MISSING\n":
            return False
        assert reply == f"OK DATA {n} {n}\n".encode() + body
        return True

    def check_refusal(self, lang):
        assert self.app.request(lang, f"STAT {key(b'n')}") == b"ERR MISSING\n"
