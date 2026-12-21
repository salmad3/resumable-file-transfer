"""Verify published bytes, staged bytes and tenant boundaries after a restore."""

from scenario import key
from stack import LANGUAGES
from support import NEIGHBOR, OTHER


class Checks:
    table = "transfer.page"
    published = bytes(range(256)) * 513
    prefix = b"\0" * 65535 + b"\xff0"
    chunks = (b"q" * 65535, b"\xff", b"last block")
    staged = prefix + b"".join(chunks)
    offset = len(prefix)
    late = b"outside the backup"
    read = f"STAT {key(published)}"
    write = f"ABORT {key(staged)}"
    verified = ["published", "resumed_upload", "tenant_isolation", "cutoff", "standby"]

    def seed(self, app):
        length = len(self.published)
        assert (
            app.request(
                "c", f"PUT {key(self.published)} {length} 0 {length}", self.published
            )
            == f"OK DONE {length}\n".encode()
        )

    def during(self, app):
        assert (
            app.request(
                "go",
                f"PUT {key(self.staged)} {len(self.staged)} 0 {self.offset}",
                self.prefix,
            )
            == f"OK PART {self.offset}\n".encode()
        )

    def after(self, app):
        length = len(self.late)
        assert (
            app.request("rust", f"PUT {key(self.late)} {length} 0 {length}", self.late)
            == f"OK DONE {length}\n".encode()
        )
        # Change the staged object too, so reconnecting to the source
        # could never satisfy the restore's offset check.
        assert app.request("c", f"ABORT {key(self.staged)}") == b"OK\n"

    def objects(self, node):
        return node.query(
            "SELECT published, count(*) FROM transfer.object WHERE tenant='alpha' "
            f"AND digest IN ('{key(self.published)}','{key(self.staged)}','{key(self.late)}') "
            "GROUP BY published ORDER BY published"
        )

    def quarantine(self, writer):
        assert self.objects(writer) == "f|1\nt|1"

    def recovered(self, app):
        digest = key(self.staged)
        for lang in LANGUAGES:
            assert app.request(lang, f"STAT {key(self.late)}") == b"ERR MISSING\n"
            assert (
                app.request(lang, f"STAT {digest}")
                == f"OK PART {self.offset}\n".encode()
            )
            assert app.request(lang, f"GET {digest} 0 1") == b"ERR MISSING\n"
            assert (
                app.request(lang, f"STAT {digest}", token=NEIGHBOR) == b"ERR MISSING\n"
            )
        # Rotate the same upload across all three adapters. The first
        # append ends exactly at a page boundary and the next adds one byte.
        length = len(self.staged)
        offset = self.offset
        for lang, chunk in zip(LANGUAGES, self.chunks, strict=True):
            command = f"PUT {digest} {length} {offset} {len(chunk)}"
            offset += len(chunk)
            state = "DONE" if offset == length else "PART"
            assert (
                app.request(lang, command, chunk, token=OTHER)
                == f"OK {state} {offset}\n".encode()
            )
        for lang in LANGUAGES:
            for blob in (self.published, self.staged):
                read = f"GET {key(blob)} 0 {len(blob)}"
                assert (
                    app.request(lang, read)
                    == f"OK DATA {len(blob)} {len(blob)}\n".encode() + blob
                )
                assert app.request(lang, read, token=NEIGHBOR) == b"ERR MISSING\n"

    def on_standby(self, standby):
        assert self.objects(standby) == "t|2"
        for blob in (self.published, self.staged):
            assert standby.query(
                "SELECT encode(sha256(string_agg(data, ''::bytea ORDER BY seq)), 'hex') "
                f"FROM transfer.page WHERE tenant='alpha' AND digest='{key(blob)}'"
            ) == key(blob)
