"""Match archived pages to acknowledged bytes and honor a later abort."""

import time

from restore_checks import Checks
from scenario import key
from stack import LANGUAGES
from support import NEIGHBOR


def row(whole, stored, tenant="alpha"):
    return f"{tenant}|{key(whole)}|{len(stored)}|{'t' if whole == stored else 'f'}|{key(stored)}|t"


class SiteChecks(Checks):
    cancelled = b"never resume this upload"
    verified = [
        *Checks.verified,
        "archived_prefix",
        "abort_reconciliation",
        "empty_file",
        "same_digest_other_tenant",
        "cross_page_read",
    ]

    def seed(self, app):
        super().seed(app)
        assert app.request("go", f"PUT {key(b'')} 0 0 0") == b"OK DONE 0\n"
        command = f"PUT {key(self.cancelled)} {len(self.cancelled)} 0 4"
        assert app.request("rust", command, self.cancelled[:4]) == b"OK PART 4\n"

        assert (
            app.request("c", command, self.cancelled[:4], token=NEIGHBOR)
            == b"OK PART 4\n"
        )

    def before_loss(self, app):
        length = len(self.late)
        digest = key(self.late)
        reply = app.request("rust", f"PUT {digest} {length} 0 {length}", self.late)
        assert reply == f"OK DONE {length}\n".encode()
        return {
            "operation": "publish",
            "tenant": "alpha",
            "digest": digest,
            "bytes": int(reply.split()[2]),
        }

    def after_loss(self, app):
        digest = key(self.cancelled)
        state = app.request("c", f"STAT {digest}")
        assert state == b"OK PART 4\n"
        assert app.request("c", f"ABORT {digest}") == b"OK\n"
        return {
            "operation": "abort",
            "tenant": "alpha",
            "digest": digest,
            "bytes": int(state.split()[2]),
        }

    def validate(self, receipts):
        if receipts != [
            {
                "operation": "publish",
                "tenant": "alpha",
                "digest": key(self.late),
                "bytes": len(self.late),
            },
            {
                "operation": "abort",
                "tenant": "alpha",
                "digest": key(self.cancelled),
                "bytes": 4,
            },
        ]:
            raise ValueError("unexpected file receipts")

    def inventory(self, node, *, late):
        # Compare all tenants, including partial bytes which GET cannot expose.
        rows = node.query("""
            SELECT o.tenant,o.digest,o.bytes,o.published,
              encode(sha256(coalesce(string_agg(p.data,''::bytea ORDER BY p.seq),''::bytea)),'hex'),
              CASE WHEN o.bytes=0 THEN count(p.seq)=0
                   ELSE min(p.seq)=0 AND max(p.seq)+1=count(p.seq)
                     AND count(p.seq)=(o.bytes+65535)/65536
                     AND bool_and(octet_length(p.data)=least(65536,o.bytes-65536*p.seq))
              END
            FROM transfer.object o LEFT JOIN transfer.page p USING (tenant,digest)
            GROUP BY o.tenant,o.digest,o.bytes,o.published
        """).splitlines()
        expected = [
            row(b"", b""),
            row(self.cancelled, self.cancelled[:4], "beta"),
            row(self.published, self.published),
            row(self.staged, self.prefix),
            row(self.late, self.late)
            if late
            else row(self.cancelled, self.cancelled[:4]),
        ]
        if sorted(rows) != sorted(expected):
            raise ValueError("file inventory differs from client receipts")

    def quarantine(self, writer, receipts):
        super().quarantine(writer)
        # Apply the verified abort to this exact tenant and prefix before
        # starting any server. Only validated fixture values enter the SQL.
        self.validate(receipts)
        abort = receipts[1]
        result = writer.query(
            f"DELETE FROM transfer.object WHERE tenant='{abort['tenant']}' AND NOT published "
            f"AND digest='{abort['digest']}' AND bytes={abort['bytes']} RETURNING bytes"
        )
        assert result == str(abort["bytes"])
        self.check_other_tenant(writer)

    def check_other_tenant(self, node):
        assert (
            node.query(
                "SELECT o.tenant,o.bytes,encode(p.data,'hex') FROM transfer.object o "
                "JOIN transfer.page p USING (tenant,digest) "
                f"WHERE digest='{key(self.cancelled)}' AND NOT o.published AND p.seq=0"
            )
            == f"beta|4|{self.cancelled[:4].hex()}"
        )

    def round_trip(self, app):
        digest = key(b"probe")
        assert app.request("proxy", f"PUT {digest} 5 0 1", b"p") == b"OK PART 1\n"
        assert app.request("proxy", f"STAT {digest}") == b"OK PART 1\n"
        read_at = time.monotonic()
        assert app.request("proxy", f"ABORT {digest}") == b"OK\n"
        return read_at

    def recovered(self, app):
        for lang in LANGUAGES:
            assert app.request(lang, f"STAT {key(self.cancelled)}") == b"ERR MISSING\n"
            assert (
                app.request(lang, f"STAT {key(self.cancelled)}", token=NEIGHBOR)
                == b"OK PART 4\n"
            )
            assert app.request(lang, f"GET {key(b'')} 0 1") == b"OK DATA 0 0\n"
        super().recovered(app)
        for lang in LANGUAGES:
            reply = app.request(lang, f"GET {key(self.staged)} 65535 3")
            assert (
                reply
                == f"OK DATA {len(self.staged)} 3\n".encode() + self.staged[65535:65538]
            )

    def on_standby(self, standby):
        super().on_standby(standby)
        self.check_other_tenant(standby)
        assert standby.query("SELECT count(*) FROM transfer.object") == "4"
