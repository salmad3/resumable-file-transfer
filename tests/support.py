"""Run the same socket-level assertions against each implementation."""

import hashlib
import os
import secrets
import select
import socket
import subprocess
import tempfile
from pathlib import Path

SERVER = Path(os.environ.get("SERVER", "build/c-server")).resolve()
TOKEN, OTHER, NEIGHBOR = (secrets.token_hex(32) for _ in range(3))
ACCOUNTS = [
    (TOKEN, "alpha", "alice"),
    (OTHER, "alpha", "bob"),
    (NEIGHBOR, "beta", "alice"),
]


def manifest_bytes(accounts):
    return "".join(
        f"{hashlib.sha256(token.encode('ascii')).hexdigest()} {tenant} {owner}\n"
        for token, tenant, owner in accounts
    ).encode("ascii")


def exchange(port, data):
    with socket.create_connection(("127.0.0.1", port), timeout=8) as stream:
        stream.sendall(data)
        result = bytearray()
        while True:
            part = stream.recv(65536)
            if not part:
                return bytes(result)
            result.extend(part)
            if len(result) > 1049089:
                raise AssertionError("oversized response")


class Server:
    def __init__(self, limit=4, accounts=None, binary=SERVER):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "data"
        self.root.mkdir(mode=0o700)
        self.manifest = self.root.parent / "accounts"
        self.manifest.touch(mode=0o600)
        self.manifest.write_bytes(
            manifest_bytes(ACCOUNTS if accounts is None else accounts)
        )
        self.limit = limit
        self.binary = binary
        self.proc = None

    def start(self):
        assert self.proc is None
        self.proc = subprocess.Popen(
            [self.binary, "0", self.manifest, self.root, str(self.limit)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            if not select.select([self.proc.stdout], [], [], 10)[0]:
                raise TimeoutError("server did not announce a port")
            ready = self.proc.stdout.readline()
            if not ready.startswith(b"READY "):
                raise RuntimeError("server startup failed")
            self.port = int(ready.split()[1])
            return self
        except BaseException:
            self.stop()
            raise

    def stop(self, crash=False):
        if self.proc is None:
            return
        proc, self.proc = self.proc, None
        if crash:
            proc.kill()
        else:
            proc.terminate()
        try:
            _, self.log = proc.communicate(timeout=12)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise
        if proc.returncode != (-9 if crash else 0):
            raise AssertionError((proc.returncode, self.log[-4000:]))

    def restart(self):
        self.stop()
        return self.start()

    def request(self, command, body=b"", token=TOKEN):
        return exchange(self.port, f"{token} {command}\n".encode("ascii") + body)

    def __enter__(self):
        try:
            return self.start()
        except BaseException:
            self.tmp.cleanup()
            raise

    def __exit__(self, *args):
        try:
            self.stop()
        finally:
            self.tmp.cleanup()
