"""Launch all three server builds and the local monitoring and routing processes."""

import secrets
import select
import socket
import subprocess
import sys
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

from lab import wait_for

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / "bench"))
from support import ACCOUNTS, TOKEN, exchange, manifest_bytes  # noqa: E402
from traffic import LANGUAGES, metric, scrape, session_snapshot  # noqa: E402

LIMIT = 128


def ports(count):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    if proc.stdout:
        proc.stdout.close()


def ready(proc, port):
    if (
        not select.select([proc.stdout], [], [], 10)[0]
        or proc.stdout.readline() != f"READY {port}\n".encode()
    ):
        raise RuntimeError(f"listener failed to start on {port}")


class Stack:
    def __init__(self, lab, cleanup):
        self.lab = lab
        self.cleanup = cleanup
        self.front, self.metrics, self.traffic, self.refusal_port, *nodes = ports(7)
        self.ports = dict(zip(LANGUAGES, nodes, strict=True))
        self.backends = {}
        self.manifest = lab.base / "manifest"
        self.accounts = lab.base / "accounts"
        self.probe = lab.base / "probe.key"
        self.probe.write_text(secrets.token_hex(32) + "\n")
        rows = [(secrets.token_hex(32), f"work{i}", "client") for i in range(128)]
        # Holding the same tenant lock would serialize these three commits.
        self.writers = [secrets.token_hex(32) for _ in LANGUAGES]
        self.accounts.write_text("".join(key + "\n" for key, _, _ in rows))
        self.manifest.write_bytes(
            manifest_bytes(
                [
                    *ACCOUNTS,
                    *rows,
                    *(
                        (token, f"writer{i}", "user")
                        for i, token in enumerate(self.writers)
                    ),
                    (self.probe.read_text().strip(), "probe", "observer"),
                ]
            )
        )

    def spawn(self, *args, **kwargs):
        proc = subprocess.Popen(args, cwd=ROOT, **kwargs)
        self.cleanup.callback(stop, proc)
        return proc

    def start_node(self, lang):
        port = self.ports[lang]
        proc = self.spawn(
            ROOT / "build" / f"{lang}-server-ha",
            str(port),
            self.manifest,
            "@postgres",
            str(LIMIT),
            env=self.lab.env,
            stdout=subprocess.PIPE,
        )
        ready(proc, port)
        self.backends[lang] = proc

    def healthy(self, lang):
        return scrape(self.metrics, "/ready/" + lang)[0] == 200

    def start_refusal(self):
        self.refusal = self.spawn(
            sys.executable,
            "-B",
            "ops/refuse.py",
            "--port",
            str(self.refusal_port),
            stdout=subprocess.PIPE,
        )
        ready(self.refusal, self.refusal_port)
        self.check_refusal()

    def check_refusal(self):
        # Bypass HAProxy so this liveness check never adds an application
        # or refusal session to the workload counters. No token is needed.
        deadline = time.monotonic() + 1
        expected = b"ERR NOROUTE\n"
        reply = bytearray()
        with socket.create_connection(
            ("127.0.0.1", self.refusal_port), timeout=1
        ) as sock:
            sock.sendall(b"probe\n")
            while len(reply) <= len(expected):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("refusal probe expired")
                sock.settimeout(remaining)
                block = sock.recv(len(expected) + 1 - len(reply))
                if not block:
                    break
                reply.extend(block)
        if reply != expected or time.monotonic() > deadline:
            raise RuntimeError("invalid refusal probe")

    def start_routing(self, *, local_stream=False):
        flags = ["--metrics", str(self.metrics)]
        for name in LANGUAGES:
            flags.extend(["--" + name, str(self.ports[name])])
        self.monitor = self.spawn(
            sys.executable,
            "-B",
            "ops/monitor.py",
            *flags,
            "--token-file",
            self.probe,
            stdout=subprocess.PIPE,
        )
        ready(self.monitor, self.metrics)
        wait_for(lambda: all(map(self.healthy, LANGUAGES)), "database readiness probes")
        self.start_refusal()
        config = self.lab.base / "proxy.cfg"
        # Keep the controller's TCP port even when NGINX uses a Unix socket.
        self.stream = self.lab.base / "stream.sock" if local_stream else self.front
        config.write_bytes(
            subprocess.check_output(
                [
                    sys.executable,
                    "-B",
                    ROOT / "ops/proxy.py",
                    *(["--local-stream"] if local_stream else []),
                    *flags,
                    "--refusal",
                    str(self.refusal_port),
                    "--listen",
                    str(self.front),
                    "--prometheus",
                    str(self.traffic),
                ]
            )
        )
        self.proxy = self.spawn(
            "haproxy", "-db", "-C", self.lab.base, "-f", config.resolve()
        )
        wait_for(self.all_routed, "HAProxy health checks")
        session_snapshot(self.traffic)  # Verify all four counters before traffic.

    def routed(self, expected):
        # The proxy and monitor sample independently. Check both, including
        # the DOWN transition, before accepting another recovery.
        if self.proxy.poll() is not None:
            raise RuntimeError("proxy exited")
        if self.refusal.poll() is not None:
            raise RuntimeError("refusal listener exited")
        statuses = {lang: int(lang in expected) for lang in LANGUAGES}
        return metric(self.traffic, "status") == statuses and all(
            self.healthy(lang) == bool(up) for lang, up in statuses.items()
        )

    def all_routed(self):
        return self.routed(LANGUAGES)

    def request(self, lang, command, body=b"", token=TOKEN):
        port = self.front if lang == "proxy" else self.ports[lang]
        return exchange(port, f"{token} {command}\n".encode("ascii") + body)

    def load(self, seconds, rate, tls):
        port = self.front
        flags = []
        if tls:
            from edge import proxy

            port = self.cleanup.enter_context(proxy(self.lab.base, self.front))
            flags = ["--ca-file", self.lab.base / "server.crt"]
        return subprocess.check_output(
            [
                sys.executable,
                "-B",
                ROOT / "bench/sustain.py",
                "--port",
                str(port),
                *flags,
                "--proxy-metrics",
                str(self.traffic),
                "--accounts",
                self.accounts,
                "--seconds",
                str(seconds),
                "--rate",
                str(rate),
            ],
            timeout=seconds + 90,
        )


@contextmanager
def running(lab):
    with ExitStack() as cleanup:
        app = Stack(lab, cleanup)
        for name in LANGUAGES:
            app.start_node(name)
        yield app
