"""Send real protocol traffic through an isolated NGINX stream TLS listener."""

import os
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]
from support import SERVER, Server, exchange  # noqa: E402

from client import Client, ServerError  # noqa: E402


@contextmanager
def proxy(base, backend, *, unix=False):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    conf = (ROOT / "deploy/nginx.conf").read_text()
    upstream = (
        f"unix:{backend}" if isinstance(backend, Path) else f"127.0.0.1:{backend}"
    )
    conf = conf.replace(":9443 ssl", f":{port} ssl").replace(
        "127.0.0.1:9100;", f"{upstream};"
    )
    if unix:
        # A guest's reverse tunnel can connect directly to a local stream
        # socket, without consuming a Mac source port per TLS handshake.
        path = base / "tls.sock"
        conf = conf.replace(f"listen 127.0.0.1:{port} ssl;", f"listen unix:{path} ssl;")
    module = os.environ.get("NGINX_STREAM_MODULE")
    if module:
        conf = f"load_module {module};\n" + conf
    (base / "nginx.conf").write_text(conf)
    (base / "logs").mkdir()
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-days",
            "1",
            "-subj",
            f"/CN=localhost-{port}",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-keyout",
            "server.key",
            "-out",
            "server.crt",
        ],
        cwd=base,
        check=True,
        stderr=subprocess.DEVNULL,
    )
    proc = subprocess.Popen(
        ["nginx", "-p", str(base) + "/", "-c", "nginx.conf"], cwd=base
    )
    try:
        for _ in range(100):
            if proc.poll() is not None:
                raise RuntimeError("NGINX exited before serving")
            try:
                if unix:
                    with socket.socket(socket.AF_UNIX) as sock:
                        sock.settimeout(1)
                        sock.connect(str(path))
                        break
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    break
            except (ConnectionRefusedError, FileNotFoundError):
                time.sleep(0.02)
        else:
            raise TimeoutError("TLS listener did not start")
        yield path if unix else port
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise


def main():
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as temp:
        base = Path(temp)
        lab = base / "lab"
        subprocess.run(
            [
                sys.executable,
                ROOT / "tools/provision.py",
                lab,
                "alpha/alice",
                "beta/bob",
            ],
            check=True,
        )
        alice = lab / "keys/alpha/alice.key"
        bob = lab / "keys/beta/bob.key"
        with Server() as s:
            s.stop()
            s.manifest = lab / "accounts"
            s.start()
            with proxy(base, s.port) as port:
                ca = base / "server.crt"
                client = Client(port=port, ca=ca, token_file=alice)
                other = Client(port=port, ca=ca, token_file=bob)
                try:
                    with socket.create_connection(
                        ("127.0.0.1", port), timeout=3
                    ) as raw:
                        ssl.create_default_context().wrap_socket(
                            raw, server_hostname="127.0.0.1"
                        )
                except ssl.SSLCertVerificationError:
                    pass
                else:
                    raise AssertionError("untrusted TLS certificate accepted")
                exercise(base, client, other)
                check_lost_reply(base, s, client, alice)
            check_tunnel_ingress(s.port, alice)
        log = (base / "logs/traffic.log").read_text()
        if "status=200" not in log or any(
            k.read_text().strip() in log for k in (alice, bob)
        ):
            raise AssertionError("traffic log missing or contains credentials")
        print(
            f"{SERVER.name}: TLS, enrollment and tenant checks passed (including a lost reply)"
        )


def check_tunnel_ingress(backend, key):
    """Exercise the TLS endpoint used by guest SSH forwarding."""
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
        base = Path(tmp)
        with (
            proxy(base, backend, unix=True) as path,
            socket.socket(socket.AF_UNIX) as raw,
        ):
            tls = ssl.create_default_context(cafile=str(base / "server.crt"))
            tls.minimum_version = ssl.TLSVersion.TLSv1_3
            raw.settimeout(3)
            raw.connect(str(path))
            with tls.wrap_socket(raw, server_hostname="127.0.0.1") as stream:
                stream.sendall(
                    key.read_bytes().strip()
                    + b" STAT aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n"
                )
                with stream.makefile("rb") as source:
                    if source.read(64) != b"ERR MISSING\n":
                        raise AssertionError("wrong reply over tunnel listener")


def check_lost_reply(base, server, client, key):
    """Drop a real reply after the backend commits, before the CLI sees it."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    cert = base / "server.crt"
    ctx.load_cert_chain(cert, base / "server.key")
    digest = "a" * 64
    token = key.read_text().strip()
    if server.request(f"PUT {digest} 2 0 1", b"a", token) != b"OK PART 1\n":
        raise AssertionError("failed to stage an upload")
    command = ["abort", digest]
    hint = "other writers"

    with socket.socket() as listener, ThreadPoolExecutor(1) as pool:
        listener.settimeout(12)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)

        def forward():
            raw, _ = listener.accept()
            with raw:
                raw.settimeout(5)
                with (
                    ctx.wrap_socket(raw, server_side=True) as tls,
                    tls.makefile("rb") as reader,
                ):
                    return exchange(server.port, reader.readline(513))

        result = pool.submit(forward)
        cli = subprocess.run(
            [
                sys.executable,
                "-m",
                "client",
                "--ca",
                cert,
                "--port",
                str(listener.getsockname()[1]),
                "--token-file",
                key,
                *command,
            ],
            cwd=ROOT,
            timeout=12,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.result() != b"OK\n":
            raise AssertionError("backend rejected the operation")
        if cli.returncode != 1 or cli.stdout or hint not in cli.stderr:
            raise AssertionError("lost reply did not produce recovery advice")
    expect_missing(lambda: client.stat(digest), "aborted upload still present")


def expect_missing(query, message):
    try:
        query()
    except ServerError as exc:
        if exc.code == "MISSING":
            return
        raise
    raise AssertionError(message)


def exercise(base, client, other):
    source, dest = base / "payload", base / "copy"
    source.write_bytes(os.urandom((1 << 20) + 257))
    uploaded = client.put(source)
    expect_missing(
        lambda: other.stat(uploaded.sha256), "second tenant could read upload status"
    )
    client.get(uploaded.sha256, dest)
    if source.read_bytes() != dest.read_bytes():
        raise AssertionError("TLS readback differs from source")


if __name__ == "__main__":
    main()
