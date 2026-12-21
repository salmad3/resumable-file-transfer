"""Ephemeral Debian guests. Only the controller owns their process handles."""

import ctypes
import json
import os
import shutil
import socket
import struct
import subprocess
import threading
import time
import uuid
from collections import Counter
from contextlib import ExitStack


def require_space(directory, gib):
    """Check physical storage before any guest creates or grows an overlay."""
    free = shutil.disk_usage(directory).free
    if free < gib * (1 << 30):
        raise OSError(f"need {gib} GiB free on the host volume for {directory}")


class Fabric:
    """Relay length-prefixed Ethernet frames between QEMU socket backends."""

    def __init__(self):
        self.links = {}
        self.cut = frozenset()
        self.drops = Counter()
        self.lock = threading.Lock()
        self.threads = []
        self.errors = []
        self.retired = set()

    def attach(self, name, mac, sock):
        # Cap a stalled receiver. No run can pass after losing a frame to
        # backpressure. Each destination has its own write lock.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, struct.pack("@ll", 1, 0))
        self.links[name] = (bytes.fromhex(mac.replace(":", "")), sock, threading.Lock())

    def partition(self, *pairs):
        with ExitStack() as held:
            for _, _, lock in self.links.values():
                held.enter_context(lock)
            with self.lock:
                self.cut = frozenset(pairs)
                self.drops.clear()

    def retire(self, name):
        with self.lock:
            self.retired.add(name)

    def failed(self, name, reason):
        with self.lock:
            if name not in self.retired:
                self.errors.append(reason)

    def counters(self):
        with self.lock:
            if self.errors:
                raise RuntimeError("fabric failed") from self.errors[0]
            return dict(self.drops)

    def start(self):
        for name, (_, sock, _) in self.links.items():
            thread = threading.Thread(target=self.relay, args=(name, sock), daemon=True)
            thread.start()
            self.threads.append(thread)

    def relay(self, src, sock):
        try:
            with sock.makefile("rb") as stream:
                while prefix := stream.read(4):
                    length = int.from_bytes(prefix, "big")
                    if len(prefix) != 4 or not 14 <= length <= 65536:
                        raise ValueError("invalid frame size")
                    frame = stream.read(length)
                    if len(frame) != length:
                        return
                    for dst, (mac, out, lock) in self.links.items():
                        if dst == src or (not frame[0] & 1 and frame[:6] != mac):
                            continue
                        with lock:
                            with self.lock:
                                if dst in self.retired:
                                    continue
                                if (src, dst) in self.cut:
                                    self.drops[f"{src}->{dst}"] += 1
                                    continue
                            try:
                                out.sendall(prefix + frame)
                            except OSError as exc:
                                self.failed(dst, exc)
                                self.retire(dst)
        except Exception as exc:
            self.failed(src, exc)
        finally:
            self.failed(src, EOFError("network endpoint disconnected"))

    def close(self):
        with self.lock:
            self.retired.update(self.links)
        for _, sock, _ in self.links.values():
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        for thread in self.threads:
            thread.join(3)
        for _, sock, _ in self.links.values():
            sock.close()


def command(*args):
    subprocess.run(args, check=True, stdout=subprocess.DEVNULL, timeout=30)


def seed(directory, output):
    command(
        "hdiutil",
        "makehybrid",
        "-o",
        output,
        directory,
        "-iso",
        "-joliet",
        "-default-volume-name",
        "cidata",
    )


def clone_disk(source, disk):
    # A failed APFS clone must not fall back to copying eight 16 GiB disks.
    clone = ctypes.CDLL(None, use_errno=True).clonefile
    clone.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
    clone.restype = ctypes.c_int
    if clone(os.fsencode(source), os.fsencode(disk), 0) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), disk)


def disk_args(disk):
    if disk.suffix == ".raw":
        # Keep flushes enabled. A dedicated I/O thread lets the main QEMU
        # loop continue servicing the network during guest disk operations.
        return [
            "-object",
            "iothread,id=storage,poll-max-ns=0",
            "-drive",
            f"if=none,id=root,format=raw,cache=none,file={disk}",
            "-device",
            "virtio-blk-pci,drive=root,iothread=storage,bootindex=1",
        ]
    return ["-drive", f"if=virtio,format=qcow2,file={disk}"]


def qemu(disk, iso, firmware, *, memory=768):
    return [
        "qemu-system-aarch64",
        "-M",
        "virt,accel=hvf,highmem=off",
        "-cpu",
        "host",
        "-smp",
        "2",
        "-m",
        str(memory),
        "-bios",
        str(firmware),
        "-nodefaults",
        "-display",
        "none",
        *disk_args(disk),
        "-drive",
        f"if=virtio,format=raw,file={iso},readonly=on",
        "-no-reboot",
    ]


class Guest:
    def __init__(self, base, name, index, port):
        self.name = name
        self.path = base / name
        self.path.mkdir()
        self.ip = f"10.91.0.{index}"
        self.id = str(uuid.uuid4())
        self.port = port
        self.proc = None
        self.mgmt = f"52:54:00:00:01:{index:02x}"
        self.mac = f"52:54:00:00:02:{index:02x}"

    def configure(self, mtu):
        directory = self.path / "seed"
        directory.mkdir()
        for key in ["client", "host"]:
            command(
                "ssh-keygen",
                "-q",
                "-t",
                "ed25519",
                "-N",
                "",
                "-C",
                "drill",
                "-f",
                self.path / key,
            )
        public = (self.path / "host.pub").read_text().strip()
        (self.path / "known").write_text(f"[127.0.0.1]:{self.port} {public}\n")
        (directory / "meta-data").write_text(
            f"instance-id: {self.id}\nlocal-hostname: drill-{self.name}\n"
        )
        config = {
            "ssh_keys": {
                "ed25519_private": (self.path / "host").read_text(),
                "ed25519_public": public,
            },
            "ssh_authorized_keys": [(self.path / "client.pub").read_text().strip()],
            "ssh_pwauth": False,
        }
        (directory / "user-data").write_text(
            "#cloud-config\n" + json.dumps(config) + "\n"
        )
        network = {
            "version": 2,
            "ethernets": {
                "control": {"match": {"macaddress": self.mgmt}, "dhcp4": True},
                "data": {
                    "match": {"macaddress": self.mac},
                    "mtu": mtu,
                    "addresses": [self.ip + "/24"],
                },
            },
        }
        (directory / "network-config").write_text(json.dumps(network) + "\n")
        seed(directory, self.path / "seed.iso")

    def boot(self, options, fabric):
        # Only the private Ethernet segment carries large replication
        # frames. Leave the management and client paths unchanged.
        self.data_mtu = 1500 if options.reference else 9000
        self.configure(self.data_mtu)
        self.raw_disk = options.image.suffix == ".raw"
        if self.raw_disk:
            disk = self.path / "disk.raw"
            clone_disk(options.image.resolve(), disk)
        else:
            disk = self.path / "disk.qcow2"
            command(
                "qemu-img",
                "create",
                "-f",
                "qcow2",
                "-F",
                "qcow2",
                "-b",
                options.image.resolve(),
                disk,
            )
        parent, child = socket.socketpair()
        self.fabric = fabric
        fabric.attach(self.name, self.mac, parent)
        with child, (self.path / "qemu.log").open("wb") as log:
            # Bound total host memory as the guest file caches grow.
            self.memory = 768 if options.reference else 384
            self.reference = options.reference
            self.wal_buffers = "-1" if options.reference else "8MB"
            args = qemu(
                disk, self.path / "seed.iso", options.firmware, memory=self.memory
            ) + [
                "-uuid",
                self.id,
                "-serial",
                f"file:{self.path}/console.log",
                "-netdev",
                f"user,id=mg,restrict=on,hostfwd=tcp:127.0.0.1:{self.port}-:22",
                "-device",
                f"virtio-net-pci,netdev=mg,romfile=,mac={self.mgmt}",
                "-netdev",
                f"socket,id=lan,fd={child.fileno()}",
                "-device",
                f"virtio-net-pci,netdev=lan,romfile=,mac={self.mac},host_mtu={self.data_mtu}",
            ]
            self.proc = subprocess.Popen(
                args,
                pass_fds=(child.fileno(),),
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )

    def ssh(self, *flags):
        return [
            "ssh",
            "-F",
            "/dev/null",
            "-p",
            str(self.port),
            "-i",
            str(self.path / "client"),
            "-o",
            f"UserKnownHostsFile={self.path}/known",
            "-o",
            "GlobalKnownHostsFile=/dev/null",
            "-o",
            "StrictHostKeyChecking=yes",
            "-o",
            "HostKeyAlgorithms=ssh-ed25519",
            "-o",
            "IdentitiesOnly=yes",
            "-o",
            "IdentityAgent=none",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=2",
            "-o",
            "ServerAliveInterval=3",
            "-o",
            "ServerAliveCountMax=2",
            *([] if self.reference else ["-c", "aes256-gcm@openssh.com"]),
            *flags,
            "debian@127.0.0.1",
        ]

    def run(self, command, data="", timeout=15):
        result = subprocess.run(
            [
                *self.ssh(
                    "-o",
                    "ControlMaster=auto",
                    "-o",
                    "ControlPersist=10",
                    "-S",
                    str(self.path / "ctl"),
                ),
                command,
            ],
            input=data,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            check=True,
        )
        return result.stdout.strip()

    def wait(self):
        deadline = time.monotonic() + 80
        while True:
            if self.off():
                raise RuntimeError(
                    f"{self.name} exited during boot: "
                    + (self.path / "qemu.log").read_text()[-400:]
                )
            try:
                self.run("true", timeout=5)
                break
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.4)
        self.run("cloud-init status --wait", timeout=60)
        if self.run(
            "cloud-init query instance_id"
        ) != self.id or self.ip + "/24" not in self.run("ip -o -4 addr"):
            raise RuntimeError("incorrect guest identity or network")
        links = json.loads(self.run("ip -j link show"))
        if [link["mtu"] for link in links if link.get("address") == self.mac] != [
            self.data_mtu
        ]:
            raise RuntimeError("wrong replication MTU")
        if not self.reference:
            # Bound writeback bursts inside the disposable guest. These
            # controls leave barriers and explicit disk flushes in place.
            self.run(
                "sudo -n sysctl -qw vm.dirty_background_bytes=1048576 "
                "vm.dirty_bytes=8388608"
            )
        self.boot_id = self.run("cat /proc/sys/kernel/random/boot_id")

    def off(self):
        return self.proc is not None and self.proc.poll() is not None

    def kill(self):
        if self.proc is not None and not self.off():
            self.fabric.retire(self.name)
            self.proc.kill()
            self.proc.wait(timeout=10)
