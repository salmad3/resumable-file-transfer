"""Ephemeral Debian guests. Only the controller owns their process handles."""

import ctypes
import json
import os
import re
import shutil
import socket
import struct
import subprocess
import threading
import time
import uuid
from collections import Counter
from contextlib import ExitStack

WAL_BYTES = 3 << 30
WAL_CACHE = "none"
WAL_ROOT = "/mnt/drill-wal"

# Sent to the disposable Debian guest only after its host key and instance
# identity have been checked. Never choose a disk by enumeration order.
PREPARE_WAL = r"""
serial=$1
bytes=$2
mountpoint=$3
case "$4" in
    default) extra= ;;
    immediate) extra=,max_batch_time=0 ;;
    *) exit 1 ;;
esac
udevadm settle --timeout=10
dev=$(readlink -e "/dev/disk/by-id/virtio-$serial")
case "$dev" in /dev/vd[a-z]) ;; *) exit 1 ;; esac
test -b "$dev"
sys=/sys/block/${dev##*/}
test "$(cat "$sys/serial")" = "$serial"
test "$(blockdev --getsize64 "$dev")" = "$bytes"
root=$(findmnt -nro MAJ:MIN --mountpoint /)
root_path=$(readlink -e "/sys/dev/block/$root")
case "$root_path/" in */block/"${dev##*/}"/*) exit 1 ;; esac
layout=$(lsblk -nro TYPE "$dev")
test "$layout" = disk
mounts=$(lsblk -nro MOUNTPOINTS "$dev")
test -z "$mounts"
signatures=$(wipefs --noheadings --output TYPE "$dev")
test -z "$signatures"

mkdir -m 700 "$mountpoint"
mkfs.ext4 -q -F -E nodiscard,lazy_itable_init=0,lazy_journal_init=0 "$dev"
mount -t ext4 -o nodev,nosuid,noexec,noatime,nodiscard"$extra" "$dev" "$mountpoint"
test "$(findmnt -nro MAJ:MIN --mountpoint "$mountpoint")" = "$(cat "$sys/dev")"
test "$(stat -c %d "$mountpoint")" != "$(stat -c %d /)"
chown postgres:postgres "$mountpoint"
chmod 700 "$mountpoint"
test "$(stat -c %U:%G:%a "$mountpoint")" = postgres:postgres:700
"""

# Read whole-disk counters even when the root filesystem uses a partition.
# Linux exposes completed flushes only for the disk itself.
READ_STORAGE = r"""
serial=$1
shift
for target in "$@"; do
    number=$(findmnt -nro MAJ:MIN --mountpoint "$target")
    sys=$(readlink -e "/sys/dev/block/$number")
    disk=$sys
    if test -f "$sys/partition"; then disk=${sys%/*}; fi
    fs=$(findmnt -nro FSTYPE,OPTIONS --mountpoint "$target")
    if test "$target" != /; then test "$(cat "$disk/serial")" = "$serial"; fi
    printf '%s %s %s %s ' "$target" "${sys##*/}" "${disk##*/}" "$fs"
    cat "$disk/stat"
done
"""


def storage_report(output, separate):
    mounts = ["/", WAL_ROOT] if separate else ["/"]
    lines = output.splitlines()
    report = {"wal": None}
    for line, expected in zip(lines, mounts, strict=True):
        mount, device, disk, fs, options, *stats = line.split()
        if (
            mount != expected
            or not re.fullmatch(r"vd[a-z]", disk)
            or not re.fullmatch(disk + r"[0-9]*", device)
            or len(stats) < 17
            or not all(n.isdecimal() for n in stats)
        ):
            raise ValueError("invalid guest block device or counters")
        flags = options.split(",")
        if mount == WAL_ROOT and (
            fs != "ext4"
            or disk != device
            or report["root"]["disk"] == "/dev/" + disk
            or "rw" not in flags
            or set(flags) & {"nobarrier", "barrier=0", "discard"}
        ):
            raise ValueError("invalid WAL mount")
        report["root" if mount == "/" else "wal"] = {
            "mount": mount,
            "device": "/dev/" + device,
            "disk": "/dev/" + disk,
            "fstype": fs,
            "options": flags,
            "writes": int(stats[4]),
            "sectors_written": int(stats[6]),
            "write_ms": int(stats[7]),
            "flushes": int(stats[15]),
            "flush_ms": int(stats[16]),
        }
    return report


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


def qemu(disk, iso, firmware, *, memory=768, cpus=2):
    return [
        "qemu-system-aarch64",
        "-M",
        "virt,accel=hvf,highmem=off",
        "-cpu",
        "host",
        "-smp",
        str(cpus),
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
        self.wal_root = None
        self.ext4_policy = "default"
        self.wal_serial = "wal" + uuid.uuid4().hex[:16]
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

    def wal_args(self, options):
        if (
            not getattr(options, "separate_wal", False)
            or self.name not in ("b", "c")
            or not self.raw_disk
        ):
            return []
        # A new file is mandatory. Never reuse an image on a subsequent boot.
        image = self.path / "wal.raw"
        with os.fdopen(
            os.open(image, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
        ) as f:
            f.truncate(WAL_BYTES)
        self.wal_root = WAL_ROOT
        return [
            "-object",
            "iothread,id=walio,poll-max-ns=0",
            "-drive",
            f"if=none,id=wal,format=raw,cache={WAL_CACHE},discard=ignore,werror=report,file={image}",
            "-device",
            f"virtio-blk-pci,drive=wal,iothread=walio,serial={self.wal_serial}",
        ]

    def storage_stats(self):
        targets = "/" if self.wal_root is None else f"/ {WAL_ROOT}"
        output = self.run(
            f"sudo -n sh -eu -s -- {self.wal_serial} {targets}", READ_STORAGE
        )
        report = storage_report(output, self.wal_root is not None)
        if self.wal_root:
            actual = [
                flag
                for flag in report["wal"]["options"]
                if flag.startswith("max_batch_time=")
            ]
            expected = ["max_batch_time=0"] if self.ext4_policy == "immediate" else []
            if actual != expected:
                raise RuntimeError("unexpected ext4 batching on log device")
        return report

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
            # Keep both existing vCPUs for workers when isolating dispatch.
            self.cpus = 3 if self.name == "client" and options.isolate_dispatch else 2
            self.reference = options.reference
            self.commit_delay_us = options.commit_delay_us
            if options.no_ext4_batching:
                self.ext4_policy = "immediate"
            self.wal_buffers = "-1" if options.reference else "8MB"
            args = (
                qemu(
                    disk,
                    self.path / "seed.iso",
                    options.firmware,
                    memory=self.memory,
                    cpus=self.cpus,
                )
                + self.wal_args(options)
                + [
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
            )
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
        if self.wal_root:
            self.run(
                f"sudo -n sh -eu -s -- {self.wal_serial} {WAL_BYTES} {WAL_ROOT} {self.ext4_policy}",
                PREPARE_WAL,
                timeout=60,
            )
            self.storage_stats()

    def off(self):
        return self.proc is not None and self.proc.poll() is not None

    def kill(self):
        if self.proc is not None and not self.off():
            self.fabric.retire(self.name)
            self.proc.kill()
            self.proc.wait(timeout=10)
