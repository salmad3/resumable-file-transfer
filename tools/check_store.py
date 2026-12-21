"""Verify published objects while the file server is stopped. Make no repairs."""

import argparse
import fcntl
import hashlib
import os
import re
import stat
import sys
from collections import Counter
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def directory(name, parent=None):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(name, flags, dir_fd=parent)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise ValueError(
                "expected a directory owned by this account with mode 0700"
            )
        yield fd
    finally:
        os.close(fd)


def check_entry(folder: int, name: str) -> str:
    match = re.fullmatch(r"([0-9a-f]{64})\.(blob|part)", name)
    if not match:
        raise ValueError("unexpected object name")
    digest, suffix = match.groups()
    info = os.stat(name, dir_fd=folder, follow_symlinks=False)
    if (
        not stat.S_ISREG(info.st_mode)
        or stat.S_IMODE(info.st_mode) != 0o600
        or info.st_uid != os.geteuid()
        or not 0 <= info.st_size <= 64 << 20
    ):
        raise ValueError("invalid object type, owner, mode or size")

    # A crash can leave two names for one published inode. Hash the blob once.
    peer = digest + (".part" if suffix == "blob" else ".blob")
    try:
        other = os.stat(peer, dir_fd=folder, follow_symlinks=False)
    except FileNotFoundError:
        if info.st_nlink != 1:
            raise ValueError("unexpected hard link") from None
    else:
        if info.st_nlink != 2 or not os.path.samestat(info, other):
            raise ValueError("staging and published names must share one inode")

    if suffix == "part":
        return "staged" if info.st_nlink == 1 else "pending_cleanup"

    checksum = hashlib.sha256()
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(name, flags, dir_fd=folder)
    try:
        if not os.path.samestat(info, os.fstat(fd)):
            raise ValueError("object changed during inspection")
        while block := os.read(fd, 1 << 20):
            checksum.update(block)
    finally:
        os.close(fd)
    if checksum.hexdigest() != digest:
        raise ValueError("SHA-256 mismatch")
    return "verified"


def check_tenant(store: int, name: str, counts: Counter) -> None:
    if not re.fullmatch("[a-z0-9_-]{1,64}", name):
        raise ValueError("unexpected tenant name")
    with directory(name, store) as folder, os.scandir(folder) as entries:
        for entry in entries:
            try:
                counts[check_entry(folder, entry.name)] += 1
            except (OSError, ValueError) as exc:
                counts["errors"] += 1
                print(f"{name}/{entry.name!r}: {exc}", file=sys.stderr)


def inspect(root: Path) -> Counter:
    counts = Counter()
    with directory(root) as store:
        try:
            fcntl.flock(store, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("store in use, stop the server before checking") from None
        with os.scandir(store) as tenants:
            for tenant in tenants:
                try:
                    check_tenant(store, tenant.name, counts)
                except (OSError, ValueError) as exc:
                    counts["errors"] += 1
                    print(f"{tenant.name!r}: {exc}", file=sys.stderr)
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    try:
        counts = inspect(args.root)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    fields = ("verified", "staged", "pending_cleanup", "errors")
    print(" ".join(f"{key}={counts[key]}" for key in fields))
    return 1 if counts["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
