"""Inject POSIX I/O failures into a disposable C build and inspect the disk."""

import hashlib
import os
import shlex
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from support import Server

ROOT = Path(__file__).resolve().parents[1]
PAYLOAD = b"abcdef"
HASH = hashlib.sha256(PAYLOAD).hexdigest()

# Only this temporary translation unit intercepts calls. Keep the file and
# directory descriptors real, including all operations after the first error.
HOOKS = r"""
#include <stdatomic.h>
#include <stdio.h>

static atomic_bool fired;

static bool selected(const char *event)
{
    const char *fault = getenv("STORAGE_FAULT");
    return fault && strcmp(fault, event) == 0;
}

static bool inject(const char *event)
{
    if (!selected(event) || atomic_exchange(&fired, true))
        return false;
    fprintf(stderr, "injected %s\n", event);
    return true;
}

static ssize_t fault_write(int fd, const void *data, size_t size, off_t pos)
{
    if (pos == 0 && inject("initial")) {
        errno = ENOSPC;
        return -1;
    }
    if (pos == 2 && size == 4) {
        if (inject("write-eintr")) {
            errno = EINTR;
            return -1;
        }
        if (inject("write-zero"))
            return 0;
        if (inject("write-short") || selected("enospc") || selected("rollback"))
            size = 1;
    }
    if (pos == 3 && (inject("enospc") || inject("rollback"))) {
        errno = ENOSPC;
        return -1;
    }
    return pwrite(fd, data, size, pos);
}

static int fault_truncate(int fd, off_t size)
{
    if (selected("rollback")) {
        errno = EIO;
        return -1;
    }
    return ftruncate(fd, size);
}

static ssize_t fault_read(int fd, void *data, size_t size, off_t pos)
{
    if (inject("read-eintr")) {
        errno = EINTR;
        return -1;
    }
    if (inject("read-error")) {
        errno = EIO;
        return -1;
    }
    if (inject("read-short"))
        size = 1;
    return pread(fd, data, size, pos);
}

static int fault_sync(int fd, bool full)
{
    static _Thread_local bool expecting_fallback;
    struct stat info;
    if (fstat(fd, &info) != 0)
        return -1;
    if (full && S_ISREG(info.st_mode) && info.st_size == 6) {
        if (inject("sync-eintr")) {
            errno = EINTR;
            return -1;
        }
        if (inject("unsupported") || inject("fallback-io")) {
            expecting_fallback = true;
            errno = ENOTSUP;
            return -1;
        }
    }
    if (!full && expecting_fallback) {
        expecting_fallback = false;
        fprintf(stderr, "ordinary sync fallback\n");
        if (selected("fallback-io")) {
            errno = EIO;
            return -1;
        }
    }
    if ((S_ISREG(info.st_mode) && info.st_size == 6 && inject("file-sync")) ||
        (S_ISDIR(info.st_mode) &&
         fstatat(fd, TEST_BLOB, &info, AT_SYMLINK_NOFOLLOW) == 0 &&
         inject(info.st_nlink == 2 ? "link-sync" : "final-sync"))) {
        errno = EIO;
        return -1;
    }
#ifdef F_FULLFSYNC
    if (full)
        return fcntl(fd, F_FULLFSYNC, 0);
#endif
    return fsync(fd);
}

static int fault_link(int from, const char *old, int to, const char *new_name, int flags)
{
    if (inject("link")) {
        errno = EIO;
        return -1;
    }
    return linkat(from, old, to, new_name, flags);
}

static int fault_unlink(int dir, const char *name, int flags)
{
    if (inject("unlink")) {
        errno = EIO;
        return -1;
    }
    return unlinkat(dir, name, flags);
}

#define pwrite fault_write
#define ftruncate fault_truncate
#define pread fault_read
// Exercise the full-sync decision on Linux too. The stand-in calls fsync
// on systems without the native fcntl operation.
#ifndef F_FULLFSYNC
#define F_FULLFSYNC -1
#endif
#define fcntl(fd, cmd, arg) fault_sync((fd), true)
#define fsync(fd) fault_sync((fd), false)
#define linkat fault_link
#define unlinkat fault_unlink
"""


def instrument(work):
    shutil.copytree(ROOT / "c", work / "c")
    shutil.copyfile(ROOT / "Makefile", work / "Makefile")
    path = work / "c" / "storage.c"
    source = path.read_text(encoding="utf8")
    # Insert after the headers, before the first storage function.
    start = source.rindex("#include")
    split = source.index("\n", start)
    hook = f'\n#define TEST_BLOB "{HASH}.blob"\n' + HOOKS
    path.write_text(source[:split] + hook + source[split:], encoding="utf8")
    subprocess.run(
        [*shlex.split(os.environ.get("MAKE", "make")), "-sB", "c"],
        cwd=work,
        check=True,
        timeout=60,
    )
    return work / "build" / "c-server"


class DiskFaults(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.binary = instrument(Path(tmp.name))

    def check(self, fault, reply, *, staged=None, overlap=False):
        with (
            patch.dict(os.environ, STORAGE_FAULT=fault),
            Server(binary=self.binary, limit=1) as s,
        ):
            self.assertEqual(s.request(f"PUT {HASH} 6 0 2", b"ab"), b"OK PART 2\n")
            self.assertEqual(s.request(f"PUT {HASH} 6 2 4", b"cdef"), reply)
            directory = s.root / "alpha"
            part = directory / f"{HASH}.part"
            blob = directory / f"{HASH}.blob"
            if staged is None:
                self.assertEqual(blob.read_bytes(), PAYLOAD)
                self.assertEqual(part.exists(), overlap)
                if overlap:
                    self.assertTrue(blob.samefile(part))
                self.assertEqual(s.request(f"STAT {HASH}"), b"OK DONE 6\n")
            else:
                self.assertEqual(part.read_bytes(), staged)
                self.assertFalse(blob.exists())
                status = f"OK PART {len(staged)}\n".encode()
                self.assertEqual(s.request(f"STAT {HASH}"), status)
                self.assertEqual(s.request(f"GET {HASH} 0 6"), b"ERR MISSING\n")
                if staged == PAYLOAD:
                    self.assertEqual(s.request(f"ABORT {HASH}"), b"OK\n")
                    staged = b""
                start = len(staged)
                remaining = PAYLOAD[start:]
                retry = f"PUT {HASH} 6 {start} {len(remaining)}"
                self.assertEqual(s.request(retry, remaining), b"OK DONE 6\n")
            self.assertEqual(list(directory.iterdir()), [blob])
            self.assertEqual(s.request(f"GET {HASH} 0 6"), b"OK DATA 6 6\nabcdef")
            other = hashlib.sha256(b"x").hexdigest()
            self.assertEqual(s.request(f"PUT {other} 1 0 1", b"x"), b"ERR FULL\n")
        fired = [line for line in s.log.splitlines() if line.startswith(b"injected ")]
        expected = [] if fault == "control" else [f"injected {fault}".encode()]
        self.assertEqual(fired, expected)
        self.assertEqual(
            s.log.splitlines().count(b"ordinary sync fallback"),
            int(fault in {"unsupported", "fallback-io"}),
        )

    def test_sync_policy(self):
        self.check("sync-eintr", b"OK DONE 6\n")
        self.check("unsupported", b"OK DONE 6\n")
        self.check("fallback-io", b"ERR IO\n", staged=b"ab")

    def test_short_operations_and_interrupts(self):
        for fault in [
            "control",
            "read-short",
            "write-short",
            "read-eintr",
            "write-eintr",
        ]:
            with self.subTest(fault=fault):
                self.check(fault, b"OK DONE 6\n")

    def test_failed_initial_append(self):
        for fault in ["initial", "file-sync"]:
            with self.subTest(fault=fault), patch.dict(os.environ, STORAGE_FAULT=fault):
                with Server(binary=self.binary, limit=1) as s:
                    self.assertEqual(
                        s.request(f"PUT {HASH} 6 0 6", PAYLOAD), b"ERR IO\n"
                    )
                    self.assertEqual(s.request(f"STAT {HASH}"), b"ERR MISSING\n")
                    other = hashlib.sha256(b"x").hexdigest()
                    self.assertEqual(
                        s.request(f"PUT {other} 1 0 1", b"x"), b"OK DONE 1\n"
                    )
                self.assertIn(f"injected {fault}".encode(), s.log.splitlines())

    def test_failed_append_and_rollback(self):
        for fault in ["enospc", "write-zero", "file-sync", "rollback"]:
            with self.subTest(fault=fault):
                prefix = b"abc" if fault == "rollback" else b"ab"
                self.check(fault, b"ERR IO\n", staged=prefix)

    def test_failed_publication(self):
        for fault in ["read-error", "link"]:
            with self.subTest(fault=fault):
                self.check(fault, b"ERR IO\n", staged=PAYLOAD)

    def test_ambiguous_commit(self):
        for fault in ["link-sync", "unlink", "final-sync"]:
            with self.subTest(fault=fault):
                self.check(fault, b"ERR IO\n", overlap=fault != "final-sync")


if __name__ == "__main__":
    unittest.main(verbosity=2)
