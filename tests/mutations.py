"""Require a passing baseline and a specific wire-level failure per C mutation."""

import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent

# Fault, unique expression, replacement, affected test and exact reply pair.
FAULTS = [
    (
        "accept damaged bytes",
        "strcmp(t->hash, hex) == 0 ? DONE : DIGEST",
        "DONE",
        "digest_failure_releases_slot",
        b"OK DONE 6\n",
        b"ERR DIGEST\n",
    ),
    (
        "accept a stale offset",
        "current != t->offset",
        "current < t->offset",
        "kill_after_both_acknowledgements",
        b"OK PART 256\n",
        b"ERR OFFSET\n",
    ),
    (
        "leak a discarded slot",
        "tenant->used--;",
        "tenant->used += 0;",
        "digest_failure_releases_slot",
        b"ERR FULL\n",
        b"OK DONE 6\n",
    ),
    (
        "forget staged objects on restart",
        "tenant->used = used;",
        "tenant->used = 0;",
        "quota_and_isolation_after_restart",
        b"OK DONE 5\n",
        b"ERR FULL\n",
    ),
    (
        "admit an extra object",
        "tenant->used >= capacity",
        "tenant->used > capacity",
        "interrupted_link_cleanup_counts_once",
        b"OK DONE 5\n",
        b"ERR FULL\n",
    ),
    (
        "truncate a range at the last byte",
        "t->size = t->total - t->offset;",
        "t->size = t->total - t->offset - 1;",
        "kill_after_both_acknowledgements",
        b"OK DATA 257 1\n\xff",
        b"OK DATA 257 2\n\xff\x00",
    ),
]


def check(work, source, tests):
    (work / "c" / "storage.c").write_text(source, encoding="utf8")
    # Always compile the requested source, even on coarse timestamp filesystems.
    subprocess.run(
        [*shlex.split(os.environ.get("MAKE", "make")), "-sB", "c"],
        cwd=work,
        check=True,
        timeout=60,
    )
    names = [f"test_storage.Storage.test_{name}" for name in tests]
    return subprocess.run(
        [sys.executable, "-B", "-m", "unittest", *names],
        cwd=HERE,
        check=False,
        env={
            **os.environ,
            "SERVER": str(work / "build" / "c-server"),
            "PYTHON_COLORS": "0",
        },
        text=True,
        capture_output=True,
        timeout=45,
    )


def main():
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        shutil.copytree(ROOT / "c", work / "c")
        shutil.copyfile(ROOT / "Makefile", work / "Makefile")
        source = (work / "c" / "storage.c").read_text(encoding="utf8")
        names = sorted({name for _, _, _, name, _, _ in FAULTS})
        baseline = check(work, source, names)
        if baseline.returncode or f"Ran {len(names)} tests" not in baseline.stderr:
            raise RuntimeError(f"baseline failed: {baseline.stderr}")
        for fault, old, new, name, observed, expected in FAULTS:
            if source.count(old) != 1:
                raise RuntimeError(f"{fault}: expected one injection site")
            result = check(work, source.replace(old, new), [name])
            signature = f"AssertionError: {observed!r} != {expected!r}"
            if (
                result.returncode != 1
                or signature not in result.stderr.splitlines()
                or "FAILED (failures=1)" not in result.stderr.splitlines()
            ):
                raise RuntimeError(f"{fault}: unexpected test result {result!r}")
            print(f"Rejected fault '{fault}' in test_{name}")


if __name__ == "__main__":
    main()
