"""Isolate the sync primitive in Go with paired, disposable macOS runs."""

import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTROL = """
// Test-only comparison on disposable data. Never included by the main build.
func plainSync(f *os.File) error {
    var err error
    rc, controlErr := f.SyscallConn()
    if controlErr != nil { return controlErr }
    controlErr = rc.Control(func(fd uintptr) {
        for {
            err = syscall.Fsync(int(fd))
            if err != syscall.EINTR { break }
        }
    })
    if controlErr != nil { return controlErr }
    return err
}
"""


def build(temp):
    work = temp / "go"
    shutil.copytree(ROOT / "go", work)
    service = work / "service.go"
    original = service.read_text()
    variant, count = re.subn(r"\b(fd|f|s\.lock)\.Sync\(\)", r"plainSync(\1)", original)
    if count < 5 or ".Sync()" in variant:
        raise RuntimeError("sync call sites changed, inspect the control")
    for label, data in (("native", original), ("plain", variant + CONTROL)):
        service.write_text(data)
        subprocess.run(
            ["go", "build", "-trimpath", "-o", temp / label, "."], cwd=work, check=True
        )
    return count


def run(temp, label):
    cmd = [
        sys.executable,
        "-B",
        "bench/scale.py",
        "--tenants",
        "256",
        "--workers",
        "16",
        "--headers",
        "0",
        "--rounds",
        "1",
    ]
    return json.loads(
        subprocess.check_output(
            cmd, cwd=ROOT, env={**os.environ, "SERVER": str(temp / label)}
        )
    )


def main():
    if platform.system() != "Darwin":
        raise SystemExit("this control is specific to Go on macOS")
    with tempfile.TemporaryDirectory() as directory:
        temp = Path(directory)
        version = subprocess.check_output(["go", "version"], cwd=ROOT / "go", text=True)
        sites = build(temp)
        trials = []
        for i in range(4):
            order = ("native", "plain") if i % 2 == 0 else ("plain", "native")
            for label in order:
                trials.append(run(temp, label))
        print(
            json.dumps(
                {"toolchain": version.strip(), "sites": sites, "trials": trials},
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
