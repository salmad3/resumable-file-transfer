"""Prepare a Debian 13 PostgreSQL template for the Apple silicon drill."""

import argparse
import os
import subprocess
import tempfile
from pathlib import Path

from guests import command, qemu, require_space, seed

CLOUD_CONFIG = """#cloud-config
runcmd:
  - |
    set -eu
    export DEBIAN_FRONTEND=noninteractive
    trap 'poweroff' EXIT
    sed -i 's|http://deb.|https://deb.|g;s|http://security.|https://security.|g' /etc/apt/sources.list.d/*.sources
    apt-get -o Acquire::Retries=2 update
    apt-get -y -o Acquire::Retries=2 --no-install-recommends install postgresql-17
    pg_dropcluster --stop 17 main
    systemctl disable postgresql
    apt-get clean
    cloud-init clean --logs --machine-id --seed
    rm -f /etc/ssh/ssh_host_*
    echo TEMPLATE_READY >/dev/ttyAMA0
"""


def prepare(source, firmware, directory):
    require_space(directory, 6)
    config = directory / "seed"
    config.mkdir()
    (config / "meta-data").write_text("instance-id: template\n")
    (config / "user-data").write_text(CLOUD_CONFIG)
    iso = directory / "seed.iso"
    seed(config, iso)
    disk = directory / "base.qcow2"
    command(
        "qemu-img", "create", "-f", "qcow2", "-F", "qcow2", "-b", source, disk, "16G"
    )
    args = qemu(disk, iso, firmware) + [
        "-serial",
        "stdio",
        "-netdev",
        "user,id=mg",
        "-device",
        "virtio-net-pci,netdev=mg,romfile=",
    ]
    with (directory / "console").open("wb") as log:
        subprocess.run(
            args, check=True, stdin=subprocess.DEVNULL, stdout=log, timeout=900
        )
    if b"TEMPLATE_READY" not in (directory / "console").read_bytes().splitlines():
        raise RuntimeError("template installation failed")
    standalone = directory / "template.qcow2"
    subprocess.run(
        ["qemu-img", "convert", "-O", "qcow2", disk, standalone],
        timeout=120,
        check=True,
    )
    with standalone.open("rb") as stream:
        os.fsync(stream.fileno())
    return standalone


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--debian", type=Path, required=True)
    parser.add_argument("--firmware", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    options = parser.parse_args()
    if options.output.exists():
        parser.error("choose a new template path")
    with tempfile.TemporaryDirectory(dir=options.output.resolve().parent) as tmp:
        disk = prepare(
            options.debian.resolve(strict=True),
            options.firmware.resolve(strict=True),
            Path(tmp),
        )
        os.link(disk, options.output)


if __name__ == "__main__":
    main()
