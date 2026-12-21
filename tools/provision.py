"""Create a fresh directory with one local test credential per principal."""

import argparse
import os
import re
import secrets
import shutil
from hashlib import sha256
from pathlib import Path


def private_file(path: Path):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    return os.fdopen(fd, "w", encoding="ascii")


def provision(base: Path, accounts: list[str]) -> None:
    if not 1 <= len(accounts) <= 65536 or len(set(accounts)) != len(accounts):
        raise ValueError("supply 1 to 65536 distinct tenant/principal pairs")
    if not all(re.fullmatch("[a-z0-9_-]{1,64}/[a-z0-9_-]{1,64}", a) for a in accounts):
        raise ValueError(
            "expected tenant/principal with lowercase letters, digits, _ or -"
        )
    # Reserve a new directory. A failed setup must never remove a pre-existing tree.
    base.mkdir(mode=0o700)
    try:
        (base / "data").mkdir(mode=0o700)
        (base / "keys").mkdir(mode=0o700)
        pending = base / ".pending"
        with private_file(pending) as manifest:
            for account in accounts:
                tenant, owner = account.split("/")
                folder = base / "keys" / tenant
                folder.mkdir(mode=0o700, exist_ok=True)
                secret = secrets.token_hex(32)
                with private_file(folder / f"{owner}.key") as key:
                    key.write(secret + "\n")
                digest = sha256(secret.encode("ascii")).hexdigest()
                manifest.write(f"{digest} {tenant} {owner}\n")
        pending.rename(base / "accounts")
    except BaseException:
        shutil.rmtree(base)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("accounts", nargs="+", metavar="TENANT/PRINCIPAL")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        provision(args.directory, args.accounts)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
