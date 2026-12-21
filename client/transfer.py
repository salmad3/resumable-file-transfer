"""Resumable uploads and verified, no-clobber downloads."""

import hashlib
import os
import re
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path

from .transport import ProtocolError, ServerError, Transport

CHUNK = 1 << 20
MAX_SIZE = 64 * CHUNK


@dataclass(frozen=True)
class Status:
    sha256: str
    size: int
    state: str


def check_chunk(chunk: int) -> None:
    if not isinstance(chunk, int) or not 4096 <= chunk <= CHUNK:
        raise ValueError("chunk size must be between 4096 and 1048576 bytes")


def verified_size(status: Status, total: int) -> Status:
    if status.state != "done" or status.size != total:
        raise ProtocolError("server did not confirm the completed object")
    return status


def check_digest(digest: str) -> None:
    if not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("expected a SHA-256 digest of 64 lowercase hex digits")


def parse_status(digest: str, header: str) -> Status:
    match = re.fullmatch(r"OK (DONE|PART) (0|[1-9][0-9]{0,7})", header)
    if not match or int(match[2]) > MAX_SIZE:
        raise ProtocolError("invalid status")
    return Status(digest, int(match[2]), match[1].lower())


class Client(Transport):
    def stat(self, digest: str) -> Status:
        check_digest(digest)
        header, _ = self._request(f"STAT {digest}")
        return parse_status(digest, header)

    def abort(self, digest: str) -> None:
        check_digest(digest)
        header, _ = self._request(f"ABORT {digest}")
        if header != "OK":
            raise ProtocolError("invalid abort reply")

    def put(self, source: Path, *, chunk: int = CHUNK) -> Status:
        """Hash one snapshot, then resume from the server's reported offset."""
        check_chunk(chunk)
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(source, flags), "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_SIZE:
                raise ValueError("expected a regular file of at most 64 MiB")
            total = info.st_size
            checksum = hashlib.sha256()
            for _ in range(0, total, CHUNK):
                checksum.update(stream.read(CHUNK))
            if stream.tell() != total or stream.read(1):
                raise ValueError("source size changed while hashing")
            digest = checksum.hexdigest()
            try:
                status = self.stat(digest)
            except ServerError as exc:
                if exc.code != "MISSING":
                    raise
                offset = 0
            else:
                if status.state == "done":
                    return verified_size(status, total)
                offset = status.size
                if offset >= total:
                    raise ValueError(
                        f"check for an active writer before running abort {digest}"
                    )

            stream.seek(offset)
            while True:  # An empty object still needs a PUT.
                length = min(chunk, total - offset)
                block = stream.read(length)
                current = os.fstat(stream.fileno())
                if (
                    len(block) != length
                    or current.st_mtime_ns != info.st_mtime_ns
                    or current.st_size != total
                ):
                    raise ValueError("source changed while uploading")
                try:
                    header, _ = self._request(
                        f"PUT {digest} {total} {offset} {length}", block
                    )
                except ServerError as exc:
                    if exc.code != "EXISTS":
                        raise
                    # A concurrent writer may have finished after our STAT.
                    return verified_size(self.stat(digest), total)
                offset += length
                status = parse_status(digest, header)
                if status.size != offset or (status.state == "done") != (
                    offset == total
                ):
                    raise ProtocolError("unexpected upload offset or state")
                if offset == total:
                    return status

    def get(self, digest: str, destination: Path, *, chunk: int = CHUNK) -> Status:
        """Expose a new destination only after verifying the complete object."""
        check_digest(digest)
        check_chunk(chunk)
        destination = Path(destination)
        if os.path.lexists(destination):
            raise FileExistsError(f"destination already exists: {destination}")
        fd, stage = tempfile.mkstemp(dir=destination.parent, prefix=".download-")
        try:
            with os.fdopen(fd, "wb") as stream:
                offset = 0
                total = None
                checksum = hashlib.sha256()
                while total is None or offset < total:
                    header, data = self._request(f"GET {digest} {offset} {chunk}")
                    # The transport has already checked the data header.
                    size = int(header.split(" ")[2])
                    if total is None:
                        total = size
                    if (
                        size != total
                        or size > MAX_SIZE
                        or len(data) != min(chunk, total - offset)
                    ):
                        raise ProtocolError("inconsistent download length")
                    stream.write(data)
                    checksum.update(data)
                    offset += len(data)
                if checksum.hexdigest() != digest:
                    raise ProtocolError("download digest mismatch")
                stream.flush()
                os.fsync(stream.fileno())
            os.link(stage, destination)
        finally:
            os.unlink(stage)
        directory = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        return Status(digest, offset, "done")
