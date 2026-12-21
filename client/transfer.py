"""Resumable uploads and verified, no-clobber downloads."""

import hashlib
import os
import re
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from .transport import ProtocolError, ServerError, Transport, WriteReplyError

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


def check_source(
    source: Path,
    stream: BinaryIO,
    initial: os.stat_result,
    progress: Status | None = None,
) -> None:
    current = os.fstat(stream.fileno())
    try:
        same_path = os.path.samestat(initial, os.lstat(source))
    except FileNotFoundError:
        same_path = False
    if not same_path:
        message = "source path changed while uploading"
    elif (current.st_size, current.st_mtime_ns, current.st_ctime_ns) != (
        initial.st_size,
        initial.st_mtime_ns,
        initial.st_ctime_ns,
    ):
        message = "source changed while uploading"
    else:
        return
    if progress is not None:
        message += (
            f". Last confirmed offset {progress.size}. Run stat {progress.sha256}"
            " to check the original upload"
        )
    raise ValueError(message)


def check_digest(digest: str) -> None:
    if not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("expected a SHA-256 digest of 64 lowercase hex digits")


def parse_status(
    digest: str, header: str, *, error: type[ProtocolError] = ProtocolError
) -> Status:
    match = re.fullmatch(r"OK (DONE|PART) (0|[1-9][0-9]{0,7})", header)
    if not match or int(match[2]) > MAX_SIZE:
        raise error("invalid status")
    return Status(digest, int(match[2]), match[1].lower())


class IntegrityError(ProtocolError):
    """The received object does not match its content digest."""


class Client(Transport):
    def stat(self, digest: str) -> Status:
        check_digest(digest)
        header, _ = self._request(f"STAT {digest}")
        return parse_status(digest, header)

    def abort(self, digest: str) -> None:
        check_digest(digest)
        header, _ = self._request(f"ABORT {digest}")
        if header != "OK":
            raise WriteReplyError("invalid abort reply")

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
            check_source(source, stream, info)
            digest = checksum.hexdigest()
            try:
                status = self.stat(digest)
            except ServerError as exc:
                if exc.code != "MISSING":
                    raise
                offset = 0
                status = None
            else:
                if status.state == "done":
                    self._confirm_existing(status, total, chunk)
                    check_source(source, stream, info, status)
                    return status
                offset = status.size
                if offset >= total:
                    raise ValueError(
                        f"check for an active writer before running abort {digest}"
                    )

            stream.seek(offset)
            while True:  # An empty object still needs a PUT.
                length = min(chunk, total - offset)
                block = stream.read(length)
                check_source(source, stream, info, status)
                if len(block) != length:
                    raise ValueError("source changed while uploading")
                try:
                    header, _ = self._request(
                        f"PUT {digest} {total} {offset} {length}", block
                    )
                except ServerError as exc:
                    if exc.code != "EXISTS":
                        raise
                    # A concurrent writer may have finished after our STAT.
                    status = self.stat(digest)
                    self._confirm_existing(status, total, chunk)
                    check_source(source, stream, info, status)
                    return status
                offset += length
                status = parse_status(digest, header, error=WriteReplyError)
                if status.size != offset or (status.state == "done") != (
                    offset == total
                ):
                    raise WriteReplyError("unexpected upload offset or state")
                if offset == total:
                    check_source(source, stream, info, status)
                    return status

    def _confirm_existing(self, status: Status, total: int, chunk: int) -> None:
        if status.state != "done" or status.size != total:
            raise ProtocolError("server did not confirm the completed object")
        # A matching published length cannot detect damage since publication.
        self._read_verified(status.sha256, chunk, expected_size=total)

    def _read_verified(
        self,
        digest: str,
        chunk: int,
        *,
        output: BinaryIO | None = None,
        expected_size: int | None = None,
    ) -> Status:
        offset = 0
        checksum = hashlib.sha256()
        while True:  # Empty objects also need a GET.
            header, data = self._request(f"GET {digest} {offset} {chunk}")
            size = int(header.split(" ")[2])
            if expected_size is None:
                expected_size = size
            if (
                size != expected_size
                or size > MAX_SIZE
                or len(data) != min(chunk, size - offset)
            ):
                raise ProtocolError("inconsistent download length")
            if output is not None:
                output.write(data)
            checksum.update(data)
            offset += len(data)
            if offset == size:
                break
        if checksum.hexdigest() != digest:
            raise IntegrityError(f"download digest mismatch for {digest}")
        return Status(digest, offset, "done")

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
                status = self._read_verified(digest, chunk, output=stream)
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
        return status
