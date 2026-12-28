"""Bounded, disposable workbench checkpoints scoped to one local API installation."""

import fcntl
import hmac
import os
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from secrets import token_bytes
from tempfile import gettempdir

from nexus.settings import EngineSettings

MAX_BYTES = 2 * 1024 * 1024
_FILE = "settlement.v1"
_INVALID = "conflict"
_TICKET_SIZE = 32
_PENDING = b"pending "
_SIGNED = b"complete "
_DOMAIN = b"NEXUS/workbench/local-display/1\0"


@contextmanager
def _private_directory(*, invalidate_on_conflict: bool = False, lock: bool = True) -> Iterator[int]:
    path = os.path.join(gettempdir(), f"nexus-workbench-{os.geteuid()}")
    try:
        os.mkdir(path, 0o700)
    except FileExistsError:
        pass
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise PermissionError
        # Serialize only short local file operations. Never hold a lock while
        # reading PG, original objects or awaiting an application coroutine.
        try:
            if lock:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if invalidate_on_conflict:
                # A failed newer begin must also defeat an older in-flight
                # publisher. The next exclusive consumer discards both.
                _invalidate(fd)
            raise
        yield fd
    finally:
        os.close(fd)


def _invalidate(directory: int) -> None:
    try:
        os.close(
            os.open(
                _INVALID,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=directory,
            )
        )
    except FileExistsError:
        pass


def _invalid(directory: int) -> bool:
    try:
        os.stat(_INVALID, dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return False
    return True


def _safe(fd: int) -> bool:
    info = os.fstat(fd)
    return (
        stat.S_ISREG(info.st_mode)
        and info.st_uid == os.geteuid()
        and info.st_nlink == 1
        and stat.S_IMODE(info.st_mode) == 0o600
    )


def _load(directory: int, *, header: bool = False) -> bytes:
    try:
        fd = os.open(_FILE, os.O_NOFOLLOW | os.O_NONBLOCK | os.O_RDONLY, dir_fd=directory)
    except FileNotFoundError:
        return b""
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not _safe(fd):
            raise PermissionError
        if info.st_size > MAX_BYTES + 128:
            return b""
        return stream.read(len(_SIGNED) + _TICKET_SIZE if header else MAX_BYTES + 129)


def _replace(directory: int, payload: bytes) -> None:
    tmp = token_bytes(16).hex()
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, _FILE, src_dir_fd=directory, dst_dir_fd=directory)
    finally:
        try:
            os.unlink(tmp, dir_fd=directory)
        except FileNotFoundError:
            pass


@dataclass(frozen=True, repr=False)
class Checkpoint:
    key: bytes

    def begin(self) -> tuple[bytes | None, bytes | None]:
        """Consume once before projection. An interrupted read leaves no reusable record."""
        ticket = token_bytes(_TICKET_SIZE)
        try:
            with _private_directory(invalidate_on_conflict=True) as d:
                # Clear a previous collision only after consuming its record.
                # A collision later in this section poisons the new ticket.
                try:
                    os.replace(_INVALID, _FILE, src_dir_fd=d, dst_dir_fd=d)
                except FileNotFoundError:
                    pass
                try:
                    raw = _load(d)
                    _replace(d, _PENDING + ticket)
                except OSError:
                    _invalidate(d)
                    raise
        except OSError:
            return None, None
        if raw.startswith(_SIGNED):
            start = len(_SIGNED)
            prior = raw[start : start + _TICKET_SIZE]
            pos = start + _TICKET_SIZE
            tag, body = raw[pos : pos + 32], raw[pos + 32 :]
            if len(body) <= MAX_BYTES and hmac.compare_digest(
                tag, hmac.digest(self.key, prior + body, "sha256")
            ):
                return ticket, body
        return ticket, None

    def current(self, ticket: bytes) -> bool:
        try:
            with _private_directory() as d:
                return not _invalid(d) and _load(d, header=True) == _SIGNED + ticket
        except OSError:
            return False

    def revoke(self, ticket: bytes) -> None:
        # Invalidate only the inode we actually inspected. A concurrent
        # publisher replaces the path with a different inode. An old review
        # must never poison another process's successful, newer publication.
        try:
            with _private_directory(lock=False) as d:
                fd = os.open(_FILE, os.O_NOFOLLOW | os.O_NONBLOCK | os.O_RDWR, dir_fd=d)
                with os.fdopen(fd, "r+b", buffering=0) as stream:
                    if _safe(fd) and stream.read(len(_SIGNED) + _TICKET_SIZE) == _SIGNED + ticket:
                        stream.truncate(0)
        except OSError:
            pass

    def publish(self, ticket: bytes | None, body: bytes) -> bool:
        if ticket is None or len(ticket) != _TICKET_SIZE or not 0 < len(body) <= MAX_BYTES:
            return False
        signed = _SIGNED + ticket + hmac.digest(self.key, ticket + body, "sha256") + body
        try:
            with _private_directory() as d:
                if _invalid(d) or _load(d) != _PENDING + ticket:
                    return False
                _replace(d, signed)
                return not _invalid(d)
        except OSError:
            return False


def checkpoint(settings: object, revision: str | None) -> Checkpoint | None:
    if (
        not isinstance(settings, EngineSettings)
        or not revision
        or settings.release_revision != revision
    ):
        return None
    secret = settings.engine_hmac_current_secret
    if not secret or secret.get_secret_value().strip() in {"", "fixture-engine-hmac-secret"}:
        return None
    key = hmac.digest(secret.get_secret_value().encode(), _DOMAIN + revision.encode(), "sha256")
    return Checkpoint(key)
