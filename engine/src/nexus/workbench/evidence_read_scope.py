"""Bounded reuse of exact versioned bytes during one evidence-reading operation.

This cache stores no validation result. Every caller still validates its own
hash, receipt, time, database binding and policy against the frozen bytes.
"""

import asyncio
import hashlib
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Literal
from urllib.parse import parse_qs, urlsplit

from sqlalchemy.ext.asyncio import AsyncSession

from nexus.market.object_store import (
    ScopedObjectReads,
    _object_key_is_safe,
    _version_id_from_frozen_uri,
    sequential_object_reads,
)
from nexus.ops.pending_probe import trace as pending_probe
from nexus.research.sec_exhibit_storage import ExhibitStore, exhibit_store_factory
from nexus.settings import EngineSettings

_Identity = tuple[Literal["raw", "evidence"], str, str]
_DEFAULT_READER = "nexus_workbench_default_reader"
_BATCH = 4


@dataclass(frozen=True, slots=True)
class _Object:
    identity: _Identity = field(repr=False)
    sha256: str = field(repr=False)


class ObjectManifest(tuple[_Object, ...]):
    """An in-memory inventory of exact versions and digests. No object bodies."""

    __slots__ = ()

    def __repr__(self) -> str:
        return f"ObjectManifest(count={len(self)})"


class _ReadStore:
    def __init__(
        self,
        create_store: Callable[[], ExhibitStore],
        max_bytes: int,
        max_entries: int,
        *,
        wrapped_store: object,
    ) -> None:
        self.create_store = create_store
        self.wrapped_store = wrapped_store
        self.session_id: int | None = None
        self.settings: EngineSettings | None = None
        self.complete = True
        self.pending = 0
        self.verification = asyncio.Lock()
        self.failed_probes: set[_Identity] = set()
        self.source: ExhibitStore | None = None
        self.max_bytes = max_bytes
        self.max_entries = max_entries
        self.bytes = 0
        self.active = True
        self.cache: dict[_Identity, bytes] = {}
        self.fetches: dict[_Identity, asyncio.Future[bool] | None] = {}
        self.digests: dict[_Identity, tuple[bytes, str]] = {}
        self.io = ScopedObjectReads()
        self.workers = tuple(ScopedObjectReads() for _ in range(_BATCH))

    def digest(self, identity: _Identity, body: bytes) -> str:
        # Comparing and republishing a manifest can inspect the very same
        # immutable bytes. A new body or a new operation always gets a new hash.
        previous = self.digests.get(identity)
        if previous is not None and previous[0] is body:
            return previous[1]
        digest = hashlib.sha256(body).hexdigest()
        if self.active and type(body) is bytes and self.cache.get(identity) is body:
            self.digests[identity] = (body, digest)
        return digest

    @property
    def outer(self) -> "_ReadStore":
        return self.wrapped_store.outer if isinstance(self.wrapped_store, _ReadStore) else self

    async def put_if_absent(self, *, key: str, content: bytes) -> str:
        self.outer.complete = False
        raise ValueError("WORKBENCH_READ_ONLY")

    async def read_raw(self, key: str, *, uri: str) -> bytes:
        return await self._read("raw", key, uri)

    async def read_evidence(self, key: str, *, uri: str) -> bytes:
        return await self._read("evidence", key, uri)

    async def _read(self, kind: Literal["raw", "evidence"], key: str, uri: str) -> bytes:
        # Only exact versioned URIs are admitted below. A hit needs no
        # second URL parse, including for nested checks of the same evidence.
        identity: _Identity = (kind, key, uri)
        if self.active and identity in self.outer.failed_probes:
            raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
        if self.active and identity in self.cache:
            return self.cache[identity]
        outer = self.outer
        outer.pending += 1
        try:
            content = await self._load(identity)
            if identity not in self.cache or type(content) is not bytes or not content:
                outer.complete = False
            return content
        except BaseException:
            outer.complete = False
            raise
        finally:
            outer.pending -= 1

    async def _load(self, identity: _Identity) -> bytes:
        if self.session_id is None:
            versions = parse_qs(urlsplit(identity[2]).query).get("versionId", [])
            versioned = len(versions) == 1 and versions[0] not in {"", "null"}
            return await self._fetch(identity, reusable=versioned)
        if not self.active or not _supported(self, identity):
            return await self._fetch(identity, reusable=False)
        # The exact same frozen version can be requested by independent
        # consumers before the first GET completes. Share only successful
        # admissions to this reader's bounded cache, never a task or exception.
        if identity in self.fetches:
            pending = self.fetches[identity]
            if pending is None:
                self.fetches[identity] = pending = asyncio.get_running_loop().create_future()
            fetched = await asyncio.shield(pending)
            if not fetched or not self.active or identity in self.failed_probes:
                raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
            if identity in self.cache:
                return self.cache[identity]
            # A successful read may have exceeded the cache budget. Preserve
            # the normal uncached path for that case, never after a failure.
            return await self._fetch(identity, reusable=False)
        if len(self.cache) + len(self.fetches) >= self.max_entries or self.bytes >= self.max_bytes:
            return await self._fetch(identity, reusable=True)
        self.fetches[identity] = None
        fetched = False
        try:
            body = await self._fetch(identity, reusable=True)
            fetched = type(body) is bytes and bool(body)
            return body
        finally:
            if (pending := self.fetches.pop(identity)) is not None:
                pending.set_result(fetched)

    async def _fetch(self, identity: _Identity, *, reusable: bool) -> bytes:
        kind, key, uri = identity
        if self.source is None:
            self.source = self.create_store()
        method = self.source.read_raw if kind == "raw" else self.source.read_evidence
        # The underlying store verifies namespace, frozen version and size.
        # Exceptions and unversioned reads are never retained.
        if self.active and self.session_id is not None and pending_probe.get() is None:
            with self.io.operation():
                content = await method(key, uri=uri)
        else:
            # Pending probes must prove cleanup of each blocking operation.
            content = await method(key, uri=uri)
        if (
            reusable
            and self.active
            and type(content) is bytes
            and content
            and identity not in self.cache
            and len(self.cache) < self.max_entries
            and self.bytes + len(content) <= self.max_bytes
        ):
            self.cache[identity] = content
            self.bytes += len(content)
        return content


@contextmanager
def evidence_read_scope(
    session: AsyncSession,
    *,
    max_bytes: int = 32 * 1024 * 1024,
    max_entries: int = 512,
    reuse_active: bool = False,
) -> Iterator[None]:
    """Restore the original store on every exit; never persist bytes across reads."""
    present = "sec_exhibit_store" in session.info
    previous = session.info.get("sec_exhibit_store")
    outer = session.info.get(_DEFAULT_READER)
    if isinstance(outer, _ReadStore) and (
        not isinstance(previous, _ReadStore)
        or previous.outer is not outer
        or session.info.get("engine_settings") is not outer.settings
    ):
        outer.complete = False
    if (
        reuse_active
        and isinstance(previous, _ReadStore)
        and previous.active
        and previous.max_bytes <= max_bytes
        and previous.max_entries <= max_entries
    ):
        # Same session/source and no wider budget. Preserve the outer lifetime;
        # a nested historical assembly still verifies all its own bindings.
        try:
            yield
        finally:
            if session.info.get("sec_exhibit_store") is not previous:
                previous.outer.complete = False
        return
    settings = session.info.get("engine_settings")
    if previous is None and (
        not isinstance(settings, EngineSettings) or not settings.object_store_endpoint
    ):
        yield
        return
    reader = _ReadStore(
        exhibit_store_factory(session), max_bytes, max_entries, wrapped_store=previous
    )
    if previous is None and outer is None and isinstance(settings, EngineSettings):
        reader.session_id = id(session)
        reader.settings = settings
        session.info[_DEFAULT_READER] = reader
    session.info["sec_exhibit_store"] = reader
    try:
        yield
    finally:
        reader.active = False
        reader.io.close()
        for worker in reader.workers:
            worker.close()
        reader.digests.clear()
        if session.info.get(_DEFAULT_READER) is reader:
            session.info.pop(_DEFAULT_READER)
        elif session.info.get("sec_exhibit_store") is not reader:
            reader.outer.complete = False
        reader.failed_probes.clear()
        reader.cache.clear()
        reader.bytes = 0
        if present:
            session.info["sec_exhibit_store"] = previous
        else:
            session.info.pop("sec_exhibit_store", None)


def _current_reader(session: AsyncSession) -> _ReadStore | None:
    # An independently bounded nested wrapper reads through the same outer
    # store. Its overflow or failed read invalidates the entire inventory.
    outer = session.info.get(_DEFAULT_READER)
    if not isinstance(outer, _ReadStore) or not outer.active or not outer.complete:
        return None
    if outer.session_id != id(session):
        return None
    current = session.info.get("sec_exhibit_store")
    if (
        not isinstance(current, _ReadStore)
        or not current.active
        or current.outer is not outer
        or outer.settings is None
        or session.info.get("engine_settings") is not outer.settings
    ):
        outer.complete = False
        return None
    return current


def _manifest_reader(session: AsyncSession) -> _ReadStore | None:
    current = _current_reader(session)
    return current if current is not None and not current.outer.pending else None


def _supported(reader: _ReadStore, identity: _Identity) -> bool:
    settings = reader.outer.settings
    if (
        settings is None
        or not settings.object_store_bucket
        or type(identity) is not tuple
        or len(identity) != 3
        or any(type(part) is not str for part in identity)
    ):
        return False
    kind, key, uri = identity
    if (
        kind not in ("raw", "evidence")
        or not key.startswith(f"{kind}/")
        or not _object_key_is_safe(key)
    ):
        return False
    try:
        _version_id_from_frozen_uri(
            uri,
            bucket=settings.object_store_bucket,
            storage_key=f"{settings.object_store_prefix}/{key}",
        )
    except ValueError:
        return False
    return True


def evidence_manifest(session: AsyncSession) -> ObjectManifest | None:
    """Describe the complete current default-store scope, never a partial cache."""
    reader = _manifest_reader(session)
    if reader is None:
        return None
    outer = reader.outer
    if not all(_supported(reader, identity) for identity in outer.cache):
        outer.complete = False
        return None
    return ObjectManifest(
        _Object(identity, outer.digest(identity, body))
        for identity, body in sorted(outer.cache.items())
    )


async def _matches(reader: _ReadStore, entry: _Object) -> bool:
    kind, key, uri = entry.identity
    load = reader.read_raw if kind == "raw" else reader.read_evidence
    return reader.outer.digest(entry.identity, await load(key, uri=uri)) == entry.sha256


async def verify_evidence_manifest(session: AsyncSession, manifest: ObjectManifest) -> bool:
    """Reopen frozen objects in this request. Only storage I/O runs concurrently."""
    reader = _manifest_reader(session)
    if reader is None or type(manifest) is not ObjectManifest or len(manifest) > reader.max_entries:
        return False
    seen: set[_Identity] = set()
    for entry in manifest:
        if (
            type(entry) is not _Object
            or not _supported(reader, entry.identity)
            or entry.identity in seen
            or type(entry.sha256) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", entry.sha256)
        ):
            return False
        seen.add(entry.identity)
    async with reader.outer.verification:
        if _manifest_reader(session) is not reader:
            return False
        # Keep at most four storage reads in flight. A large original must
        # not stall the other slots. Never hand a database query to a worker.
        remaining = iter(manifest)
        failed = False
        stopped = False

        async def verify_next(index: int) -> None:
            # Consecutive groups share up to four I/O threads, never tasks
            # or database work. Probes retain per-operation cleanup.
            with (
                sequential_object_reads()
                if pending_probe.get() is not None
                else reader.outer.workers[index].operation(reuse_completed=True)
            ):
                await consume()

        async def consume() -> None:
            nonlocal stopped, failed
            while not stopped:
                if _current_reader(session) is not reader:
                    stopped = True
                    return
                entry = next(remaining, None)
                if entry is None:
                    return
                try:
                    if not await _matches(reader, entry):
                        stopped = True
                except (Exception, asyncio.CancelledError) as error:
                    # Publish each failure before a sibling or caller can cancel us.
                    # No retry of this version in another mode of the same request.
                    reader.outer.failed_probes.add(entry.identity)
                    reader.outer.complete = False
                    stopped = failed = True
                    if isinstance(error, asyncio.CancelledError):
                        raise

        results = await asyncio.gather(
            *(verify_next(i) for i in range(min(len(manifest), _BATCH))),
            return_exceptions=True,
        )
        for result in results:
            if isinstance(result, BaseException):
                raise result
        if failed:
            raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED") from None
        return not stopped and _manifest_reader(session) is reader


def can_group_originals(session: AsyncSession, store: ExhibitStore) -> bool:
    """Only the workbench owner in its read-only repeatable-read transaction."""
    if not isinstance(store, _ReadStore) or store.session_id != id(session):
        return False
    from nexus.agents.paper_context import current_daily_sec_parses
    from nexus.paper.history_seal import terminal_proof_read_session
    from nexus.workbench.history_versions import inputs_supported

    return (
        terminal_proof_read_session.get() is session
        and pending_probe.get() is None
        and _manifest_reader(session) is store
        and inputs_supported(session)
        and current_daily_sec_parses(session) is not None
    )


async def prefetch_bound_originals(
    session: AsyncSession,
    store: ExhibitStore,
    bindings: tuple[tuple[str, str, int], ...],
    *,
    kind: Literal["raw", "evidence"] = "raw",
) -> None:
    """Read only the required, registered versioned originals of one frozen group.

    This is a byte lookup. Callers still perform all ordered registration, time,
    content and receipt checks, even when every original was already cached.
    """
    from nexus.agents.paper_context import current_daily_sec_parses

    if (
        not 2 <= len(bindings) <= _BATCH
        or not isinstance(store, _ReadStore)
        or not can_group_originals(session, store)
    ):
        return
    owner = current_daily_sec_parses(session)
    remaining = []
    size = 0
    prefix = f"/{kind}/"
    for uri, digest, length in bindings:
        try:
            path = urlsplit(uri).path
        except ValueError:
            return
        if prefix not in path or type(length) is not int or length <= 0:
            return
        key: _Identity = (kind, f"{kind}/" + path.split(prefix, 1)[1], uri)
        if key not in store.cache:
            remaining.append(_Object(key, digest))
            size += length
    if (
        len(remaining) < 2
        or len(remaining) + len(store.cache) > store.max_entries
        or size + store.bytes > store.max_bytes
    ):
        return
    # Reject invalid bindings before *any* GET. Never retry a failed or partial
    # group. The original readers consume the same bytes via the normal cache.
    if len({item.identity for item in remaining}) != len(remaining) or not all(
        _supported(store, item.identity) and re.fullmatch(r"[0-9a-f]{64}", item.sha256)
        for item in remaining
    ):
        return
    if (
        not await verify_evidence_manifest(session, ObjectManifest(remaining))
        or not can_group_originals(session, store)
        or current_daily_sec_parses(session) is not owner
        or any(item.identity not in store.cache for item in remaining)
    ):
        store.complete = False
        raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
