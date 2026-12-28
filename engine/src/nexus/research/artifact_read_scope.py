"""Read-local immutable registrations, never cached source qualifications.

The schema's diagnostic-authority trigger forbids DataArtifact UPDATE/DELETE,
and its digest is unique. Callers still check every binding, time and original.
Pending ORM writes and changed or expired mapped objects retain the original query.
"""

import asyncio
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, fields
from datetime import datetime
from uuid import UUID

from sqlalchemy import inspect, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import SessionTransaction

from nexus.persistence.models.data import DataArtifact


@dataclass(frozen=True, slots=True)
class ArtifactRegistration:
    id: UUID
    uri: str
    sha256: str
    byte_size: int
    mime_type: str
    schema_version: str
    source: str
    observed_at: datetime
    available_at: datetime
    received_at: datetime
    created_at: datetime


def _reader() -> asyncio.Task[object] | None:
    try:
        return asyncio.current_task()
    except RuntimeError:
        return None


class _Scope:
    def __init__(self, session: AsyncSession, limit: int) -> None:
        self.owner = session
        self.reader = _reader()
        self.limit = limit
        self.active = True
        # ORM projections use a digest. Only a scalar database read may fill
        # the archive slot, even after a modified mapped object was detached.
        self.rows: dict[str | tuple[UUID, str], ArtifactRegistration] = {}
        self.transaction: tuple[SessionTransaction | None, SessionTransaction | None] | None = None


def _transaction(
    session: AsyncSession,
) -> tuple[SessionTransaction | None, SessionTransaction | None]:
    return (session.sync_session.get_transaction(), session.sync_session.get_nested_transaction())


def _usable(session: AsyncSession) -> bool:
    return session.is_active and all(tx is None or tx.is_active for tx in _transaction(session))


_KEY = "nexus_immutable_artifact_read_scope"


@contextmanager
def artifact_read_scope(
    session: AsyncSession, *, max_entries: int = 256, reuse_active: bool = False
) -> Iterator[None]:
    if type(max_entries) is not int or not 1 <= max_entries <= 512:
        raise ValueError("ARTIFACT_READ_SCOPE_LIMIT_INVALID")
    if (
        reuse_active
        and (current := _scope_for_read(session)) is not None
        and current.limit <= max_entries
    ):
        yield
        return
    present, previous = _KEY in session.info, session.info.get(_KEY)
    scope = _Scope(session, max_entries)
    session.info[_KEY] = scope
    try:
        yield
    finally:
        scope.active = False
        scope.rows.clear()
        if present:
            session.info[_KEY] = previous
        else:
            session.info.pop(_KEY, None)


def _scope_for_read(session: AsyncSession) -> _Scope | None:
    scope = session.info.get(_KEY)
    if (
        not isinstance(scope, _Scope)
        or scope.owner is not session
        or not scope.active
        or scope.reader is None
        or scope.reader is not _reader()
    ):
        return None
    current = _transaction(session)
    usable = _usable(session)
    if current != scope.transaction or not usable:
        scope.rows.clear()
        scope.transaction = current
    return scope if usable and not (session.new or session.dirty or session.deleted) else None


def _reuse(
    session: AsyncSession, scope: _Scope, digest: str
) -> DataArtifact | ArtifactRegistration | None:
    row = scope.rows.get(digest)
    if row is None:
        return None
    existing = session.identity_map.get(session.identity_key(DataArtifact, row.id))
    if existing is None:
        return row
    if not isinstance(existing, DataArtifact):
        return None
    state = inspect(existing)
    if (
        state.persistent
        and state.session is session.sync_session
        and not state.modified
        and not state.unloaded
        and not state.expired_attributes
        and all(
            getattr(existing, field.name) == getattr(row, field.name)
            for field in fields(ArtifactRegistration)
        )
    ):
        return existing
    return None


def _remember(scope: _Scope, record: DataArtifact, digest: str) -> None:
    if record.sha256 == digest and len(scope.rows) < scope.limit:
        scope.rows[digest] = ArtifactRegistration(
            **{field.name: getattr(record, field.name) for field in fields(ArtifactRegistration)}
        )


async def read_artifact(
    session: AsyncSession, digest: str
) -> DataArtifact | ArtifactRegistration | None:
    scope = _scope_for_read(session)
    if scope is not None and (record := _reuse(session, scope, digest)) is not None:
        return record
    registration = await session.scalar(select(DataArtifact).where(DataArtifact.sha256 == digest))
    if scope is not None and registration is not None and _scope_for_read(session) is scope:
        _remember(scope, registration, digest)
    return registration


async def prefetch_registrations(session: AsyncSession, digests: Iterable[str]) -> None:
    """Fill the existing scoped cache. Readers still check its owner and each ORM row."""
    from nexus.agents.paper_context import can_reuse_batch_registrations

    if can_reuse_batch_registrations(session):
        await prefetch_artifact_rows(session, digests)


async def prefetch_artifact_rows(session: AsyncSession, digests: Iterable[str]) -> None:
    """Batch immutable rows within the current reader and transaction, never their proofs."""
    scope = _scope_for_read(session)
    if scope is None:
        return
    requested = set(digests)
    missing = requested - scope.rows.keys()
    if len(missing) <= 1 or len(requested) > scope.limit:
        return
    # A long history can fill the scope before the next instrument is read.
    # Drop only unrelated registrations. Later consumers reload them normally.
    overflow = len(scope.rows) + len(missing) - scope.limit
    if overflow > 0:
        from nexus.workbench.history_versions import inputs_supported

        if not inputs_supported(session):
            return
        unrelated = [key for key in scope.rows if key not in requested]
        for key in unrelated[:overflow]:
            del scope.rows[key]
    await read_artifacts(session, missing)


def cached_artifacts(
    session: AsyncSession, digests: Iterable[str]
) -> dict[str, DataArtifact | ArtifactRegistration]:
    """Inspect registrations already loaded in this read, with no SQL fallback."""
    if (scope := _scope_for_read(session)) is None:
        return {}
    return {
        digest: registration
        for digest in digests
        if (registration := _reuse(session, scope, digest)) is not None
    }


async def read_artifacts(
    session: AsyncSession, digests: Iterable[str]
) -> dict[str, DataArtifact | ArtifactRegistration]:
    """Read missing immutable registrations together; never retain a missing digest."""
    scope = _scope_for_read(session)
    requested = set(digests)
    found = (
        {
            digest: registration
            for digest in requested
            if (registration := _reuse(session, scope, digest)) is not None
        }
        if scope is not None
        else {}
    )
    missing = requested - found.keys()
    if missing:
        registrations = await session.scalars(
            select(DataArtifact).where(DataArtifact.sha256.in_(missing))
        )
        reusable_scope = _scope_for_read(session)
        for row in registrations:
            if row.sha256 not in missing:
                continue
            found[row.sha256] = row
            if scope is not None and reusable_scope is scope:
                _remember(scope, row, row.sha256)
    return found


async def read_archive_registrations(
    session: AsyncSession, bindings: Iterable[tuple[UUID, str]]
) -> dict[UUID, ArtifactRegistration]:
    """Fetch immutable scalar registrations without populating the ORM identity map.

    A missing or mapped ID stays on the caller's session.get path. The caller
    still checks custody, cutoff and original bytes after every store await.
    """
    requested = dict(bindings)
    if (
        session.new
        or session.dirty
        or session.deleted
        or any(session.identity_key(DataArtifact, key) in session.identity_map for key in requested)
    ):
        return {}
    scope = _scope_for_read(session)
    found: dict[UUID, ArtifactRegistration] = {}
    if scope is not None:
        for key, digest in requested.items():
            row = scope.rows.get((key, digest))
            if row is not None and row.id == key:
                found[key] = row
    missing = requested.keys() - found.keys()
    if not missing:
        return found
    rows = await session.execute(
        select(
            DataArtifact.id,
            DataArtifact.uri,
            DataArtifact.sha256,
            DataArtifact.byte_size,
            DataArtifact.mime_type,
            DataArtifact.schema_version,
            DataArtifact.source,
            DataArtifact.observed_at,
            DataArtifact.available_at,
            DataArtifact.received_at,
            DataArtifact.created_at,
        ).where(DataArtifact.id.in_(missing))
    )
    if scope is not None and _scope_for_read(session) is not scope:
        scope = None
    for values in rows.mappings():
        record = ArtifactRegistration(**values)
        found[record.id] = record
        if (
            scope is not None
            and len(scope.rows) < scope.limit
            and requested[record.id] == record.sha256
        ):
            scope.rows[record.id, record.sha256] = record
    return found
