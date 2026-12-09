"""Read-local immutable registrations, never cached source qualifications.

The schema's diagnostic-authority trigger forbids DataArtifact UPDATE/DELETE,
and its digest is unique. Callers still check every binding, time and original.
Pending ORM writes and changed or expired mapped objects retain the original query.
"""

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


class _Scope:
    def __init__(self, session: AsyncSession, limit: int) -> None:
        self.owner = session
        self.limit = limit
        self.active = True
        self.rows: dict[str, ArtifactRegistration] = {}
        self.transaction: tuple[SessionTransaction | None, SessionTransaction | None] | None = None


def _transaction(
    session: AsyncSession,
) -> tuple[SessionTransaction | None, SessionTransaction | None]:
    return (session.sync_session.get_transaction(), session.sync_session.get_nested_transaction())


def _usable(session: AsyncSession) -> bool:
    return session.is_active and all(tx is None or tx.is_active for tx in _transaction(session))


_KEY = "nexus_immutable_artifact_read_scope"


@contextmanager
def artifact_read_scope(session: AsyncSession, *, max_entries: int = 256) -> Iterator[None]:
    if type(max_entries) is not int or not 1 <= max_entries <= 512:
        raise ValueError("ARTIFACT_READ_SCOPE_LIMIT_INVALID")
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
    if not isinstance(scope, _Scope) or scope.owner is not session or not scope.active:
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
