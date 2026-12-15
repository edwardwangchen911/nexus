"""Recheck inputs of already released history for workbench display only.

One bounded witness per engine. It is never consulted by admission, execution,
the monitor, a request writer, or cost accounting. A fresh request still selects
cycles, reads events, members, jobs and live leases, and verifies object bytes.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING
from uuid import UUID
from weakref import WeakKeyDictionary

from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.paper_context import current_daily_sec_parses
from nexus.backtest.universe import _SEED
from nexus.paper.history_seal import terminal_proof_read_session
from nexus.settings import EngineSettings
from nexus.workbench.evidence_read_scope import (
    ObjectManifest,
    evidence_manifest,
    verify_evidence_manifest,
)
from nexus.workbench.history_versions import Versions, inputs_supported, read_versions

if TYPE_CHECKING:
    from nexus.monitoring.source_qualification import QualifiedSource


# Views and functions can read diagnostic references without mentioning them
# in client SQL. Verify held relation locks before, during and after warm reuse.
_WINDOW_CLOCK = text("""
    SELECT CASE WHEN NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_locks
        WHERE pid=pg_backend_pid() AND granted AND locktype='relation'
          AND relation='public.portfolio_diagnostic_evidence_refs'::regclass
    ) THEN clock_timestamp() END
""").execution_options(nexus_history_versions=True)


@dataclass(frozen=True, repr=False)
class CandidateBinding:
    """Exact identity of a positive display-only context-to-cycle check."""

    cycle: UUID
    manifest: str
    run: UUID
    snapshot: UUID
    instrument: UUID
    decision: datetime


@dataclass(frozen=True, repr=False)
class _Witness:
    account: UUID
    settings: bytes
    at: datetime
    versions: Versions
    objects: ObjectManifest
    released: frozenset[UUID]
    manual: frozenset[UUID]
    bindings: frozenset[CandidateBinding]


_last: WeakKeyDictionary[Engine, _Witness] = WeakKeyDictionary()
_lock = Lock()


@dataclass(repr=False)
class HistoryDelta:
    engine: Engine
    owner: object
    account: UUID
    settings: bytes
    at: datetime
    versions: Versions
    released: set[UUID] = field(default_factory=set)
    manual: set[UUID] = field(default_factory=set)
    bindings: set[CandidateBinding] = field(default_factory=set)

    @property
    def size(self) -> int:
        return len(self.manual) + len(self.released) + len(self.bindings)

    def active(self, session: AsyncSession) -> bool:
        return (
            current_daily_sec_parses(session) is self.owner
            and terminal_proof_read_session.get() is session
            and session.get_bind() is self.engine
            and inputs_supported(session)
        )

    async def within_window(self, session: AsyncSession) -> bool:
        clock = await session.scalar(_WINDOW_CLOCK)
        if (
            not isinstance(clock, datetime)
            or self.versions.clock.date() != clock.date()
            or self.versions.clock > clock
            or self.versions.next_clock is not None
            and clock >= self.versions.next_clock
            or not self.active(session)
        ):
            return False
        # A new request must be later than the last validated instant, not
        # merely later than the start of the original proof.
        self.versions = replace(self.versions, clock=clock)
        return True

    async def remember(self, session: AsyncSession) -> None:
        if not (self.released or self.manual) or not self.active(session):
            return
        objects = evidence_manifest(session)
        if objects is None or not await self.within_window(session):
            return
        witness = _Witness(
            self.account,
            self.settings,
            self.at,
            self.versions,
            objects,
            frozenset(self.released),
            frozenset(self.manual),
            frozenset(self.bindings),
        )
        with _lock:
            previous = _last.get(self.engine)
            if previous is None or previous.at <= self.at:
                _last[self.engine] = witness


async def history_delta(session: AsyncSession, account: UUID, now: datetime) -> HistoryDelta | None:
    if terminal_proof_read_session.get() is not session:
        return None
    owner = current_daily_sec_parses(session)
    settings = session.info.get("engine_settings")
    engine = session.get_bind()
    if (
        owner is None
        or not inputs_supported(session)
        or not isinstance(settings, EngineSettings)
        or not isinstance(engine, Engine)
        or engine.dialect.name != "postgresql"
        or evidence_manifest(session) is None
    ):
        return None
    # Historical owner checks also hash the packaged research intent schemas.
    sources = sha256(settings.model_dump_json().encode())
    try:
        schemas = sorted(
            (Path(__file__).resolve().parents[4] / "contracts/agent").glob(
                "research-intent-*.schema.json"
            )
        )
        if not schemas:
            return None
        # Listing identity checks also read the packaged instrument universe.
        for source in (*schemas, _SEED):
            sources.update(source.name.encode())
            sources.update(sha256(source.read_bytes()).digest())
    except OSError:
        return None
    config = sources.digest()
    versions = await read_versions(session, now)
    if versions is None:
        return None
    state = HistoryDelta(engine, owner, account, config, now, versions)
    with _lock:
        prior = _last.get(engine)
    if (
        prior is not None
        and prior.account == account
        and prior.settings == config
        and prior.at <= now
        and prior.at.date() == now.date()
        and versions.unchanged(prior.versions, now)
        and state.active(session)
        and await verify_evidence_manifest(session, prior.objects)
        and await state.within_window(session)
    ):
        state.released.update(prior.released)
        state.manual.update(prior.manual)
        state.bindings.update(prior.bindings)
    return state


_display: ContextVar[tuple["HistoryRead", str] | None] = ContextVar(
    "historical_display", default=None
)


@dataclass
class HistoryRead:
    """Open at most once, and only if at least one historical candidate exists."""

    delta: HistoryDelta | None = None
    started: bool = False
    initial: int = 0
    used: set[str] = field(default_factory=set)

    # Only during this read. In particular, neither ORM instances nor a model
    # or price decision can enter the cross-request witness.
    parents: dict[tuple[UUID, UUID, UUID, datetime], tuple[bytes, "QualifiedSource"]] = field(
        default_factory=dict, repr=False
    )

    @contextmanager
    def display(self, mode: str, *, eligible: bool = True) -> Iterator[None]:
        token = _display.set((self, mode) if eligible and self.delta is not None else None)
        try:
            yield
        finally:
            _display.reset(token)

    async def open(
        self, session: AsyncSession, account: UUID, now: datetime
    ) -> HistoryDelta | None:
        if not self.started:
            self.started = True
            self.delta = await history_delta(session, account, now)
            if self.delta is not None:
                self.initial = self.delta.size
        if self.delta is None or not self.delta.active(session):
            return None
        return self.delta

    async def finish(self, session: AsyncSession) -> bool:
        # A price or cleanup boundary can fall between two modes even when the
        # snapshot is unchanged. Check after the last use, including warm reads.
        self.parents.clear()
        if self.delta is None:
            return not self.used
        if self.used and not await self.delta.within_window(session):
            return False
        if self.delta.size > self.initial:
            await self.delta.remember(session)
        return True


def historical_display(session: AsyncSession, cutoff: datetime) -> HistoryRead | None:
    """Only a historical activity display whose clock is checked again on exit."""
    active = _display.get()
    if active is None:
        return None
    history, mode = active
    state = history.delta
    if (
        state is None
        or not state.active(session)
        or not isinstance(cutoff, datetime)
        or cutoff.utcoffset() is None
        or cutoff > state.at
        or state.at > state.versions.clock
    ):
        return None
    # finish() must reject this display on clock regression, a day or price
    # boundary, a savepoint, a changed owner or an unsupported reader.
    history.used.add(mode)
    return history
