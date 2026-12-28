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
from nexus.workbench.history_checkpoint import Checkpoint, checkpoint
from nexus.workbench.history_versions import (
    _GUARDED_TABLES,
    Versions,
    inputs_supported,
    read_versions,
)

if TYPE_CHECKING:
    from nexus.monitoring.source_qualification import QualifiedSource


# Client SQL may hide a view or function dependency. Use only fixed names
# here, and verify held locks before publication and before/after warm reuse.
_GUARDED_OIDS = ", ".join(f"'public.{name}'::regclass" for name in sorted(_GUARDED_TABLES))
_WINDOW_CLOCK = text(f"""
    SELECT CASE WHEN NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_locks
        WHERE pid=pg_backend_pid() AND granted AND locktype='relation'
          AND relation IN ({_GUARDED_OIDS})
    ) AND current_setting('max_parallel_workers_per_gather') = '0'
    THEN clock_timestamp() END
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
class ManualEvidence:
    """A positive frozen binding. Never a research outcome or an admission."""

    request: UUID
    request_hash: str
    run: UUID
    snapshot: UUID
    instrument: UUID
    decision: datetime
    evidence_hash: str
    prompt_hash: str
    output: UUID
    content_hash: str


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
    evidence: frozenset[ManualEvidence]
    owners: dict[UUID, UUID]
    members: dict[UUID, frozenset[UUID]]


_last: WeakKeyDictionary[Engine, _Witness] = WeakKeyDictionary()
_lock = Lock()


# Only the authenticated RR/RO display can publish or borrow a completed
# review. A failed or superseded full check must not resurrect an older proof.
_completed: WeakKeyDictionary[Engine, _Witness] = WeakKeyDictionary()
_durable: WeakKeyDictionary[Engine, tuple[Checkpoint, bytes]] = WeakKeyDictionary()
_generation: WeakKeyDictionary[Engine, object] = WeakKeyDictionary()


@dataclass(repr=False)
class ReviewRead:
    session: AsyncSession
    engine: Engine
    generation: object
    incremental: bool
    previous: _Witness | None
    pending: _Witness | None = None
    revalidate_full: bool = False
    matched: bool = False
    complete: bool = False

    def current(self) -> bool:
        with _lock:
            return _generation.get(self.engine) is self.generation and (
                not self.incremental
                or self.previous is not None
                and _completed.get(self.engine) is self.previous
                and _disk_current(self.engine)
            )

    def invalidate(self) -> None:
        with _lock:
            if self.incremental and _completed.get(self.engine) is self.previous:
                claim = _durable.pop(self.engine, None)
                # A local event mismatch revokes incremental display, but
                # keeps the sealed inputs for a full recheck of every object.
                if claim is not None and not self.revalidate_full:
                    claim[0].revoke(claim[1])
                _completed.pop(self.engine, None)
                _last.pop(self.engine, None)

    def original_time(self) -> datetime | None:
        if self.incremental and self.previous is not None and self.matched and self.current():
            return self.previous.at
        return None


_visit: ContextVar[ReviewRead | None] = ContextVar("workbench_review", default=None)


def _review(session: AsyncSession) -> ReviewRead | None:
    visit = _visit.get()
    if visit is None or visit.session is not session:
        return None
    return visit


def _disk_current(engine: Engine) -> bool:
    claim = _durable.get(engine)
    return claim is None or claim[0].current(claim[1])


@contextmanager
def review_read(
    session: AsyncSession, *, incremental: bool, revision: str | None = None
) -> Iterator[ReviewRead | None]:
    # Ineligible callers can still run a full read. They never receive an
    # incremental result and cannot publish a completed workbench review.
    if terminal_proof_read_session.get() is not session or not inputs_supported(session):
        yield None
        return
    engine = session.get_bind()
    if not isinstance(engine, Engine) or engine.dialect.name != "postgresql":
        yield None
        return
    store = None if incremental else checkpoint(session.info.get("engine_settings"), revision)
    ticket = None
    with _lock:
        previous = _completed.get(engine)
        if incremental:
            generation = _generation.get(engine)
            if generation is None or previous is None or not _disk_current(engine):
                visit = None
            else:
                visit = ReviewRead(session, engine, generation, True, previous)
        else:
            if store is not None:
                ticket, body = store.begin()
                # The consumed cross-process ticket is authoritative. Never
                # resurrect an earlier process-local generation after a miss.
                previous = None
                if body is not None:
                    from nexus.workbench.history_codec import decode

                    try:
                        previous = decode(body)
                    except (TypeError, ValueError, OverflowError, RecursionError):
                        previous = None
            generation = object()
            _durable.pop(engine, None)
            _generation[engine] = generation
            _completed.pop(engine, None)
            _last.pop(engine, None)
            visit = ReviewRead(session, engine, generation, False, previous)
    token = _visit.set(visit)
    try:
        yield visit
        if (
            visit is not None
            and not incremental
            and visit.complete
            and visit.pending is not None
            and inputs_supported(session)
            and terminal_proof_read_session.get() is session
            and session.get_bind() is engine
        ):
            with _lock:
                if _generation.get(engine) is visit.generation:
                    if store is not None:
                        from nexus.workbench.history_codec import encode

                        if ticket is None:
                            return
                        try:
                            if not store.publish(ticket, encode(visit.pending)):
                                return
                        except (TypeError, ValueError, OverflowError, RecursionError):
                            return
                        _durable[engine] = (store, ticket)
                    _completed[engine] = _last[engine] = visit.pending
    except BaseException:
        # Keep cancellation and store failures visible and fail closed without
        # evicting a different, newer full check.
        if visit is not None and visit.incremental and visit.matched:
            visit.invalidate()
        raise
    finally:
        _visit.reset(token)


def reviewing_history(session: AsyncSession) -> bool:
    visit = _review(session)
    return visit is not None and visit.incremental


class FullCheckRequired(Exception):
    """The incremental read cannot prove an unchanged historical scope."""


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
    evidence: set[ManualEvidence] = field(default_factory=set)
    owners: dict[UUID, UUID] = field(default_factory=dict)
    members: dict[UUID, frozenset[UUID]] = field(default_factory=dict)
    partial: bool = False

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
        # Keep the projection itself inside one DB day. This guard also
        # applies when the witness was carried from a prior day's request.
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

    async def remember(self, session: AsyncSession, *, checked: bool = False) -> None:
        if not (self.released or self.manual) or not self.active(session):
            return
        objects = evidence_manifest(session)
        if objects is None or (not checked and not await self.within_window(session)):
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
            frozenset(self.evidence),
            {run: cycle for run, cycle in self.owners.items() if cycle in self.released},
            {cycle: runs for cycle, runs in self.members.items() if cycle in self.released},
        )
        visit = _review(session)
        if visit is not None:
            if not visit.incremental and visit.engine is self.engine:
                visit.pending = witness
            return
        with _lock:
            previous = _last.get(self.engine)
            if previous is None or previous.at <= self.at:
                _last[self.engine] = witness


def _affected(
    prior: _Witness, versions: Versions, now: datetime, *, allow_partial: bool
) -> set[UUID] | None:
    if versions.unchanged(prior.versions, now):
        return set()
    if allow_partial:
        changed = versions.changed_runs(prior.versions, now)
        if changed and changed <= prior.owners.keys():
            return {prior.owners[run] for run in changed}
    return None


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
    visit = _review(session)
    with _lock:
        prior = _last.get(engine) if visit is None else visit.previous
    incremental = visit is not None and visit.incremental
    if visit is not None and (visit.engine is not engine or not visit.current()):
        return None
    # A new UTC or NY day changes current selection, not a positive proof
    # for an already released day. activity_read reselects eligible IDs and
    # live leases each time. No budget, status or admission result is retained.
    if (
        prior is not None
        and prior.account == account
        and prior.settings == config
        and prior.at <= now
        and state.active(session)
    ):
        affected = _affected(prior, versions, now, allow_partial=visit is not None)
        if affected is None:
            return None if incremental else state
        if affected and visit is not None and visit.incremental:
            visit.revalidate_full = True
            return None
        if not incremental and not await verify_evidence_manifest(session, prior.objects):
            return state
        if not await state.within_window(session):
            return None if incremental else state
        if visit is not None and visit.incremental:
            if not visit.current():
                return None
            visit.matched = True
        state.released.update(prior.released - affected)
        state.owners.update(prior.owners)
        state.members.update(prior.members)
        state.partial = bool(affected)
        if not affected:
            state.manual.update(prior.manual)
            state.bindings.update(prior.bindings)
        if incremental:
            state.evidence.update(prior.evidence)
    elif incremental:
        return None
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
        visit = _review(session)
        if visit is not None and visit.incremental:
            if (
                not self.delta.active(session)
                or visit.original_time() is None
                or not self.used
                and not await self.delta.within_window(session)
            ):
                raise FullCheckRequired
        elif self.delta.size > self.initial or visit is not None:
            await self.delta.remember(session, checked=bool(self.used))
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
