"""Raw cycle detail inputs for a bounded scheduled activity scan.

Only the display has a cutoff. In particular these events cannot establish
occupancy, which requires all event facts including later arrivals.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import and_, exists, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.orm.util import object_state

from nexus.agents.paper_context import current_daily_sec_parses
from nexus.jobs.models import JobType
from nexus.persistence.models.agents import AgentResearchRunRecord as Run
from nexus.persistence.models.paper import AgentPaperCycleEventRecord as Event
from nexus.persistence.models.paper import AgentPaperCycleRecord as Cycle
from nexus.persistence.models.paper import AgentPaperMarketWindowRecord as Window
from nexus.persistence.models.paper import StrategyDecisionRecord as Decision
from nexus.persistence.models.runtime import Job


@dataclass(frozen=True, slots=True)
class _Detail:
    cycle: Cycle
    event: Event | None
    prepared: Event | None
    decision: Decision | None
    has_windows: bool


@dataclass(frozen=True, slots=True)
class _Scan:
    owner: object
    account_id: UUID
    read_at: datetime
    rows: dict[UUID, _Detail]
    members: dict[UUID, tuple[Run, tuple[Job, ...]]]


_scan: ContextVar[_Scan | None] = ContextVar("workbench_cycle_displays", default=None)


def display_rows(
    session: AsyncSession, account_id: UUID, cycle_id: UUID, read_at: datetime
) -> _Detail | None:
    scan = _scan.get()
    if (
        scan is None
        or scan.account_id != account_id
        or scan.read_at != read_at
        or current_daily_sec_parses(session) is not scan.owner
        or (rows := scan.rows.get(cycle_id)) is None
    ):
        return None
    for obj in (rows.cycle, rows.event, rows.prepared, rows.decision):
        if obj is None:
            continue
        state = object_state(obj)
        if not state.persistent or state.session is not session.sync_session or state.unloaded:
            scan.rows.pop(cycle_id, None)
            return None
    return rows


async def _visible_members(
    session: AsyncSession, rows: dict[UUID, _Detail], read_at: datetime
) -> dict[UUID, tuple[Run, tuple[Job, ...]]]:
    ids: set[UUID] = set()
    for detail in rows.values():
        if detail.prepared is None:
            continue
        raw = detail.prepared.fact_ids.get("research_run_ids")
        if isinstance(raw, list) and 1 <= len(raw) <= 5:
            try:
                ids.update(UUID(value) for value in raw if isinstance(value, str))
            except ValueError:
                # The detail reader still rejects malformed manifests.
                continue
    if len(ids) < 2:
        return {}
    runs = await session.scalars(select(Run).where(Run.id.in_(ids), Run.created_at <= read_at))
    by_id = {run.id: run for run in runs}
    jobs: dict[UUID, list[Job]] = {rid: [] for rid in ids}
    # Preserve duplicate jobs for the reader. Overflow takes the unbounded
    # per-detail path, never a truncated batch.
    found = tuple(
        await session.scalars(
            select(Job)
            .where(
                Job.job_type.in_(
                    (JobType.AGENT_RESEARCH.value, JobType.AGENT_PAPER_RESEARCH.value)
                ),
                Job.payload["run_id"].as_string().in_(tuple(str(rid) for rid in ids)),
                Job.created_at <= read_at,
            )
            .limit(len(ids) + 1)
        )
    )
    if len(found) > len(ids):
        return {}
    for job in found:
        jobs[UUID(str(job.payload["run_id"]))].append(job)
    return {key: (run, tuple(jobs[key])) for key, run in by_id.items()}


def display_members(
    session: AsyncSession, cycle: Cycle, read_at: datetime, run_ids: tuple[UUID, ...]
) -> tuple[tuple[Run, ...], tuple[Job, ...]] | None:
    scan = _scan.get()
    if scan is None or display_rows(session, cycle.account_id, cycle.id, read_at) is None:
        return None
    runs = []
    jobs: list[Job] = []
    for rid in run_ids:
        member = scan.members.get(rid)
        if member is None:
            return None
        run, matches = member
        for obj in (run, *matches):
            state = object_state(obj)
            if not state.persistent or state.session is not session.sync_session or state.unloaded:
                scan.members.pop(rid, None)
                return None
        runs.append(run)
        jobs.extend(matches)
    return tuple(runs), tuple(jobs)


@asynccontextmanager
async def cycle_display_rows(
    session: AsyncSession, account_id: UUID, ids: set[UUID], read_at: datetime
) -> AsyncIterator[None]:
    owner = current_daily_sec_parses(session)
    # At most forty scheduled candidates and one separately selected latest.
    if owner is None or not 2 <= len(ids) <= 41:
        yield
        return
    prepared = aliased(Event)
    latest = (
        select(Event.sequence)
        .where(
            Event.cycle_id == Cycle.id, Event.occurred_at <= read_at, Event.created_at <= read_at
        )
        .order_by(Event.sequence.desc())
        .limit(1)
        .correlate(Cycle)
    )
    preparation = latest.where(Event.result_code == "RESEARCH_JOBS_PREPARED")
    has_windows = exists().where(
        Window.cycle_id == Cycle.id, Window.evaluated_at <= read_at, Window.created_at <= read_at
    )
    # Event keys are (cycle_id, sequence). Only one agent decision is allowed
    # per cycle. An incomplete or ambiguous join falls back to ordinary reads.
    result = (
        await session.execute(
            select(Cycle, Event, prepared, Decision, has_windows)
            .select_from(Cycle)
            .outerjoin(
                Event, and_(Event.cycle_id == Cycle.id, Event.sequence == latest.scalar_subquery())
            )
            .outerjoin(
                prepared,
                and_(
                    prepared.cycle_id == Cycle.id,
                    prepared.sequence == preparation.scalar_subquery(),
                ),
            )
            .outerjoin(
                Decision,
                and_(
                    Decision.agent_paper_cycle_id == Cycle.id,
                    Decision.decision_origin == "agent_research",
                    Decision.created_at <= read_at,
                ),
            )
            .where(
                Cycle.id.in_(ids),
                Cycle.account_id == account_id,
                Cycle.decision_time <= read_at,
                Cycle.created_at <= read_at,
            )
            .limit(len(ids) + 1)
        )
    ).all()
    if (
        current_daily_sec_parses(session) is not owner
        or len(result) != len(ids)
        or {row[0].id for row in result} != ids
    ):
        yield
        return
    rows = {
        cycle.id: _Detail(cycle, event, job, decision, windows)
        for cycle, event, job, decision, windows in result
    }
    members = await _visible_members(session, rows, read_at)
    token = _scan.set(_Scan(owner, account_id, read_at, rows, members))
    try:
        yield
    finally:
        _scan.reset(token)
        rows.clear()
        members.clear()
