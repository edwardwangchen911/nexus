"""Raw inputs for terminal readers inside a single verified workbench scan."""

from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import RowMapping, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm.util import object_state

from nexus.persistence.models.agents import AgentDailyBudgetReservationRecord as Reservation
from nexus.persistence.models.runtime import Job, JobLease

_MAX_RUNS = 200
_MEMBERS = text("""
    SELECT m.run_id, m.job_id, m.scope_id, m.work_deadline, s.stopped,
           t.closed_at, t.known, t.evidence, t.observed_stages, t.chain_hash
    FROM research_stage_member m
    JOIN research_stage_scope s ON s.id = m.scope_id
    LEFT JOIN research_stage_terminal t ON t.run_id = m.run_id
    WHERE m.run_id = ANY(:runs) LIMIT :cap
""")
_STAGES = text("""
    SELECT a.*, c.confirmed, c.observed_at
    FROM research_stage_authorization a
    LEFT JOIN research_stage_cleanup c USING (run_id, stage)
    WHERE a.run_id = ANY(:runs) ORDER BY a.run_id, a.stage LIMIT :cap
""")


@dataclass(frozen=True)
class MemberRows:
    terminal: RowMapping
    stages: tuple[RowMapping, ...]


@dataclass(frozen=True)
class ExecutionRows:
    job: Job
    budget: Reservation
    lease: JobLease


@dataclass
class _Batch:
    owner: object
    members: dict[UUID, MemberRows]
    executions: dict[UUID, ExecutionRows]


_current: ContextVar[_Batch | None] = ContextVar("terminal_rows", default=None)


def _active(session: AsyncSession) -> _Batch | None:
    from nexus.agents.paper_context import current_daily_sec_parses

    batch = _current.get()
    return batch if batch and current_daily_sec_parses(session) is batch.owner else None


def member_rows(session: AsyncSession, run_id: UUID) -> MemberRows | None:
    batch = _active(session)
    return batch.members.get(run_id) if batch else None


async def _members(session: AsyncSession, ids: set[UUID]) -> dict[UUID, MemberRows]:
    terminals = (
        (await session.execute(_MEMBERS, {"runs": list(ids), "cap": len(ids) + 1})).mappings().all()
    )
    runs = {row["run_id"] for row in terminals}
    if not runs or len(runs) != len(terminals):
        return {}
    rows = (
        (await session.execute(_STAGES, {"runs": list(runs), "cap": 3 * len(runs) + 1}))
        .mappings()
        .all()
    )
    if len(rows) > 3 * len(runs):
        return {}
    stages: dict[UUID, list[RowMapping]] = defaultdict(list)
    for row in rows:
        stages[row["run_id"]].append(row)
    return {m["run_id"]: MemberRows(m, tuple(stages[m["run_id"]])) for m in terminals}


async def _executions(session: AsyncSession, ids: set[UUID]) -> dict[UUID, ExecutionRows]:
    # Include every job type and every lease, even expired ones. When any join
    # is incomplete or ambiguous the ordinary independent queries decide.
    keys = {str(key): key for key in ids}
    key_col = Job.payload["run_id"].astext
    rows = (
        await session.execute(
            select(key_col, Job, Reservation, JobLease)
            .select_from(Job)
            .outerjoin(
                Reservation,
                (Reservation.run_id.in_(ids)) & (Reservation.run_id.cast(key_col.type) == key_col),
            )
            .outerjoin(JobLease, JobLease.job_id == Job.id)
            .where(key_col.in_(list(keys)))
            .limit(len(keys) + 1)
        )
    ).all()
    if len(rows) != len({row[0] for row in rows}):
        return {}
    return {
        keys[key]: ExecutionRows(job, budget, lease)
        for key, job, budget, lease in rows
        if budget is not None and lease is not None
    }


async def execution_rows(session: AsyncSession, run_id: UUID) -> ExecutionRows | None:
    batch = _active(session)
    if batch is None:
        return None
    # An increment can refer to an earlier source outside the scheduled set.
    if run_id not in batch.executions and len(batch.executions) < _MAX_RUNS:
        extra = await _executions(session, {run_id})
        if _active(session) is not batch:
            return None
        batch.executions.update(extra)
    entry = batch.executions.get(run_id)
    if entry is None:
        return None
    for obj in (entry.job, entry.budget, entry.lease):
        state = object_state(obj)
        if not state.persistent or state.session is not session.sync_session or state.unloaded:
            return None
    return entry


@asynccontextmanager
async def terminal_proof_rows(session: AsyncSession, ids: set[UUID]) -> AsyncIterator[None]:
    from nexus.agents.paper_context import current_daily_sec_parses

    owner = current_daily_sec_parses(session)
    if owner is None or not 2 <= len(ids) <= _MAX_RUNS:
        yield
        return
    batch = _Batch(owner, await _members(session, ids), await _executions(session, ids))
    token = _current.set(batch)
    try:
        yield
    finally:
        _current.reset(token)
        batch.members.clear()
        batch.executions.clear()
