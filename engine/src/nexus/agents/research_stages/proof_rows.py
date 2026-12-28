"""Raw terminal stage facts and scoped workbench reads."""

from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any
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

# The terminal fixes membership independently for observation, verification
# and cleanup. Fetch raw columns together, without accepting a later stage.
_STAGE_FACTS = text("""
    SELECT a.*, c.confirmed, c.observed_at,
           o.response_hash, o.input_tokens, o.output_tokens, o.eligible, o.valid,
           v.verified, to_jsonb(a)->'platform_binding' AS frozen_binding,
           to_jsonb(o)->>'platform_response' AS frozen_response
    FROM research_stage_authorization a
    LEFT JOIN research_stage_cleanup c USING (run_id, stage)
    LEFT JOIN research_stage_observation o USING (run_id, stage)
    LEFT JOIN research_stage_verification v USING (run_id, stage)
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
    unstaged: dict[UUID, bool]


_current: ContextVar[_Batch | None] = ContextVar("terminal_rows", default=None)


def _active(session: AsyncSession) -> _Batch | None:
    from nexus.agents.paper_context import current_daily_sec_parses

    batch = _current.get()
    return batch if batch and current_daily_sec_parses(session) is batch.owner else None


def member_rows(session: AsyncSession, run_id: UUID) -> MemberRows | None:
    batch = _active(session)
    return batch.members.get(run_id) if batch else None


def unstaged_route(session: AsyncSession, run_id: UUID) -> bool | None:
    """Only exact absence of a stage member. Never reuse a route qualification."""
    batch = _active(session)
    return batch.unstaged.get(run_id) if batch else None


async def _unstaged(session: AsyncSession, ids: set[UUID]) -> dict[UUID, bool]:
    # A missing JOIN in _MEMBERS doesn't prove a missing member. Query the
    # exact two existence predicates also used by the single-run readers.
    if len(ids) < 2:
        return {}
    rows = await session.execute(
        text("""
            SELECT k.run_id, EXISTS (
                SELECT 1 FROM research_stage_route r WHERE r.run_id=k.run_id
            )
            FROM unnest(CAST(:ids AS uuid[])) AS k(run_id)
            WHERE NOT EXISTS (
                SELECT 1 FROM research_stage_member m WHERE m.run_id=k.run_id
            )
        """),
        {"ids": list(ids)},
    )
    return {run: routed for run, routed in rows if run in ids and type(routed) is bool}


async def _members(
    session: AsyncSession, ids: set[UUID], *, display: bool = False
) -> dict[UUID, MemberRows]:
    terminals = (
        (await session.execute(_MEMBERS, {"runs": list(ids), "cap": len(ids) + 1})).mappings().all()
    )
    runs = {row["run_id"] for row in terminals}
    if not runs or len(runs) != len(terminals):
        return {}
    rows = (
        (
            await session.execute(
                _STAGE_FACTS if display else _STAGES,
                {"runs": list(runs), "cap": 3 * len(runs) + 1},
            )
        )
        .mappings()
        .all()
    )
    if len(rows) > 3 * len(runs):
        return {}
    stages: dict[UUID, list[RowMapping]] = defaultdict(list)
    for row in rows:
        stages[row["run_id"]].append(row)
    return {m["run_id"]: MemberRows(m, tuple(stages[m["run_id"]])) for m in terminals}


async def _executions(
    session: AsyncSession, ids: set[UUID], *, refresh: bool = False
) -> dict[UUID, ExecutionRows]:
    # Include every job type and every lease, even expired ones. When any join
    # is incomplete or ambiguous the ordinary independent queries decide.
    keys = {str(key): key for key in ids}
    key_col = Job.payload["run_id"].astext
    query = (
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
    if refresh:
        query = query.execution_options(populate_existing=True)
    rows = (await session.execute(query)).all()
    if len(rows) != len({row[0] for row in rows}) or any(row[0] not in keys for row in rows):
        return {}
    return {
        keys[key]: ExecutionRows(job, budget, lease)
        for key, job, budget, lease in rows
        if budget is not None and lease is not None
    }


async def source_execution_rows(session: AsyncSession, run_id: UUID) -> ExecutionRows | None:
    """Only coalesce the three adjacent source reads. Never pin mutable rows."""
    from nexus.paper.recovery_history_inputs import pinned_inputs_active

    if not pinned_inputs_active(session):
        return await execution_rows(session, run_id)
    rows = await _executions(session, {run_id}, refresh=True)
    return rows.get(run_id) if pinned_inputs_active(session) else None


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
async def terminal_proof_rows(
    session: AsyncSession, ids: set[UUID], *, display: bool = False
) -> AsyncIterator[None]:
    from nexus.agents.paper_context import current_daily_sec_parses

    owner = current_daily_sec_parses(session)
    if owner is None or not 2 <= len(ids) <= _MAX_RUNS:
        yield
        return
    members = await _members(session, ids, display=display)
    absent = await _unstaged(session, ids - members.keys()) if display else {}
    batch = _Batch(owner, members, await _executions(session, ids), absent)
    token = _current.set(batch)
    try:
        yield
    finally:
        _current.reset(token)
        batch.members.clear()
        batch.executions.clear()
        batch.unstaged.clear()


def display_owner(session: AsyncSession) -> object | None:
    """Only the current workbench's unchanged, task-bound RR/RO reader."""
    from nexus.agents.paper_context import current_daily_sec_parses
    from nexus.paper.history_seal import terminal_proof_read_session
    from nexus.workbench.history_versions import inputs_supported

    if terminal_proof_read_session.get() is not session or not inputs_supported(session):
        return None
    return current_daily_sec_parses(session)


def display_evidence(
    session: AsyncSession, run_id: UUID, member: MemberRows | None, terminal: RowMapping
) -> list[dict[str, Any]] | None:
    """Reproduce the frozen SELECT for an unchanged workbench batch only."""
    if member is None or terminal is not member.terminal or not member.stages:
        return None
    from nexus.paper.history_seal import terminal_proof_read_session
    from nexus.workbench.history_versions import inputs_supported

    if (
        terminal_proof_read_session.get() is not session
        or not inputs_supported(session)
        or member_rows(session, run_id) is not member
        or "frozen_binding" not in member.stages[0]
    ):
        return None
    return frozen_evidence(run_id, terminal, member.stages)


def frozen_evidence(
    run_id: UUID, terminal: RowMapping, stages: tuple[RowMapping, ...]
) -> list[dict[str, Any]] | None:
    """Project each immutable fact only if the terminal selected that field."""
    snapshot = terminal["evidence"]
    if not isinstance(snapshot, list) or len(snapshot) > 3:
        return None
    fields = ("response_hash", "verified", "confirmed")
    evidence = {}
    for item in snapshot:
        if (
            not isinstance(item, dict)
            or type(item.get("stage")) is not int
            or not all(key in item for key in fields)
        ):
            return None
        stage = item["stage"]
        if stage in evidence or stage not in (1, 2, 3):
            return None
        evidence[stage] = item
    rows = []
    for auth in stages:
        frozen = evidence.get(auth["stage"])
        if frozen is None or auth["run_id"] != run_id:
            return None
        observed = frozen["response_hash"] is not None
        row = {k: auth[k] for k in ("stage", "wire_hash", "schema_hash")}
        for k in ("response_hash", "input_tokens", "output_tokens", "eligible", "valid"):
            row[k] = auth[k] if observed else None
        for k in ("verified", "confirmed"):
            row[k] = auth[k] if frozen[k] is not None else None
        if auth["frozen_binding"] is not None:
            row["platform_binding"] = auth["frozen_binding"]
            row["platform_response"] = auth["frozen_response"] if observed else None
        rows.append(row)
    return rows
