"""Atomic local closeout of one proven stopped SDK scope, never a provider call."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.codex_formal_stage import formal_stage_job_qualified
from nexus.agents.persistence import try_lock_budget_day
from nexus.agents.research_stages.routes import selected_route
from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.paper.agent_cycle import _events, _fact_uuids, _stop_unavailable
from nexus.paper.research_orphan import _legacy_close_research_orphan
from nexus.paper.sdk_execution_loss import (
    ACTION,
    BLOCKED,
    SCHEMA,
    SourceExit,
    evidence,
    fence_loss,
    read_execution_loss,
)
from nexus.paper.target_service import try_lock_portfolio_account
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import Job, JobLease


async def _now(session: AsyncSession) -> datetime:
    value = await session.scalar(text("SELECT clock_timestamp()"))
    if not isinstance(value, datetime):
        raise ValueError(BLOCKED)
    return value


async def _require_idle(session: AsyncSession, source: SourceExit, cycle_id: UUID) -> None:
    await session.execute(text("SELECT pg_stat_clear_snapshot()"))
    if await session.scalar(
        text("""
        SELECT EXISTS(SELECT FROM pg_prepared_xacts WHERE database=current_database())
        OR EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database()
          AND pid<>pg_backend_pid() AND backend_type='client backend'
          AND (xact_start IS NOT NULL OR state IS DISTINCT FROM 'idle'))
        OR EXISTS(SELECT FROM worker_heartbeats WHERE queue='agent_paper' AND seen_at>=:exit_at)
        OR EXISTS(SELECT FROM job_leases WHERE expires_at>clock_timestamp() AND job_id IN
         (SELECT id FROM jobs WHERE status='running'))
        OR EXISTS(SELECT FROM outbox_delivery_attempts WHERE outcome='delivering'
            OR finished_at IS NULL)
        OR EXISTS(SELECT FROM jobs j WHERE j.status IN ('queued','running') AND NOT EXISTS
           (SELECT FROM research_stage_route rt WHERE rt.scope_id=:cycle AND rt.job_id=j.id))
    """),
        dict(exit_at=source.exited_at, cycle=cycle_id),
    ):
        raise ValueError(BLOCKED)


async def close_expired(
    session: AsyncSession,
    *,
    account: UUID,
    cycle_id: UUID,
    source: SourceExit,
    expected_proof: str | None,
) -> tuple[str, str]:
    """Requires both local lifecycle locks and a fresh original-exit verification."""
    if (
        session.new
        or session.dirty
        or session.deleted
        or await session.scalar(
            text(
                "SELECT current_setting('transaction_isolation')='read committed' "
                "AND current_setting('transaction_read_only')='off'"
            )
        )
        is not True
    ):
        raise ValueError(BLOCKED)
    await session.execute(text("SET LOCAL lock_timeout='1s'"))
    await session.execute(text("SET LOCAL TIME ZONE 'UTC'"))
    if (
        not await session.scalar(
            text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:key,0))"),
            {"key": SCHEMA_ADMISSION_LOCK_KEY},
        )
        or await session.scalar(
            text(
                "SELECT CASE WHEN count(*)=1 THEN min(version_num) END FROM public.alembic_version"
            )
        )
        != CURRENT_MIGRATION_HEAD
        or CURRENT_MIGRATION_HEAD != "0162_sdk_astra_budget"
        or not await try_lock_portfolio_account(session, account)
    ):
        raise ValueError(BLOCKED)
    cycle = await session.get(
        AgentPaperCycleRecord, cycle_id, with_for_update={"nowait": True}, populate_existing=True
    )
    if (
        cycle is None
        or cycle.account_id != account
        or not await try_lock_budget_day(session, cycle.decision_time.date().isoformat())
    ):
        raise ValueError(BLOCKED)
    if not await session.scalar(
        text(
            "SELECT stopped FROM research_stage_scope WHERE id=:cycle AND cycle_id=id "
            "FOR UPDATE NOWAIT"
        ),
        {"cycle": cycle_id},
    ):
        raise ValueError(BLOCKED)
    now = await _now(session)
    if await read_execution_loss(
        session,
        account=account,
        cycle_id=cycle_id,
        expected_source=source,
        expected_proof=expected_proof,
        now=now,
    ):
        existing = await session.scalar(
            text(
                "SELECT payload->>'precondition' FROM audit_events "
                "WHERE action=:action AND payload->>'cycle'=:cycle"
            ),
            dict(action=ACTION, cycle=str(cycle_id)),
        )
        if not isinstance(existing, str):
            raise ValueError(BLOCKED)
        return "already_closed", existing
    await _require_idle(session, source, cycle_id)
    before = await evidence(
        session, account=account, cycle_id=cycle_id, source=source, now=now, closed=False
    )
    proof = job_input_hash(dict(before))
    if expected_proof is not None and proof != expected_proof:
        raise ValueError(BLOCKED)
    events = await _events(session, cycle_id)
    ids = _fact_uuids(events, "research_run_ids")
    if await session.scalar(
        text("""SELECT EXISTS (SELECT FROM agent_research_events WHERE run_id=ANY(:runs))
        OR EXISTS (SELECT FROM agent_research_outputs WHERE run_id=ANY(:runs))
        OR EXISTS (SELECT FROM audit_events WHERE action='research.stage_failure'
              AND payload->>'run_id'=ANY(:keys))"""),
        dict(runs=list(ids), keys=list(map(str, ids))),
    ):
        raise ValueError(BLOCKED)
    jobs = list(
        await session.scalars(
            select(Job)
            .where(Job.payload["run_id"].astext.in_(list(map(str, ids))))
            .order_by(Job.id)
            .execution_options(populate_existing=True)
            .with_for_update(nowait=True)
        )
    )
    if len(jobs) != 3:
        raise ValueError(BLOCKED)
    for job in jobs:
        claimed = job.payload["run_id"] == before["run"]
        route = await selected_route(session, job.id)
        if (
            not route
            or route["scope_id"] != cycle_id
            or route["kind"] != "formal"
            or not await formal_stage_job_qualified(session, job, claimed=claimed)
        ):
            raise ValueError(BLOCKED)
    first = next(j for j in jobs if j.payload["run_id"] == before["run"])
    lease = (
        await session.scalars(
            select(JobLease)
            .where(JobLease.job_id == first.id)
            .execution_options(populate_existing=True)
            .with_for_update(nowait=True)
        )
    ).one()
    if expected_proof is None:
        return "eligible", proof
    # New attempts, dispositions and late membership cannot race the absence
    # checks. Do not wait for an active producer, or relax a protocol trigger.
    await session.execute(
        text("""
        LOCK TABLE research_stage_member, research_stage_route, research_stage_authorization,
          research_stage_observation,research_stage_cleanup,research_stage_verification,
          research_stage_terminal,agent_research_runs,agent_research_outputs,agent_research_events,
          agent_daily_budget_reservations,agent_portfolio_synthesis_runs,
          jobs,job_leases,job_attempts,agent_paper_cycle_events,idempotency_records,
          worker_heartbeats,outbox_delivery_attempts
        IN SHARE ROW EXCLUSIVE MODE NOWAIT
    """)
    )
    await fence_loss(session)
    await _require_idle(session, source, cycle_id)
    now = await _now(session)
    if (
        await evidence(
            session, account=account, cycle_id=cycle_id, source=source, now=now, closed=False
        )
        != before
    ):
        raise ValueError(BLOCKED)
    if await session.scalar(
        text(
            "SELECT EXISTS(SELECT FROM audit_events WHERE action=:action "
            "AND (payload->>'host'=:host OR payload->>'cycle'=:cycle))"
        ),
        dict(action=ACTION, host=str(source.host), cycle=str(cycle_id)),
    ):
        raise ValueError(BLOCKED)
    async with session.begin_nested():
        # This is the existing local lost-lease disposition. It does not manufacture
        # an authorization, response, cleanup, stage terminal or usage settlement.
        await _legacy_close_research_orphan(
            session,
            job=first,
            lease=lease,
            run_ids=ids,
            actor="local-agent-paper-cycle",
            prefix="agent-paper",
            owner_id=cycle.id,
            cutoff=cycle.decision_time,
            now=now,
        )
        await session.flush()
        await _stop_unavailable(session, cycle, events, cleanup_at=now, recovered_research=True)
        await session.flush()
        at = await _now(session)
        closed = await evidence(
            session, account=account, cycle_id=cycle_id, source=source, now=at, closed=True
        )
        if before["run"] != closed["run"]:
            raise ValueError(BLOCKED)
        await append_audit_event(
            session,
            actor_id="local-research-maintenance",
            action=ACTION,
            schema_version=SCHEMA,
            payload={**closed, "precondition": proof},
            occurred_at=at,
        )
        if await read_execution_loss(
            session,
            account=account,
            cycle_id=cycle_id,
            expected_source=source,
            expected_proof=proof,
            now=await _now(session),
        ) != UUID(before["run"]):
            raise ValueError(BLOCKED)
        return "closed_usage_unknown", proof
