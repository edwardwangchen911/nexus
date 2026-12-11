"""Execution-only natural history for an already verified sealed SEC successor.

This private publication check grants no research eligibility. Stopped native
manual requests preserve unknown usage and reservations.
Increments, original unknown dispositions, financial facts and pending claims
keep their existing guards. Only closed natural research stops rebuilding its
investment sources; its complete execution/usage/cleanup proof remains required.
"""

from datetime import datetime
from types import SimpleNamespace
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.research_stages.proof import _read_terminal_proof
from nexus.agents.research_stages.public import (
    _selected_member_settled,
    _terminal_job_without_stage,
)
from nexus.agents.research_stages.routes import _selected_route_row
from nexus.paper import manual_request
from nexus.persistence.models.agents import AgentPortfolioSynthesisRunRecord
from nexus.persistence.models.paper import AgentPaperCycleEventRecord, AgentPaperCycleRecord
from nexus.persistence.models.runtime import Job

BLOCKED = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"


async def _require_sealed_monitor_recovery_idle(
    session: AsyncSession,
    *,
    account_id: UUID,
    now: datetime,
    synthesis_run_id: UUID,
    read_only: bool = False,
) -> None:
    from nexus.monitoring.admission import require_monitor_account_available
    from nexus.paper.preparation_unknown_ack import require_acknowledged_native_claims
    from nexus.paper.synthesis_usage_acceptance import require_synthesis_execution_quiescent

    await manual_request.lock_portfolio_account(session, account_id)
    await require_synthesis_execution_quiescent(session, now=now)
    # A missing/terminal Job must not hide a still-prepared combination Run.
    if (
        await session.scalar(
            select(AgentPortfolioSynthesisRunRecord.id)
            .where(AgentPortfolioSynthesisRunRecord.status.not_in(("completed", "failed")))
            .limit(1)
        )
        is not None
    ):
        raise ValueError(BLOCKED)
    await require_monitor_account_available(session, account_id=account_id, now=now)
    await manual_request.require_manual_request_history(
        session, account_id=account_id, now=now, _monitor_stopped_manual_execution=True
    )
    await require_acknowledged_native_claims(
        session,
        account_id=account_id,
        now=now,
        excluding_request_id=None,
        read_only=read_only,
    )
    latest_status = (
        select(AgentPaperCycleEventRecord.to_status)
        .where(AgentPaperCycleEventRecord.cycle_id == AgentPaperCycleRecord.id)
        .order_by(AgentPaperCycleEventRecord.sequence.desc())
        .limit(1)
        .scalar_subquery()
    )
    cycles = await session.execute(
        select(AgentPaperCycleRecord.id, latest_status).where(
            AgentPaperCycleRecord.account_id == account_id
        )
    )
    for cycle_id, status in cycles:
        if status not in {"completed", "unavailable", "failed"}:
            if (
                status != "awaiting_market"
                or await manual_request.manual_request_for_cycle(session, cycle_id=cycle_id)
                is not None
            ):
                raise ValueError(BLOCKED)
            from nexus.paper.read_service import PaperReadService

            detail = await PaperReadService(session, now).agent_cycle_detail(cycle_id)
            if detail is None or (detail.cycle.status, detail.cycle.result_code) != (
                "completed",
                "PAPER_CYCLE_COMPLETED",
            ):
                raise ValueError(BLOCKED)
        holds: list[UUID] = []
        run_ids = await manual_request._legacy_require_cycle_jobs_settled(
            session,
            cycle_id=cycle_id,
            now=now,
            allow_accepted_synthesis=True,
            read_only=read_only,
            terminal_holds=holds,
            _monitor_synthesis_run=synthesis_run_id,
        )
        # Preserve every original hold classification. This is not an empty
        # substitute for the old result, nor an acceptance of unknown costs.
        if holds:
            raise ValueError(BLOCKED)
        rows = await session.execute(
            select(Job, _terminal_job_without_stage()).where(
                Job.payload["run_id"].astext.in_([str(run_id) for run_id in run_ids])
            )
        )
        by_run: dict[str, list[tuple[Job, bool]]] = {}
        for job, unselected in rows:
            by_run.setdefault(str(job.payload["run_id"]), []).append((job, unselected))
        for run_id in run_ids:
            matched = by_run.get(str(run_id), [])
            if len(matched) != 1:
                raise ValueError(BLOCKED)
            job, unselected = matched[0]
            if unselected:
                continue
            # As in _selected_member_settled, legacy non-native executions
            # have already passed the original jobs/usage/lease checks above.
            if await _selected_route_row(session, job.id) is None:
                continue
            if not await session.scalar(
                text("SELECT 1 FROM research_stage_member WHERE run_id=:run"),
                {"run": run_id},
            ):
                await _selected_member_settled(
                    session,
                    owner_id=cycle_id,
                    kind="formal",
                    member=SimpleNamespace(run_id=run_id, job_id=job.id),
                    now=now,
                    allow_unknown_usage=True,
                )
                continue
            proof = await _read_terminal_proof(
                session,
                run_id=run_id,
                now=now,
                expected_owner=(cycle_id, "formal"),
                expected_job_id=job.id,
                monitor_execution_account=account_id,
            )
            if (
                proof is None
                or not proof.cleanup_confirmed
                or (proof.known and not proof.budget_settled)
            ):
                raise ValueError(BLOCKED)
    projection = await manual_request.load_paper_projection(
        session, account_id=account_id, as_of=now
    )
    await manual_request.require_no_unknown_cancel_requests(
        session, account_id=account_id, as_of=now
    )
    await manual_request.require_activation_projection_unoccupied(
        session, account_id=account_id, projection=projection
    )
