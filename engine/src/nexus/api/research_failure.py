"""Refine a failed read view from verified frozen facts, without changing accounting."""

import json
from datetime import datetime
from typing import Literal
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.research_stages.proof import TerminalProof
from nexus.agents.research_stages.protocol import evidence_digest
from nexus.monitoring import original_occupancy
from nexus.persistence.models.agents import (
    AgentResearchEventRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.monitoring import MonitorIncrement
from nexus.persistence.models.runtime import Job


async def read_unused_native_cancellation(
    session: AsyncSession,
    *,
    run: AgentResearchRunRecord,
    output: AgentResearchOutputRecord | None,
    now: datetime,
) -> bool:
    """Read a proven zero-call cancellation, without inventing a model terminal."""
    from nexus.agents.execution import _hash
    from nexus.agents.research_stages.routes import selected_route
    from nexus.paper.manual_request import ResearchMemberView
    from nexus.paper.research_failure import require_unused_research_member_closed

    reason = {"reason": "manual_unused_research_cancelled"}
    if run.status != "abstained" or output is None or output.payload != reason:
        return False
    invalid = "STAGED_TERMINAL_PROOF_INVALID"
    jobs = tuple(
        await session.scalars(select(Job).where(Job.payload["run_id"].astext == str(run.id)))
    )
    events = tuple(
        await session.scalars(
            select(AgentResearchEventRecord)
            .where(AgentResearchEventRecord.run_id == run.id)
            .order_by(AgentResearchEventRecord.sequence)
        )
    )
    outputs = tuple(
        await session.scalars(
            select(AgentResearchOutputRecord).where(AgentResearchOutputRecord.run_id == run.id)
        )
    )
    if (
        len(jobs) != 1
        or not events
        or len(outputs) != 1
        or outputs[0].id != output.id
        or output.run_id != run.id
        or output.status != "abstained"
        or output.sequence != 1
        or output.role is not None
        or output.prompt_hash is not None
        or output.intent is not None
        or output.created_at > now
        or run.created_at > now
        or output.content_hash
        != _hash({"status": "abstained", "role": None, "payload": reason, "intent": None})
    ):
        raise ValueError(invalid)
    job = jobs[0]
    if (
        job.payload != {"run_id": str(run.id)}
        or job.job_type != "agent.paper.research"
        or job.scope_kind != "instrument"
        or job.scope_id != str(run.instrument_id)
        or job.effective_at != run.decision_time
        or job.created_at > now
        or job.finished_at is None
        or job.finished_at > now
    ):
        raise ValueError(invalid)
    for sequence, event in enumerate(events, 1):
        state, details = ("abstained", reason) if sequence == len(events) else ("prepared", {})
        if (
            event.sequence != sequence
            or event.state != state
            or event.details != details
            or event.created_at > now
            or event.event_hash != _hash({"state": state, "details": details})
        ):
            raise ValueError(invalid)
    route = await selected_route(session, job.id)
    if route is None or route["kind"] not in {"formal", "independent"}:
        raise ValueError(invalid)
    await require_unused_research_member_closed(
        session,
        owner_id=route["scope_id"],
        member=ResearchMemberView(
            instrument_id=run.instrument_id,
            run_id=run.id,
            job_id=job.id,
            status=run.status,
            quality=None,
            usage_known=True,
        ),
        now=now,
    )
    if await session.scalar(
        text("""
        SELECT EXISTS (SELECT 1 FROM research_stage_authorization WHERE run_id=:run)
            OR EXISTS (SELECT 1 FROM research_stage_observation WHERE run_id=:run)
            OR EXISTS (SELECT 1 FROM research_stage_terminal WHERE run_id=:run)
    """),
        {"run": run.id},
    ):
        raise ValueError(invalid)
    return True


async def read_failed_increment_terminal(
    session: AsyncSession,
    *,
    run: AgentResearchRunRecord,
    job: Job,
    bound_at: datetime,
    now: datetime,
) -> bool:
    """A visible failure says nothing about usage settlement or cleanup."""
    if (
        run.status != "failed"
        or job.status != "failed"
        or job.job_type != "agent.paper.research"
        or job.payload != {"run_id": str(run.id)}
        or max(run.created_at, job.created_at) > now
        or job.finished_at is None
        or not bound_at <= job.finished_at <= now
    ):
        return False
    terminal = await session.scalar(
        select(AgentResearchEventRecord.state)
        .where(
            AgentResearchEventRecord.run_id == run.id,
            AgentResearchEventRecord.created_at <= now,
        )
        .order_by(AgentResearchEventRecord.sequence.desc())
        .limit(1)
    )
    return terminal == "failed"


async def verify_original_increment_failure(
    session: AsyncSession, *, run_id: UUID, now: datetime
) -> bool:
    """Read the existing audited disposition for the exact closed original run."""
    if run_id != original_occupancy.RUN_ID:
        return False
    account_id = await session.scalar(
        select(MonitorIncrement.account_id).where(MonitorIncrement.run_id == run_id)
    )
    return account_id is not None and await original_occupancy.accepted(
        session, run_id=run_id, account_id=account_id, now=now
    )


async def read_output_limit_reason(
    session: AsyncSession, proof: TerminalProof
) -> Literal["model_output_limit_reached"] | None:
    # This is only called after the normal terminal reader verifies the exact
    # owner, membership and settlement. Unknown usage keeps its existing view.
    if not (proof.known and proof.budget_settled and proof.cleanup_confirmed):
        return None
    evidence = await session.scalar(
        text("SELECT evidence FROM research_stage_terminal WHERE run_id=:run"),
        {"run": proof.run_id},
    )
    if (
        not isinstance(evidence, list)
        or not evidence
        or evidence_digest(evidence) != proof.evidence_hash
    ):
        return None
    last = evidence[-1]
    if (
        not isinstance(last, dict)
        or last.get("verified") is not True
        or last.get("valid") is not False
        or last.get("eligible") is not True
        or last.get("platform_binding") is None
        or not isinstance(last.get("platform_response"), str)
    ):
        return None
    try:
        response = json.loads(last["platform_response"])
    except ValueError:
        return None
    if not isinstance(response, dict) or response.get("status") != "incomplete":
        return None
    details = response.get("incomplete_details")
    if isinstance(details, dict) and details.get("reason") == "max_output_tokens":
        return "model_output_limit_reached"
    return None
