"""Exact prepared-orphan proof for stopped-host SEC recovery, never paid acceptance."""

import re
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.platform_portfolio import compile_request, original_price, wire_digest
from nexus.agents.platform_profile import sol_business_model_matches
from nexus.agents.portfolio_synthesis_diagnostics import (
    FailureObservation,
    read_synthesis_failure,
)
from nexus.jobs.models import job_input_hash
from nexus.persistence.models.agents import (
    AgentModelConfigRecord,
    AgentPortfolioSynthesisRunRecord,
    AgentPromptVersionRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.runtime import AuditEvent, Job, JobAttempt, JobLease

BLOCKED = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"


async def native_actor_events(session: AsyncSession, job: Job) -> list[AuditEvent]:
    # Do not filter schema, phase or time: an otherwise hidden authorization conflicts.
    return list(
        await session.scalars(
            select(AuditEvent)
            .where(AuditEvent.actor_id == f"sol-portfolio:{job.id}")
            .order_by(AuditEvent.event_seq)
            .execution_options(populate_existing=True)
        )
    )


async def require_closed_prepared_orphan(
    session: AsyncSession,
    *,
    job: Job,
    attempt: JobAttempt,
    lease: JobLease,
    run: AgentPortfolioSynthesisRunRecord,
    model: AgentModelConfigRecord,
    prompt: AgentPromptVersionRecord,
    receipts: list[AuditEvent],
    source_started: datetime,
    exited_at: datetime,
    now: datetime,
) -> str:
    """Additional proof; caller still validates the full cycle, source and budget graph."""
    from nexus.paper.synthesis_usage_acceptance import _require_canonical_audit_event

    if (
        len(receipts) != 1
        or receipts[0].action != "portfolio.responses.prepared"
        or receipts[0].schema_version != "sol_portfolio_responses_v1"
        or receipts[0].actor_id != f"sol-portfolio:{job.id}"
        or (job.status, job.last_error_code) != ("dead_letter", "LEASE_EXPIRED")
        or job.result_code is not None
        or job.retry_policy != "never"
        or job.max_attempts != 1
        or job.attempt_count != 1
        or job.manual_retry_count != 0
        or attempt.outcome != "lost"
        or attempt.error_code != "LEASE_EXPIRED"
        or attempt.attempt_no != 1
        or attempt.job_id != job.id
        or lease.job_id != job.id
        or attempt.worker_id != lease.worker_id
        or attempt.lease_token != lease.lease_token
        or attempt.fence_token != lease.fence_token
        or job.started_at is None
        or attempt.started_at != job.started_at
        or not source_started <= job.started_at <= exited_at
        or not run.created_at <= receipts[0].occurred_at <= job.started_at <= exited_at <= now
        or lease.heartbeat_at > exited_at
        or not job.started_at <= lease.heartbeat_at < lease.expires_at <= now
        or job.finished_at is None
        or not lease.expires_at <= job.finished_at <= now
        or attempt.finished_at != job.finished_at
        or run.completed_at != job.finished_at
        or run.status != "failed"
        or any(v is not None for v in (run.input_tokens, run.output_tokens, run.settled_cost_usd))
        or not sol_business_model_matches(model)
        or run.model_config_id != model.id
        or run.model_hash != model.config_hash
        or run.prompt_version_id != prompt.id
        or job.payload != {"run_id": str(run.id)}
        or job.input_hash != run.input_hash
    ):
        raise ValueError(BLOCKED)
    await _require_canonical_audit_event(session, receipts[0])
    diagnostic = await read_synthesis_failure(session, run_id=run.id)
    detail = diagnostic.diagnostic
    if (
        diagnostic.state != "valid"
        or detail is None
        or detail.job_id != job.id
        or detail.attempt_id != attempt.id
        or detail.attempt_no != attempt.attempt_no
        or detail.fence_token != attempt.fence_token
        or detail.observation != FailureObservation(local="orphan_prepared")
    ):
        raise ValueError(BLOCKED)
    wire = compile_request(
        model,
        {
            "input_hash": run.input_hash,
            "instructions": prompt.content,
            "frozen_input": run.frozen_input,
        },
    )
    prep = receipts[0].payload
    from nexus.agents.platform_native import read_native_allocation

    source_keys = set()
    for output_id in run.research_output_ids:
        output = await session.get(AgentResearchOutputRecord, output_id)
        research = (
            None if output is None else await session.get(AgentResearchRunRecord, output.run_id)
        )
        if research is None or research.model_config_id != model.id:
            raise ValueError(BLOCKED)
        allocation, _ = await read_native_allocation(session, run=research)
        source_keys.add(allocation["credential_binding_hash"])
    if len(source_keys) != 1:
        raise ValueError(BLOCKED)
    expected = dict(
        job_id=str(job.id),
        run_id=str(run.id),
        input_hash=run.input_hash,
        model_hash=model.config_hash,
        pricing_version=run.pricing_version,
        price_hash=original_price(model).content_hash,
        body_hash=wire_digest(wire),
        credential_binding_hash=source_keys.pop(),
    )
    if prep != expected or not re.fullmatch(
        r"[a-f0-9]{64}", str(prep.get("credential_binding_hash"))
    ):
        raise ValueError(BLOCKED)
    return job_input_hash(
        {
            "kind": "native_prepared_orphan_v1",
            "prepared": receipts[0].event_hash,
            "diagnostic": detail.model_dump(mode="json"),
        }
    )
