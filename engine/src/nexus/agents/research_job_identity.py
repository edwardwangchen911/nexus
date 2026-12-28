"""Frozen input identity for native agent_research_job_v1 jobs."""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING, cast
from uuid import UUID

from nexus.jobs.models import JobType, QueueName, RetryPolicy, job_input_hash

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

    from nexus.persistence.models.agents import AgentModelConfigRecord, AgentResearchRunRecord
    from nexus.persistence.models.runtime import Job


def research_job_input_hash(
    *,
    instrument_id: UUID,
    data_snapshot_id: UUID,
    decision_time: datetime,
    request_hash: str,
    schema_hash: str,
    model_hash: str,
    prompt_hash: str,
    evidence_hash: str,
    tool_hash: str,
    pricing_version: str,
) -> str:
    return job_input_hash(
        {
            "instrument_id": str(instrument_id),
            "data_snapshot_id": str(data_snapshot_id),
            "decision_time": decision_time.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "request_hash": request_hash,
            "schema_hash": schema_hash,
            "model_hash": model_hash,
            "prompt_hash": prompt_hash,
            "evidence_hash": evidence_hash,
            "tool_hash": tool_hash,
            "pricing_version": pricing_version,
        }
    )


def research_run_job_input_hash(
    run: AgentResearchRunRecord, *, decision_time: datetime | None = None
) -> str:
    """Rebuild the Job identity from a Run using the reader's original time convention."""
    return research_job_input_hash(
        instrument_id=run.instrument_id,
        data_snapshot_id=run.data_snapshot_id,
        decision_time=run.decision_time if decision_time is None else decision_time,
        request_hash=run.input_hash,
        schema_hash=run.schema_hash,
        model_hash=run.model_hash,
        prompt_hash=run.prompt_hash,
        evidence_hash=run.evidence_hash,
        tool_hash=run.tool_hash,
        pricing_version=run.pricing_version,
    )


async def read_prepared_research_job(
    session: AsyncSession, job: Job, *, claimed: bool
) -> tuple[AgentResearchRunRecord, AgentModelConfigRecord, datetime] | None:
    """Re-read under the selected job lock. The caller still checks its own model and price."""
    from sqlalchemy import func, select

    from nexus.persistence.models.agents import AgentModelConfigRecord, AgentResearchRunRecord

    if (
        job.job_type != JobType.AGENT_PAPER_RESEARCH.value
        or job.queue != QueueName.GENERAL.value
        or job.schema_version != "agent_research_job_v1"
        or job.retry_policy != RetryPolicy.AUTOMATIC_SAFE.value
        or job.max_attempts != 1
        or type(claimed) is not bool
        or job.status != ("running" if claimed else "queued")
        or job.attempt_count != (1 if claimed else 0)
        or job.manual_retry_count != 0
        or set(job.payload) != {"run_id"}
        or type(job.payload.get("run_id")) is not str
    ):
        return None
    try:
        run_id = UUID(cast(str, job.payload["run_id"]))
    except (ValueError, TypeError):
        return None
    run = await session.get(
        AgentResearchRunRecord, run_id, with_for_update=True, populate_existing=True
    )
    if run is None or run.status != "prepared" or run.retry_count != 0:
        return None
    model = await session.get(AgentModelConfigRecord, run.model_config_id, populate_existing=True)
    now = await session.scalar(select(func.clock_timestamp()))
    if (
        model is None
        or not isinstance(now, datetime)
        or run.model_hash != model.config_hash
        or run.pricing_version != model.version
        or job.scope_kind != "instrument"
        or job.scope_id != str(run.instrument_id)
        or job.effective_at != run.decision_time
    ):
        return None
    return run, model, now
