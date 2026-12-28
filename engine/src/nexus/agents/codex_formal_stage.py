"""Pending formal stage-capacity identity, separate from frozen candidate and v6."""

import hashlib
import json
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.codex_versions import (
    BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
    FLEXIBLE_STAGE_BUDGET_CONFIG_VERSION,
    FORMAL_STAGE_CAPACITY_CONFIG_VERSION,
    FULL_INPUT_CAPACITY_CONFIG_VERSION,
)
from nexus.agents.research_job_identity import (
    read_prepared_research_job,
    research_run_job_input_hash,
)
from nexus.jobs.models import JobType, QueueName, RetryPolicy
from nexus.jobs.models import job_input_hash as job_input_hash
from nexus.persistence.models.agents import AgentModelConfigRecord, AgentResearchRunRecord
from nexus.persistence.models.runtime import Job, JobAttempt


def formal_stage_config() -> dict[str, str | int]:
    from nexus.agents.codex_sdk import MODEL_ID

    return {
        "model_id": MODEL_ID,
        "version": FORMAL_STAGE_CAPACITY_CONFIG_VERSION,
        "max_input_tokens": 96000,
        "max_output_tokens": 8192,
        "max_tool_calls": 0,
        "input_usd_per_million": "0",
        "output_usd_per_million": "0",
        "pricing_available_at": "2026-09-02T00:00:00+00:00",
        "pricing_expires_at": "2027-09-02T00:00:00+00:00",
        "billing_mode": "chatgpt_subscription",
        "max_sdk_turns": 3,
        "max_wire_bytes": 64000,
        "inline_citations": True,
        "stage_time_budget": json.dumps(
            {
                "job_absolute_seconds": 180,
                "handler_absolute_seconds": 195,
                "lease_seconds": 210,
                "terminal_reserve_seconds": 5,
                "sdk_close_reserve_seconds": 7,
                "stage_caps_seconds": {"research": 60, "critique": 45, "synthesis": 45},
                "later_phase_reserve_seconds": {"research": 104, "critique": 52, "synthesis": 0},
            },
            sort_keys=True,
        ),
    }


def formal_stage_config_hash() -> str:
    return hashlib.sha256(json.dumps(formal_stage_config(), sort_keys=True).encode()).hexdigest()


def formal_stage_model_matches(model: AgentModelConfigRecord) -> bool:
    config = formal_stage_config()
    return (
        model.version == config["version"]
        and model.config_hash == formal_stage_config_hash()
        and model.model_id == config["model_id"]
        and model.max_input_tokens == config["max_input_tokens"]
        and model.max_output_tokens == config["max_output_tokens"]
        and model.max_tool_calls == 0
        and model.input_usd_per_million == 0
        and model.output_usd_per_million == 0
        and model.pricing_available_at
        == datetime.fromisoformat(str(config["pricing_available_at"]))
        and model.pricing_expires_at == datetime.fromisoformat(str(config["pricing_expires_at"]))
    )


async def formal_stage_job_qualified(
    session: AsyncSession,
    job: Job,
    *,
    claimed: bool = False,
) -> bool:
    """Re-read frozen authority under the caller's selected Job lock, before writes."""
    prepared = await read_prepared_research_job(session, job, claimed=claimed)
    if prepared is None:
        return False
    run, model, checked_at = prepared
    if not formal_preparation_model_matches(model):
        return False
    from nexus.agents.sol_price_authority import require_configured_model_price

    try:
        await require_configured_model_price(
            session,
            model,
            now=checked_at,
            owner_created_at=run.created_at,
            error="CODEX_FORMAL_AUTHORITY_INVALID",
        )
    except ValueError:
        return False
    return job.input_hash == _formal_stage_job_hash(run)


def _formal_stage_job_hash(run: AgentResearchRunRecord) -> str:
    return research_run_job_input_hash(run, decision_time=run.decision_time.astimezone(UTC))


async def require_formal_stage_model_profile(
    session: AsyncSession,
    *,
    model_config_id: UUID | None,
    now: datetime,
    owner_created_at: datetime | None = None,
    frozen_owner: tuple[datetime, datetime] | None = None,
) -> AgentModelConfigRecord:
    from nexus.agents.platform_profile import sol_business_model_matches
    from nexus.agents.sol_price_authority import (
        frozen_sol_price_valid,
        refresh_workbench_frozen_model,
        require_configured_model_price,
    )

    if not isinstance(model_config_id, UUID):
        raise ValueError("CODEX_FORMAL_AUTHORITY_INVALID")
    pair = None
    if frozen_owner is not None:
        pair = await refresh_workbench_frozen_model(
            session, model_config_id, decision_at=frozen_owner[0], owner_created_at=frozen_owner[1]
        )
    model = (
        pair[0]
        if pair is not None
        else await session.get(AgentModelConfigRecord, model_config_id, populate_existing=True)
    )
    if model is None or not formal_preparation_model_matches(model) or model.created_at > now:
        raise ValueError("CODEX_FORMAL_AUTHORITY_INVALID")
    if frozen_owner is not None and sol_business_model_matches(model):
        decision_at, created_at = frozen_owner
        valid = (
            pair[1]
            if pair is not None
            else await frozen_sol_price_valid(
                session, model.id, decision_at=decision_at, owner_created_at=created_at
            )
        )
        if not valid:
            raise ValueError("CODEX_FORMAL_AUTHORITY_INVALID")
    else:
        await require_configured_model_price(
            session,
            model,
            now=now,
            owner_created_at=owner_created_at,
            error="CODEX_FORMAL_AUTHORITY_INVALID",
        )
    return model


def formal_preparation_model_matches(model: AgentModelConfigRecord) -> bool:
    """Exact preparation/Worker identity; output eligibility is checked separately."""
    from nexus.agents.astra_sdk_profile import SDK_ASTRA_MODEL, sdk_astra_model_matches
    from nexus.agents.codex_versions import FULL_INPUT_CAPACITY_CONFIG_VERSION
    from nexus.agents.platform_profile import sol_business_model_matches

    if getattr(model, "platform_profile", None) is not None:
        return sol_business_model_matches(model)
    if model.model_id == SDK_ASTRA_MODEL:
        return sdk_astra_model_matches(model)

    if model.version in {
        FULL_INPUT_CAPACITY_CONFIG_VERSION,
        FLEXIBLE_STAGE_BUDGET_CONFIG_VERSION,
        BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
    }:
        from nexus.agents.codex_capacity import capacity_model_matches

        return capacity_model_matches(
            model,
            flexible_stage_budget=model.version == FLEXIBLE_STAGE_BUDGET_CONFIG_VERSION,
            bounded_stage_budget=model.version == BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
        )
    return formal_stage_model_matches(model)


async def require_formal_preparation_model_profile(
    session: AsyncSession, *, model_config_id: UUID | None, now: datetime
) -> AgentModelConfigRecord:
    return await require_formal_stage_model_profile(
        session, model_config_id=model_config_id, now=now
    )


async def formal_stage_output_qualified(
    session: AsyncSession,
    run_id: UUID,
    *,
    decision_time: datetime,
    terminal_proof_at_decision: bool = False,
) -> bool:
    """Qualify frozen formal research independently of content acceptance.

    Historical monitoring sources also require the terminal and cleanup receipts
    to be visible at the decision cutoff.
    """
    if not isinstance(decision_time, datetime) or decision_time.tzinfo != UTC:
        return False
    from nexus.agents.paper_context import current_daily_sec_parses

    owner = current_daily_sec_parses(session)
    pair = None
    if owner is not None:
        # Same verified workbench snapshot. Keep both original reloads and
        # avoid touching a model belonging to an ineligible run.
        pair = (
            await session.execute(
                select(AgentResearchRunRecord, AgentModelConfigRecord)
                .join(
                    AgentModelConfigRecord,
                    AgentModelConfigRecord.id == AgentResearchRunRecord.model_config_id,
                )
                .where(
                    AgentResearchRunRecord.id == run_id,
                    AgentResearchRunRecord.status == "completed",
                    AgentResearchRunRecord.retry_count == 0,
                )
                .execution_options(populate_existing=True)
            )
        ).one_or_none()
    if pair is not None:
        run, model = pair
    else:
        run = await session.get(AgentResearchRunRecord, run_id, populate_existing=True)
        if run is None or run.status != "completed" or run.retry_count != 0:
            return False
        model = await session.get(
            AgentModelConfigRecord, run.model_config_id, populate_existing=True
        )
    from nexus.agents.platform_profile import sol_business_model_matches

    platform = model is not None and sol_business_model_matches(model)
    if not platform and run.pricing_version not in {
        FORMAL_STAGE_CAPACITY_CONFIG_VERSION,
        FULL_INPUT_CAPACITY_CONFIG_VERSION,
        BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
        FLEXIBLE_STAGE_BUDGET_CONFIG_VERSION,
    }:
        return False
    # Never retain a clock or a price decision. Fuse the two reads only
    # after the original refresh and for an eligible, unchanged workbench scan.
    price_valid: bool | None = None
    checked_at: object
    if (
        owner is not None
        and pair is not None
        and current_daily_sec_parses(session) is owner
        and platform
        and model is not None
        and model.created_at <= decision_time
        and model.pricing_available_at <= decision_time
        and run.model_hash == model.config_hash
        and run.pricing_version == model.version
    ):
        from nexus.agents.sol_price_authority import read_frozen_sol_price_with_clock

        checked_at, price_valid = await read_frozen_sol_price_with_clock(
            session,
            model.id,
            decision_at=run.decision_time,
            owner_created_at=run.created_at,
            cutoff=decision_time,
        )
        if current_daily_sec_parses(session) is not owner:
            price_valid = None
    if price_valid is None:
        checked_at = await session.scalar(select(func.clock_timestamp()))
    if (
        model is None
        or not isinstance(checked_at, datetime)
        or not formal_preparation_model_matches(model)
        or decision_time > checked_at
        or model.created_at > decision_time
        or model.pricing_available_at > decision_time
        or not platform
        and checked_at >= model.pricing_expires_at
        or run.model_hash != model.config_hash
        or run.pricing_version != model.version
    ):
        return False
    if platform:
        from nexus.agents.sol_price_authority import frozen_sol_price_valid

        if price_valid is None:
            price_valid = await frozen_sol_price_valid(
                session, model.id, decision_at=run.decision_time, owner_created_at=run.created_at
            )
        if not price_valid:
            return False
    if platform or run.pricing_version in {
        FULL_INPUT_CAPACITY_CONFIG_VERSION,
        BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
        FLEXIBLE_STAGE_BUDGET_CONFIG_VERSION,
    }:
        from nexus.agents.capacity_cycle import capacity_output_mode_qualified

        if not await capacity_output_mode_qualified(session, run, formal=True):
            return False
    if platform:
        from nexus.agents.research_stages.proof import read_terminal_proof

        try:
            proof = await read_terminal_proof(
                session,
                run_id=run.id,
                now=decision_time if terminal_proof_at_decision else checked_at,
            )
        except ValueError:
            return False
        if proof is None or not proof.known or not proof.cleanup_confirmed:
            return False
    from nexus.workbench.snapshot_mode import display_mode

    paired = None
    if (
        owner is not None
        and current_daily_sec_parses(session) is owner
        and (mode := display_mode(session)) is not None
    ):
        paired = await _display_job_attempt(session, run.id)
        if current_daily_sec_parses(session) is not owner or display_mode(session) is not mode:
            paired = None
    jobs = (
        (paired[0],)
        if paired is not None
        else tuple(
            await session.scalars(
                select(Job)
                .where(Job.payload["run_id"].astext == str(run.id))
                .limit(2)
                .execution_options(populate_existing=True)
            )
        )
    )
    if len(jobs) != 1:
        return False
    job = jobs[0]
    if (
        job.job_type != JobType.AGENT_PAPER_RESEARCH.value
        or job.queue != QueueName.GENERAL.value
        or job.schema_version != "agent_research_job_v1"
        or job.retry_policy != RetryPolicy.AUTOMATIC_SAFE.value
        or job.status != "succeeded"
        or job.finished_at is None
        or job.finished_at > decision_time
        or job.max_attempts != 1
        or job.attempt_count != 1
        or job.manual_retry_count != 0
        or job.payload != {"run_id": str(run.id)}
        or job.scope_kind != "instrument"
        or job.scope_id != str(run.instrument_id)
        or job.effective_at != run.decision_time
        or job.input_hash != _formal_stage_job_hash(run)
    ):
        return False
    attempts = (
        (paired[1],)
        if paired is not None
        else tuple(
            await session.scalars(
                select(JobAttempt)
                .where(JobAttempt.job_id == job.id)
                .limit(2)
                .execution_options(populate_existing=True)
            )
        )
    )
    return (
        len(attempts) == 1
        and attempts[0].attempt_no == 1
        and attempts[0].outcome == "succeeded"
        and attempts[0].finished_at is not None
        and attempts[0].finished_at <= decision_time
        and attempts[0].error_code is None
    )


async def _display_job_attempt(
    session: AsyncSession, run_id: UUID
) -> tuple[Job, JobAttempt] | None:
    # One fresh read for adjacent explicit reloads. Keep the LEFT JOIN and
    # apply the limit to the joined set: two jobs with missing attempts must
    # not become one valid job. Non-unique results use the original queries.
    rows = (
        await session.execute(
            select(Job, JobAttempt)
            .outerjoin(JobAttempt, JobAttempt.job_id == Job.id)
            .where(Job.payload["run_id"].astext == str(run_id))
            .limit(2)
            .execution_options(populate_existing=True)
        )
    ).all()
    if len(rows) != 1:
        return None
    job, attempt = rows[0]
    if attempt is None or attempt.job_id != job.id:
        return None
    return job, attempt
