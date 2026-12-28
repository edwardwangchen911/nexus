"""Final, single-use dispatch checks for an already claimed Astra synthesis."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import datetime
from hashlib import sha256
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.agents.astra_sdk_profile import sdk_astra_selected
from nexus.agents.portfolio_synthesis_persistence import load_frozen_synthesis_authority
from nexus.agents.portfolio_synthesis_prompts import ORDINARY_SYNTHESIS_PROMPT_VERSIONS
from nexus.agents.research_maintenance import require_research_open
from nexus.agents.sdk_dispatch_history import recheck_sdk_dispatch
from nexus.agents.synthesis_lifecycle import BOUNDED_SYNTHESIS_JOB, SynthesisDeadline
from nexus.jobs.repository import ClaimedJob, _lock_active_claim
from nexus.monitoring.original_occupancy import require_for_account_send
from nexus.paper.account_transaction_turn import account_transaction_turn
from nexus.paper.host_probe_state import require_host_send
from nexus.paper.independent_unknown_acceptance import require_single_sol_successor_history
from nexus.paper.routine_budget import require_native_new_send
from nexus.paper.synthesis_usage_acceptance import require_synthesis_not_accepted
from nexus.persistence.models.agents import (
    AgentModelConfigRecord,
    AgentPortfolioSynthesisBudgetReservationRecord,
    AgentPortfolioSynthesisRunRecord,
    AgentPromptVersionRecord,
)
from nexus.settings import EngineSettings

if TYPE_CHECKING:
    from nexus.agents.portfolio_synthesis_worker import CodexSynthesisTransport

_INVALID = "PORTFOLIO_SYNTHESIS_AUTHORITY_INVALID"


async def _now(session: AsyncSession, lifecycle: SynthesisDeadline) -> datetime:
    at = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(at, datetime) or asyncio.get_running_loop().time() >= lifecycle.work_at:
        raise ValueError(_INVALID)
    return at


@asynccontextmanager
async def astra_synthesis_fence(
    factory: async_sessionmaker[AsyncSession],
    *,
    claim: ClaimedJob,
    transport: CodexSynthesisTransport,
    run_id: UUID,
    payload: Mapping[str, object],
    lifecycle: SynthesisDeadline,
) -> AsyncIterator[None]:
    """Recheck the locked job after model selection and hold through the SDK turn.

    The running checkpoint is already durable. No observations, terminal writes
    or retries belong to this transaction. Session close releases all locks.
    """
    from nexus.agents.astra_sdk_runtime import require_included_subscription
    from nexus.agents.portfolio_synthesis_worker import (
        CodexSynthesisTransport,
        formal_synthesis_job_qualified,
    )

    if (
        type(transport) is not CodexSynthesisTransport
        or transport._astra_id is None
        or claim.schema_version != BOUNDED_SYNTHESIS_JOB
        or claim.payload != {"run_id": str(run_id)}
    ):
        raise ValueError(_INVALID)

    async def check(session: AsyncSession, settings: EngineSettings) -> None:
        await session.begin()
        await session.execute(text("SET LOCAL lock_timeout='1s'"))
        await session.execute(text("SET LOCAL statement_timeout='5s'"))
        require_research_open()
        now = await _now(session, lifecycle)
        job, lease, _ = await _lock_active_claim(session, claim=claim, now=now)
        if (
            job.payload != claim.payload
            or job.schema_version != claim.schema_version
            or lease.expires_at != claim.expires_at
            or not await formal_synthesis_job_qualified(
                session, job, now=now, claimed=True, transport=transport
            )
        ):
            raise ValueError(_INVALID)
        run = await session.get(AgentPortfolioSynthesisRunRecord, run_id)
        if run is None or run.status != "running" or run.input_hash != job.input_hash:
            raise ValueError(_INVALID)
        await require_synthesis_not_accepted(session, run_id)
        model = await session.get(AgentModelConfigRecord, run.model_config_id)
        prompt = await session.get(AgentPromptVersionRecord, run.prompt_version_id)
        frozen = await load_frozen_synthesis_authority(session, run)
        if (
            model is None
            or not sdk_astra_selected(settings, model)
            or not transport.supports(model)
            or run.model_hash != model.config_hash
            or run.pricing_version != model.version
            or prompt is None
            or prompt.role != "portfolio_decision"
            or prompt.version != frozen.prompt_version
            or prompt.version not in ORDINARY_SYNTHESIS_PROMPT_VERSIONS
            or prompt.created_at > frozen.admitted_at
            or prompt.content_hash != run.prompt_hash
            or sha256(prompt.content.encode()).hexdigest() != run.prompt_hash
            or frozen.account_id != settings.agent_paper_account_id
            or frozen.candidate_batch_id != settings.agent_paper_candidate_batch_id
            or payload
            != {
                "instructions": prompt.content,
                "input_hash": run.input_hash,
                "frozen_input": frozen.model_dump(mode="json"),
            }
        ):
            raise ValueError(_INVALID)
        await require_single_sol_successor_history(session, account_id=frozen.account_id, now=now)
        # This account-level entry pins the original disposition when fenced.
        await require_for_account_send(session, frozen.account_id, fenced_transport=True)
        await require_native_new_send(session, kind="synthesis", run_id=run_id)
        hold = await session.scalar(
            select(AgentPortfolioSynthesisBudgetReservationRecord)
            .where(AgentPortfolioSynthesisBudgetReservationRecord.run_id == run_id)
            .execution_options(populate_existing=True)
        )
        await require_host_send(session, frozen.account_id, native_research=True)
        await recheck_sdk_dispatch(session, account=frozen.account_id)
        at = await _now(session, lifecycle)
        if (
            hold is None
            or hold.state != "reserved"
            or hold.settled_usd is not None
            or hold.pricing_version != model.version
            or hold.reserved_usd != model.worst_case_cost_usd
            or hold.business_date != at.date()
            or not frozen.admitted_at <= now <= at < frozen.expires_at
            or not model.pricing_available_at <= at < model.pricing_expires_at
            or at >= claim.expires_at
        ):
            raise ValueError(_INVALID)
        require_research_open()
        require_included_subscription(settings, at)

    async with factory() as session:
        settings = session.info.get("engine_settings")
        if not isinstance(settings, EngineSettings) or settings.agent_paper_account_id is None:
            raise ValueError(_INVALID)
        async with account_transaction_turn(settings):
            await check(session, settings)
        yield
