"""Account-bound request index and optional read-only estimate. Neither grants admission."""

from datetime import datetime
from decimal import Decimal
from typing import cast
from uuid import UUID

from sqlalchemy import String, select, true
from sqlalchemy import cast as sql_cast
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.codex_formal_stage import require_formal_stage_model_profile
from nexus.agents.codex_sdk import MODEL_ID as SDK_MODEL
from nexus.agents.persistence import _shared_daily_budget_used
from nexus.api.errors import NexusError
from nexus.api.schemas.workbench import ResearchBudgetPreview, SavedRequestSummary
from nexus.domain.decimal import decimal_to_string
from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch
from nexus.paper.manual_astra import check_manual_astra
from nexus.paper.native_budget import (
    ASTRA_MODEL,
    credentialless_read_only,
    native_budget_matches,
    require_compatible_budget_day,
)
from nexus.persistence.models.manual_paper import ManualPaperRequest, ManualPaperRequestEvent
from nexus.persistence.models.paper import AgentPaperCycleEventRecord, AgentPaperCycleRecord
from nexus.settings import AgentRuntimeMode, EngineSettings


async def read_recent_requests(
    session: AsyncSession, account_id: UUID, now: datetime
) -> tuple[SavedRequestSummary, ...]:
    """Bound the request set before looking up its last events. No proof or cost reads."""
    request = ManualPaperRequest
    event = ManualPaperRequestEvent
    first = AgentPaperCycleEventRecord
    cycle = AgentPaperCycleRecord
    recent = (
        select(
            request.id,
            request.mode,
            request.requested_at,
            request.candidate_batch_id,
            request.model_config_id,
            request.model_hash,
        )
        .where(
            request.account_id == account_id, request.created_at <= now, request.requested_at <= now
        )
        .order_by(request.requested_at.desc(), request.id.desc())
        .limit(6)
        .subquery()
    )
    latest = (
        select(event.status, event.cycle_id)
        .where(event.request_id == recent.c.id, event.occurred_at <= now, event.created_at <= now)
        .order_by(event.sequence.desc())
        .limit(1)
        .correlate(recent)
        .lateral()
    )

    rows = await session.execute(
        select(
            recent.c.id.label("request_id"),
            recent.c.requested_at,
            recent.c.mode,
            latest.c.status,
            first.cycle_id.label("cycle_id"),
        )
        .select_from(recent)
        .outerjoin(latest, true())
        .outerjoin(
            cycle,
            (cycle.id == latest.c.cycle_id)
            & (cycle.account_id == account_id)
            & (cycle.created_at <= now)
            & (cycle.candidate_batch_id == recent.c.candidate_batch_id)
            & (cycle.decision_time >= recent.c.requested_at)
            & (cycle.decision_time <= now),
        )
        .outerjoin(
            first,
            (first.cycle_id == cycle.id)
            & (first.sequence == 1)
            & (first.created_at <= now)
            & (first.occurred_at <= now)
            & (first.fact_ids["manual_request_id"].astext == sql_cast(recent.c.id, String))
            & (first.fact_ids["manual_mode"].astext == recent.c.mode)
            & (
                first.fact_ids["formal_model_config_id"].astext
                == sql_cast(recent.c.model_config_id, String)
            )
            & (first.fact_ids["formal_model_hash"].astext == recent.c.model_hash),
        )
        .order_by(recent.c.requested_at.desc(), recent.c.id.desc())
    )
    return tuple(
        SavedRequestSummary.model_validate({**row, "status": row["status"] or "unknown"})
        for row in rows.mappings()
    )


async def research_preview(
    session: AsyncSession, account_id: UUID, now: datetime
) -> ResearchBudgetPreview | None:
    """Reuse the chosen profile and ledger. Do not lock, register, reserve or fetch prices."""
    settings = session.info.get("engine_settings")
    if (
        not isinstance(settings, EngineSettings)
        or settings.agent_paper_account_id != account_id
        or not settings.agent_paper_formal_model_config_id
        or not settings.agent_paper_candidate_batch_id
        or settings.formal_budget_protection_enabled
    ):
        return None
    try:
        _, members = await validate_agent_paper_candidate_batch(
            session,
            account_id=account_id,
            batch_id=settings.agent_paper_candidate_batch_id,
            as_of=now,
            independent_research=settings.research_admission_mode == AgentRuntimeMode.RESPONSES,
        )
        model = await require_formal_stage_model_profile(
            session, model_config_id=settings.agent_paper_formal_model_config_id, now=now
        )
        cap = settings.agent_daily_budget_usd
        unit = model.worst_case_cost_usd
        mode = settings.research_admission_mode
        read_only = await credentialless_read_only(session, settings)
        await check_manual_astra(session, settings, model, now)
        if mode is AgentRuntimeMode.CODEX_SDK:
            # Both Astra routes share a public name. Only a verified SDK
            # profile on the credential-free API has no USD reservation.
            if (
                not read_only
                or model.id != settings.agent_paper_formal_model_config_id
                or model.platform_profile is not None
                or model.model_id not in (SDK_MODEL, ASTRA_MODEL)
                or unit != 0
            ):
                return None
        else:
            if not native_budget_matches(settings, model, read_only=read_only):
                return None
            if model.model_id != ASTRA_MODEL:
                await require_compatible_budget_day(session, day=now.date(), daily_limit_usd=cap)
        remaining = None
        try:
            used = await _shared_daily_budget_used(session, business_date=now.date())
            if used >= 0:
                remaining = decimal_to_string(max(Decimal(0), cap - used).normalize())
        except (ValueError, NexusError):
            # Unknown usage is never zero usage.
            pass
        return ResearchBudgetPreview(
            billing_mode="codex_sdk" if mode is AgentRuntimeMode.CODEX_SDK else "responses",
            budget_day=now.date(),
            symbols=tuple(m.symbol for m in members),
            model=cast(str, model.model_id),
            research_max_usd=decimal_to_string((unit * len(members)).normalize()),
            with_synthesis_max_usd=decimal_to_string((unit * (len(members) + 1)).normalize()),
            daily_limit_usd=decimal_to_string(cap),
            ledger_remaining_usd=remaining,
        )
    except (ValueError, NexusError):
        return None
