"""Versioned independent owners reuse one immutable daily protection context."""

from datetime import date, datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.paper.research_request import database_now
from nexus.paper.routine_budget import require_new_send
from nexus.paper.routine_budget import scope as routine_scope
from nexus.paper.single_sol_budget import (
    freeze_single_sol_budget,
    has_guard,
    require_single_sol_capacity,
)
from nexus.paper.single_sol_obligations import original_slot
from nexus.paper.single_sol_owner import BudgetedSingleSolBinding, binding_for, research_identity
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.persistence.models.manual_paper import ManualPaperRequest
from nexus.settings import EngineSettings


async def require_shared_sol_schema(session: AsyncSession) -> None:
    """Keep v5 writes and the exact database head in one transaction."""
    await session.execute(
        text(
            "SELECT pg_catalog.pg_advisory_xact_lock_shared(pg_catalog.hashtextextended(:key, 0))"
        ),
        {"key": SCHEMA_ADMISSION_LOCK_KEY},
    )
    if (
        await session.scalar(
            text(
                "SELECT CASE WHEN count(*) = 1 THEN min(version_num) END "
                "FROM public.alembic_version"
            )
        )
        != CURRENT_MIGRATION_HEAD
    ):
        raise ValueError("MANUAL_CONFIGURATION_UNAVAILABLE")


async def protection_context_hash(
    session: AsyncSession,
    settings: EngineSettings,
    *,
    day: date,
    calendar_id: UUID,
    allow_routine: bool = False,
) -> str:
    """Bind immutable policy, never the changing balance or the new owner's identity."""
    model = await session.get(AgentModelConfigRecord, settings.agent_paper_formal_model_config_id)
    if model is None or settings.agent_paper_account_id is None:
        raise ValueError("SINGLE_SOL_BUDGET_SCOPE_INVALID")
    if (await database_now(session)).date() != day:
        raise ValueError("SINGLE_SOL_BUDGET_WINDOW_CLOSED")
    expected = await session.scalar(
        text("""SELECT single_sol_day_context_hash(
          CAST(:day AS date),CAST(:account AS uuid),CAST(:batch AS uuid),CAST(:model AS uuid),
          CAST(:calendar AS uuid),CAST(:slot AS timestamptz),CAST(:limit AS numeric),
          CAST(:maximum AS numeric))"""),
        dict(
            day=day,
            account=settings.agent_paper_account_id,
            batch=settings.agent_paper_candidate_batch_id,
            model=model.id,
            calendar=calendar_id,
            slot=original_slot(day),
            limit=settings.agent_daily_budget_usd,
            maximum=model.worst_case_cost_usd,
        ),
    )
    if not isinstance(expected, str) or len(expected) != 64:
        raise ValueError("SINGLE_SOL_BUDGET_SCOPE_INVALID")
    legacy = await has_guard(session, day)
    routine = await routine_scope(session, day) if allow_routine else None
    if routine is not None and (
        legacy
        or not routine["day_is_session"]
        or (
            routine["account_id"],
            routine["batch_id"],
            routine["model_id"],
            routine["calendar_id"],
            routine["slot"],
            routine["daily_limit"],
            routine["maximum"],
        )
        != (
            settings.agent_paper_account_id,
            settings.agent_paper_candidate_batch_id,
            model.id,
            calendar_id,
            original_slot(day),
            settings.agent_daily_budget_usd,
            model.worst_case_cost_usd,
        )
    ):
        raise ValueError("SINGLE_SOL_BUDGET_SCOPE_INVALID")
    if legacy:
        actual = await session.scalar(
            text("""SELECT single_sol_day_context_hash(budget_day,account_id,batch_id,
            model_id,calendar_id,slot,daily_limit,maximum)
            FROM single_sol_budget_scopes WHERE budget_day=:day"""),
            {"day": day},
        )
        if actual != expected:
            raise ValueError("SINGLE_SOL_BUDGET_SCOPE_INVALID")
    return expected


async def require_budgeted_dispatch_capacity(
    session: AsyncSession,
    *,
    run_id: UUID,
    now: datetime,
    daily_limit_usd: Decimal,
    allow_routine: bool = False,
) -> None:
    """Recheck capacity with the native reservation already included in shared spend."""
    if allow_routine and await routine_scope(session, now.date()) is not None:
        await require_new_send(
            session, business_date=now.date(), daily_limit_usd=daily_limit_usd, read_only=True
        )
        return
    if not await require_single_sol_capacity(
        session,
        kind="dispatch",
        run_id=run_id,
        now=now,
        daily_limit_usd=daily_limit_usd,
        amount=Decimal(0),
    ):
        raise ValueError("SINGLE_SOL_BUDGET_SCOPE_INVALID")


async def freeze_or_reuse_protection(
    session: AsyncSession, settings: EngineSettings, *, row: ManualPaperRequest, run_id: UUID
) -> None:
    """The new owner and reservation must be born together; never adopt an old reserve."""
    binding = binding_for(row)
    if row.contract_version not in {5, 6} or not isinstance(binding, BudgetedSingleSolBinding):
        raise ValueError("SINGLE_SOL_REQUEST_BINDING_INVALID")
    allow_routine = row.contract_version == 5
    current = await protection_context_hash(
        session,
        settings,
        day=binding.budget_day,
        calendar_id=binding.calendar_id,
        allow_routine=allow_routine,
    )
    if current != binding.protection_context_hash:
        raise ValueError("SINGLE_SOL_REQUEST_BINDING_INVALID")
    if not await has_guard(session, binding.budget_day) and (
        not allow_routine or await routine_scope(session, binding.budget_day) is None
    ):
        await freeze_single_sol_budget(
            session,
            settings,
            run_id=run_id,
            instrument_id=binding.instrument_id,
            calendar_authority_id=binding.calendar_id,
            source_actor=research_identity(row.contract_version)[0],
        )
    owned = await session.scalar(
        text("""SELECT 1 FROM agent_research_runs r
        JOIN agent_daily_budget_reservations b ON b.run_id=r.id
        JOIN agent_model_configs m ON m.id=r.model_config_id
        WHERE r.id=:run AND r.actor_id=:actor
        AND r.idempotency_key=:prefix||':'||CAST(CAST(:request AS uuid) AS text)||':'||
                CAST(CAST(:instrument AS uuid) AS text)
        AND r.instrument_id=:instrument AND r.model_config_id=:model AND r.status='prepared'
        AND r.model_hash=m.config_hash AND r.pricing_version=m.version
        AND b.pricing_version=m.version AND b.business_date=:day AND b.state='reserved'
        AND b.settled_usd IS NULL AND b.reserved_usd=r.reserved_cost_usd
        AND pg_xact_status(b.xmin::text::xid8)='in progress'"""),
        dict(
            run=run_id,
            actor=research_identity(row.contract_version)[0],
            prefix=research_identity(row.contract_version)[1],
            request=row.id,
            instrument=binding.instrument_id,
            model=row.model_config_id,
            day=binding.budget_day,
        ),
    )
    if not owned:
        raise ValueError("SINGLE_SOL_BUDGET_SCOPE_INVALID")
    await require_budgeted_dispatch_capacity(
        session,
        run_id=run_id,
        now=await database_now(session),
        daily_limit_usd=settings.agent_daily_budget_usd,
        allow_routine=allow_routine,
    )
