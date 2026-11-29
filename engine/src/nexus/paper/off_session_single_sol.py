"""Non-session allocation and send cutoff for one authorized pure research request."""

from datetime import UTC, datetime, time, timedelta
from decimal import Decimal
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.monitoring.host import (
    BATCH_PREPARATION_HEADROOM_SECONDS,
    INCREMENT_ACTION_HEADROOM_SECONDS,
)
from nexus.paper import preparation_unknown_ack, scheduled_unknown_acceptance
from nexus.paper.routine_budget import ensure_scope, require_capacity, scope
from nexus.paper.single_sol_budget import has_guard
from nexus.paper.single_sol_owner import (
    OFF_SESSION_ACTOR,
    OFF_SESSION_VERSION,
    OffSessionSingleSolBinding,
    binding_for,
)
from nexus.persistence.models.manual_paper import ManualPaperRequest
from nexus.settings import EngineSettings


async def _eligible_calendar(session: AsyncSession, now: datetime) -> UUID:
    from nexus.paper.agent_cycle_authority import select_agent_paper_service_calendar_authority

    calendar = await select_agent_paper_service_calendar_authority(session, now=now)
    eligible = await session.scalar(
        text("""SELECT EXISTS(SELECT FROM exchange_calendar_authorities a WHERE a.id=:calendar
         AND a.range_start<=LEAST(CAST(:utc_day AS date),CAST(:ny_day AS date))
         AND a.range_end>=GREATEST(CAST(:utc_day AS date),CAST(:ny_day AS date))
         AND NOT EXISTS (SELECT FROM exchange_calendar_sessions s
          WHERE s.calendar_authority_id=a.id AND s.session IN (:utc_day,:ny_day)
            AND s.created_at<=:as_of))"""),
        dict(
            calendar=calendar.calendar_authority_id,
            utc_day=now.date(),
            ny_day=calendar.local_date,
            as_of=now,
        ),
    )
    if eligible is not True:
        raise ValueError("OFF_SESSION_SOL_WINDOW_CLOSED")
    return calendar.calendar_authority_id


async def offer(
    session: AsyncSession,
    settings: EngineSettings,
    *,
    instrument_id: UUID,
    request_id: UUID | None,
    funded: bool,
    initialize_budget: bool,
) -> OffSessionSingleSolBinding:
    from nexus.paper.economic_budget_hold import held_pair_budget
    from nexus.paper.research_request import database_now
    from nexus.paper.single_sol_research import inspect_single_sol

    selection = await inspect_single_sol(session, settings, instrument_id=instrument_id)
    now, day = selection.checked_at, selection.budget_day
    if await session.scalar(
        text("""SELECT EXISTS(SELECT FROM manual_paper_requests WHERE account_id=:account
          AND contract_version=:version AND id IS DISTINCT FROM CAST(:request AS uuid))"""),
        dict(
            account=settings.agent_paper_account_id, version=OFF_SESSION_VERSION, request=request_id
        ),
    ):
        raise ValueError("OFF_SESSION_SOL_ONCE_CONSUMED")
    if await held_pair_budget(session, business_date=day) or await has_guard(session, day):
        raise ValueError("SINGLE_SOL_ECONOMIC_SCOPE_CONFLICT")
    calendar_id = await _eligible_calendar(session, now)
    deadline = datetime.combine(day, time.max, UTC)
    checked = await database_now(session)
    required = (
        0 if funded else BATCH_PREPARATION_HEADROOM_SECONDS + INCREMENT_ACTION_HEADROOM_SECONDS
    )
    if checked.date() != day or checked + timedelta(seconds=required) >= deadline:
        raise ValueError("OFF_SESSION_SOL_WINDOW_CLOSED")
    guard = (
        await ensure_scope(session, now=checked, daily_limit_usd=settings.agent_daily_budget_usd)
        if initialize_budget
        else await scope(session, day)
    )
    if ((initialize_budget or request_id is not None) and guard is None) or (
        guard is not None
        and (
            guard["day_is_session"] is not False
            or guard["calendar_id"] != calendar_id
            or guard["model_id"] != settings.agent_paper_formal_model_config_id
            or guard["account_id"] != settings.agent_paper_account_id
            or guard["batch_id"] != settings.agent_paper_candidate_batch_id
            or guard["daily_limit"] != Decimal(13)
            or guard["maximum"] != selection.single_maximum_usd
        )
    ):
        raise ValueError("SINGLE_SOL_BUDGET_SCOPE_INVALID")
    amount = Decimal(0) if funded else selection.single_maximum_usd
    if selection.daily_limit_usd != Decimal(13) or selection.used_usd + amount > Decimal(13):
        raise ValueError("SINGLE_SOL_NATURAL_BUDGET_PROTECTED")
    return OffSessionSingleSolBinding(
        instrument_id=instrument_id,
        selection_hash=selection.selection_hash,
        budget_day=day,
        calendar_id=calendar_id,
        deadline=deadline,
        preparation_proof=selection.history_proofs.get(preparation_unknown_ack.ACTION),
        scheduled_proof=selection.history_proofs.get(scheduled_unknown_acceptance.ACTION),
    )


async def require_funded_capacity(
    session: AsyncSession, settings: EngineSettings, *, run_id: UUID, now: datetime
) -> bool:
    """Use the ordinary shared allocator with an existing, exact reservation."""
    return await require_capacity(
        session,
        kind="dispatch",
        run_id=run_id,
        now=now,
        daily_limit_usd=settings.agent_daily_budget_usd,
        amount=Decimal(0),
    )


async def require_transport_window(
    session: AsyncSession, run_id: UUID, *, work_deadline: datetime, cleanup_deadline: datetime
) -> None:
    """Recheck database day at application headers, after connect and other guards."""
    from nexus.paper.research_request import database_now

    request_id = await session.scalar(
        text("""SELECT p.id FROM agent_research_runs r
          JOIN research_stage_route route ON route.run_id=r.id AND route.kind='independent'
          JOIN manual_paper_requests p ON p.id=route.scope_id AND p.contract_version=:version
          WHERE r.id=:run AND r.actor_id=:actor"""),
        dict(version=OFF_SESSION_VERSION, run=run_id, actor=OFF_SESSION_ACTOR),
    )
    if request_id is None:
        raise ValueError("SINGLE_SOL_REQUEST_BINDING_INVALID")
    request = await session.get(ManualPaperRequest, request_id)
    if request is None:
        raise ValueError("SINGLE_SOL_REQUEST_BINDING_INVALID")
    binding = binding_for(request)
    now = await database_now(session)
    if (
        now.date() != binding.budget_day
        or now >= work_deadline
        or not work_deadline < cleanup_deadline < binding.deadline
        or await _eligible_calendar(session, now) != binding.calendar_id
    ):
        raise ValueError("OFF_SESSION_SOL_WINDOW_CLOSED")
