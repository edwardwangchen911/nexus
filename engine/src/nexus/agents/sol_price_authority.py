"""Shared paid Sol price checks. Historic usage keeps its original frozen price."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import Boolean, DateTime, bindparam, func, inspect, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.platform_profile import sol_business_model_matches
from nexus.persistence.models.agents import AgentModelConfigRecord

PRICE_ERRORS = frozenset(
    {
        "PLATFORM_PRICE_SOURCE_MISSING",
        "PLATFORM_PRICE_SCOPE_UNCONFIRMED",
        "PLATFORM_PRICE_CHANGED",
        "PLATFORM_PRICE_WINDOW_INVALID",
    }
)


async def require_sol_paid_price(
    session: AsyncSession,
    *,
    model_id: UUID,
    now: datetime,
    owner_created_at: datetime | None = None,
) -> None:
    result = await session.scalar(
        text("SELECT public.nexus_sol_paid_price_status(:model,:at,:owner)"),
        dict(model=model_id, at=now, owner=owner_created_at),
    )
    if result != "ok":
        raise ValueError(result if result in PRICE_ERRORS else "PLATFORM_PRICE_SCOPE_UNCONFIRMED")


async def require_configured_model_price(
    session: AsyncSession,
    model: AgentModelConfigRecord,
    *,
    now: datetime,
    error: str,
    owner_created_at: datetime | None = None,
) -> None:
    if sol_business_model_matches(model):
        await require_sol_paid_price(
            session, model_id=model.id, now=now, owner_created_at=owner_created_at
        )
    elif not model.pricing_available_at <= now < model.pricing_expires_at:
        raise ValueError(error)


_FROZEN_PRICE = "public.nexus_sol_frozen_price_valid(:model,:decision,:owner)"


def _workbench_reader(session: AsyncSession) -> object | None:
    from nexus.agents.paper_context import current_daily_sec_parses

    reader = current_daily_sec_parses(session)
    if reader is None:
        return None
    from nexus.paper.history_seal import terminal_proof_read_session
    from nexus.workbench.history_versions import inputs_supported

    if terminal_proof_read_session.get() is not session or not inputs_supported(session):
        return None
    return reader


_FROZEN_MODEL_READ = (
    select(
        AgentModelConfigRecord,
        func.public.nexus_sol_frozen_price_valid(
            AgentModelConfigRecord.id,
            bindparam("decision", type_=DateTime(timezone=True)),
            bindparam("owner", type_=DateTime(timezone=True)),
            type_=Boolean(),
        ),
    )
    .where(AgentModelConfigRecord.id == bindparam("model"))
    .execution_options(populate_existing=True)
)


async def refresh_workbench_frozen_model(
    session: AsyncSession,
    model_id: UUID,
    *,
    decision_at: datetime,
    owner_created_at: datetime,
) -> tuple[AgentModelConfigRecord, bool] | None:
    """A known native model selects the query. Only its fresh row and price may qualify."""
    reader = _workbench_reader(session)
    if reader is None:
        return None
    prior = session.identity_map.get(session.identity_key(AgentModelConfigRecord, model_id))
    if (
        not isinstance(prior, AgentModelConfigRecord)
        or inspect(prior).unloaded
        or not isinstance(prior.platform_profile, dict)
    ):
        return None
    result = await session.execute(
        _FROZEN_MODEL_READ, dict(model=model_id, decision=decision_at, owner=owner_created_at)
    )
    pair = result.one_or_none()
    if pair is None or _workbench_reader(session) is not reader or pair[0].id != model_id:
        return None
    model, valid = pair
    return model, valid is True


async def workbench_source_price_and_clock(
    session: AsyncSession, model_id: UUID, *, decision_at: datetime, owner_created_at: datetime
) -> tuple[bool, datetime] | None:
    """Independent historical sources check price first, then sample a fresh DB clock."""
    reader = _workbench_reader(session)
    if reader is None:
        return None
    valid, checked_at = (
        await session.execute(
            text(
                f"WITH price AS MATERIALIZED (SELECT {_FROZEN_PRICE} AS valid) "
                "SELECT valid, clock_timestamp() FROM price"
            ),
            dict(model=model_id, decision=decision_at, owner=owner_created_at),
        )
    ).one()
    if _workbench_reader(session) is not reader:
        return None
    return valid is True, checked_at


async def read_frozen_sol_price_with_clock(
    session: AsyncSession,
    model_id: UUID,
    *,
    decision_at: datetime,
    owner_created_at: datetime,
    cutoff: datetime,
) -> tuple[datetime, bool]:
    """Sample one fresh database clock before checking the historical price."""
    checked_at, valid = (
        await session.execute(
            text(
                "SELECT checked_at, CASE WHEN checked_at >= :cutoff "
                f"THEN {_FROZEN_PRICE} ELSE false END "
                "FROM (SELECT clock_timestamp() AS checked_at) stamp"
            ),
            dict(model=model_id, decision=decision_at, owner=owner_created_at, cutoff=cutoff),
        )
    ).one()
    return checked_at, valid is True


async def frozen_sol_price_valid(
    session: AsyncSession,
    model_id: UUID,
    *,
    decision_at: datetime,
    owner_created_at: datetime,
) -> bool:
    return (
        await session.scalar(
            text(f"SELECT {_FROZEN_PRICE}"),
            dict(model=model_id, decision=decision_at, owner=owner_created_at),
        )
        is True
    )


async def require_final_sol_price(
    session: AsyncSession, *, model_id: UUID, owner_created_at: datetime
) -> None:
    """Order the final send against publication of contradictory price evidence."""
    if await session.scalar(text("SHOW transaction_isolation")) != "read committed":
        raise ValueError("PLATFORM_PRICE_SCOPE_UNCONFIRMED")
    locked = await session.scalar(
        text(
            "SELECT pg_try_advisory_xact_lock_shared("
            "hashtextextended('nexus:sol-price-publication',0))"
        )
    )
    if locked is not True:
        raise ValueError("PLATFORM_PRICE_SCOPE_UNCONFIRMED")
    now = await session.scalar(text("SELECT clock_timestamp()"))
    if not isinstance(now, datetime):
        raise ValueError("PLATFORM_PRICE_SCOPE_UNCONFIRMED")
    await require_sol_paid_price(
        session,
        model_id=model_id,
        now=now,
        owner_created_at=owner_created_at,
    )
