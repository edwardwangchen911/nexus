"""Shared paid Sol price checks. Historic usage keeps its original frozen price."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.platform_profile import sol_business_model_matches
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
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


async def frozen_sol_price_valid(
    session: AsyncSession,
    model_id: UUID,
    *,
    decision_at: datetime,
    owner_created_at: datetime,
) -> bool:
    return (
        await session.scalar(
            text("SELECT public.nexus_sol_frozen_price_valid(:model,:decision,:owner)"),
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
    # The transport rechecks on the same transaction at headers.started. Keep
    # the schema lock through that boundary, and sample the head after locking.
    schema_locked = await session.scalar(
        text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:scope,0))"),
        {"scope": SCHEMA_ADMISSION_LOCK_KEY},
    )
    if schema_locked is not True:
        raise ValueError("SOL_PAID_WRITER_SCHEMA_MISMATCH")
    writer = await session.scalar(
        text("""
            SELECT set_config('nexus.sol_paid_writer',
                              'sol-paid-send-v1:' || :head || ':' ||
                              pg_current_xact_id()::text,true)
            WHERE (SELECT version_num FROM alembic_version) = :head
        """),
        {"head": CURRENT_MIGRATION_HEAD},
    )
    if writer is None:
        raise ValueError("SOL_PAID_WRITER_SCHEMA_MISMATCH")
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
