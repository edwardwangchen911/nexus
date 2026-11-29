"""Schedule keyless official Sol observations independently of research admission."""

import asyncio
import hashlib
import logging
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select, text
from sqlalchemy.engine import RowMapping
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.agents.sol_official_prices import (
    OFFICIAL_PRICE_URL,
    SolStandardPrices,
    parse_standard_prices,
)
from nexus.agents.sol_official_prices import read_official_document as _read_official_document
from nexus.audit.service import append_audit_event
from nexus.persistence.models.runtime import AuditEvent

_ACTOR = "local:platform-profile"
_ACTION = "platform.sol_standard_price_checked"
_SCHEMA = "sol_official_prices_v1"
_INVALID_SOURCE = "SOL_PRICE_SOURCE_UNRECOGNIZED"
_SOURCE_UNAVAILABLE = "SOL_PRICE_SOURCE_UNAVAILABLE"
_LOG = logging.getLogger(__name__)

type FailureCode = Literal["SOL_PRICE_SOURCE_UNRECOGNIZED", "SOL_PRICE_SOURCE_UNAVAILABLE"]


class SolPricingStatus(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    status: Literal["not_checked", "verified", "stale", "unavailable"]
    last_attempt_at: datetime | None = None
    verified_at: datetime | None = None
    failure_code: FailureCode | None = None
    rate_change: Literal["initial", "unchanged", "changed"] | None = None
    configured_price_age_warning: bool | None = None
    source_sha256: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")] | None = None
    prices: SolStandardPrices | None = None


async def _latest(session: AsyncSession, *, success_only: bool = False) -> RowMapping | None:
    query = (
        select(
            AuditEvent.occurred_at.label("observed_at"),
            AuditEvent.payload["failure_code"].as_string().label("failure_code"),
            AuditEvent.payload["rate_change"].as_string().label("rate_change"),
            AuditEvent.payload["source_sha256"].as_string().label("source_sha256"),
            AuditEvent.payload["prices"].label("prices"),
        )
        .where(
            AuditEvent.actor_id == _ACTOR,
            AuditEvent.action == _ACTION,
            AuditEvent.schema_version == _SCHEMA,
        )
        .order_by(AuditEvent.event_seq.desc())
        .limit(1)
    )
    if success_only:
        query = query.where(AuditEvent.payload["failure_code"].as_string().is_(None))
    return (await session.execute(query)).mappings().one_or_none()


async def read_sol_pricing_status(session: AsyncSession, *, now: datetime) -> SolPricingStatus:
    """Read only stored observations. A failed check never replaces the last quote."""
    latest = await _latest(session)
    if latest is None:
        return SolPricingStatus(status="not_checked")
    failure = latest["failure_code"]
    successful = latest if failure is None else await _latest(session, success_only=True)
    if successful is None:
        return SolPricingStatus(
            status="unavailable", last_attempt_at=latest["observed_at"], failure_code=failure
        )
    observed = successful["observed_at"]
    if not observed <= latest["observed_at"] <= now:
        return SolPricingStatus(status="unavailable")
    return SolPricingStatus(
        status="stale" if now - observed >= timedelta(days=1) else "verified",
        last_attempt_at=latest["observed_at"],
        verified_at=observed,
        failure_code=failure,
        rate_change=successful["rate_change"],
        source_sha256=successful["source_sha256"],
        prices=SolStandardPrices.model_validate(successful["prices"]),
    )


async def _utc_database_clock(session: AsyncSession) -> datetime:
    now = await session.scalar(text("SELECT clock_timestamp()"))
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("SOL_PRICE_CLOCK_INVALID")
    return now.astimezone(UTC)


async def refresh_sol_prices(factory: async_sessionmaker[AsyncSession]) -> dict[str, object]:
    """One due UTC-day observation, shared by the background task and local CLI."""
    async with factory() as session:
        async with asyncio.timeout(15):
            transaction = await session.begin()
            result = await _check_due_price(session)
        if result["public_source_requests"] == 0:
            return result
        try:
            async with asyncio.timeout(3):
                await transaction.commit()
        except (SQLAlchemyError, TimeoutError):
            return {
                "status": "unknown",
                "failure_code": "SOL_PRICE_REFRESH_UNCONFIRMED",
                "public_source_requests": 1,
            }
        return result


async def _check_due_price(session: AsyncSession) -> dict[str, object]:
    await session.execute(text("SET LOCAL statement_timeout='3s'"))
    await session.execute(text("SET LOCAL lock_timeout='1s'"))
    locked = await session.scalar(
        text("SELECT pg_try_advisory_xact_lock(hashtextextended('nexus:sol-price-check',0))")
    )
    if locked is not True:
        return {"status": "busy", "public_source_requests": 0}
    now = await _utc_database_clock(session)
    last = await _latest(session)
    if last is not None:
        if last["observed_at"] > now:
            raise ValueError("SOL_PRICE_CLOCK_INVALID")
        if last["observed_at"].date() == now.date():
            return {"status": "already_checked", "public_source_requests": 0}
    payload: dict[str, object] = {
        "source_url": OFFICIAL_PRICE_URL,
        "started_at": now.isoformat(),
        "publisher_effective_at": None,
        "failure_code": None,
    }
    try:
        document = await _read_official_document()
        prices = parse_standard_prices(document)
    except (httpx.HTTPError, TimeoutError):
        payload["failure_code"] = _SOURCE_UNAVAILABLE
    except ValueError:
        payload["failure_code"] = _INVALID_SOURCE
    else:
        previous = (
            last
            if last is not None and last["failure_code"] is None
            else await _latest(session, success_only=True)
        )
        snapshot = prices.model_dump(mode="json")
        change = (
            "initial"
            if previous is None
            else ("unchanged" if previous["prices"] == snapshot else "changed")
        )
        payload.update(
            source_sha256=hashlib.sha256(document.encode("utf-8")).hexdigest(),
            source_document=document,
            prices=snapshot,
            rate_change=change,
        )
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended('nexus:sol-price-publication',0))")
    )
    finished = await _utc_database_clock(session)
    if finished < now:
        raise ValueError("SOL_PRICE_CLOCK_INVALID")
    await append_audit_event(
        session,
        actor_id=_ACTOR,
        action=_ACTION,
        schema_version=_SCHEMA,
        payload=payload,
        occurred_at=finished,
    )
    return {
        "status": "verified" if payload["failure_code"] is None else "unavailable",
        "failure_code": payload["failure_code"],
        "public_source_requests": 1,
    }


async def run_sol_pricing_refresher(factory: async_sessionmaker[AsyncSession]) -> None:
    while True:
        try:
            result = await refresh_sol_prices(factory)
            if result["status"] == "unknown":
                _LOG.warning("SOL_PRICE_REFRESH_UNCONFIRMED")
        except Exception:
            # Public pricing has no bearing on API liveness or SEC monitoring.
            _LOG.warning("SOL_PRICE_REFRESH_UNCONFIRMED")
        await asyncio.sleep(15 * 60)
