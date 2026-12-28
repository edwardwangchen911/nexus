"""Read the configured Astra quote from the archived Standard table, without a refresh."""

from datetime import datetime, timedelta
from hashlib import sha256
from typing import Literal

from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.platform_pricing import ASTRA_MODEL, OFFICIAL_PRICE_URL
from nexus.agents.sol_official_prices import SolStandardPrices, parse_standard_prices
from nexus.persistence.models.agents import AgentModelConfigRecord


class AstraPricingStatus(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    status: Literal["not_checked", "verified", "stale", "unavailable"]
    last_check_failed: bool = False
    verified_at: datetime | None = None
    prices: SolStandardPrices | None = None
    configured_price_expires_at: datetime | None = None
    configured_price_status: Literal["valid", "expired", "changed", "unconfirmed"] = "unconfirmed"


async def read_astra_pricing_status(
    session: AsyncSession, model: AgentModelConfigRecord, *, now: datetime
) -> AstraPricingStatus:
    """Separate the last public observation from the immutable paid profile's deadline."""
    from nexus.agents.astra_sdk_profile import sdk_astra_model_matches
    from nexus.agents.platform_profile import sol_business_model_matches

    if model.model_id != ASTRA_MODEL:
        return AstraPricingStatus(status="unavailable")
    # A selected SDK profile identifies the model for the public quote only.
    # Its contract lifetime and zero internal rates are not an API price binding.
    # Never guess a fallback profile by selecting the newest historical API row.
    expires_at = None
    result = None
    if sol_business_model_matches(model):
        expires_at = model.pricing_expires_at
        result = await session.scalar(
            text("SELECT public.nexus_sol_paid_price_status(:model,:at,NULL)"),
            {"model": model.id, "at": now},
        )
    elif not sdk_astra_model_matches(model):
        return AstraPricingStatus(status="unavailable")
    # Precomputed rates are for Sol only. On a transport failure show the
    # last authoritative publication, never skip a contradictory document.
    quote = (
        (
            await session.execute(
                text("""
                WITH observations AS NOT MATERIALIZED (
                    SELECT occurred_at, event_seq, payload,
                           payload->>'failure_code' AS failure
                    FROM audit_events
                    WHERE actor_id='local:platform-profile'
                      AND action='platform.sol_standard_price_checked'
                      AND schema_version='sol_official_prices_v1'
                )
                SELECT latest.occurred_at AS attempted, latest.failure IS NOT NULL AS failed,
                       source.occurred_at, source.failure,
                       source.payload->>'source_document' AS document,
                       source.payload->>'source_sha256' AS digest,
                       source.payload->>'source_url' AS url
                FROM (SELECT * FROM observations
                      ORDER BY occurred_at DESC, event_seq DESC LIMIT 1) latest
                LEFT JOIN (SELECT * FROM observations
                           WHERE failure IS DISTINCT FROM 'SOL_PRICE_SOURCE_UNAVAILABLE'
                           ORDER BY occurred_at DESC, event_seq DESC LIMIT 1) source ON true
            """)
            )
        )
        .mappings()
        .one_or_none()
    )
    base = AstraPricingStatus(
        status="unavailable" if quote else "not_checked",
        last_check_failed=bool(quote and quote["failed"]),
        configured_price_expires_at=expires_at,
        configured_price_status=(
            "expired"
            if expires_at is not None and now >= expires_at
            else "changed"
            if result == "PLATFORM_PRICE_CHANGED"
            else "valid"
            if result == "ok"
            else "unconfirmed"
        ),
    )
    if not quote or quote["attempted"] > now:
        return base
    if quote["occurred_at"] is None or quote["failure"] is not None:
        return base
    document = quote["document"]
    if (
        not isinstance(document, str)
        or quote["url"] != OFFICIAL_PRICE_URL
        or sha256(document.encode()).hexdigest() != quote["digest"]
    ):
        return base
    try:
        prices = parse_standard_prices(document, model_id=ASTRA_MODEL)
    except ValueError:
        return base
    observed = quote["occurred_at"]
    return base.model_copy(
        update={
            "status": "stale" if now - observed >= timedelta(days=1) else "verified",
            "verified_at": observed,
            "prices": prices,
        }
    )
