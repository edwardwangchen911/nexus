"""Build a compact Astra profile from one existing, authenticated publication."""

from datetime import datetime, timedelta
from hashlib import sha256

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.platform_pricing import ASTRA_MODEL, OFFICIAL_PRICE_URL, SolPriceRecord
from nexus.agents.platform_profile import register_sol_business_profile
from nexus.agents.platform_schema import COMPACT_PLATFORM_UNITS_VERSION
from nexus.agents.sol_official_prices import parse_standard_prices
from nexus.agents.sol_price_authority import require_sol_paid_price
from nexus.persistence.models.agents import AgentModelConfigRecord


def astra_price_from_publication(source: bytes, observed: datetime) -> SolPriceRecord:
    rates = parse_standard_prices(source.decode("utf-8"), model_id=ASTRA_MODEL).short_context
    return SolPriceRecord(
        schema_version="platform-astra-pricing-v1",
        model_id="gpt-6.3-astra",
        service_tier="default",
        cache_mode="implicit",
        cache_ttl="30m",
        currency="USD",
        source_url="https://developers.openai.com/api/docs/pricing.md",
        source_evidence_sha256=sha256(source).hexdigest(),
        verified_at=observed,
        expires_at=observed + timedelta(days=7),
        ordinary_input_usd_per_million=rates.input,
        cache_read_usd_per_million=rates.cached_input,
        cache_write_30m_usd_per_million=rates.cache_write_30m,
        output_usd_per_million=rates.output,
    )


async def register_astra_profile(session: AsyncSession) -> AgentModelConfigRecord:
    """Use the existing daily full table. No request, timestamp renewal or budget write."""
    await session.execute(
        text(
            "SELECT pg_advisory_xact_lock_shared(hashtextextended('nexus:sol-price-publication',0))"
        )
    )
    latest = (
        (
            await session.execute(
                text("""
        SELECT occurred_at, payload, clock_timestamp() AS checked_at FROM audit_events
        WHERE actor_id='local:platform-profile' AND action='platform.sol_standard_price_checked'
          AND schema_version='sol_official_prices_v1'
        ORDER BY occurred_at DESC, event_seq DESC LIMIT 1
    """)
            )
        )
        .mappings()
        .one_or_none()
    )
    if latest is None:
        raise ValueError("PLATFORM_PRICE_SOURCE_MISSING")
    payload = latest["payload"]
    document = payload.get("source_document")
    if (
        payload.get("failure_code") is not None
        or payload.get("source_url") != OFFICIAL_PRICE_URL
        or not isinstance(document, str)
        or not timedelta(0) <= latest["checked_at"] - latest["occurred_at"] < timedelta(days=1)
    ):
        raise ValueError("PLATFORM_PRICE_SCOPE_UNCONFIRMED")
    source = document.encode("utf-8")
    price = astra_price_from_publication(source, latest["occurred_at"])
    if price.source_evidence_sha256 != payload.get("source_sha256"):
        raise ValueError("PLATFORM_PRICE_SOURCE_MISMATCH")
    model = await register_sol_business_profile(
        session,
        price_record=price,
        source_evidence=source,
        units_version=COMPACT_PLATFORM_UNITS_VERSION,
    )
    now = await session.scalar(text("SELECT clock_timestamp()"))
    await require_sol_paid_price(session, model_id=model.id, now=now)
    return model
