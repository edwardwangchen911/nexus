"""Public Astra prices are independent of SDK subscription and API admission."""

from datetime import UTC, datetime, timedelta
from hashlib import sha256
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from nexus.agents.astra_profile import astra_price_from_publication
from nexus.agents.platform_pricing import OFFICIAL_PRICE_URL
from nexus.agents.platform_profile import sol_business_model_fields
from nexus.agents.platform_schema import COMPACT_PLATFORM_UNITS_VERSION
from nexus.ops.astra_pricing_status import read_astra_pricing_status
from nexus.persistence.models.agents import AgentModelConfigRecord
from sqlalchemy.ext.asyncio import AsyncSession
from unit.agents.test_astra_sdk_profile import _row
from unit.agents.test_pricing_context import CACHED

NOW = datetime(2026, 12, 19, 0, 10, tzinfo=UTC)
OBSERVED = NOW - timedelta(minutes=3)


def _archive(**changes):
    session = AsyncMock(spec=AsyncSession)
    result = MagicMock()
    result.mappings.return_value.one_or_none.return_value = {
        "occurred_at": OBSERVED,
        "attempted": OBSERVED,
        "failed": False,
        "failure": None,
        "url": OFFICIAL_PRICE_URL,
        "document": CACHED,
        "digest": sha256(CACHED.encode()).hexdigest(),
        **changes,
    }
    session.execute.return_value = result
    return session


@pytest.mark.asyncio
@pytest.mark.parametrize("stale", [False, True])
async def test_sdk_reads_astra_archive_without_claiming_a_paid_profile(stale):
    observed = OBSERVED - timedelta(days=int(stale))
    session = _archive(occurred_at=observed, failed=stale)
    result = await read_astra_pricing_status(session, _row(), now=NOW)
    assert result.status == ("stale" if stale else "verified")
    assert result.last_check_failed == stale
    assert result.prices.short_context.input == "8"
    assert result.verified_at == observed
    assert result.configured_price_expires_at is None
    assert result.configured_price_status == "unconfirmed"
    session.scalar.assert_not_awaited()
    session.execute.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes",
    [
        {"digest": "0" * 64},
        {"url": "https://example.invalid/pricing"},
        {"failure": "SOL_PRICE_SOURCE_UNRECOGNIZED", "failed": True},
    ],
)
async def test_sdk_never_replaces_a_conflicting_quote_with_profile_rates(changes):
    session = _archive(**changes)
    result = await read_astra_pricing_status(session, _row(), now=NOW)
    assert result.status == "unavailable"
    assert result.prices is result.verified_at is result.configured_price_expires_at is None
    assert result.configured_price_status == "unconfirmed"
    session.scalar.assert_not_awaited()
    session.execute.assert_awaited_once()


@pytest.mark.asyncio
async def test_partial_sdk_identity_is_not_a_subscription_or_paid_binding():
    session = _archive()
    result = await read_astra_pricing_status(session, _row(config_hash="0" * 64), now=NOW)
    assert result.status == "unavailable"
    session.scalar.assert_not_awaited()
    session.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("days,expected", [(6, "valid"), (7, "expired")])
async def test_api_keeps_original_price_deadline_despite_new_daily_observation(days, expected):
    record = astra_price_from_publication(CACHED.encode(), NOW - timedelta(days=days))
    model = AgentModelConfigRecord(
        id=uuid4(),
        **sol_business_model_fields(
            record.model_dump(mode="json"), units_version=COMPACT_PLATFORM_UNITS_VERSION
        ),
    )
    session = _archive()
    session.scalar.return_value = "ok"
    result = await read_astra_pricing_status(session, model, now=NOW)
    assert result.status == "verified"
    assert result.verified_at == OBSERVED
    assert result.configured_price_expires_at == record.expires_at
    assert result.configured_price_status == expected
    session.scalar.assert_awaited_once()
