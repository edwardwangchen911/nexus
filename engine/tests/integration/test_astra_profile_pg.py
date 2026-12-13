"""Real price authority, native owners and worker with a synthetic provider only."""

from decimal import Decimal

import pytest
from integration.test_sol_native_preparation_pg import scope
from integration.test_sol_pricing_refresh_pg import _DOCUMENT, _ROW
from nexus.agents.astra_profile import register_astra_profile
from nexus.agents.sol_price_authority import require_sol_paid_price
from nexus.ops import sol_pricing_refresh
from sqlalchemy import text

_ASTRA = (
    "| gpt-6.3-astra | $8.00 | $40.00 | $0.40 | $10.00 | $20.00 |"
    " $16.00 | $60.00 | $0.80 | $20.00 | $40.00 |"
)


async def publish(factory, monkeypatch):
    async def fetch():
        return _DOCUMENT.replace(_ROW, _ASTRA + "\n" + _ROW, 1)

    monkeypatch.setattr(sol_pricing_refresh, "_read_official_document", fetch)
    assert (await sol_pricing_refresh.refresh_sol_prices(factory))["status"] == "verified"
    async with factory.begin() as session:
        profile = await register_astra_profile(session)
        assert (await register_astra_profile(session)).id == profile.id
        assert profile.worst_case_cost_usd * 5 == Decimal("42.43840")
        return profile.id


@pytest.mark.asyncio
async def test_astra_registration_preserves_sol_and_creates_no_owner(
    migrated_database_url, tmp_path, monkeypatch
):
    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    try:
        original = settings.agent_paper_formal_model_config_id
        selected = await publish(factory, monkeypatch)
        assert selected != original
        async with factory() as session:
            await require_sol_paid_price(
                session,
                model_id=original,
                now=await session.scalar(text("SELECT clock_timestamp()")),
            )
            assert (
                await session.scalar(text("SELECT count(*) FROM agent_daily_budget_reservations"))
                == 0
            )
    finally:
        await factory.kw["bind"].dispose()
