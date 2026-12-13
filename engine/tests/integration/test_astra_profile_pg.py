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


@pytest.mark.asyncio
async def test_integrations_reads_only_selected_astra_row_and_original_expiry(
    migrated_database_url, tmp_path, monkeypatch
):
    from datetime import timedelta

    import httpx
    from integration.test_integrations_api import _headers, _settings
    from nexus.main import create_engine_app
    from nexus.ops.astra_pricing_status import read_astra_pricing_status
    from nexus.persistence.models.agents import AgentModelConfigRecord

    factory, _, _, _ = await scope(migrated_database_url, tmp_path)
    try:
        selected = await publish(factory, monkeypatch)

        async def must_not_fetch():
            pytest.fail("status must use the publication already on disk")

        monkeypatch.setattr(sol_pricing_refresh, "_read_official_document", must_not_fetch)
        app = create_engine_app(
            _settings(migrated_database_url).model_copy(
                update={
                    "sol_pricing_refresh_enabled": True,
                    "agent_paper_formal_model_config_id": selected,
                }
            )
        )
        path = "/internal/v1/integrations"
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://testserver"
            ) as client:
                response = await client.get(path, headers=_headers("GET", path))
            assert response.status_code == 200
            rows = response.json()["data"]
            assert all("sol_pricing" not in row for row in rows)
            assert all("astra_pricing" not in row for row in rows if row["provider"] != "openai")
            quote = next(row for row in rows if row["provider"] == "openai")["astra_pricing"]
            assert quote["status"] == "verified"
            assert not quote["last_check_failed"]
            assert quote["configured_price_status"] == "valid"
            assert quote["prices"]["short_context"] == {
                "input": "8",
                "output": "40",
                "cached_input": "0.4",
                "cache_write_30m": "10",
                "cache_write_12h": "20",
            }
            assert "source_document" not in response.text
        finally:
            await app.state.session_factory.kw["bind"].dispose()
        async with factory() as session:
            model = await session.get(AgentModelConfigRecord, selected)
            expired = await read_astra_pricing_status(session, model, now=model.pricing_expires_at)
            assert expired.status == "stale"
            assert expired.configured_price_status == "expired"
            assert expired.configured_price_expires_at == expired.verified_at + timedelta(days=7)
            assert not await session.scalar(
                text("SELECT count(*) FROM agent_daily_budget_reservations")
            )
    finally:
        await factory.kw["bind"].dispose()
