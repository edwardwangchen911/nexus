"""Existing Sol reservations still bind the UTC day before routine initialization."""

from decimal import Decimal

import pytest
from integration.test_sol_native_preparation_pg import admit, scope
from nexus.paper.native_budget import require_compatible_budget_day
from nexus.paper.research_request import prepare_research_request
from sqlalchemy import text


@pytest.mark.asyncio
async def test_preexisting_reservations_do_not_prove_a_new_astra_limit(
    migrated_database_url, tmp_path
):
    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    settings = settings.model_copy(update={"agent_daily_budget_usd": Decimal(13)})
    try:
        request = await admit(factory, settings, store)
        async with factory.begin() as db:
            db.info["sec_exhibit_store"] = store
            result = await prepare_research_request(db, settings, request_id=request)
            assert result.status == "active"
            day = await db.scalar(
                text("SELECT DISTINCT business_date FROM agent_daily_budget_reservations")
            )
            assert day is not None
            assert not await db.scalar(text("SELECT EXISTS(SELECT FROM routine_budget_scopes)"))
            await require_compatible_budget_day(db, day=day, daily_limit_usd=Decimal(13))
            with pytest.raises(ValueError, match="ROUTINE_BUDGET_SCOPE_INVALID"):
                await require_compatible_budget_day(db, day=day, daily_limit_usd=Decimal(43))
    finally:
        await factory.kw["bind"].dispose()
