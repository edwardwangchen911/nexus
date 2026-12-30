"""Offline UTC-day limits, non-spending API previews and original task capacity."""

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.budget import BudgetExhausted
from nexus.agents.platform_profile import sol_business_model_fields
from nexus.agents.platform_schema import COMPACT_PLATFORM_UNITS_VERSION
from nexus.ops.agent_paper_recovery import _recovery_model_identity_matches
from nexus.paper import independent_priority, native_budget, routine_budget, single_sol_budget
from nexus.paper.native_budget import ASTRA_MODEL, SOL_MODEL, native_budget_matches
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.settings import EngineSettings
from unit.agents.test_sol_pricing import sol_price_record

AT = datetime(2026, 11, 3, tzinfo=UTC)


def config(name, cap):
    price = sol_price_record()
    if name == ASTRA_MODEL:
        price.update(
            model_id=name,
            schema_version="platform-astra-pricing-v1",
            source_url="https://developers.openai.com/api/docs/pricing.md",
            ordinary_input_usd_per_million="8",
            cache_read_usd_per_million="0.40",
            cache_write_30m_usd_per_million="10",
            output_usd_per_million="40",
        )
    fields = sol_business_model_fields(price, units_version=COMPACT_PLATFORM_UNITS_VERSION)
    model = AgentModelConfigRecord(id=uuid4(), created_at=AT, **fields)
    settings = EngineSettings(database_url="postgresql+asyncpg://local@127.0.0.1/test").model_copy(
        update=dict(
            agent_paper_formal_model_config_id=model.id,
            openai_reasoning_model=name,
            openai_extraction_model=name,
            agent_daily_budget_usd=Decimal(cap),
        )
    )
    return settings, model


@pytest.mark.parametrize(
    "name,cap,other", [(ASTRA_MODEL, 43, SOL_MODEL), (SOL_MODEL, 13, ASTRA_MODEL)]
)
def test_only_matching_identity_and_original_limit(name, cap, other):
    settings, model = config(name, cap)
    assert native_budget_matches(settings, model)
    assert _recovery_model_identity_matches(settings, model, AT, sol=True)
    for change in (
        {"openai_extraction_model": other},
        {"openai_reasoning_model": other},
        {"openai_extraction_model": other, "openai_reasoning_model": other},
        {"agent_paper_formal_model_config_id": uuid4()},
        {"agent_daily_budget_usd": Decimal(56 - cap)},
    ):
        mismatch = settings.model_copy(update=change)
        assert not native_budget_matches(mismatch, model)
        assert not _recovery_model_identity_matches(mismatch, model, AT, sol=True)
    for amount in ("42.999999", "43.000001", "13.001"):
        assert not native_budget_matches(
            settings.model_copy(update={"agent_daily_budget_usd": Decimal(amount)}), model
        )
    model.platform_profile.pop("output_units_version")
    assert not native_budget_matches(settings, model)


@pytest.mark.asyncio
async def test_api_requires_read_only_and_exact_frozen_profile():
    settings, model = config(ASTRA_MODEL, 43)
    api = settings.model_copy(
        update=dict(openai_extraction_model=None, openai_reasoning_model=None, openai_api_key=None)
    )
    session = AsyncMock()
    session.scalar.return_value = "off"
    assert not await native_budget.credentialless_read_only(session, api)
    assert not native_budget_matches(api, model, allow_unconfigured_sol=True)
    assert not _recovery_model_identity_matches(api, model, AT, sol=True)
    session.scalar.return_value = "on"
    assert await native_budget.credentialless_read_only(session, api)
    assert native_budget_matches(api, model, read_only=True)
    for change in (
        {"openai_extraction_model": ASTRA_MODEL},
        {"agent_daily_budget_usd": Decimal(13)},
        {"agent_paper_formal_model_config_id": uuid4()},
    ):
        assert not native_budget_matches(api.model_copy(update=change), model, read_only=True)
    model.platform_profile["price_record"]["schema_version"] = "platform-sol-pricing-v1"
    assert not native_budget_matches(api, model, read_only=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "name,cap,maximum", [(ASTRA_MODEL, 43, "8.487680"), (SOL_MODEL, 13, "2.121920")]
)
async def test_five_tasks_share_original_cap_and_only_exact_owners_get_credit(
    monkeypatch, name, cap, maximum
):
    settings, model = config(name, cap)
    amount = model.worst_case_cost_usd
    limit = settings.agent_daily_budget_usd
    assert amount == Decimal(maximum)
    tasks = {f"research:{uuid4()}" for _ in range(3)} | {"synthesis", "increment"}
    guard = {"day_is_session": True, "budget_day": AT.date(), "slot": AT, "maximum": amount}
    monkeypatch.setattr(routine_budget, "ensure_scope", AsyncMock(return_value=guard))
    monkeypatch.setattr(routine_budget, "database_now", AsyncMock(return_value=AT))
    monkeypatch.setattr(routine_budget, "remaining", AsyncMock(return_value=(tasks, set())))
    owner = AsyncMock(return_value=next(iter(tasks)))
    used = AsyncMock(return_value=limit - 5 * amount)
    grant = AsyncMock()
    monkeypatch.setattr(single_sol_budget, "_original_obligation", owner)
    monkeypatch.setattr(routine_budget, "_shared_daily_budget_used", used)
    monkeypatch.setattr(routine_budget, "_insert_credit", grant)

    async def reserve():
        return await routine_budget.require_capacity(
            AsyncMock(),
            kind="research",
            run_id=uuid4(),
            now=AT,
            daily_limit_usd=limit,
            amount=amount,
        )

    assert await reserve()
    used.return_value += Decimal("0.000001")
    with pytest.raises(BudgetExhausted, match="ROUTINE_NATURAL_BUDGET_PROTECTED"):
        await reserve()
    used.return_value = Decimal(0)
    owner.return_value = None
    if name == ASTRA_MODEL:
        with pytest.raises(BudgetExhausted, match="ROUTINE_NATURAL_BUDGET_PROTECTED"):
            await reserve()
    else:
        # The original Sol cap can still cover six tasks, without an extra credit.
        assert await reserve()
    grant.assert_awaited_once()
    assert independent_priority.LIMIT == Decimal(13)
    assert independent_priority.MAXIMUM == Decimal("6.36576")


@pytest.mark.asyncio
async def test_astra_no_policy_and_conflicting_or_unknown_day_never_fall_back(monkeypatch):
    session = AsyncMock()
    monkeypatch.setattr(routine_budget, "_policies", AsyncMock(return_value=[]))
    monkeypatch.setattr(routine_budget, "scope", AsyncMock(return_value=None))
    with pytest.raises(BudgetExhausted, match="ROUTINE_BUDGET_AUTHORITY_UNAVAILABLE"):
        await routine_budget.ensure_scope(session, now=AT, daily_limit_usd=Decimal(43))
    for result in (False, None):
        session.scalar.return_value = result
        with pytest.raises(ValueError, match="ROUTINE_BUDGET_SCOPE_INVALID"):
            await native_budget.require_compatible_budget_day(
                session, day=AT.date(), daily_limit_usd=Decimal(43)
            )
    session.execute.assert_not_awaited()
