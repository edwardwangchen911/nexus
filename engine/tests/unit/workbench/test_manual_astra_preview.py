from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.paper import manual_astra
from nexus.settings import AgentRuntimeMode, EngineSettings
from nexus.workbench import saved_requests as saved
from unit.agents.test_astra_sdk_profile import _row

NOW = datetime(2026, 12, 20, 9, tzinfo=UTC)


@pytest.fixture
def preview_case(monkeypatch):
    model = _row(id=uuid4(), created_at=NOW - timedelta(days=1))
    cfg = EngineSettings.for_test().model_copy(
        update={
            "agent_runtime_mode": AgentRuntimeMode.CODEX_SDK,
            "agent_paper_account_id": uuid4(),
            "agent_paper_formal_model_config_id": model.id,
            "agent_paper_candidate_batch_id": uuid4(),
            "agent_daily_budget_usd": Decimal(43),
        }
    )
    members = tuple(SimpleNamespace(symbol=s) for s in ("AAA", "BBB", "CCC"))
    session = SimpleNamespace(
        info={"engine_settings": cfg},
        get=AsyncMock(return_value=model),
        scalar=AsyncMock(return_value="on"),
    )
    day = AsyncMock()
    ledger = AsyncMock(return_value=Decimal("8.48768"))
    monkeypatch.setattr(manual_astra, "require_compatible_budget_day", day)
    monkeypatch.setattr(saved, "_shared_daily_budget_used", ledger)
    monkeypatch.setattr(
        saved, "validate_agent_paper_candidate_batch", AsyncMock(return_value=(None, members))
    )
    return session, cfg, model, day, ledger


@pytest.mark.asyncio
async def test_sdk_preview_is_an_estimate_separate_from_api_balance(preview_case):
    db, cfg, model, day, ledger = preview_case
    preview = await saved.research_preview(db, cfg.agent_paper_account_id, NOW)
    assert preview and preview.billing_mode == "codex_sdk"
    assert preview.symbols == ("AAA", "BBB", "CCC")
    assert preview.research_max_usd == preview.with_synthesis_max_usd == "0"
    assert preview.ledger_remaining_usd == "34.51232"
    day.assert_awaited_once_with(db, day=NOW.date(), daily_limit_usd=Decimal(43))
    ledger.side_effect = ValueError("unknown")
    later = await saved.research_preview(db, cfg.agent_paper_account_id, NOW + timedelta(days=1))
    assert later and later.ledger_remaining_usd is None
    assert later.budget_day != preview.budget_day
    assert await saved.research_preview(db, uuid4(), NOW) is None
    db.scalar.return_value = "off"
    assert await saved.research_preview(db, cfg.agent_paper_account_id, NOW) is None
    assert ledger.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "updates",
    [
        {"agent_daily_budget_usd": Decimal(13)},
        {"agent_paper_formal_model_config_id": uuid4()},
        {"agent_runtime_mode": AgentRuntimeMode.RESPONSES},
        {"openai_extraction_model": "gpt-6.3-astra"},
        {"openai_reasoning_model": "gpt-5.6-terra", "openai_extraction_model": "gpt-5.6-terra"},
    ],
)
async def test_preview_and_admission_reject_mismatched_channel(preview_case, updates):
    db, cfg, model, day, ledger = preview_case
    cfg = db.info["engine_settings"] = cfg.model_copy(update=updates)
    with pytest.raises(ValueError, match="MANUAL_CONFIGURATION_UNAVAILABLE"):
        await manual_astra.check_manual_astra(db, cfg, model, NOW)
    assert await saved.research_preview(db, cfg.agent_paper_account_id, NOW) is None
    ledger.assert_not_awaited()
    day.assert_not_awaited()


@pytest.mark.asyncio
async def test_no_paid_fallback_or_unknown_day(preview_case):
    db, cfg, model, day, ledger = preview_case
    await manual_astra.check_manual_astra(db, cfg, model, NOW)
    day.side_effect = ValueError("ROUTINE_BUDGET_SCOPE_INVALID")
    assert await saved.research_preview(db, cfg.agent_paper_account_id, NOW) is None
    with pytest.raises(ValueError, match="MANUAL_BUDGET_PROTECTED"):
        await manual_astra.check_manual_astra(db, cfg, model, NOW)
    day.side_effect = None
    for key, value in (
        ("platform_profile", {}),
        ("config_hash", "invalid"),
        ("input_usd_per_million", Decimal(1)),
        ("pricing_expires_at", NOW),
    ):
        previous = getattr(model, key)
        setattr(model, key, value)
        assert await saved.research_preview(db, cfg.agent_paper_account_id, NOW) is None
        setattr(model, key, previous)
    assert (
        await saved.research_preview(db, cfg.agent_paper_account_id, model.pricing_expires_at)
        is None
    )
    ledger.assert_not_awaited()
