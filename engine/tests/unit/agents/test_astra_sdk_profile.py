"""A subscription profile must never reclassify a native API or historical Terra row."""

import hashlib
import json
from datetime import datetime, timedelta
from decimal import Decimal

import pytest
from nexus.agents.astra_sdk_profile import (
    sdk_astra_config,
    sdk_astra_config_hash,
    sdk_astra_model_matches,
)
from nexus.agents.codex_bounded_budget import bounded_stage_config, bounded_stage_config_hash
from nexus.agents.codex_capacity import isolated_capacity_model_matches
from nexus.agents.codex_formal_stage import formal_preparation_model_matches
from nexus.agents.platform_profile import sol_business_model_matches
from nexus.persistence.models.agents import AgentModelConfigRecord

_TERRA_HASH = "cdf5e7d3b0cfd2a3e6fda267f74bc9b3d135f28e33f965431f17175b9f2a8720"
_ASTRA_HASH = "dbf4d7a446568ea052c63c85c36ad89c678da71b244097da130a0b0f9e29867e"
_RUNTIME = "226621cc5defa64283db7e38f9dca4ce3a83fc0502101b30a6f17a95eef19991"


def _row(**changes):
    fields = dict(
        model_id="gpt-6.3-astra",
        version="codex-sdk-chatgpt-v11-bounded-stage-budget",
        config_hash=_ASTRA_HASH,
        max_input_tokens=816_000,
        max_output_tokens=8192,
        max_tool_calls=0,
        input_usd_per_million=Decimal("0"),
        output_usd_per_million=Decimal("0"),
        pricing_available_at=datetime.fromisoformat("2026-09-02T00:00:00+00:00"),
        pricing_expires_at=datetime.fromisoformat("2027-09-02T00:00:00+00:00"),
        platform_profile=None,
    )
    return AgentModelConfigRecord(**(fields | changes))


def test_astra_sdk_identity_separates_its_envelope_and_preserves_terra_archive():
    terra = bounded_stage_config()
    assert terra["model_id"] == "gpt-5.6-terra"
    assert bounded_stage_config_hash() == _TERRA_HASH
    expected = terra | {
        "model_id": "gpt-6.3-astra",
        "max_input_tokens": 816_000,
        "max_stage_input_tokens": 272_000,
        "max_wire_bytes": 272_000,
        "effort": "medium",
        "credential_kind": "chatgpt",
        "runtime_sha256": _RUNTIME,
        "wire_format": "astra-lossless-v1",
        "billing": "chatgpt-included-and-existing-credits-no-reload-v1",
        "acceptance_output_limit": 8192,
    }
    assert sdk_astra_config() == expected
    assert sdk_astra_config_hash() == _ASTRA_HASH
    assert hashlib.sha256(json.dumps(expected, sort_keys=True).encode()).hexdigest() == _ASTRA_HASH
    assert expected["billing_mode"] == "chatgpt_subscription"
    assert expected["max_sdk_turns"] == 3 and expected["max_wire_bytes"] == 272_000
    assert expected["complete_pool_preflight"] is True
    sdk_astra_config()["effort"] = "low"
    assert sdk_astra_config() == expected
    assert bounded_stage_config() == terra

    old = _row(model_id="gpt-5.6-terra", config_hash=_TERRA_HASH, max_input_tokens=96_000)
    assert formal_preparation_model_matches(old)
    assert not sdk_astra_model_matches(old)
    assert sdk_astra_model_matches(_row())
    assert not sol_business_model_matches(_row())
    assert not isolated_capacity_model_matches(_row())
    assert not sdk_astra_model_matches(None)


@pytest.mark.parametrize(
    "change",
    [
        {"model_id": "gpt-5.6-terra"},
        {"version": "codex-sdk-chatgpt-v10-flexible-stage-budget"},
        {"config_hash": _TERRA_HASH},
        {"config_hash": "0" * 64},
        {"max_input_tokens": 96_000},
        {"max_input_tokens": 816_001},
        {"max_output_tokens": 8193},
        {"max_tool_calls": 1},
        {"max_tool_calls": False},
        {"input_usd_per_million": Decimal("8")},
        {"output_usd_per_million": Decimal("40")},
        {"input_usd_per_million": False},
        {"pricing_available_at": _row().pricing_available_at - timedelta(microseconds=1)},
        {"pricing_expires_at": _row().pricing_expires_at + timedelta(microseconds=1)},
        {"platform_profile": {}},
        {"platform_profile": {"model": "gpt-6.3-astra", "credential_kind": "platform_project_key"}},
    ],
)
def test_astra_sdk_identity_rejects_partial_matches(change):
    assert not sdk_astra_model_matches(_row(**change))


@pytest.mark.parametrize(
    "key,value",
    [
        ("credential_kind", "platform_project_key"),
        ("effort", "low"),
        ("wire_format", "compact-v3"),
        ("billing", "platform"),
        ("billing", "subscription-only-v1"),
        ("acceptance_output_limit", 8193),
        ("runtime_sha256", "0" * 64),
        ("max_sdk_turns", 4),
        ("stage_time_budget", "{}"),
    ],
)
def test_astra_sdk_hash_rejects_substituted_execution_contract(key, value):
    other = sdk_astra_config() | {key: value}
    digest = hashlib.sha256(json.dumps(other, sort_keys=True).encode()).hexdigest()
    assert not sdk_astra_model_matches(_row(config_hash=digest))


def test_subscription_selection_requires_matching_runtime_and_configuration():
    from types import SimpleNamespace
    from uuid import uuid4

    from nexus.agents.astra_sdk_profile import sdk_astra_selected, sdk_model_options
    from nexus.settings import AgentRuntimeMode

    model = _row(id=uuid4())
    cfg = {
        "agent_runtime_mode": AgentRuntimeMode.CODEX_SDK,
        "agent_paper_formal_model_config_id": model.id,
        "openai_reasoning_model": model.model_id,
        "openai_extraction_model": model.model_id,
    }
    assert sdk_astra_selected(SimpleNamespace(**cfg), model)
    for change in (
        {"agent_runtime_mode": AgentRuntimeMode.RESPONSES},
        {"agent_paper_formal_model_config_id": uuid4()},
        {"openai_reasoning_model": "gpt-5.6-terra"},
        {"openai_extraction_model": "gpt-5.6-terra"},
    ):
        assert not sdk_astra_selected(SimpleNamespace(**(cfg | change)), model)
    assert sdk_model_options("gpt-5.6-terra") == {}
    assert sdk_model_options(model.model_id) == {"sdk_model": model.model_id}
    with pytest.raises(ValueError, match="CODEX_FORMAL_AUTHORITY_INVALID"):
        sdk_model_options("not-the-registered-model")


@pytest.mark.asyncio
async def test_registration_is_idempotent_and_rejects_existing_conflicts():
    from unittest.mock import AsyncMock

    from nexus.agents.astra_sdk_profile import register_sdk_astra_profile
    from sqlalchemy.ext.asyncio import AsyncSession

    session = AsyncMock(spec=AsyncSession)
    session.scalar.return_value = None
    row = await register_sdk_astra_profile(session)
    assert sdk_astra_model_matches(row)
    session.scalar.return_value = row
    assert await register_sdk_astra_profile(session) is row
    session.scalar.return_value = _row(platform_profile={"model": row.model_id})
    with pytest.raises(ValueError, match="OPENAI_MODEL_VERSION_CONFLICT"):
        await register_sdk_astra_profile(session)
    session.add.assert_called_once_with(row)
    session.flush.assert_awaited_once()
    session.commit.assert_not_called()
