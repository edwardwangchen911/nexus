"""The bounded SDK route keeps its frozen model and a single shared output allowance."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus import worker
from nexus.agents import codex_staged, portfolio_synthesis_worker
from nexus.agents.astra_sdk_profile import SDK_ASTRA_MODEL
from nexus.agents.codex_capacity import CapacityPoolMember, preflight_capacity_pool
from nexus.agents.codex_formal_stage import formal_preparation_model_matches
from nexus.agents.codex_sdk import MODEL_ID
from nexus.agents.codex_staged import StructuredStagedCodexCommittee
from nexus.agents.codex_versions import BOUNDED_STAGE_BUDGET_CONFIG_VERSION
from nexus.agents.committee import ROLE_ORDER
from nexus.agents.portfolio_synthesis_worker import CodexSynthesisTransport
from nexus.agents.price_authority import FrozenPriceAuthorityStatus
from nexus.agents.responses_budget import UsageSnapshot
from nexus.agents.synthesis_lifecycle import BOUNDED_SYNTHESIS_JOB, SynthesisDeadline
from nexus.settings import AgentRuntimeMode, Environment
from unit.agents.test_astra_sdk_profile import _row
from unit.agents.test_codex_sdk import _assessment_payload, _authority, _staged_batch, _tools


def _member(**updates):
    request, evidence, prompts = _authority()
    config = dict(
        sdk_model=SDK_ASTRA_MODEL,
        prompts=prompts,
        tools=_tools(),
        deadline=asyncio.get_running_loop().time() + 300,
        aggregate_input_tokens=816000,
        max_wire_bytes=272000,
        inline_citations=True,
        paper_stage_scope=True,
        stage_time_budget=True,
        stage_budget_version=BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
    )
    committee = StructuredStagedCodexCommittee(**(config | updates))
    committee._inputs = AsyncMock(
        return_value={"security_snapshot": {"items": []}, "financial_facts": {"items": []}}
    )
    return CapacityPoolMember(committee, request, evidence)


async def _bind(*members):
    return await preflight_capacity_pool(
        members, expected_instrument_ids=tuple(m.request.instrument_id for m in members)
    )


async def _analyze(member):
    for role in ROLE_ORDER:
        result = await member.committee.analyze(
            role, member.request, member.evidence_refs, member.committee._prompts[role]
        )
        assert result.role == role


@pytest.mark.asyncio
@pytest.mark.parametrize("fail", [None, "input", "output", "exhausted"])
async def test_three_stage_limits_use_prior_receipts_and_never_retry(monkeypatch, fail):
    member = _member()
    committee = member.committee
    manifest = await _bind(member)
    capacity = committee._astra_capacity
    assert manifest["members"][0]["allocation_hash"] == capacity.allocation_hash
    observed = []

    async def invoke(payload, **options):
        index = len(observed)
        stage = payload["stage"]
        observed.append(stage)
        assert options["sdk_model"] == SDK_ASTRA_MODEL
        assert options["sdk_input_limit"] == capacity.stage_input_upper_bounds[index]
        assert options["max_wire_bytes"] == 272000
        assert options["sdk_output_remaining"] == 8192 - 500 * index
        assert options["stage_budget_version"] == BOUNDED_STAGE_BUDGET_CONFIG_VERSION
        text = json.dumps(
            _assessment_payload(payload["previous_claims"])
            if stage == "synthesis"
            else _staged_batch(stage, payload["requested_roles"])
        )
        return text, UsageSnapshot(
            input_tokens=options["sdk_input_limit"] + 1 if fail == "input" else 200,
            output_tokens=8193 if fail == "output" else 8192 if fail == "exhausted" else 500,
            provider_calls=1,
        )

    monkeypatch.setattr(codex_staged, "invoke_codex", invoke)
    if fail:
        with pytest.raises(ValueError, match="TOKEN_LIMIT|CAPACITY_EXCEEDED|ALLOWANCE_EXHAUSTED"):
            await _analyze(member)
        assert committee.usage.provider_calls == 1
        assert observed == ["research"]
        if fail == "input":
            assert committee.usage.input_tokens == capacity.stage_input_upper_bounds[0] + 1
        else:
            assert committee.usage.output_tokens == (8193 if fail == "output" else 8192)
        with pytest.raises(ValueError, match="CODEX_REQUEST_ALREADY_FAILED"):
            await _analyze(member)
        assert observed == ["research"]
    else:
        await _analyze(member)
        assert observed == ["research", "critique", "synthesis"]
        assert committee.usage == UsageSnapshot(
            input_tokens=600, output_tokens=1500, provider_calls=3
        )


@pytest.mark.asyncio
async def test_astra_cannot_borrow_a_terra_preflight_or_rebind_after_preflight(monkeypatch):
    astra = _member()
    terra = _member(sdk_model=MODEL_ID, aggregate_input_tokens=96000, max_wire_bytes=100479)
    send = AsyncMock(side_effect=AssertionError("unexpected dispatch"))
    monkeypatch.setattr(codex_staged, "invoke_codex", send)
    with pytest.raises(ValueError, match="CODEX_CAPACITY_POOL_BINDING_INVALID"):
        await _bind(astra, terra)
    for item in (astra, terra):
        assert item.committee._capacity_pool_manifest is None
        await _bind(item)
    astra.committee._sdk_model, terra.committee._sdk_model = MODEL_ID, SDK_ASTRA_MODEL
    for item in (astra, terra):
        with pytest.raises(ValueError, match="CODEX_CAPACITY_POOL_BINDING_INVALID"):
            await _analyze(item)
    send.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"sdk_model": MODEL_ID},
        {"stage_budget_version": "codex-sdk-chatgpt-v10-flexible-stage-budget"},
        {"aggregate_input_tokens": 96000},
        {"max_wire_bytes": 100479},
        {"platform_allocation": object()},
        {"diagnostic_profile": "full-input-timing-diagnostic-v1"},
    ],
)
async def test_no_widening_of_legacy_or_experimental_stages(change):
    with pytest.raises(ValueError):
        _member(**change)


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid", [None, "settings", "profile", "model", "run", "not_formal"])
async def test_worker_builds_only_the_selected_formal_sdk_committee(monkeypatch, invalid):
    _, refs, prompts = _authority()
    model = _row(id=uuid4())
    assert formal_preparation_model_matches(model)
    settings = SimpleNamespace(
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        environment=Environment.TEST,
        agent_paper_formal_model_config_id=uuid4() if invalid == "profile" else model.id,
        openai_reasoning_model=MODEL_ID if invalid == "settings" else SDK_ASTRA_MODEL,
        openai_extraction_model=SDK_ASTRA_MODEL,
    )
    run = SimpleNamespace(
        model_config_id=model.id,
        model_hash="stale" if invalid == "run" else model.config_hash,
        pricing_version=model.version,
    )
    if invalid == "model":
        model.platform_profile = {"model": SDK_ASTRA_MODEL}
    monkeypatch.setattr(worker, "load_frozen_evidence", AsyncMock(return_value=refs))
    monkeypatch.setattr(worker, "load_frozen_prompts", AsyncMock(return_value=prompts))
    monkeypatch.setattr(
        worker,
        "revalidate_frozen_price_authority",
        AsyncMock(return_value=FrozenPriceAuthorityStatus.VALID),
    )
    result = await worker._committee(
        SimpleNamespace(get=AsyncMock(return_value=model)),
        settings,
        run,
        tools=_tools(),
        responses_client=None,
        deadline=asyncio.get_running_loop().time() + 315,
        formal_stage_capacity=invalid != "not_formal",
    )
    if invalid:
        assert isinstance(result, worker._UnavailableResponsesCommittee)
    else:
        assert isinstance(result, StructuredStagedCodexCommittee)
        assert result._sdk_model == SDK_ASTRA_MODEL
        assert result._max_wire_bytes == 272000 and result._aggregate_input_tokens == 816000
        assert result._capacity_pool_manifest is None


@pytest.mark.asyncio
async def test_only_formal_synthesis_v2_can_use_the_preselected_astra_model(monkeypatch):
    profile = _row(id=uuid4())
    transport = CodexSynthesisTransport(formal_stage_capacity=True, sdk_profile=profile)
    assert transport.supports(profile)
    assert not transport.supports(_row(id=uuid4()))
    assert not transport.supports(_row(id=profile.id, model_id=MODEL_ID))
    assert not transport.supports(_row(id=profile.id, platform_profile={"model": SDK_ASTRA_MODEL}))
    assert not CodexSynthesisTransport(formal_stage_capacity=True).supports(profile)
    with pytest.raises(ValueError, match="CODEX_FORMAL_AUTHORITY_INVALID"):
        CodexSynthesisTransport(sdk_profile=profile)
    invoke = AsyncMock(return_value=("{}", UsageSnapshot()))
    monkeypatch.setattr(portfolio_synthesis_worker, "invoke_codex_portfolio", invoke)
    with pytest.raises(ValueError, match="CODEX_FORMAL_AUTHORITY_INVALID"):
        await transport.invoke({})
    invoke.assert_not_called()
    deadline = SynthesisDeadline(started_at=asyncio.get_running_loop().time())
    await transport.invoke({}, lifecycle=deadline)
    invoke.assert_awaited_once()
    args = invoke.await_args.kwargs
    assert args["sdk_model"] == SDK_ASTRA_MODEL
    assert args["lifecycle_version"] == BOUNDED_SYNTHESIS_JOB
    assert args["deadline_at"] == deadline.work_at
    assert args["max_wire_bytes"] == 64000
