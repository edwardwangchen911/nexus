"""Frozen Astra subscription bounds are local estimates, never a model call."""

from copy import deepcopy
from dataclasses import replace
from datetime import timedelta

import pytest
from nexus.agents import codex_token_budget, platform_wire
from nexus.agents.astra_sdk_capacity import (
    ASTRA_MAX_STAGE_INPUT,
    ASTRA_MAX_TOTAL_INPUT,
    astra_capacity_envelope,
)
from nexus.agents.codex_capacity import qualify_capacity_input
from nexus.agents.codex_sdk import (
    BASE_INSTRUCTIONS,
    DEVELOPER_INSTRUCTIONS,
    codex_output_schema,
    codex_request_hash,
    codex_request_wire,
)
from nexus.agents.codex_versions import BOUNDED_STAGE_BUDGET_CONFIG_VERSION
from unit.agents.test_codex_sdk import _authority
from unit.agents.test_full_input_capacity_v9 import committee


def case() -> tuple:
    request, evidence, prompts = _authority()
    model = committee(stage_budget_version=BOUNDED_STAGE_BUDGET_CONFIG_VERSION, prompts=prompts)
    inputs = {
        "security_snapshot": {"items": [], "text": '𠀀\nSEC "quoted" ' + "x" * 110_000},
        "financial_facts": {"items": []},
    }
    return model, dict(request=request, evidence_refs=evidence, inputs=inputs)


def test_offline_astra_envelope_counts_literal_original_and_keeps_terra_frozen(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model, data = case()
    before = deepcopy(data)

    def unexpected(*args: object, **kwargs: object) -> None:
        pytest.fail("No vocabulary, price qualification or quota belongs to this path")

    monkeypatch.setattr(codex_token_budget, "local_vocabulary", unexpected)
    monkeypatch.setattr(platform_wire, "sol_price_record", unexpected)
    monkeypatch.setattr(platform_wire, "freeze_native_platform_allocation", unexpected)
    capacity = astra_capacity_envelope(model, **data)
    payload, output = model.build_stage_request(
        stage="research",
        request=data["request"],
        evidence_refs=data["evidence_refs"],
        frozen_inputs=data["inputs"],
        previous=[],
    )
    wire = codex_request_wire(payload)
    units = codex_token_budget.input_preflight_units(
        wire,
        model="gpt-6.3-astra",
        output_schema=codex_output_schema(output, sdk_model="gpt-6.3-astra"),
        base_instructions=BASE_INSTRUCTIONS,
        developer_instructions=DEVELOPER_INSTRUCTIONS,
    )
    assert units == capacity.research_input_units == capacity.stage_input_upper_bounds[0]
    assert capacity.research_request_hash == codex_request_hash(
        payload, output, sdk_model="gpt-6.3-astra"
    )
    assert capacity.stage_wire_upper_bytes[0] == len(wire.encode()) > 100_479
    assert len(capacity.stage_order) == 3
    assert capacity.output_limit == 8192
    assert capacity.aggregate_input_tokens == sum(capacity.stage_input_upper_bounds)
    assert 96_000 < capacity.aggregate_input_tokens < ASTRA_MAX_TOTAL_INPUT
    for bound, reference in zip(
        capacity.stage_input_upper_bounds, capacity.reference_upper_bounds, strict=True
    ):
        assert bound < reference <= ASTRA_MAX_STAGE_INPUT
    capacity.validate_stage(
        "research", wire=wire, input_units=units, prior_input_tokens=0, prior_output_tokens=0
    )
    with pytest.raises(ValueError, match="ASTRA_SDK_CAPACITY_INVALID"):
        capacity.validate_stage(
            "research",
            wire=wire.replace("quoted", "forged"),
            input_units=units,
            prior_input_tokens=0,
            prior_output_tokens=0,
        )
    assert data == before
    assert model.usage.provider_calls == 0 and model._capacity_pool_manifest is None
    assert model._max_wire_bytes == 100_479 and model._aggregate_input_tokens == 96_000
    monkeypatch.undo()
    with pytest.raises(ValueError, match="CODEX_CAPACITY_POOL_WIRE_EXCEEDED"):
        qualify_capacity_input(model, **data)


def test_immutable_binding_rejects_missing_and_future_evidence() -> None:
    model, data = case()
    original = astra_capacity_envelope(model, **data)
    assert astra_capacity_envelope(model, **data).allocation_hash == original.allocation_hash
    (ref,) = data["evidence_refs"]
    data["evidence_refs"] = (ref.model_copy(update={"content_hash": "b" * 64}),)
    changed = astra_capacity_envelope(model, **data)
    assert changed.input_hash != original.input_hash
    assert changed.allocation_hash != original.allocation_hash
    assert changed.stage_input_upper_bounds == original.stage_input_upper_bounds
    for refs in (
        (),
        (ref.model_copy(update={"available_at": ref.available_at + timedelta(seconds=1)}),),
    ):
        data["evidence_refs"] = refs
        with pytest.raises(ValueError, match="ASTRA_SDK_CAPACITY_INVALID"):
            astra_capacity_envelope(model, **data)


def test_api_reference_ceiling_is_inclusive_and_checks_all_three_stages() -> None:
    model, data = case()
    security = data["inputs"]["security_snapshot"]
    security["text"] = "x"
    base = astra_capacity_envelope(model, **data)
    assert base.reference_upper_bounds[-1] == max(base.reference_upper_bounds)
    security["text"] += "x" * (ASTRA_MAX_STAGE_INPUT - base.reference_upper_bounds[-1])
    edge = astra_capacity_envelope(model, **data)
    assert edge.reference_upper_bounds[-1] == 272_000
    assert max(edge.stage_input_upper_bounds) < 272_000
    security["text"] += "x"
    with pytest.raises(ValueError, match="ASTRA_SDK_CAPACITY_EXCEEDED"):
        astra_capacity_envelope(model, **data)


def test_synthesis_uses_remaining_shared_output_and_stage_specific_input() -> None:
    model, data = case()
    bound = astra_capacity_envelope(model, **data)
    body = "x" * bound.stage_wire_upper_bytes[-1]
    estimate = bound.stage_input_upper_bounds[-1]
    used = sum(bound.stage_input_upper_bounds[:2])

    def validate(wire: str, units: int, inputs: int, outputs: int) -> None:
        bound.validate_stage(
            "synthesis",
            wire=wire,
            input_units=units,
            prior_input_tokens=inputs,
            prior_output_tokens=outputs,
        )

    validate(body, estimate, used, 8191)
    for case_args in (
        (body, estimate, used, 8192),
        (body, estimate, used + 1, 8191),
        (body + "x", estimate, used, 8191),
        (body, estimate + 1, used, 8191),
        (body, True, used, 8191),
        (body, estimate, -1, 8191),
    ):
        with pytest.raises(ValueError, match="ASTRA_SDK_CAPACITY_"):
            validate(*case_args)
    with pytest.raises(ValueError, match="ASTRA_SDK_CAPACITY_"):
        replace(bound, stage_input_upper_bounds=(1, 2))
    with pytest.raises(ValueError, match="ASTRA_SDK_CAPACITY_"):
        replace(bound, reference_upper_bounds=(272_001,) * 3)
