"""Opt-in Platform compilation only; no credential, admission or dispatch authority.

Freeze all stages before a future producer reserves anything. The native caller
must bind the allocation hash and verify same-chain prior observations. Authorize
and send the returned bytes unchanged; never rebuild JSON in the HTTP lifecycle.
Existing SDK/HTTP routes and their limits remain unchanged.
"""

import copy
import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field, fields
from functools import cached_property
from typing import Any, Literal

from pydantic import BaseModel

from nexus.agents.codex_capacity import compile_capacity_envelope
from nexus.agents.codex_sdk import (
    BASE_INSTRUCTIONS,
    DEVELOPER_INSTRUCTIONS,
    codex_request_wire,
)
from nexus.agents.codex_staged import STAGES, StructuredStagedCodexCommittee
from nexus.agents.committee import ROLE_ORDER
from nexus.agents.comparison_compiler import _compiler, compile_comparison_stage
from nexus.agents.comparison_inputs import PreparedComparisonInput, assert_outbound_safe
from nexus.agents.models import ResearchRequest
from nexus.agents.platform_pricing import sol_price_record
from nexus.agents.platform_schema import (
    COMPACT_PLATFORM_UNITS_VERSION,
    CURRENT_PLATFORM_UNITS_VERSION,
    LEGACY_PLATFORM_UNITS_VERSION,
    PLATFORM_UNITS_VERSIONS,
    platform_output_schema,
)
from nexus.agents.platform_usage import (
    PLATFORM_PRICE_VERSION,
    PLATFORM_PRICE_VERSIONS,
    price_platform_usage,
)
from nexus.domain.evidence import EvidenceRef

Stage = Literal["research", "critique", "synthesis"]
_STAGE_ORDER = ("research", "critique", "synthesis")
_OUTPUT_LIMIT = 8192
_FRAMING_UNITS = 8192
_MAX_STAGE_UNITS = 272000
_COMPACT_OUTPUT_GUIDANCE = (
    "Emit one compact JSON object. Do not pretty-print or indent. "
    "Do not add whitespace between JSON tokens or pad the output. "
    "Preserve whitespace inside natural-language string values. "
    "Stop after the complete JSON object."
)


def _hash(value: object) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


@dataclass(frozen=True)
class PlatformProfile:
    """Credential kind is a declaration, never proof of Key or funding eligibility."""

    credential_kind: str = "platform_project_key"
    endpoint: str = "https://api.openai.com/v1/responses"
    model: str = "gpt-5.6-terra"
    effort: str = "low"
    service_tier: str = "default"
    cache_mode: str = "implicit"
    cache_ttl: str = "30m"
    stream: bool = True
    store: bool = False
    price_version: str = PLATFORM_PRICE_VERSION
    base_instructions_hash: str = hashlib.sha256(BASE_INSTRUCTIONS.encode()).hexdigest()
    developer_instructions_hash: str = hashlib.sha256(DEVELOPER_INSTRUCTIONS.encode()).hexdigest()


def _require_profile(profile: PlatformProfile, *, price_record: object = None) -> None:
    fixed = platform_wire_profile(profile.price_version, price_record=price_record)
    if any(
        type(getattr(profile, f.name)) is not type(getattr(fixed, f.name))
        or getattr(profile, f.name) != getattr(fixed, f.name)
        for f in fields(fixed)
    ):
        raise ValueError("PLATFORM_PROFILE_INVALID")


def platform_wire_profile(version: str, *, price_record: object = None) -> PlatformProfile:
    """Exact supported configurations; historical constructors/defaults remain low."""
    from nexus.agents.platform_usage import MEDIUM_PLATFORM_PRICE_VERSION

    if price_record is not None:
        pricing = sol_price_record(price_record)
        if version != pricing.version:
            raise ValueError("PLATFORM_PROFILE_INVALID")
        return PlatformProfile(model=pricing.model_id, effort="medium", price_version=version)
    if version not in PLATFORM_PRICE_VERSIONS:
        raise ValueError("PLATFORM_PROFILE_INVALID")
    return PlatformProfile(
        price_version=version,
        effort="medium" if version == MEDIUM_PLATFORM_PRICE_VERSION else "low",
    )


@dataclass(frozen=True)
class PlatformAllocation:
    """Freeze/persist this exact allocation and hash; it grants no execution right."""

    input_hash: str
    stage_input_upper_bounds: tuple[int, ...]
    stage_schema_envelope_hashes: tuple[str, ...]
    profile: PlatformProfile
    stage_order: tuple[str, ...] = _STAGE_ORDER
    output_limit: int = _OUTPUT_LIMIT
    framing_units: int = _FRAMING_UNITS
    units_version: str = LEGACY_PLATFORM_UNITS_VERSION

    @property
    def allocation_hash(self) -> str:
        return _hash(asdict(self))


@dataclass(frozen=True)
class PriorPlatformUsage:
    """Same-chain native verification supplied by the caller, not created here.

    Stage numbers are the existing native protocol's 1/2/3. Keep the original
    response usage and actual response model/tier, before SDK field coercion.
    A caller must also verify its Run/attempt/observation identities and outputs.
    """

    stage: int
    input_hash: str
    verified: bool
    response: Mapping[str, object] = field(repr=False)


@dataclass(frozen=True)
class PlatformStageWire:
    wire: bytes = field(repr=False)
    body_sha256: str
    binding_hash: str
    allocation_hash: str
    stage: str
    input_units: int
    input_upper_bound: int
    endpoint: str
    credential_kind: str

    @cached_property
    def authorization_fields(self) -> tuple[str, str, int]:
        """Parse only this frozen request. Live allocation and usage stay under lock."""
        if type(self.wire) is not bytes:
            raise ValueError("PLATFORM_WIRE_CHANGED")
        body: dict[str, Any] = json.loads(self.wire)
        # Allocation stores the maximal schema envelope. The actual stage narrows
        # prior claim enums; its exact schema is already frozen in body_sha256.
        if (
            not isinstance(body, dict)
            or not isinstance(body.get("model"), str)
            or not isinstance(body.get("reasoning"), dict)
            or set(body["reasoning"]) != {"effort"}
            or not isinstance(body["reasoning"]["effort"], str)
            or body.get("service_tier") != "default"
            or body.get("prompt_cache_options") != {"mode": "implicit", "ttl": "30m"}
            or body.get("tools") != []
            or body.get("store") is not False
            or body.get("stream") is not True
            or body.get("instructions") != BASE_INSTRUCTIONS
            or body.get("input", [None])[0]
            != {"role": "developer", "content": DEVELOPER_INSTRUCTIONS}
            or type(body.get("max_output_tokens")) is not int
            or not 16 <= body["max_output_tokens"] <= 8192
        ):
            raise ValueError("PLATFORM_AUTHORIZATION_BINDING_INVALID")
        return body["model"], body["reasoning"]["effort"], body["max_output_tokens"]

    def verify_wire(self, wire: bytes) -> None:
        """Future lifecycle must verify then send these bytes without serialization."""
        if (
            type(wire) is not bytes
            or wire != self.wire
            or hashlib.sha256(wire).hexdigest() != self.body_sha256
            or len(wire) + _FRAMING_UNITS > self.input_upper_bound
        ):
            raise ValueError("PLATFORM_WIRE_CHANGED")


def _wire(
    payload: Mapping[str, object],
    output_model: type[BaseModel],
    *,
    output_remaining: int,
    profile: PlatformProfile,
    forbidden: tuple[str, ...],
    units_version: str = CURRENT_PLATFORM_UNITS_VERSION,
    schema_name: str = "research_stage",
) -> bytes:
    if units_version == COMPACT_PLATFORM_UNITS_VERSION:
        instructions = payload.get("instructions")
        if "$iv2" in payload:
            from nexus.agents.independent_input_view import restore_independent_input

            # Expand only the instruction field. Leave encoded evidence, tables
            # and prior prose byte-for-byte unchanged; count the resulting wire.
            instructions = restore_independent_input(
                {"$iv2": payload["$iv2"], "instructions": instructions}
            )["instructions"]
        if not isinstance(instructions, str) or not instructions:
            raise ValueError("PLATFORM_COMPACT_INSTRUCTIONS_REQUIRED")
        # Do not mutate frozen evidence or BASE/developer instructions. The
        # allocation version and complete body hash bind this generated suffix.
        payload = {**payload, "instructions": instructions + " " + _COMPACT_OUTPUT_GUIDANCE}
    body = {
        "model": profile.model,
        "instructions": BASE_INSTRUCTIONS,
        "input": [
            {"role": "developer", "content": DEVELOPER_INSTRUCTIONS},
            {"role": "user", "content": codex_request_wire(payload)},
        ],
        "reasoning": {"effort": profile.effort},
        "tools": [],
        "stream": profile.stream,
        "store": profile.store,
        "text": {
            "format": {
                "type": "json_schema",
                "name": schema_name,
                "strict": True,
                "schema": platform_output_schema(output_model, units_version=units_version),
            }
        },
        "max_output_tokens": output_remaining,
        "service_tier": profile.service_tier,
        "prompt_cache_options": {"mode": profile.cache_mode, "ttl": profile.cache_ttl},
    }
    assert_outbound_safe(body, forbidden)
    wire = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode()
    assert_outbound_safe(wire.decode(), forbidden)
    return wire


def freeze_platform_allocation(
    prepared: PreparedComparisonInput,
    *,
    profile: PlatformProfile = PlatformProfile(),
    units_version: str = CURRENT_PLATFORM_UNITS_VERSION,
    price_record: object = None,
) -> PlatformAllocation:
    """Compile the existing maximal schema envelope, including outer JSON escaping.

    These local UTF-8-plus-framing units are conservative, not official tokens.
    Prior shapes cover all accepted schema outputs, independent of a sample or
    the old experiment's outputs. No old common-wire 100479 admission is used.
    """
    _require_profile(profile, price_record=price_record)
    if (
        units_version not in PLATFORM_UNITS_VERSIONS
        or units_version == COMPACT_PLATFORM_UNITS_VERSION
    ):
        raise ValueError("PLATFORM_ALLOCATION_CHANGED")
    if prepared.input_hash != prepared.proof.get("input_hash"):
        raise ValueError("COMPARISON_INPUT_CHANGED")
    member = copy.deepcopy(prepared.payload)
    compiler = _compiler(member)
    request = ResearchRequest.model_validate(member["request"])
    refs = tuple(EvidenceRef.model_validate(row) for row in member["evidence"])
    inputs = member["inputs"]
    return _freeze_allocation(
        compiler,
        request=request,
        evidence_refs=refs,
        inputs=inputs,
        input_hash=prepared.input_hash,
        forbidden=prepared.forbidden,
        profile=profile,
        units_version=units_version,
    )


def native_platform_input_hash(
    compiler: StructuredStagedCodexCommittee,
    *,
    request: ResearchRequest,
    evidence_refs: Sequence[EvidenceRef],
    inputs: dict[str, Any],
) -> str:
    """Bind actual native material; no aliasing or comparison ownership is added.

    The producer separately proves Run/Job/owner and freezes this digest in its
    original transaction. A digest alone never authorizes admission or dispatch.
    """
    material = dict(
        contract="platform-native-input-v1",
        compiler=dict(
            inline_citations=compiler._inline_citations,
            paper_stage_scope=compiler._paper_stage_scope,
            stage_time_budget=compiler._stage_time_budget,
            stage_budget_version=compiler._stage_budget_version,
            diagnostic_profile=compiler._diagnostic_profile,
            structured_synthesis=compiler.structured_synthesis,
        ),
        request=request.model_dump(mode="json"),
        evidence=[ref.model_dump(mode="json") for ref in evidence_refs],
        inputs=inputs,
        prompts={role: compiler._prompts[role].model_dump(mode="json") for role in ROLE_ORDER},
    )
    assert_outbound_safe(material, ())
    return _hash(material)


def freeze_native_platform_allocation(
    compiler: StructuredStagedCodexCommittee,
    *,
    request: ResearchRequest,
    evidence_refs: Sequence[EvidenceRef],
    inputs: dict[str, Any],
    profile: PlatformProfile,
    price_record: object,
    units_version: str = CURRENT_PLATFORM_UNITS_VERSION,
) -> PlatformAllocation:
    """Normal producer capacity using its actual daily/independent/increment compiler."""
    _require_profile(profile, price_record=sol_price_record(price_record))
    if units_version not in PLATFORM_UNITS_VERSIONS:
        raise ValueError("PLATFORM_ALLOCATION_CHANGED")
    return _freeze_allocation(
        compiler,
        request=request,
        evidence_refs=tuple(evidence_refs),
        inputs=inputs,
        input_hash=native_platform_input_hash(
            compiler, request=request, evidence_refs=evidence_refs, inputs=inputs
        ),
        forbidden=(),
        profile=profile,
        units_version=units_version,
    )


def _freeze_allocation(
    compiler: StructuredStagedCodexCommittee,
    *,
    request: ResearchRequest,
    evidence_refs: tuple[EvidenceRef, ...],
    inputs: dict[str, Any],
    input_hash: str,
    forbidden: tuple[str, ...],
    profile: PlatformProfile,
    units_version: str,
) -> PlatformAllocation:
    # Use the exact maximum-width samples whose schemas and bounds were checked.
    envelope, samples = compile_capacity_envelope(
        compiler, request=request, evidence_refs=evidence_refs, inputs=inputs
    )
    bounds, schemas = [], []
    envelope_stages: Any = envelope["stages"]
    for (stage, _), (payload, schema), bound in zip(STAGES, samples, envelope_stages, strict=True):
        if (
            bound["stage"] != stage
            or len(codex_request_wire(payload).encode()) != bound["wire_upper_bytes"]
        ):
            raise ValueError("PLATFORM_CAPACITY_ENVELOPE_CHANGED")
        units = (
            len(
                _wire(
                    payload,
                    schema,
                    output_remaining=_OUTPUT_LIMIT,
                    profile=profile,
                    forbidden=forbidden,
                    units_version=units_version,
                )
            )
            + _FRAMING_UNITS
        )
        if units > _MAX_STAGE_UNITS:
            raise ValueError("PLATFORM_INPUT_TOO_LARGE")
        bounds.append(units)
        schemas.append(_hash(platform_output_schema(schema, units_version=units_version)))
    return PlatformAllocation(
        input_hash, tuple(bounds), tuple(schemas), profile, units_version=units_version
    )


def _remaining(
    prior: Sequence[PriorPlatformUsage],
    *,
    index: int,
    input_hash: str,
    profile: PlatformProfile,
    input_bounds: tuple[int, ...],
    price_record: object = None,
) -> int:
    if len(prior) != index:
        raise ValueError("PLATFORM_PRIOR_USAGE_INVALID")
    spent = 0
    for stage, row in enumerate(prior, start=1):
        if (
            type(row.stage) is not int
            or row.stage != stage
            or row.input_hash != input_hash
            or row.verified is not True
            or row.response.get("status") != "completed"
        ):
            raise ValueError("PLATFORM_PRIOR_USAGE_INVALID")
        usage = price_platform_usage(
            row.response.get("usage"),
            model=row.response.get("model"),
            service_tier=row.response.get("service_tier"),
            cache_mode=profile.cache_mode,
            cache_ttl=profile.cache_ttl,
            price_record=price_record,
        )
        if (
            not usage.totals_verified
            or usage.exact_cost_usd is None
            or usage.input_tokens is None
            or usage.input_tokens > input_bounds[stage - 1]
        ):
            raise ValueError("PLATFORM_PRIOR_USAGE_INVALID")
        assert usage.output_tokens is not None
        spent += usage.output_tokens
    remaining = _OUTPUT_LIMIT - spent
    if remaining < 16:
        raise ValueError("PLATFORM_OUTPUT_EXHAUSTED")
    return remaining


@dataclass(frozen=True)
class _NativeInputIdentity:
    input_hash: str
    forbidden: tuple[str, ...] = ()


def compile_native_platform_stage(
    *,
    input_hash: str,
    allocation: PlatformAllocation,
    expected_allocation_hash: str,
    stage: Stage,
    compiled_request: tuple[Mapping[str, object], type[BaseModel]],
    prior_usage: Sequence[PriorPlatformUsage],
    price_record: object,
) -> PlatformStageWire:
    """Preserve the normal committee's entire current payload and output schema."""
    pricing = sol_price_record(price_record)
    return compile_platform_stage(
        _NativeInputIdentity(input_hash),
        allocation=allocation,
        expected_allocation_hash=expected_allocation_hash,
        stage=stage,
        compiled_request=compiled_request,
        previous=[],
        prior_usage=prior_usage,
        price_record=pricing,
    )


def compile_platform_stage(
    prepared: PreparedComparisonInput | _NativeInputIdentity,
    *,
    allocation: PlatformAllocation,
    expected_allocation_hash: str,
    stage: Stage,
    previous: list[dict[str, object]],
    prior_usage: Sequence[PriorPlatformUsage],
    compiled_request: tuple[Mapping[str, object], type[BaseModel]] | None = None,
    price_record: object = None,
) -> PlatformStageWire:
    """The single future producer/claim/HTTP handoff: frozen bytes plus their binding.

    Authorization must retain binding_hash; HTTP sends wire unchanged to endpoint
    using separately qualified project-key auth. This helper never loads a Key,
    creates a Grant/JWT, verifies funds, grants a ticket, or settles a ledger.
    """
    _require_profile(allocation.profile, price_record=price_record)
    if allocation.units_version == COMPACT_PLATFORM_UNITS_VERSION and not isinstance(
        prepared, _NativeInputIdentity
    ):
        raise ValueError("PLATFORM_ALLOCATION_CHANGED")
    if (
        allocation.allocation_hash != expected_allocation_hash
        or allocation.input_hash != prepared.input_hash
        or allocation.stage_order != _STAGE_ORDER
        or type(allocation.output_limit) is not int
        or allocation.output_limit != _OUTPUT_LIMIT
        or type(allocation.framing_units) is not int
        or allocation.framing_units != _FRAMING_UNITS
        or allocation.units_version not in PLATFORM_UNITS_VERSIONS
        or len(allocation.stage_schema_envelope_hashes) != 3
        or len(allocation.stage_input_upper_bounds) != 3
        or any(
            type(n) is not int or not _FRAMING_UNITS < n <= _MAX_STAGE_UNITS
            for n in allocation.stage_input_upper_bounds
        )
    ):
        raise ValueError("PLATFORM_ALLOCATION_CHANGED")
    if stage not in _STAGE_ORDER:
        raise ValueError("PLATFORM_STAGE_INVALID")
    index = _STAGE_ORDER.index(stage)
    remaining = _remaining(
        prior_usage,
        index=index,
        input_hash=prepared.input_hash,
        profile=allocation.profile,
        input_bounds=allocation.stage_input_upper_bounds,
        price_record=price_record,
    )
    if compiled_request is None:
        if not isinstance(prepared, PreparedComparisonInput):
            raise ValueError("PLATFORM_NATIVE_REQUEST_REQUIRED")
        payload, schema = compile_comparison_stage(
            prepared,
            expected_input_hash=allocation.input_hash,
            stage=stage,
            previous=previous,
        )
    else:
        # The native committee includes prior monitoring proposals/reviews as
        # well as claims. Preserve its actual schema and complete payload.
        actual_payload, schema = compiled_request
        payload = dict(actual_payload)
        if payload.get("stage") != stage:
            raise ValueError("PLATFORM_STAGE_INVALID")
    # Normal schemas bind actual prior claim IDs; their enums are subsets of
    # the maximal envelope. The exact current schema is bound by body_sha256.
    wire = _wire(
        payload,
        schema,
        output_remaining=remaining,
        profile=allocation.profile,
        forbidden=prepared.forbidden,
        units_version=allocation.units_version,
    )
    units = len(wire) + _FRAMING_UNITS
    upper_bound = allocation.stage_input_upper_bounds[index]
    if units > upper_bound:
        raise ValueError("PLATFORM_INPUT_TOO_LARGE")
    body_hash = hashlib.sha256(wire).hexdigest()
    return PlatformStageWire(
        wire=wire,
        body_sha256=body_hash,
        binding_hash=_hash(
            dict(allocation_hash=expected_allocation_hash, stage=stage, body_sha256=body_hash)
        ),
        allocation_hash=expected_allocation_hash,
        stage=stage,
        input_units=units,
        input_upper_bound=upper_bound,
        endpoint=allocation.profile.endpoint,
        credential_kind=allocation.profile.credential_kind,
    )
