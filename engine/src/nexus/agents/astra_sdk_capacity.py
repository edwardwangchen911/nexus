"""Astra subscription sizing only. No registration, quota, request or billing authority."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field

from pydantic import BaseModel

from nexus.agents.codex_capacity import _monitoring_capacity_view
from nexus.agents.codex_sdk import (
    BASE_INSTRUCTIONS,
    DEVELOPER_INSTRUCTIONS,
    codex_output_schema,
    codex_request_hash,
    codex_request_wire,
)
from nexus.agents.codex_staged import STAGES, StagedCodexCommittee, StructuredStagedCodexCommittee
from nexus.agents.codex_token_budget import INPUT_RESERVE
from nexus.agents.codex_versions import BOUNDED_STAGE_BUDGET_CONFIG_VERSION
from nexus.agents.committee import INDEPENDENT_MONITOR_COMPACT_PROMPT_VERSION, ROLE_ORDER
from nexus.agents.models import ResearchRequest
from nexus.agents.platform_pricing import ASTRA_MODEL
from nexus.agents.platform_schema import COMPACT_PLATFORM_UNITS_VERSION
from nexus.agents.platform_wire import PlatformProfile, _wire, native_platform_input_hash
from nexus.domain.evidence import EvidenceRef

ASTRA_MAX_STAGE_INPUT = 272_000
ASTRA_MAX_TOTAL_INPUT = 3 * ASTRA_MAX_STAGE_INPUT
ASTRA_MAX_WIRE_BYTES = ASTRA_MAX_STAGE_INPUT - INPUT_RESERVE
_STAGE_ORDER = ("research", "critique", "synthesis")
_SHARED_OUTPUT = 8192
_INVALID = "ASTRA_SDK_CAPACITY_INVALID"
_EXCEEDED = "ASTRA_SDK_CAPACITY_EXCEEDED"


def _digest(value: object) -> str:
    data = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(data.encode()).hexdigest()


@dataclass(frozen=True)
class AstraCapacity:
    """Per-input local estimates, separate from actual observed usage."""

    input_hash: str
    research_request_hash: str
    research_wire_hash: str
    research_input_units: int
    stage_wire_upper_bytes: tuple[int, ...]
    stage_input_upper_bounds: tuple[int, ...]
    stage_schema_envelope_hashes: tuple[str, ...]
    reference_upper_bounds: tuple[int, ...]
    stage_envelope_hashes: tuple[str, ...]
    stage_order: tuple[str, ...] = field(default=_STAGE_ORDER, init=False)
    output_limit: int = field(default=_SHARED_OUTPUT, init=False)

    def __post_init__(self) -> None:
        for sizes in (
            self.stage_wire_upper_bytes,
            self.stage_input_upper_bounds,
            self.reference_upper_bounds,
        ):
            if len(sizes) != 3 or any(type(n) is not int for n in sizes):
                raise ValueError(_INVALID)
        if (
            any(
                wire <= 0 or not wire + INPUT_RESERVE < sdk <= ref <= ASTRA_MAX_STAGE_INPUT
                for wire, sdk, ref in zip(
                    self.stage_wire_upper_bytes,
                    self.stage_input_upper_bounds,
                    self.reference_upper_bounds,
                    strict=True,
                )
            )
            or not 0 < self.research_input_units <= self.stage_input_upper_bounds[0]
        ):
            raise ValueError(_EXCEEDED)

    @property
    def aggregate_input_tokens(self) -> int:
        return sum(self.stage_input_upper_bounds)

    @property
    def allocation_hash(self) -> str:
        return _digest(
            {
                "contract": "astra-sdk-utf8-schema-plus8192-v1",
                "model": ASTRA_MODEL,
                "effort": "medium",
                "base": BASE_INSTRUCTIONS,
                "developer": DEVELOPER_INSTRUCTIONS,
                "capacity": asdict(self),
            }
        )

    def validate_stage(
        self,
        stage: str,
        *,
        wire: str,
        input_units: int,
        prior_input_tokens: int,
        prior_output_tokens: int,
    ) -> None:
        """Apply estimates before dispatch. The caller still checks per-turn actuals."""
        if (
            stage not in _STAGE_ORDER
            or not isinstance(wire, str)
            or not wire
            or any(
                type(n) is not int or n < 0
                for n in (input_units, prior_input_tokens, prior_output_tokens)
            )
        ):
            raise ValueError(_INVALID)
        i = _STAGE_ORDER.index(stage)
        encoded = wire.encode()
        if i == 0 and (
            hashlib.sha256(encoded).hexdigest() != self.research_wire_hash
            or input_units != self.research_input_units
        ):
            raise ValueError(_INVALID)
        size = len(encoded)
        if (
            size > self.stage_wire_upper_bytes[i]
            or input_units
            <= size
            + INPUT_RESERVE
            + len(BASE_INSTRUCTIONS.encode())
            + len(DEVELOPER_INSTRUCTIONS.encode())
            or input_units > self.stage_input_upper_bounds[i]
            or prior_input_tokens > sum(self.stage_input_upper_bounds[:i])
            or prior_input_tokens + input_units > self.aggregate_input_tokens
            or prior_output_tokens >= self.output_limit
            or (i == 0 and prior_output_tokens)
        ):
            raise ValueError(_EXCEEDED)


def _measure(wire: bytes, model: type[BaseModel]) -> tuple[int, str]:
    schema = json.dumps(
        codex_output_schema(model, sdk_model=ASTRA_MODEL), ensure_ascii=False, separators=(",", ":")
    ).encode()
    units = (
        len(wire)
        + len(schema)
        + len(BASE_INSTRUCTIONS.encode())
        + len(DEVELOPER_INSTRUCTIONS.encode())
        + INPUT_RESERVE
    )
    return units, hashlib.sha256(schema).hexdigest()


def astra_capacity_envelope(
    committee: StagedCodexCommittee,
    *,
    request: ResearchRequest,
    evidence_refs: tuple[EvidenceRef, ...],
    inputs: dict[str, object],
) -> AstraCapacity:
    """Bound all three stages using the same original evidence and prompt assets.

    The ordinary model selector owns admission. This pure compiler also works for
    offline comparison on frozen material. It does not change the committee.
    """
    if (
        not isinstance(committee, StructuredStagedCodexCommittee)
        or committee._stage_budget_version != BOUNDED_STAGE_BUDGET_CONFIG_VERSION
        or committee._inline_citations is not True
        or committee._paper_stage_scope is not True
        or committee._stage_time_budget is not True
        or not evidence_refs
        or any(ref.available_at > request.decision_time for ref in evidence_refs)
        or tuple(stage for stage, _ in STAGES) != _STAGE_ORDER
        or INPUT_RESERVE != 8192
    ):
        raise ValueError(_INVALID)
    identity = native_platform_input_hash(
        committee, request=request, evidence_refs=evidence_refs, inputs=inputs
    )
    view = _monitoring_capacity_view(committee, evidence_refs, inputs)
    compact = committee._prompts["portfolio"].version == INDEPENDENT_MONITOR_COMPACT_PROMPT_VERSION
    # Only the existing independent-monitor codec bounds every character to
    # four bytes. Otherwise a JSON control escape occupies six.
    widest = "𠀀" if compact else "\x00"
    wires, bounds, schemas, references, bodies = [], [], [], [], []
    actual, actual_model = committee.build_stage_request(
        stage="research",
        request=request,
        evidence_refs=evidence_refs,
        frozen_inputs=inputs,
        previous=[],
    )
    actual_wire = codex_request_wire(actual).encode()
    actual_units, _ = _measure(actual_wire, actual_model)
    for stage, roles in STAGES:
        previous: list[dict[str, object]] = [
            {
                "claim_id": f"{role}:{index}",
                "role": role,
                "vote": "abstain",
                "text": widest * 400,
                "citations": [len(evidence_refs) - 1] * 3,
            }
            for role in ROLE_ORDER[: ROLE_ORDER.index(roles[0])]
            for index in range(2)
        ]
        payload, model = view.build_stage_request(
            stage=stage,
            request=request,
            evidence_refs=evidence_refs,
            frozen_inputs=inputs,
            previous=previous,
            financial_table_candidate=True,
        )
        defs = model.model_json_schema().get("$defs", {})
        properties = [item.get("properties", {}) for item in defs.values()]
        claims = [p for p in properties if "claims" in p]
        texts = [p for p in properties if "citations" in p and "text" in p]
        if (
            not claims
            or not texts
            or any(
                p["claims"].get("maxItems") != 2
                or stage != "synthesis"
                and set(p.get("vote", {}).get("enum", ())) != {"support", "oppose", "abstain"}
                for p in claims
            )
            or any(
                p["text"].get("maxLength") != 400 or p["citations"].get("maxItems") != 3
                for p in texts
            )
        ):
            raise ValueError(_INVALID)
        wire = codex_request_wire(payload).encode()
        units, schema_hash = _measure(wire, model)
        # Reference serialization only. Never issue a Platform allocation, load
        # a price publication or authenticate. Use the same raw frozen payload.
        reference = _wire(
            payload,
            model,
            output_remaining=_SHARED_OUTPUT,
            profile=PlatformProfile(model=ASTRA_MODEL, effort="medium", price_version="size-only"),
            forbidden=(),
            units_version=COMPACT_PLATFORM_UNITS_VERSION,
        )
        limit = len(reference) + INPUT_RESERVE
        if not units <= limit <= ASTRA_MAX_STAGE_INPUT:
            raise ValueError(_EXCEEDED)
        wires.append(len(wire))
        bounds.append(units)
        schemas.append(schema_hash)
        references.append(limit)
        bodies.append(hashlib.sha256(wire).hexdigest())
    return AstraCapacity(
        input_hash=identity,
        research_request_hash=codex_request_hash(actual, actual_model, sdk_model=ASTRA_MODEL),
        research_wire_hash=hashlib.sha256(actual_wire).hexdigest(),
        research_input_units=actual_units,
        stage_wire_upper_bytes=tuple(wires),
        stage_input_upper_bounds=tuple(bounds),
        stage_schema_envelope_hashes=tuple(schemas),
        reference_upper_bounds=tuple(references),
        stage_envelope_hashes=tuple(bodies),
    )
