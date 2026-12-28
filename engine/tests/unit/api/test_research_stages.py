"""Saved stage lineage remains inspectable after failures without accepting corrupt claims."""

import hashlib
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest
from nexus.agents.codex_staged import STAGES
from nexus.agents.committee import CommitteeRoleOutput
from nexus.api.research_stages import validate_stage_trace
from nexus.domain.evidence import EvidenceRef
from nexus.strategy.intents import ResearchClaim


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kwargs", "reason"),
    [
        (dict(disclosure=False), "sec_not_proposed"),
        (
            dict(disclosure=True, disclosure_fault="missing_context"),
            "sec_missing_baseline_citation",
        ),
        (dict(disclosure=True, disclosure_rejected="bear"), "sec_review_rejected"),
        (
            dict(disclosure=True, disclosure_rejected="evidence_audit", vote="oppose"),
            "sec_review_rejected",
        ),
        (dict(disclosure=True, vote="oppose"), "sec_audit_veto"),
        (dict(disclosure=True), "sec_not_installed"),
    ],
)
async def test_disclosure_reason_preserves_specific_receipts(monkeypatch, kwargs, reason):
    from nexus.api.research_disclosure_monitoring import explain_disclosure_gap
    from nexus.api.schemas.research_monitoring import ResearchDisclosureMonitoringView
    from unit.agents.test_monitoring_producer import produce

    intent, outputs, _ = await produce(monkeypatch, **kwargs)
    view = ResearchDisclosureMonitoringView(
        observed_at=intent.decision_time, state="not_installed", coverage_reason="no_condition"
    )
    assert explain_disclosure_gap(view, outputs, intent).coverage_reason == reason
    assert explain_disclosure_gap(view, (), intent) is view
    for change in (
        dict(plan_id=uuid4()),
        dict(coverage_reason="events_unresolved"),
        dict(coverage_reason="source_invalid"),
    ):
        other = view.model_copy(update=change)
        assert explain_disclosure_gap(other, outputs, intent) is other


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kwargs", "reason"),
    [
        (dict(absent=True), "price_not_proposed"),
        (dict(rejected="bear"), "price_rejected"),
        (dict(vote="oppose"), "price_rejected"),
        (dict(adoption="none"), "price_not_adopted"),
        (dict(review_hash="foreign"), "no_condition"),
        (dict(missing_review="bear"), "no_condition"),
        (dict(expired=True), "price_rejected"),
        ({}, "price_install_failed"),
    ],
)
async def test_price_reason_uses_only_verified_matching_roles(monkeypatch, kwargs, reason):
    from nexus.api.research_monitoring import explain_price_gap
    from nexus.api.schemas.research_monitoring import ResearchMonitoringView
    from unit.agents.test_monitoring_producer import produce

    intent, outputs, _ = await produce(monkeypatch, **kwargs)
    view = ResearchMonitoringView(
        observed_at=intent.decision_time,
        state="not_installed",
        coverage_reason="audit_rejected"
        if "rejected" in kwargs or "vote" in kwargs
        else "no_condition",
    )
    assert explain_price_gap(view, outputs, intent).coverage_reason == reason
    assert explain_price_gap(view, (), intent) is view
    for change in (
        dict(plan_id=uuid4()),
        dict(coverage_reason=None),
        dict(coverage_reason="replacement_rejected"),
    ):
        other = view.model_copy(update=change)
        assert explain_price_gap(other, outputs, intent) is other


def _case():
    run = SimpleNamespace(
        id=uuid4(), evidence_hash="a" * 64, pricing_version="codex-sdk-chatgpt-v2"
    )
    evidence = EvidenceRef(
        source="sec",
        object_id="filing",
        available_at=datetime(2026, 1, 1, tzinfo=UTC),
        location="memory://sha256/" + "a" * 64,
        content_hash="a" * 64,
    )
    records, prompts = [], {}
    for stage, roles in STAGES:
        for role in roles:
            reviewed = (
                ()
                if stage == "research"
                else ("bull:0",)
                if stage == "critique"
                else ("bear:0", "evidence_audit:0")
            )
            output = CommitteeRoleOutput(
                role=role,
                vote="abstain",
                claims=(ResearchClaim(text="证据不足，保留观察。", evidence_refs=(evidence,)),),
                prompt_hash="b" * 64,
                input_tokens=10,
                output_tokens=5,
                stage=stage,
                reviewed_claim_ids=reviewed,
            )
            record = SimpleNamespace(
                run_id=run.id,
                status="running",
                role=role,
                prompt_hash=output.prompt_hash,
                payload=output.model_dump(mode="json"),
                intent=None,
            )
            _sign(record)
            records.append(record)
            prompts[role] = output.prompt_hash
    return run, records, (evidence,), prompts


def _sign(record):
    content = {key: getattr(record, key) for key in ("status", "role", "payload", "intent")}
    record.content_hash = hashlib.sha256(
        json.dumps(content, sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()


def test_complete_stages_keep_citations_review_links_and_usage():
    trace = validate_stage_trace(*_case())
    assert trace.status == "verified"
    assert [s.status for s in trace.stages] == ["complete"] * 3
    assert [s.input_tokens for s in trace.stages] == [50, 20, 10]
    assert trace.stages[2].roles[0].reviewed_claim_ids == ("bear:0", "evidence_audit:0")


@pytest.mark.asyncio
async def test_source_reuses_roles_and_evidence_only_within_each_trace(monkeypatch):
    from unittest.mock import AsyncMock, Mock

    from nexus.agents import platform_native
    from nexus.agents.committee import MONITORING_SCOPE_PROMPT_VERSION
    from nexus.monitoring import source_qualification as source

    run, records, evidence, hashes = _case()
    run.pricing_version = "codex-sdk-chatgpt-v9-full-input-capacity"
    records[-1].payload["synthesis_assessment"] = _assessment(records, evidence)
    _sign(records[-1])
    now = evidence[0].available_at
    for record in records:
        record.created_at = now
    version = MONITORING_SCOPE_PROMPT_VERSION
    prompts = {k: SimpleNamespace(content_hash=v, version=version) for k, v in hashes.items()}
    run.schema_hash = source._schema_hash(portfolio_prompt_version=version)
    run.model_config_id, run.data_snapshot_id, run.instrument_id = uuid4(), uuid4(), uuid4()
    run.decision_time = now
    output = SimpleNamespace(run_id=run.id, intent={})
    session = AsyncMock()
    session.scalars.return_value = records
    entities = {
        source.AgentResearchOutputRecord: output,
        source.AgentResearchRunRecord: run,
        source.AgentModelConfigRecord: object(),
        source.DataSnapshot: object(),
    }
    session.get.side_effect = lambda entity, key: entities[entity]
    intent = Mock(display_symbol="TEST")
    intent.model_dump.return_value = output.intent
    monkeypatch.setattr(source.ResearchIntent, "model_validate", Mock(return_value=intent))
    monkeypatch.setattr(source, "load_frozen_prompts", AsyncMock(return_value=prompts))
    monkeypatch.setattr(source, "_qualify_source", AsyncMock(return_value=(object(), evidence, ())))
    monkeypatch.setattr(platform_native, "native_platform_semantics", AsyncMock(return_value=False))
    monkeypatch.setattr(source, "read_portfolio_context", AsyncMock(return_value=None))
    synthesize = Mock(return_value=intent)
    monkeypatch.setattr(source, "synthesize_intent", synthesize)
    parse = Mock(wraps=CommitteeRoleOutput.model_validate)
    monkeypatch.setattr(CommitteeRoleOutput, "model_validate", parse)
    dump = EvidenceRef.model_dump
    authority_reads = []

    def observed_dump(ref, *args, **kwargs):
        if ref is evidence[0]:
            authority_reads.append(ref)
        return dump(ref, *args, **kwargs)

    monkeypatch.setattr(EvidenceRef, "model_dump", observed_dump)
    account_id, output_id = uuid4(), uuid4()
    for count in (1, 2):
        result = await source.load_qualified_source(
            session, account_id=account_id, output_id=output_id, now=now
        )
        assert synthesize.call_args.args[6] is result.role_outputs
        assert [item.role for item in result.role_outputs] == [row.role for row in records]
        assert parse.call_count == count * len(records)
        assert len(authority_reads) == count

    changed = evidence[0].model_copy(update={"content_hash": "d" * 64})
    source._qualify_source.return_value = (object(), (changed, *evidence[1:]), ())
    with pytest.raises(ValueError, match="^MONITOR_SOURCE_INVALID$"):
        await source.load_qualified_source(
            session, account_id=account_id, output_id=output_id, now=now
        )
    assert synthesize.call_count == 2
    source._qualify_source.return_value = (object(), evidence, ())

    # A bad review in a later read must not reach synthesis, even with the same IDs.
    review = records[-1].payload["synthesis_assessment"]["reviews"][-1]
    review["evidence_refs"][0]["content_hash"] = "f" * 64
    _sign(records[-1])
    with pytest.raises(ValueError, match="^MONITOR_SOURCE_INVALID$"):
        await source.load_qualified_source(
            session, account_id=account_id, output_id=output_id, now=now
        )
    assert synthesize.call_count == 2


@pytest.mark.parametrize("damage", ["citation", "fingerprint", "too_many_claims", "partial"])
def test_trace_never_hands_incomplete_or_corrupt_roles_to_synthesis(damage):
    from nexus.api.research_stages import validate_stage_trace_with_outputs

    run, records, evidence, prompts = _case()
    last = records[-1]
    if damage == "citation":
        last.payload["claims"][0]["evidence_refs"][0]["location"] = "memory://other"
    elif damage == "fingerprint":
        last.payload["frozen_inputs_hash"] = "b" * 64
    elif damage == "too_many_claims":
        last.payload["claims"] *= 3
        assert len(CommitteeRoleOutput.model_validate(last.payload).claims) == 3
    else:
        records.pop()
    _sign(last)
    trace, outputs = validate_stage_trace_with_outputs(run, records, evidence, prompts)
    assert not outputs
    assert trace == validate_stage_trace(run, records, evidence, prompts)
    if damage == "partial":
        assert trace.status == "verified" and trace.stages[-1].status == "unavailable"
    else:
        assert trace.status == "invalid" and not trace.stages


@pytest.mark.parametrize(
    "count,statuses",
    [
        (0, ["unavailable"] * 3),
        (5, ["complete", "unavailable", "unavailable"]),
        (6, ["complete", "partial", "unavailable"]),
    ],
)
def test_failure_preserves_only_saved_stages(count, statuses):
    run, records, evidence, prompts = _case()
    trace = validate_stage_trace(run, records[:count], evidence, prompts)
    assert trace.status == "verified"
    assert [s.status for s in trace.stages] == statuses


@pytest.mark.parametrize("drift", [None, "stage", "frozen", "missing"])
def test_stage_input_fingerprints_cannot_drift_within_one_run(drift):
    run, records, evidence, prompts = _case()
    for item in records:
        item.payload["stage_input_hash"] = hashlib.sha256(
            item.payload["stage"].encode()
        ).hexdigest()
        item.payload["frozen_inputs_hash"] = "d" * 64
    if drift == "stage":
        records[1].payload["stage_input_hash"] = "f" * 64
    elif drift == "frozen":
        records[-1].payload["frozen_inputs_hash"] = "f" * 64
    elif drift == "missing":
        records[-1].payload["stage_input_hash"] = None
    for item in records:
        _sign(item)
    trace = validate_stage_trace(run, records, evidence, prompts)
    assert trace.status == ("verified" if drift is None else "invalid")
    if drift is None:
        assert {s.frozen_inputs_hash for s in trace.stages} == {"d" * 64}
        assert all(s.input_hash for s in trace.stages)


@pytest.mark.parametrize(
    "damage",
    [
        "digest",
        "citation",
        "review",
        "role",
        "prompt",
        "future_review",
        "missing_bear",
        "cross_run",
    ],
)
def test_damaged_trace_does_not_display_unverified_model_text(damage):
    run, records, evidence, prompts = _case()
    item = records[-1]
    if damage == "digest":
        item.content_hash = "0" * 64
    elif damage == "citation":
        item.payload["claims"][0]["evidence_refs"][0]["content_hash"] = "c" * 64
    elif damage == "review":
        item.payload["reviewed_claim_ids"] = ["bear:99", "evidence_audit:0"]
    elif damage == "role":
        records.reverse()
    elif damage == "prompt":
        item.prompt_hash = "c" * 64
    elif damage == "future_review":
        records[5].payload["reviewed_claim_ids"] = ["evidence_audit:0"]
        _sign(records[5])
    elif damage == "missing_bear":
        item.payload["reviewed_claim_ids"] = ["bull:0", "evidence_audit:0"]
    elif damage == "cross_run":
        item.run_id = uuid4()
    if damage != "digest":
        _sign(item)
    trace = validate_stage_trace(run, records, evidence, prompts)
    assert trace.status == "invalid"
    assert not trace.stages


def _assessment(records, evidence):
    return {
        "stance": "hold",
        "claims": records[-1].payload["claims"],
        "reviews": [
            {
                "claim_id": claim_id,
                "status": "accepted",
                "rationale": "证据缺口仍在。",
                "evidence_refs": [evidence[0].model_dump(mode="json")],
                "resolved": False,
                "missing_evidence": ["同口径价格"],
                "prevented_conclusion": "不能比较。",
            }
            for claim_id in ("bear:0", "evidence_audit:0")
        ],
        "review_conclusion": "limited",
        "uncertainties": [],
    }


@pytest.mark.parametrize(
    "version",
    [
        "codex-sdk-chatgpt-v3",
        "codex-sdk-chatgpt-v7-stage-capacity-candidate",
        "codex-sdk-chatgpt-v8-stage-capacity",
        "codex-sdk-chatgpt-v9-full-input-capacity",
    ],
)
@pytest.mark.parametrize("damage", [None, "missing", "citation", "coverage"])
def test_structured_trace_checks_and_preserves_full_assessment(damage, version):
    run, records, evidence, prompts = _case()
    run.pricing_version = version
    assessment = _assessment(records, evidence)
    records[-1].payload["synthesis_assessment"] = assessment
    if damage == "missing":
        del records[-1].payload["synthesis_assessment"]
    elif damage == "citation":
        assessment["reviews"][0]["evidence_refs"][0]["content_hash"] = "f" * 64
    elif damage == "coverage":
        assessment["reviews"].pop()
    _sign(records[-1])
    trace = validate_stage_trace(run, records, evidence, prompts)
    assert trace.status == ("verified" if damage is None else "invalid")
    if damage is None:
        assert trace.stages[-1].roles[0].synthesis_assessment.model_dump(mode="json") == assessment


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "version", ["codex-sdk-chatgpt-v8-stage-capacity", "codex-sdk-chatgpt-v9-full-input-capacity"]
)
async def test_capacity_reader_loads_and_validates_persisted_trace(monkeypatch, version):
    from unittest.mock import AsyncMock

    from nexus.api import research_stages

    run, records, evidence, prompts = _case()
    run.pricing_version = version
    session = AsyncMock()
    session.scalars.return_value = records[:5]
    monkeypatch.setattr(research_stages, "load_frozen_evidence", AsyncMock(return_value=evidence))
    monkeypatch.setattr(research_stages, "domain_evidence", lambda value: value)
    monkeypatch.setattr(
        research_stages,
        "load_frozen_prompts",
        AsyncMock(
            return_value={
                role: SimpleNamespace(content_hash=value) for role, value in prompts.items()
            }
        ),
    )
    trace = await research_stages.read_stage_trace(session, run)
    assert trace is not None
    assert trace.status == "verified"
    assert [stage.status for stage in trace.stages] == ["complete", "unavailable", "unavailable"]


@pytest.mark.parametrize("damage", [None, "missing", "citation", "coverage"])
def test_platform_trace_uses_existing_structured_validation(monkeypatch, damage):
    from nexus.agents.comparison_manifest import PLATFORM_ACTOR
    from nexus.agents.platform_usage import CURRENT_PLATFORM_PRICE_VERSION

    original = validate_stage_trace

    def verified(run, records, evidence, prompts):
        run.actor_id = PLATFORM_ACTOR
        return original(run, records, evidence, prompts, comparison_semantics_verified=True)

    monkeypatch.setitem(globals(), "validate_stage_trace", verified)
    test_structured_trace_checks_and_preserves_full_assessment(
        damage, CURRENT_PLATFORM_PRICE_VERSION
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", ["missing_model", "profile", "run_hash", "binding"])
async def test_platform_reader_rejects_invalid_native_authority(monkeypatch, damage):
    from unittest.mock import AsyncMock

    from nexus.agents import comparison_authority
    from nexus.agents.platform_profile import platform_model_fields
    from nexus.api import research_stages

    run, _, _, _ = _case()
    model = SimpleNamespace(**platform_model_fields())
    run.model_config_id = uuid4()
    run.model_hash = model.config_hash
    run.pricing_version = model.version
    if damage == "profile":
        model.max_output_tokens += 1
    elif damage == "run_hash":
        run.model_hash = "f" * 64
    session = AsyncMock()
    session.get.return_value = None if damage == "missing_model" else model
    binding = AsyncMock(return_value=damage != "binding")
    monkeypatch.setattr(comparison_authority, "comparison_context_qualified", binding)
    trace = await research_stages.read_stage_trace(session, run)
    assert trace is not None and trace.status == "invalid" and trace.stages == ()
    session.scalars.assert_not_called()
    if damage == "binding":
        binding.assert_awaited_once_with(session, run)


@pytest.mark.asyncio
async def test_old_unstructured_trace_does_not_query_new_profile_columns():
    from nexus.api.research_stages import read_stage_trace

    run = SimpleNamespace(pricing_version="codex-sdk-chatgpt-v1")
    # The historical reader returned before any model/0113-column lookup.
    assert await read_stage_trace(None, run) is None
