"""Shared minute observations are research evidence only, including in a Paper run."""

import hashlib
import json
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from nexus.agents import paper_context as paper
from nexus.agents import research_only
from nexus.agents.database_tools import _paper_monitor_model_view
from nexus.agents.trailing_valuation import _decision_quote
from nexus.monitoring import independent_storage as independent
from nexus.monitoring.independent_context import (
    IndependentMonitorContext,
    content,
    require_independent_snapshot,
)
from nexus.monitoring.installation import consumed_baseline
from nexus.paper.manual_request import manual_request_hash
from nexus.persistence.models.agents import AgentDataSnapshotEvidenceRecord
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.research import ResearchEvidenceRef
from nexus.research.longbridge_observation import LongbridgeObservation
from unit.agents.test_independent_monitor_research import AT, context_payload
from unit.agents.test_paper_context import _context
from unit.agents.test_research_monitoring import condition, observation


def _minute(instrument, at):
    return LongbridgeObservation(
        snapshot_id=uuid4(),
        instrument_id=instrument,
        symbol="AAPL",
        cutoff=at - timedelta(minutes=1),
        received_at=at - timedelta(seconds=55),
        close=Decimal("123.45"),
        summary="日内上行",
        change=None,
        sha256="0" * 64,
    )


def _assert_research_wire(context, security):
    from nexus.agents.committee import load_portfolio_synthesis_prompt
    from nexus.agents.independent_monitor import PROMPT_VERSION
    from unit.agents.test_codex_sdk import _authority, _restore_view
    from unit.agents.test_full_input_capacity_v9 import committee

    request, evidence, prompts = _authority()
    prompts = dict(prompts)
    prompts["portfolio"] = load_portfolio_synthesis_prompt(
        security_research_scope=True,
        claim_review_scope=True,
        inference_review_scope=True,
        monitoring_scope=True,
        daily_pending_scope=True,
        disclosure_scope=True,
    )
    source = paper.SOURCE
    if isinstance(context, IndependentMonitorContext):
        source = independent.SOURCE
        prompts = {
            role: prompt.model_copy(update={"version": PROMPT_VERSION})
            for role, prompt in prompts.items()
        }
    evidence = (evidence[0].model_copy(update={"source": source}),)
    ref = evidence[0].model_dump(mode="json")
    security["items"][0].update(
        evidence_ref_id="ref",
        source=source,
        provider_object_id=ref["object_id"],
        available_at=ref["available_at"],
        content_hash=ref["content_hash"],
    )
    model = committee(prompts=prompts)
    payload, _ = model.build_stage_request(
        stage="research",
        request=request.model_copy(
            update={"instrument_id": context.instrument_id, "decision_time": context.decision_time}
        ),
        evidence_refs=evidence,
        frozen_inputs={"security_snapshot": security, "financial_facts": {"items": []}},
        previous=[],
        financial_table_candidate=True,
    )
    decoded = _restore_view(payload)["frozen_inputs"]["security_snapshot"]
    assert decoded["items"][0].pop("citation_index") == 0
    assert decoded == security
    assert model.usage.provider_calls == 0


def test_independent_legacy_hash_and_scope_are_preserved():
    legacy = IndependentMonitorContext.model_validate_json(json.dumps(context_payload()))
    assert hashlib.sha256(content(legacy)).hexdigest() == (
        "100bbf080f4110ed03b7716bab50d9fc6f4752bb92300da621ee287692dce289"
    )
    quote = observation(
        instrument_id=legacy.instrument_id, observed_at=AT, available_at=AT, received_at=AT
    ).model_dump(mode="json")
    value = legacy.model_dump(mode="json")
    minute = _minute(legacy.instrument_id, AT).model_dump(mode="json")
    for status, extra in (
        ("observed", {}),
        ("unknown", {"longbridge_observation": minute}),
        ("unknown", {"decision_quote": quote}),
        ("observed", {"longbridge_observation": minute | {"instrument_id": str(uuid4())}}),
        (
            "observed",
            {
                "longbridge_observation": minute
                | {"received_at": (AT + timedelta(seconds=1)).isoformat()}
            },
        ),
    ):
        with pytest.raises(ValueError):
            IndependentMonitorContext.model_validate_json(
                json.dumps(value | {"longbridge_observation_status": status} | extra)
            )


@pytest.mark.asyncio
async def test_paper_rechecks_frozen_observation_and_still_prices_only_from_schwab(monkeypatch):
    original = _context("a" * 64)
    at, instrument = original.decision_time, original.instrument_id
    minute = _minute(instrument, at)
    legacy = original.model_dump(mode="json")
    for invalid in (
        minute.model_copy(update={"instrument_id": uuid4()}),
        minute.model_copy(update={"cutoff": at + timedelta(seconds=1)}),
    ):
        with pytest.raises(ValueError):
            paper.AgentPaperResearchContext.model_validate(
                legacy | {"longbridge_observation": invalid}
            )
    payload = {
        "agent_paper_context": legacy | {"longbridge_observation": minute.model_dump(mode="json")}
    }
    snapshot = DataSnapshot(
        source=paper.SNAPSHOT_SOURCE,
        schema_version=paper.SNAPSHOT_SCHEMA,
        provider_object_id=str(instrument),
        available_at=at,
        received_at=at,
        payload=payload,
        revision=hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest(),
    )
    session = SimpleNamespace(
        get=AsyncMock(return_value=snapshot), scalar=AsyncMock(return_value=object())
    )
    verify = AsyncMock(side_effect=[None, ValueError("changed original")])
    monkeypatch.setattr(paper, "verify_observation", verify)
    read = paper.read_agent_paper_research_context
    kwargs = dict(snapshot_id=uuid4(), instrument_id=instrument, as_of=at)
    context, _ = await read(session, **kwargs)
    verify.assert_awaited_once_with(session, observation=minute, instrument_id=instrument, as_of=at)
    visible = _paper_monitor_model_view(context)
    assert visible["longbridge_observation"]["close"] == "123.45"
    assert visible["longbridge_observation"]["pricing_eligible"] is False
    assert visible["longbridge_observation"]["volume_signal_eligible"] is False
    assert visible["decision_quote"] == legacy["decision_quote"]
    _assert_research_wire(context, {"items": [{"agent_paper_context": visible}]})
    assert paper._price_review_view(context) == paper._price_review_view(original)
    # Neither the independent close nor a later correction can seed this price condition.
    assert consumed_baseline(condition(threshold="110"), context) == "false"
    assert await read(session, **kwargs) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(("version", "present"), [(3, True), (3, False), (6, False)])
async def test_independent_freeze_and_readback_use_only_bound_shared_original(
    monkeypatch, version, present
):
    legacy = IndependentMonitorContext.model_validate_json(json.dumps(context_payload()))
    instrument = legacy.instrument_id
    request = SimpleNamespace(
        id=legacy.request_id,
        account_id=legacy.account_id,
        candidate_batch_id=legacy.candidate_batch_id,
        contract_version=version,
        mode=independent.MODE,
        requested_at=AT,
        batch_hash=legacy.batch_hash,
        research_profile=None,
        request_hash=manual_request_hash(
            account_id=legacy.account_id,
            batch_id=legacy.candidate_batch_id,
            mode=independent.MODE,
            contract_version=version,
        ),
    )
    batch = SimpleNamespace(
        account_id=request.account_id,
        batch_hash=request.batch_hash,
        instrument_ids=legacy.candidate_ids,
    )
    original = AgentDataSnapshotEvidenceRecord(
        data_snapshot_id=legacy.source_snapshot_id,
        instrument_id=instrument,
        evidence_ref_id=UUID(int=20),
        authority_kind="research",
        source="fixture",
        provider_object_id="prior",
        revision="a" * 64,
        available_at=AT,
        location="fixture",
        content_hash="a" * 64,
    )
    payload = dict(
        purpose=research_only.PURPOSE,
        as_of=AT.isoformat(),
        instrument_id=str(instrument),
        evidence_ids=[str(original.evidence_ref_id)],
    )
    base = DataSnapshot(
        id=legacy.source_snapshot_id,
        source=research_only.SOURCE,
        schema_version=research_only.PURPOSE,
        provider_object_id=str(instrument),
        observed_at=AT,
        created_at=AT,
        payload=payload,
        revision=hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest(),
    )
    rows = [original]
    records = {base.id: base, request.id: request}

    def add(row):
        if isinstance(row, AgentDataSnapshotEvidenceRecord):
            rows.append(row)
        else:
            assert isinstance(row, DataSnapshot | ResearchEvidenceRef)
            row.id, row.created_at = uuid4(), AT
            records[row.id] = row

    session = SimpleNamespace(
        add=add,
        flush=AsyncMock(),
        scalars=AsyncMock(return_value=rows),
        get=AsyncMock(side_effect=lambda model, key: records[key]),
    )
    for name, value in (
        ("load_agent_paper_candidate_batch", batch),
        ("lock_security", None),
        ("freeze_disclosure_baseline", legacy.disclosure_monitoring),
        ("validate_disclosure_baseline", True),
        ("predecessors", legacy.predecessors),
    ):
        monkeypatch.setattr(independent, name, AsyncMock(return_value=value))
    monkeypatch.setattr("nexus.paper.single_sol_owner.binding_for", lambda _: legacy)
    minute = _minute(instrument, AT)
    latest = AsyncMock(return_value=minute if present else None)
    verify = AsyncMock(side_effect=[None, ValueError("missing original")])
    monkeypatch.setattr(independent, "latest_observation", latest)
    monkeypatch.setattr(independent, "verify_observation", verify)
    snapshot = await independent.freeze_independent_snapshot(session, request=request, base=base)
    frozen = require_independent_snapshot(snapshot)
    visible = snapshot.payload["independent_monitor_context"]
    assert "decision_quote" not in visible
    assert consumed_baseline(condition(), frozen) == "unknown"
    security = dict(
        status="ok",
        purpose=independent.PURPOSE,
        independent_monitor_context=visible,
        items=[dict(source=independent.SOURCE, evidence_ref_id="ref")],
    )
    assert _decision_quote(security) is None
    _assert_research_wire(frozen, security)
    if version == 3:
        latest.assert_awaited_once_with(session, instrument_id=instrument, as_of=AT)
        assert visible["longbridge_observation_status"] == ("observed" if present else "unknown")
    else:
        latest.assert_not_awaited()
        assert "longbridge_observation_status" not in visible
    assert frozen.longbridge_observation == (minute if present else None)
    latest.side_effect = AssertionError("Historical read must not query the latest observation")
    kwargs = dict(snapshot_id=snapshot.id, instrument_id=instrument, as_of=AT)
    read = independent.read_independent_context
    assert (await read(session, **kwargs))[0] == frozen
    if present:
        verify.assert_awaited_once_with(
            session, observation=minute, instrument_id=instrument, as_of=AT
        )
        assert await read(session, **kwargs) is None
    else:
        verify.assert_not_awaited()
