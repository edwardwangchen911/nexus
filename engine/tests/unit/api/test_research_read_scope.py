"""One research GET shares exact originals, never authority or cross-request results."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents import paper_context
from nexus.api.routes import research
from nexus.api.schemas.agents import DailySecInputGap, ResearchRunEnvelope, ResearchRunResponse
from nexus.api.schemas.integrations import SuccessMetaResponse
from nexus.monitoring.daily_v2_context import DailyEventGap
from nexus.monitoring.durable_sec_daily import DurableSecPendingGap, PendingSecIssue
from nexus.research.sec_exhibit_storage import configured_exhibit_store
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, "error", "cancel"])
@pytest.mark.parametrize("include_gap", [False, True])
async def test_research_hydration_reads_one_version_and_rechecks_next_request(
    monkeypatch, failure, include_gap
):
    content = b"frozen original"
    digest = sha256(content).hexdigest()
    reads = []
    corrupt = False

    class Store:
        async def read_raw(self, key, *, uri):
            reads.append((key, uri))
            return b"changed original" if corrupt else content

    store = Store()
    session = AsyncSession(info={"sec_exhibit_store": store})

    async def bound_original(*_args, **_kwargs):
        raw = await configured_exhibit_store(session).read_raw(
            "raw/identity", uri="s3://bucket/raw/identity?versionId=original-version"
        )
        if sha256(raw).hexdigest() != digest:
            raise ValueError("ORIGINAL_HASH_MISMATCH")
        return True

    async def context(*args, **kwargs):
        await bound_original()
        if failure == "error":
            raise ValueError("CONTEXT_REJECTED")
        if failure == "cancel":
            raise asyncio.CancelledError
        return None

    monkeypatch.setattr(research, "load_frozen_evidence", bound_original)
    monkeypatch.setattr(research, "read_portfolio_context", context)
    monkeypatch.setattr(research, "_declares_current_trends", lambda _: True)
    monkeypatch.setattr(research, "_declares_monitoring", lambda _: False)
    monkeypatch.setattr(research, "_declares_disclosure_monitoring", lambda _: False)
    monkeypatch.setattr(research, "read_durable_sec_view", AsyncMock(return_value=None))
    monkeypatch.setattr(research, "read_stage_trace", AsyncMock(return_value=None))
    monkeypatch.setattr(research, "read_research_inputs", AsyncMock(return_value=None))
    saved_gap = object()
    gap_reader = AsyncMock(
        return_value=SimpleNamespace(pending_monitoring_v2_gap=saved_gap, pending_durable_sec=None)
    )
    sec_gap = object()
    monkeypatch.setattr(research, "read_frozen_daily_monitoring_context", gap_reader)
    monkeypatch.setattr(research, "_daily_sec_input_gap", lambda _: sec_gap)
    monkeypatch.setattr(
        research,
        "_response",
        lambda *args, **kwargs: SimpleNamespace(model_copy=lambda **updates: updates),
    )
    run = SimpleNamespace(
        data_snapshot_id=None,
        instrument_id=None,
        decision_time=None,
        pricing_version="codex-sdk-chatgpt-v11-bounded-stage-budget",
        status="prepared",
    )
    reader = SimpleNamespace(verified=bound_original, read_at=None)
    try:
        if failure:
            error = asyncio.CancelledError if failure == "cancel" else ValueError
            with pytest.raises(error):
                await research._hydrate_response(session, run, None, observation_reader=reader)
        else:
            response = await research._hydrate_response(
                session,
                run,
                None,
                observation_reader=reader,
                include_daily_monitoring_gap=include_gap,
                include_daily_sec_input_gap=include_gap,
            )
            assert response["update"]["daily_monitoring_gap"] is (
                saved_gap if include_gap else None
            )
            assert response["update"]["daily_sec_input_gap"] is (sec_gap if include_gap else None)
            assert gap_reader.await_count == int(include_gap)
        assert len(reads) == 1
        assert session.info["sec_exhibit_store"] is store
        assert "nexus_immutable_artifact_read_scope" not in session.info
        corrupt = True
        with pytest.raises(ValueError, match="ORIGINAL_HASH_MISMATCH"):
            await research._hydrate_response(session, run, None, observation_reader=reader)
        assert len(reads) == 2
        assert session.info["sec_exhibit_store"] is store
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_frozen_daily_gap_uses_exact_snapshot_and_original_decision_time():
    instrument = uuid4()
    at = datetime(2026, 12, 1, 15, 1, tzinfo=UTC)
    gap = DailyEventGap(
        observed_at=at,
        pending_count=3,
        reason="MONITOR_CONTENT_MISSING",
    )
    context = paper_context.AgentPaperResearchContext(
        cycle_id=uuid4(),
        instrument_id=instrument,
        decision_time=at,
        decision_quote=paper_context.AgentPaperDecisionQuote(
            bid="100", ask="101", observed_at=at, available_at=at, received_at=at
        ),
        prior_daily=paper_context.AgentPaperPriorDaily(session="2026-11-30", close="98"),
        paper_portfolio=paper_context.AgentPaperPortfolioContext(
            candidate_position_weight="0", cash_weight="1", projection_hash="a" * 64
        ),
        pending_monitoring_v2_gap=gap,
        pending_durable_sec_gap=DurableSecPendingGap(
            observed_at=at,
            pending_count=1,
            reason="DURABLE_SEC_PENDING_EVIDENCE_INVALID",
            issues=(
                PendingSecIssue(
                    event_id=uuid4(),
                    event_key="sec:0001045810:0001045810-26-000090",
                    reason="DURABLE_SEC_EVENT_EVIDENCE_UNAVAILABLE",
                ),
            ),
        ),
    )
    wire = {"agent_paper_context": context.model_dump(mode="json")}
    digest = sha256(
        json.dumps(wire["agent_paper_context"], sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    binding = {
        "source": paper_context.SOURCE,
        "provider_object_id": f"{context.cycle_id}:{instrument}",
        "available_at": "2026-12-01T15:01:00Z",
        "revision": digest,
        "content_hash": digest,
        "location": f"memory://sha256/{digest}",
    }
    run = SimpleNamespace(
        data_snapshot_id=uuid4(), instrument_id=instrument, decision_time=at, evidence_manifest=[]
    )
    snapshot = SimpleNamespace(
        source=paper_context.SNAPSHOT_SOURCE,
        schema_version=paper_context.SNAPSHOT_SCHEMA,
        provider_object_id=str(instrument),
        available_at=at,
        received_at=at,
        payload=wire,
        revision=sha256(json.dumps(wire, sort_keys=True).encode()).hexdigest(),
    )
    session = SimpleNamespace(get=AsyncMock(return_value=snapshot))
    read = paper_context.read_frozen_daily_monitoring_context
    assert await read(session, run) is None
    session.get.assert_not_awaited()
    run.evidence_manifest = [binding]
    frozen = await read(session, run)
    assert frozen == context
    assert frozen.pending_monitoring_v2_gap == gap
    result = research._daily_sec_input_gap(frozen)
    assert result is not None
    assert result.pending_count == 1 and result.reason == "DURABLE_SEC_PENDING_EVIDENCE_INVALID"
    assert result.issues[0].model_dump() == {
        "event_key": "sec:0001045810:0001045810-26-000090",
        "reason": "DURABLE_SEC_EVENT_EVIDENCE_UNAVAILABLE",
    }
    session.get.assert_awaited_once_with(paper_context.DataSnapshot, run.data_snapshot_id)
    run.instrument_id = uuid4()
    assert await read(session, run) is None
    run.instrument_id = instrument
    run.decision_time = at + timedelta(seconds=1)
    assert await read(session, run) is None
    run.decision_time = at
    wire["agent_paper_context"]["pending_monitoring_v2_gap"]["pending_count"] = 5
    assert await read(session, run) is None
    snapshot.revision = sha256(json.dumps(wire, sort_keys=True).encode()).hexdigest()
    assert await read(session, run) is None
    snapshot.payload = []
    assert await read(session, run) is None


def test_frozen_daily_gap_requires_the_new_readback_header() -> None:
    at = datetime(2026, 12, 1, 15, 1, tzinfo=UTC)
    gap = DailyEventGap(observed_at=at, pending_count=3, reason="MONITOR_CONTENT_MISSING")
    sec_gap = DailySecInputGap(
        observed_at=at, pending_count=2, reason="DURABLE_SEC_PENDING_CAPACITY", issues=()
    )
    payload = ResearchRunEnvelope(
        data=ResearchRunResponse.model_construct(
            daily_monitoring_gap=gap, daily_sec_input_gap=sec_gap
        ),
        meta=SuccessMetaResponse(request_id=str(uuid4()), as_of=at),
    )
    older = json.loads(research._research_wire(payload, "1").body)
    current = json.loads(
        research._research_wire(payload, "1", include_daily_monitoring_gap=True).body
    )
    assert "daily_monitoring_gap" not in older["data"]
    assert current["data"]["daily_monitoring_gap"] == gap.model_dump(mode="json")
    assert (
        "daily_sec_input_gap" not in older["data"] and "daily_sec_input_gap" not in current["data"]
    )
    sec = json.loads(research._research_wire(payload, "1", include_daily_sec_input_gap=True).body)
    assert sec["data"]["daily_sec_input_gap"] == sec_gap.model_dump(mode="json")


@pytest.mark.asyncio
@pytest.mark.parametrize("by_instrument", [False, True])
@pytest.mark.parametrize(
    ("daily", "bound", "requested"),
    [(None, "1", False), ("1", None, False), ("1", "0", False), ("1", "1", True)],
)
async def test_bound_sec_reviews_require_both_read_headers(
    monkeypatch, by_instrument, daily, bound, requested
):
    at = datetime(2026, 12, 1, 15, 1, tzinfo=UTC)
    run = SimpleNamespace(id=uuid4(), decision_time=at, actor_id="research-test")
    session = SimpleNamespace(get=AsyncMock(return_value=run), scalar=AsyncMock(return_value=run))
    hydrate = AsyncMock(return_value=ResearchRunResponse.model_construct(daily_sec_reviews=None))
    monkeypatch.setattr(research, "_latest_output", AsyncMock(return_value=None))
    monkeypatch.setattr(research, "_hydrate_response", hydrate)
    options = {
        "actor": research.VerifiedServiceActor("research-test", uuid4(), "test"),
        "session": session,
        "daily_sec_review_view": daily,
        "bound_daily_sec_review_view": bound,
    }
    if by_instrument:
        response = await research.get_instrument_research(uuid4(), at, **options)
    else:
        response = await research.get_research_run(run.id, **options)
    assert hydrate.await_args.kwargs["include_bound_daily_sec_reviews"] is requested
    assert ("daily_sec_reviews" in json.loads(response.body)["data"]) is (daily == "1")
