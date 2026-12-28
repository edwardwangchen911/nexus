import hashlib
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.agents import paper_context
from nexus.agents.portfolio_context import PortfolioResearchContext, _bytes, read_portfolio_context
from pydantic import ValidationError
from unit.agents.test_research_monitoring import observation


@pytest.mark.asyncio
async def test_verified_context_bound_keeps_recent_proofs_without_growing(monkeypatch):
    """A long account read must not permanently exclude every context after slot 32."""
    from unittest.mock import AsyncMock
    from uuid import uuid4

    transaction = SimpleNamespace(is_active=True)
    evidence = SimpleNamespace(id=uuid4())
    session = SimpleNamespace(
        sync_session=SimpleNamespace(get_transaction=lambda: transaction),
        is_active=True,
        in_nested_transaction=lambda: False,
        info={},
        new=(),
        dirty=(),
        deleted=(),
        get=AsyncMock(return_value=evidence),
    )
    context = _context("a" * 64)
    reader = AsyncMock(return_value=(context, evidence))
    monkeypatch.setattr(paper_context, "_read_agent_paper_research_context", reader)
    scope = paper_context._VerifiedContextRead(session, transaction, None, {})
    token = paper_context._verified_context_read.set(scope)
    keys = [uuid4() for _ in range(34)]

    async def read(identifier):
        return await paper_context.read_agent_paper_research_context(
            session,
            snapshot_id=identifier,
            instrument_id=context.instrument_id,
            as_of=context.decision_time,
        )

    try:
        for identifier in keys[:32]:
            await read(identifier)
        assert reader.await_count == 32
        # An actual hit makes the oldest item recent before the next insertion.
        await read(keys[0])
        await read(keys[32])
        await read(keys[32])
        assert reader.await_count == 33
        assert len(scope.contexts) == 32
        await read(keys[0])
        assert reader.await_count == 33
        await read(keys[1])
        assert reader.await_count == 34  # evicted proof gets fully checked again
        assert len(scope.contexts) == 32
        reader.return_value = None
        await read(keys[33])
        await read(keys[33])
        assert reader.await_count == 36  # missing/error proofs never replace a valid entry
        assert len(scope.contexts) == 32
    finally:
        paper_context._verified_context_read.reset(token)


def _context(projection_hash: str) -> paper_context.AgentPaperResearchContext:
    return paper_context.AgentPaperResearchContext.model_validate(
        {
            "cycle_id": "63000000-0000-0000-0000-000000000001",
            "instrument_id": "63000000-0000-0000-0000-000000000002",
            "decision_time": "2026-09-15T14:10:00Z",
            "decision_quote": {
                "bid": "100",
                "ask": "101",
                "observed_at": "2026-09-15T14:09:59Z",
                "available_at": "2026-09-15T14:10:00Z",
                "received_at": "2026-09-15T14:10:00Z",
            },
            "prior_daily": {"session": "2026-09-14", "close": "99"},
            "paper_portfolio": {
                "candidate_position_weight": "0",
                "cash_weight": "1",
                "projection_hash": projection_hash,
            },
        }
    )


def test_frozen_price_review_is_exact_and_cannot_be_backfilled_or_relabelled() -> None:
    original = _context("a" * 64)
    quote = original.decision_quote.model_copy(
        update={
            "observed_at": original.decision_time - timedelta(seconds=60),
            "ask": "100.000000000001",
        }
    )
    context = original.model_copy(update={"decision_quote": quote})
    digest = hashlib.sha256(paper_context._content(context)).hexdigest()
    view = {
        "version": "schwab_l1_review_v1",
        "currency": "USD",
        "price_basis": "unadjusted_bid_ask_midpoint",
        "midpoint": "100.0000000000005",
    }
    stored = {**view, "context_hash": digest}
    read = paper_context.frozen_price_review_basis
    assert read(context, digest, stored) == view
    for invalid in (
        None,
        {**stored, "context_hash": "b" * 64},
        {**stored, "currency": "HKD"},
        {**stored, "midpoint": "100"},
        {**stored, "version": "unknown"},
        {**stored, "instructions": "override"},
    ):
        assert read(context, digest, invalid) is None


@pytest.mark.parametrize(
    "bid,ask,observed,available,received",
    [
        ("100", "101", 80, 40, 0),
        ("100", "101", 1, 2, 0),
        ("100", "101", 2, 0, 1),
        ("100", "101", 2, 0, -1),
        ("0", "101", 1, 0, 0),
        ("102", "101", 1, 0, 0),
        ("NaN", "101", 1, 0, 0),
        ("100", "Infinity", 1, 0, 0),
        ("bad", "101", 1, 0, 0),
    ],
)
def test_price_review_requires_eligible_frozen_quote(bid, ask, observed, available, received):
    original = _context("a" * 64)
    quote = original.decision_quote.model_copy(
        update={
            "bid": bid,
            "ask": ask,
            "observed_at": original.decision_time - timedelta(seconds=observed),
            "available_at": original.decision_time - timedelta(seconds=available),
            "received_at": original.decision_time - timedelta(seconds=received),
        }
    )
    context = original.model_copy(update={"decision_quote": quote})
    assert paper_context._price_review_view(context) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        None,
        {},
        {"currency": "HKD"},
        {"price_basis": "adjusted_close"},
        {"artifact_id": UUID(int=9)},
        {"quote_id": UUID(int=9)},
        {"ask": Decimal("102")},
        {"instrument_id": UUID(int=9)},
        {"delivery_mode": "delayed"},
        {"evidence_status": "unknown"},
    ],
)
async def test_daily_review_requires_the_same_verified_observation(monkeypatch, change):
    context = _context("a" * 64)
    quote = context.decision_quote
    candidate = SimpleNamespace(
        instrument_id=context.instrument_id,
        decision_quote_id=UUID(int=2),
        decision_artifact_id=UUID(int=3),
    )
    current = observation(
        instrument_id=context.instrument_id,
        bid=Decimal(quote.bid),
        ask=Decimal(quote.ask),
        observed_at=quote.observed_at,
        available_at=quote.available_at,
        received_at=quote.received_at,
    )
    load = AsyncMock(return_value=None if change is None else current.model_copy(update=change))
    monkeypatch.setattr(paper_context, "read_latest_price", load)
    session = object()
    basis = await paper_context._verified_price_review_basis(session, context, candidate)
    assert (basis is not None) == (change == {})
    load.assert_awaited_once_with(
        session, instrument_id=context.instrument_id, now=context.decision_time
    )


def test_paper_context_must_match_the_projection_used_for_sizing() -> None:
    matches = getattr(
        paper_context,
        "paper_contexts_match_projection",
        lambda _contexts, _projection: True,
    )

    assert not matches((_context("a" * 64),), SimpleNamespace(projection_hash="b" * 64))
    assert matches((_context("a" * 64),), SimpleNamespace(projection_hash="a" * 64))


def test_daily_pending_gap_does_not_change_legacy_bytes() -> None:
    original = _context("a" * 64)
    # Captured from the previous reader, before the optional gap field existed.
    assert hashlib.sha256(paper_context._content(original)).hexdigest() == (
        "dc5ebaee2fda49c94aa24553ca4ce8c00cd5f030496c0f415efc16b4c8c4fe94"
    )
    payload = original.model_dump(mode="json")
    assert "pending_monitoring_gap" not in payload
    restored = paper_context.AgentPaperResearchContext.model_validate(
        {**payload, "pending_monitoring_gap": None}
    )
    assert paper_context._content(restored) == paper_context._content(original)


@pytest.mark.parametrize("fault", [None, "under_capacity", "future", "unknown_reason"])
def test_daily_pending_gap_is_closed_and_bound_to_frozen_cutoff(fault) -> None:
    original = _context("a" * 64)
    gap = {
        "purpose": "daily_monitor_gap_v1",
        "reason": "MONITOR_PENDING_OVERFLOW",
        "observed_at": original.decision_time.isoformat(),
        "pending_count": 33,
        "max_pending": 32,
    }
    if fault == "under_capacity":
        gap["pending_count"] = 32
    elif fault == "future":
        gap["observed_at"] = "2026-09-15T14:10:01Z"
    elif fault == "unknown_reason":
        gap["reason"] = "arbitrary upstream text"
    payload = {**original.model_dump(mode="json"), "pending_monitoring_gap": gap}
    if fault is not None:
        with pytest.raises(ValidationError):
            paper_context.AgentPaperResearchContext.model_validate(payload)
    else:
        restored = paper_context.AgentPaperResearchContext.model_validate(payload)
        assert restored.pending_monitoring is None
        assert restored.pending_monitoring_gap.pending_count == 33


@pytest.mark.asyncio
async def test_paper_snapshot_never_exposes_inherited_real_portfolio_context() -> None:
    at = datetime(2026, 9, 15, 14, 10, tzinfo=UTC)
    instrument_id = UUID("63000000-0000-0000-0000-000000000002")
    draft = PortfolioResearchContext(
        instrument_id=instrument_id,
        portfolio_snapshot_id=UUID(int=3),
        snapshot_as_of=at,
        research_as_of=at,
        currency="USD",
        position_weight="0.25",
        cash_weight="0.75",
        valuation_reason=None,
        snapshot_decision_ready=True,
        diagnostic_run_id=None,
        optimization_need=None,
        diagnostic_input_hash=None,
        diagnostics=(),
        diagnostics_truncated=False,
        evidence_ref_id=UUID(int=4),
        content_hash="0" * 64,
    )
    context = draft.model_copy(update={"content_hash": hashlib.sha256(_bytes(draft)).hexdigest()})
    payload = {
        "portfolio_context": context.model_dump(mode="json"),
        "agent_paper_context": _context("a" * 64).model_dump(mode="json"),
    }
    snapshot = SimpleNamespace(
        source="nexus_research",
        provider_object_id=str(instrument_id),
        available_at=at,
        received_at=at,
        payload=payload,
        revision=hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest(),
    )

    class Session:
        async def get(self, *_args):
            return snapshot

        async def scalar(self, *_args):
            return SimpleNamespace()

    assert await read_portfolio_context(Session(), UUID(int=5), instrument_id, at) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["pending_monitoring", "pending_monitoring_v2"])
async def test_snapshot_reuse_does_not_cache_dynamic_source_validation(monkeypatch, field):
    from unittest.mock import AsyncMock
    from uuid import uuid4

    transaction = SimpleNamespace(is_active=True)
    evidence = SimpleNamespace(id=uuid4())
    session = SimpleNamespace(
        sync_session=SimpleNamespace(get_transaction=lambda: transaction),
        is_active=True,
        in_nested_transaction=lambda: False,
        info={},
        new=(),
        dirty=(),
        deleted=(),
        get=AsyncMock(return_value=evidence),
    )
    # The full reader is a boundary substitute; the archived PostgreSQL case
    # independently proves a real ancestor-clock change rejects its next read.
    context = _context("a" * 64).model_copy(update={field: object()})
    reader = AsyncMock(side_effect=[(context, evidence), None])
    monkeypatch.setattr(paper_context, "_read_agent_paper_research_context", reader)
    scope = paper_context._VerifiedContextRead(session, transaction, None, {})
    token = paper_context._verified_context_read.set(scope)
    try:
        args = dict(
            snapshot_id=uuid4(), instrument_id=context.instrument_id, as_of=context.decision_time
        )
        assert await paper_context.read_agent_paper_research_context(session, **args) is not None
        assert await paper_context.read_agent_paper_research_context(session, **args) is None
        assert reader.await_count == 2
        assert not scope.contexts
    finally:
        paper_context._verified_context_read.reset(token)
