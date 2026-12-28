from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from nexus.monitoring import context as monitor_context
from nexus.monitoring.admission import _freeze_increment_snapshot
from nexus.research.current_identity_storage import SOURCE


@pytest.mark.asyncio
async def test_increment_defers_before_writing_with_prior_new_york_identity(monkeypatch):
    monkeypatch.setattr(monitor_context, "content", lambda _context: b"should not be frozen")
    session = SimpleNamespace(
        get=AsyncMock(return_value=SimpleNamespace(id=uuid4())),
        scalars=AsyncMock(
            return_value=(
                SimpleNamespace(source=SOURCE, available_at=datetime(2026, 12, 10, 1, tzinfo=UTC)),
            )
        ),
        add=Mock(side_effect=AssertionError("attempted to write the stale snapshot")),
        flush=AsyncMock(),
    )
    decision = datetime(2026, 12, 10, 14, 30, tzinfo=UTC)
    context = SimpleNamespace(
        purpose="monitor_increment_v2",
        candidate=SimpleNamespace(research_snapshot_id=uuid4()),
        instrument_id=uuid4(),
        decision_time=decision,
        trigger_checks=(SimpleNamespace(trigger_id=uuid4()),),
    )
    with pytest.raises(ValueError, match="^MONITOR_CURRENT_INPUTS_UNAVAILABLE$"):
        await _freeze_increment_snapshot(session, context)
    session.add.assert_not_called()
    session.flush.assert_not_awaited()


@pytest.mark.asyncio
async def test_increment_rejects_older_bound_trend_without_selecting_a_replacement(monkeypatch):
    from nexus.paper import agent_cycle_authority
    from nexus.research import current_price_trends_storage as storage
    from nexus.research.current_price_trends import SOURCE as TREND_SOURCE

    decision = datetime(2026, 12, 28, 15, tzinfo=UTC)
    ref = uuid4()
    read = AsyncMock(
        return_value={ref: SimpleNamespace(last_observed_on=decision.date().replace(day=18))}
    )
    monkeypatch.setattr(storage, "read_current_price_trends", read)
    monkeypatch.setattr(
        agent_cycle_authority,
        "last_completed_session",
        AsyncMock(return_value=decision.date().replace(day=24)),
    )
    session = SimpleNamespace(
        get=AsyncMock(return_value=SimpleNamespace(id=uuid4())),
        scalars=AsyncMock(
            return_value=(SimpleNamespace(source=TREND_SOURCE, evidence_ref_id=ref),)
        ),
        add=Mock(side_effect=AssertionError("stale increment")),
    )
    context = SimpleNamespace(
        purpose="monitor_increment_v2",
        candidate=SimpleNamespace(research_snapshot_id=uuid4()),
        instrument_id=uuid4(),
        decision_time=decision,
    )
    with pytest.raises(ValueError, match="^MONITOR_CURRENT_INPUTS_UNAVAILABLE$"):
        await _freeze_increment_snapshot(session, context)
    read.assert_awaited_once_with(
        session, instrument_id=context.instrument_id, as_of=decision, evidence_ids=(ref,)
    )
    session.add.assert_not_called()
