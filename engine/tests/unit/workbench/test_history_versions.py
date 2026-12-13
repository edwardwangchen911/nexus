from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from nexus.workbench.history_versions import Versions, _stamp


def test_read_and_database_time_boundaries_and_wrap():
    now = datetime(2026, 1, 2, tzinfo=UTC)
    tick = timedelta(microseconds=1)
    version = Versions(b"a", now, 5, now + tick, now + tick)
    assert version.unchanged(version, now)
    assert not version.unchanged(version, now + tick)
    assert not replace(version, clock=now + tick).unchanged(version, now)
    assert not replace(version, clock=now - tick).unchanged(version, now)
    assert not replace(version, xid=4).unchanged(version, now)
    assert not replace(version, xid=5 + 2**31).unchanged(version, now)
    assert not replace(version, fingerprint=b"b").unchanged(version, now)


def test_relation_names_are_not_sql():
    with pytest.raises(ValueError):
        _stamp('jobs" --')


@pytest.mark.asyncio
async def test_expiry_during_a_warm_projection_discards_only_reused_modes(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from nexus.workbench import activity_read as read

    now = datetime(2026, 1, 2, tzinfo=UTC)
    delta = SimpleNamespace(
        released={uuid4()},
        manual=set(),
        within_window=AsyncMock(return_value=False),
        remember=AsyncMock(),
    )
    account = SimpleNamespace(id=uuid4())
    paper = SimpleNamespace(account=AsyncMock(return_value=(account, None)))
    monkeypatch.setattr(read, "PaperReadService", lambda *_: paper)

    async def scope(session, paper, account_id, mode, at, decision, history):
        if mode == "research_and_paper":
            history.delta = delta
            history.initial = 1
            history.used.add(mode)
        return read.WorkbenchActivityScopeResponse(
            mode=mode,
            registration_date=at.date(),
            decision_session=None,
            today_registered=0,
            selection="none",
        )

    monkeypatch.setattr(read, "_scope", scope)
    value = await read._read_activity(object(), read_at=now, decision_session=None)
    assert value.read_status == "partial"
    assert [s.selection for s in value.scopes] == ["unavailable", "none", "none"]
    assert value.scopes[0].occupancy == "unverified"
    delta.within_window.assert_awaited_once()
    delta.remember.assert_not_awaited()


def test_row_budget_is_shared_before_aggregation():
    from nexus.workbench.history_versions import _versions_query

    query = _versions_query(["jobs", "job_leases", "audit_events"])
    assert query.count("LIMIT") == 1
    assert query.rindex("UNION ALL") < query.index("LIMIT") < query.index("GROUP BY")


@pytest.mark.asyncio
async def test_only_exact_positive_historical_context_bindings_can_skip_expansion(monkeypatch):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from nexus.workbench import research_summary as summary

    at = datetime(2026, 12, 11, 15, tzinfo=UTC)
    cycle = SimpleNamespace(id=uuid4(), candidate_hash="a" * 64, account_id=uuid4())
    run = SimpleNamespace(
        id=uuid4(), decision_time=at, data_snapshot_id=uuid4(), instrument_id=uuid4()
    )
    check = AsyncMock(return_value=(SimpleNamespace(cycle_id=cycle.id), object()))
    monkeypatch.setattr(summary, "read_agent_paper_research_context", check)
    history = SimpleNamespace(
        account=cycle.account_id,
        at=at,
        active=lambda _: True,
        within_window=AsyncMock(return_value=True),
        bindings=set(),
    )
    session = object()

    async def bound():
        return await summary._historical_context_matches(session, cycle, run, at, history)

    assert await bound() and await bound()
    assert check.await_count == 1 and len(history.bindings) == 1
    history.within_window.assert_awaited_once()
    history.within_window.return_value = False
    with pytest.raises(ValueError, match="HISTORY_WINDOW_CHANGED"):
        await bound()
    history.within_window.return_value = True
    check.return_value = None
    for owner, attr, v in (
        (cycle, "candidate_hash", "b" * 64),
        (cycle, "id", uuid4()),
        (cycle, "account_id", uuid4()),
        (run, "id", uuid4()),
        (run, "instrument_id", uuid4()),
        (run, "data_snapshot_id", uuid4()),
        (run, "decision_time", at.replace(hour=9)),
    ):
        original = getattr(owner, attr)
        setattr(owner, attr, v)
        assert not await bound()
        setattr(owner, attr, original)
    history.active = lambda _: False
    assert not await bound()
    assert len(history.bindings) == 1
