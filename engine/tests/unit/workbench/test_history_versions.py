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


def test_historical_proof_survives_utc_and_ny_rollover_between_requests_only():
    # Simulate both clocks advancing over UTC midnight, New York midnight
    # and the US daylight saving change without any new evidence.
    before = datetime(2026, 3, 7, 23, 59, tzinfo=UTC)
    after = datetime(2026, 3, 8, 8, tzinfo=UTC)
    old = Versions(b"a", before, 5, None, None)
    fresh = replace(old, clock=after, xid=7)
    assert fresh.unchanged(old, after)
    assert not fresh.unchanged(replace(old, next_read=after), after)
    assert not fresh.unchanged(replace(old, next_clock=after), after)
    assert not fresh.unchanged(replace(old, fingerprint=b"changed"), after)
    assert not fresh.unchanged(replace(old, xid=8), after)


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


@pytest.mark.parametrize("closed_status", ["unavailable", "failed"])
def test_prior_utc_budget_day_for_sealed_research_before_ny_midnight(closed_status):
    from types import SimpleNamespace
    from zoneinfo import ZoneInfo

    from nexus.workbench.activity_read import _previous_budget_day

    ny = ZoneInfo("America/New_York")
    decision = datetime(2026, 12, 14, 15, tzinfo=UTC)
    rollover = datetime(2026, 12, 15, tzinfo=UTC)
    cycle = SimpleNamespace(decision_time=decision, decision_session=decision.date())
    failed = SimpleNamespace(status="failed", settled_cost_usd=None)
    group = SimpleNamespace(research=[failed], synthesis=[])

    def eligible(now=rollover, status=closed_status):
        return _previous_budget_day(cycle, group, status, now, now.astimezone(ny).date())

    assert not eligible(rollover - timedelta(microseconds=1))
    assert eligible()
    assert eligible(rollover + timedelta(hours=4, minutes=59))
    assert not eligible(status="completed")
    assert not eligible(status="running")
    group.synthesis.append(object())
    assert not eligible()
    group.synthesis.clear()
    failed.status = "running"
    assert not eligible()
    failed.status = "failed"
    failed.settled_cost_usd = 0
    assert not eligible()
    failed.settled_cost_usd = None
    cycle.decision_session = rollover.date()
    assert not eligible()
    cycle.decision_session = decision.date()
    assert eligible(rollover + timedelta(hours=5))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("display", "route_without_member", "known", "evidence", "queried"),
    [
        (True, True, None, None, False),
        (True, False, None, None, False),
        (True, None, True, [], False),
        (True, None, False, [{}], False),
        (True, None, False, [], True),
        (False, None, True, [], True),
    ],
)
async def test_only_display_can_rule_out_empty_terminal_from_batch(
    monkeypatch, display, route_without_member, known, evidence, queried
):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from nexus.agents.research_stages import proof_rows
    from nexus.paper.history_seal import _empty_stopped_terminal

    session = AsyncMock()
    session.scalar.return_value = 1
    row = SimpleNamespace(terminal={"known": known, "evidence": evidence})
    monkeypatch.setattr(proof_rows, "display_owner", lambda s: s if display else None)
    monkeypatch.setattr(proof_rows, "member_rows", lambda s, r: row if known is not None else None)
    monkeypatch.setattr(proof_rows, "unstaged_route", lambda s, r: route_without_member)
    assert await _empty_stopped_terminal(session, cycle_id=uuid4(), run_id=uuid4()) is queried
    assert session.scalar.await_count == int(queried)
