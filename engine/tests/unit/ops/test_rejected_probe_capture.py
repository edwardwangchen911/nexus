"""A proven denied pause permits only later SEC observations, never an old operation."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.monitoring import durable_sec_host as host
from nexus.ops import monitor_disclosure_refresh as refresh
from nexus.ops import monitor_probe_idle as idle
from nexus.paper import host_probe_state as probe
from nexus.paper import sec_capture_close as historical
from nexus.paper import sec_capture_quiescence as retired
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

NOW = datetime(2026, 12, 18, 15, 5, tzinfo=UTC)


@pytest.fixture
def scope(monkeypatch, tmp_path):
    account, instrument, calendar, attempt = (uuid4() for _ in range(4))
    start = (NOW - timedelta(hours=1)).isoformat()
    state = probe.ResearchOnlyState(
        worker=f"agent-paper-loop-{attempt}:manual:test",
        stage="manual_requests",
        started=start,
        version="synthetic",
        operation_id=str(attempt),
        recorded_at=start,
        total=3,
        consecutive=1,
        elapsed_ms=8,
        stage_ms=5,
        reason=probe.DENY_REASON,
        pause_outcome="rejected",
        clean_stop="a" * 64,
        source_hold="b" * 64,
        sealed_history="c" * 64,
        notifications_allowed=False,
    )
    trace = []
    old, quiet = (
        SimpleNamespace(
            id=uuid4(),
            action=refresh.CLAIM,
            payload={
                "operation_id": str(uuid4()),
                "account_id": str(account),
            },
        )
        for _ in range(2)
    )
    rows = [old, quiet]

    async def pages(_):
        yield rows

    async def scalar(statement, *_):
        sql = str(statement)
        if "migration_head" in sql:
            return CURRENT_MIGRATION_HEAD
        if "pg_try_advisory_xact_lock" in sql:
            trace.append("audit")
            return True
        if "clock_timestamp()" in sql:
            return NOW
        assert "sec_discovery_checks" in sql
        trace.append("held")
        return False

    session = SimpleNamespace(
        info={},
        scalar=scalar,
        stream_scalars=AsyncMock(return_value=SimpleNamespace(partitions=pages, close=AsyncMock())),
    )
    monkeypatch.setattr(refresh, "_scope", AsyncMock(return_value=(NOW, (instrument,))))
    monkeypatch.setattr(
        probe, "lock_portfolio_account", AsyncMock(side_effect=lambda *_: trace.append("account"))
    )
    monkeypatch.setattr(probe, "latest_probe_state", AsyncMock(return_value=state))
    monkeypatch.setattr(
        probe,
        "verify_research_only_binding",
        AsyncMock(side_effect=lambda *_: trace.append("binding")),
    )
    monkeypatch.setattr(
        refresh,
        "lock_security",
        AsyncMock(side_effect=lambda *_args, **_kwargs: trace.append("security")),
    )
    monkeypatch.setattr(historical, "read_approved_capture_close", AsyncMock(return_value=old))
    monkeypatch.setattr(idle, "active_monitor_runs", AsyncMock(return_value=()))
    monkeypatch.setattr(
        retired, "quiesced_operations", AsyncMock(return_value={quiet.payload["operation_id"]})
    )
    monkeypatch.setattr(
        retired, "read_quiescence", AsyncMock(return_value=SimpleNamespace(occurred_at=NOW))
    )
    monkeypatch.setattr(host, "registered_rule", AsyncMock(return_value=object()))
    monkeypatch.setattr(
        host, "claim_refresh", AsyncMock(return_value={"operation_id": str(uuid4())})
    )

    async def claim(**changes):
        options = {
            "account_id": account,
            "calendar_id": calendar,
            "instrument_id": instrument,
            "scheduled": NOW,
            "repo_root": tmp_path,
            "contact": None,
            "restricted_worker": state.worker,
            "expected_probe": state,
            "first_restricted_bucket": NOW,
            **changes,
        }
        return await refresh._claim(session, None, **options)

    return SimpleNamespace(
        state=state,
        claim=claim,
        session=session,
        trace=trace,
        rows=rows,
        quiet=quiet,
        account=account,
        instrument=instrument,
        calendar=calendar,
    )


@pytest.mark.asyncio
async def test_only_a_future_sec_claim_rechecks_both_closures_in_lock_order(scope):
    assert await scope.claim() == host.claim_refresh.return_value
    assert scope.trace == ["account", "binding", "security", "audit", "held", "binding"]
    historical.read_approved_capture_close.assert_awaited_once_with(
        scope.session, scope.account, writing=True
    )
    retired.read_quiescence.assert_awaited_once_with(scope.session, scope.quiet)
    host.registered_rule.assert_awaited_once_with(scope.session, scope.account, scope.instrument)
    claim = host.claim_refresh.await_args.kwargs
    assert claim["scheduled"] == NOW and claim["managed_source"] is None
    assert claim["restricted_scope"] == (scope.state.worker, scope.calendar)
    assert claim["restricted_probe_total"] == scope.state.total
    assert claim["reviewed_closure"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "floor",
    [
        None,
        NOW + timedelta(minutes=5),
        NOW - timedelta(seconds=1),
        NOW - timedelta(hours=1),
        NOW.replace(tzinfo=None),
    ],
)
async def test_denial_does_not_authorize_the_same_bucket_or_an_unproven_floor(scope, floor):
    with pytest.raises(ValueError, match="MONITOR_REFRESH_BUCKET_UNAVAILABLE"):
        await scope.claim(first_restricted_bucket=floor)
    historical.read_approved_capture_close.assert_not_awaited()
    host.claim_refresh.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault",
    [
        "worker",
        "total",
        "unknown",
        "ordinary",
        "stale",
        "active",
        "approval",
        "unresolved",
        "late",
        "future",
        "bad_proof",
        "lock",
    ],
)
async def test_no_admission_on_unverified_probe_or_history(scope, fault):
    options = {}
    if fault == "worker":
        options["restricted_worker"] = "wrong"
    elif fault == "total":
        options["expected_probe"] = scope.state.model_copy(update={"total": 4})
    elif fault in {"unknown", "ordinary"}:
        change = (
            {"pause_outcome": "commit_unknown"}
            if fault == "unknown"
            else {"reason": "READ_PROBE_DEADLINE", "pause_outcome": None}
        )
        options["expected_probe"] = probe.latest_probe_state.return_value = scope.state.model_copy(
            update=change
        )
        options["first_restricted_bucket"] = None
    elif fault == "stale":
        probe.verify_research_only_binding.side_effect = [None, ValueError(probe.PAUSED)]
    elif fault == "active":
        idle.active_monitor_runs.return_value = (None,)
    elif fault == "approval":
        historical.read_approved_capture_close.return_value = None
    elif fault == "unresolved":
        retired.read_quiescence.return_value = None
    elif fault == "late":
        scope.rows.append(SimpleNamespace(action=refresh.RESULT, payload=scope.quiet.payload))
    elif fault == "future":
        retired.read_quiescence.return_value.occurred_at = NOW + timedelta(seconds=1)
    elif fault == "bad_proof":
        retired.read_quiescence.side_effect = ValueError("SEC_CAPTURE_CLOSE_BLOCKED")
    elif fault == "lock":
        scope.session.scalar = AsyncMock(side_effect=[CURRENT_MIGRATION_HEAD, False])
    with pytest.raises(ValueError):
        await scope.claim(**options)
    host.claim_refresh.assert_not_awaited()
    if fault in {"worker", "total", "unknown", "ordinary", "lock"}:
        historical.read_approved_capture_close.assert_not_awaited()


@pytest.mark.asyncio
async def test_no_rule_never_falls_back_to_a_legacy_plan(scope):
    host.registered_rule.return_value = None
    assert await scope.claim() is None
    host.claim_refresh.assert_not_awaited()
