import asyncio
import gc
import json
import os
import selectors
import signal
import subprocess
import sys
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest
from nexus.ops import agent_paper_loop as loop
from nexus.paper.agent_market import AgentPaperMarketScope
from nexus.persistence.models.paper import PAPER_SCHWAB_EXECUTION_SOURCE_POLICY_ID
from nexus.providers.http import HttpPolicyError
from sqlalchemy.exc import SQLAlchemyError

NOW = datetime(2026, 9, 14, 14, 0, tzinfo=UTC)
SLOT = datetime(2026, 9, 14, 14, 0, tzinfo=UTC)
PREVIOUS_SLOT = datetime(2026, 9, 14, 13, 55, tzinfo=UTC)
AFTER_CLOSE = datetime(2026, 9, 14, 20, 1, tzinfo=UTC)
LAST_SLOT = datetime(2026, 9, 14, 19, 55, tzinfo=UTC)
A = loop.AgentPaperLoopAction
CALENDAR_AUTHORITY_ID = UUID(int=9)
TEST_CANDIDATE = loop.CandidateInstrumentIdentity(
    instrument_id=UUID(int=20),
    symbol="AAPL",
    asset_type="common_stock",
    exchange="XNAS",
    currency="USD",
)


@pytest.mark.parametrize(
    "code", ["CODEX_CAPACITY_POOL_WIRE_EXCEEDED", "CODEX_CAPACITY_POOL_INPUT_EXCEEDED"]
)
def test_formal_capacity_rejection_is_closed_without_repeating_worker(
    monkeypatch, tmp_path, codex_model_ready, code
):
    calls = []

    async def formal(*args, **kwargs):
        return True

    async def reject(*args, **kwargs):
        calls.append("worker")
        raise ValueError(code)

    async def close(*args, **kwargs):
        calls.append("close")
        assert kwargs["code"] == code
        assert kwargs["cycle_id"] == UUID(int=31)
        assert kwargs["job_id"] == UUID(int=41)

    monkeypatch.setattr(loop, "resolve_formal_host_cycle_profile", formal)
    monkeypatch.setattr(loop, "run_cycle_job_once", reject)
    monkeypatch.setattr(loop, "close_capacity_rejected_cycle_once", close, raising=False)
    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            env_file=explicit_service_config(tmp_path),
            action=A.RUN_RESEARCH_JOB,
            snapshot=snapshot(
                cycle_id=UUID(int=31),
                cycle_status="researching",
                research_job_id=UUID(int=41),
                research_job_status="queued",
            ),
        )
    )
    assert result is None
    assert calls == ["worker", "close"]


@pytest.fixture(autouse=True)
def isolated_loop_candidates(monkeypatch):
    async def candidates(*args, **kwargs):
        return (TEST_CANDIDATE,)

    monkeypatch.setattr(loop, "_load_loop_candidates", candidates)

    async def evaluation_candidate(*args, **kwargs):
        return TEST_CANDIDATE

    monkeypatch.setattr(loop, "load_agent_version_candidate", evaluation_candidate)

    # These planner/executor unit cases replace database boundaries; actual
    # frozen formal profile and Job binding are exercised in PostgreSQL tests.
    async def legacy_profile(*args, **kwargs):
        return False

    async def trigger_profile(*args, **kwargs):
        return None

    monkeypatch.setattr(loop, "resolve_formal_host_cycle_profile", legacy_profile)
    monkeypatch.setattr(loop, "require_formal_host_trigger_profile", trigger_profile)


@pytest.mark.parametrize(
    "slot", [datetime(2026, 7, 6, 14, tzinfo=UTC), datetime(2026, 12, 1, 15, tzinfo=UTC)]
)
def test_normal_loop_only_triggers_ten_new_york_slot(slot: datetime) -> None:
    state = loop.AgentPaperLoopSnapshot(
        now=slot,
        calendar_authority_id=CALENDAR_AUTHORITY_ID,
        decision_window_start_at=slot - timedelta(hours=3),
        decision_window_end_at=slot + timedelta(hours=6),
        next_decision_window_start_at=slot + timedelta(hours=21),
    )
    assert loop.choose_loop_action(state) == A.TRIGGER
    assert (
        loop.choose_loop_action(replace(state, now=slot - timedelta(seconds=1)))
        == A.WAIT_FOR_SESSION
    )
    assert (
        loop.choose_loop_action(replace(state, now=slot + timedelta(minutes=5)))
        == A.WAIT_FOR_SESSION
    )
    assert (
        loop.choose_loop_action(replace(state, cycle_slot_at=slot, cycle_status="completed"))
        == A.WAIT_FOR_SLOT
    )


def test_opening_preparation_is_once_per_session_and_never_triggers_early() -> None:
    slot = datetime(2026, 9, 23, 14, tzinfo=UTC)
    market_open = slot - timedelta(minutes=30)
    state = loop.AgentPaperLoopSnapshot(
        now=market_open,
        calendar_authority_id=CALENDAR_AUTHORITY_ID,
        market_open_at=market_open,
        decision_window_start_at=market_open - timedelta(hours=2, minutes=30),
        decision_window_end_at=slot + timedelta(hours=6),
        next_decision_window_start_at=slot + timedelta(hours=21),
    )
    assert (
        loop.choose_loop_action(replace(state, now=market_open - timedelta(seconds=1)))
        == A.WAIT_FOR_SESSION
    )
    assert (
        loop._normal_wait_until(
            replace(state, now=market_open - timedelta(seconds=1)), A.WAIT_FOR_SESSION
        )
        == market_open
    )
    assert loop.choose_loop_action(state) == A.PREPARE_INPUTS
    assert loop.choose_loop_action(state, prepared_market_open_at=market_open) == A.WAIT_FOR_SESSION
    assert loop._normal_wait_until(state, A.WAIT_FOR_SESSION) == slot
    assert (
        loop.choose_loop_action(replace(state, now=slot), prepared_market_open_at=market_open)
        == A.TRIGGER
    )


@pytest.mark.parametrize(
    ("session_day", "next_session_day", "cycle_status"),
    [
        (24, 25, "unavailable"),
        (25, 28, "completed"),
    ],
)
def test_after_formal_slot_waits_for_next_bound_preparation(
    session_day: int, next_session_day: int, cycle_status: str
) -> None:
    next_market_open = datetime(2026, 9, next_session_day, 13, 30, tzinfo=UTC)
    state = loop.AgentPaperLoopSnapshot(
        now=datetime(2026, 9, session_day, 20, 1, tzinfo=UTC),
        calendar_authority_id=CALENDAR_AUTHORITY_ID,
        market_open_at=datetime(2026, 9, session_day, 13, 30, tzinfo=UTC),
        decision_window_start_at=datetime(2026, 9, session_day, 11, tzinfo=UTC),
        decision_window_end_at=datetime(2026, 9, session_day, 20, tzinfo=UTC),
        next_decision_window_start_at=datetime(2026, 9, next_session_day, 11, tzinfo=UTC),
        next_market_open_at=next_market_open,
        cycle_status=cycle_status,
    )

    action = loop.choose_loop_action(state)
    assert action == A.WAIT_FOR_SESSION
    assert loop._normal_wait_until(state, action) == state.next_decision_window_start_at


def test_weekend_wait_prepares_monday_open_without_early_trigger() -> None:
    friday_slot = datetime(2026, 9, 25, 14, tzinfo=UTC)
    monday_open = datetime(2026, 9, 28, 13, 30, tzinfo=UTC)
    monday_slot = datetime(2026, 9, 28, 14, tzinfo=UTC)
    state = loop.AgentPaperLoopSnapshot(
        now=monday_open,
        calendar_authority_id=CALENDAR_AUTHORITY_ID,
        market_open_at=monday_open,
        decision_window_start_at=datetime(2026, 9, 28, 11, tzinfo=UTC),
        decision_window_end_at=datetime(2026, 9, 28, 20, tzinfo=UTC),
        next_decision_window_start_at=datetime(2026, 9, 29, 11, tzinfo=UTC),
        cycle_slot_at=friday_slot,
        cycle_status="completed",
    )

    start = state.decision_window_start_at
    assert start is not None
    before = replace(state, now=start - timedelta(days=1))
    assert loop.choose_loop_action(before) == A.WAIT_FOR_SESSION
    assert loop._normal_wait_until(before, A.WAIT_FOR_SESSION) == start
    early = replace(state, now=start)
    assert loop.choose_loop_action(early) == A.PREPARE_INPUTS
    assert loop.choose_loop_action(early, prepared_market_open_at=start) == A.WAIT_FOR_SESSION
    assert loop._normal_wait_until(early, A.WAIT_FOR_SESSION) == monday_open
    assert loop.choose_loop_action(state, prepared_market_open_at=start) == A.PREPARE_INPUTS
    assert loop.choose_loop_action(state) == A.PREPARE_INPUTS
    assert loop.choose_loop_action(state, prepared_market_open_at=monday_open) == A.WAIT_FOR_SESSION
    assert loop._normal_wait_until(state, A.WAIT_FOR_SESSION) == monday_slot
    assert (
        loop.choose_loop_action(
            replace(state, now=monday_slot), prepared_market_open_at=monday_open
        )
        == A.TRIGGER
    )


def test_preparation_does_not_override_active_cycle_or_performance() -> None:
    market_open = datetime(2026, 9, 23, 13, 30, tzinfo=UTC)
    state = snapshot(now=market_open, market_open_at=market_open)
    assert (
        loop.choose_loop_action(replace(state, performance_due_at=market_open))
        == A.PUBLISH_PERFORMANCE
    )
    assert (
        loop.choose_loop_action(
            replace(state, cycle_status="researching", research_job_status="queued")
        )
        == A.RUN_RESEARCH_JOB
    )


def test_multi_candidate_jobs_select_next_pending_without_early_completion() -> None:
    first, second = UUID(int=101), UUID(int=102)
    event = SimpleNamespace(fact_ids={"research_run_ids": [str(first), str(second)]})
    jobs = [
        SimpleNamespace(id=UUID(int=202), payload={"run_id": str(second)}, status="queued"),
        SimpleNamespace(id=UUID(int=201), payload={"run_id": str(first)}, status="succeeded"),
    ]
    assert loop.resolve_cycle_research_job(events=(event,), jobs=jobs) == (UUID(int=202), "queued")
    jobs[1].status = "running"
    assert loop.resolve_cycle_research_job(events=(event,), jobs=jobs) == (UUID(int=201), "running")
    assert loop.resolve_cycle_research_job(events=(event,), jobs=jobs[:1]) is None


@pytest.mark.parametrize("failure", [False, True])
def test_multi_candidate_executor_prepares_exact_scope_before_trigger(monkeypatch, failure) -> None:
    second = TEST_CANDIDATE.model_copy(update={"instrument_id": UUID(int=21), "symbol": "MSFT"})
    calls = []

    async def load(*_args, **kwargs):
        assert kwargs["batch_id"] == UUID(int=30)
        calls.append("batch")
        return (TEST_CANDIDATE, second)

    async def daily(*_args, candidate, **kwargs):
        calls.append(f"daily:{candidate.symbol}")
        return "unavailable" if failure and candidate == second else "ready"

    async def macro(*_args, candidate, **kwargs):
        calls.append(f"macro:{candidate.symbol}")
        return "ready"

    async def trends(*_args, candidate, **kwargs):
        calls.append(f"trends:{candidate.symbol}")
        return "ready"

    async def trigger(_settings, request, **kwargs):
        assert request.candidate_batch_id == UUID(int=30)
        calls.append("trigger")

    monkeypatch.setattr(
        loop,
        "load_agent_paper_service_environment",
        lambda *a, **k: {
            **enabled_environment(),
            "ALPACA_API_KEY_ID": "key",
            "ALPACA_API_SECRET_KEY": "secret",
        },
    )
    monkeypatch.setattr(loop, "_load_loop_candidates", load)
    monkeypatch.setattr(loop, "prepare_prior_daily_once", daily)
    monkeypatch.setattr(loop, "prepare_macro_once", macro)
    monkeypatch.setattr(loop, "prepare_current_trends_once", trends)
    monkeypatch.setattr(loop, "trigger_once", trigger)
    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=Path("/unused"),
            action=A.TRIGGER,
            snapshot=snapshot(),
        )
    )
    if failure:
        assert result == A.STOP_PREREQUISITE_UNAVAILABLE
        assert calls == ["batch", "daily:AAPL", "daily:MSFT"]
    else:
        assert result is None
        assert calls == [
            "batch",
            "daily:AAPL",
            "daily:MSFT",
            "macro:AAPL",
            "macro:MSFT",
            "trends:AAPL",
            "trends:MSFT",
            "trigger",
        ]


@pytest.mark.parametrize("identity_status", ["prepared", "unavailable", "preopen", "woke_at_open"])
def test_opening_preparation_binds_every_candidate_without_trigger(
    monkeypatch, identity_status
) -> None:
    from nexus.ops import provider_worker_local

    preopen = identity_status in {"preopen", "woke_at_open"}
    second = TEST_CANDIDATE.model_copy(update={"instrument_id": UUID(int=21), "symbol": "MSFT"})
    calls = []

    async def load(*_args, **_kwargs):
        calls.append("batch")
        return (TEST_CANDIDATE, second)

    async def prices(_root, *, instruments, batch_id, market_open, **_kwargs):
        assert instruments == (TEST_CANDIDATE.instrument_id, second.instrument_id)
        assert batch_id == UUID(int=30)
        assert market_open == state.market_open_at
        calls.append("prices")
        if identity_status == "unavailable":
            raise provider_worker_local.LocalProviderWorkerConfigurationError("NO_GATEWAY")

    monkeypatch.setattr(provider_worker_local, "prepare_opening_prices", prices)

    async def daily(*_args, candidate, **_kwargs):
        calls.append(f"daily:{candidate.symbol}")
        return "prepared"

    async def macro(*_args, candidate, **_kwargs):
        assert _kwargs["preopen"] is preopen
        calls.append(f"macro:{candidate.symbol}")
        return "prepared"

    async def trends(*_args, candidate, **_kwargs):
        assert _kwargs["preopen"] is preopen
        calls.append(f"trends:{candidate.symbol}")
        return "prepared"

    async def identities(_settings, *, account_id, batch_id, **_kwargs):
        assert account_id == UUID(int=1)
        assert batch_id == UUID(int=30)
        calls.append("identity-batch")
        return identity_status

    async def forbidden(*_args, **_kwargs):
        pytest.fail("opening preparation must not create a cycle")

    monkeypatch.setattr(
        loop,
        "load_agent_paper_service_environment",
        lambda *a, **k: {
            **enabled_environment(),
            "ALPACA_API_KEY_ID": "key",
            "ALPACA_API_SECRET_KEY": "secret",
        },
    )
    monkeypatch.setattr(loop, "_load_loop_candidates", load)
    monkeypatch.setattr(loop, "prepare_prior_daily_once", daily)
    monkeypatch.setattr(loop, "prepare_macro_once", macro)
    monkeypatch.setattr(loop, "prepare_agent_paper_identity_once", identities, raising=False)
    monkeypatch.setattr(loop, "prepare_current_trends_once", trends)
    monkeypatch.setattr(loop, "trigger_once", forbidden)
    market_open = datetime(2026, 9, 23, 13, 30, tzinfo=UTC)
    now = market_open - timedelta(hours=2) if preopen else market_open
    state = snapshot(now=now, market_open_at=market_open)
    monkeypatch.setattr(
        loop,
        "_utc_now",
        lambda: market_open if identity_status == "woke_at_open" and len(calls) > 1 else now,
    )
    assert (
        asyncio.run(
            loop.execute_agent_paper_loop_action(
                loop.EngineSettings(),
                account_id=UUID(int=1),
                repo_root=Path("/unused"),
                action=A.PREPARE_INPUTS,
                snapshot=state,
                managed_attempt=UUID(int=100),
            )
        )
        is None
    )
    if identity_status == "woke_at_open":
        assert calls == ["batch", "daily:AAPL"]
        return
    if preopen:
        assert calls == [
            "batch",
            "daily:AAPL",
            "daily:MSFT",
            "macro:AAPL",
            "trends:AAPL",
            "trends:MSFT",
        ]
        return
    assert calls == [
        "batch",
        "daily:AAPL",
        "daily:MSFT",
        "identity-batch",
        "macro:AAPL",
        "macro:MSFT",
        "trends:AAPL",
        "trends:MSFT",
        "prices",
    ]


@pytest.mark.parametrize("failure_phase", ["prior_daily", "macro", "current_trends"])
def test_opening_preparation_reports_safe_failure_phase(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], failure_phase: str
) -> None:
    async def load(*_args, **_kwargs):
        return (TEST_CANDIDATE,)

    async def prepare(*_args, **_kwargs):
        return "ready"

    async def fail(*_args, **_kwargs):
        raise RuntimeError("private-provider-detail")

    monkeypatch.setattr(
        loop,
        "load_agent_paper_service_environment",
        lambda *a, **k: {
            **enabled_environment(),
            "ALPACA_API_KEY_ID": "key",
            "ALPACA_API_SECRET_KEY": "secret",
        },
    )
    monkeypatch.setattr(loop, "_load_loop_candidates", load)
    for phase, method in (
        ("prior_daily", "prepare_prior_daily_once"),
        ("macro", "prepare_macro_once"),
        ("current_trends", "prepare_current_trends_once"),
    ):
        monkeypatch.setattr(loop, method, fail if phase == failure_phase else prepare)
    market_open = datetime(2026, 9, 23, 13, 30, tzinfo=UTC)
    with pytest.raises(RuntimeError, match="private-provider-detail") as caught:
        asyncio.run(
            loop.execute_agent_paper_loop_action(
                loop.EngineSettings(),
                account_id=UUID(int=1),
                repo_root=Path("/unused"),
                action=A.PREPARE_INPUTS,
                snapshot=snapshot(now=market_open, market_open_at=market_open),
            )
        )
    loop._emit_agent_paper_unknown_failure(
        "execute", market_open, action=A.PREPARE_INPUTS, error=caught.value
    )
    diagnostic = capsys.readouterr().err
    events = [json.loads(line) for line in diagnostic.splitlines()]
    failures = [event for event in events if event["event"] == "agent_paper_loop_failure"]
    assert len(failures) == 1
    assert failures[0]["failure_phase"] == failure_phase
    assert "private-provider-detail" not in diagnostic


@pytest.mark.parametrize("intent_id", [None, UUID(int=17)], ids=["ordinary", "formal-intent"])
def test_foreground_prepares_once_then_waits_for_formal_slot(monkeypatch, tmp_path, intent_id):
    from nexus.paper import formal_intraday_intent

    market_open = datetime(2026, 9, 23, 13, 30, tzinfo=UTC)
    slot = market_open + timedelta(minutes=30)
    base = loop.AgentPaperLoopSnapshot(
        now=market_open,
        calendar_authority_id=CALENDAR_AUTHORITY_ID,
        market_open_at=market_open,
        decision_window_start_at=market_open - timedelta(hours=2, minutes=30),
        decision_window_end_at=slot + timedelta(hours=6),
        next_decision_window_start_at=slot + timedelta(hours=21),
    )
    elapsed = 0.0
    actions = []

    checked_intents = []

    async def consume(_settings, *, intent_id):
        assert not checked_intents, "the original daily slot must run before another intent check"
        checked_intents.append(intent_id)

    monkeypatch.setattr(formal_intraday_intent, "consume_intent", consume)

    async def inspect():
        now = market_open + timedelta(seconds=elapsed)
        # The pending intent is eligible for inspection again at the daily slot.
        return replace(
            base,
            now=now,
            formal_intent_id=intent_id if not checked_intents or now >= slot else None,
        )

    async def execute(action, state):
        actions.append(action)
        if action == A.ADMIT_FORMAL_INTENT:
            account = UUID(int=1)
            await loop.execute_agent_paper_loop_action(
                loop.EngineSettings(agent_paper_account_id=account),
                account_id=account,
                repo_root=tmp_path,
                action=action,
                snapshot=state,
            )
        if action == A.TRIGGER:
            assert state.now >= slot and state.formal_intent_id == intent_id
            if intent_id is not None:
                account = UUID(int=1)
                with pytest.raises(RuntimeError, match="AGENT_PAPER_LOOP_RESULT_UNKNOWN"):
                    await loop.execute_agent_paper_loop_action(
                        loop.EngineSettings(agent_paper_account_id=account),
                        account_id=account,
                        repo_root=tmp_path,
                        action=A.ADMIT_FORMAL_INTENT,
                        snapshot=state,
                    )
            return A.STOP_REQUESTED
        return None

    async def sleep(seconds):
        nonlocal elapsed
        elapsed += seconds

    async def heartbeat(_seen_at):
        return None

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=heartbeat,
            clock=lambda: market_open + timedelta(seconds=elapsed),
            monotonic=lambda: elapsed,
        )
    )
    assert result == A.STOP_REQUESTED
    if intent_id is None:
        assert actions == [A.PREPARE_INPUTS, A.TRIGGER]
        assert not checked_intents
    else:
        assert actions == [A.PREPARE_INPUTS, A.ADMIT_FORMAL_INTENT, A.TRIGGER]
        assert checked_intents == [intent_id]
    assert elapsed >= 30 * 60


def test_missing_protected_batch_stops_before_any_preparation(monkeypatch) -> None:
    monkeypatch.setattr(
        loop,
        "load_agent_paper_service_environment",
        lambda *a, **k: {
            "ALPACA_API_KEY_ID": "key",
            "ALPACA_API_SECRET_KEY": "secret",
        },
    )

    async def forbidden(*_args, **_kwargs):
        raise AssertionError("no source preparation without a batch")

    monkeypatch.setattr(loop, "_load_loop_candidates", forbidden)
    monkeypatch.setattr(loop, "prepare_prior_daily_once", forbidden)
    with pytest.raises(ValueError, match="CANDIDATE_BATCH_REQUIRED"):
        asyncio.run(
            loop.execute_agent_paper_loop_action(
                loop.EngineSettings(),
                account_id=UUID(int=1),
                repo_root=Path("/unused"),
                action=A.TRIGGER,
                snapshot=snapshot(),
            )
        )


async def noop_heartbeat(_seen_at: datetime) -> None:
    return None


@pytest.mark.parametrize("close_hour", [20, 17], ids=["friday-close", "friday-half-day"])
def test_daily_wait_wakes_at_frozen_close_before_monday_without_busy_loop(close_hour):
    start = datetime(2026, 9, 18, 14, 5, tzinfo=UTC)
    close = start.replace(hour=close_hour, minute=0)
    elapsed = 0.0
    inspected = []
    published = []
    sleeps = []

    async def inspect():
        now = start + timedelta(seconds=elapsed)
        inspected.append(now)
        assert len(inspected) <= 3, "no repeated inspection between calendar wakeups"
        return loop.AgentPaperLoopSnapshot(
            now=now,
            enabled=not published,
            calendar_authority_id=CALENDAR_AUTHORITY_ID,
            decision_window_start_at=start.replace(hour=11, minute=0),
            decision_window_end_at=close,
            next_decision_window_start_at=datetime(2026, 9, 21, 11, tzinfo=UTC),
            performance_due_at=close if now >= close else None,
        )

    async def execute(action, state):
        assert action == A.PUBLISH_PERFORMANCE
        assert state.now == close, (
            "performance and its existing summary publication must not wait until Monday"
        )
        published.append(state.performance_due_at)

    async def sleep(seconds):
        nonlocal elapsed
        assert 0 < seconds <= 15
        assert start + timedelta(seconds=elapsed + seconds) <= close
        sleeps.append(seconds)
        elapsed += seconds

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=noop_heartbeat,
            monotonic=lambda: elapsed,
            clock=lambda: start + timedelta(seconds=elapsed),
        )
    )
    assert result == A.STOP_DISABLED
    assert published == [close]
    assert inspected == [start, close, close]
    assert sum(sleeps) == (close - start).total_seconds()


@pytest.mark.parametrize("kind", ["daily", "trends"])
@pytest.mark.parametrize("ready", [False, True])
@pytest.mark.parametrize("broken_link", [False, True])
def test_aapl_legacy_attempt_fences_provider_but_reuses_qualified_facts(
    monkeypatch, tmp_path, kind, ready, broken_link
):
    prior = date(2026, 9, 11)
    legacy = tmp_path / ".secrets" / "nexus-agent-paper" / kind / prior.isoformat()
    legacy.parent.mkdir(parents=True)
    if broken_link:
        legacy.symlink_to(legacy.parent / "missing")
    else:
        legacy.mkdir()

    async def inspect(*_args, **_kwargs):
        return SimpleNamespace(
            instrument_id=TEST_CANDIDATE.instrument_id,
            prior_session=prior,
            start_session=prior - timedelta(days=366),
            authority_ready=ready,
            evidence_ready=ready,
            snapshot_ready=ready,
        )

    def forbidden(*_args, **_kwargs):
        raise AssertionError("legacy AAPL attempt must not repeat provider work")

    monkeypatch.setattr(
        loop,
        "_inspect_prior_daily_scope" if kind == "daily" else "_inspect_current_trends_scope",
        inspect,
    )
    monkeypatch.setattr(loop, "collection_window", forbidden)
    monkeypatch.setattr(loop, "collect_prices", forbidden)
    prepare = loop.prepare_prior_daily_once if kind == "daily" else loop.prepare_current_trends_once
    result = asyncio.run(
        prepare(
            SimpleNamespace(),
            candidate=TEST_CANDIDATE,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )
    assert result == ("ready" if ready else "unavailable")
    assert not (legacy.parent / f"{prior}-{TEST_CANDIDATE.instrument_id}").exists()


def test_host_startup_without_batch_can_inspect_legacy_and_evaluation(monkeypatch, tmp_path):
    output = tmp_path / ".secrets" / "nexus-agent-paper"
    output.mkdir(parents=True, mode=0o700)
    environment = service_ready_environment()
    environment.pop("NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID")
    result = loop.agent_paper_service_startup_preflight(environment, repo_root=tmp_path)
    assert result["status"] == "ready"
    assert result["blocking_codes"] == []
    assert result["normal_cycle_status"] == "blocked"
    assert result["normal_cycle_blocking_codes"] == ["CANDIDATE_BATCH_REQUIRED"]


@pytest.mark.parametrize("kind", ["daily", "trends"])
def test_other_candidate_does_not_inherit_aapl_legacy_attempt(monkeypatch, tmp_path, kind):
    prior = date(2026, 9, 11)
    legacy = tmp_path / ".secrets" / "nexus-agent-paper" / kind / prior.isoformat()
    legacy.mkdir(parents=True)
    candidate = TEST_CANDIDATE.model_copy(update={"symbol": "MSFT", "instrument_id": UUID(int=21)})

    async def inspect(*_args, **_kwargs):
        return SimpleNamespace(
            instrument_id=candidate.instrument_id,
            prior_session=prior,
            start_session=prior - timedelta(days=366),
            authority_ready=False,
            evidence_ready=False,
            snapshot_ready=False,
        )

    def window(instrument_id, *_args, **_kwargs):
        assert instrument_id == candidate.instrument_id
        raise RuntimeError("reached-explicit-candidate-preparation")

    monkeypatch.setattr(
        loop,
        "_inspect_prior_daily_scope" if kind == "daily" else "_inspect_current_trends_scope",
        inspect,
    )
    monkeypatch.setattr(loop, "collection_window", window)
    prepare = loop.prepare_prior_daily_once if kind == "daily" else loop.prepare_current_trends_once
    with pytest.raises(RuntimeError, match="reached-explicit-candidate-preparation"):
        asyncio.run(
            prepare(
                SimpleNamespace(),
                candidate=candidate,
                account_id=UUID(int=1),
                repo_root=tmp_path,
                now=NOW,
                expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
            )
        )
    assert not (legacy.parent / f"{prior}-{candidate.instrument_id}").exists()


def test_agent_paper_lock_is_shared_across_spawned_worktrees(tmp_path: Path) -> None:
    runtime_root = tmp_path / "shared-runtime"
    side_effect_path = tmp_path / "loser-side-effects"
    result_path = tmp_path / "loser-result"
    child = """
from pathlib import Path
import sys
from nexus.ops.agent_paper_loop import acquire_agent_paper_lock
print("READY", flush=True)
assert sys.stdin.readline() == "PROBE\\n"
try:
    with acquire_agent_paper_lock(runtime_root=Path(sys.argv[1])):
        Path(sys.argv[2]).write_text("heartbeat\\ninspection\\nprovider\\nmodel\\n")
        Path(sys.argv[3]).write_text("LOCK_ACQUIRED")
except Exception as error:
    Path(sys.argv[3]).write_text(str(error))
"""

    with subprocess.Popen(
        (
            sys.executable,
            "-c",
            child,
            str(runtime_root),
            str(side_effect_path),
            str(result_path),
        ),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as contender:
        try:
            # Import/startup time is not part of the lock contention contract.
            with selectors.DefaultSelector() as ready:
                ready.register(contender.stdout, selectors.EVENT_READ)
                assert ready.select(timeout=30), "lock contender did not become ready"
                assert contender.stdout.readline() == "READY\n"
            with loop.acquire_agent_paper_lock(runtime_root=runtime_root):
                try:
                    contender.communicate(input="PROBE\n", timeout=5)
                    assert contender.returncode == 0
                    assert (
                        result_path.read_text(encoding="utf-8")
                        == "AGENT_PAPER_LOOP_ALREADY_RUNNING"
                    )
                    assert not side_effect_path.exists()
                finally:
                    # Never release the owner lock while a late contender remains alive.
                    if contender.poll() is None:
                        contender.kill()
                        contender.communicate()
        finally:
            if contender.poll() is None:
                contender.kill()
                contender.communicate()


@pytest.fixture
def codex_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker", lambda: None)


@pytest.fixture
def codex_model_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    async def ready() -> None:
        return None

    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker_async", ready)


def snapshot(**changes: object) -> loop.AgentPaperLoopSnapshot:
    current = changes.get("now", NOW)
    assert isinstance(current, datetime)
    local_session = current.astimezone(loop.ZoneInfo("America/New_York")).date()
    start = datetime.combine(local_session, datetime.min.time(), tzinfo=UTC) + timedelta(hours=11)
    end = start + timedelta(hours=9)
    return replace(
        loop.AgentPaperLoopSnapshot(
            now=NOW,
            calendar_authority_id=CALENDAR_AUTHORITY_ID,
            decision_window_start_at=start,
            decision_window_end_at=end,
            next_decision_window_start_at=start + timedelta(days=1),
        ),
        **changes,
    )


@pytest.mark.parametrize(
    ("now", "window_start", "window_end", "next_start", "expected"),
    [
        (
            datetime(2026, 7, 6, 10, 59, tzinfo=UTC),
            datetime(2026, 7, 6, 11, tzinfo=UTC),
            datetime(2026, 7, 6, 20, tzinfo=UTC),
            datetime(2026, 7, 7, 11, tzinfo=UTC),
            A.WAIT_FOR_SESSION,
        ),
        (
            datetime(2026, 11, 27, 15, 0, tzinfo=UTC),
            datetime(2026, 11, 27, 12, tzinfo=UTC),
            datetime(2026, 11, 27, 18, tzinfo=UTC),
            datetime(2026, 11, 30, 12, tzinfo=UTC),
            A.TRIGGER,
        ),
        (
            datetime(2026, 11, 27, 18, 1, tzinfo=UTC),
            datetime(2026, 11, 27, 12, tzinfo=UTC),
            datetime(2026, 11, 27, 18, tzinfo=UTC),
            datetime(2026, 11, 30, 12, tzinfo=UTC),
            A.WAIT_FOR_SESSION,
        ),
        (
            datetime(2026, 11, 28, 15, tzinfo=UTC),
            datetime(2026, 11, 30, 12, tzinfo=UTC),
            datetime(2026, 11, 30, 21, tzinfo=UTC),
            datetime(2026, 12, 1, 12, tzinfo=UTC),
            A.WAIT_FOR_SESSION,
        ),
        (
            datetime(2026, 12, 1, 11, 59, tzinfo=UTC),
            datetime(2026, 12, 1, 12, tzinfo=UTC),
            datetime(2026, 12, 1, 21, tzinfo=UTC),
            datetime(2026, 12, 2, 12, tzinfo=UTC),
            A.WAIT_FOR_SESSION,
        ),
    ],
)
def test_policy_uses_bound_calendar_windows_across_sessions(
    now: datetime,
    window_start: datetime,
    window_end: datetime,
    next_start: datetime,
    expected: loop.AgentPaperLoopAction,
) -> None:
    state = loop.AgentPaperLoopSnapshot(
        now=now,
        calendar_authority_id=UUID(int=9),
        decision_window_start_at=window_start,
        decision_window_end_at=window_end,
        next_decision_window_start_at=next_start,
    )

    assert loop.choose_loop_action(state) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["overdue", "short", "supervised", "failure", "shutdown", "cancel"]
)
async def test_idle_heartbeat_does_not_postpone_or_trigger_pending_work(case):
    elapsed = 0.0
    shutdown = False
    beats = []
    checks = []
    monitors = []
    sleeps = []
    states = iter(
        (
            loop.AgentPaperLoopSnapshot(
                now=NOW - timedelta(minutes=2),
                calendar_authority_id=UUID(int=9),
                decision_window_start_at=NOW,
                decision_window_end_at=NOW + timedelta(hours=6),
                next_decision_window_start_at=NOW + timedelta(days=1),
            ),
            loop.AgentPaperLoopSnapshot(now=NOW, enabled=False),
        )
    )

    async def inspect():
        return next(states)

    async def execute(*_):
        raise AssertionError("waiting must not execute a product action")

    async def sleep(seconds):
        nonlocal elapsed
        sleeps.append(seconds)
        elapsed += seconds

    async def heartbeat(seen_at):
        nonlocal elapsed, shutdown
        beats.append((seen_at - NOW).total_seconds())
        if elapsed == 45:
            if case == "failure":
                raise TimeoutError
            if case == "cancel":
                raise asyncio.CancelledError
            shutdown = case == "shutdown"
        elapsed += 8

    async def pending():
        nonlocal elapsed
        checks.append(elapsed)
        if len(checks) == 1:
            elapsed += 2 if case in {"short", "supervised"} else 14
            return False
        return True

    run = loop.run_foreground_loop(
        inspect=inspect,
        execute=execute,
        sleep=sleep,
        heartbeat=heartbeat,
        wake_for_pending_work=pending,
        supervised=case == "supervised",
        kick_monitor=lambda seen_at: monitors.append((seen_at - NOW).total_seconds()),
        shutdown_requested=lambda: shutdown,
        clock=lambda: NOW + timedelta(seconds=elapsed),
        monotonic=lambda: elapsed,
    )
    if case == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await run
    else:
        result = await run
        if case == "failure":
            assert result == A.STOP_RESULT_UNKNOWN
        elif case == "shutdown":
            assert result == A.STOP_REQUESTED
        else:
            assert result == A.STOP_DISABLED
    if case == "overdue":
        # The second business wake stays at t=60, despite a slow heartbeat and
        # probe. The heartbeat at t=45 cannot start another probe or monitor.
        assert beats == [0, 23, 45, 60]
        assert sleeps == [15, 7]
        assert checks == [31, 68]
        assert monitors == [0, 23, 60]
    elif case == "supervised":
        assert beats == [0, 8, 23, 33, 48]
        assert monitors == [0, 23, 48]
        assert checks == [31, 56]
        assert sleeps == [7, 7]
    elif case == "short":
        assert beats == monitors == [0, 23, 48]
        assert checks == [31, 56]
        assert sleeps == [15, 15]
    else:
        assert beats == [0, 23, 45]
        assert monitors == [0, 23]
        assert checks == [31]
        assert sleeps == [15]


def test_foreground_loop_waits_for_session_without_product_side_effects() -> None:
    start = datetime(2026, 7, 6, 14, tzinfo=UTC)
    states = iter(
        (
            loop.AgentPaperLoopSnapshot(
                now=start - timedelta(seconds=31),
                calendar_authority_id=UUID(int=9),
                decision_window_start_at=start,
                decision_window_end_at=datetime(2026, 7, 6, 20, tzinfo=UTC),
                next_decision_window_start_at=datetime(2026, 7, 7, 11, tzinfo=UTC),
            ),
            loop.AgentPaperLoopSnapshot(now=start, enabled=False),
        )
    )
    sleeps: list[float] = []
    heartbeats: list[datetime] = []
    elapsed = 0.0

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return next(states)

    async def execute(_action, _state) -> None:
        raise AssertionError("session waiting must not run provider, model, or trigger actions")

    async def sleep(seconds: float) -> None:
        nonlocal elapsed
        sleeps.append(seconds)
        elapsed += seconds

    async def heartbeat(seen_at: datetime) -> None:
        heartbeats.append(seen_at)

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=heartbeat,
            clock=lambda: start,
            monotonic=lambda: elapsed,
        )
    )

    assert result == A.STOP_DISABLED
    assert sleeps == [15.0, 15.0, 1.0]
    assert len(heartbeats) == 4


@pytest.mark.parametrize(
    ("failure", "expected_kind"),
    (
        (TimeoutError("private-timeout-canary"), "timeout"),
        (SQLAlchemyError("private-database-canary"), "database"),
        (RuntimeError("private-unexpected-canary"), "unexpected_exception"),
    ),
)
def test_foreground_loop_logs_safe_heartbeat_failure_kind(
    capsys: pytest.CaptureFixture[str],
    failure: Exception,
    expected_kind: str,
) -> None:
    async def inspect() -> loop.AgentPaperLoopSnapshot:
        raise AssertionError("inspection must not run after the initial heartbeat fails")

    async def execute(*_args) -> None:
        raise AssertionError("execution must not run after the initial heartbeat fails")

    async def heartbeat(_seen_at: datetime) -> None:
        raise failure

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=asyncio.sleep,
            heartbeat=heartbeat,
            clock=lambda: NOW,
        )
    )

    assert result is A.STOP_RESULT_UNKNOWN
    captured = capsys.readouterr()
    assert captured.out == ""
    assert json.loads(captured.err) == {
        "error_code": "AGENT_PAPER_LOOP_RESULT_UNKNOWN",
        "event": "agent_paper_loop_failure",
        "failure_kind": expected_kind,
        "failure_stage": "heartbeat",
        "occurred_at": NOW.isoformat(),
    }
    assert "private-" not in captured.err


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "phase",
    [
        "database_transaction",
        "database_connection",
        "account_lock",
        "hold_validation",
        "heartbeat_write",
        "database_cleanup",
    ],
)
async def test_foreground_loop_preserves_heartbeat_phase_across_timeout(monkeypatch, capsys, phase):
    from unittest.mock import AsyncMock, MagicMock, Mock

    from nexus.paper import host_probe_state, manual_unknown_hold

    async def timeout(*_args, **_kwargs):
        await asyncio.Event().wait()

    settings = loop.EngineSettings(database_url="postgresql+asyncpg://localhost/offline")
    worker = f"agent-paper-loop-{UUID(int=1)}"
    account = UUID(int=2)
    hold = host_probe_state.ManualUnknownResearchHold(
        worker=worker,
        started=NOW.isoformat(),
        version=loop.AGENT_PAPER_LOOP_PROCESS_VERSION,
        consecutive=1,
        total=1,
        stage="manual_unknown",
        stage_ms=0,
        elapsed_ms=0,
        reason="MANUAL_RESEARCH_CLOSED_UNKNOWN",
        operation_id=str(UUID(int=1)),
        recorded_at=NOW.isoformat(),
        clean_stop="a" * 64,
        source_hold="b" * 64,
        sealed_history="c" * 64,
        notifications_allowed=False,
        request_id=str(UUID(int=3)),
        proof_hash="d" * 64,
    )
    engine = SimpleNamespace(dispose=AsyncMock())
    transaction = MagicMock()
    session = transaction.__aenter__.return_value
    session.connection = AsyncMock()
    session.execute = AsyncMock()
    latest = AsyncMock(return_value=hold)
    audit = AsyncMock()
    write = AsyncMock()
    {
        "database_transaction": transaction.__aenter__,
        "database_connection": session.connection,
        "account_lock": session.execute,
        "hold_validation": audit,
        "heartbeat_write": write,
        "database_cleanup": engine.dispose,
    }[phase].side_effect = timeout
    monkeypatch.setattr(loop, "create_async_engine", Mock(return_value=engine))
    monkeypatch.setattr(
        loop, "async_sessionmaker", lambda *a, **kw: SimpleNamespace(begin=lambda: transaction)
    )
    monkeypatch.setattr(host_probe_state, "latest_probe_state", latest)
    monkeypatch.setattr(manual_unknown_hold, "require_manual_hold_audit", audit)
    monkeypatch.setattr(loop, "upsert_worker_heartbeat", write)

    async def heartbeat(seen_at):
        async with asyncio.timeout_at(asyncio.get_running_loop().time()):
            await loop.heartbeat_agent_paper_loop(
                settings,
                worker_id=worker,
                account_id=account,
                started_at=NOW,
                seen_at=seen_at,
                expected_hold=hold,
            )

    result = await loop.run_foreground_loop(
        inspect=AsyncMock(side_effect=AssertionError("no inspection")),
        execute=AsyncMock(side_effect=AssertionError("no dispatch")),
        sleep=asyncio.sleep,
        heartbeat=heartbeat,
        clock=lambda: NOW,
    )
    assert result is A.STOP_RESULT_UNKNOWN
    report = json.loads(capsys.readouterr().err)
    assert report["failure_kind"] == "timeout"
    assert report["heartbeat_phase"] == phase
    assert report["heartbeat_phase_elapsed_ms"] >= 0
    assert session.connection.await_count == int(phase != "database_transaction")
    assert session.execute.await_count == int(
        phase not in {"database_transaction", "database_connection"}
    )
    assert audit.await_count == int(
        phase not in {"account_lock", "database_transaction", "database_connection"}
    )
    assert write.await_count == int(phase in {"heartbeat_write", "database_cleanup"})
    engine.dispose.assert_awaited_once()


@pytest.mark.parametrize(
    ("failure", "expected_kind"),
    (
        (TimeoutError("private-inspection-canary"), "timeout"),
        (SQLAlchemyError("private-inspection-canary"), "database"),
        (RuntimeError("private-inspection-canary"), "unexpected_exception"),
    ),
)
def test_foreground_loop_logs_safe_inspection_failure_stage(
    capsys: pytest.CaptureFixture[str],
    failure: Exception,
    expected_kind: str,
) -> None:
    async def inspect() -> loop.AgentPaperLoopSnapshot:
        raise failure

    async def execute(*_args) -> None:
        raise AssertionError("execution must not run after inspection fails")

    with pytest.raises(type(failure), match="private-inspection-canary"):
        asyncio.run(
            loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=asyncio.sleep,
                heartbeat=noop_heartbeat,
                clock=lambda: NOW,
            )
        )

    captured = capsys.readouterr()
    assert captured.out == ""
    assert json.loads(captured.err)["failure_stage"] == "inspect"
    assert json.loads(captured.err)["failure_kind"] == expected_kind
    assert json.loads(captured.err)["inspection_site"] == "snapshot"
    assert "private-inspection-canary" not in captured.err


def test_foreground_loop_logs_safe_planner_failure_stage(
    capsys: pytest.CaptureFixture[str],
) -> None:
    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return snapshot(cycle_status="researching", research_job_status="running")

    async def execute(*_args) -> None:
        raise AssertionError("execution must not run for an unknown planner result")

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=asyncio.sleep,
            heartbeat=noop_heartbeat,
            clock=lambda: NOW,
        )
    )

    assert result is A.STOP_RESULT_UNKNOWN
    captured = capsys.readouterr()
    assert captured.out == ""
    assert json.loads(captured.err)["failure_stage"] == "planner"


def test_foreground_loop_logs_safe_execution_failure_stage(
    capsys: pytest.CaptureFixture[str],
) -> None:
    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return snapshot()

    async def execute(*_args) -> None:
        raise RuntimeError("private-execution-canary")

    with pytest.raises(RuntimeError, match="private-execution-canary"):
        asyncio.run(
            loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=asyncio.sleep,
                heartbeat=noop_heartbeat,
                clock=lambda: NOW,
            )
        )

    captured = capsys.readouterr()
    assert captured.out == ""
    assert json.loads(captured.err)["failure_stage"] == "execute"
    assert "private-execution-canary" not in captured.err


def test_foreground_loop_session_wait_uses_elapsed_time_after_slow_heartbeats() -> None:
    start = datetime(2026, 7, 6, 14, tzinfo=UTC)
    states = iter(
        (
            loop.AgentPaperLoopSnapshot(
                now=start - timedelta(seconds=31),
                calendar_authority_id=UUID(int=9),
                decision_window_start_at=start,
                decision_window_end_at=datetime(2026, 7, 6, 20, tzinfo=UTC),
                next_decision_window_start_at=datetime(2026, 7, 7, 11, tzinfo=UTC),
            ),
            loop.AgentPaperLoopSnapshot(now=start, enabled=False),
        )
    )
    elapsed = 0.0
    sleeps: list[float] = []
    business_actions: list[loop.AgentPaperLoopAction] = []
    inspections_at: list[float] = []

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        inspections_at.append(elapsed)
        return next(states)

    async def execute(
        action: loop.AgentPaperLoopAction, _state: loop.AgentPaperLoopSnapshot
    ) -> None:
        business_actions.append(action)

    async def sleep(seconds: float) -> None:
        nonlocal elapsed
        sleeps.append(seconds)
        elapsed += seconds

    async def heartbeat(_seen_at: datetime) -> None:
        nonlocal elapsed
        elapsed += 10

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=heartbeat,
            clock=lambda: start,
            monotonic=lambda: elapsed,
        )
    )

    assert result == A.STOP_DISABLED
    inspection_delay = inspections_at[1] - inspections_at[0]
    assert inspection_delay <= 31.0 + 10.0
    assert inspection_delay == 41.0
    assert sleeps == [15.0, 6.0]
    assert business_actions == []


@pytest.mark.parametrize(
    ("changes", "expected"),
    # fmt: off -- a compact policy matrix is easier to audit than repeated test bodies.
    [
        ({"enabled": False, "cycle_status": "researching"}, A.STOP_DISABLED),
        (
            {
                "now": NOW - timedelta(minutes=2),
                "cycle_status": "completed",
                "cycle_slot_at": PREVIOUS_SLOT,
            },
            A.WAIT_FOR_SESSION,
        ),
        ({"cycle_status": "completed", "cycle_slot_at": PREVIOUS_SLOT}, A.TRIGGER),
        (
            {
                "cycle_status": "completed",
                "cycle_slot_at": PREVIOUS_SLOT,
                "performance_due_at": datetime(2026, 9, 11, 20, 0, tzinfo=UTC),
            },
            A.PUBLISH_PERFORMANCE,
        ),
        ({"cycle_status": "unavailable", "cycle_slot_at": SLOT}, A.WAIT_FOR_SLOT),
        ({"cycle_status": "failed", "cycle_slot_at": SLOT}, A.WAIT_FOR_SLOT),
        (
            {
                "now": NOW + timedelta(minutes=5),
                "cycle_status": "unavailable",
                "cycle_slot_at": SLOT,
            },
            A.WAIT_FOR_SESSION,
        ),
        (
            {
                "now": NOW + timedelta(minutes=5),
                "cycle_status": "failed",
                "cycle_slot_at": SLOT,
            },
            A.WAIT_FOR_SESSION,
        ),
        (
            {
                "now": NOW + timedelta(days=1),
                "cycle_status": "unavailable",
                "cycle_slot_at": LAST_SLOT,
            },
            A.TRIGGER,
        ),
        ({"cycle_status": "researching", "research_job_status": "queued"}, A.RUN_RESEARCH_JOB),
        ({"cycle_status": "researching", "research_job_status": "succeeded"}, A.RESUME),
        ({"cycle_status": "researching", "research_job_status": "failed"}, A.RESUME),
        ({"cycle_status": "researching", "research_job_status": "dead_letter"}, A.RESUME),
        ({"cycle_status": "researching", "research_job_status": "skipped"}, A.RESUME),
        ({"cycle_status": "researching", "research_job_status": "running"}, A.STOP_RESULT_UNKNOWN),
        ({"cycle_status": "researching"}, A.STOP_RESULT_UNKNOWN),
        ({"cycle_status": "decision_recorded"}, A.RESUME),
        ({"cycle_status": "risk_evaluated"}, A.RESUME),
        ({"cycle_status": "partially_filled"}, A.STOP_RESULT_UNKNOWN),
        (
            {"cycle_status": "partially_filled", "has_open_order": True},
            A.STOP_ORDER_UNAVAILABLE,
        ),
        (
            {
                "cycle_status": "partially_filled",
                "has_open_order": True,
                "additional_market_windows_allowed": True,
                "market_window_end_at": NOW,
            },
            A.COLLECT_WINDOW,
        ),
        (
            {
                "cycle_status": "partially_filled",
                "has_open_order": True,
                "additional_market_windows_allowed": True,
                "market_window_ready": True,
            },
            A.ADVANCE_ORDER,
        ),
        ({"cycle_status": "awaiting_market", "has_open_order": True}, A.STOP_RESULT_UNKNOWN),
        (
            {
                "cycle_status": "awaiting_market",
                "has_open_order": True,
                "market_window_end_at": NOW + timedelta(seconds=30),
            },
            A.WAIT_FOR_MARKET,
        ),
        (
            {
                "cycle_status": "awaiting_market",
                "has_open_order": True,
                "market_window_end_at": NOW,
            },
            A.COLLECT_WINDOW,
        ),
        (
            {
                "cycle_status": "awaiting_market",
                "has_open_order": True,
                "market_window_ready": True,
            },
            A.ADVANCE_ORDER,
        ),
        (
            {"now": AFTER_CLOSE, "cycle_status": "completed", "cycle_slot_at": LAST_SLOT},
            A.WAIT_FOR_SESSION,
        ),
        (
            {
                "now": AFTER_CLOSE,
                "cycle_status": "completed",
                "cycle_slot_at": LAST_SLOT,
                "performance_due_at": datetime(2026, 9, 16, 20, 0, tzinfo=UTC),
            },
            A.PUBLISH_PERFORMANCE,
        ),
        (
            {
                "now": AFTER_CLOSE,
                "cycle_status": "awaiting_market",
                "has_open_order": True,
                "market_window_ready": True,
            },
            A.ADVANCE_ORDER,
        ),
    ],
    # fmt: on
)
def test_policy_is_slot_based_restart_safe_and_fail_closed(
    changes: dict[str, object], expected: loop.AgentPaperLoopAction
) -> None:
    assert loop.choose_loop_action(snapshot(**changes)) == expected


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        (
            {
                "now": SLOT - timedelta(seconds=30),
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "evaluation_waiting",
            },
            A.WAIT_FOR_EVALUATION,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "evaluation_complete",
            },
            A.FINALIZE_EVALUATION,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "evaluation_performance_due",
                "performance_due_at": SLOT - timedelta(days=1),
                "action_account_id": UUID(int=103),
            },
            A.PUBLISH_EVALUATION_PERFORMANCE,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "evaluation_pending",
            },
            A.ADVANCE_EVALUATION,
        ),
        (
            {
                "now": SLOT + timedelta(seconds=61),
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "evaluation_pending",
            },
            A.CLOSE_INCOMPLETE_EVALUATION,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "researching",
                "research_job_status": "queued",
                "research_job_id": UUID(int=102),
            },
            A.RUN_EVALUATION_RESEARCH_JOB,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "researching",
                "research_job_status": "running",
                "research_job_id": UUID(int=102),
                "research_job_lease_expires_at": SLOT + timedelta(seconds=30),
            },
            A.WAIT_FOR_EVALUATION_JOB,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "researching",
                "research_job_status": "running_expired",
                "research_job_id": UUID(int=102),
                "research_job_lease_expires_at": SLOT - timedelta(seconds=1),
            },
            A.RUN_EVALUATION_RESEARCH_JOB,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "completed",
            },
            A.RESUME_EVALUATION,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "partially_filled",
                "has_open_order": True,
            },
            A.STOP_ORDER_UNAVAILABLE,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "partially_filled",
                "has_open_order": True,
                "additional_market_windows_allowed": True,
                "market_window_end_at": SLOT,
            },
            A.COLLECT_WINDOW,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "partially_filled",
                "has_open_order": True,
                "additional_market_windows_allowed": True,
                "market_window_ready": True,
                "action_account_id": UUID(int=103),
            },
            A.ADVANCE_ORDER,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "awaiting_market",
                "has_open_order": True,
                "market_window_end_at": SLOT + timedelta(seconds=30),
            },
            A.WAIT_FOR_MARKET,
        ),
        (
            {
                "evaluation_id": UUID(int=101),
                "evaluation_slot_at": SLOT,
                "cycle_status": "awaiting_market",
                "has_open_order": True,
                "market_window_ready": True,
                "action_account_id": UUID(int=103),
            },
            A.ADVANCE_ORDER,
        ),
    ],
)
def test_evaluation_policy_never_replays_a_missed_registered_slot(
    changes: dict[str, object], expected: loop.AgentPaperLoopAction
) -> None:
    assert loop.choose_loop_action(snapshot(**changes)) == expected


def test_evaluation_performance_selects_due_accounts_then_future_close() -> None:
    incumbent = UUID(int=103)
    challenger = UUID(int=104)
    first_close = datetime(2026, 9, 11, 20, tzinfo=UTC)
    second_close = datetime(2026, 9, 14, 20, tzinfo=UTC)

    assert loop._next_evaluation_performance(
        account_ids=(incumbent, challenger),
        session_closes=(first_close, second_close),
        persisted_snapshot_keys=set(),
        now=first_close,
    ) == (incumbent, first_close)
    assert loop._next_evaluation_performance(
        account_ids=(incumbent, challenger),
        session_closes=(first_close, second_close),
        persisted_snapshot_keys={(incumbent, first_close)},
        now=first_close,
    ) == (challenger, first_close)
    assert loop._next_evaluation_performance(
        account_ids=(incumbent, challenger),
        session_closes=(first_close, second_close),
        persisted_snapshot_keys={
            (incumbent, first_close),
            (challenger, first_close),
        },
        now=first_close,
    ) == (None, second_close)
    assert loop._next_evaluation_performance(
        account_ids=(incumbent, challenger),
        session_closes=(first_close, second_close),
        persisted_snapshot_keys={
            (incumbent, first_close),
            (challenger, first_close),
            (incumbent, second_close),
            (challenger, second_close),
        },
        now=second_close,
    ) == (None, None)


def test_foreground_loop_keeps_heartbeat_while_waiting_for_evaluation_slot() -> None:
    start = SLOT - timedelta(seconds=30)
    states = iter(
        (
            snapshot(
                now=start,
                evaluation_id=UUID(int=101),
                evaluation_slot_at=SLOT,
                cycle_status="evaluation_waiting",
            ),
            snapshot(now=SLOT, enabled=False),
        )
    )
    elapsed = 0.0
    sleeps: list[float] = []
    heartbeats: list[datetime] = []

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return next(states)

    async def execute(*_args: object) -> None:
        raise AssertionError("evaluation waiting must not trigger ordinary paper work")

    async def sleep(seconds: float) -> None:
        nonlocal elapsed
        sleeps.append(seconds)
        elapsed += seconds

    async def heartbeat(seen_at: datetime) -> None:
        heartbeats.append(seen_at)

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=heartbeat,
            clock=lambda: start + timedelta(seconds=elapsed),
            monotonic=lambda: elapsed,
        )
    )

    assert result == A.STOP_DISABLED


def test_foreground_loop_keeps_heartbeat_while_waiting_for_evaluation_job_lease() -> None:
    lease_expires_at = SLOT + timedelta(seconds=30)
    states = iter(
        (
            snapshot(
                evaluation_id=UUID(int=101),
                evaluation_slot_at=SLOT,
                cycle_status="researching",
                research_job_status="running",
                research_job_id=UUID(int=102),
                research_job_lease_expires_at=lease_expires_at,
            ),
            snapshot(now=lease_expires_at, enabled=False),
        )
    )
    elapsed = 0.0
    sleeps: list[float] = []
    heartbeats: list[datetime] = []

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return next(states)

    async def execute(*_args: object) -> None:
        raise AssertionError("an active evaluation lease must only be observed")

    async def sleep(seconds: float) -> None:
        nonlocal elapsed
        sleeps.append(seconds)
        elapsed += seconds

    async def heartbeat(seen_at: datetime) -> None:
        heartbeats.append(seen_at)

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=heartbeat,
            clock=lambda: SLOT + timedelta(seconds=elapsed),
            monotonic=lambda: elapsed,
        )
    )

    assert result == A.STOP_DISABLED
    assert sleeps == [15.0, 15.0]
    assert len(heartbeats) == 3


def test_expired_evaluation_job_reclaims_same_job_without_replacement(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    job_id = UUID(int=102)
    calls: list[tuple[UUID, ...]] = []

    async def ready() -> None:
        return None

    async def reclaim(_settings, *, job_ids):
        calls.append(job_ids)
        return False

    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker_async", ready)
    monkeypatch.setattr(loop, "local_settings", lambda *_args, **_kwargs: loop.EngineSettings())
    monkeypatch.setattr(loop, "run_agent_worker_once", reclaim)

    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            action=A.RUN_EVALUATION_RESEARCH_JOB,
            snapshot=snapshot(
                evaluation_id=UUID(int=101),
                evaluation_slot_at=SLOT,
                cycle_status="researching",
                research_job_status="running_expired",
                research_job_id=job_id,
                research_job_lease_expires_at=SLOT - timedelta(seconds=1),
            ),
        )
    )

    assert result is None
    assert calls == [(job_id,)]


def test_foreground_loop_executes_persisted_action_then_stops() -> None:
    states = iter(
        (
            snapshot(
                cycle_status="researching", research_job_status="queued", research_job_id="job-1"
            ),
            snapshot(enabled=False),
        )
    )
    actions: list[object] = []

    async def inspect():
        return next(states)

    async def execute(action, state):
        actions.append((action, state.research_job_id))

    async def no_sleep(_seconds: float) -> None:
        raise AssertionError("persisted actions do not sleep")

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=no_sleep,
            heartbeat=noop_heartbeat,
        )
    )
    assert result == loop.AgentPaperLoopAction.STOP_DISABLED
    assert actions == [(loop.AgentPaperLoopAction.RUN_RESEARCH_JOB, "job-1")]


def test_foreground_loop_stops_at_idle_boundary_without_side_effects() -> None:
    async def unexpected(*_args, **_kwargs):
        raise AssertionError("idle shutdown must not heartbeat, inspect, execute, or confirm")

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=unexpected,
            execute=unexpected,
            sleep=unexpected,
            heartbeat=unexpected,
            shutdown_requested=lambda: True,
            confirm_shutdown=unexpected,
        )
    )

    assert result is A.STOP_REQUESTED


def test_foreground_loop_stops_idle_wait_after_signal_without_reinspection() -> None:
    shutdown = asyncio.Event()
    inspections = 0
    heartbeat_count = 0

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        nonlocal inspections
        inspections += 1
        return snapshot(
            cycle_status="completed",
            cycle_slot_at=SLOT,
        )

    async def unexpected_execute(*_args) -> None:
        raise AssertionError("idle shutdown must not execute an action")

    async def sleep(_seconds: float) -> None:
        shutdown.set()

    async def heartbeat(_seen_at: datetime) -> None:
        nonlocal heartbeat_count
        heartbeat_count += 1

    async def unexpected_confirmation(*_args) -> bool:
        raise AssertionError("idle shutdown has no action to confirm")

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=unexpected_execute,
            sleep=sleep,
            heartbeat=heartbeat,
            shutdown_requested=shutdown.is_set,
            confirm_shutdown=unexpected_confirmation,
        )
    )

    assert result is A.STOP_REQUESTED
    assert inspections == 1
    assert heartbeat_count == 1


def test_foreground_loop_idle_wait_can_wake_on_shutdown_without_waiting_for_heartbeat() -> None:
    async def scenario() -> loop.AgentPaperLoopAction:
        shutdown = asyncio.Event()
        waiting = asyncio.Event()

        async def inspect() -> loop.AgentPaperLoopSnapshot:
            return snapshot(cycle_status="completed", cycle_slot_at=SLOT)

        async def unexpected_execute(*_args) -> None:
            raise AssertionError("idle shutdown must not execute")

        async def unexpected_sleep(_seconds: float) -> None:
            raise AssertionError("the idle wait must use the shutdown-aware sleeper")

        async def wait_sleep(_seconds: float) -> None:
            waiting.set()
            await shutdown.wait()

        async def signal_after_wait_begins() -> None:
            await waiting.wait()
            shutdown.set()

        signal_task = asyncio.create_task(signal_after_wait_begins())
        result = await asyncio.wait_for(
            loop.run_foreground_loop(
                inspect=inspect,
                execute=unexpected_execute,
                sleep=unexpected_sleep,
                wait_sleep=wait_sleep,
                heartbeat=noop_heartbeat,
                shutdown_requested=shutdown.is_set,
            ),
            timeout=1,
        )
        await signal_task
        return result

    assert asyncio.run(scenario()) is A.STOP_REQUESTED


def test_foreground_loop_stop_during_inspection_fences_all_new_actions() -> None:
    async def scenario() -> tuple[loop.AgentPaperLoopAction, int, int]:
        shutdown = asyncio.Event()
        inspection_started = asyncio.Event()
        release_inspection = asyncio.Event()
        execution_attempts = 0
        confirmations = 0

        async def inspect() -> loop.AgentPaperLoopSnapshot:
            inspection_started.set()
            await release_inspection.wait()
            return snapshot()

        async def execute(*_args) -> None:
            nonlocal execution_attempts
            execution_attempts += 1
            raise AssertionError("stop must fence trigger, model, provider, and collection work")

        async def confirm_shutdown(*_args) -> bool:
            nonlocal confirmations
            confirmations += 1
            raise AssertionError("inspection is an idle boundary and needs no confirmation")

        running = asyncio.create_task(
            loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=asyncio.sleep,
                heartbeat=noop_heartbeat,
                shutdown_requested=shutdown.is_set,
                confirm_shutdown=confirm_shutdown,
            )
        )
        await inspection_started.wait()
        shutdown.set()
        release_inspection.set()
        async with asyncio.timeout(1):
            result = await running
        return result, execution_attempts, confirmations

    result, execution_attempts, confirmations = asyncio.run(scenario())

    assert result is A.STOP_REQUESTED
    assert execution_attempts == 0
    assert confirmations == 0


@pytest.mark.parametrize(
    ("before", "expected_action"),
    [
        (snapshot(), A.TRIGGER),
        (
            snapshot(
                cycle_id=UUID(int=2),
                cycle_status="researching",
                research_job_status="queued",
                research_job_id=UUID(int=3),
            ),
            A.RUN_RESEARCH_JOB,
        ),
        (
            snapshot(
                cycle_id=UUID(int=2),
                cycle_status="researching",
                research_job_status="succeeded",
                research_job_id=UUID(int=3),
            ),
            A.RESUME,
        ),
        (
            snapshot(
                cycle_id=UUID(int=2),
                cycle_status="awaiting_market",
                has_open_order=True,
                order_id=UUID(int=4),
                market_window_end_at=NOW,
            ),
            A.COLLECT_WINDOW,
        ),
        (
            snapshot(
                cycle_id=UUID(int=2),
                cycle_status="awaiting_market",
                has_open_order=True,
                order_id=UUID(int=4),
                market_window_ready=True,
            ),
            A.ADVANCE_ORDER,
        ),
        (
            snapshot(
                cycle_status="completed",
                cycle_slot_at=PREVIOUS_SLOT,
                performance_due_at=NOW - timedelta(hours=1),
            ),
            A.PUBLISH_PERFORMANCE,
        ),
    ],
    ids=("trigger", "research-job", "resume", "collect-window", "advance", "performance"),
)
def test_foreground_loop_drains_action_then_confirms_exact_frozen_context_once(
    before: loop.AgentPaperLoopSnapshot,
    expected_action: loop.AgentPaperLoopAction,
) -> None:
    async def scenario() -> tuple[loop.AgentPaperLoopAction, bool, int, list[tuple[object, ...]]]:
        shutdown = asyncio.Event()
        action_started = asyncio.Event()
        release_action = asyncio.Event()
        action_cancelled = False
        heartbeat_count = 0
        confirmations: list[tuple[object, ...]] = []

        async def inspect() -> loop.AgentPaperLoopSnapshot:
            return before

        async def execute(
            action: loop.AgentPaperLoopAction,
            state: loop.AgentPaperLoopSnapshot,
        ) -> None:
            nonlocal action_cancelled
            assert action is expected_action
            assert state is before
            action_started.set()
            shutdown.set()
            try:
                await release_action.wait()
            except asyncio.CancelledError:
                action_cancelled = True
                raise

        async def controlled_sleep(_seconds: float) -> None:
            await action_started.wait()

        async def heartbeat(_seen_at: datetime) -> None:
            nonlocal heartbeat_count
            heartbeat_count += 1
            if heartbeat_count == 2:
                release_action.set()
                await asyncio.sleep(0)

        async def confirm_shutdown(
            action: loop.AgentPaperLoopAction,
            state: loop.AgentPaperLoopSnapshot,
            action_result: loop.AgentPaperLoopAction | None,
        ) -> bool:
            confirmations.append((action, state, action_result))
            return True

        async with asyncio.timeout(1):
            result = await loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=controlled_sleep,
                heartbeat=heartbeat,
                clock=lambda: NOW,
                shutdown_requested=shutdown.is_set,
                confirm_shutdown=confirm_shutdown,
            )
        return result, action_cancelled, heartbeat_count, confirmations

    result, action_cancelled, heartbeat_count, confirmations = asyncio.run(scenario())

    assert result is A.STOP_REQUESTED
    assert action_cancelled is False
    assert heartbeat_count == 2
    assert confirmations == [(expected_action, before, None)]


@pytest.mark.parametrize("confirmation", [False, RuntimeError("read failed")])
def test_foreground_loop_fails_closed_when_shutdown_confirmation_fails(
    confirmation: bool | RuntimeError,
) -> None:
    shutdown = asyncio.Event()
    confirmation_reads = 0

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return snapshot()

    async def execute(*_args) -> None:
        shutdown.set()

    async def no_sleep(_seconds: float) -> None:
        raise AssertionError("an immediate action must not sleep")

    async def confirm_shutdown(*_args) -> bool:
        nonlocal confirmation_reads
        confirmation_reads += 1
        if isinstance(confirmation, RuntimeError):
            raise confirmation
        return confirmation

    async def scenario() -> loop.AgentPaperLoopAction:
        async with asyncio.timeout(1):
            return await loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=no_sleep,
                heartbeat=noop_heartbeat,
                shutdown_requested=shutdown.is_set,
                confirm_shutdown=confirm_shutdown,
            )

    result = asyncio.run(scenario())

    assert result is A.STOP_UNCONFIRMED
    assert confirmation_reads == 1


@pytest.mark.parametrize(
    ("action", "before", "after", "expected"),
    [
        (
            A.TRIGGER,
            snapshot(),
            snapshot(cycle_id=UUID(int=2), cycle_status="researching", cycle_slot_at=SLOT),
            True,
        ),
        (
            A.TRIGGER,
            snapshot(),
            snapshot(
                cycle_id=UUID(int=2),
                cycle_status="researching",
                cycle_slot_at=PREVIOUS_SLOT,
            ),
            False,
        ),
        (
            A.RUN_RESEARCH_JOB,
            snapshot(
                cycle_id=UUID(int=2),
                cycle_status="researching",
                research_job_id=UUID(int=3),
                research_job_status="queued",
            ),
            snapshot(
                cycle_id=UUID(int=2),
                cycle_status="researching",
                research_job_id=UUID(int=3),
                research_job_status="succeeded",
            ),
            True,
        ),
        (
            A.RESUME,
            snapshot(cycle_id=UUID(int=2), cycle_status="researching"),
            snapshot(
                cycle_id=UUID(int=2),
                cycle_status="awaiting_market",
                order_id=UUID(int=4),
                has_open_order=True,
            ),
            True,
        ),
    ],
    ids=(
        "trigger-exact-slot",
        "trigger-slot-conflict",
        "research-exact-job",
        "resume-exact-cycle",
    ),
)
def test_shutdown_confirmation_reads_once_and_matches_exact_persisted_action(
    monkeypatch: pytest.MonkeyPatch,
    action: loop.AgentPaperLoopAction,
    before: loop.AgentPaperLoopSnapshot,
    after: loop.AgentPaperLoopSnapshot,
    expected: bool,
) -> None:
    inspections: list[tuple[UUID, UUID]] = []

    async def inspect(_settings, *, account_id, expected_calendar_authority_id, candidate=None):
        inspections.append((account_id, expected_calendar_authority_id))
        return after

    monkeypatch.setattr(loop, "inspect_agent_paper_loop", inspect)
    result = asyncio.run(
        loop.confirm_agent_paper_shutdown(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
            action=action,
            before_snapshot=before,
            action_result=None,
        )
    )

    assert result is expected
    assert inspections == [(UUID(int=1), CALENDAR_AUTHORITY_ID)]


def test_shutdown_confirmation_masks_persisted_read_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def inspect(*_args, **_kwargs):
        raise RuntimeError("private-database-canary")

    monkeypatch.setattr(loop, "inspect_agent_paper_loop", inspect)

    assert (
        asyncio.run(
            loop.confirm_agent_paper_shutdown(
                loop.EngineSettings(),
                account_id=UUID(int=1),
                expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
                action=A.TRIGGER,
                before_snapshot=snapshot(),
                action_result=None,
            )
        )
        is False
    )


def test_local_runner_holds_lock_and_coalesces_signals_before_calendar_selection(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    events: list[object] = []
    handlers: dict[signal.Signals, object] = {}

    @contextmanager
    def acquire_lock(*, runtime_root=None):
        assert runtime_root is None
        events.append("lock-enter")
        yield
        events.append("lock-exit")

    class SignalLoop:
        def add_signal_handler(self, item, callback) -> None:
            handlers[item] = callback
            events.append(("add", item))

        def remove_signal_handler(self, item) -> bool:
            events.append(("remove", item))
            return handlers.pop(item, None) is not None

    async def select_calendar(_settings) -> UUID:
        events.append("calendar")
        return CALENDAR_AUTHORITY_ID

    async def run_loop(**kwargs) -> loop.AgentPaperLoopAction:
        events.append("loop")
        for item in (signal.SIGINT, signal.SIGTERM, signal.SIGTERM):
            callback = handlers[item]
            assert callable(callback)
            callback()
        assert kwargs["shutdown_requested"]() is True
        return A.STOP_REQUESTED

    async def model_ready() -> None:
        return None

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", acquire_lock)
    monkeypatch.setattr(loop.asyncio, "get_running_loop", lambda: SignalLoop())
    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker_async", model_ready)
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", select_calendar)
    monkeypatch.setattr(loop, "run_foreground_loop", run_loop)

    result = asyncio.run(
        loop.run_local_agent_paper_loop(
            loop.EngineSettings(database_url="postgresql+asyncpg://user:password@127.0.0.1/nexus"),
            account_id=UUID(int=1),
            repo_root=tmp_path,
        )
    )

    assert result is A.STOP_REQUESTED
    assert events == [
        "lock-enter",
        ("add", signal.SIGINT),
        ("add", signal.SIGTERM),
        "calendar",
        "loop",
        ("remove", signal.SIGINT),
        ("remove", signal.SIGTERM),
        "lock-exit",
    ]


def test_local_runner_stop_signal_interrupts_real_idle_wait(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    @contextmanager
    def acquire_lock(*, runtime_root=None):
        assert runtime_root is None
        yield

    async def scenario() -> loop.AgentPaperLoopAction:
        handlers: dict[signal.Signals, object] = {}
        event_loop = asyncio.get_running_loop()
        monkeypatch.setattr(event_loop, "add_signal_handler", handlers.__setitem__)
        monkeypatch.setattr(
            event_loop, "remove_signal_handler", lambda item: handlers.pop(item, None) is not None
        )
        sleeping = asyncio.Event()

        async def slow_sleep(seconds: float) -> None:
            assert seconds == 15
            sleeping.set()
            await asyncio.sleep(seconds)

        async def select_calendar(_settings) -> UUID:
            return CALENDAR_AUTHORITY_ID

        async def model_ready() -> None:
            return None

        async def run_loop(**kwargs) -> loop.AgentPaperLoopAction:
            idle_wait = asyncio.create_task(kwargs["wait_sleep"](15))
            await sleeping.wait()
            callback = handlers[signal.SIGTERM]
            assert callable(callback)
            callback()
            await asyncio.wait_for(idle_wait, timeout=2)
            assert kwargs["shutdown_requested"]() is True
            return A.STOP_REQUESTED

        monkeypatch.setattr(loop, "acquire_agent_paper_lock", acquire_lock)
        monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker_async", model_ready)
        monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", select_calendar)
        monkeypatch.setattr(loop, "run_foreground_loop", run_loop)
        return await loop.run_local_agent_paper_loop(
            loop.EngineSettings(database_url="postgresql+asyncpg://user:password@127.0.0.1/nexus"),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            sleep=slow_sleep,
        )

    assert asyncio.run(scenario()) is A.STOP_REQUESTED


@pytest.mark.parametrize("published", [False, True])
def test_research_only_runner_needs_confirmed_first_heartbeat(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, published: bool
) -> None:
    from contextlib import nullcontext

    from nexus.ops import agent_paper_research_only

    order = []
    attempt = str(UUID(int=4))
    source = object()

    class ApprovedActivation:
        attempt_id = attempt
        monitor_replacement = source

        async def __call__(self, _settings):
            order.append("activation")
            return "research_only"

        def verify_research_runtime(self):
            order.append("same_owner")

    async def calendar(_settings):
        order.append("calendar")
        return CALENDAR_AUTHORITY_ID

    async def publish(_settings, **kwargs):
        assert kwargs["worker_id"] == f"agent-paper-loop-{attempt}"
        assert kwargs["source"] is source
        kwargs["verify_activation"]()
        if not published:
            raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
        order.append("readback")

    async def schedule(**_kwargs):
        assert order[-1] == "readback"
        order.append("schedule")
        return A.STOP_REQUESTED

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", lambda: nullcontext())
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", calendar)
    monkeypatch.setattr(loop, "run_foreground_loop", schedule)
    monkeypatch.setattr(agent_paper_research_only, "start_research_only", publish)
    run = loop.run_local_agent_paper_loop(
        loop.EngineSettings(database_url="postgresql+asyncpg://fixture:fixture@127.0.0.1/nexus"),
        account_id=UUID(int=1),
        repo_root=tmp_path,
        recovery_guard=ApprovedActivation(),
    )
    if published:
        assert asyncio.run(run) is A.STOP_REQUESTED
        assert order == ["activation", "calendar", "same_owner", "readback", "schedule"]
    else:
        with pytest.raises(ValueError, match="ACTIVATION_BLOCKED"):
            asyncio.run(run)
        assert order == ["activation", "calendar", "same_owner"]


@pytest.mark.asyncio
async def test_research_only_scan_cannot_reuse_owner_verification_after_failure(
    monkeypatch, tmp_path
):
    from contextlib import nullcontext

    from nexus.ops import agent_paper_research_only, research_monitor

    now, attempts, scans = NOW, [], []

    class Guard:
        attempt_id = str(UUID(int=7))
        monitor_replacement = object()

        async def __call__(self, _settings):
            return "research_only"

        def verify_research_runtime(self):
            attempts.append(now)
            if now != NOW:
                raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")

    async def calendar(_settings):
        return CALENDAR_AUTHORITY_ID

    async def noop(*args, **kwargs):
        pass

    async def scan(_settings, *, scheduled_at, **kwargs):
        scans.append(scheduled_at)
        return {"status": "scanned"}

    async def schedule(*, kick_monitor, monitor_busy, monitor_confirmed, **kwargs):
        nonlocal now
        for now in (NOW, NOW + timedelta(minutes=5)):
            kick_monitor(now)
            async with asyncio.timeout(5):
                while monitor_busy():
                    await asyncio.sleep(0)
            assert monitor_confirmed() is (now == NOW)
        return A.STOP_REQUESTED

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", lambda: nullcontext())
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", calendar)
    monkeypatch.setattr(loop, "run_foreground_loop", schedule)
    monkeypatch.setattr(agent_paper_research_only, "start_research_only", noop)
    monkeypatch.setattr(research_monitor, "scan_host_once", scan)
    monkeypatch.setattr(research_monitor, "refresh_host_observations", noop)
    monkeypatch.setattr(research_monitor, "prepare_host_first_bucket_research", noop)
    settings = loop.EngineSettings.for_test().model_copy(
        update={
            "database_url": "postgresql+asyncpg://localhost/fixture",
            "agent_paper_cycle_enabled": True,
            "agent_paper_manual_enabled": True,
        }
    )
    result = await loop.run_local_agent_paper_loop(
        settings,
        account_id=UUID(int=1),
        repo_root=tmp_path,
        recovery_guard=Guard(),
        clock=lambda: now,
    )
    assert result == A.STOP_REQUESTED
    assert attempts == [NOW, NOW + timedelta(minutes=5)]
    assert scans == [NOW]


def test_local_runner_lock_contention_stops_before_calendar_selection(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    @contextmanager
    def reject_lock(*, runtime_root=None):
        assert runtime_root is None
        raise RuntimeError("AGENT_PAPER_LOOP_ALREADY_RUNNING")
        yield

    async def unexpected_calendar(_settings):
        raise AssertionError("the losing process must not select or inspect the calendar")

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", reject_lock)
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", unexpected_calendar)

    with pytest.raises(RuntimeError, match="^AGENT_PAPER_LOOP_ALREADY_RUNNING$"):
        asyncio.run(
            loop.run_local_agent_paper_loop(
                loop.EngineSettings(
                    database_url="postgresql+asyncpg://user:password@127.0.0.1/nexus"
                ),
                account_id=UUID(int=1),
                repo_root=tmp_path,
            )
        )


def test_foreground_loop_honors_known_executor_stop_without_reinspection() -> None:
    inspections = 0

    async def inspect():
        nonlocal inspections
        inspections += 1
        if inspections > 1:
            return snapshot(
                now=AFTER_CLOSE,
                cycle_status="completed",
                cycle_slot_at=LAST_SLOT,
            )
        return snapshot(
            cycle_id=UUID(int=2),
            cycle_status="awaiting_market",
            market_window_ready=True,
            has_open_order=True,
            order_id=UUID(int=3),
        )

    async def execute(_action, _state):
        return A.STOP_ORDER_UNAVAILABLE

    async def no_sleep(_seconds: float) -> None:
        raise AssertionError("a known no-trade result must stop without sleeping")

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=no_sleep,
            heartbeat=noop_heartbeat,
        )
    )

    assert result == A.STOP_ORDER_UNAVAILABLE
    assert inspections == 1


@pytest.mark.parametrize(
    ("first", "expected_sleep"),
    [
        (
            snapshot(
                now=datetime(2026, 9, 14, 14, 3, 30, tzinfo=UTC),
                cycle_status="completed",
                cycle_slot_at=datetime(2026, 9, 14, 14, 0, tzinfo=UTC),
            ),
            90.0,
        ),
        (
            snapshot(
                cycle_status="awaiting_market",
                has_open_order=True,
                market_window_end_at=NOW + timedelta(seconds=30),
            ),
            30.0,
        ),
    ],
)
def test_foreground_loop_waits_without_product_side_effects(
    first: loop.AgentPaperLoopSnapshot, expected_sleep: float
) -> None:
    states = iter(
        (
            first,
            snapshot(enabled=False),
        )
    )
    sleeps: list[float] = []

    async def inspect():
        return next(states)

    async def execute(_action, _state):
        raise AssertionError("waiting must not execute a product action")

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=noop_heartbeat,
        )
    )
    assert result == loop.AgentPaperLoopAction.STOP_DISABLED
    assert sum(sleeps) == expected_sleep
    assert all(seconds <= 15 for seconds in sleeps)


def test_foreground_loop_heartbeats_before_inspection_and_after_action() -> None:
    events: list[str] = []
    heartbeat_times: list[datetime] = []
    times = iter((NOW, NOW + timedelta(seconds=1)))
    states = iter(
        (
            snapshot(
                cycle_status="researching",
                research_job_status="queued",
                research_job_id="job-1",
            ),
            snapshot(enabled=False),
        )
    )

    async def heartbeat(seen_at: datetime) -> None:
        events.append("heartbeat")
        heartbeat_times.append(seen_at)

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        events.append("inspect")
        return next(states)

    async def execute(_action, _state) -> None:
        events.append("execute")

    async def no_sleep(_seconds: float) -> None:
        raise AssertionError("persisted actions do not sleep")

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=no_sleep,
            heartbeat=heartbeat,
            clock=lambda: next(times),
        )
    )

    assert result == A.STOP_DISABLED
    assert events == ["heartbeat", "inspect", "execute", "heartbeat", "inspect"]
    assert heartbeat_times == [NOW, NOW + timedelta(seconds=1)]


def test_foreground_loop_keeps_heartbeat_live_during_long_action() -> None:
    heartbeat_count = 0
    execute_started = asyncio.Event()
    release_execute = asyncio.Event()
    states = iter(
        (
            snapshot(
                cycle_status="researching",
                research_job_status="queued",
                research_job_id="job-1",
            ),
            snapshot(enabled=False),
        )
    )

    async def heartbeat(_seen_at: datetime) -> None:
        nonlocal heartbeat_count
        heartbeat_count += 1
        if heartbeat_count == 3:
            release_execute.set()

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return next(states)

    async def execute(_action, _state) -> None:
        execute_started.set()
        await release_execute.wait()

    async def controlled_sleep(_seconds: float) -> None:
        await execute_started.wait()

    async def run() -> loop.AgentPaperLoopAction:
        return await asyncio.wait_for(
            loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=controlled_sleep,
                heartbeat=heartbeat,
                clock=lambda: NOW,
            ),
            timeout=1,
        )

    assert asyncio.run(run()) == A.STOP_DISABLED
    assert heartbeat_count == 4


def test_foreground_loop_uses_fixed_heartbeat_cadence_during_long_action() -> None:
    heartbeat_count = 0
    monotonic_now = 0.0
    release_execute = asyncio.Event()
    sleeps: list[float] = []
    states = iter(
        (
            snapshot(
                cycle_status="researching",
                research_job_status="queued",
                research_job_id="job-1",
            ),
            snapshot(enabled=False),
        )
    )

    async def heartbeat(_seen_at: datetime) -> None:
        nonlocal heartbeat_count, monotonic_now
        heartbeat_count += 1
        if heartbeat_count in {2, 3}:
            monotonic_now += 4
        if heartbeat_count == 3:
            release_execute.set()
            await asyncio.sleep(0)

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return next(states)

    async def execute(_action, _state) -> None:
        await release_execute.wait()

    async def controlled_sleep(seconds: float) -> None:
        nonlocal monotonic_now
        sleeps.append(seconds)
        monotonic_now += seconds

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=controlled_sleep,
            heartbeat=heartbeat,
            heartbeat_interval=timedelta(seconds=10),
            clock=lambda: NOW,
            monotonic=lambda: monotonic_now,
        )
    )

    assert result == A.STOP_DISABLED
    assert sleeps == [10.0, 6.0]


def test_foreground_loop_does_not_cancel_active_action_when_heartbeat_fails() -> None:
    heartbeat_count = 0
    execute_started = asyncio.Event()
    release_execute = asyncio.Event()
    shutdown = asyncio.Event()
    action_cancelled = False
    confirmation_reads = 0

    async def heartbeat(_seen_at: datetime) -> None:
        nonlocal heartbeat_count
        heartbeat_count += 1
        if heartbeat_count == 2:
            release_execute.set()
            await asyncio.sleep(0)
            raise RuntimeError("database unavailable")

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return snapshot(
            cycle_status="researching",
            research_job_status="queued",
            research_job_id="job-1",
        )

    async def execute(_action, _state) -> None:
        nonlocal action_cancelled
        execute_started.set()
        shutdown.set()
        try:
            await release_execute.wait()
        except asyncio.CancelledError:
            action_cancelled = True
            raise

    async def controlled_sleep(_seconds: float) -> None:
        await execute_started.wait()

    async def confirm_shutdown(*_args) -> bool:
        nonlocal confirmation_reads
        confirmation_reads += 1
        return True

    async def run() -> loop.AgentPaperLoopAction:
        return await asyncio.wait_for(
            loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=controlled_sleep,
                heartbeat=heartbeat,
                clock=lambda: NOW,
                shutdown_requested=shutdown.is_set,
                confirm_shutdown=confirm_shutdown,
            ),
            timeout=1,
        )

    assert asyncio.run(run()) == A.STOP_UNCONFIRMED
    assert heartbeat_count == 2
    assert action_cancelled is False
    assert confirmation_reads == 1


@pytest.mark.parametrize("heartbeat_fails", [False, True])
def test_foreground_loop_confirms_once_after_stopped_action_failure(
    heartbeat_fails: bool,
) -> None:
    heartbeat_count = 0
    execute_started = asyncio.Event()
    release_execute = asyncio.Event()
    shutdown = asyncio.Event()
    action_cancelled = False
    confirmations: list[tuple[object, ...]] = []

    async def heartbeat(_seen_at: datetime) -> None:
        nonlocal heartbeat_count
        heartbeat_count += 1
        if heartbeat_count == 2:
            release_execute.set()
            await asyncio.sleep(0)
            if heartbeat_fails:
                raise RuntimeError("database unavailable")

    before = snapshot(
        cycle_status="researching",
        research_job_status="queued",
        research_job_id="job-1",
    )

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return before

    async def execute(_action, _state) -> None:
        nonlocal action_cancelled
        execute_started.set()
        shutdown.set()
        try:
            await release_execute.wait()
        except asyncio.CancelledError:
            action_cancelled = True
            raise
        raise RuntimeError("action failed")

    async def controlled_sleep(_seconds: float) -> None:
        await execute_started.wait()

    async def confirm_shutdown(*args) -> bool:
        confirmations.append(args)
        return True

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=controlled_sleep,
            heartbeat=heartbeat,
            clock=lambda: NOW,
            shutdown_requested=shutdown.is_set,
            confirm_shutdown=confirm_shutdown,
        )
    )

    assert result is A.STOP_UNCONFIRMED
    assert action_cancelled is False
    assert confirmations == [(A.RUN_RESEARCH_JOB, before, A.STOP_RESULT_UNKNOWN)]


def test_foreground_loop_preserves_action_failure_when_heartbeat_also_fails() -> None:
    heartbeat_count = 0
    execute_started = asyncio.Event()
    release_execute = asyncio.Event()
    unhandled: list[dict[str, object]] = []

    async def heartbeat(_seen_at: datetime) -> None:
        nonlocal heartbeat_count
        heartbeat_count += 1
        if heartbeat_count == 2:
            release_execute.set()
            await asyncio.sleep(0)
            raise RuntimeError("database unavailable")

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return snapshot(
            cycle_status="researching",
            research_job_status="queued",
            research_job_id="job-1",
        )

    async def execute(_action, _state) -> None:
        execute_started.set()
        await release_execute.wait()
        raise RuntimeError("action failed")

    async def controlled_sleep(_seconds: float) -> None:
        await execute_started.wait()

    async def run() -> loop.AgentPaperLoopAction:
        running_loop = asyncio.get_running_loop()
        running_loop.set_exception_handler(lambda _loop, context: unhandled.append(context))
        try:
            return await loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=controlled_sleep,
                heartbeat=heartbeat,
                clock=lambda: NOW,
            )
        finally:
            await asyncio.sleep(0)
            gc.collect()
            await asyncio.sleep(0)

    with pytest.raises(RuntimeError, match="action failed"):
        asyncio.run(run())
    assert unhandled == []


def test_foreground_loop_heartbeats_during_long_waits() -> None:
    sleeps: list[float] = []
    heartbeat_times: list[datetime] = []
    times = iter(
        (
            NOW,
            NOW + timedelta(seconds=15),
            NOW + timedelta(seconds=30),
            NOW + timedelta(seconds=31),
        )
    )
    states = iter(
        (
            snapshot(
                cycle_status="awaiting_market",
                has_open_order=True,
                market_window_end_at=NOW + timedelta(seconds=31),
            ),
            snapshot(enabled=False),
        )
    )

    async def heartbeat(seen_at: datetime) -> None:
        heartbeat_times.append(seen_at)

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    async def execute(_action, _state) -> None:
        raise AssertionError("waiting must not execute a product action")

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return next(states)

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=heartbeat,
            clock=lambda: next(times),
        )
    )

    assert result == A.STOP_DISABLED
    assert sleeps == [15.0, 15.0, 1.0]
    assert heartbeat_times == list(
        (
            NOW,
            NOW + timedelta(seconds=15),
            NOW + timedelta(seconds=30),
            NOW + timedelta(seconds=31),
        )
    )


def test_foreground_loop_stops_before_inspection_when_heartbeat_fails() -> None:
    async def heartbeat(_seen_at: datetime) -> None:
        raise RuntimeError("database unavailable")

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        raise AssertionError("heartbeat failure must fence inspection")

    async def execute(_action, _state) -> None:
        raise AssertionError("heartbeat failure must fence product actions")

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=asyncio.sleep,
            heartbeat=heartbeat,
            clock=lambda: NOW,
        )
    )

    assert result == A.STOP_RESULT_UNKNOWN


def test_foreground_loop_stops_after_action_when_followup_heartbeat_fails() -> None:
    heartbeat_count = 0
    inspection_count = 0

    async def heartbeat(_seen_at: datetime) -> None:
        nonlocal heartbeat_count
        heartbeat_count += 1
        if heartbeat_count == 2:
            raise RuntimeError("database unavailable")

    async def inspect() -> loop.AgentPaperLoopSnapshot:
        nonlocal inspection_count
        inspection_count += 1
        return snapshot(
            cycle_status="researching",
            research_job_status="queued",
            research_job_id="job-1",
        )

    async def execute(_action, _state) -> None:
        return None

    result = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=asyncio.sleep,
            heartbeat=heartbeat,
            clock=lambda: NOW,
        )
    )

    assert result == A.STOP_RESULT_UNKNOWN
    assert heartbeat_count == 2
    assert inspection_count == 1


def enabled_environment() -> dict[str, str]:
    return {
        "NEXUS_AGENT_PAPER_CYCLE_ENABLED": "true",
        "NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID": str(UUID(int=30)),
        "DATABASE_URL": "postgresql+asyncpg://u:p@127.0.0.1/nexus",
        "AGENT_RUNTIME_MODE": "codex_sdk",
    }


def service_ready_environment() -> dict[str, str]:
    return {
        "NEXUS_AGENT_PAPER_CYCLE_ENABLED": "true",
        "NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID": str(UUID(int=30)),
        "NEXUS_AGENT_PAPER_ACCOUNT_ID": str(UUID(int=1)),
        "NEXUS_ENV": "development",
        "DATABASE_URL": "postgresql+asyncpg://u:p@127.0.0.1/nexus",
        "OBJECT_STORE_ENDPOINT": "http://127.0.0.1:9000",
        "OBJECT_STORE_REGION": "us-east-1",
        "OBJECT_STORE_BUCKET": "nexus",
        "OBJECT_STORE_ACCESS_KEY_ID": "object-access",
        "OBJECT_STORE_SECRET_ACCESS_KEY": "object-secret",
        "NEXUS_ENGINE_HMAC_CURRENT_KEY_ID": "current",
        "NEXUS_ENGINE_HMAC_CURRENT_SECRET": "hmac-secret",
        "AGENT_RUNTIME_MODE": "codex_sdk",
        "ALPACA_API_KEY_ID": "alpaca-key",
        "ALPACA_API_SECRET_KEY": "alpaca-secret",
        "NEXUS_SCHWAB_APP_KEY": "schwab-key",
        "NEXUS_SCHWAB_APP_SECRET": "schwab-secret",
        "NEXUS_SCHWAB_CALLBACK_URL": "https://127.0.0.1",
    }


def test_service_environment_localizes_compose_endpoints_after_process_override(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    monkeypatch.setattr(
        loop,
        "load_local_environment",
        lambda *_args: {
            "DATABASE_URL": "postgresql+asyncpg://u:p@postgres:5432/nexus",
            "OBJECT_STORE_ENDPOINT": "http://minio:9000",
            "NEXUS_POSTGRES_HOST_PORT": "58000",
            "NEXUS_MINIO_HOST_PORT": "59000",
        },
    )

    environment = loop.load_agent_paper_service_environment(tmp_path, {})

    assert environment["DATABASE_URL"] == ("postgresql+asyncpg://u:p@127.0.0.1:58000/nexus")
    assert environment["OBJECT_STORE_ENDPOINT"] == "http://127.0.0.1:59000"


def explicit_service_config(tmp_path: Path) -> Path:
    (tmp_path / "infra").mkdir()
    (tmp_path / "infra/compose.yaml").touch()
    (tmp_path / ".gitignore").write_text("infra/.env*\n")
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True, capture_output=True)
    env_file = tmp_path / "infra/.env.service"
    env_file.write_text(
        "\n".join(f"{key}={value}" for key, value in service_ready_environment().items())
    )
    (tmp_path / "infra/.env.local").write_text("NEXUS_AGENT_PAPER_CYCLE_ENABLED=false\n")
    return env_file


def test_explicit_config_cli_preflight_and_runtime_ignore_business_process_overrides(
    monkeypatch,
    tmp_path,
    capsys,
):
    env_file = explicit_service_config(tmp_path)
    for name, value in {
        "NEXUS_AGENT_PAPER_CYCLE_ENABLED": "false",
        "NEXUS_AGENT_PAPER_ACCOUNT_ID": str(UUID(int=99)),
        "AGENT_RUNTIME_MODE": "responses",
        "DATABASE_URL": "postgresql+asyncpg://wrong/other",
        "ALPACA_API_KEY_ID": "process-canary",
        "FRED_API_KEY": "process-only-canary",
        "NEXUS_RELEASE_REVISION": "a" * 40,
    }.items():
        monkeypatch.setenv(name, value)
    seen = []

    def preflight(environment, *, repo_root):
        seen.append("preflight")
        assert repo_root == tmp_path
        assert environment["DATABASE_URL"] == enabled_environment()["DATABASE_URL"]
        assert environment["ALPACA_API_KEY_ID"] == "alpaca-key"
        assert "FRED_API_KEY" not in environment
        assert environment["NEXUS_RELEASE_REVISION"] == "a" * 40
        return {"status": "ready"}

    async def runtime(settings, *, account_id, repo_root, env_file):
        seen.append("runtime")
        assert repo_root == tmp_path and env_file == tmp_path / "infra/.env.service"
        assert account_id == UUID(int=1)
        assert settings.database_url == enabled_environment()["DATABASE_URL"]
        assert settings.agent_paper_cycle_enabled
        assert settings.agent_runtime_mode.value == "codex_sdk"
        assert settings.release_revision == "a" * 40
        return A.STOP_REQUESTED

    monkeypatch.setattr(loop, "agent_paper_service_preflight", preflight)
    monkeypatch.setattr(loop, "run_local_agent_paper_loop", runtime)
    args = ["--repo-root", str(tmp_path), "--env-file", str(env_file)]
    assert loop.main([*args, "--service-preflight"]) == 0
    assert loop.main(args) == 0
    assert seen == ["preflight", "runtime"]
    assert "canary" not in capsys.readouterr().out


@pytest.mark.parametrize("invalid", ["missing", "tracked", "symlink", "outside", "not_ignored"])
@pytest.mark.parametrize("action", [[], ["--service-preflight"], ["--service-status"]])
def test_explicit_config_rejected_before_any_business_or_codex_access(
    monkeypatch,
    tmp_path,
    capsys,
    invalid,
    action,
):
    env_file = explicit_service_config(tmp_path)
    if invalid == "missing":
        env_file.unlink()
    elif invalid == "tracked":
        subprocess.run(["git", "-C", str(tmp_path), "add", "-f", str(env_file)], check=True)
    elif invalid == "symlink":
        target = tmp_path / "infra/.env.target"
        env_file.rename(target)
        env_file.symlink_to(target)
    elif invalid == "outside":
        env_file = tmp_path.parent / f"{tmp_path.name}.env"
        env_file.write_text("CANARY=private-config-canary")
    else:
        (tmp_path / ".gitignore").write_text("")

    def unexpected(*args, **kwargs):
        pytest.fail("invalid config must fence Codex, database and producers")

    for name in (
        "sdk_status",
        "create_async_engine",
        "run_local_agent_paper_loop",
        "agent_paper_service_preflight",
    ):
        monkeypatch.setattr(loop, name, unexpected)
    assert loop.main(["--repo-root", str(tmp_path), "--env-file", str(env_file), *action]) == 1
    assert "private-config-canary" not in capsys.readouterr().out


def test_explicit_loop_reinspection_and_action_keep_registered_config(monkeypatch, tmp_path):
    env_file = explicit_service_config(tmp_path)
    monkeypatch.setenv("NEXUS_AGENT_PAPER_CYCLE_ENABLED", "false")
    seen = []

    @contextmanager
    def isolated_lock():
        yield

    async def model_ready():
        return None

    async def initial(_settings):
        return CALENDAR_AUTHORITY_ID

    async def inspect(settings, **kwargs):
        assert settings.agent_paper_cycle_enabled
        assert settings.database_url == enabled_environment()["DATABASE_URL"]
        seen.append("inspect")
        return snapshot()

    async def inspect_evaluation(_settings, **_kwargs):
        return None

    async def execute(settings, *, env_file, **kwargs):
        assert env_file == tmp_path / "infra/.env.service"
        seen.append("execute")

    async def run_loop(*, inspect, execute, **kwargs):
        snap = await inspect()
        await execute(A.TRIGGER, snap)
        return A.STOP_REQUESTED

    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker_async", model_ready)
    monkeypatch.setattr(loop, "acquire_agent_paper_lock", lambda: isolated_lock())
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", initial)
    monkeypatch.setattr(loop, "inspect_agent_paper_loop", inspect)
    monkeypatch.setattr(loop, "inspect_agent_version_evaluation_loop", inspect_evaluation)
    monkeypatch.setattr(loop, "execute_agent_paper_loop_action", execute)
    monkeypatch.setattr(loop, "run_foreground_loop", run_loop)
    result = asyncio.run(
        loop.run_local_agent_paper_loop(
            loop.EngineSettings(database_url=enabled_environment()["DATABASE_URL"]),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            env_file=env_file,
        )
    )
    assert result == A.STOP_REQUESTED
    assert seen == ["inspect", "execute"]


def test_waiting_evaluation_does_not_hide_normal_cycle_inspection(monkeypatch, tmp_path):
    env_file = explicit_service_config(tmp_path)
    normal = snapshot()
    evaluation = loop.AgentPaperLoopSnapshot(
        now=normal.now,
        calendar_authority_id=CALENDAR_AUTHORITY_ID,
        evaluation_id=UUID(int=40),
        evaluation_slot_at=normal.now + timedelta(minutes=5),
        cycle_status="evaluation_waiting",
    )
    inspected = []

    @contextmanager
    def isolated_lock():
        yield

    async def initial(_settings):
        return CALENDAR_AUTHORITY_ID

    async def inspect_normal(_settings, **_kwargs):
        inspected.append("normal")
        return normal

    async def inspect_evaluation(_settings, **_kwargs):
        inspected.append("evaluation")
        return evaluation

    async def run_loop(*, inspect, **_kwargs):
        selected = await inspect()
        assert selected is normal
        return A.STOP_REQUESTED

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", lambda: isolated_lock())
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", initial)
    monkeypatch.setattr(loop, "inspect_agent_paper_loop", inspect_normal)
    monkeypatch.setattr(loop, "inspect_agent_version_evaluation_loop", inspect_evaluation)
    monkeypatch.setattr(loop, "run_foreground_loop", run_loop)

    result = asyncio.run(
        loop.run_local_agent_paper_loop(
            loop.EngineSettings(database_url=enabled_environment()["DATABASE_URL"]),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            env_file=env_file,
        )
    )

    assert result == A.STOP_REQUESTED
    assert inspected == ["evaluation", "normal"]


@pytest.mark.parametrize(
    "evaluation_status",
    ["evaluation_pending", "researching", "evaluation_performance_due", "evaluation_complete"],
)
def test_due_evaluation_keeps_priority_over_normal_cycle(monkeypatch, tmp_path, evaluation_status):
    env_file = explicit_service_config(tmp_path)
    evaluation = loop.AgentPaperLoopSnapshot(
        now=NOW,
        calendar_authority_id=CALENDAR_AUTHORITY_ID,
        evaluation_id=UUID(int=40),
        evaluation_slot_at=NOW,
        cycle_status=evaluation_status,
    )

    @contextmanager
    def isolated_lock():
        yield

    async def initial(_settings):
        return CALENDAR_AUTHORITY_ID

    async def inspect_evaluation(_settings, **_kwargs):
        return evaluation

    async def inspect_normal(*_args, **_kwargs):
        raise AssertionError("a due evaluation keeps the existing priority")

    async def run_loop(*, inspect, **_kwargs):
        selected = await inspect()
        assert selected is evaluation
        return A.STOP_REQUESTED

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", lambda: isolated_lock())
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", initial)
    monkeypatch.setattr(loop, "inspect_agent_paper_loop", inspect_normal)
    monkeypatch.setattr(loop, "inspect_agent_version_evaluation_loop", inspect_evaluation)
    monkeypatch.setattr(loop, "run_foreground_loop", run_loop)

    result = asyncio.run(
        loop.run_local_agent_paper_loop(
            loop.EngineSettings(database_url=enabled_environment()["DATABASE_URL"]),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            env_file=env_file,
        )
    )

    assert result == A.STOP_REQUESTED


@pytest.mark.parametrize(
    "normal_wait",
    [A.WAIT_FOR_SLOT, A.WAIT_FOR_SESSION, A.WAIT_FOR_MARKET],
)
def test_waiting_evaluation_is_reinspected_before_normal_wait_deadline(
    monkeypatch, tmp_path, normal_wait
):
    monkeypatch.setattr(loop, "read_initial_probe_pause", lambda *_: asyncio.sleep(0, result=False))
    from nexus.ops import manual_paper_host

    async def no_manual_close(_settings, *, snapshot, **_kwargs):
        return snapshot

    monkeypatch.setattr(manual_paper_host, "inspect_manual_close", no_manual_close)
    env_file = explicit_service_config(tmp_path)
    started_at = NOW + timedelta(minutes=6)
    current = [started_at]
    evaluation_slot = started_at + timedelta(seconds=30)
    normal_deadline = started_at + timedelta(minutes=5)
    actions = []
    sleeps = []

    @contextmanager
    def isolated_lock():
        yield

    async def initial(_settings):
        return CALENDAR_AUTHORITY_ID

    async def inspect_evaluation(_settings, **_kwargs):
        return loop.AgentPaperLoopSnapshot(
            now=current[0],
            calendar_authority_id=CALENDAR_AUTHORITY_ID,
            evaluation_id=UUID(int=40),
            evaluation_slot_at=evaluation_slot,
            cycle_status=(
                "evaluation_waiting" if current[0] < evaluation_slot else "evaluation_pending"
            ),
        )

    async def inspect_normal(_settings, **_kwargs):
        if normal_wait == A.WAIT_FOR_SLOT:
            return snapshot(
                now=current[0],
                cycle_id=UUID(int=41),
                cycle_status="completed",
                cycle_slot_at=loop.floor_decision_slot(current[0]),
            )
        if normal_wait == A.WAIT_FOR_MARKET:
            return snapshot(
                now=current[0],
                cycle_id=UUID(int=41),
                cycle_status="awaiting_market",
                has_open_order=True,
                order_id=UUID(int=42),
                market_window_end_at=normal_deadline,
            )
        return snapshot(
            now=current[0],
            decision_window_start_at=NOW,
            decision_window_end_at=NOW + timedelta(hours=6),
            next_decision_window_start_at=NOW + timedelta(days=1),
        )

    async def execute(_settings, *, action, **_kwargs):
        actions.append(action)
        assert action == A.ADVANCE_EVALUATION
        return A.STOP_REQUESTED

    async def heartbeat(*_args, **_kwargs):
        return None

    async def sleep(seconds):
        sleeps.append(seconds)
        current[0] += timedelta(seconds=seconds)

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", lambda: isolated_lock())
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", initial)
    monkeypatch.setattr(loop, "inspect_agent_paper_loop", inspect_normal)
    monkeypatch.setattr(loop, "inspect_agent_version_evaluation_loop", inspect_evaluation)
    monkeypatch.setattr(loop, "execute_agent_paper_loop_action", execute)
    monkeypatch.setattr(loop, "heartbeat_agent_paper_loop", heartbeat)

    result = asyncio.run(
        loop.run_local_agent_paper_loop(
            loop.EngineSettings(database_url=enabled_environment()["DATABASE_URL"]),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            env_file=env_file,
            sleep=sleep,
            clock=lambda: current[0],
            monotonic=lambda: (current[0] - started_at).total_seconds(),
        )
    )

    assert result == A.STOP_REQUESTED
    assert actions == [A.ADVANCE_EVALUATION]
    assert sum(sleeps) == pytest.approx(30)
    assert current[0] < normal_deadline


def test_host_suspend_reinspects_wall_clock_schedule_before_stale_monotonic_deadline(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(loop, "read_initial_probe_pause", lambda *_: asyncio.sleep(0, result=False))
    env_file = explicit_service_config(tmp_path)
    started_at = datetime(2026, 9, 18, 17, 0, tzinfo=UTC)
    normal_slot = datetime(2026, 9, 21, 14, 0, tzinfo=UTC)
    evaluation_slot = normal_slot + timedelta(minutes=5)
    current = [started_at]
    monotonic_elapsed = [0.0]
    sleeps = []
    actions = []

    @contextmanager
    def isolated_lock():
        yield

    async def initial(_settings):
        return CALENDAR_AUTHORITY_ID

    async def inspect_evaluation(_settings, **_kwargs):
        return loop.AgentPaperLoopSnapshot(
            now=current[0],
            calendar_authority_id=CALENDAR_AUTHORITY_ID,
            evaluation_id=UUID(int=40),
            evaluation_slot_at=evaluation_slot,
            cycle_status=(
                "evaluation_waiting" if current[0] < evaluation_slot else "evaluation_pending"
            ),
        )

    async def inspect_normal(_settings, **_kwargs):
        return snapshot(
            now=current[0],
            decision_window_start_at=normal_slot,
            decision_window_end_at=normal_slot + timedelta(hours=6),
            next_decision_window_start_at=normal_slot + timedelta(days=1),
        )

    async def execute(_settings, *, action, **_kwargs):
        actions.append(action)
        assert action == A.CLOSE_INCOMPLETE_EVALUATION
        return A.STOP_REQUESTED

    async def heartbeat(*_args, **_kwargs):
        return None

    async def sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) > 1:
            raise AssertionError("host must reinspect after resuming from suspend")
        monotonic_elapsed[0] += seconds
        current[0] = evaluation_slot + timedelta(minutes=5)

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", lambda: isolated_lock())
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", initial)
    monkeypatch.setattr(loop, "inspect_agent_paper_loop", inspect_normal)
    monkeypatch.setattr(loop, "inspect_agent_version_evaluation_loop", inspect_evaluation)
    monkeypatch.setattr(loop, "execute_agent_paper_loop_action", execute)
    monkeypatch.setattr(loop, "heartbeat_agent_paper_loop", heartbeat)

    result = asyncio.run(
        loop.run_local_agent_paper_loop(
            loop.EngineSettings(database_url=enabled_environment()["DATABASE_URL"]),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            env_file=env_file,
            sleep=sleep,
            clock=lambda: current[0],
            monotonic=lambda: monotonic_elapsed[0],
        )
    )

    assert result == A.STOP_REQUESTED
    assert actions == [A.CLOSE_INCOMPLETE_EVALUATION]
    assert sleeps == [pytest.approx(15)]


@pytest.mark.asyncio
@pytest.mark.parametrize("lease_delta", [None, -1, 40])
async def test_resume_classifies_proved_settled_synthesis_output_failure(
    monkeypatch, tmp_path, lease_delta
):
    from unittest.mock import AsyncMock

    from nexus.paper.agent_cycle_models import AgentPaperCycleResult

    cycle_id = UUID(int=41)
    account_id = UUID(int=1)
    settings = loop.EngineSettings()
    result = AgentPaperCycleResult(
        cycle_id=cycle_id,
        status="unavailable",
        result_code="PORTFOLIO_SYNTHESIS_UNAVAILABLE",
        replayed=False,
    )
    resume = AsyncMock(return_value=result)
    proof = settled_output_proof(NOW + timedelta(seconds=lease_delta)) if lease_delta else None
    read = AsyncMock(return_value=proof)
    monkeypatch.setattr(loop, "resolve_formal_host_cycle_profile", AsyncMock(return_value=True))
    monkeypatch.setattr(loop, "resume_once", resume)
    monkeypatch.setattr(loop, "read_settled_synthesis_failure", read)
    execution = loop.execute_agent_paper_loop_action(
        settings,
        account_id=account_id,
        repo_root=tmp_path,
        action=A.RESUME,
        snapshot=snapshot(
            cycle_id=cycle_id, cycle_status="researching", research_job_status="succeeded"
        ),
    )
    if lease_delta == -1:
        assert await execution is None
    elif lease_delta == 40:
        with pytest.raises(loop.SettledSynthesisLeasePending) as pending:
            await execution
        assert pending.value.proof == proof
    else:
        with pytest.raises(loop.ClosedSynthesisTimeout, match="PORTFOLIO_SYNTHESIS_UNAVAILABLE"):
            await execution
    resume.assert_awaited_once()
    read.assert_awaited_once_with(settings, account_id=account_id, cycle_id=cycle_id)


def settled_output_proof(expiry):
    from nexus.paper.synthesis_usage_acceptance import SettledSynthesisOutputFailure

    return SettledSynthesisOutputFailure(
        UUID(int=41), UUID(int=42), UUID(int=43), expiry, "b" * 64, NOW
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("supervised", [False, True])
@pytest.mark.parametrize("failed_stage", [None, "hold_write", "release_reproof"])
async def test_settled_synthesis_keeps_same_heartbeat_without_dispatch(failed_stage, supervised):
    proof = settled_output_proof(NOW + timedelta(seconds=40))
    now = NOW
    calls, pulses, ordinary, restricted, holds, releases = [], [], [], [], [], []

    async def inspect():
        assert not holds or releases == [proof.lease_expires_at]
        return snapshot(
            now=now,
            cycle_id=proof.cycle_id,
            cycle_status="unavailable" if releases else "researching",
            cycle_slot_at=NOW,
            research_job_status=None if releases else "succeeded",
        )

    async def execute(action, before):
        calls.append((action, now))
        assert len(calls) == 1
        raise loop.SettledSynthesisLeasePending(proof)

    async def record_hold(failure):
        assert failure is proof
        holds.append(now)
        if failed_stage == "hold_write":
            raise ValueError("HOST_READ_PROBE_STATE_INVALID")
        return True

    async def release():
        releases.append(now)
        assert not restricted
        assert all(start <= NOW for start in ordinary)
        if failed_stage == "release_reproof":
            raise ValueError("HOST_READ_PROBE_STATE_INVALID")
        return True

    async def heartbeat(seen_at):
        pulses.append(seen_at)

    async def sleep(seconds):
        nonlocal now
        now += timedelta(seconds=seconds)

    result = await loop.run_foreground_loop(
        supervised=supervised,
        inspect=inspect,
        execute=execute,
        sleep=sleep,
        heartbeat=heartbeat,
        clock=lambda: now,
        monotonic=lambda: (now - NOW).total_seconds(),
        kick_monitor=ordinary.append,
        kick_restricted_monitor=restricted.append,
        record_settled_synthesis_hold=record_hold,
        release_settled_synthesis_hold=release,
        wake_for_pending_work=lambda: asyncio.sleep(0, result=False),
        shutdown_requested=lambda: len(ordinary) > 1,
    )

    assert holds == [NOW] and restricted == []
    assert A.RESUME == calls[0][0]
    if failed_stage != "hold_write":
        assert releases == [proof.lease_expires_at]
        expected = [0, 7.5, 15, 22.5, 30, 37.5, 40] if supervised else [0, 15, 30, 40]
        assert sorted({at for at in pulses if at <= proof.lease_expires_at}) == [
            NOW + timedelta(seconds=offset) for offset in expected
        ]
    else:
        assert releases == []
    if failed_stage is None:
        assert result == A.STOP_REQUESTED
        assert calls == [(A.RESUME, NOW)]
        assert ordinary == [NOW, proof.lease_expires_at + timedelta(seconds=15)]
    else:
        assert result == A.STOP_RESULT_UNKNOWN and len(calls) == 1
        assert ordinary == [NOW]


@pytest.mark.asyncio
@pytest.mark.parametrize("stall", ["no_heartbeat", "clock_frozen", "release_busy"])
async def test_settled_synthesis_wait_cannot_outlive_its_supervision(stall):
    proof = settled_output_proof(NOW + timedelta(seconds=40))
    monotonic = 0.0
    ordinary, restrictions, releases = [], [], []

    def clock():
        return NOW if stall == "clock_frozen" else NOW + timedelta(seconds=monotonic)

    async def inspect():
        return snapshot(
            now=clock(),
            cycle_id=proof.cycle_id,
            cycle_status="researching",
            research_job_status="succeeded",
        )

    async def execute(action, _before):
        assert action == A.RESUME
        raise loop.SettledSynthesisLeasePending(proof)

    async def heartbeat(at):
        if stall == "no_heartbeat" and at > NOW:
            raise TimeoutError

    async def sleep(seconds):
        nonlocal monotonic
        monotonic += seconds
        assert monotonic <= 60

    async def release():
        releases.append(clock())
        return False

    result = await loop.run_foreground_loop(
        inspect=inspect,
        execute=execute,
        sleep=sleep,
        heartbeat=heartbeat,
        clock=clock,
        monotonic=lambda: monotonic,
        kick_monitor=ordinary.append,
        kick_restricted_monitor=restrictions.append,
        record_settled_synthesis_hold=lambda _: asyncio.sleep(0, result=True),
        release_settled_synthesis_hold=release,
    )

    assert result == A.STOP_RESULT_UNKNOWN
    assert ordinary == [NOW] and restrictions == []
    if stall == "release_busy":
        assert releases[0] == proof.lease_expires_at
        assert monotonic <= 55
    else:
        assert not releases


@pytest.mark.asyncio
@pytest.mark.parametrize("confirmed", [True, False])
async def test_closed_synthesis_timeout_holds_dispatch_before_waiting_for_sec(confirmed):
    cycle_id = UUID(int=41)
    now = NOW
    calls = []
    pulses = []
    ordinary = []
    restricted = []
    advances = []

    async def inspect():
        return snapshot(
            now=now, cycle_id=cycle_id, cycle_status="researching", research_job_status="succeeded"
        )

    async def execute(action, before):
        calls.append(action)
        assert before.cycle_id == cycle_id
        raise loop.ClosedSynthesisTimeout(cycle_id)

    async def record_hold(identity):
        assert identity == cycle_id
        if not confirmed:
            raise ValueError("HOST_READ_PROBE_STATE_INVALID")

    async def advance(seen_at):
        advances.append(seen_at)
        return len(advances) >= 2

    async def heartbeat(seen_at):
        pulses.append(seen_at)

    async def sleep(seconds):
        nonlocal now
        now += timedelta(seconds=seconds)

    result = await loop.run_foreground_loop(
        inspect=inspect,
        execute=execute,
        sleep=sleep,
        heartbeat=heartbeat,
        clock=lambda: now,
        kick_monitor=ordinary.append,
        kick_restricted_monitor=restricted.append,
        record_synthesis_hold=record_hold,
        advance_synthesis_hold=advance,
        shutdown_requested=lambda: len(restricted) == 2,
    )

    assert calls == [A.RESUME] and ordinary == [NOW]
    if confirmed:
        assert result == A.STOP_REQUESTED
        assert len(pulses) >= 4
        assert restricted == advances[1:] and len(restricted) == 2
    else:
        assert result == A.STOP_RESULT_UNKNOWN
        assert advances == restricted == []


def test_running_normal_action_finishes_before_due_evaluation_is_selected(monkeypatch, tmp_path):
    monkeypatch.setattr(loop, "read_initial_probe_pause", lambda *_: asyncio.sleep(0, result=False))
    env_file = explicit_service_config(tmp_path)
    current = [NOW]
    evaluation_slot = NOW + timedelta(seconds=5)
    actions = []

    @contextmanager
    def isolated_lock():
        yield

    async def initial(_settings):
        return CALENDAR_AUTHORITY_ID

    async def inspect_evaluation(_settings, **_kwargs):
        return loop.AgentPaperLoopSnapshot(
            now=current[0],
            calendar_authority_id=CALENDAR_AUTHORITY_ID,
            evaluation_id=UUID(int=40),
            evaluation_slot_at=evaluation_slot,
            cycle_status=(
                "evaluation_waiting" if current[0] < evaluation_slot else "evaluation_pending"
            ),
        )

    async def inspect_normal(_settings, **_kwargs):
        return snapshot(
            now=current[0],
            cycle_id=UUID(int=41),
            cycle_status="researching",
            research_job_id=UUID(int=42),
            research_job_status="succeeded",
        )

    async def execute(_settings, *, action, **_kwargs):
        actions.append(action)
        if action == A.RESUME:
            current[0] += timedelta(seconds=6)
            return None
        assert action == A.ADVANCE_EVALUATION
        return A.STOP_REQUESTED

    async def heartbeat(*_args, **_kwargs):
        return None

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", lambda: isolated_lock())
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", initial)
    monkeypatch.setattr(loop, "inspect_agent_paper_loop", inspect_normal)
    monkeypatch.setattr(loop, "inspect_agent_version_evaluation_loop", inspect_evaluation)
    monkeypatch.setattr(loop, "execute_agent_paper_loop_action", execute)
    monkeypatch.setattr(loop, "heartbeat_agent_paper_loop", heartbeat)

    result = asyncio.run(
        loop.run_local_agent_paper_loop(
            loop.EngineSettings(database_url=enabled_environment()["DATABASE_URL"]),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            env_file=env_file,
            clock=lambda: current[0],
            monotonic=lambda: (current[0] - NOW).total_seconds(),
        )
    )

    assert result == A.STOP_REQUESTED
    assert actions == [A.RESUME, A.ADVANCE_EVALUATION]


@pytest.mark.parametrize("action", [A.TRIGGER, A.COLLECT_WINDOW, A.RUN_RESEARCH_JOB])
def test_explicit_action_uses_registered_config_through_product_boundary(
    monkeypatch,
    tmp_path,
    action,
    codex_model_ready,
):
    env_file = explicit_service_config(tmp_path)
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://wrong/other")
    monkeypatch.setenv("ALPACA_API_KEY_ID", "wrong-key")
    monkeypatch.setenv("OPENAI_API_KEY", "process-only-canary")
    observed = []

    async def producer(settings, *args, **kwargs):
        assert settings.release_revision == "a" * 40
        assert settings.database_url == enabled_environment()["DATABASE_URL"]
        assert settings.openai_api_key is None
        if action != A.RUN_RESEARCH_JOB:
            assert settings.alpaca_key.get_secret_value() == "alpaca-key"
        if action == A.COLLECT_WINDOW:
            assert kwargs["process_environment"]["NEXUS_SCHWAB_APP_KEY"] == "schwab-key"
        observed.append(action)
        return "prepared" if action == A.TRIGGER else True

    monkeypatch.setattr(loop, "prepare_prior_daily_once", producer)
    monkeypatch.setattr(loop, "collect_window_once", producer)
    monkeypatch.setattr(loop, "run_cycle_job_once", producer)
    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(release_revision="a" * 40),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            env_file=env_file,
            action=action,
            snapshot=snapshot(
                cycle_id=UUID(int=2),
                research_job_id=UUID(int=3),
                **({"instrument_id": UUID(int=4)} if action == A.COLLECT_WINDOW else {}),
            ),
        )
    )
    assert result is None
    assert observed == [action]


@pytest.mark.parametrize("action", [A.TRIGGER, A.TRIGGER_MANUAL])
@pytest.mark.parametrize("explicit_file", [True, False])
def test_trigger_preserves_managed_worker_identity_after_reload(
    monkeypatch, tmp_path, action, explicit_file
):
    from nexus.ops import manual_paper_host

    path = explicit_service_config(tmp_path)
    with path.open("a") as stream:
        stream.write("\nNEXUS_AGENT_PAPER_MANUAL_ENABLED=true\n")
        stream.write(f"NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID={UUID(int=8)}\n")
    revision = "a" * 40
    host = loop._FileEngineSettings.model_validate(
        loop.load_agent_paper_service_environment(
            tmp_path, {"NEXUS_RELEASE_REVISION": revision}, env_file=path
        )
    )
    if not explicit_file:
        for key, value in loop.load_agent_paper_service_environment(
            tmp_path, {}, env_file=path
        ).items():
            monkeypatch.setenv(key, value)
    monkeypatch.setenv("NEXUS_RELEASE_REVISION", "b" * 40)
    account = UUID(int=1)
    worker = f"agent-paper-loop-{UUID(int=3)}"

    def identity(settings):
        return loop.agent_paper_host_identity(settings, worker_id=worker, account_id=account)

    expected = identity(host)
    assert ":manual:" in expected[0]
    observed = []

    async def trigger(current, request, **kwargs):
        observed.append(identity(current))

    async def manual(original, current, **kwargs):
        assert original is host
        observed.append(identity(current))

    monkeypatch.setattr(loop, "trigger_once", trigger)
    monkeypatch.setattr(manual_paper_host, "dispatch_manual_request", manual)
    state = (
        snapshot()
        if action == A.TRIGGER
        else snapshot(
            now=NOW + timedelta(minutes=10),
            manual_pending_request_id=UUID(int=4),
            manual_pending_status="queued",
        )
    )
    assert loop.choose_loop_action(state) == action
    asyncio.run(
        loop.execute_agent_paper_loop_action(
            host,
            account_id=account,
            repo_root=tmp_path,
            env_file=path if explicit_file else None,
            action=action,
            snapshot=state,
        )
    )
    assert observed == [expected]


def test_explicit_trigger_forwards_registered_schwab_config_after_prerequisites(
    monkeypatch, tmp_path
):
    env_file = explicit_service_config(tmp_path)
    seen = []

    async def ready(current, *args, **kwargs):
        assert current.release_revision == "a" * 40
        return "ready"

    async def trigger(settings, request, *, process_environment, **kwargs):
        assert settings.release_revision == "a" * 40
        assert process_environment["NEXUS_SCHWAB_APP_KEY"] == "schwab-key"
        assert process_environment["NEXUS_SCHWAB_APP_SECRET"] == "schwab-secret"
        seen.append(request.account_id)

    async def unexpected_model_preflight():
        raise AssertionError("trigger only persists cycle and Job; it must not require model login")

    monkeypatch.setattr(loop, "prepare_prior_daily_once", ready)
    monkeypatch.setattr(loop, "prepare_macro_once", ready)
    monkeypatch.setattr(loop, "prepare_current_trends_once", ready)
    monkeypatch.setattr(loop, "trigger_once", trigger)
    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker_async", unexpected_model_preflight)
    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(release_revision="a" * 40),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            action=A.TRIGGER,
            snapshot=snapshot(),
            env_file=env_file,
        )
    )
    assert result is None and seen == [UUID(int=1)]


def test_preflight_cannot_fill_missing_schwab_config_from_default_file(monkeypatch, tmp_path):
    explicit_service_config(tmp_path)
    (tmp_path / "infra/.env.local").write_text("NEXUS_SCHWAB_APP_KEY=default-key\n")
    environment = service_ready_environment()
    environment.pop("NEXUS_SCHWAB_APP_KEY")
    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker", lambda: None)
    result = loop.agent_paper_service_preflight(environment, repo_root=tmp_path, now=NOW)
    assert "AGENT_PAPER_SCHWAB_APP_CONFIG_INVALID" in result["blocking_codes"]


@pytest.mark.parametrize("action", [A.TRIGGER, A.COLLECT_WINDOW])
def test_explicit_action_missing_schwab_config_never_falls_back(monkeypatch, tmp_path, action):
    env_file = explicit_service_config(tmp_path)
    environment = service_ready_environment()
    environment.pop("NEXUS_SCHWAB_APP_KEY")
    env_file.write_text("\n".join(f"{name}={value}" for name, value in environment.items()))
    (tmp_path / "infra/.env.local").write_text("NEXUS_SCHWAB_APP_KEY=default-key\n")

    async def unexpected(*args, **kwargs):
        pytest.fail("missing registered config must fence all producers")

    monkeypatch.setattr(loop, "prepare_prior_daily_once", unexpected)
    monkeypatch.setattr(loop, "collect_window_once", unexpected)
    with pytest.raises(ValueError, match="^AGENT_PAPER_SCHWAB_APP_CONFIG_INVALID$"):
        asyncio.run(
            loop.execute_agent_paper_loop_action(
                loop.EngineSettings(),
                account_id=UUID(int=1),
                repo_root=tmp_path,
                action=action,
                snapshot=snapshot(
                    cycle_id=UUID(int=2),
                    **({"instrument_id": UUID(int=4)} if action == A.COLLECT_WINDOW else {}),
                ),
                env_file=env_file,
            )
        )


@pytest.mark.parametrize("explicit_file", [False, True])
@pytest.mark.parametrize("dispatch_delay", [0, 300])
def test_local_loop_reinspection_uses_service_environment_loader(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
    explicit_file: bool,
    dispatch_delay: int,
) -> None:
    environment = enabled_environment()
    environment["NEXUS_RELEASE_REVISION"] = "b" * 40
    service_loads: list[object] = []
    monitor_calls: list[object] = []
    prepared: list[datetime] = []
    current = NOW

    async def prepare_monitor(settings, **kwargs):
        prepared.append(kwargs["scheduled_at"])
        return {"status": "refreshed"}

    async def after_scan(*args, **kwargs):
        pass

    async def scan_monitor(settings, **kwargs):
        # This test isolates ordinary reinspection. The new scan's protected
        # reload and scope checks are exercised in test_monitor_host_wiring.
        assert kwargs["account_id"] == UUID(int=1)
        assert kwargs["calendar_authority_id"] == CALENDAR_AUTHORITY_ID
        assert kwargs["env_file"] == (tmp_path / "service.env" if explicit_file else None)
        monitor_calls.append(kwargs["scheduled_at"])
        return {"status": "scanned"}

    from nexus.ops import research_monitor

    monkeypatch.setattr(research_monitor, "scan_host_once", scan_monitor)
    monkeypatch.setattr(research_monitor, "refresh_host_observations", prepare_monitor)
    monkeypatch.setattr(research_monitor, "prepare_host_first_bucket_research", after_scan)

    @contextmanager
    def isolated_lock():
        yield

    def load_service(repo_root, process_environment, **kwargs):
        assert repo_root == tmp_path
        assert kwargs == ({"env_file": tmp_path / "service.env"} if explicit_file else {})
        service_loads.append(process_environment)
        return environment

    async def inspect(_settings, *, account_id, expected_calendar_authority_id, candidate=None):
        assert _settings.release_revision == "a" * 40
        assert account_id == UUID(int=1)
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return snapshot()

    async def inspect_evaluation(_settings, **_kwargs):
        return None

    async def select_initial(_settings):
        return CALENDAR_AUTHORITY_ID

    async def run_loop(*, inspect, heartbeat, kick_monitor, **_kwargs):
        nonlocal current
        await inspect()
        await inspect()
        await heartbeat(NOW)
        current = NOW + timedelta(seconds=dispatch_delay)
        kick_monitor(NOW)
        return A.STOP_SESSION_CLOSED

    async def record_heartbeat(settings, **kwargs):
        assert settings.release_revision == "a" * 40
        assert kwargs["account_id"] == UUID(int=1)

    async def model_ready() -> None:
        return None

    monkeypatch.setattr(loop, "load_agent_paper_service_environment", load_service)
    monkeypatch.setattr(loop, "acquire_agent_paper_lock", lambda: isolated_lock())
    monkeypatch.setattr(
        loop,
        "load_local_environment",
        lambda *_args: (_ for _ in ()).throw(
            AssertionError("the loop must not reload unlocalized Compose endpoints")
        ),
    )
    monkeypatch.setattr(loop, "inspect_agent_paper_loop", inspect)
    monkeypatch.setattr(loop, "inspect_agent_version_evaluation_loop", inspect_evaluation)
    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker_async", model_ready)
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", select_initial)
    monkeypatch.setattr(loop, "run_foreground_loop", run_loop)
    monkeypatch.setattr(loop, "heartbeat_agent_paper_loop", record_heartbeat)

    result = asyncio.run(
        loop.run_local_agent_paper_loop(
            loop.EngineSettings(
                database_url=environment["DATABASE_URL"], release_revision="a" * 40
            ),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            clock=lambda: current,
            **({"env_file": tmp_path / "service.env"} if explicit_file else {}),
        )
    )

    assert prepared == monitor_calls == ([NOW] if dispatch_delay == 0 else [])
    assert result == A.STOP_SESSION_CLOSED
    assert service_loads == ([{}, {}] if explicit_file else [os.environ, os.environ])


def test_service_preflight_aggregates_safe_blockers_without_external_requests(
    tmp_path,
) -> None:
    result = loop.agent_paper_service_preflight({}, repo_root=tmp_path, now=NOW)

    assert result == {
        "status": "blocked",
        "execution_locked": True,
        "external_requests": 0,
        "blocking_codes": [
            "AGENT_PAPER_ACCOUNT_INVALID",
            "AGENT_PAPER_CYCLE_DISABLED",
            "AGENT_PAPER_ENGINE_CONFIG_INVALID",
            "AGENT_PAPER_MARKET_SOURCE_CONFIG_REQUIRED",
            "AGENT_PAPER_MODEL_CONFIG_REQUIRED",
            "AGENT_PAPER_OUTPUT_DIRECTORY_INVALID",
            "AGENT_PAPER_SCHWAB_APP_CONFIG_INVALID",
            "SCHWAB_OAUTH_TOKEN_STORE_INVALID",
        ],
        "optional_codes": ["AGENT_PAPER_FRED_OPTIONAL_UNCONFIGURED"],
        "normal_cycle_status": "blocked",
        "normal_cycle_blocking_codes": ["CANDIDATE_BATCH_REQUIRED"],
    }


def test_service_preflight_accepts_complete_local_configuration(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    output_directory = tmp_path / ".secrets" / "nexus-agent-paper"
    output_directory.mkdir(parents=True, mode=0o700)
    output_directory.chmod(0o700)
    monkeypatch.setattr(loop, "load_schwab_app_config", lambda *_args: object())
    monkeypatch.setattr(loop, "load_schwab_token", lambda *_args: object())
    monkeypatch.setattr(
        loop,
        "require_live_schwab_access_token",
        lambda *_args, **_kwargs: "access-token-canary",
    )
    monkeypatch.setattr(loop, "_schwab_token_store_writable", lambda *_args: True)
    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker", lambda: None)
    environment = service_ready_environment() | {"FRED_API_KEY": "fred-secret"}

    assert loop.agent_paper_service_preflight(environment, repo_root=tmp_path, now=NOW) == {
        "status": "ready",
        "execution_locked": True,
        "external_requests": 0,
        "blocking_codes": [],
        "optional_codes": [],
        "normal_cycle_status": "requires_batch_validation",
        "normal_cycle_blocking_codes": [],
    }


def test_service_startup_preflight_defers_dynamic_model_and_market_readiness(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    output_directory = tmp_path / ".secrets" / "nexus-agent-paper"
    output_directory.mkdir(parents=True, mode=0o700)
    output_directory.chmod(0o700)

    def unexpected(*_args, **_kwargs):
        raise AssertionError("startup waiting must not inspect model or market credentials")

    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker", unexpected)
    monkeypatch.setattr(loop, "load_schwab_app_config", unexpected)
    environment = service_ready_environment()
    environment.pop("ALPACA_API_KEY_ID")
    environment.pop("ALPACA_API_SECRET_KEY")
    environment.pop("NEXUS_SCHWAB_APP_KEY")
    environment.pop("NEXUS_SCHWAB_APP_SECRET")

    result = loop.agent_paper_service_startup_preflight(
        environment,
        repo_root=tmp_path,
    )

    assert result == {
        "status": "ready",
        "execution_locked": True,
        "external_requests": 0,
        "blocking_codes": [],
        "optional_codes": [],
        "normal_cycle_status": "requires_batch_validation",
        "normal_cycle_blocking_codes": [],
    }


def test_service_preflight_rejects_responses_for_codex_actionable_research(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    output_directory = tmp_path / ".secrets" / "nexus-agent-paper"
    output_directory.mkdir(parents=True, mode=0o700)
    output_directory.chmod(0o700)
    monkeypatch.setattr(loop, "load_schwab_app_config", lambda *_args: object())
    monkeypatch.setattr(loop, "load_schwab_token", lambda *_args: object())
    monkeypatch.setattr(
        loop,
        "require_live_schwab_access_token",
        lambda *_args, **_kwargs: "access-token-canary",
    )
    monkeypatch.setattr(loop, "_schwab_token_store_writable", lambda *_args: True)
    environment = service_ready_environment() | {
        "AGENT_RUNTIME_MODE": "responses",
        "OPENAI_API_KEY": "openai-secret",
        "OPENAI_EXTRACTION_MODEL": "extract-model",
        "OPENAI_REASONING_MODEL": "reason-model",
        "FRED_API_KEY": "fred-secret",
    }

    result = loop.agent_paper_service_preflight(environment, repo_root=tmp_path, now=NOW)

    assert result["status"] == "blocked"
    assert result["blocking_codes"] == ["AGENT_PAPER_MODEL_RUNTIME_MISMATCH"]


def test_service_preflight_rejects_runtime_configuration_startup_would_reject(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    output_directory = tmp_path / ".secrets" / "nexus-agent-paper"
    output_directory.mkdir(parents=True, mode=0o700)
    output_directory.chmod(0o700)
    monkeypatch.setattr(loop, "load_schwab_app_config", lambda *_args: object())
    monkeypatch.setattr(loop, "load_schwab_token", lambda *_args: object())
    monkeypatch.setattr(
        loop,
        "require_live_schwab_access_token",
        lambda *_args, **_kwargs: "access-token-canary",
    )
    monkeypatch.setattr(loop, "_schwab_token_store_writable", lambda *_args: True)
    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker", lambda: None)
    environment = service_ready_environment() | {
        "AGENT_DAILY_BUDGET_USD": "0",
        "FRED_API_KEY": "fred-secret",
    }

    result = loop.agent_paper_service_preflight(environment, repo_root=tmp_path, now=NOW)

    assert result["status"] == "blocked"
    assert result["blocking_codes"] == ["AGENT_PAPER_RUNTIME_CONFIG_INVALID"]


def test_service_preflight_treats_expired_access_token_as_refreshable_warning(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    output_directory = tmp_path / ".secrets" / "nexus-agent-paper"
    output_directory.mkdir(parents=True, mode=0o700)
    output_directory.chmod(0o700)
    monkeypatch.setattr(loop, "load_schwab_app_config", lambda *_args: object())
    monkeypatch.setattr(loop, "load_schwab_token", lambda *_args: object())
    monkeypatch.setattr(
        loop,
        "require_live_schwab_access_token",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            loop.SchwabOAuthError("SCHWAB_OAUTH_ACCESS_TOKEN_EXPIRED")
        ),
    )
    monkeypatch.setattr(loop, "_schwab_token_store_writable", lambda *_args: True)
    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker", lambda: None)
    environment = service_ready_environment() | {"FRED_API_KEY": "fred-secret"}

    result = loop.agent_paper_service_preflight(environment, repo_root=tmp_path, now=NOW)

    assert result == {
        "status": "ready",
        "execution_locked": True,
        "external_requests": 0,
        "blocking_codes": [],
        "optional_codes": ["SCHWAB_OAUTH_ACCESS_TOKEN_REFRESH_REQUIRED"],
        "normal_cycle_status": "requires_batch_validation",
        "normal_cycle_blocking_codes": [],
    }


def test_service_preflight_blocks_read_only_schwab_token_store(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    output_directory = tmp_path / ".secrets" / "nexus-agent-paper"
    output_directory.mkdir(parents=True, mode=0o700)
    output_directory.chmod(0o700)
    monkeypatch.setattr(loop, "load_schwab_app_config", lambda *_args: object())
    monkeypatch.setattr(loop, "load_schwab_token", lambda *_args: object())
    monkeypatch.setattr(
        loop,
        "require_live_schwab_access_token",
        lambda *_args, **_kwargs: "access-token-canary",
    )
    monkeypatch.setattr(loop, "_schwab_token_store_writable", lambda *_args: False)
    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker", lambda: None)
    environment = service_ready_environment() | {"FRED_API_KEY": "fred-secret"}

    result = loop.agent_paper_service_preflight(environment, repo_root=tmp_path, now=NOW)

    assert result["status"] == "blocked"
    assert result["blocking_codes"] == ["AGENT_PAPER_SCHWAB_TOKEN_STORE_READ_ONLY"]


def test_service_preflight_blocks_missing_codex_login(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    output_directory = tmp_path / ".secrets" / "nexus-agent-paper"
    output_directory.mkdir(parents=True, mode=0o700)
    output_directory.chmod(0o700)
    monkeypatch.setattr(loop, "load_schwab_app_config", lambda *_args: object())
    monkeypatch.setattr(loop, "load_schwab_token", lambda *_args: object())
    monkeypatch.setattr(
        loop,
        "require_live_schwab_access_token",
        lambda *_args, **_kwargs: "access-token-canary",
    )
    monkeypatch.setattr(loop, "_schwab_token_store_writable", lambda *_args: True)
    monkeypatch.setattr(
        loop,
        "_codex_sdk_preflight_blocker",
        lambda: "CODEX_CHATGPT_LOGIN_REQUIRED",
    )

    result = loop.agent_paper_service_preflight(
        service_ready_environment() | {"FRED_API_KEY": "fred-secret"},
        repo_root=tmp_path,
        now=NOW,
    )

    assert result["status"] == "blocked"
    assert result["blocking_codes"] == ["CODEX_CHATGPT_LOGIN_REQUIRED"]


@pytest.mark.parametrize(
    ("status_result", "expected"),
    [
        ({"ready_for_model_requests": True, "blocker": None}, None),
        (
            {
                "ready_for_model_requests": False,
                "blocker": "CODEX_CHATGPT_LOGIN_REQUIRED",
            },
            "CODEX_CHATGPT_LOGIN_REQUIRED",
        ),
        (
            {"ready_for_model_requests": False, "blocker": "unexpected"},
            "AGENT_PAPER_CODEX_STATUS_UNAVAILABLE",
        ),
    ],
)
def test_codex_sdk_preflight_blocker_maps_only_safe_status(
    monkeypatch: pytest.MonkeyPatch,
    status_result: dict[str, object],
    expected: str | None,
) -> None:
    async def status() -> dict[str, object]:
        return status_result

    monkeypatch.setattr(loop, "sdk_status", status)

    assert loop._codex_sdk_preflight_blocker() == expected


def test_codex_sdk_preflight_blocker_masks_status_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def status() -> dict[str, object]:
        raise RuntimeError("private-codex-status-canary")

    monkeypatch.setattr(loop, "sdk_status", status)

    assert loop._codex_sdk_preflight_blocker() == "AGENT_PAPER_CODEX_STATUS_UNAVAILABLE"


def test_service_preflight_cli_masks_configuration_values(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    canary = "private-preflight-canary"
    monkeypatch.setattr(
        loop,
        "load_local_environment",
        lambda *_args: {"OPENAI_API_KEY": canary},
    )

    assert loop.main(["--service-preflight"]) == 1
    output = capsys.readouterr().out
    assert canary not in output
    assert json.loads(output)["status"] == "blocked"


def test_service_status_keeps_heartbeat_independent_of_runtime_validation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """An unrelated invalid runtime field must not erase an available DB heartbeat fact."""
    env_file = explicit_service_config(tmp_path)
    environment = service_ready_environment() | {"AGENT_DAILY_BUDGET_USD": "0"}
    env_file.write_text("\n".join(f"{name}={value}" for name, value in environment.items()))
    observed_database_urls: list[str | None] = []

    monkeypatch.setattr(
        loop,
        "agent_paper_service_preflight",
        lambda *_args, **_kwargs: {
            "status": "blocked",
            "execution_locked": True,
            "external_requests": 0,
            "blocking_codes": ["AGENT_PAPER_RUNTIME_CONFIG_INVALID"],
            "optional_codes": [],
        },
    )

    async def heartbeat(database_url: str | None, *, account_id=None) -> dict[str, object]:
        observed_database_urls.append(database_url)
        return {"status": "fresh", "seen_at": NOW.isoformat()}

    monkeypatch.setattr(loop, "read_agent_paper_service_heartbeat", heartbeat)

    assert (
        loop.main(
            [
                "--repo-root",
                str(tmp_path),
                "--env-file",
                str(env_file),
                "--service-status",
            ]
        )
        == 1
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["heartbeat"]["status"] == "fresh"
    assert payload["preflight"]["blocking_codes"] == ["AGENT_PAPER_RUNTIME_CONFIG_INVALID"]
    assert observed_database_urls == [environment["DATABASE_URL"]]


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, "fresh"),
        ({"seen_at": NOW - timedelta(seconds=31)}, "stale"),
        ({"process_version": "old-agent-paper-loop"}, "incompatible"),
        ({"worker_id": "malformed-worker"}, "unavailable"),
        ({"seen_at": NOW + timedelta(seconds=1)}, "unavailable"),
    ],
)
def test_service_heartbeat_classification_requires_current_canonical_evidence(
    changes: dict[str, object], expected: str
) -> None:
    heartbeat = SimpleNamespace(
        worker_id=f"agent-paper-loop-{UUID(int=1)}",
        process_version=loop.AGENT_PAPER_LOOP_PROCESS_VERSION,
        migration_head=loop.CURRENT_MIGRATION_HEAD,
        started_at=NOW - timedelta(minutes=5),
        seen_at=NOW,
    )
    for name, value in changes.items():
        setattr(heartbeat, name, value)

    result = loop._classify_agent_paper_service_heartbeat(NOW, heartbeat)

    assert result["status"] == expected
    assert "worker_id" not in result
    if expected == "fresh":
        assert result["seen_at"] == NOW.isoformat()


def test_loop_command_reads_account_and_runtime_settings_from_process_environment(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    codex_ready: None,
) -> None:
    account_id = UUID(int=1)
    captured_process_environment: list[dict[str, str]] = []

    def load(_root, process_environment):
        captured_process_environment.append(dict(process_environment))
        return enabled_environment() | {
            "NEXUS_AGENT_PAPER_ACCOUNT_ID": process_environment["NEXUS_AGENT_PAPER_ACCOUNT_ID"]
        }

    async def stop(_settings, *, account_id: UUID, repo_root):
        assert account_id == UUID(int=1)
        return loop.AgentPaperLoopAction.STOP_SESSION_CLOSED

    monkeypatch.setenv("NEXUS_AGENT_PAPER_ACCOUNT_ID", str(account_id))
    monkeypatch.setattr(loop, "load_local_environment", load)
    monkeypatch.setattr(loop, "run_local_agent_paper_loop", stop)

    assert loop.main([]) == 0
    assert captured_process_environment == [dict(os.environ)]
    assert json.loads(capsys.readouterr().out)["reason"] == "stop_session_closed"


def test_loop_command_reads_account_from_loaded_local_configuration(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    codex_ready: None,
) -> None:
    account_id = UUID(int=1)
    environment = enabled_environment() | {"NEXUS_AGENT_PAPER_ACCOUNT_ID": str(account_id)}
    monkeypatch.delenv("NEXUS_AGENT_PAPER_ACCOUNT_ID", raising=False)
    monkeypatch.setattr(loop, "load_local_environment", lambda *_args: environment)

    async def stop(_settings, *, account_id: UUID, repo_root):
        assert account_id == UUID(int=1)
        return loop.AgentPaperLoopAction.STOP_SESSION_CLOSED

    monkeypatch.setattr(loop, "run_local_agent_paper_loop", stop)

    assert loop.main([]) == 0
    assert json.loads(capsys.readouterr().out)["reason"] == "stop_session_closed"


def test_loop_command_is_default_off(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(loop, "load_local_environment", lambda *_args: {})
    assert loop.main(["--account-id", str(UUID(int=1))]) == 1
    assert json.loads(capsys.readouterr().out) == {"error_code": "AGENT_PAPER_CYCLE_DISABLED"}


def test_loop_command_stays_disabled_before_optional_model_config_validation(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        loop,
        "load_local_environment",
        lambda *_args: {
            "NEXUS_AGENT_PAPER_CYCLE_ENABLED": "false",
            "AGENT_RUNTIME_MODE": "responses",
        },
    )

    assert loop.main(["--account-id", str(UUID(int=1))]) == 1
    assert json.loads(capsys.readouterr().out) == {"error_code": "AGENT_PAPER_CYCLE_DISABLED"}


def test_loop_command_rejects_responses_runtime_before_running(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    environment = enabled_environment() | {"AGENT_RUNTIME_MODE": "responses"}
    monkeypatch.setattr(loop, "load_local_environment", lambda *_args: environment)

    async def must_not_run(*_args, **_kwargs):
        raise AssertionError("loop must not run")

    monkeypatch.setattr(loop, "run_local_agent_paper_loop", must_not_run)

    assert loop.main(["--account-id", str(UUID(int=1))]) == 1
    assert json.loads(capsys.readouterr().out) == {
        "error_code": "AGENT_PAPER_MODEL_RUNTIME_MISMATCH"
    }


@pytest.mark.parametrize(
    ("reason", "exit_code", "output"),
    [
        (
            loop.AgentPaperLoopAction.STOP_REQUESTED,
            0,
            {"execution_locked": True, "status": "stopped", "reason": "stop_requested"},
        ),
        (
            loop.AgentPaperLoopAction.STOP_UNCONFIRMED,
            75,
            {"error_code": "AGENT_PAPER_LOOP_STOP_UNCONFIRMED"},
        ),
        (
            loop.AgentPaperLoopAction.STOP_SESSION_CLOSED,
            0,
            {"execution_locked": True, "status": "stopped", "reason": "stop_session_closed"},
        ),
        (
            loop.AgentPaperLoopAction.STOP_RESULT_UNKNOWN,
            1,
            {"error_code": "AGENT_PAPER_LOOP_RESULT_UNKNOWN"},
        ),
        (
            loop.AgentPaperLoopAction.STOP_CYCLE_UNAVAILABLE,
            1,
            {"error_code": "AGENT_PAPER_LOOP_CYCLE_UNAVAILABLE"},
        ),
        (
            loop.AgentPaperLoopAction.STOP_PERFORMANCE_UNAVAILABLE,
            1,
            {"error_code": "AGENT_PAPER_LOOP_PERFORMANCE_UNAVAILABLE"},
        ),
        (
            loop.AgentPaperLoopAction.STOP_PREREQUISITE_UNAVAILABLE,
            1,
            {"error_code": "AGENT_PAPER_LOOP_PREREQUISITE_UNAVAILABLE"},
        ),
        (
            loop.AgentPaperLoopAction.STOP_CALENDAR_UNAVAILABLE,
            1,
            {"error_code": "AGENT_PAPER_CALENDAR_UNAVAILABLE"},
        ),
        (
            loop.AgentPaperLoopAction.STOP_CALENDAR_AUTHORITY_MISMATCH,
            1,
            {"error_code": "AGENT_PAPER_CALENDAR_AUTHORITY_MISMATCH"},
        ),
    ],
)
def test_loop_command_exposes_only_safe_stop_reasons(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    codex_ready: None,
    reason: loop.AgentPaperLoopAction,
    exit_code: int,
    output: dict[str, object],
) -> None:
    monkeypatch.setattr(loop, "load_local_environment", lambda *_args: enabled_environment())

    async def stop(_settings, *, account_id, repo_root):
        return reason

    monkeypatch.setattr(loop, "run_local_agent_paper_loop", stop)
    assert loop.main(["--account-id", str(UUID(int=1))]) == exit_code
    assert json.loads(capsys.readouterr().out) == output


@pytest.mark.parametrize(
    "error_code",
    [
        "AGENT_PAPER_ACCOUNT_INVALID",
        "AGENT_PAPER_CALENDAR_AUTHORITY_MISMATCH",
        "AGENT_PAPER_CALENDAR_UNAVAILABLE",
        "AGENT_PAPER_MARKET_WINDOW_CLOSED",
        "AGENT_PAPER_OUTSIDE_WINDOW",
        "AGENT_PAPER_PROVIDER_CAPACITY_EXCEEDED",
        "AGENT_PAPER_PROVIDER_CAPACITY_INVALID",
        "RISK_INPUT_REQUIRED",
        "SCHWAB_L1_FRESHNESS_UNPROVEN",
        "SCHWAB_L1_INCOMPLETE",
    ],
)
def test_loop_command_exposes_persisted_trigger_failure_codes(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    codex_ready: None,
    error_code: str,
) -> None:
    monkeypatch.setattr(loop, "load_local_environment", lambda *_args: enabled_environment())

    async def fail(_settings, *, account_id, repo_root):
        raise ValueError(error_code)

    monkeypatch.setattr(loop, "run_local_agent_paper_loop", fail)

    assert loop.main(["--account-id", str(UUID(int=1))]) == 1
    assert json.loads(capsys.readouterr().out) == {"error_code": error_code}


def test_loop_command_masks_unknown_failure_details(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    codex_ready: None,
) -> None:
    monkeypatch.setattr(loop, "load_local_environment", lambda *_args: enabled_environment())

    async def fail(_settings, *, account_id, repo_root):
        raise RuntimeError("private-failure-canary")

    monkeypatch.setattr(loop, "run_local_agent_paper_loop", fail)

    assert loop.main(["--account-id", str(UUID(int=1))]) == 1
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {"error_code": "AGENT_PAPER_LOOP_RESULT_UNKNOWN"}
    assert "private-failure-canary" not in captured.out + captured.err


def test_loop_command_reports_lock_contention_without_running_or_leaking(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    codex_ready: None,
) -> None:
    monkeypatch.setattr(loop, "load_local_environment", lambda *_args: enabled_environment())
    model_status_reads = 0

    def model_status() -> None:
        nonlocal model_status_reads
        model_status_reads += 1

    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker", model_status)

    async def contend(*_args, **_kwargs):
        raise RuntimeError("AGENT_PAPER_LOOP_ALREADY_RUNNING")

    monkeypatch.setattr(loop, "run_local_agent_paper_loop", contend)

    assert loop.main(["--account-id", str(UUID(int=1))]) == 1
    assert json.loads(capsys.readouterr().out) == {"error_code": "AGENT_PAPER_LOOP_ALREADY_RUNNING"}
    assert model_status_reads == 0


def test_loop_command_rejects_invalid_account_without_echo(
    capsys: pytest.CaptureFixture[str],
) -> None:
    canary = "private-account-canary"

    exit_code = loop.main(["--account-id", canary])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert captured.out == '{"error_code": "AGENT_PAPER_ACCOUNT_INVALID"}\n'
    assert captured.err == ""
    assert canary not in captured.out + captured.err


def test_loop_command_reports_interrupt_without_leaking_traceback(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    codex_ready: None,
) -> None:
    monkeypatch.setattr(loop, "load_local_environment", lambda *_args: enabled_environment())

    async def interrupt(_settings, *, account_id, repo_root):
        raise KeyboardInterrupt

    monkeypatch.setattr(loop, "run_local_agent_paper_loop", interrupt)
    try:
        exit_code = loop.main(["--account-id", str(UUID(int=1))])
    except KeyboardInterrupt:
        exit_code = None

    assert exit_code == 130
    assert json.loads(capsys.readouterr().out) == {"error_code": "AGENT_PAPER_LOOP_INTERRUPTED"}


def test_research_job_resolution_accepts_only_cycle_bound_job() -> None:
    run_id, job_id = UUID(int=10), UUID(int=11)
    event = SimpleNamespace(fact_ids={"research_run_ids": [str(run_id)]})
    job = SimpleNamespace(id=job_id, status="queued", payload={"run_id": str(run_id)})
    assert loop.resolve_cycle_research_job(events=(event,), jobs=(job,)) == (job_id, "queued")
    assert loop.resolve_cycle_research_job(events=(event,), jobs=()) is None
    wrong = SimpleNamespace(id=job_id, status="queued", payload={"run_id": str(UUID(int=12))})
    assert loop.resolve_cycle_research_job(events=(event,), jobs=(wrong,)) is None


def test_executor_claims_only_persisted_job(
    monkeypatch: pytest.MonkeyPatch,
    codex_model_ready: None,
) -> None:
    job_id = UUID(int=11)
    received: list[tuple[UUID, ...] | None] = []

    async def run_worker(_settings, *, job_id):
        received.append((job_id,))
        return True

    monkeypatch.setattr(loop, "local_settings", lambda *_args, **_kwargs: object())
    monkeypatch.setattr(loop, "run_cycle_job_once", run_worker)
    asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=loop.AgentPaperLoopAction.RUN_RESEARCH_JOB,
            snapshot=snapshot(
                cycle_id=UUID(int=2),
                cycle_status="researching",
                research_job_id=job_id,
                research_job_status="queued",
            ),
        )
    )
    assert received == [(job_id,)]


@pytest.mark.parametrize("formal", [False, True])
def test_executor_uses_slot_derived_trigger_key(
    monkeypatch: pytest.MonkeyPatch, formal: bool
) -> None:
    calendar_authority_id = UUID(int=9)
    requests: list[object] = []
    preparations: list[tuple[UUID, datetime]] = []
    trend_preparations: list[tuple[UUID, datetime]] = []
    macro_preparations: list[tuple[UUID, datetime]] = []
    received_settings: list[object] = []
    environment = {
        **enabled_environment(),
        "ALPACA_API_KEY_ID": "key",
        "ALPACA_API_SECRET_KEY": "secret",
    }
    if formal:
        environment["NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID"] = str(UUID(int=3))
    monkeypatch.setattr(loop, "load_local_environment", lambda *_args: environment)

    async def prepare(
        settings, *, account_id, repo_root, now, expected_calendar_authority_id, candidate=None
    ):
        assert repo_root == loop.Path("/repo")
        assert expected_calendar_authority_id == calendar_authority_id
        received_settings.append(settings)
        preparations.append((account_id, now))
        return "ready"

    monkeypatch.setattr(loop, "prepare_prior_daily_once", prepare, raising=False)

    async def prepare_macro(
        settings,
        *,
        fred_key,
        account_id,
        repo_root,
        now,
        expected_calendar_authority_id,
        candidate=None,
    ):
        assert repo_root == loop.Path("/repo")
        assert expected_calendar_authority_id == calendar_authority_id
        assert fred_key.get_secret_value() == ""
        assert isinstance(settings, loop.DailyOnceSettings)
        macro_preparations.append((account_id, now))
        return "ready"

    monkeypatch.setattr(loop, "prepare_macro_once", prepare_macro, raising=False)

    async def prepare_trends(
        settings, *, account_id, repo_root, now, expected_calendar_authority_id, candidate=None
    ):
        assert repo_root == loop.Path("/repo")
        assert expected_calendar_authority_id == calendar_authority_id
        received_settings.append(settings)
        trend_preparations.append((account_id, now))
        return "ready"

    monkeypatch.setattr(loop, "prepare_current_trends_once", prepare_trends, raising=False)

    async def trigger(
        settings, request, *, repo_root, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == calendar_authority_id
        received_settings.append(settings)
        requests.append(request)

    monkeypatch.setattr(loop, "trigger_once", trigger)
    asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings.model_validate(environment) if formal else loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=loop.AgentPaperLoopAction.TRIGGER,
            snapshot=snapshot(
                now=datetime(2026, 9, 14, 14, 7, 12, tzinfo=UTC),
                calendar_authority_id=calendar_authority_id,
            ),
        )
    )
    request = requests[0]
    # Formal preparation now runs inside trigger_once after its native claim;
    # this test substitutes that boundary and must not collect twice outside it.
    assert len(received_settings) == (1 if formal else 3)
    assert all(item is received_settings[0] for item in received_settings)
    assert isinstance(received_settings[0], loop.AgentPaperTriggerSettings)
    expected = [] if formal else [(UUID(int=1), datetime(2026, 9, 14, 14, 7, 12, tzinfo=UTC))]
    assert preparations == expected
    assert macro_preparations == expected
    assert trend_preparations == expected
    assert request.account_id == UUID(int=1)
    assert request.idempotency_key == "agent-paper-loop:2026-09-14T14:05:00+00:00"

    assert request.formal_stage_capacity is formal
    assert request.formal_model_config_id == (UUID(int=3) if formal else None)


def test_executor_reinspects_after_preparing_missing_prior_daily(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    environment = {
        **enabled_environment(),
        "ALPACA_API_KEY_ID": "key",
        "ALPACA_API_SECRET_KEY": "secret",
    }
    monkeypatch.setattr(loop, "load_local_environment", lambda *_args: environment)

    async def prepare(
        _settings, *, account_id, repo_root, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return "prepared"

    monkeypatch.setattr(loop, "prepare_prior_daily_once", prepare, raising=False)

    async def unexpected_trigger(*_args, **_kwargs):
        raise AssertionError("a newly imported daily authority must be read back first")

    monkeypatch.setattr(loop, "trigger_once", unexpected_trigger)
    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=loop.AgentPaperLoopAction.TRIGGER,
            snapshot=snapshot(now=datetime(2026, 9, 14, 14, 7, 12, tzinfo=UTC)),
        )
    )

    assert result is None


def test_executor_stops_before_cycle_when_prior_daily_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        loop,
        "load_local_environment",
        lambda *_args: {
            **enabled_environment(),
            "ALPACA_API_KEY_ID": "key",
            "ALPACA_API_SECRET_KEY": "secret",
        },
    )

    async def prepare(
        _settings, *, account_id, repo_root, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return "unavailable"

    monkeypatch.setattr(loop, "prepare_prior_daily_once", prepare, raising=False)

    async def unexpected_trigger(*_args, **_kwargs):
        raise AssertionError("missing prior daily evidence must not create a cycle")

    monkeypatch.setattr(loop, "trigger_once", unexpected_trigger)
    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=loop.AgentPaperLoopAction.TRIGGER,
            snapshot=snapshot(),
        )
    )

    assert result == "stop_prerequisite_unavailable"


@pytest.mark.parametrize(
    ("trend_status", "expected"),
    [
        ("prepared", None),
        ("unavailable", A.STOP_PREREQUISITE_UNAVAILABLE),
    ],
)
def test_executor_does_not_trigger_until_current_trends_are_ready(
    monkeypatch: pytest.MonkeyPatch,
    trend_status: str,
    expected: loop.AgentPaperLoopAction | None,
) -> None:
    monkeypatch.setattr(
        loop,
        "load_local_environment",
        lambda *_args: {
            **enabled_environment(),
            "ALPACA_API_KEY_ID": "key",
            "ALPACA_API_SECRET_KEY": "secret",
        },
    )

    async def prepare_daily(
        _settings, *, account_id, repo_root, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return "ready"

    async def prepare_trends(
        _settings, *, account_id, repo_root, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return trend_status

    async def prepare_macro(
        _settings,
        *,
        fred_key,
        account_id,
        repo_root,
        now,
        expected_calendar_authority_id,
        candidate=None,
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return "ready"

    async def unexpected_trigger(*_args, **_kwargs):
        raise AssertionError("research must wait for persisted current-trends readback")

    monkeypatch.setattr(loop, "prepare_prior_daily_once", prepare_daily)
    monkeypatch.setattr(loop, "prepare_macro_once", prepare_macro)
    monkeypatch.setattr(loop, "prepare_current_trends_once", prepare_trends)
    monkeypatch.setattr(loop, "trigger_once", unexpected_trigger)

    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=loop.AgentPaperLoopAction.TRIGGER,
            snapshot=snapshot(),
        )
    )

    assert result == expected


def test_executor_continues_when_daily_macro_refresh_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        loop,
        "load_local_environment",
        lambda *_args: {
            **enabled_environment(),
            "ALPACA_API_KEY_ID": "key",
            "ALPACA_API_SECRET_KEY": "secret",
        },
    )
    events: list[str] = []

    async def prepare_daily(
        _settings, *, account_id, repo_root, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        events.append("daily")
        return "ready"

    async def prepare_macro(
        _settings,
        *,
        fred_key,
        account_id,
        repo_root,
        now,
        expected_calendar_authority_id,
        candidate=None,
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        events.append("macro")
        return "unavailable"

    async def prepare_trends(
        _settings, *, account_id, repo_root, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        events.append("trends")
        return "ready"

    async def trigger(
        _settings, _request, *, repo_root, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        events.append("trigger")

    monkeypatch.setattr(loop, "prepare_prior_daily_once", prepare_daily)
    monkeypatch.setattr(loop, "prepare_macro_once", prepare_macro, raising=False)
    monkeypatch.setattr(loop, "prepare_current_trends_once", prepare_trends)
    monkeypatch.setattr(loop, "trigger_once", trigger)

    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=loop.AgentPaperLoopAction.TRIGGER,
            snapshot=snapshot(),
        )
    )

    assert result is None
    assert events == ["daily", "macro", "trends", "trigger"]


def test_executor_reinspects_after_binding_macro_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        loop,
        "load_local_environment",
        lambda *_args: {
            **enabled_environment(),
            "ALPACA_API_KEY_ID": "key",
            "ALPACA_API_SECRET_KEY": "secret",
        },
    )

    async def prepare_daily(
        _settings, *, account_id, repo_root, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return "ready"

    async def prepare_macro(
        _settings,
        *,
        fred_key,
        account_id,
        repo_root,
        now,
        expected_calendar_authority_id,
        candidate=None,
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return "prepared"

    async def unexpected(*_args, **_kwargs):
        raise AssertionError("newly bound macro evidence must be read back before triggering")

    monkeypatch.setattr(loop, "prepare_prior_daily_once", prepare_daily)
    monkeypatch.setattr(loop, "prepare_macro_once", prepare_macro)
    monkeypatch.setattr(loop, "prepare_current_trends_once", unexpected)
    monkeypatch.setattr(loop, "trigger_once", unexpected)

    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=loop.AgentPaperLoopAction.TRIGGER,
            snapshot=snapshot(),
        )
    )

    assert result is None


def test_prior_daily_preparation_collects_imports_and_reads_back_once(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    instrument_id = UUID(int=20)
    prior_session = date(2026, 9, 11)
    scopes = iter(
        (
            SimpleNamespace(
                instrument_id=instrument_id,
                prior_session=prior_session,
                authority_ready=False,
            ),
            SimpleNamespace(
                instrument_id=instrument_id,
                prior_session=prior_session,
                authority_ready=True,
            ),
        )
    )
    calls: list[tuple[object, ...]] = []

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        calls.append(("inspect", account_id, now))
        return next(scopes)

    def window(received_instrument_id, start, end, adjustment, *, now):
        calls.append(("window", received_instrument_id, start, end, adjustment, now))
        return "request", {"session": prior_session.isoformat()}

    async def collect(request, **kwargs):
        calls.append(("collect", request, kwargs["identity_asof"], kwargs["max_pages"]))
        return {"status": "collected", "readback_verified": True}

    async def import_authority(_settings, **kwargs):
        calls.append(("import", kwargs["instrument_id"], kwargs["purpose"]))
        return {"status": "stored_authority"}

    monkeypatch.setattr(loop, "_inspect_prior_daily_scope", inspect, raising=False)
    monkeypatch.setattr(loop, "collection_window", window, raising=False)
    monkeypatch.setattr(loop, "collect_prices", collect, raising=False)
    monkeypatch.setattr(loop, "import_adjusted_authority", import_authority, raising=False)
    settings = SimpleNamespace(alpaca_key=object(), alpaca_secret=object())

    result = asyncio.run(
        loop.prepare_prior_daily_once(
            settings,
            candidate=TEST_CANDIDATE,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "prepared"
    assert [call[0] for call in calls] == ["inspect", "window", "collect", "import", "inspect"]
    assert calls[1] == ("window", instrument_id, prior_session, prior_session, "all", NOW)
    assert calls[2] == ("collect", "request", prior_session, 10)
    assert calls[3] == ("import", instrument_id, "agent-paper-decision")


def test_prior_daily_preparation_reuses_existing_authority_without_provider_call(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return loop.PriorDailyScope(
            instrument_id=UUID(int=20),
            prior_session=date(2026, 9, 11),
            authority_ready=True,
        )

    async def unexpected(*_args, **_kwargs):
        raise AssertionError("existing authority must not call a provider or importer")

    monkeypatch.setattr(loop, "_inspect_prior_daily_scope", inspect)
    monkeypatch.setattr(loop, "collect_prices", unexpected)
    monkeypatch.setattr(loop, "import_adjusted_authority", unexpected)

    result = asyncio.run(
        loop.prepare_prior_daily_once(
            SimpleNamespace(alpaca_key=object(), alpaca_secret=object()),
            candidate=TEST_CANDIDATE,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "ready"
    assert not (tmp_path / ".secrets").exists()


def test_prior_daily_preparation_does_not_repeat_an_existing_attempt(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    prior_session = date(2026, 9, 11)
    attempt = (
        tmp_path
        / ".secrets"
        / "nexus-agent-paper"
        / "daily"
        / f"{prior_session.isoformat()}-{UUID(int=20)}"
    )
    attempt.mkdir(mode=0o700, parents=True)

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return loop.PriorDailyScope(
            instrument_id=UUID(int=20),
            prior_session=prior_session,
            authority_ready=False,
        )

    async def unexpected(*_args, **_kwargs):
        raise AssertionError("an existing attempt directory must prevent a duplicate call")

    monkeypatch.setattr(loop, "_inspect_prior_daily_scope", inspect)
    monkeypatch.setattr(loop, "collect_prices", unexpected)
    monkeypatch.setattr(loop, "import_adjusted_authority", unexpected)

    result = asyncio.run(
        loop.prepare_prior_daily_once(
            SimpleNamespace(alpaca_key=object(), alpaca_secret=object()),
            candidate=TEST_CANDIDATE,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "unavailable"


def test_prior_daily_preparation_stops_after_known_collection_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    prior_session = date(2026, 9, 11)

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return loop.PriorDailyScope(
            instrument_id=UUID(int=20),
            prior_session=prior_session,
            authority_ready=False,
        )

    async def collect(*_args, **_kwargs):
        return {"status": "failed", "code": "ALPACA_PRICES_STATUS_REJECTED"}

    async def unexpected_import(*_args, **_kwargs):
        raise AssertionError("a failed collection must not be imported")

    monkeypatch.setattr(loop, "_inspect_prior_daily_scope", inspect)
    monkeypatch.setattr(loop, "collection_window", lambda *_args, **_kwargs: ("request", {}))
    monkeypatch.setattr(loop, "collect_prices", collect)
    monkeypatch.setattr(loop, "import_adjusted_authority", unexpected_import)

    result = asyncio.run(
        loop.prepare_prior_daily_once(
            SimpleNamespace(alpaca_key=object(), alpaca_secret=object()),
            candidate=TEST_CANDIDATE,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "unavailable"


def test_macro_preparation_reuses_complete_visible_vintage_without_provider_call(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None, preopen=False
    ):
        assert not preopen
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        assert account_id == UUID(int=1)
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            vintage=date(2026, 9, 13),
            ready_series=frozenset({"DFF", "DGS2", "DGS10", "CPIAUCSL", "UNRATE", "VIXCLS"}),
            snapshot_ready=True,
        )

    async def unexpected(*_args, **_kwargs):
        raise AssertionError("complete visible macro evidence must not call a provider or importer")

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect, raising=False)
    monkeypatch.setattr(loop, "collect_fred", unexpected, raising=False)
    monkeypatch.setattr(loop, "import_fred_collection", unexpected, raising=False)

    result = asyncio.run(
        loop.prepare_macro_once(
            SimpleNamespace(),
            candidate=TEST_CANDIDATE,
            fred_key=object(),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "ready"
    assert not (tmp_path / ".secrets").exists()


def test_macro_snapshot_is_not_ready_without_bound_calendar_evidence() -> None:
    observations = tuple(
        SimpleNamespace(
            series=series,
            evidence_ref_id=UUID(int=index),
            calendar_evidence_ref_id=UUID(int=index + 100),
        )
        for index, series in enumerate(sorted(loop._PAPER_MACRO_SERIES), start=1)
    )
    observation_evidence_ids = {observation.evidence_ref_id for observation in observations}

    assert not loop._macro_snapshot_contains_required_observations(
        observations,
        bound_ids=observation_evidence_ids,
    )
    assert loop._macro_snapshot_contains_required_observations(
        observations,
        bound_ids=observation_evidence_ids
        | {observation.calendar_evidence_ref_id for observation in observations},
    )


def test_macro_preparation_binds_complete_evidence_without_provider_call(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    all_series = frozenset({"DFF", "DGS2", "DGS10", "CPIAUCSL", "UNRATE", "VIXCLS"})
    scopes = iter(
        (
            SimpleNamespace(
                instrument_id=UUID(int=20),
                vintage=date(2026, 9, 13),
                ready_series=all_series,
                snapshot_ready=False,
            ),
            SimpleNamespace(
                instrument_id=UUID(int=20),
                vintage=date(2026, 9, 13),
                ready_series=all_series,
                snapshot_ready=True,
            ),
        )
    )
    snapshots: list[UUID] = []

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None, preopen=False
    ):
        assert not preopen
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return next(scopes)

    async def prepare_snapshot(_settings, *, instrument_id, now, macro_vintage):
        snapshots.append(instrument_id)
        assert macro_vintage == date(2026, 9, 13)

    async def unexpected(*_args, **_kwargs):
        raise AssertionError("persisted macro evidence must not call the provider")

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect)
    monkeypatch.setattr(loop, "_prepare_current_trends_research_snapshot", prepare_snapshot)
    monkeypatch.setattr(loop, "collect_fred", unexpected)

    result = asyncio.run(
        loop.prepare_macro_once(
            SimpleNamespace(),
            candidate=TEST_CANDIDATE,
            fred_key=object(),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "prepared"
    assert snapshots == [UUID(int=20)]
    assert not (tmp_path / ".secrets").exists()


def test_macro_preparation_rejects_missing_archive_config_before_provider_call(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None, preopen=False
    ):
        assert not preopen
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            vintage=date(2026, 9, 13),
            ready_series=frozenset(),
        )

    async def unexpected(*_args, **_kwargs):
        raise AssertionError("invalid archive config must not call FRED")

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect)
    monkeypatch.setattr(loop, "collect_fred", unexpected)

    result = asyncio.run(
        loop.prepare_macro_once(
            loop.DailyOnceSettings(database_url="postgresql+asyncpg://test:test@127.0.0.1/test"),
            candidate=TEST_CANDIDATE,
            fred_key=loop.SecretStr("test-key"),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "unavailable"
    assert not (tmp_path / ".secrets").exists()


@pytest.mark.parametrize(
    ("decision_time", "expected_vintage"),
    [
        (datetime(2026, 9, 16, 11, 0, tzinfo=UTC), date(2026, 9, 14)),
        (datetime(2026, 9, 16, 14, 0, tzinfo=UTC), date(2026, 9, 15)),
    ],
)
def test_macro_vintage_advances_only_after_its_next_xnys_open(
    decision_time: datetime, expected_vintage: date
) -> None:
    class Session:
        async def scalar(self, _statement):
            return expected_vintage + timedelta(days=1)

    result = asyncio.run(
        loop.latest_visible_macro_vintage(
            Session(),
            now=decision_time,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == expected_vintage


@pytest.mark.parametrize(
    ("vintage", "available_cpi_period", "monthly_start", "monthly_end", "daily_start"),
    [
        (
            date(2026, 9, 13),
            date(2026, 8, 1),
            date(2026, 7, 1),
            date(2026, 8, 1),
            date(2026, 8, 13),
        ),
        (date(2026, 10, 5), date(2026, 8, 1), date(2026, 8, 1), date(2026, 9, 1), date(2026, 9, 4)),
        (
            date(2027, 1, 4),
            date(2026, 11, 1),
            date(2026, 11, 1),
            date(2026, 12, 1),
            date(2026, 12, 4),
        ),
        (date(2028, 3, 3), date(2028, 1, 1), date(2028, 1, 1), date(2028, 2, 1), date(2028, 2, 1)),
    ],
)
def test_macro_preparation_collects_imports_rebuilds_and_reads_back_once(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: loop.Path,
    vintage: date,
    available_cpi_period: date,
    monthly_start: date,
    monthly_end: date,
    daily_start: date,
) -> None:
    instrument_id = UUID(int=20)
    all_series = frozenset({"DFF", "DGS2", "DGS10", "CPIAUCSL", "UNRATE", "VIXCLS"})
    scopes = iter(
        (
            SimpleNamespace(
                instrument_id=instrument_id,
                vintage=vintage,
                ready_series=frozenset(),
            ),
            SimpleNamespace(
                instrument_id=instrument_id,
                vintage=vintage,
                ready_series=all_series,
                snapshot_ready=True,
            ),
        )
    )
    requests: list[object] = []
    imported: list[str] = []
    snapshots: list[UUID] = []

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None, preopen=False
    ):
        assert not preopen
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        assert account_id == UUID(int=1)
        return next(scopes)

    async def collect(request, *, key, directory):
        assert directory.name == request.series
        requests.append(request)
        # FRED can only return economic periods published by this fixed vintage.
        if request.series == "CPIAUCSL" and not (
            request.observation_start <= available_cpi_period <= request.observation_end
        ):
            return {"status": "collected", "observation_count": 0}
        return {"status": "collected", "observation_count": 1}

    def load(directory):
        return SimpleNamespace(series=directory.name)

    async def import_collection(_settings, *, collection):
        imported.append(collection.series)
        return {"status": "imported", "visible_observation_count": 1}

    async def prepare_snapshot(_settings, *, instrument_id, now, macro_vintage):
        snapshots.append(instrument_id)
        assert macro_vintage == vintage

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect, raising=False)
    monkeypatch.setattr(loop, "collect_fred", collect, raising=False)
    monkeypatch.setattr(loop, "load_fred_collection", load, raising=False)
    monkeypatch.setattr(loop, "import_fred_collection", import_collection, raising=False)
    monkeypatch.setattr(loop, "validate_local_import", lambda _settings: None)
    monkeypatch.setattr(loop, "_prepare_current_trends_research_snapshot", prepare_snapshot)

    result = asyncio.run(
        loop.prepare_macro_once(
            SimpleNamespace(),
            candidate=TEST_CANDIDATE,
            fred_key=object(),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "prepared"
    assert {request.series for request in requests} == all_series
    daily = [request for request in requests if request.series not in {"CPIAUCSL", "UNRATE"}]
    monthly = [request for request in requests if request.series in {"CPIAUCSL", "UNRATE"}]
    assert all(
        request.observation_start == daily_start
        and request.observation_end == vintage
        and request.vintage == vintage
        for request in daily
    )
    assert all(
        request.observation_start == monthly_start
        and request.observation_end == monthly_end
        and request.vintage == vintage
        for request in monthly
    )
    assert set(imported) == all_series
    assert snapshots == [instrument_id]


def test_macro_preparation_attempts_provider_only_once_per_trading_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    scopes = iter(
        (
            SimpleNamespace(
                instrument_id=UUID(int=20),
                vintage=date(2026, 9, 12),
                ready_series=frozenset(),
            ),
            SimpleNamespace(
                instrument_id=UUID(int=20),
                vintage=date(2026, 9, 13),
                ready_series=frozenset(),
            ),
        )
    )
    attempts: list[str] = []

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None, preopen=False
    ):
        assert not preopen
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return next(scopes)

    async def collect(request, *, key, directory):
        attempts.append(request.series)
        raise ValueError("known provider failure")

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect)
    monkeypatch.setattr(loop, "validate_local_import", lambda _settings: None)
    monkeypatch.setattr(loop, "collect_fred", collect)

    for _ in range(2):
        result = asyncio.run(
            loop.prepare_macro_once(
                SimpleNamespace(),
                candidate=TEST_CANDIDATE,
                fred_key=object(),
                account_id=UUID(int=1),
                repo_root=tmp_path,
                now=NOW,
                expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
            )
        )
        assert result == "unavailable"

    assert len(attempts) == 1


def test_macro_preparation_degrades_only_known_provider_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None, preopen=False
    ):
        assert not preopen
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            vintage=date(2026, 9, 13),
            ready_series=frozenset(),
        )

    async def collect(request, *, key, directory):
        raise HttpPolicyError("RETRY_BUDGET_EXHAUSTED")

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect)
    monkeypatch.setattr(loop, "validate_local_import", lambda _settings: None)
    monkeypatch.setattr(loop, "collect_fred", collect)

    result = asyncio.run(
        loop.prepare_macro_once(
            SimpleNamespace(),
            candidate=TEST_CANDIDATE,
            fred_key=object(),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "unavailable"


def test_macro_preparation_degrades_archived_timeout_without_retry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    from nexus.ops.local_recovery import write_private

    calls = 0

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None, preopen=False
    ):
        assert not preopen
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            vintage=date(2026, 9, 13),
            ready_series=frozenset(),
        )

    async def collect(request, *, key, directory):
        nonlocal calls
        calls += 1
        write_private(
            directory / "failure.json",
            json.dumps(
                {
                    "schema": "fred_collection_failure_v1",
                    "stage": "observations_fetch",
                    "offset": 16,
                    "code": "FRED_COLLECTION_TIMEOUT",
                    "capture_count": 2,
                }
            ).encode(),
        )
        raise TimeoutError

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect)
    monkeypatch.setattr(loop, "validate_local_import", lambda _settings: None)
    monkeypatch.setattr(loop, "collect_fred", collect)

    for _ in range(2):
        result = asyncio.run(
            loop.prepare_macro_once(
                SimpleNamespace(),
                candidate=TEST_CANDIDATE,
                fred_key=object(),
                account_id=UUID(int=1),
                repo_root=tmp_path,
                now=NOW,
                expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
            )
        )
        assert result == "unavailable"
    assert calls == 1


def test_macro_preparation_propagates_timeout_without_failure_receipt(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None, preopen=False
    ):
        assert not preopen
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            vintage=date(2026, 9, 13),
            ready_series=frozenset(),
        )

    async def collect(request, *, key, directory):
        raise TimeoutError

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect)
    monkeypatch.setattr(loop, "validate_local_import", lambda _settings: None)
    monkeypatch.setattr(loop, "collect_fred", collect)

    with pytest.raises(TimeoutError):
        asyncio.run(
            loop.prepare_macro_once(
                SimpleNamespace(),
                candidate=TEST_CANDIDATE,
                fred_key=object(),
                account_id=UUID(int=1),
                repo_root=tmp_path,
                now=NOW,
                expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
            )
        )


def test_macro_preparation_propagates_unknown_provider_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None, preopen=False
    ):
        assert not preopen
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            vintage=date(2026, 9, 13),
            ready_series=frozenset(),
        )

    async def collect(request, *, key, directory):
        raise RuntimeError("unknown provider result")

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect)
    monkeypatch.setattr(loop, "validate_local_import", lambda _settings: None)
    monkeypatch.setattr(loop, "collect_fred", collect)

    with pytest.raises(RuntimeError, match="unknown provider result"):
        asyncio.run(
            loop.prepare_macro_once(
                SimpleNamespace(),
                candidate=TEST_CANDIDATE,
                fred_key=object(),
                account_id=UUID(int=1),
                repo_root=tmp_path,
                now=NOW,
                expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
            )
        )


@pytest.mark.parametrize(
    "imported",
    (
        {"status": "rejected", "visible_observation_count": 0},
        {"status": "imported", "visible_observation_count": 0},
    ),
)
def test_macro_preparation_fails_closed_on_import_or_readback_mismatch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: loop.Path,
    imported: dict[str, object],
) -> None:
    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None, preopen=False
    ):
        assert not preopen
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            vintage=date(2026, 9, 13),
            ready_series=frozenset(),
        )

    async def collect(request, *, key, directory):
        return {"status": "collected", "observation_count": 1}

    async def import_collection(_settings, *, collection):
        return imported

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect)
    monkeypatch.setattr(loop, "validate_local_import", lambda _settings: None)
    monkeypatch.setattr(loop, "collect_fred", collect)
    monkeypatch.setattr(loop, "load_fred_collection", lambda directory: object())
    monkeypatch.setattr(loop, "import_fred_collection", import_collection)

    with pytest.raises(RuntimeError, match="AGENT_PAPER_LOOP_RESULT_UNKNOWN"):
        asyncio.run(
            loop.prepare_macro_once(
                SimpleNamespace(),
                candidate=TEST_CANDIDATE,
                fred_key=object(),
                account_id=UUID(int=1),
                repo_root=tmp_path,
                now=NOW,
                expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
            )
        )


def test_current_trends_preparation_collects_imports_and_reads_back_once(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    prepare = getattr(loop, "prepare_current_trends_once", None)
    assert prepare is not None, "the loop must prepare current trends before triggering research"
    instrument_id = UUID(int=20)
    start_session = date(2025, 9, 12)
    prior_session = date(2026, 9, 11)
    expected_vintage = date(2026, 9, 13)
    scopes = iter(
        (
            SimpleNamespace(
                instrument_id=instrument_id,
                start_session=start_session,
                prior_session=prior_session,
                evidence_ready=False,
                snapshot_ready=False,
                macro_vintage=expected_vintage,
            ),
            SimpleNamespace(
                instrument_id=instrument_id,
                start_session=start_session,
                prior_session=prior_session,
                evidence_ready=True,
                snapshot_ready=True,
                macro_vintage=expected_vintage,
            ),
        )
    )
    calls: list[tuple[object, ...]] = []

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        calls.append(("inspect", account_id, now))
        return next(scopes)

    def window(received_instrument_id, start, end, adjustment, *, now):
        calls.append(("window", received_instrument_id, start, end, adjustment, now))
        return "request", {"session": prior_session.isoformat()}

    async def collect(request, **kwargs):
        calls.append(("collect", request, kwargs["identity_asof"], kwargs["max_pages"]))
        return {"status": "collected", "readback_verified": True}

    async def import_context(_settings, **kwargs):
        calls.append(("import", kwargs["instrument_id"], kwargs["collection_dir"]))
        return {
            "status": "stored_context",
            "last_observed_on": prior_session.isoformat(),
        }

    async def prepare_snapshot(_settings, *, instrument_id, now, macro_vintage):
        assert macro_vintage == expected_vintage
        calls.append(("snapshot", instrument_id, now))

    monkeypatch.setattr(loop, "_inspect_current_trends_scope", inspect, raising=False)
    monkeypatch.setattr(loop, "collection_window", window)
    monkeypatch.setattr(loop, "collect_prices", collect)
    monkeypatch.setattr(loop, "import_trends", import_context, raising=False)
    monkeypatch.setattr(
        loop, "_prepare_current_trends_research_snapshot", prepare_snapshot, raising=False
    )
    settings = SimpleNamespace(alpaca_key=object(), alpaca_secret=object())

    result = asyncio.run(
        prepare(
            settings,
            candidate=TEST_CANDIDATE,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "prepared"
    assert [call[0] for call in calls] == [
        "inspect",
        "window",
        "collect",
        "import",
        "snapshot",
        "inspect",
    ]
    assert calls[1] == (
        "window",
        instrument_id,
        start_session,
        prior_session,
        "split",
        NOW,
    )
    assert calls[2] == ("collect", "request", prior_session, 10)


def test_current_trends_preparation_reuses_current_evidence_without_provider_call(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    prepare = getattr(loop, "prepare_current_trends_once", None)
    assert prepare is not None, "the loop must prepare current trends before triggering research"

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            start_session=date(2025, 9, 12),
            prior_session=date(2026, 9, 11),
            evidence_ready=True,
            snapshot_ready=True,
        )

    async def unexpected(*_args, **_kwargs):
        raise AssertionError("current evidence must not call a provider or importer")

    monkeypatch.setattr(loop, "_inspect_current_trends_scope", inspect, raising=False)
    monkeypatch.setattr(loop, "collect_prices", unexpected)
    monkeypatch.setattr(loop, "import_trends", unexpected, raising=False)

    result = asyncio.run(
        prepare(
            SimpleNamespace(alpaca_key=object(), alpaca_secret=object()),
            candidate=TEST_CANDIDATE,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "ready"
    assert not (tmp_path / ".secrets").exists()


def test_current_trends_preparation_builds_missing_snapshot_without_provider_call(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    instrument_id = UUID(int=20)
    prior_session = date(2026, 9, 11)
    expected_vintage = date(2026, 9, 13)
    scopes = iter(
        (
            SimpleNamespace(
                instrument_id=instrument_id,
                start_session=date(2025, 9, 12),
                prior_session=prior_session,
                evidence_ready=True,
                snapshot_ready=False,
                macro_vintage=expected_vintage,
            ),
            SimpleNamespace(
                instrument_id=instrument_id,
                start_session=date(2025, 9, 12),
                prior_session=prior_session,
                evidence_ready=True,
                snapshot_ready=True,
                macro_vintage=expected_vintage,
            ),
        )
    )
    calls: list[tuple[object, ...]] = []

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        calls.append(("inspect", account_id, now))
        return next(scopes)

    async def prepare_snapshot(_settings, *, instrument_id, now, macro_vintage):
        assert macro_vintage == expected_vintage
        calls.append(("snapshot", instrument_id, now))

    async def unexpected(*_args, **_kwargs):
        raise AssertionError("persisted trend evidence must not be collected or imported again")

    monkeypatch.setattr(loop, "_inspect_current_trends_scope", inspect)
    monkeypatch.setattr(loop, "_prepare_current_trends_research_snapshot", prepare_snapshot)
    monkeypatch.setattr(loop, "collect_prices", unexpected)
    monkeypatch.setattr(loop, "import_trends", unexpected)

    result = asyncio.run(
        loop.prepare_current_trends_once(
            SimpleNamespace(alpaca_key=object(), alpaca_secret=object()),
            candidate=TEST_CANDIDATE,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "prepared"
    assert [call[0] for call in calls] == ["inspect", "snapshot", "inspect"]
    assert not (tmp_path / ".secrets").exists()


def test_current_trends_preparation_does_not_repeat_an_existing_attempt(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    prepare = getattr(loop, "prepare_current_trends_once", None)
    assert prepare is not None, "the loop must prepare current trends before triggering research"
    prior_session = date(2026, 9, 11)
    attempt = (
        tmp_path
        / ".secrets"
        / "nexus-agent-paper"
        / "trends"
        / f"{prior_session.isoformat()}-{UUID(int=20)}"
    )
    attempt.mkdir(mode=0o700, parents=True)

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            start_session=date(2025, 9, 12),
            prior_session=prior_session,
            evidence_ready=False,
            snapshot_ready=False,
        )

    async def unexpected(*_args, **_kwargs):
        raise AssertionError("an existing attempt directory must prevent a duplicate call")

    monkeypatch.setattr(loop, "_inspect_current_trends_scope", inspect, raising=False)
    monkeypatch.setattr(loop, "collect_prices", unexpected)
    monkeypatch.setattr(loop, "import_trends", unexpected, raising=False)

    result = asyncio.run(
        prepare(
            SimpleNamespace(alpaca_key=object(), alpaca_secret=object()),
            candidate=TEST_CANDIDATE,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "unavailable"


def test_current_trends_preparation_stops_after_known_collection_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: loop.Path
) -> None:
    prior_session = date(2026, 9, 11)

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            start_session=date(2025, 9, 12),
            prior_session=prior_session,
            evidence_ready=False,
            snapshot_ready=False,
        )

    async def collect(*_args, **_kwargs):
        return {"status": "failed", "code": "ALPACA_PRICES_STATUS_REJECTED"}

    async def unexpected_import(*_args, **_kwargs):
        raise AssertionError("a failed collection must not be imported")

    monkeypatch.setattr(loop, "_inspect_current_trends_scope", inspect)
    monkeypatch.setattr(loop, "collection_window", lambda *_args, **_kwargs: ("request", {}))
    monkeypatch.setattr(loop, "collect_prices", collect)
    monkeypatch.setattr(loop, "import_trends", unexpected_import)

    result = asyncio.run(
        loop.prepare_current_trends_once(
            SimpleNamespace(alpaca_key=object(), alpaca_secret=object()),
            candidate=TEST_CANDIDATE,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            now=NOW,
            expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        )
    )

    assert result == "unavailable"


@pytest.mark.parametrize("failure_boundary", ["collector", "importer"])
def test_current_trends_preparation_preserves_unknown_external_outcomes(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: loop.Path,
    failure_boundary: str,
) -> None:
    prior_session = date(2026, 9, 11)

    async def inspect(
        _settings, *, account_id, now, expected_calendar_authority_id, candidate=None
    ):
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        return SimpleNamespace(
            instrument_id=UUID(int=20),
            start_session=date(2025, 9, 12),
            prior_session=prior_session,
            evidence_ready=False,
            snapshot_ready=False,
        )

    async def collect(*_args, **_kwargs):
        if failure_boundary == "collector":
            raise ValueError("collection outcome is unknown")
        return {"status": "collected", "readback_verified": True}

    async def import_context(*_args, **_kwargs):
        if failure_boundary == "importer":
            raise ValueError("import outcome is unknown")
        raise AssertionError("the importer must not run after a collector exception")

    monkeypatch.setattr(loop, "_inspect_current_trends_scope", inspect)
    monkeypatch.setattr(loop, "collection_window", lambda *_args, **_kwargs: ("request", {}))
    monkeypatch.setattr(loop, "collect_prices", collect)
    monkeypatch.setattr(loop, "import_trends", import_context)

    with pytest.raises(ValueError, match="outcome is unknown"):
        asyncio.run(
            loop.prepare_current_trends_once(
                SimpleNamespace(alpaca_key=object(), alpaca_secret=object()),
                candidate=TEST_CANDIDATE,
                account_id=UUID(int=1),
                repo_root=tmp_path,
                now=NOW,
                expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
            )
        )


@pytest.mark.parametrize(
    ("published", "expected"),
    [(True, None), (False, A.STOP_PERFORMANCE_UNAVAILABLE)],
)
def test_performance_executor_publishes_exact_due_close_once(
    monkeypatch: pytest.MonkeyPatch,
    published: bool,
    expected: loop.AgentPaperLoopAction | None,
) -> None:
    close_at = datetime(2026, 9, 11, 20, 0, tzinfo=UTC)
    received: list[tuple[UUID, datetime]] = []

    async def publish(_settings, *, account_id, as_of):
        received.append((account_id, as_of))
        return published

    monkeypatch.setattr(loop, "publish_due_performance_once", publish)
    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=A.PUBLISH_PERFORMANCE,
            snapshot=snapshot(performance_due_at=close_at),
        )
    )

    assert result == expected
    assert received == [(UUID(int=1), close_at)]


def test_evaluation_performance_executor_suppresses_session_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    close_at = datetime(2026, 9, 11, 20, 0, tzinfo=UTC)
    evaluation_account_id = UUID(int=103)
    received: list[tuple[UUID, datetime, bool]] = []

    async def publish(
        _settings,
        *,
        account_id,
        as_of,
        enqueue_session_summary=True,
    ):
        received.append((account_id, as_of, enqueue_session_summary))
        return True

    monkeypatch.setattr(loop, "publish_due_performance_once", publish)
    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=A.PUBLISH_EVALUATION_PERFORMANCE,
            snapshot=snapshot(
                evaluation_id=UUID(int=101),
                evaluation_slot_at=SLOT,
                cycle_status="evaluation_performance_due",
                performance_due_at=close_at,
                action_account_id=evaluation_account_id,
            ),
        )
    )

    assert result is None
    assert received == [(evaluation_account_id, close_at, False)]


@pytest.mark.parametrize(
    ("paper_action", "expected"),
    [
        ("no_data", A.STOP_ORDER_UNAVAILABLE),
        ("no_capacity", A.STOP_ORDER_UNAVAILABLE),
        ("filled", None),
    ],
)
def test_order_executor_surfaces_only_known_no_trade_stop(
    monkeypatch: pytest.MonkeyPatch,
    paper_action: str,
    expected: loop.AgentPaperLoopAction | None,
) -> None:
    async def advance(_settings, request):
        assert request.agent_cycle_id == UUID(int=2)
        assert request.agent_market_window_id == UUID(int=4)
        assert request.idempotency_key.endswith(f":{UUID(int=4)}")
        return {
            "status": "submitted",
            "action": paper_action,
            "order_id": str(request.order_id),
        }

    monkeypatch.setattr(loop, "run_paper_once", advance)
    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=loop.AgentPaperLoopAction.ADVANCE_ORDER,
            snapshot=snapshot(
                cycle_id=UUID(int=2),
                cycle_status="awaiting_market",
                market_window_ready=True,
                market_window_id=UUID(int=4),
                has_open_order=True,
                order_id=UUID(int=3),
            ),
        )
    )

    assert result == expected


def test_cycle_view_accepts_real_cycle_bound_scope_and_delays_collection() -> None:
    order_id, window_end = UUID(int=3), datetime(2026, 9, 14, 14, 12, tzinfo=UTC)
    cycle_id = UUID(int=2)
    view = SimpleNamespace(
        cycle_id=cycle_id,
        status="awaiting_market",
        decision_slot_at=SLOT,
        order_ids=(order_id,),
        execution_market=SimpleNamespace(status="pending"),
    )
    market_scope = AgentPaperMarketScope(
        cycle_id=cycle_id,
        instrument_id=UUID(int=4),
        execution_source_policy_id=PAPER_SCHWAB_EXECUTION_SOURCE_POLICY_ID,
        window_start=window_end - timedelta(minutes=5),
        window_end=window_end,
    )
    calendar = loop.ServiceCalendarAuthority(
        calendar_authority_id=CALENDAR_AUTHORITY_ID,
        as_of=NOW,
        local_date=NOW.date(),
        session=NOW.date(),
        decision_window_start_at=NOW - timedelta(hours=3),
        market_open_at=NOW - timedelta(minutes=35),
        market_close_at=NOW + timedelta(hours=6),
        next_session=NOW.date() + timedelta(days=1),
        next_decision_window_start_at=NOW + timedelta(hours=21),
        next_market_close_at=NOW + timedelta(days=1, hours=6),
    )
    result = loop.snapshot_from_cycle_view(
        now=NOW,
        view=view,
        research_job=None,
        market_scope=market_scope,
        calendar=calendar,
    )
    assert result.order_id == order_id
    assert result.market_window_start_at == window_end - timedelta(minutes=5)
    schwab_partial = loop.snapshot_from_cycle_view(
        now=NOW,
        view=SimpleNamespace(
            cycle_id=cycle_id,
            status="partially_filled",
            decision_slot_at=SLOT,
            order_ids=(order_id,),
        ),
        research_job=None,
        market_scope=None,
        calendar=calendar,
        additional_market_windows_allowed=False,
    )
    assert schwab_partial.market_window_start_at is None
    assert loop.choose_loop_action(schwab_partial) == A.STOP_ORDER_UNAVAILABLE
    assert result.market_window_end_at == window_end + timedelta(seconds=60)
    assert result.has_open_order is True
    with pytest.raises(RuntimeError, match="AGENT_PAPER_LOOP_RESULT_UNKNOWN"):
        loop.snapshot_from_cycle_view(
            now=NOW,
            view=view,
            research_job=None,
            market_scope=market_scope.model_copy(update={"cycle_id": UUID(int=5)}),
            calendar=calendar,
        )


def test_cycle_view_selects_one_explicit_open_order_from_multi_order_cycle() -> None:
    first_order_id = UUID(int=31)
    second_order_id = UUID(int=32)
    instrument_id = UUID(int=41)
    cycle_id = UUID(int=2)
    window_end = datetime(2026, 9, 14, 14, 12, tzinfo=UTC)
    view = SimpleNamespace(
        cycle_id=cycle_id,
        status="partially_filled",
        decision_slot_at=SLOT,
        order_ids=(first_order_id, second_order_id),
        execution_market=SimpleNamespace(status="pending"),
    )
    scope = AgentPaperMarketScope(
        cycle_id=cycle_id,
        instrument_id=instrument_id,
        execution_source_policy_id=PAPER_SCHWAB_EXECUTION_SOURCE_POLICY_ID,
        window_start=window_end - timedelta(minutes=5),
        window_end=window_end,
    )
    calendar = loop.ServiceCalendarAuthority(
        calendar_authority_id=CALENDAR_AUTHORITY_ID,
        as_of=NOW,
        local_date=NOW.date(),
        session=NOW.date(),
        decision_window_start_at=NOW - timedelta(hours=3),
        market_open_at=NOW - timedelta(minutes=35),
        market_close_at=NOW + timedelta(hours=6),
        next_session=NOW.date() + timedelta(days=1),
        next_decision_window_start_at=NOW + timedelta(hours=21),
        next_market_close_at=NOW + timedelta(days=1, hours=6),
    )

    result = loop.snapshot_from_cycle_view(
        now=NOW,
        view=view,
        research_job=None,
        market_scope=scope,
        calendar=calendar,
        active_order_id=second_order_id,
        active_instrument_id=instrument_id,
        active_order_status="submitted",
    )

    assert result.order_id == second_order_id
    assert result.instrument_id == instrument_id
    assert result.has_open_order is True
    assert result.cycle_status == "awaiting_market"
    assert loop.choose_loop_action(result) == A.WAIT_FOR_MARKET


def test_multi_order_selector_finishes_partial_before_next_submitted_order() -> None:
    submitted_order = UUID(int=31)
    partial_order = UUID(int=32)
    terminal_order = UUID(int=33)

    selected = loop.select_active_order_identity(
        (
            (submitted_order, UUID(int=41), "submitted"),
            (partial_order, UUID(int=42), "partially_filled"),
            (terminal_order, UUID(int=43), "filled"),
        ),
        additional_market_windows_allowed=True,
    )

    assert selected == (partial_order, UUID(int=42))


def test_multi_order_selector_does_not_starve_submitted_schwab_order() -> None:
    submitted_order = UUID(int=31)
    partial_order = UUID(int=32)

    selected = loop.select_active_order_identity(
        (
            (partial_order, UUID(int=42), "partially_filled"),
            (submitted_order, UUID(int=41), "submitted"),
        ),
        additional_market_windows_allowed=False,
    )

    assert selected == (submitted_order, UUID(int=41))


@pytest.mark.parametrize(
    "status",
    ["reconciling", "proposed", "awaiting_approval", "risk_approved", "unknown", ""],
)
@pytest.mark.parametrize("additional_windows", [False, True])
def test_multi_order_selector_stops_on_unresolved_order_state(
    status: str, additional_windows: bool
) -> None:
    with pytest.raises(RuntimeError, match="AGENT_PAPER_LOOP_RESULT_UNKNOWN"):
        loop.select_active_order_identity(
            (
                (UUID(int=31), UUID(int=41), status),
                (UUID(int=32), UUID(int=42), "submitted"),
            ),
            additional_market_windows_allowed=additional_windows,
        )


def test_collect_window_executor_binds_the_selected_order_instrument(monkeypatch) -> None:
    instrument_id = UUID(int=41)
    received = []

    async def collect(_settings, request, **_kwargs):
        received.append(request)
        return True

    monkeypatch.setattr(loop, "load_agent_paper_service_environment", lambda *_a, **_k: {})
    monkeypatch.setattr(loop, "collect_window_once", collect)

    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=A.COLLECT_WINDOW,
            snapshot=snapshot(
                cycle_id=UUID(int=2),
                cycle_status="awaiting_market",
                has_open_order=True,
                order_id=UUID(int=3),
                instrument_id=instrument_id,
            ),
        )
    )

    assert result is None
    assert len(received) == 1
    assert received[0].instrument_id == instrument_id


@pytest.mark.parametrize(
    "changes",
    [
        {"trigger_attempt_slot_at": SLOT},
        {"trigger_failure_code": "SCHWAB_L1_INCOMPLETE"},
        {"trigger_attempt_slot_at": SLOT, "trigger_failure_code": "UNRECOGNIZED"},
    ],
)
def test_trigger_failure_snapshot_requires_complete_known_identity(changes):
    assert loop.choose_loop_action(snapshot(**changes)) == A.STOP_RESULT_UNKNOWN


@pytest.mark.parametrize(
    "failure_code",
    [
        "AGENT_PAPER_PROVIDER_CAPACITY_EXCEEDED",
        "RISK_INPUT_REQUIRED",
        "AGENT_PAPER_SCHEDULED_SLOT_MISSED",
    ],
)
def test_persisted_trigger_failure_is_terminal_for_current_slot_and_allows_future_slot(
    failure_code: str,
) -> None:
    current = snapshot(
        trigger_attempt_slot_at=SLOT,
        trigger_failure_code=failure_code,
    )
    future = snapshot(
        now=NOW + timedelta(days=1),
        trigger_attempt_slot_at=SLOT,
        trigger_failure_code=failure_code,
    )

    assert loop.choose_loop_action(current) == A.WAIT_FOR_SLOT
    assert loop.choose_loop_action(future) == A.TRIGGER


def test_capacity_invalid_is_not_a_persisted_terminal_slot() -> None:
    assert (
        loop.choose_loop_action(
            snapshot(
                trigger_attempt_slot_at=SLOT,
                trigger_failure_code="AGENT_PAPER_PROVIDER_CAPACITY_INVALID",
            )
        )
        == A.STOP_RESULT_UNKNOWN
    )


@pytest.mark.parametrize("at", [NOW, NOW + timedelta(days=1)])
def test_policy_unconfirmed_keeps_host_waiting_across_slots(at):
    state = snapshot(
        now=at,
        cycle_id=UUID(int=101),
        cycle_status="unavailable",
        cycle_result_code="POLICY_UNCONFIRMED",
        cycle_slot_at=SLOT,
    )
    assert loop.choose_loop_action(state) == A.WAIT_FOR_SLOT


@pytest.mark.parametrize("status", ["researching", "unavailable"])
@pytest.mark.parametrize("close_hour", [20, 17], ids=["normal-close", "half-day"])
def test_policy_wait_publishes_close_once_then_keeps_waiting(status, close_hour):
    close = NOW.replace(hour=close_hour)
    state = snapshot(
        now=close,
        cycle_id=UUID(int=101),
        cycle_status=status,
        cycle_result_code="POLICY_UNCONFIRMED",
        cycle_slot_at=SLOT,
        performance_due_at=close,
    )
    assert loop.choose_loop_action(state) == A.PUBLISH_PERFORMANCE
    for at in (close, close + timedelta(seconds=1), NOW + timedelta(days=1)):
        assert (
            loop.choose_loop_action(replace(state, now=at, performance_due_at=None))
            == A.WAIT_FOR_SLOT
        )


@pytest.mark.parametrize(
    "failure_code",
    ["SCHWAB_L1_INCOMPLETE", "RISK_INPUT_REQUIRED", "AGENT_PAPER_SCHEDULED_SLOT_MISSED"],
)
@pytest.mark.parametrize("persisted", [None, "SCHWAB_L1_FRESHNESS_UNPROVEN"])
def test_trigger_failure_without_matching_persistence_stops_unknown(
    monkeypatch, persisted, failure_code
):
    monkeypatch.setattr(
        loop,
        "load_local_environment",
        lambda *_: {
            **enabled_environment(),
            "ALPACA_API_KEY_ID": "key",
            "ALPACA_API_SECRET_KEY": "secret",
        },
    )

    async def ready(*args, **kwargs):
        return "ready"

    async def failure(*args, **kwargs):
        raise ValueError(failure_code)

    async def read(*args, **kwargs):
        return persisted

    for name in ("prepare_prior_daily_once", "prepare_macro_once", "prepare_current_trends_once"):
        monkeypatch.setattr(loop, name, ready)
    monkeypatch.setattr(loop, "trigger_once", failure)
    monkeypatch.setattr(loop, "_load_persisted_trigger_failure", read)
    with pytest.raises(RuntimeError, match="AGENT_PAPER_LOOP_RESULT_UNKNOWN"):
        asyncio.run(
            loop.execute_agent_paper_loop_action(
                loop.EngineSettings(),
                account_id=UUID(int=1),
                repo_root=Path("/repo"),
                action=A.TRIGGER,
                snapshot=snapshot(),
            )
        )


def test_foreground_loop_logs_safe_execution_phase(
    capsys: pytest.CaptureFixture[str],
) -> None:
    async def inspect() -> loop.AgentPaperLoopSnapshot:
        return snapshot(
            evaluation_id=UUID(int=8),
            evaluation_slot_at=NOW,
            cycle_status="evaluation_pending",
        )

    async def execute(*_args) -> None:
        error = RuntimeError("private-evaluation-canary")
        loop._annotate_agent_paper_failure(error, phase="prepare_pair")
        raise error

    with pytest.raises(RuntimeError, match="private-evaluation-canary"):
        asyncio.run(
            loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=asyncio.sleep,
                heartbeat=noop_heartbeat,
                clock=lambda: NOW,
            )
        )

    captured = capsys.readouterr()
    assert captured.out == ""
    assert json.loads(captured.err) == {
        "error_code": "AGENT_PAPER_LOOP_RESULT_UNKNOWN",
        "event": "agent_paper_loop_failure",
        "failure_action": "advance_evaluation",
        "failure_phase": "prepare_pair",
        "failure_stage": "execute",
        "occurred_at": NOW.isoformat(),
    }
    assert "private-evaluation-canary" not in captured.err


def test_local_runner_forwards_deterministic_runtime_clock(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    @contextmanager
    def isolated_lock():
        yield

    async def select_calendar(_settings) -> UUID:
        return CALENDAR_AUTHORITY_ID

    async def controlled_sleep(_seconds: float) -> None:
        return None

    def clock() -> datetime:
        return NOW

    def monotonic() -> float:
        return 42.0

    async def run_loop(**kwargs) -> loop.AgentPaperLoopAction:
        assert kwargs["sleep"] is controlled_sleep
        assert kwargs["clock"] is clock
        assert kwargs["monotonic"] is monotonic
        return A.STOP_REQUESTED

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", lambda: isolated_lock())
    monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", select_calendar)
    monkeypatch.setattr(loop, "run_foreground_loop", run_loop)

    result = asyncio.run(
        loop.run_local_agent_paper_loop(
            loop.EngineSettings(database_url="postgresql+asyncpg://user:password@127.0.0.1/nexus"),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            sleep=controlled_sleep,
            clock=clock,
            monotonic=monotonic,
        )
    )

    assert result is A.STOP_REQUESTED


def test_evaluation_advance_freezes_shared_market_facts_before_creating_lanes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env_file = explicit_service_config(tmp_path)
    evaluation_id = UUID(int=101)
    seen: list[tuple[UUID, datetime]] = []

    async def ready(*_args, **_kwargs):
        return "ready"

    async def prepare_slot(
        settings,
        *,
        evaluation_id,
        decision_slot_at,
        repo_root,
        expected_calendar_authority_id,
        process_environment,
    ):
        assert settings.alpaca_key.get_secret_value() == "alpaca-key"
        assert repo_root == tmp_path
        assert expected_calendar_authority_id == CALENDAR_AUTHORITY_ID
        assert process_environment["NEXUS_SCHWAB_APP_KEY"] == "schwab-key"
        seen.append((evaluation_id, decision_slot_at))
        return SimpleNamespace(status="running")

    def unexpected_database(*_args, **_kwargs):
        pytest.fail("evaluation advance must freeze shared market facts first")

    monkeypatch.setattr(loop, "prepare_prior_daily_once", ready)
    monkeypatch.setattr(loop, "prepare_macro_once", ready)
    monkeypatch.setattr(loop, "prepare_current_trends_once", ready)
    monkeypatch.setattr(loop, "prepare_agent_version_slot_once", prepare_slot, raising=False)
    monkeypatch.setattr(loop, "create_async_engine", unexpected_database)

    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            action=A.ADVANCE_EVALUATION,
            snapshot=snapshot(
                evaluation_id=evaluation_id,
                evaluation_slot_at=SLOT,
                cycle_status="evaluation_pending",
            ),
            env_file=env_file,
        )
    )

    assert result is None
    assert seen == [(evaluation_id, SLOT)]


def test_evaluation_advance_annotates_prepare_pair_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env_file = explicit_service_config(tmp_path)

    async def ready(*_args, **_kwargs):
        return "ready"

    async def fail(*_args, **_kwargs):
        raise RuntimeError("private-pair-canary")

    monkeypatch.setattr(loop, "prepare_prior_daily_once", ready)
    monkeypatch.setattr(loop, "prepare_macro_once", ready)
    monkeypatch.setattr(loop, "prepare_current_trends_once", ready)
    monkeypatch.setattr(loop, "prepare_agent_version_slot_once", fail)

    with pytest.raises(RuntimeError, match="private-pair-canary") as caught:
        asyncio.run(
            loop.execute_agent_paper_loop_action(
                loop.EngineSettings(),
                account_id=UUID(int=1),
                repo_root=tmp_path,
                action=A.ADVANCE_EVALUATION,
                snapshot=snapshot(
                    evaluation_id=UUID(int=101),
                    evaluation_slot_at=SLOT,
                    cycle_status="evaluation_pending",
                ),
                env_file=env_file,
            )
        )

    assert getattr(caught.value, "_nexus_agent_paper_failure_phase") == "prepare_pair"


def test_evaluation_closes_exactly_when_prior_daily_preparation_is_unavailable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env_file = explicit_service_config(tmp_path)
    evaluation_id = UUID(int=101)
    closed: list[str] = []

    async def unavailable(*_args, **_kwargs):
        return "unavailable"

    async def close(*_args, reason_code, **_kwargs):
        closed.append(reason_code)

    async def unexpected(*_args, **_kwargs):
        pytest.fail("unavailable prior daily authority must not call realtime providers")

    monkeypatch.setattr(loop, "prepare_prior_daily_once", unavailable)
    monkeypatch.setattr(loop, "_close_unrecoverable_evaluation_once", close, raising=False)
    monkeypatch.setattr(loop, "prepare_agent_version_slot_once", unexpected)

    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=tmp_path,
            action=A.ADVANCE_EVALUATION,
            snapshot=snapshot(
                evaluation_id=evaluation_id,
                evaluation_slot_at=SLOT,
                cycle_status="evaluation_pending",
            ),
            env_file=env_file,
        )
    )

    assert result is None
    assert closed == ["PAIR_PRIOR_DAILY_UNAVAILABLE"]


@pytest.mark.parametrize(
    "failure_code",
    [
        "SCHWAB_L1_INCOMPLETE",
        "AGENT_PAPER_PROVIDER_CAPACITY_EXCEEDED",
        "RISK_INPUT_REQUIRED",
        "AGENT_PAPER_SCHEDULED_SLOT_MISSED",
    ],
)
def test_executor_reinspects_persisted_slot_after_known_schwab_trigger_failure(
    monkeypatch: pytest.MonkeyPatch,
    failure_code: str,
) -> None:
    monkeypatch.setattr(
        loop,
        "load_local_environment",
        lambda *_args: {
            **enabled_environment(),
            "ALPACA_API_KEY_ID": "key",
            "ALPACA_API_SECRET_KEY": "secret",
        },
    )

    async def ready(*_args, **_kwargs):
        return "ready"

    async def fail_known(*_args, **_kwargs):
        raise ValueError(failure_code)

    async def persisted_failure(database_url, *, account_id, decision_slot_at):
        assert database_url == loop.EngineSettings().database_url
        assert account_id == UUID(int=1)
        assert decision_slot_at == SLOT
        return failure_code

    monkeypatch.setattr(loop, "prepare_prior_daily_once", ready)
    monkeypatch.setattr(loop, "prepare_macro_once", ready)
    monkeypatch.setattr(loop, "prepare_current_trends_once", ready)
    monkeypatch.setattr(loop, "trigger_once", fail_known)
    monkeypatch.setattr(
        loop,
        "_load_persisted_trigger_failure",
        persisted_failure,
        raising=False,
    )

    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            loop.EngineSettings(),
            account_id=UUID(int=1),
            repo_root=loop.Path("/repo"),
            action=loop.AgentPaperLoopAction.TRIGGER,
            snapshot=snapshot(),
        )
    )

    assert result is None


@pytest.mark.parametrize("action", [A.RUN_RESEARCH_JOB, A.RUN_EVALUATION_RESEARCH_JOB])
@pytest.mark.parametrize("explicit_file", [False, True])
def test_research_executor_uses_frozen_binding_with_pending_default_configuration(
    monkeypatch, tmp_path, codex_model_ready, action, explicit_file
):
    frozen_model = UUID(int=741)
    environment = service_ready_environment() | {
        "NEXUS_FORMAL_BUDGET_PROTECTION_ENABLED": "true",
        "NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID": str(frozen_model),
    }
    settings = loop._FileEngineSettings.model_validate(
        environment | {"NEXUS_RELEASE_REVISION": "a" * 40}
    )
    observed = []

    async def bound(*_args, **_kwargs):
        return environment, str(CALENDAR_AUTHORITY_ID)

    async def profile(*_args, **_kwargs):
        return True

    def pending(*_args, **_kwargs):
        return loop._FileEngineSettings.model_validate(
            environment | {"NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID": str(UUID(int=742))}
        )

    async def run(current, **kwargs):
        loop.require_formal_host_configuration_match(settings, current)
        assert current.release_revision == settings.release_revision
        assert current.agent_paper_formal_model_config_id == frozen_model
        assert current.openai_api_key is None
        assert not current.provider_jobs_enabled
        observed.append(kwargs)
        return True

    monkeypatch.setattr(loop, "_load_bound_loop_environment", bound)
    monkeypatch.setattr(loop, "resolve_formal_host_cycle_profile", profile)
    monkeypatch.setattr(loop, "local_settings", pending)
    monkeypatch.setattr(loop, "run_cycle_job_once", run)
    monkeypatch.setattr(loop, "run_agent_worker_once", run)
    result = asyncio.run(
        loop.execute_agent_paper_loop_action(
            settings,
            account_id=UUID(int=1),
            repo_root=tmp_path,
            action=action,
            snapshot=snapshot(cycle_id=UUID(int=2), research_job_id=UUID(int=3)),
            env_file=tmp_path / "infra/.env.local" if explicit_file else None,
        )
    )
    assert result is None
    assert len(observed) == 1


def test_manual_preparation_diagnostic_preserves_only_safe_phase_and_code(capsys):
    error = ValueError("MANUAL_RESULT_UNKNOWN")
    error._nexus_agent_paper_failure_phase = "trigger_reservation"
    error._nexus_agent_paper_failure_code = "CANDIDATE_BATCH_INVALID"
    loop._emit_agent_paper_unknown_failure("execute", NOW, error=error)
    payload = json.loads(capsys.readouterr().err)
    assert payload["failure_phase"] == "trigger_reservation"
    assert payload["failure_code"] == "CANDIDATE_BATCH_INVALID"
    error._nexus_agent_paper_failure_code = "private-credential-canary"
    loop._emit_agent_paper_unknown_failure("execute", NOW, error=error)
    captured = capsys.readouterr().err
    assert "private-credential-canary" not in captured
    assert "failure_code" not in json.loads(captured)


@pytest.mark.parametrize("failure", [TimeoutError("private-wake"), RuntimeError("private-wake")])
def test_pending_work_failure_has_safe_inspection_site(capsys, failure):
    async def inspect():
        return loop.AgentPaperLoopSnapshot(now=NOW, enabled=True)

    async def execute(*args):
        raise AssertionError("failed read cannot execute")

    async def sleep(seconds):
        pass

    async def wake():
        raise failure

    from unittest.mock import patch

    with patch.object(loop, "choose_loop_action", return_value=A.WAIT_FOR_SLOT):
        result = asyncio.run(
            loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=sleep,
                heartbeat=noop_heartbeat,
                clock=lambda: NOW,
                wake_for_pending_work=wake,
            )
        )
    assert result == A.STOP_RESULT_UNKNOWN
    data = json.loads(capsys.readouterr().err)
    assert data["failure_stage"] == "inspect"
    assert data["inspection_site"] == "pending_work"
    assert data["failure_kind"] == (
        "timeout" if isinstance(failure, TimeoutError) else "unexpected_exception"
    )
    assert "private-wake" not in str(data)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "closed",
        "proof_rejected",
        "preparing",
        "monitor_busy",
        "formal",
        "formal_rejected",
        "manual_gap",
        "formal_gap",
        "formal_gap_rejected",
        "formal_gap_busy",
        "formal_unconfirmed",
    ],
)
async def test_closed_manual_unknown_keeps_only_restricted_monitoring(case):
    request = UUID(int=55)
    now = NOW
    pulses, ordinary, restricted, holds, dispatched = [], [], [], [], []

    async def inspect():
        if case.startswith("formal"):
            return snapshot(
                now=now,
                cycle_id=request,
                cycle_status="researching",
                research_job_status="failed",
                research_job_id=UUID(int=56),
            )
        return snapshot(
            now=now,
            manual_research_only=True,
            manual_pending_request_id=request,
            manual_pending_status="preparing" if case == "preparing" else "unknown",
        )

    async def execute(*args):
        dispatched.append(args)
        if case.startswith("formal"):
            assert args[0] == A.RESUME
            return A.HOLD_MANUAL_UNKNOWN
        raise AssertionError("Unknown request must never be dispatched")

    async def hold(identity):
        holds.append(identity)
        if case.endswith("_rejected"):
            raise ValueError("HOST_READ_PROBE_STATE_INVALID")

    async def heartbeat(seen_at):
        pulses.append(seen_at)

    async def sleep(seconds):
        nonlocal now
        now += timedelta(seconds=seconds)

    result = await loop.run_foreground_loop(
        inspect=inspect,
        execute=execute,
        sleep=sleep,
        heartbeat=heartbeat,
        clock=lambda: now,
        kick_monitor=ordinary.append,
        kick_restricted_monitor=restricted.append,
        record_manual_unknown_hold=hold,
        monitor_busy=lambda: case in ("monitor_busy", "formal_gap_busy"),
        monitor_confirmed=lambda: "gap" not in case and case != "formal_unconfirmed",
        can_verify_formal_hold=lambda: "gap" in case,
        shutdown_requested=lambda: len(restricted) == 3,
    )
    assert len(dispatched) == int(case.startswith("formal")) and ordinary == [NOW]
    if case in ("closed", "formal", "formal_gap"):
        assert result == A.STOP_REQUESTED and holds == [request]
        assert len(pulses) >= 5 and len(restricted) == 3
        assert pulses == sorted(pulses)
    else:
        assert result == A.STOP_RESULT_UNKNOWN and not restricted
        assert holds == ([request] if case.endswith("_rejected") else [])


def test_unrelated_monitor_unknown_keeps_priority_over_manual_hold():
    current = snapshot(
        manual_research_only=True,
        manual_pending_request_id=UUID(int=55),
        manual_pending_status="unknown",
        monitor_trigger_id=UUID(int=56),
        monitor_trigger_status="unknown",
    )
    assert loop.choose_loop_action(current) == A.STOP_RESULT_UNKNOWN


@pytest.mark.parametrize("durable", [True, False])
def test_only_confirmed_pause_failure_can_schedule_restricted_monitor(monkeypatch, capsys, durable):
    from nexus.ops.pending_probe import ReadProbeDeadline

    start = NOW
    current = start
    original_monitor = []
    restricted = []
    heartbeats = []
    inspections = []
    deadline = ReadProbeDeadline(
        "independent_proof",
        10_000,
        15_000,
        read_phase_ms=(
            ("before_manual_requests", 2_000),
            ("independent_proof", 10_000),
            ("private-marker", 7_000),
            ("native_claims", 20_000),
        ),
    )

    async def inspect():
        inspections.append(current)
        return loop.AgentPaperLoopSnapshot(
            now=current, enabled=True, next_decision_window_start_at=start + timedelta(hours=2)
        )

    async def execute(*_):
        pytest.fail("a held host attempted a paid action")

    async def sleep(seconds):
        nonlocal current
        current += timedelta(seconds=seconds)

    async def heartbeat(seen):
        heartbeats.append(seen)

    async def read(*_):
        assert not restricted
        return deadline

    async def publish(value):
        assert value is deadline
        if not durable:
            raise ValueError("HOST_READ_PROBE_STATE_INVALID")
        return True

    monkeypatch.setattr(loop, "bounded_probe", read)
    monkeypatch.setattr(loop, "choose_loop_action", lambda _: A.WAIT_FOR_SLOT)
    action = asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=heartbeat,
            clock=lambda: current,
            monotonic=lambda: (current - start).total_seconds(),
            wake_for_pending_work=lambda: asyncio.sleep(0),
            record_probe=publish,
            kick_monitor=original_monitor.append,
            kick_restricted_monitor=restricted.append,
            shutdown_requested=lambda: current >= start + timedelta(minutes=1),
        )
    )
    assert inspections == [start]
    assert original_monitor == [start]
    timing = [
        json.loads(line)
        for line in capsys.readouterr().err.splitlines()
        if '"event": "agent_paper_pending_read_deadline"' in line
    ]
    assert len(timing) == 1
    assert timing[0]["read_phase_ms"] == {
        "before_manual_requests": 2_000,
        "independent_proof": 10_000,
    }
    if durable:
        assert action is A.STOP_REQUESTED
        assert restricted == [start + timedelta(seconds=30), start + timedelta(seconds=45)]
        assert all(seen in heartbeats for seen in restricted)
    else:
        assert action is A.STOP_RESULT_UNKNOWN
        assert not restricted


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["slow", "shutdown", "failed", "cancel"])
async def test_supervised_wait_preserves_wake_and_does_not_expire_progress(case):
    # A 2 s pending check, a 15 s idle interval, and a 6 s write are each
    # admissible. Together they previously expired the supervisor's 23 s clock.
    from nexus.ops.split_process import _PULSE_LIMIT

    elapsed = 0.0
    shutdown = False
    pulses = []
    probes = []
    kicks = []

    async def inspect():
        if probes:
            return loop.AgentPaperLoopSnapshot(now=NOW, enabled=False)
        return loop.AgentPaperLoopSnapshot(
            now=NOW - timedelta(minutes=2),
            calendar_authority_id=UUID(int=9),
            decision_window_start_at=NOW,
            decision_window_end_at=NOW + timedelta(hours=6),
            next_decision_window_start_at=NOW + timedelta(days=1),
        )

    async def execute(*_):
        raise AssertionError("idle renewals must not dispatch")

    async def sleep(seconds):
        nonlocal elapsed
        elapsed += seconds

    async def heartbeat(seen_at):
        nonlocal elapsed, shutdown
        if probes and elapsed < 32:
            if case == "failed":
                raise TimeoutError
            if case == "cancel":
                raise asyncio.CancelledError
            shutdown = case == "shutdown"
        elapsed += 6 if elapsed >= 32 else 0.1
        pulses.append(elapsed)

    async def pending():
        nonlocal elapsed
        probes.append(elapsed)
        elapsed += 2
        return len(probes) > 1

    run = loop.run_foreground_loop(
        inspect=inspect,
        execute=execute,
        sleep=sleep,
        heartbeat=heartbeat,
        wake_for_pending_work=pending,
        supervised=True,
        kick_monitor=lambda _: kicks.append(elapsed),
        shutdown_requested=lambda: shutdown,
        clock=lambda: NOW + timedelta(seconds=elapsed),
        monotonic=lambda: elapsed,
    )
    if case == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await run
    elif case == "slow":
        assert await run == A.STOP_DISABLED
        assert max(b - a for a, b in zip(pulses, pulses[1:])) < _PULSE_LIMIT
        assert probes == pytest.approx([15.2, 38.2])
    else:
        assert await run == (A.STOP_REQUESTED if case == "shutdown" else A.STOP_RESULT_UNKNOWN)
    assert kicks == pytest.approx([pulses[0], *(probe + 2 for probe in probes)])
    if case != "slow":
        assert probes == pytest.approx([15.2])


@pytest.mark.asyncio
async def test_supervised_action_wait_preserves_scan_cadence_and_original_deadline():
    from nexus.ops.split_process import _PULSE_LIMIT

    elapsed = 0.0
    completed, actions, kicks = [], [], []
    original_deadline = 24.0
    end = asyncio.Event()

    async def inspect():
        return snapshot()

    async def execute(action, _):
        actions.append(action)
        await end.wait()
        assert elapsed == original_deadline
        return A.STOP_DISABLED

    async def heartbeat(_):
        nonlocal elapsed
        if elapsed == 15:
            elapsed += 9
        completed.append(elapsed)
        if elapsed >= original_deadline:
            end.set()

    async def sleep(delay):
        nonlocal elapsed
        if end.is_set():
            return
        elapsed += delay
        if elapsed > original_deadline:
            end.set()

    result = await loop.run_foreground_loop(
        inspect=inspect,
        execute=execute,
        sleep=sleep,
        heartbeat=heartbeat,
        clock=lambda: NOW + timedelta(seconds=elapsed),
        monotonic=lambda: elapsed,
        kick_monitor=lambda at: kicks.append((at - NOW).total_seconds()),
        supervised=True,
    )
    assert result == A.STOP_DISABLED and actions == [A.TRIGGER]
    assert max(b - a for a, b in zip(completed, completed[1:])) < _PULSE_LIMIT
    assert kicks == [0.0, 15.0, original_deadline]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["slow", "failed", "shutdown", "cancel"])
async def test_supervised_snapshot_starts_after_fresh_pending_boundary(case):
    from nexus.ops.split_process import _PULSE_LIMIT

    elapsed = 0.0
    completed, kicks, requests, reads = [], [], [], []
    shutdown = False

    async def inspect():
        nonlocal elapsed
        reads.append(elapsed)
        if not requests:
            return loop.AgentPaperLoopSnapshot(
                now=NOW - timedelta(minutes=2),
                calendar_authority_id=UUID(int=9),
                decision_window_start_at=NOW,
                decision_window_end_at=NOW + timedelta(hours=6),
                next_decision_window_start_at=NOW + timedelta(days=1),
            )
        elapsed += 12
        assert elapsed - completed[-1] < _PULSE_LIMIT
        return loop.AgentPaperLoopSnapshot(now=NOW, enabled=False)

    async def pending():
        nonlocal elapsed
        requests.append(elapsed)
        elapsed += 12
        return True

    async def beat(_):
        nonlocal shutdown
        if requests:
            if case == "cancel":
                raise asyncio.CancelledError
            if case == "failed":
                raise TimeoutError
            shutdown = case == "shutdown"
        completed.append(elapsed)

    async def sleep(delay):
        nonlocal elapsed
        elapsed += delay

    async def execute(*args):
        raise AssertionError("inspection must not grant an action")

    run = loop.run_foreground_loop(
        inspect=inspect,
        execute=execute,
        sleep=sleep,
        heartbeat=beat,
        supervised=True,
        wake_for_pending_work=pending,
        kick_monitor=lambda at: kicks.append(elapsed),
        shutdown_requested=lambda: shutdown,
        clock=lambda: NOW + timedelta(seconds=elapsed),
        monotonic=lambda: elapsed,
    )
    if case == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await run
    else:
        assert (
            await run
            == {
                "slow": A.STOP_DISABLED,
                "failed": A.STOP_RESULT_UNKNOWN,
                "shutdown": A.STOP_REQUESTED,
            }[case]
        )
    assert len(reads) == (2 if case == "slow" else 1)
    assert requests == [15]
    assert kicks == [0, 27]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["slow", "stale", "stuck", "shutdown", "cleanup"])
async def test_read_checkpoints_require_finished_steps_and_current_bucket(case):
    elapsed = 299.0 if case == "stale" else 0.0
    completed, inspected = [], []
    shutdown = False

    async def beat(_):
        completed.append(elapsed)

    async def unexpected(*_):
        raise AssertionError("no task dispatch on a stale or incomplete read")

    async def inspect(boundary):
        nonlocal elapsed, shutdown
        inspected.append(elapsed)
        if case in ("stale", "stuck"):
            if len(inspected) == 2 and case == "stale":
                return loop.AgentPaperLoopSnapshot(
                    now=NOW + timedelta(seconds=elapsed), enabled=False
                )
            prior = elapsed
            elapsed += 2 if case == "stale" else 23
            return snapshot(now=NOW + timedelta(seconds=prior))
        for n in range(3):
            elapsed += 10
            if case == "cleanup" and n == 1:
                raise OSError("incomplete")
            if case == "shutdown" and n == 1:
                shutdown = True
            await boundary()
        return loop.AgentPaperLoopSnapshot(now=NOW, enabled=False)

    run = loop.run_foreground_loop(
        inspect=unexpected,
        staged_inspect=inspect,
        supervised=True,
        execute=unexpected,
        sleep=unexpected,
        heartbeat=beat,
        clock=lambda: NOW + timedelta(seconds=elapsed),
        monotonic=lambda: elapsed,
        shutdown_requested=lambda: shutdown,
    )
    if case == "cleanup":
        with pytest.raises(OSError):
            await run
        assert completed == [0, 10]
    elif case == "shutdown":
        assert await run == A.STOP_REQUESTED and completed == [0, 10]
    elif case == "slow":
        assert await run == A.STOP_DISABLED
        assert completed == [0, 10, 20, 30] and inspected == [0]
    else:
        assert await run == (A.STOP_DISABLED if case == "stale" else A.STOP_RESULT_UNKNOWN)
        assert len(inspected) == (2 if case == "stale" else 1)
        if case == "stuck":
            assert completed == [0]


@pytest.mark.parametrize("guard", ["pass", "blocked", "unknown"])
def test_research_process_precheck_has_no_model_or_runtime_effects(
    tmp_path, monkeypatch, capsys, guard
):
    from nexus.ops import agent_paper_recovery as recovery
    from nexus.paper import history_seal

    env_file = explicit_service_config(tmp_path)
    observed = []

    def check(settings):
        observed.append("check")
        if guard == "blocked":
            raise history_seal.ResearchProcessDiagnosticError("HOST_IDENTITY_UNCONFIRMED")
        if guard == "unknown":
            raise OSError("sensitive-sentinel")

    def unexpected(*args, **kwargs):
        pytest.fail("precheck reached model or runtime")

    monkeypatch.setattr(history_seal, "require_research_intake_processes_quiescent", check)
    monkeypatch.setattr(
        recovery, "require_research_bark_disabled", lambda path: observed.append("bark")
    )
    monkeypatch.setattr(loop, "refresh_subscription", unexpected)
    monkeypatch.setattr(loop, "acquire_agent_paper_lock", unexpected)
    exit_code = loop.main(
        [
            "--service-research-process-check",
            "--repo-root",
            str(tmp_path),
            "--env-file",
            str(env_file),
        ]
    )
    assert observed == ["bark", "check"]
    out = capsys.readouterr()
    assert "sensitive-sentinel" not in out.out + out.err
    report = json.loads(out.out)
    assert report["execution_locked"] is True and report["external_requests"] == 0
    if guard == "pass":
        assert exit_code == 0 and report["status"] == "processes_checked"
    else:
        assert exit_code == 1 and report["status"] == "blocked"
        if guard == "blocked":
            assert report["diagnostic_code"] == "HOST_IDENTITY_UNCONFIRMED"


def test_research_process_precheck_cannot_replace_post_stop_identity_check(
    tmp_path, monkeypatch, capsys
):
    from contextlib import nullcontext

    from nexus.ops import agent_paper_recovery as recovery
    from nexus.ops import managed_exit_reconciliation as receipts
    from nexus.paper import history_seal

    env_file = explicit_service_config(tmp_path)
    calls = []

    def check(settings):
        calls.append("processes")
        if len(calls) > 1:
            raise history_seal.ResearchProcessDiagnosticError("HOST_CHANGED_DURING_CHECK")

    monkeypatch.setattr(history_seal, "require_research_intake_processes_quiescent", check)
    monkeypatch.setattr(recovery, "require_research_bark_disabled", lambda path: None)
    monkeypatch.setattr(loop, "acquire_agent_paper_lock", nullcontext)
    monkeypatch.setattr(receipts, "published_monitor_replacement", lambda *a: None)
    monkeypatch.setattr(receipts, "read_clean_monitor_stop", lambda *a, **kw: ("clean",))
    monkeypatch.setattr(
        loop, "refresh_subscription", lambda *a: pytest.fail("unexpected quota check")
    )
    args = ["--repo-root", str(tmp_path), "--env-file", str(env_file)]
    assert loop.main(["--service-research-process-check", *args]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "processes_checked"
    assert loop.main(["--service-research-only-check", *args]) == 1
    result = json.loads(capsys.readouterr().out)
    assert calls == ["processes", "processes"]
    assert result["status"] == "blocked" and result["execution_locked"] is True
    assert result["blocking_codes"] == ["AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED"]
    assert result["diagnostic_code"] == "HOST_CHANGED_DURING_CHECK"
    assert result["external_requests"] == 0


@pytest.mark.parametrize("fault", ["proof", "process", "lock"])
def test_research_precheck_preserves_first_refusal_without_a_second_probe(
    fault, tmp_path, monkeypatch, capsys
):
    from contextlib import nullcontext
    from types import SimpleNamespace

    from nexus.ops import agent_paper_recovery as recovery
    from nexus.ops import managed_exit_reconciliation as receipts
    from nexus.paper import history_seal
    from sqlalchemy.exc import DBAPIError

    env_file = explicit_service_config(tmp_path)
    calls = []

    def proof(*args, **kwargs):
        calls.append("clean_stop_proof")
        return None if fault == "proof" else ("clean", {}, "schema", None)

    def processes(settings):
        calls.append("research_processes")
        if fault == "process":
            raise history_seal.ResearchProcessDiagnosticError("HOST_SNAPSHOT_UNCONFIRMED")

    async def replacement(*args, **kwargs):
        calls.append("monitor_replacement")
        raise DBAPIError("sensitive", None, SimpleNamespace(sqlstate="55P03"))

    monkeypatch.setattr(loop, "acquire_agent_paper_lock", nullcontext)
    monkeypatch.setattr(receipts, "published_monitor_replacement", lambda *args: None)
    monkeypatch.setattr(receipts, "read_clean_monitor_stop", proof)
    monkeypatch.setattr(recovery, "require_research_bark_disabled", lambda _: None)
    monkeypatch.setattr(history_seal, "require_research_intake_processes_quiescent", processes)
    monkeypatch.setattr(recovery, "inspect_monitor_replacement", replacement)
    args = ["--repo-root", str(tmp_path), "--env-file", str(env_file)]
    assert loop.main(["--service-research-only-check", *args]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["failed_stage"] == calls[-1]
    assert (
        calls
        == ["clean_stop_proof", "research_processes", "monitor_replacement"][
            : {"proof": 1, "process": 2, "lock": 3}[fault]
        ]
    )
    assert result["execution_locked"] and result["external_requests"] == 0
    assert result["stage_elapsed_ms"] >= 0 and "sensitive" not in str(result)
    if fault == "lock":
        assert result["safe_code"] == "RECOVERY_DB_LOCK_UNAVAILABLE"
    elif fault == "process":
        assert result["diagnostic_code"] == "HOST_SNAPSHOT_UNCONFIRMED"


@pytest.mark.parametrize("receipt", ["matched", "wrong", "empty"])
def test_preopen_import_requires_the_exact_projected_observations(monkeypatch, tmp_path, receipt):
    vintage = date(2026, 12, 27)
    day = vintage + timedelta(days=1)
    original = loop.MacroScope(
        TEST_CANDIDATE.instrument_id, vintage, loop._PAPER_MACRO_SERIES - {"DFF"}, False, day
    )
    projected = replace(
        original, ready_series=loop._PAPER_MACRO_SERIES, observation_ids=frozenset({"a"})
    )
    reads = iter((original, projected))

    async def inspect(*args, **kwargs):
        assert kwargs["preopen"]
        return next(reads)

    async def collect(request, **kwargs):
        assert request.series == "DFF" and request.vintage == vintage
        return {"status": "collected", "observation_count": 1}

    async def imported(*args, **kwargs):
        return {
            "status": "imported",
            "visible_observation_count": 0,
            "observation_ids": {"matched": ["a"], "empty": [], "wrong": ["b"]}[receipt],
        }

    monkeypatch.setattr(loop, "_inspect_macro_scope", inspect)
    monkeypatch.setattr(loop, "collect_fred", collect)
    monkeypatch.setattr(loop, "load_fred_collection", lambda path: object())
    monkeypatch.setattr(loop, "import_fred_collection", imported)
    monkeypatch.setattr(loop, "validate_local_import", lambda settings: None)
    monkeypatch.setattr(
        loop,
        "_prepare_current_trends_research_snapshot",
        lambda *a, **k: pytest.fail("premature snapshot"),
    )
    operation = loop.prepare_macro_once(
        SimpleNamespace(),
        candidate=TEST_CANDIDATE,
        fred_key=object(),
        account_id=UUID(int=1),
        repo_root=tmp_path,
        now=datetime(2026, 12, 28, 12, tzinfo=UTC),
        expected_calendar_authority_id=CALENDAR_AUTHORITY_ID,
        preopen=True,
    )
    if receipt == "matched":
        assert asyncio.run(operation) == "prepared"
    else:
        with pytest.raises(RuntimeError, match="AGENT_PAPER_LOOP_RESULT_UNKNOWN"):
            asyncio.run(operation)


@pytest.mark.asyncio
async def test_busy_scan_keeps_independent_heartbeats_until_account_turn_released():
    from nexus.monitoring.host import PriceMonitorCoordinator
    from nexus.paper.account_transaction_turn import account_transaction_turn
    from nexus.settings import EngineSettings

    settings = EngineSettings.for_test().model_copy(
        update={
            "database_url": "postgresql+asyncpg://localhost/fixture",
            "agent_paper_account_id": UUID(int=1),
        }
    )
    started, release = asyncio.Event(), asyncio.Event()
    elapsed = 0.0
    beats, probes = [], []
    states = iter(
        (
            loop.AgentPaperLoopSnapshot(
                now=NOW - timedelta(minutes=2),
                calendar_authority_id=CALENDAR_AUTHORITY_ID,
                decision_window_start_at=NOW,
                decision_window_end_at=NOW + timedelta(hours=6),
                next_decision_window_start_at=NOW + timedelta(days=1),
            ),
            loop.AgentPaperLoopSnapshot(now=NOW, enabled=False),
        )
    )

    async def scan():
        started.set()
        await release.wait()
        return {"status": "scanned"}

    monitor = PriceMonitorCoordinator(scan, scan_turn=lambda: account_transaction_turn(settings))

    async def inspect():
        return next(states)

    async def heartbeat(seen_at):
        beats.append(((seen_at - NOW).total_seconds(), monitor.busy))

    async def pending():
        probes.append(elapsed)
        return True

    async def sleep(seconds):
        nonlocal elapsed
        await started.wait()
        elapsed += seconds
        if elapsed >= 60:
            release.set()
            await monitor.close()

    async def execute(*_):
        pytest.fail("a busy monitor cannot admit work")

    try:
        async with asyncio.timeout(3):
            result = await loop.run_foreground_loop(
                inspect=inspect,
                execute=execute,
                sleep=sleep,
                heartbeat=heartbeat,
                wake_for_pending_work=pending,
                kick_monitor=monitor.kick,
                monitor_busy=lambda: monitor.busy,
                clock=lambda: NOW + timedelta(seconds=elapsed),
                monotonic=lambda: elapsed,
            )
    finally:
        release.set()
        await monitor.close()
    assert result == A.STOP_DISABLED
    assert beats[:5] == [(0, False), (15, True), (30, True), (45, True), (60, False)]
    assert probes == [60]
    assert monitor.last_diagnostic is None


@pytest.mark.parametrize("confirmed", [True, False])
def test_object_saturation_hold_cannot_resume_normal_dispatch(monkeypatch, confirmed):
    from uuid import uuid4

    from nexus.ops.pending_probe import ReadProbeSaturation

    current = NOW
    evidence = ReadProbeSaturation(uuid4(), 10, 15)
    reads = []
    holds = []
    heartbeats = []
    normal = []
    restricted = []

    async def sleep(seconds):
        nonlocal current
        current += timedelta(seconds=seconds)

    async def heartbeat(seen):
        heartbeats.append(seen)

    async def read(*_):
        reads.append(current)
        return evidence

    async def persist(proof):
        holds.append(proof)
        if not confirmed:
            raise ValueError("HOST_READ_PROBE_STATE_INVALID")

    async def inspect():
        return loop.AgentPaperLoopSnapshot(now=current, enabled=True)

    async def execute(*_):
        pytest.fail("the restricted loop attempted normal dispatch")

    async def record_pause(*_):
        pytest.fail("object saturation must not publish or resume a deadline pause")

    monkeypatch.setattr(loop, "bounded_probe", read)
    monkeypatch.setattr(loop, "choose_loop_action", lambda _: A.WAIT_FOR_SLOT)
    assert asyncio.run(
        loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=heartbeat,
            clock=lambda: current,
            monotonic=lambda: (current - NOW).total_seconds(),
            wake_for_pending_work=lambda: asyncio.sleep(0),
            record_probe=record_pause,
            record_saturation_hold=persist,
            kick_monitor=normal.append,
            kick_restricted_monitor=restricted.append,
            shutdown_requested=lambda: len(restricted) == 2,
        )
    ) == (A.STOP_REQUESTED if confirmed else A.STOP_RESULT_UNKNOWN)
    assert len(reads) == 1
    assert holds == [evidence]
    assert normal == [NOW]
    assert len(restricted) == (2 if confirmed else 0)
    if confirmed:
        assert heartbeats[-2:] == restricted
