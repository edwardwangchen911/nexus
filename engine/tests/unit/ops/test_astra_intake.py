"""Denial is not a host failure. Uncertain cleanup or lost fences still are."""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents import astra_sdk_runtime as runtime
from nexus.ops import agent_paper_loop as loop
from nexus.ops import astra_intake as admission
from nexus.ops.managed_exit_reconciliation import _load_service
from nexus.paper.manual_host_exit import mark_host_drain_unconfirmed
from nexus.settings import EngineSettings

Action = loop.AgentPaperLoopAction
BASE = datetime(2026, 12, 21, 15, tzinfo=UTC)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["cleanup", "database", "cancel"])
async def test_unclassified_failure_never_becomes_a_recoverable_hold(failure):
    async def fail(_):
        if failure == "cancel":
            raise asyncio.CancelledError()
        if failure == "database":
            raise ValueError("DATABASE_UNCONFIRMED")
        mark_host_drain_unconfirmed()
        raise ValueError(admission.SUBSCRIPTION)

    expected = {"cancel": asyncio.CancelledError, "database": ValueError, "cleanup": RuntimeError}
    with pytest.raises(expected[failure]) as caught:
        await admission.check_admission(EngineSettings.for_test(), fail)
    assert not isinstance(caught.value, admission.AdmissionDenied)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["write", "heartbeat", "hold", "renew", "rejected"])
async def test_intake_waits_for_new_slot_and_reinspects_before_business(failure):
    now = BASE
    counts = {"pulse": 0, "observe": 0, "action": 0, "release": 0}
    stop = False
    intake = admission.Intake(uuid4(), "worker", BASE, "version", EngineSettings.for_test())
    fresh = runtime.NoReloadConfirmation(
        BASE + timedelta(hours=22), BASE + timedelta(hours=26), True, "a" * 64
    )
    snap = loop.AgentPaperLoopSnapshot(
        now=BASE,
        calendar_authority_id=uuid4(),
        decision_window_start_at=BASE - timedelta(minutes=30),
        decision_window_end_at=BASE + timedelta(hours=5),
        next_decision_window_start_at=BASE + timedelta(days=1),
    )
    from dataclasses import replace

    async def change(*, reason, new_slot=False):
        assert counts["action"] == 1
        if reason:
            assert new_slot and reason == admission.NO_RELOAD
            if failure == "write":
                raise ValueError("HOST_READ_PROBE_STATE_INVALID")
            intake.held = SimpleNamespace(held_at=BASE.isoformat(), next_slot_only=True)
        else:
            assert failure == "renew" and intake.verified == fresh
            counts["release"] += 1
            intake.held = None

    async def execute(action, case):
        nonlocal stop
        counts["action"] += 1
        if counts["action"] == 1:
            assert action == Action.TRIGGER and case.now == BASE
            raise admission.AdmissionDenied(admission.NO_RELOAD)
        assert (
            failure == "renew" and counts["release"] == 1 and case.now == BASE + timedelta(days=1)
        )
        stop = True
        return None

    async def inspect():
        delta = timedelta(days=(now - BASE).days)
        return replace(
            snap,
            now=now,
            decision_window_start_at=snap.decision_window_start_at + delta,
            decision_window_end_at=snap.decision_window_end_at + delta,
            next_decision_window_start_at=snap.next_decision_window_start_at + delta,
        )

    async def heartbeat(_):
        counts["pulse"] += 1
        if failure == "heartbeat" and intake.held:
            raise RuntimeError("heartbeat")

    async def sleep(_):
        nonlocal now, stop
        now += timedelta(minutes=1)
        if now == BASE + timedelta(minutes=6):
            now = BASE + timedelta(days=1)
        if now >= BASE + timedelta(days=1, minutes=10):
            stop = True

    def monitor(_):
        counts["observe"] += 1

    async def recheck():
        assert now == BASE + timedelta(days=1) and intake.held
        intake.attempted = fresh.observed_at
        if failure == "renew":
            intake.verified = fresh

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            admission,
            "local_confirmation",
            lambda: None if failure == "hold" or now < fresh.observed_at else fresh,
        )
        patch.setattr(intake, "change", change)
        probe = AsyncMock(side_effect=recheck)
        patch.setattr(intake, "recheck", probe)
        result = await loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            intake=intake,
            heartbeat=heartbeat,
            sleep=sleep,
            shutdown_requested=lambda: stop,
            clock=lambda: now,
            kick_monitor=monitor,
            confirm_shutdown=AsyncMock(return_value=True),
        )
    assert probe.await_count == int(failure in {"renew", "rejected"})
    if failure in {"write", "heartbeat"}:
        assert result == Action.STOP_RESULT_UNKNOWN
    else:
        assert result == Action.STOP_REQUESTED and counts["observe"] >= 5
    assert counts["action"] == 1 + int(failure == "renew")


@pytest.mark.parametrize("reason", [admission.NO_RELOAD, admission.SUBSCRIPTION])
def test_manager_keeps_only_verified_live_degradation(monkeypatch, reason):
    root = Path(__file__).resolve().parents[4]
    manager = _load_service(root)._recovery_module()
    heartbeat = {
        "status": "fresh",
        "release_revision": "a" * 40,
        "migration_head": "test",
        "intake_hold_current": True,
        "dispatch_ready": False,
        "dispatch_reason": reason,
    }
    reply = {"heartbeat": heartbeat, "runtime_ready": True, "preflight": {"status": "blocked"}}
    service = SimpleNamespace(_checkout_revision=lambda _: "a" * 40)
    monkeypatch.setattr(manager, "engine_check", lambda *_: reply)
    assert manager.inspect_health(service, root, None) == (heartbeat, None)
    heartbeat["intake_hold_current"] = False
    assert manager.inspect_health(service, root, None)[0] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["slow", "failed", "cancel", "shutdown"])
async def test_supervised_hold_only_renews_progress_during_original_wait(case):
    from nexus.ops.split_process import _PULSE_LIMIT

    elapsed = 0.0
    completed = []
    observations = []
    kicks = []
    shutdown = False
    intake = admission.Intake(uuid4(), "worker", BASE, "version", EngineSettings.for_test())
    intake.held = SimpleNamespace(held_at=BASE.isoformat(), next_slot_only=True)

    async def unexpected(*args, **kwargs):
        raise AssertionError("A held child cannot inspect or run business")

    async def sleep(seconds):
        nonlocal elapsed
        elapsed += seconds

    async def beat(_):
        nonlocal elapsed, shutdown
        if completed and elapsed < 15:
            if case == "failed":
                raise TimeoutError
            if case == "cancel":
                raise asyncio.CancelledError
            shutdown = case == "shutdown"
        if elapsed >= 15:
            elapsed += 9
        completed.append(elapsed)

    def observe(slot):
        nonlocal shutdown
        observations.append(elapsed)
        shutdown = True
        return False

    intake.new_observation = observe
    run = loop.run_foreground_loop(
        inspect=unexpected,
        execute=unexpected,
        intake=intake,
        heartbeat=beat,
        sleep=sleep,
        supervised=True,
        clock=lambda: BASE + timedelta(seconds=elapsed),
        monotonic=lambda: elapsed,
        kick_monitor=lambda at: kicks.append((at - BASE).total_seconds()),
        shutdown_requested=lambda: shutdown,
    )
    if case == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await run
    else:
        assert await run == (
            Action.STOP_RESULT_UNKNOWN if case == "failed" else Action.STOP_REQUESTED
        )
    assert all(b - a < _PULSE_LIMIT for a, b in zip(completed, completed[1:]))
    assert observations == ([24] if case == "slow" else [])
    assert kicks == ([0, 15] if case == "slow" else [0])
