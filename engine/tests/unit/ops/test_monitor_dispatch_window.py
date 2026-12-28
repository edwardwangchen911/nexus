"""Pending increments use the exchange session. Original runs remain visible."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest
from nexus.monitoring import admission, mixed_readback
from nexus.ops import agent_paper_loop as loop
from nexus.ops import monitor_dispatch
from nexus.paper import candidate_batch
from nexus.settings import AgentRuntimeMode, EngineSettings

OPEN = datetime(2026, 12, 18, 14, 30, tzinfo=UTC)
CLOSE = OPEN + timedelta(hours=6, minutes=30)
EXPIRED = CLOSE + timedelta(minutes=30)  # 05:30 Beijing
TICK = timedelta(microseconds=1)
ACCOUNT, TRIGGER, BATCH = UUID(int=1), UUID(int=2), UUID(int=3)
Action = loop.AgentPaperLoopAction


def snapshot(now: datetime) -> loop.AgentPaperLoopSnapshot:
    return loop.AgentPaperLoopSnapshot(
        now=now,
        calendar_authority_id=UUID(int=4),
        market_open_at=OPEN,
        host_prepared_market_open_at=OPEN,
        decision_window_start_at=OPEN,
        decision_window_end_at=CLOSE,
        next_decision_window_start_at=OPEN + timedelta(days=3),
        next_market_open_at=OPEN + timedelta(days=3),
    )


def sdk_settings() -> EngineSettings:
    return EngineSettings.model_construct(
        agent_paper_cycle_enabled=True,
        agent_paper_account_id=ACCOUNT,
        agent_paper_candidate_batch_id=BATCH,
        agent_paper_formal_model_config_id=UUID(int=5),
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        openai_extraction_model=loop.SDK_ASTRA_MODEL,
        openai_reasoning_model=loop.SDK_ASTRA_MODEL,
        agent_daily_budget_usd=Decimal("43"),
        provider_jobs_enabled=False,
    )


@pytest.mark.parametrize("batch", [None, BATCH])
@pytest.mark.parametrize(
    ("now", "expected"),
    [
        (OPEN - TICK, Action.WAIT_FOR_SESSION),
        (OPEN, Action.RUN_MONITOR_INCREMENT),
        (CLOSE - TICK, Action.RUN_MONITOR_INCREMENT),
        (CLOSE, Action.WAIT_FOR_SESSION),
        (EXPIRED, Action.WAIT_FOR_SESSION),
        (CLOSE + timedelta(hours=4), Action.WAIT_FOR_SESSION),
    ],
)
def test_pending_uses_half_open_session(
    now: datetime, expected: Action, batch: UUID | None
) -> None:
    pending = replace(
        snapshot(now),
        monitor_trigger_id=TRIGGER,
        monitor_trigger_status="pending",
        monitor_batch_id=batch,
        monitor_materials_status="pending" if batch else None,
    )
    assert loop.choose_loop_action(pending) == expected
    assert (
        loop.choose_loop_action(replace(pending, decision_window_end_at=None))
        == Action.STOP_CALENDAR_UNAVAILABLE
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("now", "job_status", "expected"),
    [
        (OPEN - TICK, None, Action.WAIT_FOR_SESSION),
        (OPEN, None, Action.RUN_MONITOR_INCREMENT),
        (CLOSE - TICK, None, Action.RUN_MONITOR_INCREMENT),
        (CLOSE, None, Action.WAIT_FOR_SESSION),
        (EXPIRED, None, Action.WAIT_FOR_SESSION),
        (EXPIRED, "succeeded", Action.RUN_MONITOR_INCREMENT),
        (EXPIRED, "failed", Action.RUN_MONITOR_INCREMENT),
        (EXPIRED, "queued", Action.RUN_MONITOR_INCREMENT),
        (EXPIRED, "running", Action.STOP_RESULT_UNKNOWN),
    ],
)
async def test_queue_checks_originals_even_when_pending_is_closed(
    monkeypatch: pytest.MonkeyPatch, now: datetime, job_status: str | None, expected: Action
) -> None:
    member = SimpleNamespace(
        trigger_id=TRIGGER, batch_id=None, job_id=UUID(int=6), run_id=UUID(int=7)
    )
    trigger = SimpleNamespace(
        id=TRIGGER,
        status="admitted" if job_status else "blocked",
        kind="price",
        instrument_id=UUID(int=8),
        batch_id=None,
    )
    job = SimpleNamespace(id=member.job_id, status=job_status, attempt_count=0)
    session = MagicMock()
    session.execute = AsyncMock()
    session.scalar = AsyncMock(side_effect=[member, None])
    session.scalars = AsyncMock(return_value=[trigger])
    session.get = AsyncMock(side_effect=[trigger, SimpleNamespace(id=member.run_id), job])
    factory = MagicMock()
    factory.return_value.__aenter__.return_value = session
    factory.kw = {"bind": SimpleNamespace(dispose=AsyncMock())}
    active = AsyncMock(return_value=[member.run_id] if job_status else [])
    candidates = AsyncMock(
        return_value=SimpleNamespace(
            account_id=ACCOUNT,
            created_at=OPEN - timedelta(days=1),
            instrument_ids=(trigger.instrument_id,),
        )
    )
    monkeypatch.setattr(monitor_dispatch, "session_factory", lambda _: factory)
    monkeypatch.setattr(monitor_dispatch, "active_monitor_runs", active)
    monkeypatch.setattr(monitor_dispatch, "deferred_receipt", AsyncMock(return_value=None))
    monkeypatch.setattr(candidate_batch, "load_agent_paper_candidate_batch", candidates)
    monkeypatch.setattr(mixed_readback, "unadmitted_stock_count", AsyncMock(return_value=1))
    monkeypatch.setattr(admission, "require_increment_binding", AsyncMock())
    initial = snapshot(now)
    inspected = await monitor_dispatch.inspect_monitor_queue(
        sdk_settings(), account_id=ACCOUNT, snapshot=initial
    )
    active.assert_awaited_once()
    if job_status in {"succeeded", "failed"}:
        assert inspected.monitor_closeout == loop.MonitorCloseout(
            TRIGGER, member.run_id, member.job_id, job_status
        )
    else:
        assert inspected.monitor_closeout is None
    assert loop.choose_loop_action(inspected) == expected
    if job_status or expected == Action.WAIT_FOR_SESSION:
        candidates.assert_not_awaited()
        session.scalars.assert_not_awaited()
    if expected == Action.WAIT_FOR_SESSION:
        assert inspected is initial
    else:
        assert inspected.monitor_trigger_id == TRIGGER
        assert inspected.monitor_trigger_status == (
            "unknown" if job_status == "running" else "admitted" if job_status else "pending"
        )


@pytest.mark.asyncio
async def test_stale_pending_cannot_force_sdk_probe_after_close(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = sdk_settings()
    assert loop.sdk_configured(settings)
    probe = AsyncMock(side_effect=AssertionError("unexpected subscription check"))
    dispatch = AsyncMock(side_effect=AssertionError("unexpected dispatch"))
    monkeypatch.setattr(loop, "refresh_subscription", probe)
    monkeypatch.setattr(monitor_dispatch, "dispatch_host_once", dispatch)
    result = await loop.execute_agent_paper_loop_action(
        settings,
        account_id=ACCOUNT,
        repo_root=tmp_path,
        managed_attempt=UUID(int=9),
        action=Action.RUN_MONITOR_INCREMENT,
        snapshot=replace(
            snapshot(EXPIRED), monitor_trigger_id=TRIGGER, monitor_trigger_status="pending"
        ),
    )
    assert result == Action.STOP_PREREQUISITE_UNAVAILABLE
    probe.assert_not_awaited()
    dispatch.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "change"),
    [
        ("succeeded", None),
        ("failed", None),
        ("skipped", None),
        ("skipped", "unqualified"),
        ("succeeded", "host_queued"),
        ("succeeded", "higher_priority"),
        ("succeeded", "host_other_job"),
        ("succeeded", "new_trigger"),
        ("succeeded", "new_run"),
        ("succeeded", "new_job"),
        ("succeeded", "queued"),
        ("succeeded", "running"),
        ("succeeded", "failed"),
        ("queued", None),
    ],
)
async def test_expired_subscription_only_permits_rechecked_terminal_closeout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, status: str, change: str | None
) -> None:
    from nexus import worker
    from nexus.agents import astra_sdk_runtime, research_maintenance
    from nexus.monitoring import preclaim
    from nexus.ops import manual_paper_host, research_monitor
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    settings = sdk_settings().model_copy(
        update={"database_url": "postgresql+asyncpg://localhost/demo"}
    )
    normal = snapshot(EXPIRED)
    batch = BATCH if status == "skipped" else None
    original = SimpleNamespace(id=UUID(int=7))
    expected = (
        loop.MonitorCloseout(TRIGGER, original.id, UUID(int=6), status)
        if status != "queued"
        else None
    )
    selected = replace(
        normal,
        monitor_trigger_id=TRIGGER,
        monitor_trigger_status="admitted",
        monitor_batch_id=batch,
        monitor_closeout=expected,
    )
    # The initial action, host reinspection and transaction need not see the same state.
    fresh = replace(selected, monitor_closeout=None) if change == "host_queued" else selected
    if change == "higher_priority":
        fresh = replace(normal, cycle_status="decision_recorded")
    if change == "host_other_job":
        assert expected is not None
        fresh = replace(selected, monitor_closeout=replace(expected, job_id=UUID(int=13)))
    trigger = SimpleNamespace(
        id=TRIGGER,
        status="pending" if change == "new_trigger" else "admitted",
        research_run_id=None
        if change == "new_trigger"
        else UUID(int=11)
        if change == "new_run"
        else original.id,
        account_id=ACCOUNT,
        batch_id=batch,
        kind="price",
    )
    member = SimpleNamespace(
        trigger_id=TRIGGER,
        run_id=original.id,
        batch_id=batch,
        job_id=UUID(int=12 if change == "new_job" else 6),
    )
    job = SimpleNamespace(
        id=member.job_id,
        status=change if change in {"queued", "running", "failed"} else status,
        attempt_count=0,
        manual_retry_count=0,
    )
    session = MagicMock()
    session.execute = AsyncMock()
    session.scalar = AsyncMock(side_effect=[CURRENT_MIGRATION_HEAD, EXPIRED])
    session.get = AsyncMock(side_effect=[trigger, original, job])
    factory = MagicMock()
    factory.return_value.__aenter__.return_value = session
    factory.kw = {"bind": SimpleNamespace(dispose=AsyncMock())}
    monkeypatch.setattr(monitor_dispatch, "session_factory", lambda _: factory)
    monkeypatch.setattr(research_maintenance, "require_research_open", lambda: None)
    monkeypatch.setattr(research_monitor, "load_host_settings", AsyncMock(return_value=settings))
    monkeypatch.setattr(loop, "inspect_agent_version_evaluation_loop", AsyncMock(return_value=None))
    monkeypatch.setattr(loop, "inspect_agent_paper_loop", AsyncMock(return_value=normal))
    monkeypatch.setattr(manual_paper_host, "inspect_manual_close", AsyncMock(return_value=normal))
    monkeypatch.setattr(manual_paper_host, "inspect_manual_queue", AsyncMock(return_value=normal))
    monkeypatch.setattr(monitor_dispatch, "inspect_monitor_queue", AsyncMock(return_value=fresh))
    monkeypatch.setattr(monitor_dispatch, "daily_receipt", AsyncMock(return_value=None))
    monkeypatch.setattr(monitor_dispatch, "accepted", AsyncMock(return_value=False))
    monkeypatch.setattr(monitor_dispatch, "require_host_admitting", AsyncMock())
    binding = AsyncMock(return_value=member)
    monkeypatch.setattr(admission, "require_increment_binding", binding)
    qualified = AsyncMock(return_value=change != "unqualified")
    monkeypatch.setattr(preclaim, "preclaim_rejection_qualified", qualified)
    probe = AsyncMock(side_effect=ValueError("ASTRA_SUBSCRIPTION_UNCONFIRMED"))
    monkeypatch.setattr(loop, "refresh_subscription", probe)
    clear = MagicMock(wraps=astra_sdk_runtime.invalidate_allowance)
    monkeypatch.setattr(astra_sdk_runtime, "invalidate_allowance", clear)
    send = AsyncMock(side_effect=AssertionError("no new model call"))
    monkeypatch.setattr(worker, "run_agent_worker_once", send)
    dispatch = AsyncMock(return_value={"status": "completed"})
    monkeypatch.setattr(research_monitor, "run", dispatch)
    result = await loop.execute_agent_paper_loop_action(
        settings,
        account_id=ACCOUNT,
        repo_root=tmp_path,
        managed_attempt=UUID(int=9),
        action=Action.RUN_MONITOR_INCREMENT,
        snapshot=selected,
    )
    send.assert_not_awaited()
    if status == "queued":
        assert result == Action.STOP_PREREQUISITE_UNAVAILABLE
        probe.assert_awaited_once()
        dispatch.assert_not_awaited()
        return
    probe.assert_not_awaited()
    clear.assert_called_once()
    if status == "skipped":
        qualified.assert_awaited_once()
    if change:
        assert result == (None if change == "higher_priority" else Action.STOP_RESULT_UNKNOWN)
        dispatch.assert_not_awaited()
    else:
        assert result is None
        binding.assert_awaited_once_with(session, original)
        assert [call.args[1].action for call in dispatch.await_args_list] == ["finish", "reconcile"]
        assert dispatch.await_args_list[0].args[1].trigger_id == TRIGGER
