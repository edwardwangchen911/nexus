"""Observe restricted host failures without weakening any refusal."""

import asyncio
import json
import subprocess
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest
from nexus.ops import agent_paper_loop
from nexus.ops import agent_paper_monitor_only as monitor
from nexus.ops.heartbeat_diagnostics import (
    PulseDiagnostic,
    PulseRefusal,
    heartbeat_failure_fields,
)
from nexus.paper import host_probe_state as gate
from nexus.settings import EngineSettings


def _monitor(worker, version, started, operation):
    return gate.MonitorOnlyState(
        worker=worker,
        version=version,
        started=started.isoformat(),
        consecutive=1,
        total=1,
        stage="monitor_only_startup",
        stage_ms=0,
        elapsed_ms=0,
        reason=gate.MONITOR_REASON,
        operation_id=str(operation),
        recorded_at=started.isoformat(),
        admitting=False,
    )


def test_closed_reconciliation_does_not_record_a_failed_or_completed_scan(capsys):
    bucket = datetime(2026, 12, 19, 14, 30, tzinfo=UTC)
    code = "MONITOR_CLOSED_RECONCILIATION_DEFERRED"
    monitor.report_monitor_diagnostic(bucket, code, ())
    assert json.loads(capsys.readouterr().err) == {
        "event": "research.monitor.reconciliation_deferred",
        "reason": code,
        "scheduled_at": bucket.isoformat(),
    }
    monitor.report_monitor_diagnostic(bucket, code, (), sec_only=True)
    assert json.loads(capsys.readouterr().err)["event"] == "research.monitor.scan_failed"


@pytest.mark.asyncio
async def test_sec_only_missed_bucket_reports_once_without_authorizing_pause(capsys):
    bucket = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    capture = AsyncMock(return_value={"status": "missed_bucket", "reason": "private"})
    coordinator = monitor.sec_only_coordinator(capture)
    assert coordinator.kick(bucket)
    await asyncio.sleep(0)
    assert not coordinator.pause_confirmed
    assert not coordinator.kick(bucket)
    await coordinator.close()
    capture.assert_awaited_once_with(bucket)
    assert json.loads(capsys.readouterr().err) == {
        "event": "research.monitor.scan_failed",
        "scope": "sec_only",
        "error_code": "MONITOR_SCAN_MISSED_BUCKET",
        "scheduled_at": bucket.isoformat(),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "phase,error,code",
    [
        (
            "activation",
            subprocess.TimeoutExpired("private-process-arguments", 5),
            "DEPENDENCY_TIMEOUT",
        ),
        ("configuration", ValueError("private configuration detail"), "VALIDATION_REJECTED"),
        ("heartbeat", ValueError("MANUAL_HOST_NOT_READY"), "MANUAL_HOST_NOT_READY"),
        ("shutdown", None, None),
    ],
)
async def test_interrupted_pulse_does_not_schedule_more_work(
    phase, error, code, monkeypatch, tmp_path, capsys
):
    account_id = uuid4()
    settings = EngineSettings(
        database_url="postgresql+asyncpg://localhost/offline",
        agent_paper_account_id=account_id,
        agent_paper_cycle_enabled=True,
        release_revision="a" * 40,
    )
    started_at = datetime.now(UTC)
    operation = uuid4()
    worker, version = agent_paper_loop.agent_paper_host_identity(
        settings, worker_id=f"agent-paper-loop-{operation}", account_id=account_id
    )
    activation = Mock(side_effect=[None, None, error if phase == "activation" else None, None])
    runtime = AsyncMock(side_effect=[settings, error if phase == "configuration" else settings])

    heartbeat = AsyncMock(wraps=agent_paper_loop.heartbeat_agent_paper_loop)
    coordinator = SimpleNamespace(kick=Mock(), close=AsyncMock())
    monkeypatch.setattr("nexus.ops.research_monitor.load_host_settings", runtime)
    monkeypatch.setattr(agent_paper_loop, "heartbeat_agent_paper_loop", heartbeat)
    monkeypatch.setattr(monitor, "PriceMonitorCoordinator", Mock(return_value=coordinator))
    marker = _monitor(worker, version, started_at, operation)
    monkeypatch.setattr(monitor, "lock_portfolio_account", AsyncMock())
    monkeypatch.setattr(monitor, "upsert_worker_heartbeat", AsyncMock())
    monkeypatch.setattr(monitor, "publish_monitor_only_start", AsyncMock(return_value=marker))
    monkeypatch.setattr(monitor, "latest_probe_state", AsyncMock(return_value=marker))
    stored = SimpleNamespace(
        started_at=started_at,
        seen_at=started_at,
        process_version=version,
        migration_head=monitor.CURRENT_MIGRATION_HEAD,
    )
    transaction = MagicMock()
    bound = SimpleNamespace(
        id=uuid4(), seen_at=started_at, observed_at=started_at + timedelta(seconds=15)
    )
    transaction.__aenter__.return_value = SimpleNamespace(
        connection=AsyncMock(),
        execute=AsyncMock(return_value=Mock(one_or_none=Mock(return_value=bound))),
        flush=AsyncMock(),
        scalar=AsyncMock(side_effect=[monitor.CURRENT_MIGRATION_HEAD, stored, error]),
    )
    factory = SimpleNamespace(
        kw={"bind": SimpleNamespace(dispose=AsyncMock())},
        begin=Mock(return_value=transaction),
    )
    monkeypatch.setattr(monitor, "session_factory", Mock(return_value=factory))
    monkeypatch.setattr(
        agent_paper_loop, "create_async_engine", Mock(return_value=factory.kw["bind"])
    )
    monkeypatch.setattr(agent_paper_loop, "async_sessionmaker", Mock(return_value=factory))
    monkeypatch.setattr(
        "nexus.paper.host_probe_state.latest_probe_state", AsyncMock(return_value=marker)
    )
    monkeypatch.setattr(gate, "_host_send_fence", AsyncMock())
    monkeypatch.setattr(gate, "verify_monitor_only_binding", AsyncMock())
    monkeypatch.setattr(agent_paper_loop, "upsert_worker_heartbeat", AsyncMock())

    shutdown = asyncio.Event()
    run = monitor.run_monitor_only(
        settings,
        account_id=account_id,
        calendar_authority_id=uuid4(),
        repo_root=tmp_path,
        env_file=tmp_path / ".env.local",
        operation_id=operation,
        verify_activation=activation,
        started_at=started_at,
        clock=lambda: started_at,
        shutdown=shutdown,
        wait_sleep=AsyncMock(),
    )
    if phase == "shutdown":

        async def interrupt(*args, **kwargs):
            shutdown.set()
            kwargs["verify_held_activation"]()

        heartbeat.side_effect = interrupt
        assert await run == agent_paper_loop.AgentPaperLoopAction.STOP_REQUESTED
        coordinator.kick.assert_not_called()
        coordinator.close.assert_awaited_once()
        return
    with pytest.raises(type(error)) as caught:
        await run

    assert caught.value is error
    output = capsys.readouterr().err
    report = json.loads(output)
    assert report["event"] == "agent_paper.monitor_only.pulse_failed"
    assert report["phase"] == phase and report["code"] == code
    assert report["phase_elapsed_ms"] >= 0
    if phase == "heartbeat":
        assert heartbeat.await_args.kwargs["seen_at"] is None
        assert monitor.upsert_worker_heartbeat.await_count == 2
        assert all(
            c.kwargs["seen_at"] == started_at
            for c in monitor.upsert_worker_heartbeat.await_args_list
        )
        agent_paper_loop.upsert_worker_heartbeat.assert_not_awaited()
        assert report["heartbeat_phase"] == "heartbeat_write"
        assert report["heartbeat_phase_elapsed_ms"] >= 0
    else:
        assert "heartbeat_phase" not in report
    assert "private" not in output
    assert heartbeat.await_count == int(phase == "heartbeat")
    coordinator.kick.assert_not_called()
    coordinator.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        "activation",
        "setup",
        "account_lock",
        "publication",
        "activation_recheck",
        "heartbeat_write",
        "heartbeat_refresh",
        "flush",
    ],
)
async def test_first_pulse_failure_before_commit_does_not_enter_commit_readback(
    failure, monkeypatch, tmp_path, capsys
):
    settings = EngineSettings(
        agent_paper_account_id=uuid4(), agent_paper_cycle_enabled=True, release_revision="a" * 40
    )
    error = ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
    activation = Mock(
        side_effect=[
            error if failure == "activation" else None,
            error if failure == "activation_recheck" else None,
        ]
    )
    monkeypatch.setattr(
        "nexus.ops.research_monitor.load_host_settings", AsyncMock(return_value=settings)
    )
    monkeypatch.setattr(
        monitor,
        "lock_portfolio_account",
        AsyncMock(side_effect=error if failure == "account_lock" else None),
    )
    monkeypatch.setattr(
        monitor,
        "publish_monitor_only_start",
        AsyncMock(return_value=object(), side_effect=error if failure == "publication" else None),
    )
    monkeypatch.setattr(
        monitor,
        "upsert_worker_heartbeat",
        AsyncMock(
            side_effect=[
                error if failure == "heartbeat_write" else None,
                error if failure == "heartbeat_refresh" else None,
            ]
        ),
    )
    readback = AsyncMock()
    monkeypatch.setattr(monitor, "latest_probe_state", readback)
    db = SimpleNamespace(
        scalar=AsyncMock(return_value=monitor.CURRENT_MIGRATION_HEAD),
        flush=AsyncMock(side_effect=error if failure == "flush" else None),
    )
    tx = MagicMock()
    tx.__aenter__.return_value = db
    tx.__aexit__.return_value = False
    factory = SimpleNamespace(
        begin=Mock(return_value=tx), kw={"bind": SimpleNamespace(dispose=AsyncMock())}
    )
    monkeypatch.setattr(
        monitor,
        "session_factory",
        Mock(return_value=factory, side_effect=error if failure == "setup" else None),
    )
    now = datetime.now(UTC)
    with pytest.raises(ValueError) as caught:
        await monitor.run_monitor_only(
            settings,
            account_id=settings.agent_paper_account_id,
            calendar_authority_id=uuid4(),
            repo_root=tmp_path,
            env_file=tmp_path / ".env.local",
            operation_id=uuid4(),
            verify_activation=activation,
            started_at=now,
            clock=lambda: now,
            shutdown=asyncio.Event(),
            wait_sleep=AsyncMock(),
        )
    assert caught.value is error
    assert factory.begin.call_count == int(failure not in ("activation", "setup"))
    if failure not in ("activation", "setup"):
        assert tx.__aexit__.call_args.args[1] is error
    assert db.flush.await_count == int(failure == "flush")
    readback.assert_not_awaited()
    report = json.loads(capsys.readouterr().err)
    assert report["event"] == "agent_paper.monitor_only.first_pulse_failed"
    assert report["phase"] == failure
    assert report["commit_status"] == "not_attempted"
    assert report["code"] == "AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"
    assert report["elapsed_ms"] >= report["phase_elapsed_ms"] >= 0
    assert report["cpu_ms"] >= report["phase_cpu_ms"] >= 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "commit_error,matched,expected_commit,cleanup_error",
    [
        (True, True, "verified_by_readback", False),
        (True, False, "unknown", False),
        (False, False, "acknowledged", False),
        (True, True, "verified_by_readback", True),
        (True, False, "unknown", True),
        (False, False, "acknowledged", True),
        (False, True, "acknowledged", True),
    ],
)
async def test_first_pulse_readback_never_infers_rollback(
    commit_error, matched, expected_commit, cleanup_error, monkeypatch, tmp_path, capsys
):
    account_id, operation = uuid4(), uuid4()
    settings = EngineSettings(
        agent_paper_account_id=account_id, agent_paper_cycle_enabled=True, release_revision="a" * 40
    )
    now = datetime.now(UTC)
    _, version = agent_paper_loop.agent_paper_host_identity(
        settings, worker_id=f"agent-paper-loop-{operation}", account_id=account_id
    )
    stored = SimpleNamespace(
        started_at=now,
        seen_at=now,
        process_version=version,
        migration_head=monitor.CURRENT_MIGRATION_HEAD,
    )
    marker = object()
    monkeypatch.setattr(
        "nexus.ops.research_monitor.load_host_settings", AsyncMock(return_value=settings)
    )
    monkeypatch.setattr(monitor, "lock_portfolio_account", AsyncMock())
    monkeypatch.setattr(monitor, "upsert_worker_heartbeat", AsyncMock())
    monkeypatch.setattr(monitor, "publish_monitor_only_start", AsyncMock(return_value=marker))
    monkeypatch.setattr(monitor, "latest_probe_state", AsyncMock(return_value=marker))
    write, read = MagicMock(), MagicMock()
    write.__aenter__.return_value = SimpleNamespace(
        scalar=AsyncMock(return_value=monitor.CURRENT_MIGRATION_HEAD), flush=AsyncMock()
    )
    if commit_error:
        write.__aexit__.side_effect = TimeoutError("private commit details")
    read.__aenter__.return_value = SimpleNamespace(
        execute=AsyncMock(), scalar=AsyncMock(return_value=stored if matched else None)
    )
    factory = SimpleNamespace(
        begin=Mock(side_effect=[write, read]), kw={"bind": SimpleNamespace(dispose=AsyncMock())}
    )
    if cleanup_error:
        factory.kw["bind"].dispose.side_effect = OSError("private cleanup failure")
    monkeypatch.setattr(monitor, "session_factory", Mock(return_value=factory))
    shutdown = asyncio.Event()
    shutdown.set()
    run = monitor.run_monitor_only(
        settings,
        account_id=account_id,
        calendar_authority_id=uuid4(),
        repo_root=tmp_path,
        env_file=tmp_path / ".env.local",
        operation_id=operation,
        verify_activation=Mock(),
        started_at=now,
        clock=lambda: now,
        shutdown=shutdown,
        wait_sleep=AsyncMock(),
    )
    if matched and cleanup_error:
        with pytest.raises(OSError):
            await run
    elif matched:
        assert await run == agent_paper_loop.AgentPaperLoopAction.STOP_REQUESTED
    else:
        with pytest.raises(ValueError, match="AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"):
            await run
    assert factory.begin.call_count == 2
    output = capsys.readouterr().err
    assert "private" not in output and str(operation) not in output
    reports = [json.loads(line) for line in output.splitlines()]
    if cleanup_error:
        cleanup = reports.pop()
        assert cleanup["phase"] == "cleanup" and cleanup["commit_status"] == expected_commit
        assert cleanup["code"] == "OS_ERROR"
        if matched and not commit_error:
            assert reports == []
            return
    assert len(reports) == 1 + int(commit_error)
    if commit_error:
        assert reports[0]["phase"] == "commit"
        assert reports[0]["commit_status"] == "unknown"
        assert reports[0]["code"] == "TIMEOUT"
    assert reports[-1]["phase"] == "readback"
    assert reports[-1]["commit_status"] == expected_commit
    assert reports[-1]["event"].endswith("commit_verified" if matched else "first_pulse_failed")


@pytest.mark.asyncio
async def test_monitor_history_keeps_writable_checks_and_discards_filing_parses(monkeypatch):
    from nexus.monitoring import filing_content
    from nexus.ops import monitor_probe_idle
    from nexus.paper import host_probe_state as host
    from nexus.paper import manual_request

    scopes = []
    now = datetime.now(UTC)
    monkeypatch.setattr(host, "lock_portfolio_account", AsyncMock())
    monkeypatch.setattr(host, "_verified_host", AsyncMock(return_value=now))
    monkeypatch.setattr(host, "latest_probe_state", AsyncMock(return_value=None))
    monkeypatch.setattr(monitor_probe_idle, "require_held_disclosure_closed", AsyncMock())
    monkeypatch.setattr(manual_request, "account_history_evidence_scope", lambda _: nullcontext())

    async def inspect(_, **kwargs):
        assert kwargs["read_only"] is False
        scope = filing_content._TEXT_SCOPE.get()
        assert scope is not None and scope.active
        scopes.append(scope)
        raise asyncio.CancelledError("private interruption")

    monkeypatch.setattr(manual_request, "inspect_recovery_terminal_holds", inspect)
    for _ in range(2):
        trace = monitor.FirstPulseTrace()
        with pytest.raises(asyncio.CancelledError):
            await host.publish_monitor_only_start(
                object(),
                trace=trace,
                account_id=uuid4(),
                worker="test",
                started=now,
                version="test",
                operation_id=uuid4(),
            )
        assert trace.phase == monitor.FirstPulsePhase.HISTORY
        assert not scopes[-1].active and filing_content._TEXT_SCOPE.get() is None
    assert scopes[0] is not scopes[1]


@pytest.mark.asyncio
@pytest.mark.parametrize("host_skew_ms", [-8, 8])
async def test_database_observation_is_used_verbatim_across_bucket(monkeypatch, host_skew_ms):
    # The host-side read can be in either five-minute bucket. Only PostgreSQL
    # sets the observation; the old pulse is still checked after the write.
    seen = datetime(2026, 12, 22, 7, 25, tzinfo=UTC)
    old = seen - timedelta(seconds=15)
    row = uuid4()
    marker = _monitor("private-worker", "private-version", old, uuid4())
    db = AsyncMock()
    monkeypatch.setattr(gate, "_host_send_fence", AsyncMock())
    monkeypatch.setattr(gate, "latest_probe_state", AsyncMock(return_value=marker))
    monkeypatch.setattr(gate, "verify_monitor_only_binding", AsyncMock())

    class LocalClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return seen + timedelta(milliseconds=host_skew_ms)

    monkeypatch.setattr(gate, "datetime", LocalClock)
    db_seen = LocalClock.fromisoformat(seen.isoformat())
    db.execute.side_effect = [
        Mock(
            one_or_none=Mock(return_value=SimpleNamespace(id=row, seen_at=old, observed_at=db_seen))
        ),
        Mock(one_or_none=Mock(return_value=SimpleNamespace(id=row, seen_at=db_seen))),
    ]
    db.scalar.side_effect = [
        row,
        LocalClock.fromisoformat((old + timedelta(seconds=30)).isoformat()),
    ]
    await gate.pulse_held_monitor(db, uuid4(), marker, old, None, lambda: None)
    select_row, update_row = (call.args[0] for call in db.execute.await_args_list)
    assert "clock_timestamp() AS observed_at" in str(select_row)
    assert update_row.compile().params["seen_at"] == seen


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "same",
        "backwards",
        "before_start",
        "clock_invalid",
        "row_changed",
        "update_guard",
        "returning_mismatch",
        "completion_clock_invalid",
        "previous_expired",
        "completed_before_seen",
    ],
)
async def test_monitor_pulse_failure_diagnostics_use_no_host_identifiers(case, monkeypatch, capsys):
    old = datetime.now(UTC)
    operation, account, row = uuid4(), uuid4(), uuid4()
    started = old - timedelta(seconds=10)
    marker = _monitor("private-worker", "private-version", started, operation)
    seen = {
        "same": old,
        "backwards": old - timedelta(microseconds=1),
        "before_start": started - timedelta(microseconds=1),
        "clock_invalid": old.replace(tzinfo=None),
    }.get(case, old + timedelta(seconds=15))
    completed = {
        "completed_before_seen": seen - timedelta(microseconds=1),
        "previous_expired": old + timedelta(seconds=30, microseconds=1),
        "completion_clock_invalid": None,
    }.get(case, seen)
    update_result = (
        None
        if case in ("same", "backwards", "update_guard")
        else SimpleNamespace(id=row, seen_at=old if case == "returning_mismatch" else seen)
    )
    db = AsyncMock()
    db.scalar.side_effect = [None if case == "row_changed" else row, completed]
    db.execute.side_effect = [
        Mock(one_or_none=Mock(return_value=SimpleNamespace(id=row, seen_at=old, observed_at=seen))),
        Mock(one_or_none=Mock(return_value=update_result)),
    ]
    monkeypatch.setattr(gate, "_host_send_fence", AsyncMock())
    monkeypatch.setattr(gate, "latest_probe_state", AsyncMock(return_value=marker))
    monkeypatch.setattr(gate, "verify_monitor_only_binding", AsyncMock())
    with pytest.raises(ValueError, match=gate.INVALID) as caught:
        await gate.pulse_held_monitor(db, account, marker, started, None, lambda: None)
    assert type(caught.value) is ValueError and caught.value.args == (gate.INVALID,)
    monitor._report_pulse_failure("heartbeat", monitor.monotonic_ns(), caught.value)
    raw = capsys.readouterr().err
    assert all(str(x) not in raw for x in ("private", row, operation, account, old.isoformat()))
    report = json.loads(raw)
    assert report["code"] == gate.INVALID
    assert report["heartbeat_refusal"] == (
        "not_advancing" if case in ("same", "backwards") else case
    )
    assert report["heartbeat_phase"] == (
        "hold_validation" if case in ("clock_invalid", "before_start") else "heartbeat_write"
    )
    if case != "clock_invalid":
        assert report["heartbeat_advance_us"] == (seen - old) // timedelta(microseconds=1)
        assert (
            report["heartbeat_host_minus_db_before_us"]
            <= report["heartbeat_host_minus_db_after_us"]
        )
    if case in ("previous_expired", "completed_before_seen"):
        assert report["heartbeat_completion_us"] == (completed - seen) // timedelta(microseconds=1)
    assert db.execute.await_count == (
        1 if case in ("before_start", "clock_invalid", "row_changed") else 2
    )


def test_heartbeat_diagnostic_fields_do_not_trust_untyped_attributes():
    error = ValueError(gate.INVALID)
    for malformed in ({"heartbeat_refusal": "private"}, PulseDiagnostic("private")):
        vars(error)["_nexus_pulse_diagnostic"] = malformed
        assert heartbeat_failure_fields(error) == {}
    vars(error)["_nexus_pulse_diagnostic"] = PulseDiagnostic(
        PulseRefusal.UPDATE_GUARD, "private", timedelta(days=1)
    )
    assert heartbeat_failure_fields(error) == {"heartbeat_refusal": "update_guard"}
