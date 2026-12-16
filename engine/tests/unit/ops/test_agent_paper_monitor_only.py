"""Observe restricted host failures without weakening any refusal."""

import asyncio
import json
import subprocess
from contextlib import nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest
from nexus.ops import agent_paper_loop
from nexus.ops import agent_paper_monitor_only as monitor
from nexus.settings import EngineSettings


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
    ],
)
async def test_pulse_reports_failed_phase_without_advancing(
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
    _, version = agent_paper_loop.agent_paper_host_identity(
        settings, worker_id=f"agent-paper-loop-{operation}", account_id=account_id
    )
    activation = Mock(side_effect=[None, error if phase == "activation" else None])
    runtime = AsyncMock(side_effect=[settings, error if phase == "configuration" else settings])

    heartbeat = AsyncMock(wraps=agent_paper_loop.heartbeat_agent_paper_loop)
    coordinator = SimpleNamespace(kick=Mock(), close=AsyncMock())
    monkeypatch.setattr("nexus.ops.research_monitor.load_host_settings", runtime)
    monkeypatch.setattr(agent_paper_loop, "heartbeat_agent_paper_loop", heartbeat)
    monkeypatch.setattr(monitor, "PriceMonitorCoordinator", Mock(return_value=coordinator))
    marker = SimpleNamespace(worker=f"agent-paper-loop-{operation}", consecutive=1, version=version)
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
    transaction.__aenter__.return_value = SimpleNamespace(
        execute=AsyncMock(),
        scalar=AsyncMock(side_effect=[monitor.CURRENT_MIGRATION_HEAD, stored]),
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
    monkeypatch.setattr(agent_paper_loop, "upsert_worker_heartbeat", AsyncMock(side_effect=error))

    with pytest.raises(type(error)) as caught:
        await monitor.run_monitor_only(
            settings,
            account_id=account_id,
            calendar_authority_id=uuid4(),
            repo_root=tmp_path,
            env_file=tmp_path / ".env.local",
            operation_id=operation,
            verify_activation=activation,
            started_at=started_at,
            clock=lambda: started_at,
            shutdown=asyncio.Event(),
            wait_sleep=AsyncMock(),
        )

    assert caught.value is error
    output = capsys.readouterr().err
    report = json.loads(output)
    assert report["event"] == "agent_paper.monitor_only.pulse_failed"
    assert report["phase"] == phase and report["code"] == code
    assert report["phase_elapsed_ms"] >= 0
    if phase == "heartbeat":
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
    "failure", ["activation", "setup", "heartbeat_write", "account_lock", "publication"]
)
async def test_first_pulse_failure_before_commit_does_not_enter_commit_readback(
    failure, monkeypatch, tmp_path, capsys
):
    settings = EngineSettings(
        agent_paper_account_id=uuid4(), agent_paper_cycle_enabled=True, release_revision="a" * 40
    )
    error = ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
    activation = Mock(side_effect=error if failure == "activation" else None)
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
        AsyncMock(side_effect=error if failure == "publication" else None),
    )
    monkeypatch.setattr(
        monitor,
        "upsert_worker_heartbeat",
        AsyncMock(side_effect=error if failure == "heartbeat_write" else None),
    )
    readback = AsyncMock()
    monkeypatch.setattr(monitor, "latest_probe_state", readback)
    db = SimpleNamespace(
        scalar=AsyncMock(return_value=monitor.CURRENT_MIGRATION_HEAD),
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
    "commit_error,matched,cleanup_error,expected_commit",
    [
        (True, True, False, "verified_by_readback"),
        (True, False, False, "unknown"),
        (False, False, False, "acknowledged"),
        (False, False, True, "acknowledged"),
        (True, True, True, "verified_by_readback"),
        (False, True, True, "acknowledged"),
    ],
)
async def test_first_pulse_readback_never_infers_rollback(
    commit_error, matched, cleanup_error, expected_commit, monkeypatch, tmp_path, capsys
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
        scalar=AsyncMock(return_value=monitor.CURRENT_MIGRATION_HEAD)
    )
    if commit_error:
        write.__aexit__.side_effect = TimeoutError("private commit details")
    read.__aenter__.return_value = SimpleNamespace(
        execute=AsyncMock(), scalar=AsyncMock(return_value=stored if matched else None)
    )
    factory = SimpleNamespace(
        begin=Mock(side_effect=[write, read]), kw={"bind": SimpleNamespace(dispose=AsyncMock())}
    )
    monkeypatch.setattr(monitor, "session_factory", Mock(return_value=factory))
    cleanup_failure = OSError("private cleanup failure")
    if cleanup_error:
        factory.kw["bind"].dispose.side_effect = cleanup_failure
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
        with pytest.raises(OSError) as caught:
            await run
        assert caught.value is cleanup_failure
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
        assert cleanup["phase"] == "cleanup" and cleanup["code"] == "OS_ERROR"
        assert cleanup["commit_status"] == expected_commit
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
