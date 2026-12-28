"""Pending-read failures remain fail closed while preserving bounded diagnostics."""

import asyncio
import hashlib
import json
from datetime import UTC, datetime

import pytest
from nexus.ops.agent_paper_loop import _emit_agent_paper_unknown_failure
from nexus.ops.manual_paper_host import _mark_pending_failure
from nexus.ops.pending_probe import ProbeTrace, trace


@pytest.mark.parametrize(
    ("error", "kind", "code"),
    [
        (ConnectionRefusedError("private-host"), "connection_refused", None),
        (NameError("private-variable"), "name_error", None),
        (ValueError("MANUAL_RESULT_UNKNOWN"), "validation", "MANUAL_RESULT_UNKNOWN"),
        (ValueError("private-payload"), "validation", None),
    ],
)
def test_pending_failure_keeps_first_read_stage_without_exception_text(capsys, error, kind, code):
    token = trace.set(ProbeTrace(stage="native_claims"))
    try:
        _mark_pending_failure(error, "manual_requests")
        _mark_pending_failure(error, "session_close")
    finally:
        trace.reset(token)
    _emit_agent_paper_unknown_failure(
        "inspect",
        datetime(2026, 11, 16, tzinfo=UTC),
        error=error,
        inspection_site="pending_work",
    )
    captured = capsys.readouterr().err
    data = json.loads(captured)
    assert data["pending_work_phase"] == "manual_requests"
    assert data["pending_read_stage"] == "native_claims"
    assert data["pending_work_kind"] == kind
    assert data.get("pending_work_code") == code
    assert "private" not in captured


def test_cancelled_probe_diagnostics_do_not_replace_timer_identity():
    error = asyncio.CancelledError("private-cancel")
    _mark_pending_failure(error, "manual_requests")
    assert getattr(error, "_nexus_pending_work_phase") == "manual_requests"


def test_untrusted_pending_diagnostics_are_not_emitted(capsys):
    error = RuntimeError("private-message")
    error._nexus_pending_work_phase = "manual_requests"
    error._nexus_pending_work_kind = "private-kind"
    error._nexus_pending_read_stage = "private-stage"
    error._nexus_pending_work_code = "private-code"
    _emit_agent_paper_unknown_failure(
        "inspect",
        datetime(2026, 11, 16, tzinfo=UTC),
        error=error,
        inspection_site="pending_work",
    )
    data = json.loads(capsys.readouterr().err)
    assert not {"pending_work_kind", "pending_work_code", "pending_read_stage"} & data.keys()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "outcome", "check"),
    [
        ("direct", "rejected", "disclosure_provider_requests"),
        ("direct_commit_unknown", "rejected", "disclosure_provider_requests"),
        ("direct_timeout", None, None),
        ("direct_mismatch", None, None),
        ("missing_result", "rejected", "disclosure_event_count"),
        ("retired_capture", "rejected", "disclosure_quiescence"),
        ("unknown_check", "rejected", None),
        ("write_failed", "commit_unknown", None),
        ("unconfirmed", None, None),
        ("denial_timeout", None, None),
        ("verify_idle_timeout", "commit_unknown", None),
    ],
)
async def test_pause_diagnostic_requires_exact_denial_readback(
    monkeypatch, capsys, failure, outcome, check
):
    from contextlib import asynccontextmanager
    from datetime import timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from nexus.ops import agent_paper_loop as loop
    from nexus.ops import monitor_probe_idle as idle
    from nexus.ops.pending_probe import ReadProbeDeadline, pause_diagnostic
    from nexus.paper import host_probe_state as state

    now = start = datetime(2026, 11, 16, tzinfo=UTC)
    operation = uuid4()
    attempt = str(operation)
    active = state.ResearchOnlyState(
        worker=f"agent-paper-loop-{attempt}:manual:private-worker",
        version="private-version",
        started=start.isoformat(),
        stage="research_only_startup",
        reason="RESEARCH_ONLY_ACTIVE",
        stage_ms=0,
        elapsed_ms=0,
        consecutive=0,
        total=0,
        operation_id=attempt,
        recorded_at=start.isoformat(),
        clean_stop="a" * 64,
        source_hold="b" * 64,
        sealed_history="c" * 64,
        notifications_allowed=False,
    )
    deadline = ReadProbeDeadline(
        "independent_proof",
        138,
        15055,
        "terminal_proof",
        "lease_attempt" if failure == "missing_result" else "private-proof",
        (("independent_proof", 14000), ("private-phase", 3)),
    )
    claim = SimpleNamespace(
        action=idle.disclosure.CLAIM, payload={"operation_id": "private-operation"}
    )
    direct = failure.startswith("direct")
    session = SimpleNamespace(
        scalar=AsyncMock(return_value=True if direct else start),
        scalars=AsyncMock(
            side_effect=[[claim], ["private-operation"] if failure == "retired_capture" else []]
        ),
        execute=AsyncMock(),
    )
    saved = []
    sequence = []
    if failure == "verify_idle_timeout":
        primary = asyncio.timeout(None)
        monkeypatch.setattr(state, "asyncio", SimpleNamespace(timeout=lambda _: primary))

    async def stream_history(statement):
        events = await session.scalars(statement)

        async def partitions(size):
            if failure == "verify_idle_timeout":
                primary.reschedule(asyncio.get_running_loop().time())
            yield events

        async def close():
            sequence.append("cursor_closed")

        return SimpleNamespace(partitions=partitions, close=close)

    session.stream_scalars = stream_history

    transactions = []

    @asynccontextmanager
    async def begin():
        transactions.append(len(transactions))
        try:
            yield session
            if failure == "direct_commit_unknown" and len(transactions) == 1:
                raise OSError("private-commit")
        except asyncio.CancelledError:
            sequence.append("unwound")
            raise

    async def store(_session, _account, value, *_args, **_kwargs):
        sequence.append("denial")
        saved.append(value)

    async def readback(*_args):
        sequence.append("read")
        if saved and failure in {"denial_timeout", "direct_timeout"}:
            raise TimeoutError("private-timeout")
        return saved[-1] if saved and failure not in {"unconfirmed", "direct_mismatch"} else active

    monkeypatch.setattr(state, "lock_portfolio_account", AsyncMock())
    monkeypatch.setattr(state, "_verified_host", AsyncMock(return_value=start))
    monkeypatch.setattr(state, "latest_probe_state", AsyncMock(side_effect=readback))
    monkeypatch.setattr(state, "_store_state", store)
    monkeypatch.setattr(idle, "active_monitor_runs", AsyncMock(return_value=False))
    if failure in {"unknown_check", "write_failed"}:
        error = (
            ValueError(state.INVALID) if failure == "unknown_check" else OSError("private-error")
        )
        error._nexus_monitor_idle_check = "private-check"
        monkeypatch.setattr(idle, "require_monitor_probe_idle", AsyncMock(side_effect=error))

    async def publish(value):
        result = await state.publish_and_confirm_probe_state(
            SimpleNamespace(begin=begin),
            account_id=uuid4(),
            worker=active.worker,
            started=start,
            version=active.version,
            deadline=value,
            allow_denial=True,
        )
        return result is not None

    async def sleep(seconds):
        nonlocal now
        now += timedelta(seconds=seconds)

    monkeypatch.setattr(loop, "bounded_probe", AsyncMock(return_value=deadline))
    monkeypatch.setattr(
        loop, "choose_loop_action", lambda _: loop.AgentPaperLoopAction.WAIT_FOR_SLOT
    )
    restricted = []
    result = await loop.run_foreground_loop(
        managed_attempt=operation,
        inspect=AsyncMock(
            return_value=loop.AgentPaperLoopSnapshot(
                now=start, enabled=True, next_decision_window_start_at=start + timedelta(hours=2)
            )
        ),
        execute=AsyncMock(side_effect=AssertionError("no dispatch")),
        sleep=sleep,
        heartbeat=AsyncMock(),
        clock=lambda: now,
        monotonic=lambda: (now - start).total_seconds(),
        wake_for_pending_work=AsyncMock(),
        record_probe=publish,
        kick_restricted_monitor=restricted.append,
        shutdown_requested=lambda: now >= start + timedelta(minutes=1),
    )
    assert result == (
        loop.AgentPaperLoopAction.STOP_REQUESTED
        if outcome
        else loop.AgentPaperLoopAction.STOP_RESULT_UNKNOWN
    )
    assert bool(restricted) is bool(outcome)
    assert len(saved) == 1 and saved[0].reason == state.DENY_REASON
    assert saved[0].operation_id == attempt and saved[0].consecutive == 1
    if direct:
        assert len(transactions) == 2
        assert sequence == ["read", "read", "denial", "read"]
        idle.active_monitor_runs.assert_not_awaited()
        session.scalar.assert_awaited_once()
        session.execute.assert_awaited_once()
        assert str(session.execute.await_args.args[0]) == "SET TRANSACTION READ ONLY"
    else:
        assert state.latest_probe_state.await_count == 4
    if failure == "verify_idle_timeout":
        assert primary.expired()
        assert sequence == ["read", "cursor_closed", "unwound", "read", "read", "denial", "read"]
    assert pause_diagnostic.get() is None
    assert "pause_check" not in saved[0].model_dump()
    logs = capsys.readouterr().err
    assert "private-" not in logs and attempt not in logs
    events = [json.loads(line) for line in logs.splitlines()]
    assert {item["attempt_tag"] for item in events} == {
        hashlib.sha256(operation.bytes).hexdigest()[:12]
    }
    (timing,) = [event for event in events if event["event"] == "agent_paper_pending_read_deadline"]
    if outcome:
        assert len(events) == 1
    else:
        assert len(events) == 2
        (failed,) = [event for event in events if event["event"] == "agent_paper_loop_failure"]
        assert failed["pending_probe_step"] == "pause_record"
        detail = failed["pending_pause_write"]
        assert detail["phase"] == "denial_readback"
        assert 0 <= detail["phase_ms"] <= detail["elapsed_ms"]
        if failure in {"denial_timeout", "direct_timeout"}:
            assert failed["failure_kind"] == "timeout"
        else:
            assert failed["pending_probe_code"] == "HOST_READ_PROBE_STATE_INVALID"
    first = timing.get("pause_first_failure")
    if failure in {"verify_idle_timeout", "write_failed", "direct_commit_unknown"}:
        assert first["phase"] == (
            "denial_commit" if failure == "direct_commit_unknown" else "verify_idle"
        )
        assert first["kind"] == ("timeout" if failure == "verify_idle_timeout" else "os_error")
        assert 0 <= first["phase_ms"] <= first["elapsed_ms"]
    elif direct:
        assert first is None
    else:
        assert first["phase"] == "verify_idle" and first["kind"] == "validation"
    assert "pending_pause_write" not in timing
    assert timing.get("pause_outcome") == outcome
    assert timing.get("pause_check") == check
    assert timing["independent_proof_step"] == "terminal_proof"
    assert timing.get("terminal_proof_step") == (
        "lease_attempt" if failure == "missing_result" else None
    )
