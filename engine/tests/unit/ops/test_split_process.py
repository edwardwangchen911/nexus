import asyncio
import socket
import time

import pytest
from nexus.ops import split_process as pair


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["replay", "future", "stale", "skip", "partial"])
async def test_link_rejects_replay_clock_change_skip_and_eof(fault):
    left, right = socket.socketpair()
    messages = []
    link = pair.Link(left, lambda event, value: messages.append((event, value)))
    with right:
        packet = pair._FRAME.pack(b"H", 1, time.monotonic(), 123)
        right.sendall(packet)
        if fault == "replay":
            right.sendall(packet)
        elif fault == "partial":
            right.sendall(packet[:3])
        else:
            offset = {"stale": -10, "future": 10, "skip": 0}[fault]
            right.sendall(
                pair._FRAME.pack(b"H", 3 if fault == "skip" else 2, time.monotonic() + offset, 124)
            )
    await asyncio.wait_for(link.failed.wait(), 1)
    assert messages == [(b"H", 123)] and not link.fresh
    link.send(b"H")
    assert link.tx == 0


def test_no_research_capability_in_observer():
    pair.require_executor(None)
    with pytest.raises(ValueError, match=pair.FAILED):
        pair.require_executor("a" * 64)


@pytest.mark.asyncio
async def test_next_bucket_does_not_need_another_research_wake(monkeypatch):
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from nexus.ops import split_observation as watch

    origin = datetime(2026, 12, 18, 15, 0, tzinfo=UTC)
    now = [origin]

    class Clock:
        fromtimestamp = staticmethod(datetime.fromtimestamp)

        @staticmethod
        def now(tz):
            return now[0]

    shutdown = asyncio.Event()
    seen = []

    def step(**kwargs):
        if len(seen) >= 2:
            shutdown.set()
        else:
            now[0] += timedelta(minutes=5)

    owner = SimpleNamespace(
        spec=SimpleNamespace(activation=SimpleNamespace(verify_research_runtime=Mock())),
        progress=asyncio.Event(),
        healthy=True,
        priority=Mock(),
        identity="a" * 64,
        requested_at=int(origin.timestamp() * 1e6),
        restricted=False,
        floor_only=False,
        state=step,
        request_stop=Mock(),
        report=Mock(),
        last_report=time.monotonic(),
    )
    owner.progress.set()
    monitor = SimpleNamespace(
        busy=False, pause_confirmed=True, last_bucket=None, kick=lambda at, **kw: seen.append(at)
    )
    current = AsyncMock(return_value=SimpleNamespace(consecutive=0))
    monkeypatch.setattr(watch, "_current", current)
    monkeypatch.setattr(watch, "datetime", Clock)
    async with asyncio.timeout(2):
        assert await watch.observe_independently(
            owner, None, monitor, monitor, Mock(), shutdown, "test"
        )
    assert seen == [origin, origin + timedelta(minutes=5)]
    assert current.await_count == 2
    owner.request_stop.assert_called_once()


@pytest.mark.asyncio
async def test_research_cannot_outlive_or_impersonate_parent(tmp_path, monkeypatch):
    from types import SimpleNamespace

    left, right = socket.socketpair()
    child = pair.ResearchLink.__new__(pair.ResearchLink)
    child.spec = SimpleNamespace(parent=1234, path=tmp_path / "absent")
    child.identity = "e" * 64
    child.start = asyncio.Event()
    child.shutdown = asyncio.Event()
    child.start.set()
    child.link = pair.Link(left, lambda *_: None)
    monkeypatch.setattr(pair, "_child", child)
    monkeypatch.setattr(pair.os, "getppid", lambda: 1)
    try:
        with pytest.raises(ValueError, match=pair.FAILED):
            pair.require_executor(child.identity)
        with pytest.raises(ValueError, match=pair.FAILED):
            pair.activation_owner()
        await child.watch()
        assert child.shutdown.is_set() and child.link.failed.is_set()
    finally:
        right.close()
        child.link.close()


@pytest.mark.asyncio
async def test_heartbeat_alone_never_proves_child_drain():
    from types import SimpleNamespace
    from unittest.mock import Mock

    owner = pair.Supervisor(None)
    owner.pid = 45
    owner.link = SimpleNamespace(send=Mock(), close=Mock(), fresh=True)
    owner.proc = SimpleNamespace(exitcode=0, join=Mock())
    owner.active = True
    with pytest.raises(ValueError, match=pair.FAILED):
        owner.receive(b"C", 45)
    assert not await owner.stop()
    assert not owner.drain_received


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fault", "stage", "kind", "phase"),
    [
        ("stalled", "observation_read", "timeout", "hold_validation"),
        ("late", "observation_read", "timeout", None),
        ("changed", "observation_read", "invalid_binding", "hold_validation"),
        ("failed", "observation_read", "unexpected_exception", "hold_validation"),
        ("seal", "loss_seal", "database", None),
        ("pulse", "held_heartbeat", "timeout", "heartbeat_write"),
        ("late_activation", "held_activation", "timeout", None),
        ("late_pulse", "held_heartbeat", "timeout", None),
    ],
)
async def test_observer_reports_failure_without_dispatch_or_retry(
    monkeypatch, capsys, fault, stage, kind, phase
):
    import json
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from nexus.ops import agent_paper_loop
    from nexus.ops import split_observation as watch
    from nexus.ops.heartbeat_diagnostics import HeartbeatPhase, heartbeat_phase
    from sqlalchemy.exc import SQLAlchemyError

    shutdown = asyncio.Event()
    owner = Mock(
        healthy=stage == "observation_read",
        progress=asyncio.Event(),
        requested_at=int(time.time() * 1e6),
        identity="private-identity",
        restricted=False,
        floor_only=False,
        last_report=time.monotonic(),
    )
    owner.progress.set()
    monitor = Mock(
        busy=False, pause_confirmed=True, last_bucket=None, withdraw_for_loss=AsyncMock()
    )
    restricted = Mock()
    intake = Mock()
    timeout = asyncio.timeout
    if fault in {"stalled", "late"}:
        # Exercise both task cancellation and synchronous completion after
        # the deadline, before asyncio has delivered the cancellation.
        monkeypatch.setattr(watch.asyncio, "timeout", lambda n: timeout(0 if n == 5 else n))

    if fault in {"late_activation", "late_pulse"}:
        # Let the checked operation return synchronously at the deadline,
        # before the event loop has delivered the timeout cancellation.
        windows = []

        def budget(seconds):
            window = timeout(seconds)
            if seconds == 15:
                windows.append(window)
            return window

        async def inline(verify):
            verify()
            if windows and fault == "late_activation":
                windows[0].reschedule(asyncio.get_running_loop().time())

        monkeypatch.setattr(watch.asyncio, "timeout", budget)
        monkeypatch.setattr(watch.asyncio, "to_thread", inline)
        owner.state.side_effect = lambda **_: shutdown.set()

    async def read(*_):
        with heartbeat_phase(HeartbeatPhase.HOLD_VALIDATION):
            if fault == "stalled":
                await asyncio.Event().wait()
            if fault == "late":
                return SimpleNamespace(consecutive=0)
            if fault == "changed":
                raise ValueError(watch.INVALID)
            raise RuntimeError("private-diagnostic")

    async def pulse(*args, **kwargs):
        if fault == "late_pulse":
            windows[0].reschedule(asyncio.get_running_loop().time())
            return
        with heartbeat_phase(HeartbeatPhase.WRITE):
            raise TimeoutError("private-diagnostic")

    current = AsyncMock(side_effect=read)
    seal = AsyncMock(return_value=Mock())
    if fault == "seal":
        seal.side_effect = SQLAlchemyError("private-diagnostic")
    heartbeat = AsyncMock(side_effect=pulse)
    monkeypatch.setattr(watch, "_current", current)
    monkeypatch.setattr(watch, "seal_loss", seal)
    monkeypatch.setattr(agent_paper_loop, "heartbeat_agent_paper_loop", heartbeat)
    expected = {"failed": RuntimeError, "changed": ValueError, "seal": SQLAlchemyError}
    async with timeout(2):
        with pytest.raises(expected.get(fault, TimeoutError)):
            await watch.observe_independently(
                owner, intake, monitor, monitor, restricted, shutdown, "private-worker"
            )
    assert current.await_count == int(owner.healthy)
    assert seal.await_count == int(not owner.healthy)
    assert heartbeat.await_count == int(stage == "held_heartbeat")
    if fault in {"late_activation", "late_pulse"}:
        assert len(windows) == 1
    owner.state.assert_not_called()
    owner.request_stop.assert_called_once()
    monitor.kick.assert_not_called()
    restricted.assert_not_called()
    captured = capsys.readouterr()
    assert not captured.out and "private-" not in captured.err
    fields = json.loads(captured.err)
    assert fields["event"] == "agent_paper_split_observation_failure"
    assert fields["failure_kind"] == kind and fields["failure_stage"] == stage
    if fault == "late_activation":
        assert fields["activation_thread"] == "finished"
        assert fields["activation_queue_ms"] >= 0
        assert fields["activation_worker_ms"] >= 0
        assert fields["activation_return_ms"] >= 0
    else:
        assert "activation_thread" not in fields
    assert fields.get("heartbeat_phase") == phase and fields["stage_elapsed_ms"] >= 0
    if stage == "held_heartbeat":
        assert fields["monitor_busy_at_heartbeat_start"] is False
    else:
        assert "monitor_busy_at_heartbeat_start" not in fields


@pytest.mark.asyncio
async def test_checkout_change_after_loss_stops_before_next_held_pulse(monkeypatch, capsys):
    import json
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from nexus.ops import agent_paper_loop
    from nexus.ops import split_observation as watch
    from nexus.ops.heartbeat_diagnostics import ActivationStep, activation_step

    now = 100.0
    owner = Mock(healthy=False, last_report=now, progress=asyncio.Event())
    monitor = Mock(busy=False, withdraw_for_loss=AsyncMock())
    pulse, seal = AsyncMock(), AsyncMock()

    def checkout():
        with activation_step(ActivationStep.CHECKOUT):
            if monitor.kick.called:
                raise ValueError("private-checkout")

    def next_pulse(**_):
        nonlocal now
        now += 10

    owner.state.side_effect = next_pulse
    owner.spec.activation.verify_research_runtime.side_effect = checkout
    monkeypatch.setattr(watch, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(watch, "seal_loss", seal)
    monkeypatch.setattr(agent_paper_loop, "heartbeat_agent_paper_loop", pulse)
    async with asyncio.timeout(2):
        with pytest.raises(ValueError, match="private-checkout"):
            await watch.observe_independently(
                owner, Mock(), monitor, monitor, Mock(), asyncio.Event(), "worker"
            )
    owner.revoke.assert_called_once()
    owner.request_stop.assert_called_once()
    owner.launch.assert_not_called()
    seal.assert_awaited_once()
    pulse.assert_awaited_once()
    monitor.kick.assert_called_once()
    assert monitor.kick.call_args.kwargs["confirmed_research_loss"] is True
    log = capsys.readouterr().err
    assert "private-checkout" not in log
    fields = json.loads(log)
    assert fields["failure_stage"] == "held_activation"
    assert fields["heartbeat_activation_step"] == "checkout"
    assert fields["heartbeat_activation_error"] == "invalid_identity"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "prepared, deferred",
    [
        ({}, True),
        ({"status": "refreshed"}, False),
        ({"status": "unknown"}, False),
        ({"status": "market_closed", "extra": True}, False),
        ({"provider_requests": False}, False),
        ({"job_created": True}, False),
        ({"execution_locked": False}, False),
    ],
)
async def test_confirmed_loss_defers_only_exactly_closed_scan_for_held_pulse(
    monkeypatch, prepared, deferred
):
    from contextlib import asynccontextmanager
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from nexus.monitoring.host import CLOSED_RECONCILIATION_DEFERRED, PriceMonitorCoordinator
    from nexus.ops import agent_paper_loop
    from nexus.ops import split_observation as watch

    shutdown = asyncio.Event()
    owner = Mock(
        healthy=False,
        progress=asyncio.Event(),
        last_report=time.monotonic(),
        state=Mock(side_effect=lambda **_: shutdown.set()),
    )
    first_at = datetime(2026, 12, 20, 13, 35, 0, tzinfo=UTC)
    monkeypatch.setattr(watch, "datetime", SimpleNamespace(now=lambda _: first_at))
    loss = object()
    events, logs = [], []
    closed = {
        "status": "market_closed",
        "execution_locked": True,
        "job_created": False,
        "provider_requests": 0,
        "model_requests": 0,
    }
    result = {**closed, **prepared}

    async def seal(*_):
        events.append("seal")
        return loss

    async def pulse(*args, **kwargs):
        assert kwargs["expected_hold"] is loss
        events.append("pulse")

    async def prepare(bucket):
        events.append("calendar")
        return result

    @asynccontextmanager
    async def account_turn():
        events.append("turn")
        yield

    async def scan():
        events.append("scan")
        return {"status": "scanned"}

    monkeypatch.setattr(watch, "seal_loss", seal)
    monkeypatch.setattr(agent_paper_loop, "heartbeat_agent_paper_loop", pulse)
    monitor = PriceMonitorCoordinator(
        scan,
        prepare=prepare,
        scan_turn=account_turn,
        begin_scan_priority=lambda: lambda: events.append("release"),
        on_diagnostic=lambda *args: logs.append(args),
    )
    restricted = AsyncMock()
    limited = SimpleNamespace(busy=False, pause_confirmed=True)
    assert not await watch.observe_independently(
        owner, Mock(), monitor, limited, restricted, shutdown, "test"
    )
    await monitor._task
    first = monitor.last_bucket
    assert events[:3] == ["seal", "pulse", "calendar"]
    assert events.count("release") == 1
    assert events.count("turn") == events.count("scan") == int(not deferred)
    if deferred:
        assert logs == [(first, CLOSED_RECONCILIATION_DEFERRED, ())]
        assert monitor.pause_confirmed and not monitor._scan_rollback_confirmed
    assert not monitor.kick(first, confirmed_research_loss=True)
    # Losing the child cannot suppress an open bucket, or latch a deferral
    # onto a later ordinary closed-market reconciliation.
    result = {**closed, "status": "refreshed"}
    assert monitor.kick(first + timedelta(minutes=5), confirmed_research_loss=True)
    await monitor._task
    result = closed
    assert monitor.kick(first + timedelta(minutes=10))
    await monitor.close()
    assert events.count("turn") == events.count("scan") == int(not deferred) + 2
    assert monitor.last_diagnostic is None
    owner.request_stop.assert_called_once()
    restricted.assert_not_called()


@pytest.mark.asyncio
async def test_spurious_readiness_preserves_partial_packet_and_original_deadline():
    left, right = socket.socketpair()
    messages = []
    link = pair.Link(left, lambda *message: messages.append(message))
    try:
        stamp = link.last_seen
        packet = pair._FRAME.pack(b"H", 1, time.monotonic(), 0)
        right.sendall(packet[:4])
        link._read()
        link._read()  # No more data ready, nonblocking recv raises EAGAIN.
        assert link.fresh and link.rx == 0 and link.last_seen == stamp
        assert link.buffer == packet[:4] and messages == []
        right.sendall(packet[4:])
        link._read()
        assert link.rx == 1 and messages == [(b"H", 0)]
        link.last_seen -= pair._MAX_AGE
        link._read()
        assert not link.fresh and link.rx == 1
    finally:
        link.close()
        right.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fault", "kind", "link_failure"),
    [
        ("exit", "process_exit", None),
        ("expired", "link_expired", None),
        ("pulse", "pulse_expired", None),
        ("reject", "link_failure", "event_rejected"),
        ("truncated", "link_failure", "truncated_frame"),
    ],
)
async def test_loss_preserves_first_reason_and_distinguishes_loop_from_progress(
    monkeypatch, capsys, fault, kind, link_failure
):
    import json
    from types import SimpleNamespace
    from unittest.mock import Mock

    left, right = socket.socketpair()
    owner = pair.Supervisor(None)
    owner.proc = SimpleNamespace(exitcode=-9 if fault == "exit" else None)
    owner.link = pair.Link(left, owner.receive)
    owner.active = True
    monkeypatch.setattr(owner, "report", Mock())
    try:
        right.sendall(pair._FRAME.pack(b"H", 1, time.monotonic(), 0))
        owner.link._read()
        if fault == "pulse":
            owner.last_progress -= pair._PULSE_LIMIT
        elif fault == "expired":
            owner.link.last_seen -= pair._MAX_AGE
        elif fault in {"reject", "truncated"}:
            frame = pair._FRAME.pack(b"Z", 2, time.monotonic(), 0)
            right.sendall(frame if fault == "reject" else frame[:5])
            owner.link._read()
            right.close()
            owner.link._read()
        assert not owner.healthy
        owner.revoke()
        assert owner.poisoned and owner.link.failed.is_set()
        owner.report.assert_called_once_with("unknown")
        payload = json.loads(capsys.readouterr().err)
        assert payload["failure_kind"] == kind and payload["pulse_received"] is True
        assert payload.get("link_failure") == link_failure
        assert payload["child_exit_code"] == owner.proc.exitcode
        assert (payload["progress_elapsed_ms"] >= 23000) == (fault == "pulse")
        assert (payload["last_receive_ms"] >= 8000) == (fault == "expired")
    finally:
        owner.link.close()
        right.close()


def test_child_failure_preserves_stage_without_disclosing_exception(monkeypatch, capsys):
    import json
    import os
    from types import SimpleNamespace

    from nexus.ops.heartbeat_diagnostics import HeartbeatPhase, heartbeat_phase

    async def crash(*_):
        with heartbeat_phase(HeartbeatPhase.WRITE):
            raise TimeoutError("private-failure")

    monkeypatch.setattr(pair, "_research", crash)
    monkeypatch.setattr(pair, "_child", None)
    with pytest.raises(SystemExit) as err:
        pair._child_main(SimpleNamespace(parent=os.getppid()), None)
    assert err.value.code == 1
    raw = capsys.readouterr().err
    assert "private-failure" not in raw
    payload = json.loads(raw)
    assert payload["event"] == "agent_paper_split_child_failure"
    assert payload["failure_stage"] == "bootstrap"
    assert payload["failure_kind"] == "timeout" and payload["heartbeat_phase"] == "heartbeat_write"


@pytest.mark.asyncio
async def test_loss_does_not_mistake_revocation_for_child_exit(monkeypatch, capsys):
    import json
    from types import SimpleNamespace

    left, right = socket.socketpair()
    owner = pair.Supervisor(None)
    owner.proc = SimpleNamespace(exitcode=None)
    owner.link = pair.Link(left, owner.receive)
    owner.last_progress -= pair._PULSE_LIMIT

    def cannot_write(state):
        assert state == "unknown"
        owner.proc.exitcode = 1
        raise OSError("private-failure")

    monkeypatch.setattr(owner, "report", cannot_write)
    with right:
        with pytest.raises(OSError):
            owner.revoke()
        assert owner.poisoned and owner.link.failed.is_set()
        raw = capsys.readouterr().err
        assert "private-failure" not in raw
        fields = json.loads(raw)
        assert fields["failure_kind"] == "pulse_expired"
        assert fields["child_exit_code"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["poisoned", "stop_requested", "closed"])
async def test_terminated_owner_rejects_launch_and_start_before_opening_handles(monkeypatch, state):
    from unittest.mock import Mock

    owner = pair.Supervisor(None)
    owner.identity = "e" * 64
    owner.proc = Mock(exitcode=None)
    owner.link = Mock(fresh=True)
    owner.report = Mock()
    setattr(owner, state, True)
    sockets = Mock()
    monkeypatch.setattr(pair, "socket", sockets)
    with pytest.raises(ValueError, match=pair.FAILED):
        await owner.launch()
    with pytest.raises(ValueError, match=pair.FAILED):
        owner.start()
    sockets.socketpair.assert_not_called()
    owner.link.send.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault", ["pair", "link", "construction", "spawn", "cancelled", "no_pid", "timeout"]
)
async def test_one_spawn_attempt_even_on_failure_or_concurrent_launch(monkeypatch, fault):
    from unittest.mock import Mock

    owner = pair.Supervisor(None)
    sockets = Mock()
    ours, theirs = socket.socketpair()
    sockets.socketpair.return_value = (ours, theirs)
    mp = Mock()
    create = mp.get_context.return_value.Process
    proc = create.return_value
    proc.exitcode = None
    proc.pid = None if fault == "no_pid" else 111
    monkeypatch.setattr(pair, "socket", sockets)
    monkeypatch.setattr(pair, "mp", mp)
    with ours, theirs:
        if fault == "cancelled":
            original = asyncio.create_task(owner.launch())
            await asyncio.sleep(0)
            assert not original.done() and owner.pid == 111
            first = owner.link
            with pytest.raises(ValueError, match=pair.FAILED):
                await owner.launch()
            assert not original.done() and not first.failed.is_set()
            assert owner.link is first and owner.proc is proc and owner.pid == 111
            original.cancel()
            with pytest.raises(asyncio.CancelledError):
                await original
        elif fault == "timeout":
            timeout = asyncio.timeout
            monkeypatch.setattr(pair.asyncio, "timeout", lambda _: timeout(0))
            with pytest.raises(TimeoutError):
                await owner.launch()
        elif fault == "link":
            monkeypatch.setattr(pair, "Link", Mock(side_effect=OSError()))
            with pytest.raises(OSError):
                await owner.launch()
        elif fault == "no_pid":
            with pytest.raises(ValueError, match=pair.FAILED):
                await owner.launch()
        else:
            handle = {"pair": sockets.socketpair, "construction": create, "spawn": proc.start}[
                fault
            ]
            handle.side_effect = OSError()
            with pytest.raises(OSError):
                await owner.launch()
        with pytest.raises(ValueError, match=pair.FAILED):
            await owner.launch()
        with pytest.raises(ValueError, match=pair.FAILED):
            owner.start()
        sockets.socketpair.assert_called_once()
        assert proc.start.call_count == int(fault in {"spawn", "cancelled", "no_pid", "timeout"})
        if fault != "pair":
            assert ours.fileno() == theirs.fileno() == -1


@pytest.mark.asyncio
@pytest.mark.parametrize("completion_ms", [29999, 30000, 30001])
async def test_live_link_without_progress_cannot_extend_old_pulse(
    monkeypatch, capsys, completion_ms
):
    import json
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock
    from uuid import uuid4

    from nexus.ops import agent_paper_loop
    from nexus.ops import split_observation as watch
    from nexus.paper import host_probe_state as gate

    # The child's last seen_at precedes the H frame by the time spent writing it.
    old = datetime(2026, 12, 18, 15, tzinfo=UTC)
    elapsed = 0
    clock = SimpleNamespace(monotonic=lambda: elapsed)
    monkeypatch.setattr(pair, "time", clock)
    monkeypatch.setattr(watch, "time", clock)
    monkeypatch.setattr(
        watch, "datetime", SimpleNamespace(now=lambda _: old + timedelta(seconds=elapsed))
    )
    shutdown = asyncio.Event()
    owner = pair.Supervisor(Mock())
    owner.proc = Mock(exitcode=None)
    owner.active = True
    owner.ready.set()
    owner.report = Mock()
    owner.state = Mock(side_effect=lambda **_: shutdown.set())
    held = gate.AstraIntakeHold.model_construct(
        started=old.isoformat(),
        worker="worker",
        version="version",
        split_identity="d" * 64,
        consecutive=1,
        reason=pair.FAILED,
        next_slot_only=False,
    )

    async def seal(*_):
        nonlocal elapsed
        assert owner.poisoned
        elapsed += 5.9  # inside the original six-second takeover budget
        return held

    # Simulate the two database results and post-UPDATE clock, exercising
    # the real freshness check on the *old* pulse, even after RETURNING.
    row_id = uuid4()
    seen = old + timedelta(seconds=29.9)
    completed = old + timedelta(milliseconds=completion_ms)
    db = AsyncMock()
    db.scalar.side_effect = ["read committed", True, row_id, completed]
    db.execute.side_effect = [
        Mock(one_or_none=Mock(return_value=SimpleNamespace(id=row_id, seen_at=stamp)))
        for stamp in (old, seen)
    ]
    monkeypatch.setattr(gate, "latest_probe_state", AsyncMock(return_value=held))
    monkeypatch.setattr(gate, "verify_research_only_binding", AsyncMock())

    async def pulse(*_, **kwargs):
        assert kwargs["seen_at"] == seen and kwargs["expected_hold"] is held
        await gate.pulse_held_monitor(
            db,
            kwargs["account_id"],
            held,
            old,
            seen,
            kwargs["verify_held_activation"],
            supervisor=owner,
        )

    monitor = Mock(busy=False, withdraw_for_loss=AsyncMock())
    monkeypatch.setattr(watch, "seal_loss", seal)
    monkeypatch.setattr(agent_paper_loop, "heartbeat_agent_paper_loop", pulse)
    left, right = socket.socketpair()
    owner.link = pair.Link(left, owner.receive)
    try:
        for elapsed in range(1, 25):
            event = b"H" if elapsed == 1 else b"V"
            right.sendall(pair._FRAME.pack(event, elapsed, elapsed, 0))
            owner.link._read()
            assert owner.link.fresh and owner.last_progress == 1
            assert owner.healthy is (elapsed < 24)
        observation = watch.observe_independently(
            owner, Mock(account=uuid4()), monitor, monitor, Mock(), shutdown, "worker"
        )
        if completion_ms <= 30000:
            assert not await observation
            monitor.kick.assert_called_once()
        else:
            with pytest.raises(ValueError, match=gate.INVALID):
                await observation
            monitor.kick.assert_not_called()
    finally:
        owner.link.close()
        right.close()
    loss = json.loads(capsys.readouterr().err.splitlines()[0])
    assert loss["failure_kind"] == "pulse_expired" and loss["progress_elapsed_ms"] == 23000
    assert db.scalar.await_count == 4 and db.execute.await_count == 2
    assert owner.poisoned and owner.stop_requested and owner.last_progress == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["revoked", "expired"])
async def test_late_progress_cannot_renew_the_supervisor(fault):
    from unittest.mock import Mock

    left, right = socket.socketpair()
    owner = pair.Supervisor(Mock())
    owner.link = pair.Link(left, owner.receive)
    owner.active = True
    owner.proc = Mock(exitcode=None)
    if fault == "expired":
        owner.last_progress -= pair._PULSE_LIMIT
    else:
        owner.poisoned = True
    before = owner.last_progress
    try:
        right.sendall(pair._FRAME.pack(b"H", 1, time.monotonic(), 0))
        owner.link._read()
        assert not owner.healthy
        assert owner.last_progress == before and not owner.pulse_received
    finally:
        owner.link.close()
        right.close()


@pytest.mark.asyncio
async def test_activation_timeout_observes_live_worker_without_waiting_for_it():
    import threading

    from nexus.ops.heartbeat_diagnostics import ActivationStep, ActivationTiming, activation_step
    from nexus.ops.split_observation import _observe_activation

    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    returned = asyncio.Event()
    gate = threading.Event()
    timing = ActivationTiming()
    assert timing.fields()["activation_thread"] == "queued"

    def slow() -> None:
        with activation_step(ActivationStep.PROCESS_OWNER):
            with activation_step(ActivationStep.PROCESS_BINDING):
                loop.call_soon_threadsafe(entered.set)
                gate.wait(3)
            assert timing.fields()["activation_in_flight"] == "process_owner"
        loop.call_soon_threadsafe(returned.set)

    wait = asyncio.create_task(_observe_activation(slow, timing))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        wait.cancel()
        with pytest.raises(asyncio.CancelledError):
            await wait
        fields = timing.fields()
        assert fields["activation_thread"] == "running"
        assert fields["activation_in_flight"] == "process_binding"
        assert fields["activation_in_flight_ms"] >= 0
        assert "activation_return_ms" not in fields
    finally:
        gate.set()
        await asyncio.wait_for(returned.wait(), 2)
