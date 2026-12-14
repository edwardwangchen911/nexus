"""Same-task rollback evidence never turns unknown commits into quiet scans."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import pytest
from nexus.monitoring import host
from nexus.ops.research_monitor import _monitor_transaction

NOW = datetime(2026, 12, 11, tzinfo=UTC)


@pytest.mark.asyncio
@pytest.mark.parametrize("proof", [True, False])
async def test_only_this_scan_timeout_with_completed_rollback_is_quiet(monkeypatch, proof):
    timers = []
    original = host.timeout_at

    def controlled_timeout(seconds):
        timer = original(None)
        timers.append(timer)
        return timer

    monkeypatch.setattr(host, "timeout_at", controlled_timeout)
    entered = asyncio.Event()

    async def scan():
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if proof:
                host.confirm_scan_rollback()
            raise

    monitor = host.PriceMonitorCoordinator(scan)
    monitor.kick(NOW)
    await entered.wait()
    timers[-1].reschedule(asyncio.get_running_loop().time())
    await monitor.close()
    assert monitor.last_diagnostic == "MONITOR_SCAN_TIMEOUT"
    assert monitor.pause_confirmed is proof
    assert not monitor.busy

    # A new scan and a management cancellation cannot reuse that confirmation.
    monitor._closed = False
    entered.clear()
    monitor.kick(NOW + timedelta(minutes=5))
    assert not monitor.pause_confirmed
    await entered.wait()
    monitor._task.cancel()
    await monitor.close()
    assert monitor.last_diagnostic == "MONITOR_SCAN_CANCELLED"
    assert not monitor.pause_confirmed


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["body", "commit", "rollback", "session", "second_cancel"])
async def test_transaction_marks_only_confirmed_body_rollback(fault):
    cleanup = asyncio.Event()

    class Session:
        @asynccontextmanager
        async def begin(self):
            try:
                yield
            except asyncio.CancelledError:
                if fault == "rollback":
                    raise RuntimeError("rollback failed") from None
                if fault == "second_cancel":
                    cleanup.set()
                    await asyncio.Event().wait()
                raise
            else:
                if fault == "commit":
                    raise asyncio.CancelledError()

    @asynccontextmanager
    async def factory():
        try:
            yield Session()
        finally:
            if fault == "session":
                raise RuntimeError("session cleanup failed")

    async def execute():
        async with _monitor_transaction(factory, scan=True):
            if fault != "commit":
                raise asyncio.CancelledError()

    task = asyncio.create_task(execute())
    if fault == "second_cancel":
        await cleanup.wait()
        task.cancel()
    with pytest.raises(BaseException) as error:
        await task
    assert getattr(error.value, "_nexus_scan_rolled_back", False) is (fault == "body")


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, "scan_unconfirmed", "denial_unconfirmed"])
async def test_scan_timeout_and_pending_deadline_keep_foreground_alive_only_with_proofs(
    monkeypatch, failure
):
    from nexus.ops import agent_paper_loop as loop
    from nexus.ops.pending_probe import ReadProbeDeadline
    from unit.ops.test_agent_paper_loop import snapshot

    timers = []
    original = host.timeout_at

    def controlled_timeout(_seconds):
        timer = original(None)
        timers.append(timer)
        return timer

    monkeypatch.setattr(host, "timeout_at", controlled_timeout)
    entered = asyncio.Event()

    async def scan():
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if failure != "scan_unconfirmed":
                host.confirm_scan_rollback()
            raise

    monitor = host.PriceMonitorCoordinator(scan)
    now = NOW
    pulses, restricted, records, probes, ordinary = [], [], [], [], []

    async def sleep(seconds):
        nonlocal now
        now += timedelta(seconds=seconds)
        assert now <= NOW + timedelta(minutes=2)
        if monitor.busy:
            await entered.wait()
            timers[-1].reschedule(asyncio.get_running_loop().time())
            await monitor.close()

    async def inspect():
        return snapshot(now=now, cycle_status="completed", cycle_slot_at=NOW - timedelta(hours=1))

    async def execute(*_args):
        raise AssertionError("failed read must not dispatch or resume any research")

    async def bounded(_read, _deadline):
        # Owned-read disposal and persistent denial writes have separate PG tests;
        # exercise their result at the real coordinator/foreground boundary here.
        assert not monitor.busy
        probes.append(now)
        return ReadProbeDeadline("independent_proof", 15_000, 15_000)

    async def record(notice):
        assert isinstance(notice, ReadProbeDeadline)
        records.append(now)
        if failure == "denial_unconfirmed":
            raise ValueError("HOST_READ_PROBE_STATE_INVALID")
        return True

    async def heartbeat(seen_at):
        pulses.append(seen_at)

    def kick(seen_at):
        ordinary.append(seen_at)
        monitor.kick(seen_at)

    monkeypatch.setattr(loop, "bounded_probe", bounded)
    try:
        result = await loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=sleep,
            heartbeat=heartbeat,
            wake_for_pending_work=lambda: asyncio.sleep(0, result=False),
            monitor_busy=lambda: monitor.busy,
            monitor_confirmed=lambda: monitor.pause_confirmed,
            kick_monitor=kick,
            kick_restricted_monitor=restricted.append,
            record_probe=record,
            shutdown_requested=lambda: len(restricted) == 3,
            clock=lambda: now,
            monotonic=lambda: (now - NOW).total_seconds(),
        )
    finally:
        await monitor.close()

    assert monitor.last_diagnostic == "MONITOR_SCAN_TIMEOUT"
    assert ordinary == [NOW] and len(probes) == 1
    if failure is None:
        assert result == loop.AgentPaperLoopAction.STOP_REQUESTED
        assert len(records) == 1 and len(restricted) == 3
        assert len(set(pulses)) >= 4
        assert all(at > records[0] for at in restricted)
    else:
        assert result == loop.AgentPaperLoopAction.STOP_RESULT_UNKNOWN
        assert restricted == []
        assert len(records) == (0 if failure == "scan_unconfirmed" else 1)
