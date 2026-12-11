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
    original = host.timeout

    def controlled_timeout(seconds):
        timer = original(None)
        timers.append(timer)
        return timer

    monkeypatch.setattr(host, "timeout", controlled_timeout)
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
