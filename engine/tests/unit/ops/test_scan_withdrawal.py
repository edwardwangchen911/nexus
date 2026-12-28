"""No forcible cancellation, replay or uncertain local scan handoff."""

import asyncio
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from nexus.monitoring.host import PriceMonitorCoordinator, confirm_scan_rollback
from nexus.monitoring.scan_withdrawal import INVALID, WITHDRAWN, locked_scan
from nexus.ops import split_observation
from nexus.ops.research_monitor import _monitor_transaction
from nexus.paper.account_transaction_turn import account_transaction_turn
from nexus.settings import EngineSettings
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault",
    ["none", "rollback", "session", "turn", "engine", "second_cancel", "missing_ack", "late"],
)
async def test_only_complete_same_task_rollback_releases_supervisor(fault):
    account = uuid4()
    settings = EngineSettings(
        database_url="postgresql+asyncpg://127.0.0.1/test", agent_paper_account_id=account
    )
    entered, finish, cleanup = asyncio.Event(), asyncio.Event(), asyncio.Event()
    after = AsyncMock()

    @asynccontextmanager
    async def factory():
        async with AsyncSession() as session:
            if fault == "rollback":

                def fail_rollback(*_):
                    raise RuntimeError

                event.listen(session.sync_session, "after_rollback", fail_rollback)
            try:
                yield session
            finally:
                if fault == "session":
                    raise RuntimeError
                if fault == "second_cancel":
                    cleanup.set()
                    await asyncio.Event().wait()

    @asynccontextmanager
    async def turn():
        try:
            async with account_transaction_turn(settings):
                yield
        finally:
            if fault == "turn":
                raise RuntimeError

    async def scan():
        try:
            async with _monitor_transaction(factory, scan=True) as db:
                locked_scan(db, settings, NOW)
                entered.set()
                await finish.wait()
                return {"status": "scanned"}
        except asyncio.CancelledError as exc:
            if fault == "engine":
                raise RuntimeError from exc
            if fault != "missing_ack" and getattr(exc, "_nexus_scan_rolled_back", False):
                confirm_scan_rollback()
            raise

    monitor = PriceMonitorCoordinator(scan, scan_turn=turn, after_scan=after)
    async with asyncio.timeout(3):
        monitor.kick(NOW)
        await entered.wait()
        scope = monitor._local_scan
        with pytest.raises(ValueError, match=INVALID):
            scope.request(account, asyncio.current_task(), NOW)
        with pytest.raises(ValueError, match=INVALID):
            scope.request(account, monitor._task, NOW + timedelta(minutes=5))
        assert not scope.requested
        withdrawal = asyncio.create_task(monitor.withdraw_for_loss(account))
        await asyncio.sleep(0)
        assert scope.requested and monitor.busy and not monitor._task.cancelling()
        if fault == "late":
            scope.deadline = asyncio.get_running_loop().time()
        finish.set()
        if fault == "second_cancel":
            await cleanup.wait()
            monitor._task.cancel()
        if fault == "none":
            await withdrawal
            assert scope.released and monitor.last_diagnostic == WITHDRAWN
        else:
            with pytest.raises(ValueError, match=INVALID):
                await withdrawal
            assert not scope.released and monitor.last_diagnostic != WITHDRAWN
        assert not monitor.pause_confirmed and not monitor.kick(NOW)
        after.assert_not_awaited()
        await monitor.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["prepare", "commit", "after"])
async def test_withdrawal_does_not_interrupt_providers_or_commit(phase):
    account = uuid4()
    settings = EngineSettings(
        database_url="postgresql+asyncpg://127.0.0.1/test", agent_paper_account_id=account
    )
    entered, finish = asyncio.Event(), asyncio.Event()
    steps = []

    async def checkpoint(name):
        steps.append(name)
        if phase == name:
            entered.set()
            await finish.wait()

    class Commit:
        async def __aenter__(self):
            return await tx.__aenter__()

        async def __aexit__(self, *args):
            assert args[0] is None
            await checkpoint("commit")
            return await tx.__aexit__(*args)

    @asynccontextmanager
    async def factory():
        nonlocal tx
        async with AsyncSession() as session:
            tx = session.begin()
            session.begin = Commit
            yield session

    tx = None

    async def prepare(*_):
        await checkpoint("prepare")
        return {"status": "refreshed"}

    async def scan():
        async with _monitor_transaction(factory, scan=True) as db:
            locked_scan(db, settings, NOW)
            await checkpoint("scan")
            return {"status": "scanned"}

    async def after(*_):
        await checkpoint("after")

    monitor = PriceMonitorCoordinator(
        scan,
        prepare=prepare,
        after_scan=after,
        scan_turn=lambda: account_transaction_turn(settings),
    )
    async with asyncio.timeout(3):
        monitor.kick(NOW)
        await entered.wait()
        await monitor.withdraw_for_loss(account)
        assert monitor.busy and not monitor._task.cancelling()
        finish.set()
        await monitor.close()
        assert steps == ["prepare", "scan", "commit", "after"]
        assert monitor.last_diagnostic is None


@pytest.mark.asyncio
@pytest.mark.parametrize("late", ["revoke", "withdrawal", "seal"])
async def test_loss_has_one_deadline_including_revocation_and_readback(monkeypatch, late):
    shutdown = asyncio.Event()
    owner = Mock(healthy=False, last_report=time.monotonic(), progress=asyncio.Event())
    monitor = Mock(withdraw_for_loss=AsyncMock())
    intake = Mock()
    seal = AsyncMock()
    timeout = asyncio.timeout
    calls = []

    def budget(seconds):
        calls.append(seconds)
        return timeout(0.05 if seconds == 6 else seconds)

    def revoke():
        if late == "revoke":
            time.sleep(0.06)

    async def withdraw(*_):
        if late == "withdrawal":
            await asyncio.Event().wait()

    async def readback(*_):
        if late == "seal":
            time.sleep(0.06)
        return object()

    monitor.withdraw_for_loss.side_effect = withdraw
    owner.revoke.side_effect = revoke
    seal.side_effect = readback
    monkeypatch.setattr(split_observation.asyncio, "timeout", budget)
    monkeypatch.setattr(split_observation, "seal_loss", seal)
    async with timeout(3):
        with pytest.raises(TimeoutError):
            await split_observation.observe_independently(
                owner, intake, monitor, Mock(), Mock(), shutdown, "worker"
            )
    assert calls == [6]
    owner.revoke.assert_called_once()
    owner.report.assert_not_called()
    monitor.kick.assert_not_called()
    assert seal.await_count == int(late == "seal")
