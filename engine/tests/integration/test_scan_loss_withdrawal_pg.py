"""An ordinary, locked scan can give the loss writer its turn exactly once."""

import asyncio
import time
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from helpers.durable_test_clock import DisposableClock
from integration.test_held_monitor_heartbeat_pg import _host, _snapshot
from nexus.monitoring import reconciliation
from nexus.monitoring.host import PriceMonitorCoordinator
from nexus.monitoring.scan_withdrawal import INVALID, WITHDRAWN
from nexus.ops import research_monitor, split_observation
from nexus.ops.astra_intake import Intake
from nexus.ops.split_process import FAILED
from nexus.paper import candidate_batch
from nexus.paper import host_probe_state as gate
from nexus.paper.account_transaction_turn import account_transaction_turn
from nexus.paper.host_probe_state import AstraIntakeHold, latest_probe_state
from nexus.paper.target_service import try_lock_portfolio_account
from nexus.persistence.models.runtime import OutboxEvent
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import create_async_engine


@pytest.mark.asyncio
@pytest.mark.parametrize("checkpoint", ["sql", "flush", "end_of_body"])
async def test_local_scan_rollback_precedes_durable_loss_and_only_future_bucket_runs(
    migrated_database_url, monkeypatch, checkpoint
):
    # Cross a real scheduling boundary in two in-budget held pulses. Only
    # the disposable test database and observation clock move forwards.
    url = DisposableClock.uncached_url(migrated_database_url)
    clock = DisposableClock(url)
    engine = create_async_engine(url)
    try:
        async with engine.begin() as db:
            at = await db.scalar(select(func.clock_timestamp()))
            start = at.replace(minute=at.minute // 5 * 5, second=0, microsecond=0)
            await clock.set(db, start + timedelta(seconds=288), running=False)
    finally:
        await engine.dispose()
    async with _host(url, mode="active") as (factory, args):
        await _scan_with_loss(factory, args, monkeypatch, checkpoint, clock)


async def _scan_with_loss(factory, args, monkeypatch, checkpoint, clock):
    account, notice = args["account_id"], uuid4()
    settings, initial = args["settings"], args["expected_hold"]
    intake = Intake(account, initial.worker, args["started_at"], initial.version, settings)
    before = await _snapshot(factory, args)
    async with factory.begin() as db:
        now = await db.scalar(select(func.clock_timestamp()))
        await db.execute(text("CREATE TABLE local_scan_trial (step TEXT NOT NULL)"))
        await db.execute(text("INSERT INTO local_scan_trial VALUES ('prior_collection')"))
    bucket = now.replace(minute=now.minute // 5 * 5, second=0, microsecond=0)
    future = bucket + timedelta(minutes=5)
    batch = SimpleNamespace(
        account_id=account, instrument_ids=(uuid4(),), created_at=now - timedelta(minutes=2)
    )
    monkeypatch.setattr(
        candidate_batch, "load_agent_paper_candidate_batch", AsyncMock(return_value=batch)
    )
    first_pulse = asyncio.Event()
    entered = asyncio.Event()
    shutdown = asyncio.Event()
    scans, logs = [], []
    after = AsyncMock()

    def new_notice():
        return OutboxEvent(
            id=notice,
            event_type="test.local_scan",
            schema_version="test",
            aggregate_id=uuid4(),
            payload={},
        )

    async def reconcile(db, **kw):
        if kw["now"] == future or checkpoint == "end_of_body":
            return {"recorded": 0}
        await db.execute(text("INSERT INTO local_scan_trial VALUES ('uncommitted_discovery')"))
        entered.set()
        while not monitor._local_scan.requested:
            await asyncio.sleep(0.01)
        if checkpoint == "flush":
            db.add(new_notice())
            await db.flush()
            raise AssertionError("a new flush must stop before executing")
        if checkpoint == "sql":
            await db.execute(text("INSERT INTO local_scan_trial VALUES ('must_not_execute')"))
        return {"recorded": 0}

    async def discover(db, **kw):
        if kw["now"] == future:
            assert await gate.require_observation_host(db, account) == intake.held
            await db.execute(text("INSERT INTO local_scan_trial VALUES ('future_scan')"))
            return {"status": "scanned"}
        assert checkpoint == "end_of_body"
        # No await after the request: the last checkpoint must prevent commit.
        db.add(new_notice())
        await db.flush()
        assert await db.get(OutboxEvent, notice) is not None
        entered.set()
        while not monitor._local_scan.requested:
            await asyncio.sleep(0.01)
        return {"status": "scanned"}

    monkeypatch.setattr(reconciliation, "reconcile_account_results", reconcile)
    monkeypatch.setattr(research_monitor, "scan_account", discover)

    async def scan():
        scans.append(monitor.scan_bucket)
        return await research_monitor.scan_configured_once(
            settings, calendar_authority_id=uuid4(), scheduled_at=monitor.scan_bucket
        )

    async def check_held_monitor(seen):
        async with factory.begin() as db:
            assert await try_lock_portfolio_account(db, account)
            steps = ["prior_collection"] if seen == now else ["future_scan", "prior_collection"]
            assert (
                await db.scalars(text("SELECT step FROM local_scan_trial ORDER BY step"))
            ).all() == steps
            assert await db.get(OutboxEvent, notice) is None
            durable = await latest_probe_state(db, account)
            assert isinstance(durable, AstraIntakeHold) and durable.reason == FAILED
            assert durable == intake.held and durable.prior == initial
            assert not durable.next_slot_only
            with pytest.raises(ValueError, match=gate.PAUSED):
                await gate.require_host_admitting(db, account)
            for native in (False, True):
                with pytest.raises(gate.HostSendHeld):
                    await gate.require_host_send(db, account, native_research=native)
        # A real held heartbeat must update only the previously published row.
        current = await _snapshot(factory, args)
        assert current.seen_at == seen > before.seen_at
        assert dict(current._mapping) == dict(before._mapping, seen_at=seen)

    origin = time.monotonic()
    observed_at = now

    class Clock:
        @staticmethod
        def now(_):
            return observed_at

        @staticmethod
        def monotonic():
            return origin + (observed_at - now).total_seconds()

    def status(*, bucket, **_):
        if bucket == future:
            shutdown.set()
        else:
            first_pulse.set()

    monkeypatch.setattr(split_observation, "datetime", Clock)
    monkeypatch.setattr(split_observation, "time", Clock)
    owner = Mock(
        healthy=False,
        identity=initial.split_identity,
        last_report=time.monotonic(),
        progress=asyncio.Event(),
        state=Mock(side_effect=status),
    )
    monitor = PriceMonitorCoordinator(
        scan,
        prepare=AsyncMock(return_value={"status": "refreshed"}),
        scan_turn=lambda: account_transaction_turn(settings),
        after_scan=after,
        on_diagnostic=lambda *args: logs.append(args),
    )
    observer = None
    try:
        async with asyncio.timeout(12):
            assert monitor.kick(now)
            await entered.wait()
            async with factory.begin() as db:
                assert not await try_lock_portfolio_account(db, account)
            with pytest.raises(ValueError, match=INVALID):
                await monitor.withdraw_for_loss(uuid4())
            assert not monitor._local_scan.requested
            observer = asyncio.create_task(
                split_observation.observe_independently(
                    owner,
                    intake,
                    monitor,
                    SimpleNamespace(busy=False),
                    Mock(),
                    shutdown,
                    args["worker_id"],
                )
            )
            while not first_pulse.is_set():
                if observer.done():
                    await observer
                    pytest.fail("monitor stopped before the first held pulse")
                await asyncio.sleep(0.01)
            await check_held_monitor(now)
            # Loss check, held dispatch check, then the in-transaction activation fence.
            assert owner.spec.activation.verify_research_runtime.call_count == 3
            assert not monitor.busy and not monitor.pause_confirmed
            assert logs == [(bucket, WITHDRAWN, ())]
            after.assert_not_awaited()
            assert not monitor.kick(now) and scans == [bucket]
            async with factory.begin() as db:
                await clock.set(db, future, running=False)
            observed_at = future
            # The observer's next heartbeat alone must dispatch the future scan.
            assert await observer is False
            await monitor._task
            assert scans == [bucket, future] and monitor.last_diagnostic is None
            after.assert_awaited_once()
            assert after.await_args.args[0] == future
            await check_held_monitor(future)
            assert owner.spec.activation.verify_research_runtime.call_count == 5
            owner.revoke.assert_called_once()
            owner.start.assert_not_called()
            owner.launch.assert_not_called()
    finally:
        shutdown.set()
        try:
            if observer is not None and not observer.done():
                await observer
        finally:
            await monitor.close()
