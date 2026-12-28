"""Real spawned research worker / PostgreSQL. No model, brokerage or push transport."""

from __future__ import annotations

import asyncio
import json
import os
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
from nexus.monitoring.host import PriceMonitorCoordinator
from nexus.ops import agent_paper_loop as loop
from nexus.ops.astra_intake import Intake
from nexus.ops.split_observation import observe_independently
from nexus.ops.split_process import FAILED, Spec, Supervisor, activation_owner, require_executor
from nexus.paper import account_transaction_turn as turns
from nexus.paper import host_probe_state as gate
from nexus.persistence.session import session_factory
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment
from sqlalchemy import func, select


@dataclass
class TestBinding:
    root: Path
    attempt_id: str
    parent: int
    case: str
    generation: str = "synthetic"
    loaded_config_hash: str = "a" * 64

    __test__ = False

    @property
    def directory(self):
        return self.root

    @property
    def env_file(self):
        return self.root / "unused"

    @property
    def receipt(self):
        return dict(pid=self.parent, boot="synthetic")

    def verify_research_runtime(self):
        if os.getpid() == self.parent:
            return
        assert activation_owner() == self.parent

        async def controlled_research(**kwargs):
            # Replace model work and external transports, retain the real heartbeat.
            await kwargs["heartbeat"](datetime.now(UTC))
            intake = kwargs["intake"]
            factory = session_factory(intake.settings)
            try:
                async with factory.begin() as db:
                    active = await gate.require_host_admitting(db, intake.account)
                    assert active.split_identity and not active.consecutive
                    require_executor(active.split_identity)
                    with pytest.raises(ValueError):
                        require_executor("f" * 64)
            finally:
                await factory.kw["bind"].dispose()
            kwargs["kick_monitor"](datetime.now(UTC))
            mark = self.root / "entered"
            mark.touch(exist_ok=False)
            if self.case == "clean":
                # The monitor owns a real scan receipt in another process.
                # The long trigger must wait outside a DB transaction while
                # the research heartbeat can still commit on the same account.
                async with asyncio.timeout(6):
                    while turns._remote_disclosure is None:
                        await asyncio.sleep(0.02)

                    async def trigger():
                        async with turns.account_transaction_turn(
                            intake.settings, after_disclosure=True
                        ):
                            (self.root / "proceeded").touch(exist_ok=False)

                    async with asyncio.TaskGroup() as group:
                        queued = group.create_task(trigger())
                        await asyncio.sleep(0)
                        await kwargs["heartbeat"](datetime.now(UTC))
                        assert not queued.done()
                        (self.root / "waiting").touch(exist_ok=False)
            if self.case == "crash":
                raise RuntimeError("injected worker crash")
            if self.case == "blocked":
                # Block only this test's research process, never the observation loop.
                time.sleep(10)
                with pytest.raises(ValueError):
                    activation_owner()
            while not kwargs["shutdown_requested"]():
                await kwargs["wait_sleep"](0.1)
            return loop.AgentPaperLoopAction.STOP_REQUESTED

        loop.run_foreground_loop = controlled_research


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["clean", "crash", "blocked", "disconnect"])
async def test_isolated_worker_loss_and_clean_stop(migrated_database_url, tmp_path, case):
    account, attempt = uuid4(), uuid4()
    # The synthetic child must take the local subscription path even under
    # CI's test environment. Its foreground loop never contacts a provider.
    settings = EngineSettings(
        environment=Environment.DEVELOPMENT,
        openai_api_key=None,
        database_url=migrated_database_url,
        release_revision="a" * 40,
        agent_paper_account_id=account,
        agent_paper_manual_enabled=True,
        agent_paper_cycle_enabled=True,
        agent_paper_formal_model_config_id=uuid4(),
        agent_paper_candidate_batch_id=uuid4(),
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        openai_reasoning_model=loop.SDK_ASTRA_MODEL,
        openai_extraction_model=loop.SDK_ASTRA_MODEL,
        agent_daily_budget_usd=Decimal("43"),
        provider_jobs_enabled=False,
    )
    assert loop.sdk_configured(settings)
    started = datetime.now(UTC)
    spec = Spec(
        TestBinding(tmp_path, str(attempt), os.getpid(), case),
        settings,
        account,
        uuid4(),
        started,
        os.getpid(),
    )
    owner = Supervisor(spec)
    factory = session_factory(settings)
    bare = f"agent-paper-loop-{attempt}"
    worker, version = loop.agent_paper_host_identity(settings, worker_id=bare, account_id=account)
    intake = Intake(account, worker, started, version, settings)
    shutdown = asyncio.Event()
    scanned = []

    async def observe():
        if case == "clean":
            finish_scan = turns.begin_disclosure_scan(settings)
            finish_receipt = turns.begin_disclosure_receipt(settings)
            try:
                async with asyncio.timeout(5):
                    while not (tmp_path / "waiting").exists():
                        await asyncio.sleep(0.02)
                async with factory.begin() as db:
                    assert await gate.require_observation_host(db, account) == state
                finish_receipt()
                await asyncio.sleep(0.1)
                assert not (tmp_path / "proceeded").exists()
            finally:
                finish_receipt()
                finish_scan()
            async with asyncio.timeout(3):
                while not (tmp_path / "proceeded").exists():
                    await asyncio.sleep(0.02)
        async with factory.begin() as db:
            observed = await gate.require_observation_host(db, account)
            assert observed.split_identity == owner.identity
            scanned.append((os.getpid(), observed.reason))
            return {"status": "market_closed"}

    monitor = PriceMonitorCoordinator(observe)
    restricted = PriceMonitorCoordinator(observe)
    task = None

    async def reject_relaunch():
        with patch("nexus.ops.split_process.socket") as sockets:
            with pytest.raises(ValueError, match=FAILED):
                await owner.launch()
            sockets.socketpair.assert_not_called()
        assert owner.proc is launched and owner.pid == launched.pid
        assert owner.link is original_link

    try:
        await owner.launch()
        launched, original_link = owner.proc, owner.link
        assert owner.pid != os.getpid()
        await reject_relaunch()
        await loop.heartbeat_agent_paper_loop(
            settings,
            worker_id=bare,
            account_id=account,
            started_at=started,
            seen_at=datetime.now(UTC),
        )
        async with factory.begin() as db:
            now = await db.scalar(select(func.clock_timestamp()))
            state = gate.ResearchOnlyState(
                worker=worker,
                started=started.isoformat(),
                version=version,
                consecutive=0,
                total=0,
                stage="research_only_startup",
                reason="RESEARCH_ONLY_ACTIVE",
                stage_ms=0,
                elapsed_ms=0,
                operation_id=str(attempt),
                recorded_at=now.isoformat(),
                clean_stop="a" * 64,
                source_hold="b" * 64,
                sealed_history="c" * 64,
                notifications_allowed=False,
                split_identity=owner.identity,
            )
            gate._append_bark_hold(db, account, attempt, state.sealed_history)
            await gate._store_state(db, account, state, gate.RESEARCH_SCHEMA, same=False)
        with pytest.raises(ValueError):
            require_executor(owner.identity)
        owner.start()
        with pytest.raises(ValueError):
            owner.start()
        async with asyncio.timeout(8):
            while not (tmp_path / "entered").exists():
                assert owner.proc.exitcode is None
                await asyncio.sleep(0.05)
        if case == "disconnect":
            owner.link.close()
        if case == "blocked":
            # Keep the original slot unstarted until the worker has stopped responding.
            owner.progress.clear()
        task = asyncio.create_task(
            observe_independently(
                owner,
                intake,
                monitor,
                restricted,
                lambda *_: pytest.fail("unexpected restricted admission"),
                shutdown,
                bare,
            )
        )
        async with asyncio.timeout(18):
            while not scanned or (case != "clean" and not owner.poisoned):
                if task.done():
                    await task
                    pytest.fail("monitor stopped")
                await asyncio.sleep(0.1)
            async with factory.begin() as db:
                if case == "clean":
                    assert await gate.require_host_admitting(db, account) == state
                else:
                    async with asyncio.timeout(4):
                        while json.loads(spec.path.read_text())["state"] != "held":
                            await asyncio.sleep(0.05)
                    current = await gate.require_observation_host(db, account)
                    assert current.reason == FAILED and not current.next_slot_only
                    assert current.prior == state
                    await reject_relaunch()
                    with pytest.raises(ValueError, match=FAILED):
                        owner.start()
                    with pytest.raises(ValueError, match=gate.PAUSED):
                        await gate.require_host_admitting(db, account)
                    with pytest.raises(gate.HostSendHeld):
                        await gate.require_host_send(db, account, native_research=True)
                    if case == "blocked":
                        assert scanned == [(os.getpid(), FAILED)]
            assert len(scanned) == 1 and scanned[0][0] == os.getpid()
            assert not task.done()
    finally:
        shutdown.set()
        try:
            if task is not None:
                await task
        finally:
            await monitor.close()
            await restricted.close()
            if owner.pid:
                stopped = await owner.stop()
            await factory.kw["bind"].dispose()
    await reject_relaunch()
    assert stopped == (case == "clean")
    assert owner.proc.exitcode is not None
    assert json.loads(spec.path.read_text())["state"] == ("stopped" if stopped else "unknown")


@pytest.mark.asyncio
async def test_supervisor_heartbeat_read_stays_in_one_snapshot(temporary_database_url):
    """Commit a valid child pulse between the DB clock read and owner validation."""
    from datetime import timedelta
    from types import SimpleNamespace

    from nexus.ops import split_observation as watch
    from nexus.persistence.models.runtime import ManualHostExit, WorkerHeartbeat
    from sqlalchemy import text, update

    settings = EngineSettings.for_test().model_copy(update={"database_url": temporary_database_url})
    factory = session_factory(settings)
    worker, version, identity = "split-fixture", "test", "a" * 64
    try:
        async with factory.kw["bind"].begin() as connection:
            await connection.run_sync(WorkerHeartbeat.__table__.create)
            await connection.run_sync(ManualHostExit.__table__.create)
        async with factory.begin() as writer:
            initial = await writer.scalar(select(func.clock_timestamp()))
            started = initial - timedelta(minutes=5)
            writer.add(
                WorkerHeartbeat(
                    worker_id=worker,
                    queue="agent_paper",
                    started_at=started,
                    seen_at=initial,
                    migration_head="test",
                    process_version=version,
                )
            )

        observed = []

        async def inspect(db):
            assert await db.scalar(text("SHOW transaction_read_only")) == "on"
            captured = await db.scalar(select(func.clock_timestamp()))
            if not observed:
                # A second transaction commits a real heartbeat after the
                # observation snapshot but before its binding is checked.
                async with factory.begin() as writer:
                    newer = await writer.scalar(
                        update(WorkerHeartbeat)
                        .values(seen_at=func.clock_timestamp())
                        .returning(WorkerHeartbeat.seen_at)
                    )
                assert newer > captured
            await gate._verified_host(db, worker=worker, started=started, version=version)
            observed.append(await db.scalar(select(WorkerHeartbeat.seen_at)))
            return SimpleNamespace(split_identity=identity)

        intake = SimpleNamespace(settings=settings, _current=inspect)
        await watch._current(intake, identity)
        await watch._current(intake, identity)
        assert observed[0] == initial and observed[1] > initial
        # A real future or stale pulse remains unqualified in the next snapshot.
        for skew in (60, -60):
            async with factory.begin() as writer:
                await writer.execute(
                    update(WorkerHeartbeat).values(seen_at=initial + timedelta(seconds=skew))
                )
            with pytest.raises(ValueError, match=gate.INVALID):
                await watch._current(intake, identity)
    finally:
        await factory.kw["bind"].dispose()
