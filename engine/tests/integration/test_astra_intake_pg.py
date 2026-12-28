"""Run the scheduler against real monitor/claim/send locks, with no external traffic."""

import asyncio
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents import astra_sdk_runtime as runtime
from nexus.ops import agent_paper_loop as loop
from nexus.ops import astra_intake, astra_subscription
from nexus.ops.astra_intake import NO_RELOAD, SUBSCRIPTION, Intake
from nexus.paper import host_probe_state as gate
from nexus.persistence.session import session_factory
from nexus.settings import AgentRuntimeMode, EngineSettings
from nexus.workbench.read_service import WorkbenchReadService
from sqlalchemy import func, select

Action = loop.AgentPaperLoopAction


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [NO_RELOAD, SUBSCRIPTION, "renew"])
async def test_managed_preclaim_denial_keeps_observation_host(
    migrated_database_url, tmp_path, monkeypatch, failure
):
    account, attempt = uuid4(), uuid4()
    settings = EngineSettings(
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
    bare = f"agent-paper-loop-{attempt}"
    worker, version = loop.agent_paper_host_identity(settings, worker_id=bare, account_id=account)
    factory = session_factory(settings)
    probe = AsyncMock(side_effect=ValueError(failure))
    monkeypatch.setattr(loop, "refresh_subscription", probe)
    forbidden = AsyncMock(side_effect=AssertionError("unexpected research"))
    monkeypatch.setattr(loop, "run_cycle_job_once", forbidden)
    monkeypatch.setattr(loop, "trigger_once", forbidden)
    try:
        async with factory.begin() as db:
            started = await db.scalar(select(func.clock_timestamp()))
            source = gate.ResearchOnlyState(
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
                recorded_at=started.isoformat(),
                clean_stop="a" * 64,
                source_hold="b" * 64,
                sealed_history="c" * 64,
                notifications_allowed=False,
            )
            gate._append_bark_hold(db, account, attempt, source.sealed_history)
            await gate._store_state(db, account, source, gate.RESEARCH_SCHEMA, same=False)

        intake = Intake(account, worker, started, version, settings)
        if failure == "renew":
            await loop.heartbeat_agent_paper_loop(
                settings,
                worker_id=bare,
                started_at=started,
                account_id=account,
                seen_at=datetime.now(UTC),
            )
            await intake.change(reason=NO_RELOAD, new_slot=True)
            held = intake.held
            assert held
            await asyncio.sleep(0.01)
            stamp = datetime.now(UTC)
            fresh = runtime.NoReloadConfirmation(stamp, stamp + timedelta(hours=1), True, "b" * 64)
            monkeypatch.setattr(astra_intake, "local_confirmation", lambda: fresh)
            monkeypatch.setattr(astra_subscription, "_confirmation", lambda: (fresh, (2, 3)))
            monkeypatch.setattr(
                astra_subscription.sdk, "AsyncCodex", lambda *_: pytest.fail("live SDK")
            )
            now = time.time()
            check = AsyncMock(
                return_value=runtime._Allowance(now, now + 120, time.monotonic() + 120)
            )
            monkeypatch.setattr(astra_subscription, "_inspect", check)
            assert not intake.new_observation(loop.floor_decision_slot(started))
            assert intake.new_observation(loop.floor_decision_slot(stamp) + timedelta(minutes=5))
            await intake.recheck()
            assert intake.verified == fresh and not intake.new_observation(
                stamp + timedelta(hours=1)
            )
            check.assert_awaited_once()
            assert runtime._ALLOWANCE.get() is None
            await intake.change(reason=None)
            assert intake.held is None
            async with factory.begin() as db:
                assert await gate.require_host_admitting(db, account) == source
            forbidden.assert_not_called()
            return

        snapshot = loop.AgentPaperLoopSnapshot(
            now=started,
            cycle_id=uuid4(),
            cycle_status="researching",
            research_job_id=uuid4(),
            research_job_status="queued",
            calendar_authority_id=uuid4(),
        )
        inspect = AsyncMock(return_value=snapshot)

        async def execute(action, case):
            assert action == Action.RUN_RESEARCH_JOB
            return await loop.execute_agent_paper_loop_action(
                settings,
                account_id=account,
                repo_root=tmp_path,
                action=action,
                snapshot=case,
                managed_attempt=attempt,
                isolate_admission=True,
            )

        observations = []

        async def heartbeat(now):
            await loop.heartbeat_agent_paper_loop(
                settings,
                worker_id=bare,
                started_at=started,
                account_id=account,
                seen_at=now,
                expected_hold=intake.held,
            )

        def monitor(now):
            if intake.held:
                observations.append(now)

        async def sleep(_):
            await asyncio.sleep(0.002)

        result = await loop.run_foreground_loop(
            intake=intake,
            inspect=inspect,
            execute=execute,
            heartbeat=heartbeat,
            sleep=sleep,
            kick_monitor=monitor,
            shutdown_requested=lambda: len(observations) >= 4,
            clock=lambda: datetime.now(UTC),
        )
        assert result == Action.STOP_REQUESTED
        assert len(set(observations)) >= 4
        probe.assert_awaited_once()
        inspect.assert_awaited_once()
        forbidden.assert_not_awaited()
        held = intake.held
        assert held and held.reason == failure and held.prior == source and not held.next_slot_only
        status = await loop.read_agent_paper_service_heartbeat(
            migrated_database_url, account_id=account
        )
        assert (
            status["status"] == "fresh"
            and not status["dispatch_ready"]
            and status["intake_hold_current"]
        )
        assert status["dispatch_reason"] == failure
        async with factory.begin() as db:
            assert await gate.latest_probe_state(db, account) == held
            assert await gate.require_observation_host(db, account) == held
            workbench, _ = await WorkbenchReadService(
                db, started, expected_release_revision="a" * 40
            )._loop_status(account)
            assert (workbench.status, workbench.reason_code) == ("degraded", failure)
            with pytest.raises(ValueError, match=gate.PAUSED):
                await gate.require_host_admitting(db, account)
            for native in (False, True):
                with pytest.raises(gate.HostSendBlocked):
                    await gate.require_host_send(db, account, native_research=native)
            with pytest.raises(gate.HostSendBlocked):
                await gate.require_bark_sec_host_send(
                    db, account, research_operation_id=str(attempt)
                )
            await gate.require_bark_sec_host_send(db, account)
            with pytest.raises(ValueError, match=gate.INVALID):
                await gate.publish_probe_state(
                    db,
                    account_id=account,
                    worker=worker,
                    started=started,
                    version=version,
                    deadline=None,
                )
        assert not intake.new_observation(started + timedelta(days=2))
        with pytest.raises(ValueError, match=gate.INVALID):
            await intake.change(reason=None)
    finally:
        await factory.kw["bind"].dispose()
