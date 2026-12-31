"""Paid native unknown history can be accepted only with the original protected proof."""

from datetime import timedelta
from decimal import Decimal

import httpx
import pytest
from integration.test_sol_native_preparation_pg import (
    test_formal_root_preserves_cycle_owner_and_freezes_native_sol_routes as prepare_formal,
)
from integration.test_sol_native_stage_pg import install_sol_http
from nexus import worker
from nexus.paper import agent_cycle, history_seal
from nexus.paper.manual_cancel import cancel_unused_manual_research
from nexus.paper.manual_request import require_manual_account_available
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import Job, JobLease
from sqlalchemy import func, select, text


async def accounting_facts(session, run_id):
    queries = (
        "SELECT to_jsonb(r)::text FROM agent_research_runs r WHERE id=:id",
        "SELECT to_jsonb(r)::text FROM agent_daily_budget_reservations r WHERE run_id=:id",
    )
    return tuple([await session.scalar(text(query), {"id": run_id}) for query in queries])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "accept,same_day,stage,orphan",
    [
        (False, True, "research", False),
        (True, True, "research", False),
        (True, False, "critique", False),
        (True, True, "synthesis", False),
        (True, True, "critique", True),
    ],
)
async def test_native_formal_unknown_public_acceptance_preserves_paid_hold(
    migrated_database_url, monkeypatch, accept, same_day, stage, orphan, after_failure=None
):
    async def validate(factory, settings, cycle_id):
        async def unknown(payload):
            if payload["stage"] == stage:
                raise httpx.ReadTimeout("synthetic transport unknown")

        calls, clients = install_sol_http(monkeypatch, None, on_request=unknown)
        async with factory() as session:
            cycle = await session.get(AgentPaperCycleRecord, cycle_id)
            job = await session.scalar(select(Job).order_by(Job.id).limit(1))
        if orphan:
            from uuid import UUID

            from integration.test_formal_research_orphan_pg import VanishedWorker
            from nexus.agents.research_stages import executor

            ordinary_finalize = executor.execute_and_finalize_job

            async def vanish_before_terminal(session, **kwargs):
                rows = await executor.stage_evidence(session, UUID(job.payload["run_id"]))
                if rows:
                    assert len(rows) == 2 and all(row["confirmed"] for row in rows)
                    raise VanishedWorker
                return await ordinary_finalize(session, **kwargs)

            # HTTP cleanup has finished. Lose the host before its terminal transaction.
            with monkeypatch.context() as lost:
                lost.setattr(executor, "execute_and_finalize_job", vanish_before_terminal)
                with pytest.raises(VanishedWorker):
                    await worker.run_agent_worker_once(
                        settings, job_ids=(job.id,), formal_stage_capacity=True
                    )
            async with factory.begin() as session:
                lease = await session.scalar(select(JobLease).where(JobLease.job_id == job.id))
                fresh = await session.scalar(select(func.clock_timestamp()))
                assert fresh < lease.expires_at
                live = await agent_cycle.resume_schwab_agent_paper_cycle(
                    session,
                    cycle_id=cycle_id,
                    idempotency_key="native-live-lease",
                    now=fresh,
                    formal_stage_capacity=True,
                    daily_limit_usd=Decimal("10"),
                )
                assert live.status == "researching"
                assert (await session.get(Job, job.id)).status == "running"
                assert (
                    await session.scalar(text("SELECT count(*) FROM research_stage_terminal")) == 0
                )
                expiry = lease.expires_at
        else:
            assert await worker.run_agent_worker_once(
                settings, job_ids=(job.id,), formal_stage_capacity=True
            )
        async with factory.begin() as session:
            now = (
                expiry + timedelta(seconds=1)
                if orphan
                else await session.scalar(select(func.clock_timestamp()))
            )
            result = await agent_cycle.resume_schwab_agent_paper_cycle(
                session,
                cycle_id=cycle_id,
                idempotency_key="native-failure-close",
                now=now,
                formal_stage_capacity=True,
                daily_limit_usd=Decimal("10"),
            )
            assert result.status in {"unavailable", "failed"}
            assert (
                await cancel_unused_manual_research(
                    session,
                    cycle=await session.get(AgentPaperCycleRecord, cycle_id),
                    events=await agent_cycle._events(session, cycle_id),
                    now=now,
                )
                == 0
            )
            assert (
                await session.scalar(
                    select(func.count()).select_from(Job).where(Job.status == "skipped")
                )
                == 2
            )
        async with factory() as session:
            run = await session.scalar(
                select(AgentResearchRunRecord).where(AgentResearchRunRecord.status == "failed")
            )
            assert run.settled_cost_usd is None and run.reserved_cost_usd > 0
            hold = await session.scalar(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id == run.id
                )
            )
            assert hold.state == "reserved" and hold.reserved_usd == run.reserved_cost_usd
            seal_now = now + (timedelta(minutes=10) if same_day else timedelta(days=8))

            before = await accounting_facts(session, run.id)
            with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                await require_manual_account_available(
                    session, account_id=cycle.account_id, now=seal_now
                )
        if after_failure is not None:
            await after_failure(factory, settings, cycle, run, calls)
            return
        # Only process discovery is isolated; all DB proof, consent, audit, and
        # admission checks use the ordinary public service on synthetic facts.
        monkeypatch.setattr(history_seal, "require_research_processes_quiescent", lambda: None)
        async with factory.begin() as session:
            if not accept:
                with pytest.raises(ValueError, match="MANUAL_REQUEST_INVALID"):
                    await history_seal.seal_failed_research(
                        session,
                        account_id=cycle.account_id,
                        cycle_id=cycle_id,
                        run_ids=(run.id,),
                        now=seal_now,
                        accept_unknown_usage=False,
                        same_day=same_day,
                        expired_attempt=orphan,
                    )
            else:
                receipt = await history_seal.seal_failed_research(
                    session,
                    account_id=cycle.account_id,
                    cycle_id=cycle_id,
                    run_ids=(run.id,),
                    now=seal_now,
                    accept_unknown_usage=True,
                    same_day=same_day,
                    expired_attempt=orphan,
                )
                assert receipt.sealed_research == 1 and not receipt.replayed
        async with factory.begin() as session:
            assert await accounting_facts(session, run.id) == before
            if accept:
                assert (
                    await history_seal.seal_failed_research(
                        session,
                        account_id=cycle.account_id,
                        cycle_id=cycle_id,
                        run_ids=(run.id,),
                        now=seal_now,
                        accept_unknown_usage=True,
                        same_day=same_day,
                        expired_attempt=orphan,
                    )
                ).replayed
                await require_manual_account_available(
                    session, account_id=cycle.account_id, now=seal_now
                )
            else:
                with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                    await require_manual_account_available(
                        session, account_id=cycle.account_id, now=seal_now
                    )
        if accept and same_day and stage == "research" and not orphan:
            from nexus.agents.paper_context import verified_paper_context_scope
            from nexus.agents.research_stages import proof
            from nexus.paper.manual_request import account_history_evidence_scope

            async with factory.begin() as db:
                await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                with (
                    account_history_evidence_scope(db),
                    history_seal.terminal_proof_read_scope(db),
                    monkeypatch.context() as patch,
                ):
                    async with verified_paper_context_scope(db, reuse_daily_sec_parses=True):
                        original = proof.read_terminal_proof
                        valid = True

                        async def inspect(session, **kwargs):
                            assert kwargs["expected_owner"] == (cycle_id, "formal")
                            assert kwargs["expected_job_id"] is not None
                            if not valid:
                                kwargs["expected_job_id"] = cycle_id
                            return await original(session, **kwargs)

                        patch.setattr(proof, "read_terminal_proof", inspect)
                        args = dict(
                            account_id=cycle.account_id,
                            cycle_id=cycle_id,
                            run_id=run.id,
                            now=seal_now,
                        )
                        assert await history_seal.read_verified_terminal_seal(db, **args)
                        valid = False
                        with pytest.raises(ValueError):
                            await history_seal.read_verified_terminal_seal(db, **args)
                        assert await accounting_facts(db, run.id) == before
        stages = ["research", "critique", "synthesis"]
        assert calls == stages[: stages.index(stage) + 1] and all(c.is_closed for c in clients)

    await prepare_formal(migrated_database_url, monkeypatch, after_prepared=validate)


@pytest.mark.asyncio
async def test_stopped_scheduled_zero_authorizations_need_verified_history_to_resume(
    migrated_database_url, monkeypatch
):
    import asyncio

    from nexus.agents.research_dispatch import ResearchDispatch
    from nexus.agents.research_stages.proof import read_terminal_proof
    from nexus.agents.research_stages.protocol import (
        ProtocolRejected,
        StagedProtocol,
        stage_evidence,
    )
    from nexus.monitoring.reconciliation import _native_finished, reconcile_account_results
    from nexus.ops.agent_paper_loop import _read_portfolio_security_job
    from nexus.ops.manual_paper_host import dispatch_research_members
    from nexus.paper.manual_request import inspect_recovery_terminal_holds
    from nexus.persistence.models.monitoring import MonitorCoverageReceipt

    blocked = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"

    async def validate(factory, settings, cycle_id):
        async with factory() as db:
            cycle = await db.get(AgentPaperCycleRecord, cycle_id)
            _, manifest, by_count = await _read_portfolio_security_job(db, cycle)
        runs = tuple(m.run_id for m in manifest.members)
        assert by_count and len(runs) == 3

        # All three workers have installed their stages. Only one reaches the mock transport.
        wave = asyncio.Barrier(3)
        authorize = StagedProtocol.authorize

        async def first_only(protocol, claim, **kwargs):
            if claim.job_id == manifest.members[0].job_id:
                return await authorize(protocol, claim, **kwargs)
            await asyncio.wait_for(wave.wait(), timeout=10)
            raise ProtocolRejected("STAGED_SCOPE_STOPPED")

        async def unknown(payload):
            await asyncio.wait_for(wave.wait(), timeout=10)
            raise httpx.ReadTimeout("synthetic transport unknown")

        calls, clients = install_sol_http(monkeypatch, None, on_request=unknown)
        state = ResearchDispatch(
            cycle_id, manifest, by_manifest=True, formal=True, formal_by_count=by_count
        )
        with monkeypatch.context() as patch:
            patch.setattr(StagedProtocol, "authorize", first_only)
            await dispatch_research_members(settings, state)
        assert state.stopped and not state.active
        assert calls == ["research"] and all(client.is_closed for client in clients)

        async with factory.begin() as db:
            now = await db.scalar(select(func.clock_timestamp()))
            result = await agent_cycle.resume_schwab_agent_paper_cycle(
                db,
                cycle_id=cycle_id,
                idempotency_key="scheduled-failure-close",
                now=now,
                formal_stage_capacity=True,
                daily_limit_usd=settings.agent_daily_budget_usd,
            )
            assert result.status == "unavailable"
            assert result.result_code == "RESEARCH_OUTPUT_NOT_ACTIONABLE"

        async with factory() as db:
            from pathlib import Path
            from unittest.mock import AsyncMock

            from nexus.ops import agent_paper_loop as loop

            _, stopped, _ = await _read_portfolio_security_job(db, cycle)
            assert all(m.status == "failed" and not m.usage_known for m in stopped.members)
            with monkeypatch.context() as patch:
                patch.setattr(loop, "resume_once", AsyncMock(return_value=result))
                patch.setattr(
                    loop, "resolve_formal_host_cycle_profile", AsyncMock(return_value=True)
                )
                assert (
                    await loop.execute_agent_paper_loop_action(
                        settings.model_copy(update={"formal_budget_protection_enabled": False}),
                        account_id=cycle.account_id,
                        repo_root=Path.cwd(),
                        action=loop.AgentPaperLoopAction.RESUME,
                        snapshot=loop.AgentPaperLoopSnapshot(
                            now=now, cycle_id=cycle.id, research_manifest=stopped
                        ),
                    )
                    == loop.AgentPaperLoopAction.HOLD_MANUAL_UNKNOWN
                )
            failed = await db.scalars(
                text("""
                SELECT m.run_id FROM research_stage_member m
                JOIN jobs j ON j.id=m.job_id
                JOIN agent_research_runs r ON r.id=m.run_id
                JOIN research_stage_terminal t ON t.run_id=m.run_id
                JOIN agent_daily_budget_reservations b ON b.run_id=m.run_id
                WHERE m.scope_id=:cycle AND j.status='failed' AND r.status='failed'
                  AND NOT t.known AND r.settled_cost_usd IS NULL
                  AND b.state='reserved' AND b.settled_usd IS NULL
                  AND b.reserved_usd=r.reserved_cost_usd AND b.reserved_usd>0
            """),
                {"cycle": cycle_id},
            )
            assert set(failed) == set(runs)
            evidence = [await stage_evidence(db, run) for run in runs]
            from nexus.paper.manual_unknown_hold import closed_manual_proof
            from nexus.paper.target_service import lock_portfolio_account

            await lock_portfolio_account(db, cycle.account_id)
            digest = await closed_manual_proof(
                db,
                account_id=cycle.account_id,
                request_id=cycle.id,
                now=await db.scalar(select(func.clock_timestamp())),
            )
            assert len(digest) == 64
            with pytest.raises(ValueError):
                await closed_manual_proof(db, account_id=runs[0], request_id=cycle.id, now=now)
            assert [len(rows) for rows in evidence] == [1, 0, 0]
            assert evidence[0][0]["confirmed"] is True
            before = [await accounting_facts(db, run) for run in runs]
            expiry = await db.scalar(select(func.max(JobLease.expires_at)))
            assert now < expiry
            with pytest.raises(ValueError, match=blocked):
                await inspect_recovery_terminal_holds(
                    db,
                    account_id=cycle.account_id,
                    now=now,
                    read_only=False,
                    _monitor_stopped_manual_execution=True,
                )
            checked = expiry + timedelta(seconds=1)

        for snapshot in (True, False):
            async with factory.begin() as db:
                if snapshot:
                    await db.execute(
                        text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                    )
                args = dict(
                    account_id=cycle.account_id,
                    now=checked,
                    read_only=snapshot,
                    _snapshot_observation=snapshot,
                    _batch_research_history=True,
                )
                with pytest.raises(ValueError, match=blocked):
                    await inspect_recovery_terminal_holds(db, **args)
                holds = await inspect_recovery_terminal_holds(
                    db,
                    **args,
                    _monitor_stopped_manual_execution=True,
                )
                assert len(holds) == 3 and set(holds) == set(runs)

        # A late stage row conflicts with the empty chain even if the host has stopped.
        async with factory() as db:
            async with db.begin_nested() as point:
                await db.execute(
                    text("ALTER TABLE research_stage_authorization DISABLE TRIGGER USER")
                )
                await db.execute(
                    text("""INSERT INTO research_stage_authorization
                    (run_id,stage,job_id,attempt_no,worker_id,lease_token,fence_token,reserved_id,
                     wire_hash,schema_hash,prior_hash,authorized_at)
                    SELECT r.id,1,j.id,a.attempt_no,a.worker_id,a.lease_token,a.fence_token,b.id,
                      repeat('0',64),r.schema_hash,NULL,j.started_at
                    FROM agent_research_runs r JOIN jobs j ON j.payload->>'run_id'=r.id::text
                    JOIN job_attempts a ON a.job_id=j.id
                    JOIN agent_daily_budget_reservations b ON b.run_id=r.id WHERE r.id=:run"""),
                    {"run": runs[1]},
                )
                with pytest.raises(ValueError, match=blocked):
                    await inspect_recovery_terminal_holds(
                        db,
                        account_id=cycle.account_id,
                        now=checked,
                        read_only=True,
                        _monitor_stopped_manual_execution=True,
                    )
                await point.rollback()

        monkeypatch.setattr(history_seal, "require_research_processes_quiescent", lambda: None)
        async with factory() as db:
            with pytest.raises(ValueError, match=blocked):
                await require_manual_account_available(db, account_id=cycle.account_id, now=checked)
            target = await db.get(AgentResearchRunRecord, runs[1])
            assert not await _native_finished(
                db, target, checked, coverage_account_id=cycle.account_id
            )
            for close_empty in (False, True):
                with pytest.raises(ProtocolRejected, match="STAGED_TERMINAL_PROOF_INVALID"):
                    await read_terminal_proof(
                        db, run_id=runs[1], now=checked, close_empty_unknown=close_empty
                    )
            with pytest.raises(ValueError, match=blocked):
                await history_seal.seal_failed_research(
                    db,
                    account_id=cycle.account_id,
                    cycle_id=cycle_id,
                    run_ids=(runs[1],),
                    now=checked,
                    same_day=cycle.decision_time.date() == checked.date(),
                    accept_unknown_usage=True,
                )
            assert [await accounting_facts(db, run) for run in runs] == before

        # Move only the disposable fixture clock beyond the original leases.
        async with factory.begin() as db:
            await db.execute(text("CREATE SCHEMA fixture_clock"))
            wall = await db.scalar(text("SELECT pg_catalog.clock_timestamp()"))
            delta = int((wall - checked).total_seconds()) - 5
            await db.execute(
                text(
                    "CREATE OR REPLACE FUNCTION fixture_clock.clock_timestamp() RETURNS "
                    "timestamptz "
                    "LANGUAGE sql VOLATILE AS $$ SELECT pg_catalog.clock_timestamp() "
                    f"- interval '{delta} seconds' $$"
                )
            )
        for index, run in enumerate(reversed(runs)):
            async with factory.begin() as db:
                await db.execute(text("SET LOCAL search_path TO fixture_clock,public,pg_catalog"))
                now = checked
                args = dict(
                    account_id=cycle.account_id,
                    cycle_id=cycle_id,
                    run_ids=(run,),
                    now=now,
                    same_day=cycle.decision_time.date() == now.date(),
                    verified_terminal_history=True,
                )
                with pytest.raises(ValueError, match="MANUAL_REQUEST_INVALID"):
                    await history_seal.seal_failed_research(db, accept_unknown_usage=False, **args)
                receipt = await history_seal.seal_failed_research(
                    db, accept_unknown_usage=True, **args
                )
                assert not receipt.replayed and receipt.sealed_research == 1
            async with factory() as db:
                existing = await history_seal.read_verified_terminal_seal(
                    db, account_id=cycle.account_id, cycle_id=cycle_id, run_id=run, now=now
                )
                assert existing and existing.replayed
                assert [await accounting_facts(db, r) for r in runs] == before
                if index < 2:
                    with pytest.raises(ValueError, match=blocked):
                        await require_manual_account_available(
                            db, account_id=cycle.account_id, now=now
                        )
                else:
                    from unittest.mock import AsyncMock

                    from nexus.agents.research_stages import proof

                    with monkeypatch.context() as scoped:
                        sealed = AsyncMock(wraps=history_seal.legacy_research_sealed)
                        empty = AsyncMock(wraps=proof._read_empty_formal_hold)
                        scoped.setattr(history_seal, "legacy_research_sealed", sealed)
                        scoped.setattr(proof, "_read_empty_formal_hold", empty)
                        await require_manual_account_available(
                            db, account_id=cycle.account_id, now=now
                        )
                        for member in runs:
                            assert (
                                sum(c.kwargs["run_id"] == member for c in sealed.await_args_list)
                                == 1
                            )
                        for member in runs[1:]:
                            assert (
                                sum(c.kwargs["run_id"] == member for c in empty.await_args_list)
                                == 2
                            )
                        # A previous seal check never substitutes for a new owner proof.
                        original = proof.owner
                        rejected = []

                        async def wrong_owner(session, run, job):
                            if run.id == runs[1]:
                                rejected.append(run.id)
                                return cycle.id, "comparison"
                            return await original(session, run, job)

                        scoped.setattr(proof, "owner", wrong_owner)
                        with pytest.raises(ValueError, match=blocked):
                            await require_manual_account_available(
                                db, account_id=cycle.account_id, now=now
                            )
                        assert rejected == [runs[1]]
        async with factory() as db:
            # Acceptance permits only the original run's unknown coverage. It
            # must never qualify as a normal completed job or consume an event.
            target = await db.get(AgentResearchRunRecord, runs[1])
            assert not await _native_finished(db, target, checked)
            assert not await _native_finished(db, target, checked, coverage_account_id=runs[0])
            scope = dict(
                account_id=cycle.account_id, instrument_ids=(target.instrument_id,), now=checked
            )
            result = await reconcile_account_results(db, **scope)
            assert result["recorded"] == result["unknown"] > 0
            rows = tuple(
                await db.scalars(
                    select(MonitorCoverageReceipt).where(MonitorCoverageReceipt.run_id == target.id)
                )
            )
            assert len(rows) == result["recorded"]
            assert all(
                row.status == "unknown"
                and row.reason == "MONITOR_UNKNOWN_USAGE"
                and row.active_plan_id is None
                and row.output_id is None
                for row in rows
            )
            assert (await reconcile_account_results(db, **scope))["recorded"] == 0
            assert [await accounting_facts(db, r) for r in runs] == before
            with pytest.raises(ProtocolRejected):
                await read_terminal_proof(db, run_id=target.id, now=checked)
        assert calls == ["research"]

    await prepare_formal(
        migrated_database_url,
        monkeypatch,
        after_prepared=validate,
        monitoring=True,
        natural_time=True,
        scheduled_trigger=True,
    )


@pytest.mark.asyncio
async def test_verified_terminal_seal_preserves_old_day_and_admits_new_single_sol(
    migrated_database_url, monkeypatch, tmp_path
):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from uuid import uuid4

    from integration import test_research_request_pg as research_fixture
    from integration import test_sol_native_preparation_pg as native_fixture
    from integration.test_single_sol_request_pg import single_scope
    from nexus.ops import manual_paper
    from nexus.ops.manual_paper_host import dispatch_pure_research_request
    from nexus.paper import manual_preparation_close
    from nexus.paper.manual_request import read_manual_request
    from nexus.persistence.models.manual_paper import ManualPaperRequest
    from sqlalchemy.ext.asyncio import AsyncSession

    real_scalar = AsyncSession.scalar

    async def accept_and_dispatch(factory, old_settings, cycle, old_run, old_calls):
        async with factory() as session:
            before = await accounting_facts(session, old_run.id)
            old_job = await session.scalar(
                select(Job).where(Job.payload["run_id"].astext == str(old_run.id))
            )
        assert len(old_calls) == 3

        async def same_account(_url):
            return SimpleNamespace(account_id=cycle.account_id)

        async def new_members(*args, symbols, **kwargs):
            assert symbols == ("AAPL", "NVDA", "AVGO")
            return await research_fixture.prepare_scope(
                *args, **kwargs, symbols=("TXN", "MSFT", "ORCL")
            )

        monkeypatch.setattr(AsyncSession, "scalar", real_scalar)
        monkeypatch.setattr(research_fixture, "seed_paper_batch", same_account)
        monkeypatch.setattr(native_fixture, "prepare_scope", new_members)
        ready, settings, store, ids, calendar, now = await single_scope(
            migrated_database_url, tmp_path, monkeypatch
        )
        assert now.date() > cycle.decision_time.date()
        monkeypatch.setattr(worker, "_ONCE_WORKER_ID", f"agent-once-{uuid4()}")
        calls, _ = install_sol_http(monkeypatch, store)
        try:

            async def cli(*args):
                return await manual_paper.run(
                    settings, manual_paper.parser().parse_args(list(args))
                )

            offer = await cli(
                "inspect-single-sol-intent",
                "--instrument-id",
                str(ids[0]),
                "--admission-policy",
                "shared-budget",
            )
            args = (
                "start-single-sol",
                "--instrument-id",
                str(ids[0]),
                "--idempotency-key",
                "after-verified-seal-one",
                "--expected-intent-hash",
                offer.intent_hash,
                "--admission-policy",
                "shared-budget",
            )
            with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                await cli(*args)

            # These OS checks cannot use the real resident producer or its
            # deployment path. All SQL, CLI, and budget gates still run.
            monkeypatch.setattr(manual_paper, "_require_maintenance_code", lambda *_: None)
            monkeypatch.setattr(
                manual_paper, "preparation_service_control_lock", lambda *_: nullcontext()
            )
            monkeypatch.setattr(
                manual_preparation_close,
                "require_preparation_producers_stopped",
                lambda *_, **__: None,
            )
            process_checks = []

            def isolated_process_check(runtime):
                assert runtime is settings
                process_checks.append(True)

            monkeypatch.setattr(
                history_seal, "require_research_intake_processes_quiescent", isolated_process_check
            )
            seal = (
                "seal-failed-research",
                "--cycle-id",
                str(cycle.id),
                "--run-id",
                str(old_run.id),
                "--accept-unknown-usage",
                "--verified-terminal-history",
            )
            async with factory.begin() as holder:
                await holder.execute(
                    text("SELECT id FROM research_stage_scope WHERE id=:id FOR UPDATE"),
                    {"id": cycle.id},
                )
                with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                    await cli(*seal)
            wrong_run = tuple(str(uuid4()) if arg == str(old_run.id) else arg for arg in seal)
            with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                await cli(*wrong_run)
            assert process_checks == []

            def changed_after_proof(runtime):
                isolated_process_check(runtime)
                if len(process_checks) == 2:
                    raise history_seal.ResearchProcessDiagnosticError("HOST_CHANGED_DURING_CHECK")

            with monkeypatch.context() as changed:
                changed.setattr(
                    history_seal, "require_research_intake_processes_quiescent", changed_after_proof
                )
                with pytest.raises(history_seal.ResearchProcessDiagnosticError):
                    await cli(*seal)
            process_checks.clear()
            result = await cli(*seal)
            assert result.sealed_research == 1 and not result.replayed
            assert (await cli(*seal)).replayed
            assert process_checks == [True, True]
            request = await cli(*args)
            assert request.status == "queued"
            assert await dispatch_pure_research_request(
                settings, request_id=request.request_id, calendar_authority_id=calendar
            )
            async with ready.begin() as session:
                row = await session.get(ManualPaperRequest, request.request_id)
                done = await read_manual_request(session, row)
                assert done.status == "completed" and len(done.research.members) == 1
                member = done.research.members[0]
                assert member.run_id != old_run.id and member.usage_known
                new_hold = await session.scalar(
                    select(AgentDailyBudgetReservationRecord).where(
                        AgentDailyBudgetReservationRecord.run_id == member.run_id
                    )
                )
                assert new_hold.business_date == now.date() and new_hold.state == "settled"
                assert new_hold.reserved_usd == Decimal("2.12192")
                assert await accounting_facts(session, old_run.id) == before
            assert not await worker.run_agent_worker_once(
                settings, job_ids=(old_job.id,), formal_stage_capacity=True
            )
            next_offer = await cli(
                "inspect-single-sol-intent",
                "--instrument-id",
                str(ids[0]),
                "--admission-policy",
                "shared-budget",
            )
            following = await cli(
                "start-single-sol",
                "--instrument-id",
                str(ids[0]),
                "--idempotency-key",
                "after-verified-seal-two",
                "--expected-intent-hash",
                next_offer.intent_hash,
                "--admission-policy",
                "shared-budget",
            )
            assert following.status == "queued" and following.request_id != request.request_id
            assert calls == ["research", "critique", "synthesis"]
        finally:
            await ready.kw["bind"].dispose()

    await test_native_formal_unknown_public_acceptance_preserves_paid_hold(
        migrated_database_url, monkeypatch, False, False, "synthesis", False, accept_and_dispatch
    )
