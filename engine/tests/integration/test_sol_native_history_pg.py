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
        stages = ["research", "critique", "synthesis"]
        assert calls == stages[: stages.index(stage) + 1] and all(c.is_closed for c in clients)

    await prepare_formal(migrated_database_url, monkeypatch, after_prepared=validate)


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

        async def new_members(*args, **kwargs):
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
