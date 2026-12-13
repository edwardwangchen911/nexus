"""Normal native preparation, orphan closure and exact unknown monitor proof."""

from datetime import timedelta

import pytest
from integration.test_sol_native_stage_pg import (
    test_normal_sol_formal_research_reconciles_monitor_plans_once as normal_research,
)
from nexus.audit.service import append_audit_event
from nexus.paper.agent_cycle_models import AgentPaperCycleResult
from nexus.paper.synthesis_usage_acceptance import _collect_proof
from nexus.persistence.models.agents import (
    AgentPortfolioSynthesisBudgetReservationRecord,
    AgentPortfolioSynthesisRunRecord,
)
from nexus.persistence.models.runtime import Job
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import func, select


@pytest.mark.asyncio
async def test_prepared_orphan_monitor_proof_does_not_accept_paid_usage(
    migrated_database_url, monkeypatch, tmp_path
):
    await normal_research(migrated_database_url, monkeypatch, tmp_path, "prepared_orphan")
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            run = await session.scalar(select(AgentPortfolioSynthesisRunRecord))
            job = await session.scalar(
                select(Job).where(Job.job_type == "agent.portfolio_synthesis")
            )
            reserve = await session.scalar(select(AgentPortfolioSynthesisBudgetReservationRecord))
            args = dict(cycle_id=run.cycle_id, run_id=run.id, now=now)
            before = (reserve.id, reserve.business_date, reserve.reserved_usd, reserve.state)
            proof = await _collect_proof(
                session,
                **args,
                monitor_exit_at=job.started_at + timedelta(seconds=1),
                monitor_source_started=job.started_at - timedelta(seconds=1),
            )
            assert proof["disposition"] == "monitor_only_without_usage_settlement"
            assert proof["usage"] == "unknown" and proof["budget_preserved"]
            with pytest.raises(ValueError, match="PLATFORM_USAGE_PROOF_REQUIRED"):
                await _collect_proof(session, **args)
            assert (
                reserve.id,
                reserve.business_date,
                reserve.reserved_usd,
                reserve.state,
            ) == before
            assert reserve.state == "reserved" and reserve.settled_usd is None
        from nexus.paper import synthesis_prepared_disposition as disp
        from nexus.paper.manual_request import require_manual_account_available
        from nexus.paper.synthesis_usage_acceptance import require_synthesis_not_accepted
        from sqlalchemy import text

        async with factory.begin() as db:
            account = await _archived_receipt(db, run, job, proof, now)
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION READ ONLY"))
            assert await disp.prepared_synthesis_disposed(db, **args)
            await require_manual_account_available(db, account_id=account, now=now, read_only=True)
            with pytest.raises(ValueError):
                await require_synthesis_not_accepted(db, run.id)
            held = await db.get(AgentPortfolioSynthesisBudgetReservationRecord, reserve.id)
            assert held.state == "reserved" and held.settled_usd is None
        async with factory.begin() as db:
            await disp.require_prepared_dispositions_for_send(db, account, now=now)
        # A committed authorization of another schema cannot disappear behind a filter.
        async with factory.begin() as session:
            await append_audit_event(
                session,
                actor_id=f"sol-portfolio:{job.id}",
                action="portfolio.responses.authorized",
                schema_version="conflicting_future_schema",
                payload={"job_id": str(job.id)},
                occurred_at=now,
            )
        async with factory.begin() as session:
            with pytest.raises(ValueError):
                await _collect_proof(
                    session,
                    **args,
                    monitor_exit_at=job.started_at + timedelta(seconds=1),
                    monitor_source_started=job.started_at - timedelta(seconds=1),
                )
            with pytest.raises(ValueError):
                await disp.require_prepared_dispositions_for_send(session, account, now=now)
            with pytest.raises(ValueError):
                await require_synthesis_not_accepted(session, run.id)
            with pytest.raises(ValueError):
                await require_manual_account_available(
                    session, account_id=account, now=now, read_only=True
                )
    finally:
        await factory.kw["bind"].dispose()


async def _archive_owner(db, account, op, started, seen, *, research):
    from nexus.jobs.models import job_input_hash
    from nexus.paper import host_probe_state as host
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
    from nexus.persistence.models.runtime import IdempotencyRecord, WorkerHeartbeat

    actor = host._actor(account)
    worker = f"agent-paper-loop-{op}:manual:synthetic"
    identity = dict(worker=worker, started=started.isoformat(), version="synthetic")
    common = dict(
        **identity, operation_id=str(op), recorded_at=started.isoformat(), stage_ms=0, elapsed_ms=0
    )
    if research:
        state = host.ResearchOnlyState(
            **common,
            reason="RESEARCH_ONLY_ACTIVE",
            stage="research_only_startup",
            consecutive=0,
            total=0,
            clean_stop="a" * 64,
            source_hold="b" * 64,
            sealed_history="c" * 64,
            notifications_allowed=False,
        )
    else:
        state = host.MonitorOnlyState(
            **common,
            reason=host.MONITOR_REASON,
            stage="monitor_only_startup",
            consecutive=1,
            total=1,
            admitting=False,
        )
        host._append_bark_hold(db, account, op, "c" * 64)
    db.add(
        WorkerHeartbeat(
            queue="agent_paper",
            worker_id=worker,
            process_version="synthetic",
            migration_head=CURRENT_MIGRATION_HEAD,
            started_at=started,
            seen_at=seen,
        )
    )
    db.add(
        IdempotencyRecord(
            actor_id=actor,
            route=host.ROUTE,
            idempotency_key=worker,
            request_hash=job_input_hash(dict(actor=actor, **identity)),
            schema_version=host.RESEARCH_SCHEMA if research else host.MONITOR_SCHEMA,
            response_payload=state.model_dump(mode="json"),
        )
    )
    await db.flush()
    return worker, job_input_hash(
        {"denial": state.model_dump(mode="json"), "last_heartbeat": seen.isoformat()}
    )


async def _archived_receipt(db, run, job, proof, now):
    """Construct a synthetic original receipt independently from the disposition reader."""
    from uuid import uuid4

    from nexus.jobs.models import job_input_hash
    from nexus.paper import host_probe_state as host
    from nexus.paper import synthesis_prepared_disposition as disp
    from nexus.paper import synthesis_usage_acceptance as usage
    from nexus.paper.prepared_synthesis_origin import MonitorSynthesisAncestry
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
    from nexus.persistence.models.paper import AgentPaperCycleRecord
    from nexus.persistence.models.runtime import IdempotencyRecord

    cycle = await db.get(AgentPaperCycleRecord, run.cycle_id)
    account = cycle.account_id
    root_exit = job.started_at + timedelta(seconds=30)
    activated = root_exit + timedelta(seconds=1)
    left = activated + timedelta(seconds=1)
    root, monitor = uuid4(), uuid4()
    worker, origin = await _archive_owner(
        db,
        account,
        root,
        cycle.decision_slot_at - timedelta(seconds=1),
        job.started_at,
        research=True,
    )
    successor, direct = await _archive_owner(
        db, account, monitor, activated, activated, research=False
    )
    claim = IdempotencyRecord(
        actor_id=f"local-agent-paper-schwab:{account}",
        route="agent-paper-schwab-trigger-v2",
        idempotency_key=cycle.decision_slot_at.isoformat(),
        request_hash="d" * 64,
        schema_version="agent_paper_schwab_trigger_v2",
        formal_budget_binding_id=cycle.formal_budget_binding_id,
        response_payload={
            "outcome": "completed",
            "result": AgentPaperCycleResult(
                cycle_id=cycle.id,
                status="researching",
                result_code="RESEARCH_PENDING",
                replayed=False,
            ).model_dump(mode="json"),
        },
        created_at=cycle.decision_slot_at,
    )
    db.add(claim)
    await db.flush()
    once = usage._row_hash(claim)
    hold = usage.MonitorSynthesisHold(
        cycle.id, run.id, job_input_hash({"facts": proof["fact_hash"], "once": once})
    )
    sealed = host.bind_monitor_synthesis_origin(origin, hold)
    activation = await append_audit_event(
        db,
        actor_id=host._actor(account),
        action=host._SYNTHESIS_MONITOR_AUDIT,
        schema_version=host.MONITOR_SCHEMA,
        payload=host._synthesis_monitor_payload(
            hold, origin=sealed, source=root, activation=monitor, seal="c" * 64
        ),
        occurred_at=activated,
    )
    ancestor = MonitorSynthesisAncestry(
        root,
        worker,
        "synthetic",
        root_exit,
        "a" * 64,
        sealed,
        monitor,
        "a" * 64,
        sealed,
        root,
        root_exit_hash="d" * 64,
    )
    source = disp.DispositionSource(
        attempt=monitor,
        worker=successor,
        version="synthetic",
        source_schema=CURRENT_MIGRATION_HEAD,
        exited_at=left,
        clean_stop="b" * 64,
        maintenance_binding="d" * 64,
        ancestry=ancestor,
    )
    digest = job_input_hash(
        {
            "direct_origin": direct,
            "exited_at": left.isoformat(),
            "parent_proof": ancestor.parent_digest,
            "parent_activation_audit": activation.event_hash,
            "root_proof": ancestor.root_digest,
            "first_activation_audit": activation.event_hash,
            "closed_synthesis": hold.payload(),
        }
    )
    await append_audit_event(
        db,
        actor_id=disp.ACTOR,
        action=disp.ACTION,
        schema_version=disp.SCHEMA,
        payload=dict(
            account_id=str(account),
            cycle_id=str(cycle.id),
            run_id=str(run.id),
            source_json=disp._source_json(source),
            fact_hash=proof["fact_hash"],
            source_hash=digest,
            hold_hash=hold.fact_hash,
            once_hash=once,
            disposition="execution_occupancy_only",
            usage="unknown",
            budget_preserved=True,
            old_execution_allowed=False,
            output_accepted=False,
        ),
        occurred_at=now,
    )
    return account
