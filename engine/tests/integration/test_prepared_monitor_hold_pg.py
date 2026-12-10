"""Normal native preparation, orphan closure and exact unknown monitor proof."""

from datetime import timedelta

import pytest
from integration.test_sol_native_stage_pg import (
    test_normal_sol_formal_research_reconciles_monitor_plans_once as normal_research,
)
from nexus.audit.service import append_audit_event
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
    from nexus.paper import synthesis_orphan
    from nexus.persistence.models.runtime import JobLease
    from sqlalchemy import text

    original_close = synthesis_orphan.recover_formal_synthesis_orphan
    contention = []
    blocking_factory = session_factory(EngineSettings(database_url=migrated_database_url))

    async def check_original_row_lock(session, *, cycle_id, now):
        found = await synthesis_orphan.read_synthesis_job(session, cycle_id=cycle_id)
        if found is not None and found.status == "running":
            lease = await session.scalar(select(JobLease).where(JobLease.job_id == found.id))
            if lease.expires_at <= now:
                async with blocking_factory.begin() as blocker:
                    await blocker.execute(text("SET LOCAL lock_timeout='1s'"))
                    await blocker.execute(
                        select(Job, JobLease)
                        .join(JobLease, JobLease.job_id == Job.id)
                        .where(Job.id == found.id)
                        .with_for_update()
                    )
                    assert not await original_close(session, cycle_id=cycle_id, now=now)
                    contention.append(True)
        return await original_close(session, cycle_id=cycle_id, now=now)

    monkeypatch.setattr(
        synthesis_orphan, "recover_formal_synthesis_orphan", check_original_row_lock
    )
    try:
        await normal_research(migrated_database_url, monkeypatch, tmp_path, "prepared_orphan")
    finally:
        await blocking_factory.kw["bind"].dispose()
    assert contention == [True]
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
        from types import SimpleNamespace

        from nexus.agents.portfolio_responses import NativePortfolioTransport
        from nexus.jobs.repository import LeaseLostError
        from nexus.persistence.models.runtime import JobAttempt

        async with factory.begin() as session:
            attempt = await session.scalar(select(JobAttempt).where(JobAttempt.job_id == job.id))
            original_claim = SimpleNamespace(
                job_id=job.id,
                attempt_no=attempt.attempt_no,
                worker_id=attempt.worker_id,
                lease_token=attempt.lease_token,
                fence_token=attempt.fence_token,
            )
        transport = NativePortfolioTransport(
            factory, EngineSettings(database_url=migrated_database_url)
        )
        with pytest.raises(LeaseLostError):
            await transport._write_evidence(original_claim, {}, "authorized", {})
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
    finally:
        await factory.kw["bind"].dispose()
