"""Normal native transports re-read committed account disposition conflicts at send."""

from uuid import uuid4

import httpx
import pytest
from nexus.audit.service import append_audit_event
from nexus.monitoring.durable_sec_permission import SecRequestFence
from nexus.paper import synthesis_prepared_disposition as disposition
from nexus.paper.host_probe_state import PAUSED, HostSendBlocked
from sqlalchemy import func, select


def insert_conflict_at_fence(monkeypatch, factory, account_id):
    """Inject only after normal preparation/authorization, in a separate transaction."""
    original = SecRequestFence.acquire
    observed = []

    async def acquire(fence, request):
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            await disposition.require_prepared_dispositions_for_send(session, account_id, now=now)
            await append_audit_event(
                session,
                actor_id=disposition.ACTOR,
                action=disposition.ACTION,
                schema_version=disposition.SCHEMA,
                payload={"account_id": str(account_id), "run_id": str(uuid4())},
                occurred_at=now,
            )
        observed.append("committed_conflict")
        try:
            await original(fence, request)
        except HostSendBlocked as error:
            assert str(error) == PAUSED
            assert isinstance(error.__cause__, ValueError)
            assert str(error.__cause__) == disposition.BLOCKED
            observed.append("actual_fence_rejected")
            raise

    monkeypatch.setattr(SecRequestFence, "acquire", acquire)
    return observed


@pytest.mark.asyncio
async def test_single_native_transport_rejects_committed_disposition_at_final_fence(
    migrated_database_url, tmp_path, monkeypatch
):
    from integration.test_sol_native_preparation_pg import admit, scope
    from integration.test_sol_native_stage_pg import install_sol_http
    from nexus import worker
    from nexus.agents.research_stages.protocol import stage_evidence
    from nexus.paper.research_request import prepare_research_request
    from nexus.persistence.models.agents import AgentResearchRunRecord

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    try:
        request_id = await admit(factory, settings, store, two_flight=False)
        async with factory.begin() as session:
            session.info["sec_exhibit_store"] = store
            prepared = await prepare_research_request(session, settings, request_id=request_id)
        member = prepared.research.members[0]
        requests, clients = install_sol_http(monkeypatch, store)
        observed = insert_conflict_at_fence(monkeypatch, factory, settings.agent_paper_account_id)
        assert await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        assert observed == ["committed_conflict", "actual_fence_rejected"]
        assert requests == [] and all(client.is_closed for client in clients)
        async with factory.begin() as session:
            assert len(await stage_evidence(session, member.run_id)) == 1
            run = await session.get(AgentResearchRunRecord, member.run_id)
            assert run.status == "failed"
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_portfolio_native_transport_rejects_committed_disposition_at_final_fence(
    migrated_database_url, tmp_path, monkeypatch
):
    from integration.test_sol_native_stage_pg import (
        test_normal_sol_formal_research_reconciles_monitor_plans_once as normal_research,
    )
    from nexus.agents import platform_native
    from nexus.agents.platform_portfolio import read_receipt
    from nexus.ops import agent_paper_loop as loop
    from nexus.persistence.models.agents import (
        AgentPortfolioSynthesisBudgetReservationRecord,
        AgentPortfolioSynthesisRunRecord,
    )
    from nexus.persistence.models.runtime import AuditEvent, Job

    async def exercise(factory, host, portfolio, job, at, patch, case, root, env_file):
        async with factory.begin() as session:
            assert await read_receipt(session, job.id, "prepared") is not None
        calls, clients = [], []

        async def unexpected_send(request):
            calls.append(request.url.path)
            raise AssertionError("blocked portfolio reached transport")

        def client():
            value = httpx.AsyncClient(transport=httpx.MockTransport(unexpected_send))
            clients.append(value)
            return value

        patch.setattr(platform_native, "native_http_client", client)
        observed = insert_conflict_at_fence(patch, factory, host.agent_paper_account_id)
        snapshot = loop.AgentPaperLoopSnapshot(
            now=at,
            cycle_id=portfolio.cycle_id,
            cycle_status="researching",
            research_job_id=job.id,
            research_job_status="queued",
        )
        await loop.execute_agent_paper_loop_action(
            host,
            account_id=host.agent_paper_account_id,
            repo_root=root,
            env_file=env_file,
            action=loop.choose_loop_action(snapshot),
            snapshot=snapshot,
        )
        assert observed == ["committed_conflict", "actual_fence_rejected"]
        assert calls == [] and all(value.is_closed for value in clients)
        async with factory.begin() as session:
            result = await session.get(AgentPortfolioSynthesisRunRecord, portfolio.id)
            persisted = await session.get(Job, job.id)
            reserve = await session.scalar(
                select(AgentPortfolioSynthesisBudgetReservationRecord).where(
                    AgentPortfolioSynthesisBudgetReservationRecord.run_id == portfolio.id
                )
            )
            assert result.status == "failed" and persisted.attempt_count == 1
            assert reserve.state == "reserved" and result.settled_cost_usd is None
            events = list(
                await session.scalars(
                    select(AuditEvent.action)
                    .where(AuditEvent.actor_id == f"sol-portfolio:{job.id}")
                    .order_by(AuditEvent.event_seq)
                )
            )
            assert events == [
                "portfolio.responses.prepared",
                "portfolio.responses.authorized",
                "portfolio.responses.cleanup",
            ]

    await normal_research(
        migrated_database_url, monkeypatch, tmp_path, "late_disposition", exercise
    )


@pytest.mark.asyncio
async def test_damaged_disposition_action_still_blocks_replay_and_send(migrated_database_url):
    from nexus.paper import synthesis_usage_acceptance
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    account, run = uuid4(), uuid4()
    engine = create_async_engine(migrated_database_url)
    factory = async_sessionmaker(engine)
    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            await append_audit_event(
                session,
                actor_id=disposition.ACTOR,
                action=disposition.ACTION + ".invalid",
                schema_version=disposition.SCHEMA,
                payload={"account_id": str(account), "run_id": str(run)},
                occurred_at=now,
            )
        async with factory.begin() as session:
            with pytest.raises(ValueError, match=synthesis_usage_acceptance.BLOCKED):
                await synthesis_usage_acceptance.require_synthesis_not_accepted(session, run)
            with pytest.raises(ValueError, match=disposition.BLOCKED):
                await disposition.require_prepared_dispositions_for_send(session, account, now=now)
    finally:
        await engine.dispose()
