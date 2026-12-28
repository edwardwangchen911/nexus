"""Historical occupancy proofs exclude new hosts, but retain late old-owner conflicts."""

from datetime import timedelta
from uuid import uuid4

import pytest
from nexus.audit.service import append_audit_event
from nexus.paper.sec_capture_close import has_pending_capture
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import func, select


@pytest.mark.asyncio
@pytest.mark.parametrize("owner_field", ["restricted_worker", "managed_capture"])
async def test_historical_capture_bound_does_not_hide_late_original_owner(
    migrated_database_url, owner_field
):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            account = uuid4()
            started, exited = now - timedelta(hours=3), now - timedelta(hours=2)
            await append_audit_event(
                session,
                actor_id="research-monitor",
                action="research.monitor.disclosure_refresh_claimed",
                schema_version="monitor_disclosure_refresh_v1",
                payload={
                    "account_id": str(account),
                    "operation_id": str(uuid4()),
                    "restricted_worker": "new-host",
                },
                occurred_at=now - timedelta(hours=1),
            )
        async with factory.begin() as session:
            assert await has_pending_capture(session, account, started, excluding=None)
            assert not await has_pending_capture(
                session, account, started, excluding=None, until=exited, worker="old-host"
            )
            await append_audit_event(
                session,
                actor_id="research-monitor",
                action="research.monitor.disclosure_refresh_claimed",
                schema_version="monitor_disclosure_refresh_v1",
                payload={
                    "account_id": str(account),
                    "operation_id": str(uuid4()),
                    owner_field: (
                        "old-host" if owner_field == "restricted_worker" else {"worker": "old-host"}
                    ),
                },
                occurred_at=now,
            )
        async with factory.begin() as session:
            assert await has_pending_capture(
                session, account, started, excluding=None, until=exited, worker="old-host"
            )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_prepared_disposition_conflicts_with_old_worker_row_locks(
    migrated_database_url, monkeypatch, tmp_path
):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from integration.test_sol_native_stage_pg import (
        test_normal_sol_formal_research_reconciles_monitor_plans_once as normal_research,
    )
    from nexus.jobs.models import QueueName
    from nexus.jobs.repository import upsert_worker_heartbeat
    from nexus.paper import synthesis_prepared_disposition as disposition
    from nexus.paper import synthesis_usage_acceptance as usage
    from nexus.paper.host_probe_state import _SEND_SCOPE
    from nexus.persistence.models.agents import AgentPortfolioSynthesisRunRecord
    from nexus.persistence.models.paper import AgentPaperCycleRecord
    from nexus.persistence.models.runtime import Job, JobAttempt, JobLease, WorkerHeartbeat
    from sqlalchemy import text
    from sqlalchemy.exc import DBAPIError

    await normal_research(migrated_database_url, monkeypatch, tmp_path, "prepared_orphan")
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as session:
            run = await session.scalar(select(AgentPortfolioSynthesisRunRecord))
            cycle = await session.get(AgentPaperCycleRecord, run.cycle_id)
            job = await session.scalar(
                select(Job).where(Job.payload["run_id"].astext == str(run.id))
            )
        settings = EngineSettings(
            database_url=migrated_database_url, agent_paper_account_id=cycle.account_id
        )
        monkeypatch.setattr(usage, "require_preparation_host_stopped", lambda *a, **k: None)
        source = AsyncMock(side_effect=AssertionError("row fence was not enforced"))
        monkeypatch.setattr(disposition, "_source", source)
        for model, condition in (
            (Job, Job.id == job.id),
            (JobLease, JobLease.job_id == job.id),
            (JobAttempt, JobAttempt.job_id == job.id),
        ):
            async with factory.begin() as owner:
                await owner.execute(select(model).where(condition).with_for_update())
                with pytest.raises(DBAPIError) as error:
                    async with factory.begin() as session:
                        now = await session.scalar(select(func.clock_timestamp()))
                        await disposition.dispose_prepared_synthesis(
                            session,
                            account_id=cycle.account_id,
                            cycle_id=cycle.id,
                            run_id=run.id,
                            now=now,
                            repo_root=tmp_path,
                            env_file=tmp_path / "synthetic.env",
                            native_maintenance_settings=settings,
                            preserve_unknown_reserve=True,
                        )
                assert error.value.orig.sqlstate == "55P03"
        source.assert_not_awaited()
        # The shared sender lock and audit append lock are independent of the
        # worker rows. Each must reject before any source/proof collection.
        for sql, params in (
            (
                "SELECT pg_advisory_xact_lock_shared(hashtextextended(:scope,0))",
                {"scope": _SEND_SCOPE + str(cycle.account_id)},
            ),
            (
                "SELECT pg_advisory_xact_lock(hashtextextended('nexus:audit-chain',2020))",
                {},
            ),
        ):
            async with factory.begin() as owner:
                await owner.execute(text(sql), params)
                with pytest.raises(ValueError, match=disposition.BLOCKED):
                    async with factory.begin() as session:
                        now = await session.scalar(select(func.clock_timestamp()))
                        await disposition.dispose_prepared_synthesis(
                            session,
                            account_id=cycle.account_id,
                            cycle_id=cycle.id,
                            run_id=run.id,
                            now=now,
                            repo_root=tmp_path,
                            env_file=tmp_path / "synthetic.env",
                            native_maintenance_settings=settings,
                            preserve_unknown_reserve=True,
                        )
        source.assert_not_awaited()
        root_worker, source_worker = f"root-{uuid4()}", f"source-{uuid4()}"
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            for worker in (root_worker, source_worker):
                await upsert_worker_heartbeat(
                    session,
                    queue=QueueName.AGENT_PAPER,
                    worker_id=worker,
                    process_version="isolated-lock-proof",
                    migration_head="isolated",
                    started_at=now - timedelta(hours=1),
                    seen_at=now - timedelta(minutes=30),
                )
        source.side_effect = None
        source.return_value = SimpleNamespace(
            worker=source_worker, ancestry=SimpleNamespace(root_worker=root_worker)
        )
        facts = AsyncMock(side_effect=AssertionError("heartbeat row fence was not enforced"))
        monkeypatch.setattr(disposition, "_facts", facts)
        for worker in (root_worker, source_worker):
            async with factory.begin() as owner:
                await owner.execute(
                    select(WorkerHeartbeat)
                    .where(WorkerHeartbeat.worker_id == worker)
                    .with_for_update()
                )
                with pytest.raises(DBAPIError) as error:
                    async with factory.begin() as session:
                        now = await session.scalar(select(func.clock_timestamp()))
                        await disposition.dispose_prepared_synthesis(
                            session,
                            account_id=cycle.account_id,
                            cycle_id=cycle.id,
                            run_id=run.id,
                            now=now,
                            repo_root=tmp_path,
                            env_file=tmp_path / "synthetic.env",
                            native_maintenance_settings=settings,
                            preserve_unknown_reserve=True,
                        )
                assert error.value.orig.sqlstate == "55P03"
        facts.assert_not_awaited()
        async with factory.begin() as session:
            assert await disposition._records(session, run.id) == []
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("identity", ["restricted", "managed_worker", "managed_activation"])
@pytest.mark.parametrize("completed", [False, True])
async def test_late_owner_claim_conflicts_even_after_result(
    migrated_database_url, identity, completed
):
    from nexus.paper.sec_capture_quiescence import require_no_capture_after_owner_exits

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            account, activation, operation = uuid4(), uuid4(), uuid4()
            exited = now - timedelta(hours=1)
            owners = (("root", uuid4(), exited), ("middle", activation, exited))
            payload = {"account_id": str(account), "operation_id": str(operation)}
            if identity == "restricted":
                payload["restricted_worker"] = "middle"
            elif identity == "managed_worker":
                payload["managed_capture"] = {"worker": "middle"}
            else:
                payload["managed_capture"] = {"activation": str(activation)}
            await require_no_capture_after_owner_exits(session, account, owners)
            await append_audit_event(
                session,
                actor_id="research-monitor",
                action="research.monitor.disclosure_refresh_claimed",
                schema_version="monitor_disclosure_refresh_v1",
                payload=payload,
                occurred_at=now,
            )
            if completed:
                await append_audit_event(
                    session,
                    actor_id="research-monitor",
                    action="research.monitor.disclosure_refresh_result",
                    schema_version="monitor_disclosure_refresh_v1",
                    payload=payload | {"status": "failed"},
                    occurred_at=now,
                )
            with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
                await require_no_capture_after_owner_exits(session, account, owners)
            await require_no_capture_after_owner_exits(
                session, account, (("other", uuid4(), exited),)
            )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_shared_single_send_rejects_orphan_audit(migrated_database_url):
    from nexus.paper import independent_unknown_acceptance as acceptance

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as session:
            account = uuid4()
            now = await session.scalar(select(func.clock_timestamp()))
            await append_audit_event(
                session,
                actor_id="other",
                action="other",
                schema_version=acceptance.SHARED_SINGLE_SOL_SCHEMA,
                payload={"account_id": str(account), "request_id": str(uuid4())},
                occurred_at=now,
            )
            with pytest.raises(ValueError, match=acceptance.BLOCKED):
                await acceptance.require_shared_single_sol_send_history(
                    session, account_id=account, now=now
                )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_final_disposition_guard_rejects_declared_account_with_missing_run(
    migrated_database_url,
):
    from nexus.paper import synthesis_prepared_disposition as disposition

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as session:
            account = uuid4()
            now = await session.scalar(select(func.clock_timestamp()))
            await disposition.require_prepared_dispositions_for_send(session, account, now=now)
            await append_audit_event(
                session,
                actor_id=disposition.ACTOR,
                action=disposition.ACTION,
                schema_version=disposition.SCHEMA,
                payload={"account_id": str(account), "run_id": str(uuid4())},
                occurred_at=now,
            )
            with pytest.raises(ValueError, match=disposition.BLOCKED):
                await disposition.require_prepared_dispositions_for_send(session, account, now=now)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_historical_owner_exits_are_checked_individually(migrated_database_url):
    from nexus.paper.sec_capture_quiescence import require_no_capture_after_owner_exits

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            account, old_activation, newer_activation = uuid4(), uuid4(), uuid4()
            old_exit, newer_exit = now - timedelta(hours=2), now - timedelta(hours=1)
            between = old_exit + timedelta(minutes=30)
            owners = (("old", old_activation, old_exit), ("newer", newer_activation, newer_exit))
            await append_audit_event(
                session,
                actor_id="research-monitor",
                action="research.monitor.disclosure_refresh_claimed",
                schema_version="monitor_disclosure_refresh_v1",
                payload={"account_id": str(account), "restricted_worker": "newer"},
                occurred_at=between,
            )
            await require_no_capture_after_owner_exits(session, account, owners)
            await append_audit_event(
                session,
                actor_id="research-monitor",
                action="research.monitor.disclosure_refresh_claimed",
                schema_version="monitor_disclosure_refresh_v1",
                payload={"account_id": str(account), "restricted_worker": "old"},
                occurred_at=between,
            )
            with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
                await require_no_capture_after_owner_exits(session, account, owners)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_final_disposition_wrong_account_blocks_both_owners_not_unrelated_account(
    migrated_database_url, monkeypatch, tmp_path
):
    from integration.test_sol_native_stage_pg import (
        test_normal_sol_formal_research_reconciles_monitor_plans_once as normal_research,
    )
    from nexus.paper import synthesis_prepared_disposition as disposition
    from nexus.persistence.models.agents import AgentPortfolioSynthesisRunRecord
    from nexus.persistence.models.paper import AgentPaperCycleRecord

    await normal_research(migrated_database_url, monkeypatch, tmp_path, "prepared_orphan")
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as session:
            run = await session.scalar(select(AgentPortfolioSynthesisRunRecord))
            cycle = await session.get(AgentPaperCycleRecord, run.cycle_id)
            declared, unrelated = uuid4(), uuid4()
            now = await session.scalar(select(func.clock_timestamp()))
            await append_audit_event(
                session,
                actor_id=disposition.ACTOR,
                action=disposition.ACTION,
                schema_version=disposition.SCHEMA,
                payload={"account_id": str(declared), "run_id": str(run.id)},
                occurred_at=now,
            )
            for account in (declared, cycle.account_id):
                with pytest.raises(ValueError, match=disposition.BLOCKED):
                    await disposition.require_prepared_dispositions_for_send(
                        session, account, now=now
                    )
            await disposition.require_prepared_dispositions_for_send(session, unrelated, now=now)
    finally:
        await factory.kw["bind"].dispose()
