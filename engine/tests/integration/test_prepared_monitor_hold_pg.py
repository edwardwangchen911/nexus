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
            from nexus.agents.portfolio_synthesis_persistence import (
                load_frozen_synthesis_authority,
                require_frozen_sol_sources,
            )
            from nexus.agents.research_stages import proof as stage_reader

            frozen = await load_frozen_synthesis_authority(session, run)

            async def no_replay(*args, **kwargs):
                raise AssertionError("investment re-evaluation")

            with monkeypatch.context() as patch:
                patch.setattr(stage_reader, "read_terminal_proof", no_replay)
                await require_frozen_sol_sources(session, frozen, closed_execution=True)
                with pytest.raises(AssertionError, match="investment re-evaluation"):
                    await require_frozen_sol_sources(session, frozen)
                bad = frozen.security_outputs[0].model_copy(update={"content_hash": "0" * 64})
                with pytest.raises(ValueError, match="PORTFOLIO_SYNTHESIS_AUTHORITY_CONFLICT"):
                    await require_frozen_sol_sources(
                        session,
                        frozen.model_copy(update={"security_outputs": (bad,)}),
                        closed_execution=True,
                    )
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
        # A SEC-only recovery proves closed execution without conferring
        # investment-source eligibility on an unrelated old natural research.
        from uuid import uuid4

        from nexus.agents.research_stages import proof as stage_proof
        from nexus.paper.history_seal import terminal_proof_read_scope
        from nexus.paper.manual_request import account_history_evidence_scope
        from nexus.paper.monitor_recovery_idle import _require_sealed_monitor_recovery_idle
        from nexus.persistence.models.paper import AgentPaperCycleRecord
        from sqlalchemy.exc import IntegrityError

        async with factory.begin() as session:
            cycle = await session.get(AgentPaperCycleRecord, run.cycle_id)
            await _require_sealed_monitor_recovery_idle(
                session, account_id=cycle.account_id, now=now, synthesis_run_id=run.id
            )
            with pytest.raises(IntegrityError):
                async with session.begin_nested():
                    await session.execute(
                        text("DELETE FROM research_stage_route WHERE scope_id=:scope"),
                        {"scope": run.cycle_id},
                    )
            with pytest.raises(IntegrityError):
                async with session.begin_nested():
                    await session.execute(
                        text(
                            "DELETE FROM agent_portfolio_synthesis_budget_reservations "
                            "WHERE run_id=:run"
                        ),
                        {"run": run.id},
                    )
            with terminal_proof_read_scope(session), account_history_evidence_scope(session):
                members = (
                    await session.execute(
                        text(
                            "SELECT run_id,job_id FROM research_stage_route "
                            "WHERE scope_id=:scope AND kind='formal'"
                        ),
                        {"scope": run.cycle_id},
                    )
                ).all()
                assert len(members) == 3
                for member in members:
                    options = dict(
                        run_id=member.run_id,
                        now=now,
                        expected_owner=(run.cycle_id, "formal"),
                        expected_job_id=member.job_id,
                    )
                    original = await stage_proof.read_terminal_proof(session, **options)
                    restricted = await stage_proof._read_terminal_proof(
                        session, **options, monitor_execution_account=cycle.account_id
                    )
                    assert restricted == original and restricted.cleanup_confirmed
                    with pytest.raises(stage_proof.ProtocolRejected):
                        await stage_proof._read_terminal_proof(
                            session, **options, monitor_execution_account=uuid4()
                        )

                async def unavailable_source(*args, **kwargs):
                    raise ValueError("HISTORICAL_INVESTMENT_SOURCE_UNAVAILABLE")

                with monkeypatch.context() as patch:
                    patch.setattr(stage_proof, "owner", unavailable_source)
                    with pytest.raises(
                        ValueError, match="HISTORICAL_INVESTMENT_SOURCE_UNAVAILABLE"
                    ):
                        await stage_proof.read_terminal_proof(session, **options)
                    assert (
                        await stage_proof._read_terminal_proof(
                            session, **options, monitor_execution_account=cycle.account_id
                        )
                        == restricted
                    )
                    await _require_sealed_monitor_recovery_idle(
                        session, account_id=cycle.account_id, now=now, synthesis_run_id=run.id
                    )
                    with pytest.raises(stage_proof.ProtocolRejected):
                        await stage_proof._read_terminal_proof(
                            session,
                            **{**options, "expected_owner": (uuid4(), "formal")},
                            monitor_execution_account=cycle.account_id,
                        )
        await _check_native_semantics_read_scope(factory, members[0].run_id, monkeypatch)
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


async def _check_native_semantics_read_scope(factory, run_id, monkeypatch):
    from nexus.agents.capacity_cycle import _verified_native_semantics as native_platform_semantics
    from nexus.agents.paper_context import (
        read_agent_paper_research_context,
        verified_paper_context_scope,
    )
    from nexus.agents.research_stages import routes
    from nexus.persistence.models.agents import AgentModelConfigRecord, AgentResearchRunRecord
    from sqlalchemy import text

    calls = []
    original = routes.owner

    async def observed_owner(*args, **kwargs):
        calls.append(True)
        return await original(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(routes, "owner", observed_owner)
        for mode, reusable in (
            ("REPEATABLE READ READ ONLY", True),
            ("READ COMMITTED READ ONLY", False),
            ("REPEATABLE READ READ WRITE", False),
        ):
            async with factory.begin() as session:
                await session.execute(text(f"SET TRANSACTION ISOLATION LEVEL {mode}"))
                run = await session.get(AgentResearchRunRecord, run_id)
                model = await session.get(AgentModelConfigRecord, run.model_config_id)
                async with verified_paper_context_scope(session, reuse_native_semantics=True):
                    # Reuse now requires a separately validated leaf material proof.
                    assert (
                        await read_agent_paper_research_context(
                            session,
                            snapshot_id=run.data_snapshot_id,
                            instrument_id=run.instrument_id,
                            as_of=run.decision_time,
                        )
                        is not None
                    )
                    assert await native_platform_semantics(session, run, model)
                    after_first = len(calls)
                    assert await native_platform_semantics(session, run, model)
                    assert (len(calls) == after_first) is reusable
                    if reusable:
                        # The inner D/source proof may borrow only this same clean snapshot.
                        before_inner = len(calls)
                        async with verified_paper_context_scope(
                            session, reuse_native_semantics=True, reuse_active=True
                        ):
                            assert await native_platform_semantics(session, run, model)
                        assert await native_platform_semantics(session, run, model)
                        assert len(calls) == before_inner
                        # An ordinary nested scope still has independent lifetime.
                        async with verified_paper_context_scope(
                            session, reuse_native_semantics=True
                        ):
                            assert await native_platform_semantics(session, run, model)
                        assert len(calls) > before_inner
                        after_independent = len(calls)
                        assert await native_platform_semantics(session, run, model)
                        assert len(calls) == after_independent
                        # A different session never borrows the outer proof.
                        async with factory.begin() as other:
                            await other.execute(
                                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                            )
                            other_run = await other.get(AgentResearchRunRecord, run_id)
                            other_model = await other.get(
                                AgentModelConfigRecord, other_run.model_config_id
                            )
                            async with verified_paper_context_scope(
                                other, reuse_native_semantics=True, reuse_active=True
                            ):
                                assert await native_platform_semantics(
                                    other, other_run, other_model
                                )
                        assert len(calls) > after_independent
                        from copy import deepcopy

                        from nexus.agents.platform_native import (
                            native_platform_semantics as public_native,
                        )

                        before_public = len(calls)
                        assert await public_native(session, run, model)
                        assert len(calls) > before_public

                        old_profile = deepcopy(model.platform_profile)
                        model.platform_profile["price_record"]["output_usd_per_million"] = "999"
                        assert model not in session.dirty
                        assert not await native_platform_semantics(session, run, model)
                        model.platform_profile.clear()
                        model.platform_profile.update(old_profile)
                        assert model not in session.dirty
                        assert await native_platform_semantics(session, run, model)
                        from decimal import Decimal

                        from nexus.agents.paper_context import _native_semantics_read_slot

                        text_value = model.platform_profile["price_record"][
                            "output_usd_per_million"
                        ]
                        model.platform_profile["price_record"]["output_usd_per_million"] = Decimal(
                            text_value
                        )
                        assert model not in session.dirty
                        assert _native_semantics_read_slot(session, run, model) is None
                        assert not await native_platform_semantics(session, run, model)
                        model.platform_profile["price_record"]["output_usd_per_million"] = (
                            text_value
                        )
                        # A changed source identity must take the full verifier again.
                        session.info["sec_exhibit_store"] = object()
                        assert await native_platform_semantics(session, run, model)
                        assert len(calls) > after_first
                        session.info.pop("sec_exhibit_store")
                        # Dirty in-memory bindings cannot reuse even within the snapshot.
                        old_hash = run.model_hash
                        run.model_hash = "0" * 64
                        with session.no_autoflush, pytest.raises(ValueError):
                            await native_platform_semantics(session, run, model)
                        await session.refresh(run)
                        assert run.model_hash == old_hash
                        async with session.begin_nested():
                            before_nested = len(calls)
                            assert await native_platform_semantics(session, run, model)
                            assert len(calls) > before_nested
                after_scope = len(calls)
                assert await native_platform_semantics(session, run, model)
                assert len(calls) > after_scope

        # Even if the context manager outlives a transaction, its proof cannot.
        async with factory() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            run = await session.get(AgentResearchRunRecord, run_id)
            model = await session.get(AgentModelConfigRecord, run.model_config_id)
            async with verified_paper_context_scope(session, reuse_native_semantics=True):
                assert await native_platform_semantics(session, run, model)
                await session.rollback()
                await session.execute(
                    text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                )
                run = await session.get(AgentResearchRunRecord, run_id)
                model = await session.get(AgentModelConfigRecord, run.model_config_id)
                before_new_transaction = len(calls)
                assert await native_platform_semantics(session, run, model)
                assert len(calls) > before_new_transaction
            await session.rollback()
        async with factory.begin() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            run = await session.get(AgentResearchRunRecord, run_id)
            model = await session.get(AgentModelConfigRecord, run.model_config_id)
            # Default remains disabled, even in an otherwise qualifying snapshot.
            async with verified_paper_context_scope(session):
                assert await native_platform_semantics(session, run, model)
                before_default = len(calls)
                assert await native_platform_semantics(session, run, model)
                assert len(calls) > before_default

        from asyncio import CancelledError
        from unittest.mock import AsyncMock

        from nexus.agents import platform_native

        async with factory.begin() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            run = await session.get(AgentResearchRunRecord, run_id)
            model = await session.get(AgentModelConfigRecord, run.model_config_id)
            probe = AsyncMock(
                side_effect=[False, ValueError("test-invalid"), CancelledError(), True]
            )
            with monkeypatch.context() as failure_patch:
                failure_patch.setattr(platform_native, "native_platform_semantics", probe)
                async with verified_paper_context_scope(session, reuse_native_semantics=True):
                    assert (
                        await read_agent_paper_research_context(
                            session,
                            snapshot_id=run.data_snapshot_id,
                            instrument_id=run.instrument_id,
                            as_of=run.decision_time,
                        )
                        is not None
                    )
                    assert not await native_platform_semantics(session, run, model)
                    with pytest.raises(ValueError, match="test-invalid"):
                        await native_platform_semantics(session, run, model)
                    with pytest.raises(CancelledError):
                        await native_platform_semantics(session, run, model)
                    assert await native_platform_semantics(session, run, model)
                    assert await native_platform_semantics(session, run, model)
                    assert probe.await_count == 4

    # A child inherits ContextVars, but cannot retain a proof after its owner exits.
    import asyncio

    from nexus.agents.paper_context import (
        _verified_context_read,
        read_agent_paper_research_context,
    )

    async with factory.begin() as session:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        run = await session.get(AgentResearchRunRecord, run_id)
        released = asyncio.Event()

        async def inherited_reader():
            inherited = _verified_context_read.get()
            await released.wait()
            assert inherited is not None and not inherited.active
            assert (
                await read_agent_paper_research_context(
                    session,
                    snapshot_id=run.data_snapshot_id,
                    instrument_id=run.instrument_id,
                    as_of=run.decision_time,
                )
                is not None
            )
            assert inherited.contexts == {} and inherited.native_semantics == {}

        async with verified_paper_context_scope(session, reuse_native_semantics=True):
            assert (
                await read_agent_paper_research_context(
                    session,
                    snapshot_id=run.data_snapshot_id,
                    instrument_id=run.instrument_id,
                    as_of=run.decision_time,
                )
                is not None
            )
            child = asyncio.create_task(inherited_reader())
        released.set()
        await child
