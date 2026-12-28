"""Closed execution identity cannot grant source eligibility or clear other holds."""

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import func, select, text


@pytest.mark.asyncio
async def test_closed_natural_execution_preserves_source_and_account_boundaries(
    migrated_database_url, monkeypatch, tmp_path
):
    from integration.test_sol_native_stage_pg import (
        test_normal_sol_formal_research_reconciles_monitor_plans_once as normal_research,
    )
    from nexus.agents.execution_authority import _load_frozen_evidence_identity
    from nexus.agents.research_stages import closed_formal
    from nexus.agents.research_stages import routes as stage_routes
    from nexus.agents.research_stages.closed_formal import read_closed_formal_execution
    from nexus.agents.research_stages.proof import _read_terminal_proof, read_terminal_proof
    from nexus.monitoring import source_qualification
    from nexus.monitoring.source_qualification import load_qualified_source
    from nexus.paper.manual_request import require_manual_account_available
    from nexus.persistence.models.agents import (
        AgentDailyBudgetReservationRecord,
        AgentResearchOutputRecord,
        AgentResearchRunRecord,
    )
    from nexus.persistence.models.data import DataSnapshot
    from nexus.persistence.models.runtime import Job, JobLease

    async def exercise(factory, host, cycle_id):
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            routes = (
                await session.execute(
                    text("SELECT run_id,job_id FROM research_stage_route WHERE scope_id=:cycle"),
                    {"cycle": cycle_id},
                )
            ).all()
            assert len(routes) == 3
            for run_id, job_id in routes:
                args = dict(
                    account_id=host.agent_paper_account_id,
                    cycle_id=cycle_id,
                    run_id=run_id,
                    job_id=job_id,
                    now=now,
                )
                full = await read_terminal_proof(session, run_id=run_id, now=now)
                assert full.known
                assert (
                    await _read_terminal_proof(
                        session,
                        run_id=run_id,
                        now=now,
                        expected_owner=(cycle_id, "formal"),
                        expected_job_id=job_id,
                        closed_formal_account=host.agent_paper_account_id,
                    )
                    == full
                )
                await read_closed_formal_execution(session, **args)
            run_id, job_id = routes[0]
            run = await session.get(AgentResearchRunRecord, run_id)
            job = await session.get(Job, job_id)
            snapshot = await session.get(DataSnapshot, run.data_snapshot_id)
            lease = await session.scalar(select(JobLease).where(JobLease.job_id == job_id))
            budget = await session.scalar(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id == run_id
                )
            )
            args = dict(
                account_id=host.agent_paper_account_id,
                cycle_id=cycle_id,
                run_id=run_id,
                job_id=job_id,
                now=now,
            )
            assert await closed_formal.closed_formal_execution_applicable(
                session, cycle_id=cycle_id, run_id=run_id, job_id=job_id
            )
            route = await stage_routes._selected_route_row(session, job_id)
            with monkeypatch.context() as patch:
                patch.setattr(
                    closed_formal,
                    "_selected_route_row",
                    AsyncMock(return_value={**route, "version": "research-stages-legacy"}),
                )
                assert not await closed_formal.closed_formal_execution_applicable(
                    session, cycle_id=cycle_id, run_id=run_id, job_id=job_id
                )
            execute = session.execute

            async def no_authorizations(statement, *positional, **kwargs):
                if "SELECT * FROM research_stage_authorization" in str(statement):
                    return SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: []))
                return await execute(statement, *positional, **kwargs)

            with monkeypatch.context() as patch:
                patch.setattr(session, "execute", no_authorizations)
                with pytest.raises(ValueError, match="STAGED_TERMINAL_PROOF_INVALID"):
                    await read_closed_formal_execution(session, **args)
            for missing_job, empty_unknown in ((True, False), (False, True)):
                with pytest.raises(ValueError):
                    await _read_terminal_proof(
                        session,
                        run_id=run_id,
                        now=now,
                        expected_owner=(cycle_id, "formal"),
                        expected_job_id=None if missing_job else job_id,
                        closed_formal_account=host.agent_paper_account_id,
                        close_empty_unknown=empty_unknown,
                    )
            with monkeypatch.context() as patch:
                patch.setattr(
                    stage_routes, "read_agent_paper_research_context", AsyncMock(return_value=None)
                )
                with pytest.raises(ValueError):
                    await read_terminal_proof(session, run_id=run_id, now=now)
                await read_closed_formal_execution(session, **args)
            for key in ("account_id", "cycle_id", "job_id"):
                with pytest.raises(ValueError):
                    await read_closed_formal_execution(session, **dict(args, **{key: uuid4()}))
            with monkeypatch.context() as patch:
                patch.setattr(closed_formal, "stage_send_account", AsyncMock(return_value=uuid4()))
                with pytest.raises(ValueError):
                    await read_closed_formal_execution(session, **args)
            evidence = await _load_frozen_evidence_identity(
                session, run, allow_fixture_evidence=False
            )
            non_context = next(row for row in evidence if row.source != closed_formal.SOURCE)
            output_id = await session.scalar(
                select(AgentResearchOutputRecord.id).where(
                    AgentResearchOutputRecord.run_id == run_id,
                    AgentResearchOutputRecord.status == "completed",
                    AgentResearchOutputRecord.role.is_(None),
                )
            )
            consumer = dict(account_id=host.agent_paper_account_id, output_id=output_id, now=now)
            assert (await load_qualified_source(session, **consumer)).run.id == run_id
            # The actual source-content reader fails, not the identity reader.
            # An unrelated settled execution remains closed; consuming its output does not.
            with monkeypatch.context() as patch:
                missing = AsyncMock(return_value=None)
                patch.setattr(source_qualification, "read_agent_paper_research_context", missing)
                await read_closed_formal_execution(session, **args)
                missing.assert_not_awaited()
                with pytest.raises(ValueError):
                    await load_qualified_source(session, **consumer)
                missing.assert_awaited()
            with session.no_autoflush:
                original_actor = run.actor_id
                try:
                    run.actor_id = "local-budgeted-single-sol-v1"
                    assert not await closed_formal.closed_formal_execution_applicable(
                        session, cycle_id=cycle_id, run_id=run_id, job_id=job_id
                    )
                finally:
                    run.actor_id = original_actor
                for obj, field, value in (
                    (run, "instrument_id", uuid4()),
                    (run, "data_snapshot_id", uuid4()),
                    (run, "evidence_hash", "0" * 64),
                    (run, "prompt_hash", "0" * 64),
                    (run, "input_hash", "0" * 64),
                    (run, "settled_cost_usd", None),
                    (job, "input_hash", "0" * 64),
                    (job, "status", "running"),
                    (lease, "fence_token", lease.fence_token + 1),
                    (lease, "heartbeat_at", lease.expires_at),
                    (budget, "settled_usd", Decimal("0")),
                    (budget, "reserved_usd", budget.reserved_usd + Decimal("1")),
                    (snapshot, "revision", "0" * 64),
                    (non_context, "content_hash", "0" * 64),
                ):
                    original = getattr(obj, field)
                    try:
                        setattr(obj, field, value)
                        with pytest.raises(ValueError):
                            await read_closed_formal_execution(session, **args)
                    finally:
                        setattr(obj, field, original)
            await read_closed_formal_execution(session, **args)
            # The fixture's separate unknown combination remains a real blocker.
            with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                await require_manual_account_available(
                    session, account_id=host.agent_paper_account_id, now=now, read_only=True
                )

    await normal_research(migrated_database_url, monkeypatch, tmp_path, after_finished=exercise)
