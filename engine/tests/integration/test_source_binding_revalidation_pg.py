"""Same-call context reuse never replaces the later full source validation."""

from copy import deepcopy
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
async def test_native_mixed_source_rechecks_after_same_call_binding(
    migrated_database_url, monkeypatch, tmp_path
):
    from helpers.mixed_stage import add_mixed_fields
    from integration.test_single_monitor_increment_once_pg import _set_clock
    from integration.test_single_monitor_mixed_boundary_pg import (
        test_secondary_only_v6_root_rejects_another_increment as mixed,
    )
    from integration.test_sol_native_stage_pg import install_sol_http
    from nexus import worker
    from nexus.monitoring import admission, source_qualification
    from nexus.monitoring import context as monitor_context
    from nexus.persistence.models.agents import AgentResearchOutputRecord, AgentResearchRunRecord
    from nexus.persistence.models.data import DataSnapshot

    async def exercise(factory, settings, store, member, clock):
        install_sol_http(monkeypatch, store, model_response=add_mixed_fields)
        assert await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        clock[0] += timedelta(minutes=2)
        await _set_clock(factory, clock[0])
        async with factory.begin() as session:
            done = await admission.finish_increment(
                session, account_id=member.account_id, trigger_id=member.trigger_id, now=clock[0]
            )
            assert done.status == "completed"
            output_id = await session.scalar(
                select(AgentResearchOutputRecord.id).where(
                    AgentResearchOutputRecord.run_id == member.run_id,
                    AgentResearchOutputRecord.status == "completed",
                    AgentResearchOutputRecord.role.is_(None),
                )
            )
            run = await session.get(AgentResearchRunRecord, member.run_id)
            invalid_clock = run.decision_time - timedelta(days=3650)
        args = dict(account_id=member.account_id, output_id=output_id, now=clock[0])
        for mode in ("read-committed", "repeatable-read"):
            for change in ("ancestor-clock", "snapshot-binding"):
                moved = False
                late_reads = []
                revalidations = []
                identity = admission._require_increment_binding_identity
                scalar = AsyncSession.scalar
                revalidation = monitor_context.revalidate_monitor_context

                async def advance_after_identity(session, run, **kwargs):
                    nonlocal moved
                    result = await identity(session, run, **kwargs)
                    if run.id == member.run_id:
                        moved = True
                        if change == "snapshot-binding":
                            snapshot = await session.get(DataSnapshot, run.data_snapshot_id)
                            payload = deepcopy(snapshot.payload)
                            payload["monitor_context"]["account_id"] = str(uuid4())
                            snapshot.payload = payload
                    return result

                async def current_clock(self, statement, *positional, **kwargs):
                    if (
                        moved
                        and change == "ancestor-clock"
                        and str(statement) == ("SELECT clock_timestamp() AS clock_timestamp_1")
                    ):
                        late_reads.append(True)
                        return invalid_clock
                    return await scalar(self, statement, *positional, **kwargs)

                async def revalidate(session, **kwargs):
                    if kwargs["run"].id == member.run_id:
                        revalidations.append(moved)
                    return await revalidation(session, **kwargs)

                async with factory.begin() as session:
                    if mode == "repeatable-read":
                        await session.execute(
                            text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                        )
                    qualified = await source_qualification.load_qualified_source(
                        session, **args
                    )
                    assert qualified.run.id == member.run_id
                    with monkeypatch.context() as probe, session.no_autoflush:
                        probe.setattr(
                            admission,
                            "_require_increment_binding_identity",
                            advance_after_identity,
                        )
                        probe.setattr(AsyncSession, "scalar", current_clock)
                        probe.setattr(monitor_context, "revalidate_monitor_context", revalidate)
                        with pytest.raises(ValueError):
                            await source_qualification.load_qualified_source(session, **args)
                    assert moved and revalidations and all(revalidations)
                    if change == "ancestor-clock":
                        assert late_reads
                    await session.rollback()

    await mixed(migrated_database_url, tmp_path, monkeypatch, after_admitted=exercise)
