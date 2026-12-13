"""Known unresolved typed events are consumed only by a new normal daily study."""

import json
from datetime import timedelta

import pytest
from helpers.mixed_stage import (
    add_mixed_fields,
    install_mixed_responses,
    mixed_responses_settings,
    use_prepared_stage_fixture,
)
from helpers.paper_batch import CALENDAR_ID
from integration.test_candidate_multistock_path import _set_test_insert_clock
from integration.test_monitor_increment_pg import append_fresh_inputs
from integration.test_monitor_mixed_host_pg import ready_host_batch
from nexus.agents import codex_staged
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.market import LatestQuote
from nexus.persistence.models.monitoring import (
    MonitorCoverageReceipt,
    MonitorDailyEventReceipt,
    MonitorMixedEventReceipt,
    MonitorPlan,
    MonitorTrigger,
)
from nexus.persistence.models.runtime import Job, JobLease
from nexus.worker import run_agent_worker_once
from sqlalchemy import func, select


async def set_daily_fixture_clock(factory, captured, now):
    captured["clock"][0] = now
    await _set_test_insert_clock(factory, now)
    responses_clock = captured.get("responses_clock")
    if responses_clock is not None:
        async with factory.begin() as session:
            await responses_clock.set(session, now, running=False)


async def run_unresolved_increment(url, monkeypatch, root, *, only_price_unresolved=False):
    from decimal import Decimal

    from nexus.ops.monitor_dispatch import dispatch_configured_once

    factory, settings, captured, pointer, batch_id, normal = await ready_host_batch(
        url, monkeypatch, root
    )
    native = codex_staged.invoke_codex

    def old_response(body, wire):
        add_mixed_fields(body, wire)
        if wire["stage"] == "research":
            for role in body["roles"]:
                if role["role"] == "market_state":
                    for item in role["mixed_event_proposal"]["items"]:
                        if not only_price_unresolved or item["kind"] == "price":
                            item["status"] = "unresolved"

    settings, captured["responses_clock"] = await mixed_responses_settings(
        url, factory, settings, normal.now
    )
    settings = settings.model_copy(update={"agent_daily_budget_usd": Decimal("13")})

    async def old_response_with_replacement(body, wire):
        # Preserve the fixture's original disclosure replacement proposal.
        await use_prepared_stage_fixture(body, wire, native)
        old_response(body, wire)

    old_calls, _ = install_mixed_responses(
        monkeypatch,
        captured["store"],
        response=old_response_with_replacement if only_price_unresolved else old_response,
    )
    async with factory() as session:
        members = tuple(
            await session.scalars(
                select(MonitorTrigger)
                .where(MonitorTrigger.batch_id == batch_id)
                .order_by(MonitorTrigger.id)
            )
        )
    dispatched = await dispatch_configured_once(
        settings, trigger_id=members[0].id, calendar_authority_id=CALENDAR_ID
    )
    assert old_calls == ["research", "critique", "synthesis"]
    assert dispatched["status"] == "completed", dispatched
    async with factory() as session:
        old = await session.get(MonitorTrigger, members[0].id)
        old_run_id = old.research_run_id
        old_output = await session.scalar(
            select(AgentResearchOutputRecord).where(
                AgentResearchOutputRecord.run_id == old_run_id,
                AgentResearchOutputRecord.role.is_(None),
                AgentResearchOutputRecord.status == "completed",
            )
        )
        old_hash = old_output.content_hash
    return factory, settings, captured, pointer, batch_id, members, old_run_id, old_hash, native


async def admit_followup_daily(factory, settings, captured, pointer):
    from nexus.agents.platform_native import credential_for_preparation
    from nexus.paper.agent_cycle import start_schwab_agent_paper_cycle
    from nexus.paper.agent_cycle_authority import load_quasi_realtime_cycle_authority
    from nexus.paper.candidate_batch import load_agent_paper_candidate_batch

    async with factory() as session:
        now = await session.scalar(select(func.max(JobLease.expires_at))) + timedelta(seconds=1)
    await set_daily_fixture_clock(factory, captured, now)
    async with factory() as session:
        instruments = tuple(await session.scalars(select(LatestQuote.instrument_id).distinct()))
        batch = await load_agent_paper_candidate_batch(
            session, batch_id=settings.agent_paper_candidate_batch_id
        )
    for instrument_id in instruments:
        await append_fresh_inputs(factory, instrument_id, now)
    async with factory() as session, session.begin():
        authority = await load_quasi_realtime_cycle_authority(
            session,
            account_id=pointer.account_id,
            now=now,
            expected_calendar_authority_id=CALENDAR_ID,
            expected_universe_snapshot_id=batch.universe_snapshot_id,
        )
        result = await start_schwab_agent_paper_cycle(
            session,
            authority=authority,
            decision_slot_at=now.replace(second=0, microsecond=0),
            idempotency_key="new-daily-typed-consumption",
            requested_instrument_ids=batch.instrument_ids,
            candidate_batch_id=batch.batch_id,
            daily_limit_usd=settings.agent_daily_budget_usd,
            formal_stage_capacity=True,
            formal_model_config_id=settings.agent_paper_formal_model_config_id,
            platform_credential=credential_for_preparation(settings),
        )
        assert result.result_code == "RESEARCH_JOBS_PREPARED", result
    return now, result


async def unresolved_then_daily(url, monkeypatch, root, *, only_price_unresolved=False):
    (
        factory,
        settings,
        captured,
        pointer,
        batch_id,
        members,
        old_run_id,
        old_hash,
        native,
    ) = await run_unresolved_increment(
        url, monkeypatch, root, only_price_unresolved=only_price_unresolved
    )
    now, result = await admit_followup_daily(factory, settings, captured, pointer)
    return factory, settings, pointer, batch_id, members, old_run_id, old_hash, now, result, native


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    [
        "addressed",
        "unresolved",
        "veto",
        "unknown",
        "replacement_fail",
        "superseded_price",
        "superseded_disclosure",
    ],
)
async def test_new_daily_native_consumes_only_qualified_historical_events(
    migrated_database_url, monkeypatch, tmp_path, mode
):
    from nexus.monitoring.mixed_readback import mixed_batch_readback
    from nexus.monitoring.reconciliation import reconcile_account_results

    saved = []
    prepare = ready_host_batch

    async def capture(*args, **kwargs):
        value = await prepare(*args, **kwargs)
        saved.append(value)
        return value

    monkeypatch.setattr(f"{__name__}.ready_host_batch", capture)
    (
        factory,
        settings,
        pointer,
        batch_id,
        members,
        old_run_id,
        old_hash,
        now,
        result,
        native,
    ) = await unresolved_then_daily(migrated_database_url, monkeypatch, tmp_path)
    captured = saved[0][2]
    async with factory() as session:
        runs = tuple(
            await session.scalars(
                select(AgentResearchRunRecord).where(
                    AgentResearchRunRecord.id.in_(result.research_run_ids)
                )
            )
        )
        target = next(row for row in runs if row.instrument_id == pointer.instrument_id)
        snapshot = await session.get(DataSnapshot, target.data_snapshot_id)
        frozen = snapshot.payload["agent_paper_context"]["pending_monitoring_v2"]
        assert {item["trigger_id"] for item in frozen["trigger_checks"]} == {
            str(row.id) for row in members
        }
        assert len(frozen["materials"]) == 1
        jobs = tuple(
            await session.scalars(
                select(Job).where(Job.payload["run_id"].astext.in_([str(row.id) for row in runs]))
            )
        )
        frozen_before = json.dumps(snapshot.payload, sort_keys=True)
        plans_before = set(await session.scalars(select(MonitorPlan.id)))

    async def daily_response(body, wire):
        await use_prepared_stage_fixture(body, wire, native)
        if wire.get("daily_pending_context_hash") is None:
            return
        citation = next(
            row["index"] for row in wire["evidence"] if row["source"] == "nexus_agent_paper_context"
        )
        if wire["stage"] == "research":
            for role in body["roles"]:
                if role["role"] == "orchestrator":
                    role["daily_pending_proposal"] = {
                        "context_hash": wire["daily_pending_context_hash"],
                        "items": [
                            {
                                "trigger_id": item["trigger_id"],
                                "status": "unresolved" if mode == "unresolved" else "addressed",
                                "rationale": "逐项核对精确原文和原论点，维持观察，不授执行权限。",
                                "citations": [citation],
                            }
                            for item in frozen["trigger_checks"]
                        ],
                    }
        elif wire["stage"] == "critique":
            for role in body["roles"]:
                role["daily_pending_review"] = {
                    "proposal_hash": wire["daily_pending_proposal"]["content_hash"],
                    "decision": "rejected"
                    if mode == "veto" and role["role"] == "evidence_audit"
                    else "accepted",
                    "rationale": "核对每一原事件、正文及新结论的依据。",
                    "citations": [citation],
                }
                if mode == "veto" and role["role"] == "evidence_audit":
                    role["vote"] = "oppose"
        else:
            body["daily_pending_adoption_hash"] = wire["daily_pending_proposal"]["content_hash"]

    seen, _ = install_mixed_responses(
        monkeypatch, captured["store"], response=daily_response, fail_on_critique=mode == "unknown"
    )
    selected = (
        tuple(job for job in jobs if job.payload["run_id"] == str(target.id))
        if mode == "unknown"
        else jobs
    )
    for job in selected:
        assert await run_agent_worker_once(settings, job_ids=(job.id,), formal_stage_capacity=True)
        assert not await run_agent_worker_once(
            settings, job_ids=(job.id,), formal_stage_capacity=True
        )
    async with factory() as session:
        now = await session.scalar(select(func.clock_timestamp()))
    if mode.startswith("superseded_"):
        from helpers.monitor_generation import assert_old_run_superseded
        from integration.test_daily_v2_readback_pg import close_daily_cycle

        await close_daily_cycle(factory, settings, captured, pointer, result, now, monkeypatch)
        await assert_old_run_superseded(
            factory,
            settings,
            captured,
            pointer,
            target.id,
            native,
            monkeypatch,
            advanced_kind=mode.removeprefix("superseded_"),
        )
        assert len(seen) == 9
        await factory.kw["bind"].dispose()
        return
    if mode == "replacement_fail":
        from nexus.monitoring import disclosure_installation

        async def reject_second_kind(*_args, **_kwargs):
            raise ValueError("MONITOR_PLAN_CONFLICT")

        monkeypatch.setattr(
            disclosure_installation, "_install_mixed_or_legacy_disclosure", reject_second_kind
        )
    async with factory() as session, session.begin():
        report = await reconcile_account_results(
            session, account_id=pointer.account_id, instrument_ids=(pointer.instrument_id,), now=now
        )
        assert report["unverified"] == 0, report
        assert report["recorded"] == 2, report
    # Reconciliation is a readback on an already persisted terminal result,
    # never another Worker dispatch or a second replacement/consumption attempt.
    from nexus.persistence.models.runtime import AuditEvent, OutboxEvent

    guarded = (
        MonitorPlan,
        MonitorCoverageReceipt,
        MonitorDailyEventReceipt,
        Job,
        OutboxEvent,
        AuditEvent,
    )
    async with factory() as session:
        saved_counts = {
            model: await session.scalar(select(func.count()).select_from(model))
            for model in guarded
        }
    # A stored outcome is verified from its frozen binding, receipts and audits.
    # The initial reconciliation above still performed the full qualification.
    from nexus.monitoring import reconciliation

    original = reconciliation._scope_evidence

    async def require_new_run(session, *, run, account_id):
        if run.id == target.id:
            pytest.fail("settled daily event was sent through new source qualification")
        return await original(session, run=run, account_id=account_id)

    with monkeypatch.context() as readback:
        readback.setattr(reconciliation, "_scope_evidence", require_new_run)
        async with factory() as session, session.begin():
            repeated = await reconcile_account_results(
                session,
                account_id=pointer.account_id,
                instrument_ids=(pointer.instrument_id,),
                now=now,
            )
            assert repeated["unverified"] == 0, repeated
            assert repeated["awaiting_native_finish"] == 0, repeated
            assert repeated["recorded"] == 0, repeated
            assert all(
                repeated[status] == 0
                for status in ("installed", "retained", "gap", "unknown", "superseded")
            ), repeated
    async with factory() as session:
        assert {
            model: await session.scalar(select(func.count()).select_from(model))
            for model in guarded
        } == saved_counts
        proofs = tuple(await session.scalars(select(MonitorDailyEventReceipt)))
        coverage = tuple(
            await session.scalars(
                select(MonitorCoverageReceipt).where(MonitorCoverageReceipt.run_id == target.id)
            )
        )
        assert {row.kind for row in coverage} == {"price", "disclosure"}, {
            "report": report,
            "now": now.isoformat(),
            "seen": seen,
            "jobs": [
                (j.status, j.last_error_code, str(j.finished_at))
                for j in await session.scalars(select(Job).where(Job.id.in_([j.id for j in jobs])))
            ],
        }
        if mode in {"unresolved", "veto"}:
            assert report["gap"] == 2
            assert all(row.status == "gap" and row.active_plan_id is None for row in coverage)
            assert {row.reason for row in coverage} == {
                "MONITOR_KIND_EVENTS_UNRESOLVED"
                if mode == "unresolved"
                else "MONITOR_DAILY_EVENT_REVIEW_UNVERIFIED"
            }
            assert set(await session.scalars(select(MonitorPlan.id))) == plans_before
        if mode == "replacement_fail":
            assert all(row.status == "gap" for row in coverage)
            assert set(await session.scalars(select(MonitorPlan.id))) == plans_before
        original = await session.scalar(
            select(AgentResearchOutputRecord).where(
                AgentResearchOutputRecord.run_id == old_run_id,
                AgentResearchOutputRecord.role.is_(None),
                AgentResearchOutputRecord.status == "completed",
            )
        )
        assert original.content_hash == old_hash
        for item in members:
            row = await session.get(MonitorTrigger, item.id)
            assert row.research_run_id == old_run_id and row.status == "completed"
        assert await session.scalar(select(func.count()).select_from(MonitorMixedEventReceipt)) == 0
        assert (
            json.dumps(
                (await session.get(DataSnapshot, target.data_snapshot_id)).payload, sort_keys=True
            )
            == frozen_before
        )
        readback = await mixed_batch_readback(session, batch_id)
        if mode == "addressed":
            assert report["installed"] == 2
            assert len(proofs) == 3
            assert all(
                row.run_id == target.id and row.original_run_id == old_run_id for row in proofs
            )
            assert all(
                row.status == "installed" and row.active_plan_id is not None for row in coverage
            )
            assert all(row.active_plan_id not in plans_before for row in coverage)
            assert readback["impact_review"] == "verified"
            assert readback["unresolved_event_count"] == 0
            from nexus.api.research_monitoring import read_monitoring_view

            parent = await session.get(AgentResearchRunRecord, pointer.source_run_id)
            api = await read_monitoring_view(session, parent, now=now)
            assert len(api.triggers) == 1
            assert api.triggers[0].status == "covered"
            assert api.triggers[0].run_id == target.id
            assert api.triggers[0].usage_status == "known"
        else:
            assert not proofs and readback["unresolved_event_count"] == 3
        if mode in {"unresolved", "veto"}:
            from nexus.api.research_monitoring import read_monitoring_view

            parent = await session.get(AgentResearchRunRecord, pointer.source_run_id)
            api = await read_monitoring_view(session, parent, now=now)
            assert api.execution_locked and api.state == "withdrawn"
            assert len(api.triggers) == 1
            assert api.triggers[0].status == "completed"
            assert api.triggers[0].run_id == old_run_id
            assert api.triggers[0].usage_status == "known"
        target_budget = await session.scalar(
            select(AgentDailyBudgetReservationRecord).where(
                AgentDailyBudgetReservationRecord.run_id == target.id
            )
        )
        if mode == "unknown":
            assert target_budget.state == "reserved" and target_budget.settled_usd is None
            assert all(row.status == "unknown" for row in coverage)
        else:
            assert target_budget.state == "settled" and target_budget.settled_usd is not None
        if mode == "unknown":
            assert seen == ["research", "critique"]
        else:
            assert len(seen) == 9
            assert all(seen.count(stage) == 3 for stage in ("research", "critique", "synthesis"))
    await factory.kw["bind"].dispose()
