"""Same-day manual recovery must prove the failed natural slot and its own entire pool."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from alembic import command
from alembic.config import Config
from helpers.durable_test_clock import DisposableClock
from helpers.paper_batch import CALENDAR_ID, INSTRUMENTS
from integration.test_candidate_research_authority import OPTIONS
from integration.test_portfolio_same_day_research_pg import seed_normal_path
from integration.test_sdk_astra_budget_pg import _paid_profile
from nexus.agents.budget import BudgetExhausted
from nexus.agents.persistence import _shared_daily_budget_used
from nexus.agents.platform_native import credential_for_preparation
from nexus.agents.platform_pricing import ASTRA_MODEL
from nexus.monitoring.auto_increment_policy import enable_scope
from nexus.ops.agent_capacity_rejection import close_capacity_rejected_cycle_once
from nexus.ops.openai_local import prepare_database
from nexus.paper import agent_cycle, manual_request, routine_budget
from nexus.paper.candidate_batch import create_agent_paper_candidate_batch
from nexus.paper.current_preparation_recovery import (
    begin_preparation_effects,
    start_preparation_execution,
)
from nexus.paper.projection import load_paper_projection
from nexus.paper.target_service import approve_initial_target_projection
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
from nexus.settings import AgentRuntimeMode, EngineSettings
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError

SLOT = datetime(2026, 10, 7, 14, tzinfo=UTC)
DECISION = SLOT + timedelta(minutes=5, seconds=31)
PREVIOUS = SLOT + timedelta(minutes=4, seconds=45)
LIMIT = Decimal(43)


async def _configure(factory, clock, settings, authority, manifest, monkeypatch):
    async with factory.begin() as db:
        await clock.set(db, SLOT - timedelta(minutes=1), refresh_defaults=True)
        model = await _paid_profile(db, monkeypatch)
        batch = await create_agent_paper_candidate_batch(
            db,
            account_id=authority.account_id,
            universe_snapshot_id=authority.universe_snapshot_id,
            instrument_ids=tuple(row.instrument_id for row in manifest),
            idempotency_key="scheduled-batch",
            created_at=clock.now(),
        )
        tomorrow = SLOT + timedelta(days=1)
        db.add(
            ExchangeCalendarSessionRecord(
                calendar_authority_id=CALENDAR_ID,
                session=tomorrow.date(),
                market_open_at=tomorrow.replace(hour=13, minute=30),
                market_close_at=tomorrow.replace(hour=20),
                decision_at=tomorrow.replace(hour=20),
            )
        )
        await db.flush()
        await enable_scope(db, account_id=authority.account_id, candidate_batch_id=batch.batch_id)
        await clock.set(db, SLOT)
    settings = settings.model_copy(
        update={
            "agent_runtime_mode": AgentRuntimeMode.RESPONSES,
            "openai_api_key": SecretStr("sk-proj-" + "synthetic-only" * 5),
            "agent_paper_account_id": authority.account_id,
            "agent_paper_candidate_batch_id": batch.batch_id,
            "agent_paper_formal_model_config_id": model.id,
            "agent_daily_budget_usd": LIMIT,
            "openai_reasoning_model": ASTRA_MODEL,
            "openai_extraction_model": ASTRA_MODEL,
        }
    )
    factory.configure(info={"engine_settings": settings})
    async with factory.begin() as db:
        projection = await load_paper_projection(db, account_id=authority.account_id, as_of=SLOT)
        await approve_initial_target_projection(
            db,
            account_id=authority.account_id,
            projection_as_of=SLOT,
            expected_projection_hash=projection.projection_hash,
            approved_by="controlled-fixture-user",
            approved_at=SLOT,
            idempotency_key="controlled-initial-baseline",
        )
        # As on the incident day, failed quotes do not even create a budget scope.
        assert await routine_budget.scope(db, SLOT.date()) is None
    return settings, batch


async def _scheduled(factory, clock, authority, batch, formal, case):
    if case == "missing":
        return None
    source = dict(formal)
    key = "different-caller" if case == "wrong_key" else f"agent-paper-loop:{SLOT.isoformat()}"
    async with factory.begin() as db:
        if case == "wrong_batch":
            other = await create_agent_paper_candidate_batch(
                db,
                account_id=authority.account_id,
                universe_snapshot_id=authority.universe_snapshot_id,
                instrument_ids=batch.instrument_ids[:2],
                idempotency_key="different-batch",
                created_at=clock.now(),
            )
            source["candidate_batch_id"] = other.batch_id
        ticket = await agent_cycle.reserve_schwab_agent_paper_trigger(
            db,
            account_id=authority.account_id,
            now=clock.now(),
            client_idempotency_key=key,
            **source,
        )
    if case == "pending":
        return ticket.claim_id
    if case in {"empty_cycle", "uncalled"}:
        prior_at = PREVIOUS if case == "uncalled" else SLOT + timedelta(seconds=5)
        async with factory.begin() as db:
            await clock.set(db, prior_at)
    async with factory.begin() as db:
        if case in {"empty_cycle", "uncalled"}:
            # In the empty cycle the candidate evidence is only available later.
            prior = await agent_cycle.start_schwab_agent_paper_cycle(
                db,
                authority=authority.model_copy(update={"decision_time": prior_at}),
                decision_slot_at=SLOT,
                idempotency_key=key,
                daily_limit_usd=LIMIT,
                requested_instrument_ids=batch.instrument_ids,
                platform_credential=credential_for_preparation(db.info["engine_settings"]),
                **source,
            )
            if case == "uncalled":
                assert prior.status == "researching" and len(prior.research_run_ids) == 3, prior
            else:
                assert prior.status == "unavailable" and not prior.research_run_ids
            await agent_cycle.finish_schwab_agent_paper_trigger(
                db, reservation=ticket, result=prior
            )
        else:
            await agent_cycle.finish_schwab_agent_paper_trigger(
                db,
                reservation=ticket,
                error_code="AGENT_PAPER_TRIGGER_FAILED"
                if case == "unknown"
                else "SCHWAB_L1_INCOMPLETE",
            )
    if case == "uncalled":
        await _close_unstarted_pool(factory, authority, prior)
    return ticket.claim_id


async def _close_unstarted_pool(factory, authority, prior):
    async with factory() as db:
        settings = db.info["engine_settings"]
        job_id = await db.scalar(
            text("SELECT job_id FROM research_stage_route WHERE scope_id=:cycle"),
            {"cycle": prior.cycle_id},
        )
        assert await _shared_daily_budget_used(db, business_date=SLOT.date()) == 3 * Decimal(
            "8.48768"
        )
    await close_capacity_rejected_cycle_once(
        settings,
        account_id=authority.account_id,
        cycle_id=prior.cycle_id,
        job_id=job_id,
        code="PLATFORM_HTTP_CREDENTIAL_CHANGED",
    )
    async with factory() as db:
        assert set(
            await db.scalars(
                text(
                    "SELECT c.run_id FROM routine_budget_credits c "
                    "JOIN agent_daily_budget_reservations b ON b.run_id=c.run_id "
                    "JOIN agent_research_runs r ON r.id=c.run_id "
                    "WHERE b.state='released' AND r.input_tokens=0 "
                    "AND r.output_tokens=0 AND r.settled_cost_usd=0"
                )
            )
        ) == set(prior.research_run_ids)
        assert not await db.scalar(text("SELECT count(*) FROM research_stage_authorization"))
        probe = text("""SELECT routine_budget_uncalled(id,:cycle,clock_timestamp())
                        FROM routine_budget_scopes""")
        params = {"cycle": prior.cycle_id}
        assert await db.scalar(probe, params) is True
        # A zero balance cannot substitute for a consumed, matching lease.
        with pytest.raises(IntegrityError, match="job lease heartbeat is inconsistent"):
            async with db.begin_nested():
                await db.execute(
                    text("UPDATE job_leases SET worker_id='different-worker' WHERE job_id=:job"),
                    {"job": job_id},
                )
        assert await _shared_daily_budget_used(db, business_date=SLOT.date()) == 0
        # The original closing evidence did not exist when the job was still open.
        assert (
            await db.scalar(
                text("""SELECT routine_budget_uncalled(g.id,:cycle,
                        j.finished_at-interval '1 microsecond')
                    FROM routine_budget_scopes g JOIN jobs j ON j.id=:job"""),
                params | {"job": job_id},
            )
            is False
        )


async def _manual(factory, clock, authority, batch, formal, case):
    async with factory.begin() as db:
        assert await _shared_daily_budget_used(db, business_date=SLOT.date()) == 0
        assert await db.scalar(text("SELECT count(*) FROM agent_paper_cycles")) == int(
            case in {"empty_cycle", "uncalled"}
        )
        assert await db.scalar(text("SELECT count(*) FROM agent_research_runs")) == (
            3 if case == "uncalled" else 0
        )
        await clock.set(db, SLOT + timedelta(minutes=5, seconds=1))
    async with factory.begin() as db:
        request = await manual_request.admit_manual_request(
            db,
            account_id=authority.account_id,
            batch_id=batch.batch_id,
            model_config_id=formal["formal_model_config_id"],
            mode="research_and_paper",
            idempotency_key="manual-after-scheduled-failure",
            runtime_mode="responses",
            daily_limit_usd=LIMIT,
        )
    async with factory.begin() as db:
        _, claimed = await manual_request.claim_manual_request(db, request_id=request.request_id)
        assert claimed
        execution = await start_preparation_execution(
            db, request_id=request.request_id, revision="d" * 40
        )
    async with factory.begin() as db:
        await begin_preparation_effects(db, request_id=request.request_id, execution_id=execution)
    return dict(
        account_id=authority.account_id,
        client_idempotency_key=f"manual-entry:{request.request_id}",
        trigger_mode="manual",
        manual_request_id=request.request_id,
        manual_execution_id=execution,
        **formal,
    )


async def _source(db, cycle_id):
    return await db.scalar(
        text(
            "SELECT public.routine_budget_successor_source(id,:cycle,true) "
            "FROM routine_budget_scopes WHERE budget_day=:day"
        ),
        {"day": SLOT.date(), "cycle": cycle_id},
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "failed",
        "empty_cycle",
        "uncalled",
        "unknown",
        "missing",
        "pending",
        "wrong_key",
        "wrong_batch",
        "prior_hold",
    ],
)
async def test_failed_slot_manual_successor(migrated_database_url, monkeypatch, case):
    clock = DisposableClock(migrated_database_url)
    url = clock.uncached_url(migrated_database_url)
    settings = EngineSettings(database_url=url, agent_runtime_mode="codex_sdk")
    await prepare_database(settings, **OPTIONS)
    engine, factory, authority, manifest = await seed_normal_path(
        url,
        monkeypatch,
        candidate_instruments=INSTRUMENTS,
        decision_time=PREVIOUS if case == "uncalled" else DECISION,
    )
    try:
        settings, batch = await _configure(
            factory, clock, settings, authority, manifest, monkeypatch
        )
        formal = dict(
            candidate_batch_id=batch.batch_id,
            formal_stage_capacity=True,
            formal_model_config_id=settings.agent_paper_formal_model_config_id,
        )
        source = await _scheduled(factory, clock, authority, batch, formal, case)
        authority = authority.model_copy(update={"decision_time": DECISION})
        if case in {"unknown", "pending"}:
            with pytest.raises(ValueError, match="MANUAL_PREPARATION_ACK_BLOCKED"):
                await _manual(factory, clock, authority, batch, formal, case)
            async with factory() as db:
                assert not await db.scalar(text("SELECT count(*) FROM routine_budget_credits"))
                assert await _shared_daily_budget_used(db, business_date=SLOT.date()) == 0
            return
        request = await _manual(factory, clock, authority, batch, formal, case)
        async with factory.begin() as db:
            ticket = await agent_cycle.reserve_schwab_agent_paper_trigger(
                db, now=clock.now(), **request
            )
        async with factory.begin() as db:
            await clock.set(db, DECISION)
        if case == "prior_hold":
            # A different obligation has already consumed more than the 0.5616 slack.
            async def occupied(db, *, business_date):
                return Decimal("0.57") + await _shared_daily_budget_used(
                    db, business_date=business_date
                )

            monkeypatch.setattr(routine_budget, "_shared_daily_budget_used", occupied)
        eligible = case in {"failed", "empty_cycle", "uncalled"}
        async with factory.begin() as db:
            result = await agent_cycle.start_schwab_agent_paper_cycle(
                db,
                authority=authority,
                decision_slot_at=ticket.decision_slot_at,
                idempotency_key=request["client_idempotency_key"],
                daily_limit_usd=LIMIT,
                requested_instrument_ids=batch.instrument_ids,
                platform_credential=credential_for_preparation(settings),
                manual_request_id=ticket.manual_request_id,
                manual_execution_id=ticket.manual_execution_id,
                **formal,
            )
            failure = await db.scalar(
                text(
                    "SELECT fact_ids->>'failure_code' FROM agent_paper_cycle_events "
                    "WHERE cycle_id=:cycle AND result_code='RESEARCH_ADMISSION_UNAVAILABLE'"
                ),
                {"cycle": result.cycle_id},
            )
            if eligible:
                assert result.status == "researching", failure
                assert len(result.research_run_ids) == len(batch.instrument_ids)
            else:
                assert result.status == "unavailable"
                assert failure == "ROUTINE_NATURAL_BUDGET_PROTECTED"
            # Preparation can use provisional funds. The committed-owner check cannot.
            assert await _source(db, result.cycle_id) is None
            if eligible:
                with pytest.raises(DBAPIError, match="ROUTINE_BUDGET_SUCCESSOR_UNPROVEN"):
                    async with db.begin_nested():
                        await db.execute(
                            text("SET CONSTRAINTS routine_successor_complete IMMEDIATE")
                        )
            await agent_cycle.finish_schwab_agent_paper_trigger(
                db, reservation=ticket, result=result
            )
        async with factory.begin() as db:
            g = await routine_budget.scope(db, SLOT.date())
            if not eligible:
                assert g is None
                assert await db.scalar(text("SELECT count(*) FROM routine_budget_successions")) == 0
                assert await db.scalar(text("SELECT count(*) FROM routine_budget_credits")) == 0
                assert await _shared_daily_budget_used(db, business_date=SLOT.date()) == 0
                return
            assert g["day_is_session"] and g["slot"] == SLOT
            assert g["maximum"] == Decimal("8.48768") and g["daily_limit"] == LIMIT
            left, recorded = await routine_budget.remaining(db, g, now=clock.now())
            assert await _source(db, result.cycle_id) == source
            assert (
                await db.execute(
                    text(
                        "SELECT budget_day,scope_id,source_claim_id,manual_claim_id,cycle_id "
                        "FROM routine_budget_successions"
                    )
                )
            ).one() == (SLOT.date(), g["id"], source, ticket.claim_id, result.cycle_id)
            for claim_id in (source, ticket.claim_id):
                with pytest.raises(DBAPIError, match="ROUTINE_BUDGET_CLAIM_IMMUTABLE"):
                    async with db.begin_nested():
                        await db.execute(
                            text(
                                "UPDATE idempotency_records SET response_payload='{}' WHERE id=:id"
                            ),
                            {"id": claim_id},
                        )
            replay = await agent_cycle.reserve_schwab_agent_paper_trigger(
                db, now=clock.now(), **request
            )
            assert replay.replay and replay.replay.cycle_id == result.cycle_id
            assert left == {"synthesis", "increment"}
            assert recorded == {f"research:{i}" for i in batch.instrument_ids}
            assert (
                await _shared_daily_budget_used(db, business_date=SLOT.date()) == 3 * g["maximum"]
            )
            await _check_credit_ownership(db, result, case == "uncalled")
            with pytest.raises(BudgetExhausted, match="ROUTINE_NATURAL_BUDGET_PROTECTED"):
                await routine_budget.require_capacity(
                    db,
                    kind="research",
                    run_id=result.research_run_ids[0],
                    now=clock.now(),
                    daily_limit_usd=LIMIT,
                    amount=g["maximum"],
                )
            with pytest.raises(IntegrityError, match="routine_budget_successions_pkey"):
                async with db.begin_nested():
                    await db.execute(
                        text(
                            "INSERT INTO routine_budget_successions "
                            "SELECT * FROM routine_budget_successions"
                        )
                    )
        if case == "uncalled":
            with pytest.raises(DBAPIError, match="ROUTINE_BUDGET_SUCCESSOR_DOWNGRADE_FORBIDDEN"):
                await asyncio.to_thread(
                    command.downgrade, Config("engine/alembic.ini"), "0168_formal_manifest"
                )
        if case in {"failed", "uncalled"}:
            await _admit_synthesis(factory, settings, clock, result, monkeypatch)
    finally:
        await engine.dispose()


async def _check_credit_ownership(db, result, replacement):
    old = set(await db.scalars(text("SELECT run_id FROM routine_budget_credits")))
    new = set(await db.scalars(text("SELECT run_id FROM routine_budget_replacements")))
    assert len(old) == 3 and old.isdisjoint(new)
    if replacement:
        assert new == set(result.research_run_ids)
        assert old == set(
            await db.scalars(
                text("SELECT run_id FROM agent_daily_budget_reservations WHERE state='released'")
            )
        )
    else:
        assert not new and old == set(result.research_run_ids)
    assert set(
        await db.scalars(
            text(
                "SELECT r.run_id FROM research_stage_route r "
                "JOIN agent_daily_budget_reservations b ON b.run_id=r.run_id "
                "WHERE r.scope_id=:cycle AND b.state='reserved'"
            ),
            {"cycle": result.cycle_id},
        )
    ) == set(result.research_run_ids)
    # A new run ID cannot borrow a research task again, even through raw SQL.
    table = "routine_budget_replacements" if replacement else "routine_budget_credits"
    with pytest.raises(IntegrityError, match=f"{table}_pkey"):
        async with db.begin_nested():
            await db.execute(
                text(
                    f"INSERT INTO {table} (budget_day,scope_id,task,run_id,maximum) "
                    "SELECT budget_day,scope_id,task,gen_random_uuid(),maximum "
                    f"FROM {table} LIMIT 1"
                )
            )


async def _admit_synthesis(factory, settings, clock, result, monkeypatch):
    from integration.test_sol_native_stage_pg import install_sol_http
    from nexus import worker

    class TradingClock:
        @staticmethod
        def now(tz):
            return clock.now().astimezone(tz)

    monkeypatch.setattr(worker, "datetime", TradingClock)
    monkeypatch.setattr(worker, "_ONCE_STARTED_AT", clock.now())
    calls, clients = install_sol_http(monkeypatch, None, expected_model=ASTRA_MODEL)
    async with factory() as db:
        jobs = tuple(
            await db.scalars(
                text("SELECT job_id FROM research_stage_route WHERE scope_id=:cycle"),
                {"cycle": result.cycle_id},
            )
        )
    for job in jobs:
        assert await worker.run_agent_worker_once(
            settings, job_ids=(job,), formal_stage_capacity=True
        )
    assert calls == ["research", "critique", "synthesis"] * 3
    assert all(client.is_closed for client in clients)
    async with factory.begin() as db:
        synthesis = await agent_cycle.resume_schwab_agent_paper_cycle(
            db,
            cycle_id=result.cycle_id,
            idempotency_key="prepare-portfolio",
            daily_limit_usd=LIMIT,
            formal_stage_capacity=True,
            now=await db.scalar(text("SELECT clock_timestamp()")),
        )
        assert synthesis.result_code == "PORTFOLIO_SYNTHESIS_PENDING", synthesis
    async with factory() as db:
        guard = await routine_budget.scope(db, SLOT.date())
        left, recorded = await routine_budget.remaining(db, guard, now=clock.now())
        assert left == {"increment"} and "synthesis" in recorded
        assert (
            await db.scalar(
                text(
                    "SELECT r.cycle_id FROM agent_portfolio_synthesis_runs r "
                    "JOIN routine_budget_credits c ON c.run_id=r.id AND c.task='synthesis'"
                )
            )
            == result.cycle_id
        )
