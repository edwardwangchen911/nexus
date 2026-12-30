"""The scheduled SDK channel gets one UTC owner and no spend authority."""

import asyncio
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from alembic import command
from alembic.config import Config
from helpers.durable_test_clock import DisposableClock
from helpers.paper_batch import CALENDAR_ID
from integration import test_candidate_multistock_path as candidates
from nexus.agents.astra_sdk_profile import SDK_ASTRA_MODEL, register_sdk_astra_profile
from nexus.agents.budget import BudgetExhausted
from nexus.agents.persistence import _shared_daily_budget_used
from nexus.monitoring.auto_increment_policy import enable_scope
from nexus.paper import agent_cycle, routine_budget, sdk_astra_budget
from nexus.paper.single_sol_compat import inspect_service_budget_scope
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
from nexus.persistence.session import session_factory
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession


async def _paid_profile(db, monkeypatch):
    from nexus.agents.astra_profile import register_astra_profile
    from nexus.ops import sol_pricing_refresh
    from unit.agents.test_pricing_context import CACHED

    async def document():
        return CACHED

    with monkeypatch.context() as patch:
        patch.setattr(sol_pricing_refresh, "_read_official_document", document)
        assert (await sol_pricing_refresh._check_due_price(db))["status"] == "verified"
    return await register_astra_profile(db)


async def prepare_sdk_astra_slot(
    url, monkeypatch, *, entitled=True, paid_first=False, sdk_stack=None, count=3, check_paid=None
):
    """Prepare formal Jobs in a disposable DB. Never execute a model."""
    clock = DisposableClock(url)
    controlled = DisposableClock.uncached_url(url)
    normal_scalar = AsyncSession.scalar
    captured = {}

    class Prepared(BaseException):
        pass

    async def schedule(db, **kwargs):
        at = kwargs["decision_slot_at"]
        monkeypatch.setattr(AsyncSession, "scalar", normal_scalar)
        # Keep the model row's creation within this fixture's original UTC slot.
        model = await register_sdk_astra_profile(db)
        await db.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
        await db.execute(text("SET CONSTRAINTS ALL DEFERRED"))
        await clock.set(db, at, running=True, refresh_defaults=True)
        # The stopped-monitor gate requires the local SDK identity even when
        # pytest itself runs with NEXUS_ENV=test. Keep the disposable URL and
        # the controlled SDK transport, with no provider or paid fallback.
        settings = EngineSettings(
            database_url=controlled,
            environment=Environment.DEVELOPMENT,
            agent_runtime_mode="codex_sdk",
            openai_api_key=None,
            provider_jobs_enabled=False,
        ).model_copy(
            update={
                "agent_paper_account_id": kwargs["authority"].account_id,
                "agent_paper_candidate_batch_id": kwargs["candidate_batch_id"],
                "agent_paper_formal_model_config_id": model.id,
                "agent_daily_budget_usd": Decimal(43),
                "openai_reasoning_model": SDK_ASTRA_MODEL,
                "openai_extraction_model": SDK_ASTRA_MODEL,
            }
        )
        db.info["engine_settings"] = settings
        ny = ZoneInfo("America/New_York")
        next_day = at.astimezone(ny).date() + timedelta(days=1)
        while next_day.weekday() >= 5:
            next_day += timedelta(days=1)
        midnight = datetime.combine(next_day, datetime.min.time(), tzinfo=ny)
        db.add(
            ExchangeCalendarSessionRecord(
                calendar_authority_id=CALENDAR_ID,
                session=next_day,
                decision_at=midnight.replace(hour=16),
                market_open_at=midnight.replace(hour=9, minute=30),
                market_close_at=midnight.replace(hour=16),
            )
        )
        await db.flush()
        await enable_scope(
            db,
            account_id=settings.agent_paper_account_id,
            candidate_batch_id=settings.agent_paper_candidate_batch_id,
        )
        if entitled:
            if sdk_stack is None:
                monkeypatch.setattr(sdk_astra_budget, "_read_subscription", lambda *_: "a" * 64)
            else:
                _controlled_astra_client(monkeypatch, clock, *sdk_stack)
            # Even a fully entitled preview cannot create an SDK day.
            with pytest.raises(BudgetExhausted, match="ROUTINE_BUDGET_CURRENT_SCOPE_REQUIRED"):
                await routine_budget.ensure_scope(db, now=clock.now(), daily_limit_usd=Decimal(43))
            assert await routine_budget.scope(db, at.date()) is None
            # A caller claiming to reserve without a matching owner cannot bind
            # the day either. Force the deferred PostgreSQL guard inside a savepoint.
            with pytest.raises(DBAPIError, match="SDK_ASTRA_BUDGET_UNPROVEN"):
                async with db.begin_nested():
                    await routine_budget.ensure_scope(
                        db, now=clock.now(), daily_limit_usd=Decimal(43), reserving=True
                    )
                    await db.execute(text("SET CONSTRAINTS sdk_astra_budget_complete IMMEDIATE"))
            assert await routine_budget.scope(db, at.date()) is None
        if paid_first:
            paid = await _paid_profile(db, monkeypatch)
            db.info["engine_settings"] = settings.model_copy(
                update={
                    "agent_runtime_mode": AgentRuntimeMode.RESPONSES,
                    "agent_paper_formal_model_config_id": paid.id,
                }
            )
            guard = await routine_budget.ensure_scope(
                db, now=clock.now(), daily_limit_usd=Decimal(43)
            )
            assert guard["maximum"] == paid.worst_case_cost_usd > 0
            if check_paid is not None:
                await check_paid(db, guard, clock.now())
                captured.update(settings=db.info["engine_settings"], result=None)
                raise Prepared()
            db.info["engine_settings"] = settings
        ticket = await agent_cycle.reserve_schwab_agent_paper_trigger(
            db,
            account_id=settings.agent_paper_account_id,
            client_idempotency_key="sdk-astra-natural-slot",
            now=at,
            candidate_batch_id=settings.agent_paper_candidate_batch_id,
            formal_stage_capacity=True,
            formal_model_config_id=model.id,
        )
        result = await agent_cycle.start_schwab_agent_paper_cycle(
            db, **(kwargs | {"formal_model_config_id": model.id, "daily_limit_usd": Decimal(43)})
        )
        await agent_cycle.finish_schwab_agent_paper_trigger(db, reservation=ticket, result=result)
        captured.update(settings=settings, result=result)
        await db.commit()
        raise Prepared()

    monkeypatch.setattr(candidates, "start_schwab_agent_paper_cycle", schedule)
    with pytest.raises(Prepared):
        await candidates.test_fresh_multistock_candidate_cycle_freezes_native_jobs(
            controlled,
            monkeypatch,
            count=count,
            trade=False,
            profile="formal_v11",
            monitoring=sdk_stack is not None,
            monitoring_threshold="100000",
        )
    return captured["settings"], captured["result"], clock


@pytest.mark.asyncio
@pytest.mark.parametrize("entitled,paid_first", [(False, False), (True, False), (True, True)])
async def test_sdk_day_requires_included_subscription_and_real_scheduled_tasks(
    migrated_database_url, monkeypatch, entitled, paid_first
):
    settings, result, clock = await prepare_sdk_astra_slot(
        migrated_database_url, monkeypatch, entitled=entitled, paid_first=paid_first
    )
    factory = session_factory(settings)
    try:
        async with factory.begin() as db:
            day = clock.now().date()
            guard = await routine_budget.scope(db, day)
            assert await db.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 0
            assert await _shared_daily_budget_used(db, business_date=day) == 0
            if not entitled or paid_first:
                if paid_first:
                    assert guard["maximum"] > 0 and guard["daily_limit"] == 43
                    assert guard["model_id"] != settings.agent_paper_formal_model_config_id
                    with pytest.raises(ValueError, match="ROUTINE_BUDGET_MODEL_CHANGED"):
                        await inspect_service_budget_scope(db, settings, now=clock.now())
                    db.info["engine_settings"] = settings.model_copy(
                        update={"agent_paper_formal_model_config_id": guard["model_id"]}
                    )
                    with pytest.raises(BudgetExhausted, match="ROUTINE_BUDGET_MODEL_CHANGED"):
                        await routine_budget.require_new_send(db, business_date=day, read_only=True)
                    await _reject_channel_change(
                        db, settings.agent_paper_formal_model_config_id, Decimal(0)
                    )
                else:
                    assert guard is None
                assert (
                    await db.scalar(
                        text("""SELECT count(*) FROM agent_paper_cycle_events
                    WHERE fact_ids->>'failure_code'=:reason"""),
                        {
                            "reason": "ROUTINE_BUDGET_MODEL_CHANGED"
                            if paid_first
                            else "ASTRA_SUBSCRIPTION_UNCONFIRMED"
                        },
                    )
                    == 1
                )
                assert result.status != "researching"
                for table in (
                    "routine_budget_credits",
                    "agent_daily_budget_reservations",
                    "agent_research_runs",
                    "research_stage_route",
                ):
                    assert await db.scalar(text(f"SELECT count(*) FROM {table}")) == 0
                return
            assert result.status == "researching", result
            assert guard["maximum"] == 0 and guard["daily_limit"] == 43
            assert (
                guard["sequence"] == 1
                and guard["model_id"] == settings.agent_paper_formal_model_config_id
            )
            assert (
                await db.scalar(
                    text("""SELECT count(*) FROM research_stage_route rt
                JOIN agent_daily_budget_reservations r ON r.run_id=rt.run_id
                JOIN routine_budget_credits c ON c.run_id=rt.run_id
                WHERE rt.kind='formal' AND rt.platform_binding IS NULL AND rt.scope_id=:cycle
                  AND r.reserved_usd=0 AND r.state='reserved' AND c.maximum=0"""),
                    {"cycle": result.cycle_id},
                )
                == 3
            )
            remaining, recorded = await routine_budget.remaining(db, guard, now=clock.now())
            assert remaining == {"synthesis", "increment"} and len(recorded) == 3
            assert (
                await sdk_astra_budget.closed_sdk_settlements(
                    db, set(result.research_run_ids), now=clock.now()
                )
                == set()
            )
            paid = await _paid_profile(db, monkeypatch)
            await _reject_channel_change(db, paid.id, paid.worst_case_cost_usd)
            assert await inspect_service_budget_scope(db, settings, now=clock.now()) == {
                "status": "routine",
                "remaining_obligations": 2,
            }
            api = settings.model_copy(
                update={
                    "agent_runtime_mode": AgentRuntimeMode.RESPONSES,
                    "agent_paper_formal_model_config_id": paid.id,
                }
            )
            with pytest.raises(ValueError, match="ROUTINE_BUDGET_MODEL_CHANGED"):
                await inspect_service_budget_scope(db, api, now=clock.now())
            assert (
                await db.scalar(
                    text("""SELECT count(*) FROM audit_events
                WHERE action='research.routine_budget.sdk_subscription'
                AND payload->>'proof_sha256'=:proof"""),
                    {"proof": "a" * 64},
                )
                == 1
            )
        async with factory.begin() as db:
            await routine_budget.require_new_send(db, business_date=day, read_only=True)
        monkeypatch.setattr(sdk_astra_budget, "_read_subscription", lambda *_: None)
        async with factory.begin() as db:
            with pytest.raises(BudgetExhausted, match="ASTRA_SUBSCRIPTION_UNCONFIRMED"):
                await routine_budget.require_new_send(db, business_date=day, read_only=True)
        with pytest.raises(DBAPIError, match="SDK_ASTRA_BUDGET_DOWNGRADE_FORBIDDEN"):
            await asyncio.to_thread(
                command.downgrade, Config("engine/alembic.ini"), "0161_sdk_astra_output"
            )
    finally:
        await factory.kw["bind"].dispose()


async def _reject_channel_change(db, model_id, maximum):
    with pytest.raises(DBAPIError, match="ROUTINE_BUDGET_SCOPE_INVALID"):
        async with db.begin_nested():
            await db.execute(
                text("""
                INSERT INTO routine_budget_scopes(
                    id,budget_day,sequence,previous_id,account_id,batch_id,policy_id,model_id,
                    calendar_id,slot,created_at,day_is_session,daily_limit,maximum)
                SELECT gen_random_uuid(),budget_day,sequence+1,id,account_id,batch_id,policy_id,
                    :model,calendar_id,slot,clock_timestamp(),day_is_session,daily_limit,:maximum
                FROM routine_budget_scopes
            """),
                {"model": model_id, "maximum": maximum},
            )
    assert await db.scalar(text("SELECT count(*) FROM routine_budget_scopes")) == 1


def _controlled_astra_client(monkeypatch, clock, stack, portfolio, missing_usage=False):
    from pathlib import Path
    from time import monotonic
    from types import SimpleNamespace

    from nexus.agents import astra_sdk_runtime, codex_sdk

    create = codex_sdk.AsyncCodex
    assert create.__module__ == "helpers.formal_sdk"
    monkeypatch.setenv("CODEX_HOME", "/synthetic/no-login")
    monkeypatch.setattr(
        astra_sdk_runtime,
        "time",
        SimpleNamespace(time=lambda: clock.now().timestamp(), monotonic=monotonic),
    )
    at = clock.now()
    confirmation = astra_sdk_runtime.NoReloadConfirmation(at, at + timedelta(hours=1), True)
    stack.enter_context(astra_sdk_runtime.no_reload_scope(confirmation))

    def allowance_receipt():
        now = clock.now().timestamp()
        return astra_sdk_runtime._Allowance(now, now + 300, monotonic() + 300)

    stack.enter_context(astra_sdk_runtime.subscription_scope(allowance_receipt()))

    sent = 0

    def wrapped(config):
        client = create(config)
        client._client._sync._coerce_notification = lambda *_: None
        client.account.return_value.account.root.plan_type = "pro"
        return client

    async def start(client, *_):
        thread = await client.thread_start()
        send = thread.run.side_effect

        async def reply(wire, **kwargs):
            nonlocal sent
            sent += 1
            observe = client._client._sync._coerce_notification
            observe("turn/started", {"turn": {"id": "synthetic"}})
            if portfolio:
                result = thread.run.return_value
                result.final_response = portfolio.pop()
                result.usage.total.input_tokens = 100
                result.usage.total.output_tokens = 100
            else:
                result = await send(wire, **kwargs)
            if sent == missing_usage:
                result.usage = None
            else:
                observe("thread/tokenUsage/updated", {"turnId": "synthetic"})
            observe("turn/completed", {"turn": {"id": "synthetic", "status": "completed"}})
            return result

        thread.run.side_effect = reply
        return thread

    async def allowance(client, plan, *, account=None):
        assert plan == "pro"
        return allowance_receipt()

    monkeypatch.setattr(codex_sdk, "AsyncCodex", wrapped)
    monkeypatch.setattr(astra_sdk_runtime, "verified_runtime", lambda: Path("/synthetic/no-cli"))
    monkeypatch.setattr(astra_sdk_runtime, "validate_config", lambda *_: None)
    monkeypatch.setattr(astra_sdk_runtime, "start_thread", start)
    monkeypatch.setattr(astra_sdk_runtime, "read_allowance", allowance)


@pytest.mark.asyncio
async def test_three_sdk_workers_and_one_synthesis_share_one_day(
    migrated_database_url, monkeypatch
):
    """Exercise five natural obligations and all 13 fenced turns with synthetic SDK replies."""
    from contextlib import ExitStack

    from nexus.agents import astra_sdk_synthesis
    from nexus.agents.research_stages import astra_send

    checks = []
    original = astra_send.recheck_sdk_dispatch

    def track(kind):
        async def check(db, *, account):
            assert account == db.info["engine_settings"].agent_paper_account_id
            await original(db, account=account)
            checks.append(kind)

        return check

    monkeypatch.setattr(astra_send, "recheck_sdk_dispatch", track("stage"))
    monkeypatch.setattr(astra_sdk_synthesis, "recheck_sdk_dispatch", track("portfolio"))
    with ExitStack() as stack:
        await _run_scheduled_workers(migrated_database_url, monkeypatch, stack)
    assert checks == ["stage"] * 9 + ["portfolio"] + ["stage"] * 3


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_stage", [1, 2, 3])
async def test_missing_usage_is_unsettled_even_with_zero_api_dollars(
    migrated_database_url, monkeypatch, missing_stage
):
    from contextlib import ExitStack

    with ExitStack() as stack:
        await _run_scheduled_workers(
            migrated_database_url, monkeypatch, stack, missing_usage=missing_stage
        )


def _research_only_claim(monkeypatch, settings, at):
    """Model the host receipt only. Real Job locks, history and SDK fences still run."""
    from uuid import uuid4

    from nexus.paper import host_probe_state as host

    state = host.ResearchOnlyState(
        worker="synthetic",
        started=at.isoformat(),
        version="synthetic",
        consecutive=0,
        total=0,
        reason="RESEARCH_ONLY_ACTIVE",
        stage="research_only_startup",
        stage_ms=0,
        elapsed_ms=0,
        operation_id=str(uuid4()),
        recorded_at=at.isoformat(),
        clean_stop="1" * 64,
        source_hold="2" * 64,
        sealed_history="3" * 64,
        notifications_allowed=False,
    )
    bindings = []

    async def latest(db, account_id, **kwargs):
        assert account_id == settings.agent_paper_account_id
        return state

    async def verify(db, receipt, **kwargs):
        assert receipt == state
        bindings.append(receipt.operation_id)

    monkeypatch.setattr(host, "latest_probe_state", latest)
    monkeypatch.setattr(host, "verify_research_only_binding", verify)
    return bindings


async def _run_scheduled_workers(url, monkeypatch, stack, *, missing_usage=False):
    from integration.test_portfolio_synthesis_persistence_pg import synthesis_intent
    from nexus import worker
    from nexus.agents import codex_sdk, codex_staged, portfolio_synthesis_worker
    from nexus.persistence.models.agents import AgentPortfolioSynthesisRunRecord
    from sqlalchemy import select

    portfolio = []
    settings, result, clock = await prepare_sdk_astra_slot(
        url, monkeypatch, sdk_stack=(stack, portfolio, missing_usage)
    )
    assert result.status == "researching"
    bindings = _research_only_claim(monkeypatch, settings, clock.now())

    class TestClock(datetime):
        @classmethod
        def now(cls, tz=None):
            at = clock.now()
            return at if tz is None else at.astimezone(tz)

    monkeypatch.setattr(worker, "datetime", TestClock)
    factory = session_factory(settings)
    simulated = codex_staged.invoke_codex
    assert simulated.__module__ == candidates.__name__
    requests = []

    async def research_reply(payload, **kwargs):
        assert kwargs["sdk_model"] == SDK_ASTRA_MODEL
        requests.append(payload["stage"])
        return await simulated(payload, **kwargs)

    monkeypatch.setattr(codex_staged, "invoke_codex", research_reply)
    try:
        async with factory.begin() as db:
            job_ids = list(
                await db.scalars(text("SELECT job_id FROM research_stage_route ORDER BY run_id"))
            )
            assert len(job_ids) == 3
        for job_id in job_ids:
            assert await worker.run_agent_worker_once(
                settings, job_ids=(job_id,), formal_stage_capacity=True
            )
            async with factory() as db:
                job = (
                    await db.execute(
                        text("SELECT status,last_error_code FROM jobs WHERE id=:job"),
                        {"job": job_id},
                    )
                ).one()
                if missing_usage:
                    assert job.status == "failed", job
                    assert requests == ["research", "critique", "synthesis"][:missing_usage]
                    hold = (
                        await db.execute(
                            text("""
                        SELECT b.run_id,b.state,b.reserved_usd,b.settled_usd,t.known
                        FROM agent_daily_budget_reservations b
                        JOIN research_stage_terminal t ON t.run_id=b.run_id
                    """)
                        )
                    ).one()
                    assert hold.state == "reserved" and hold.reserved_usd == 0
                    assert hold.settled_usd is None and hold.known is False
                    assert not await sdk_astra_budget.closed_sdk_settlements(
                        db, {hold.run_id}, now=clock.now()
                    )
                else:
                    assert job.status == "succeeded", job
            assert not await worker.run_agent_worker_once(
                settings, job_ids=(job_id,), formal_stage_capacity=True
            )
            if missing_usage:
                await _check_stopped_monitor(
                    factory, settings, clock, result, hold.run_id, monkeypatch
                )
                assert requests == ["research", "critique", "synthesis"][:missing_usage]
                return
        assert requests == ["research", "critique", "synthesis"] * 3
        async with factory.begin() as db:
            day = clock.now().date()
            guard = await routine_budget.scope(db, day)
            assert (await routine_budget.remaining(db, guard, now=clock.now()))[0] == {
                "synthesis",
                "increment",
            }
            pending = await agent_cycle.resume_schwab_agent_paper_cycle(
                db,
                cycle_id=result.cycle_id,
                idempotency_key="sdk-synthesis-ready",
                daily_limit_usd=Decimal(43),
                now=await db.scalar(text("SELECT clock_timestamp()")),
                formal_stage_capacity=True,
            )
            assert pending.result_code == "PORTFOLIO_SYNTHESIS_PENDING", await db.scalar(
                text(
                    "SELECT fact_ids->>'failure_code' FROM agent_paper_cycle_events "
                    "ORDER BY sequence DESC LIMIT 1"
                )
            )
            synth = await db.scalar(select(AgentPortfolioSynthesisRunRecord))
            assert synth.model_config_id == settings.agent_paper_formal_model_config_id
            intent = synthesis_intent(synth)
            synthesis_job = await db.scalar(
                text("SELECT id FROM jobs WHERE payload->>'run_id'=:run"), {"run": str(synth.id)}
            )

        async def portfolio_reply(payload, **kwargs):
            assert kwargs["sdk_model"] == SDK_ASTRA_MODEL
            requests.append("portfolio")
            portfolio.append(intent.model_dump_json())
            return await codex_sdk.invoke_codex_portfolio(payload, **kwargs)

        monkeypatch.setattr(portfolio_synthesis_worker, "invoke_codex_portfolio", portfolio_reply)
        assert await worker.run_portfolio_synthesis_worker_once(
            settings, job_ids=(synthesis_job,), formal_stage_capacity=True
        )
        async with factory.begin() as db:
            completed = await db.get(AgentPortfolioSynthesisRunRecord, synth.id)
            assert completed.status == "completed"
            assert completed.input_tokens == completed.output_tokens == 100
            assert completed.settled_cost_usd == 0
            guard = await routine_budget.scope(db, day)
            left, recorded = await routine_budget.remaining(db, guard, now=clock.now())
            assert left == {"increment"} and len(recorded) == 4
            assert await _shared_daily_budget_used(db, business_date=day) == 0
            assert await db.scalar(text("SELECT count(*) FROM routine_budget_scopes")) == 1
            assert (
                await db.scalar(
                    text(
                        "SELECT count(*) FROM agent_research_runs WHERE input_tokens=300 "
                        "AND output_tokens=300 AND settled_cost_usd=0"
                    )
                )
                == 3
            )
            assert requests == ["research", "critique", "synthesis"] * 3 + ["portfolio"]
            assert not portfolio
            decision = await agent_cycle.resume_schwab_agent_paper_cycle(
                db,
                cycle_id=result.cycle_id,
                idempotency_key="sdk-decision",
                daily_limit_usd=Decimal(43),
                now=await db.scalar(text("SELECT clock_timestamp()")),
                formal_stage_capacity=True,
            )
            assert decision.result_code == "NO_ORDER_REQUIRED", decision
            assert not decision.order_ids
        await _run_increment(factory, settings, clock)
        assert len(bindings) >= 13 and len(set(bindings)) == 1
        assert requests == ["research", "critique", "synthesis"] * 3 + [
            "portfolio",
            "research",
            "critique",
            "synthesis",
        ]
    finally:
        await factory.kw["bind"].dispose()


async def _check_stopped_monitor(factory, settings, clock, result, run_id, monkeypatch):
    from nexus.audit.service import append_audit_event
    from nexus.ops.astra_subscription import sdk_configured
    from nexus.paper.history_seal import _require_stopped_native_cycle_scope
    from nexus.paper.manual_request import inspect_recovery_terminal_holds

    assert sdk_configured(settings)
    account = settings.agent_paper_account_id
    async with factory.begin() as db:
        closed = await agent_cycle.resume_schwab_agent_paper_cycle(
            db,
            cycle_id=result.cycle_id,
            idempotency_key="sdk-closed-unknown",
            daily_limit_usd=Decimal(43),
            now=clock.now(),
            formal_stage_capacity=True,
        )
        assert closed.status == "unavailable", closed
        expires = await db.scalar(text("SELECT max(expires_at) FROM job_leases"))
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            await inspect_recovery_terminal_holds(
                db,
                account_id=account,
                now=clock.now(),
                read_only=False,
                _monitor_stopped_manual_execution=True,
            )
        await clock.set(db, max(clock.now(), expires) + timedelta(seconds=1))
    monkeypatch.setattr(sdk_astra_budget, "_read_subscription", lambda *_: None)
    for readonly in (True, False):
        async with factory.begin() as db:
            if readonly:
                await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            options = dict(
                account_id=account,
                now=clock.now(),
                read_only=readonly,
                _snapshot_observation=readonly,
            )
            with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                await _require_stopped_native_cycle_scope(
                    db, cycle_id=result.cycle_id, run_id=run_id, read_only=readonly
                )
            with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                await inspect_recovery_terminal_holds(db, **options)
            holds = await inspect_recovery_terminal_holds(
                db,
                **options,
                _monitor_stopped_manual_execution=True,
            )
            assert holds == (run_id,)
            assert await db.scalar(text("SELECT count(*) FROM agent_research_runs")) == 3
            assert (
                await db.scalar(
                    text("""
                SELECT count(*) FROM agent_daily_budget_reservations
                WHERE state='reserved' AND settled_usd IS NULL AND run_id=:run
            """),
                    {"run": run_id},
                )
                == 1
            )
    async with factory.begin() as db:
        with pytest.raises(BudgetExhausted, match="ASTRA_SUBSCRIPTION_UNCONFIRMED"):
            await routine_budget.require_new_send(
                db, business_date=clock.now().date(), read_only=True
            )
        paid = await _paid_profile(db, monkeypatch)
        api = settings.model_copy(
            update={
                "agent_runtime_mode": AgentRuntimeMode.RESPONSES,
                "agent_paper_formal_model_config_id": paid.id,
            }
        )
        with pytest.raises(ValueError, match="ROUTINE_BUDGET_MODEL_CHANGED"):
            await inspect_service_budget_scope(db, api, now=clock.now())
        await _reject_channel_change(db, paid.id, paid.worst_case_cost_usd)
        db.info["engine_settings"] = api
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            await inspect_recovery_terminal_holds(
                db,
                account_id=account,
                now=clock.now(),
                read_only=False,
                _monitor_stopped_manual_execution=True,
            )
    async with factory.begin() as db:
        # A later competing attestation is new evidence, never a second grant.
        guard = await routine_budget.scope(db, clock.now().date())
        await append_audit_event(
            db,
            actor_id="research-monitor",
            action="research.routine_budget.sdk_subscription",
            schema_version="sdk_astra_subscription_v1",
            occurred_at=guard["created_at"],
            payload={"scope_id": str(guard["id"]), "proof_sha256": "b" * 64},
        )
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            await inspect_recovery_terminal_holds(
                db,
                account_id=account,
                now=clock.now(),
                read_only=False,
                _monitor_stopped_manual_execution=True,
                _batch_research_history=True,
            )


async def _run_increment(factory, settings, clock):
    from time import monotonic

    from integration.test_monitor_increment_pg import append_fresh_inputs
    from nexus import worker
    from nexus.agents import astra_sdk_runtime
    from nexus.monitoring.admission import admit_trigger, finish_increment
    from nexus.monitoring.installation import install_plan_from_output
    from nexus.monitoring.observations import read_latest_price
    from nexus.monitoring.storage import record_check
    from nexus.persistence.models.agents import AgentResearchOutputRecord, AgentResearchRunRecord
    from nexus.persistence.models.monitoring import MonitorTrigger
    from nexus.persistence.models.runtime import JobLease
    from sqlalchemy import func, select

    account_id = settings.agent_paper_account_id
    async with factory() as db:
        output = await db.scalar(
            select(AgentResearchOutputRecord)
            .where(AgentResearchOutputRecord.status == "completed")
            .order_by(AgentResearchOutputRecord.id)
            .limit(1)
        )
        parent = await db.get(AgentResearchRunRecord, output.run_id)
        installed_at = clock.now()
    await append_fresh_inputs(factory, parent.instrument_id, installed_at)
    async with factory.begin() as db:
        plan = await install_plan_from_output(
            db,
            account_id=account_id,
            output_id=output.id,
            expected_predecessor_id=None,
            now=installed_at,
        )
        at = installed_at + timedelta(seconds=1)
        await record_check(
            db,
            plan_id=plan.id,
            scheduled_at=candidates.AT,
            checked_at=at,
            observation=await read_latest_price(db, instrument_id=parent.instrument_id, now=at),
        )
        later = max(at, await db.scalar(select(func.max(JobLease.expires_at)))) + timedelta(
            seconds=1
        )
        await clock.set(db, later)
    await append_fresh_inputs(factory, parent.instrument_id, later)
    at = clock.now().timestamp()
    with astra_sdk_runtime.subscription_scope(
        astra_sdk_runtime._Allowance(at, at + 300, monotonic() + 300)
    ):
        async with factory.begin() as db:
            trigger = (await db.scalars(select(MonitorTrigger))).one()
            member = await admit_trigger(
                db,
                account_id=account_id,
                trigger_id=trigger.id,
                candidate_batch_id=settings.agent_paper_candidate_batch_id,
                calendar_authority_id=CALENDAR_ID,
                model_config_id=settings.agent_paper_formal_model_config_id,
                daily_limit_usd=settings.agent_daily_budget_usd,
                daily_sdk_call_limit=settings.agent_monitor_daily_sdk_call_limit,
                now=clock.now(),
            )
        assert await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        assert not await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        async with factory.begin() as db:
            child = await db.get(AgentResearchRunRecord, member.run_id)
            assert child.status == "completed" and child.instrument_id == parent.instrument_id
            completed = await finish_increment(
                db, account_id=account_id, trigger_id=trigger.id, now=clock.now()
            )
            assert completed.status == "completed"
            day = clock.now().date()
            guard = await routine_budget.scope(db, day)
            left, recorded = await routine_budget.remaining(db, guard, now=clock.now())
            assert not left and len(recorded) == 5
            assert await _shared_daily_budget_used(db, business_date=day) == 0
            with pytest.raises(BudgetExhausted, match="ROUTINE_BUDGET_CREDIT_INVALID"):
                await routine_budget.require_capacity(
                    db,
                    kind="research",
                    run_id=member.run_id,
                    now=clock.now(),
                    daily_limit_usd=Decimal(43),
                    amount=Decimal(0),
                )
            assert await db.scalar(text("SELECT count(*) FROM routine_budget_credits")) == 5


@pytest.mark.asyncio
async def test_budget_migration_round_trip_restores_guard_bodies(migrated_database_url):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    cfg = Config("engine/alembic.ini")

    async def definitions():
        async with factory() as db:
            return dict(
                (
                    await db.execute(
                        text("""
                SELECT proname,pg_get_functiondef(oid)
                FROM pg_proc WHERE pronamespace='public'::regnamespace AND proname IN (
                    'routine_budget_scope_guard','routine_budget_owner_valid',
                    'routine_budget_increment_valid','nexus_astra_reservation_guard')
            """)
                    )
                ).all()
            )

    try:
        head = await definitions()
        await asyncio.to_thread(command.downgrade, cfg, "0168_formal_manifest")
        current = await definitions()
        assert len(current) == 4
        assert {k for k in head if head[k] != current[k]} == {"routine_budget_owner_valid"}
        await asyncio.to_thread(command.downgrade, cfg, "0161_sdk_astra_output")
        old = await definitions()
        assert all(
            "nexus_sdk_astra_profile_valid" not in old[name] and old[name] != value
            for name, value in current.items()
        )
        await asyncio.to_thread(command.upgrade, cfg, "0162_sdk_astra_budget")
        sdk = await definitions()
        assert {k for k in current if current[k] != sdk[k]} == {"routine_budget_scope_guard"}
        await asyncio.to_thread(command.upgrade, cfg, "0168_formal_manifest")
        assert await definitions() == current
        await asyncio.to_thread(command.upgrade, cfg, "head")
        assert await definitions() == head
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [3, 4, 5])
async def test_paid_formal_concurrency_preserves_all_natural_obligations(
    migrated_database_url, monkeypatch, count
):
    async def check(db, guard, now):
        left, recorded = await routine_budget.remaining(db, guard, now=now)
        assert not recorded and {"synthesis", "increment"} <= left
        assert len(left) == count + 2 and guard["daily_limit"] == Decimal(43)
        assert guard["maximum"] == Decimal("8.48768")
        if count == 3:
            await routine_budget.require_new_send(db, business_date=now.date())
        else:
            with pytest.raises(BudgetExhausted, match="ROUTINE_NATURAL_BUDGET_PROTECTED"):
                await routine_budget.require_new_send(db, business_date=now.date())
        assert await db.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 0

    await prepare_sdk_astra_slot(
        migrated_database_url,
        monkeypatch,
        entitled=False,
        paid_first=True,
        count=count,
        check_paid=check,
    )
