"""The original scheduled three-stock owner funds each natural obligation once."""

from datetime import date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from helpers.durable_test_clock import DisposableClock
from helpers.paper_batch import CALENDAR_ID
from integration import test_candidate_multistock_path as candidates
from integration import test_portfolio_same_day_research_pg as same_day
from integration import test_sol_native_preparation_pg as native
from integration.test_astra_profile_pg import _ASTRA, _DOCUMENT, _ROW
from integration.test_sol_native_stage_pg import install_sol_http
from nexus.agents.astra_profile import register_astra_profile
from nexus.agents.persistence import _shared_daily_budget_used
from nexus.agents.platform_pricing import ASTRA_MODEL, SOL_MODEL
from nexus.monitoring.auto_increment_policy import enable_scope
from nexus.ops import sol_pricing_refresh
from nexus.paper import agent_cycle
from nexus.paper.routine_budget import remaining, scope
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
@pytest.mark.parametrize("astra,failed_first", [(False, False), (True, False), (True, True)])
async def test_normal_scheduled_cycle_initializes_protection_and_funds_three_tasks(
    migrated_database_url, monkeypatch, astra, failed_first
):
    from nexus.paper import research_admission_diagnostics

    selected = ASTRA_MODEL if astra else SOL_MODEL
    limit = Decimal(43 if astra else 13)
    errors = []
    facts = research_admission_diagnostics.admission_failure_facts

    def diagnose(error, **kwargs):
        errors.append((type(error).__name__, str(error), repr(error.__cause__)))
        return facts(error, **kwargs)

    monkeypatch.setattr(research_admission_diagnostics, "admission_failure_facts", diagnose)
    original = candidates.start_schwab_agent_paper_cycle
    seed_batch = same_day.seed_paper_batch
    clock = DisposableClock(migrated_database_url)
    controlled_url = DisposableClock.uncached_url(migrated_database_url)
    from nexus.agents import platform_profile

    def next_fixture_session(day: date) -> date:
        day += timedelta(days=1)
        while day.weekday() >= 5:
            day += timedelta(days=1)
        return day

    async def seed_calendar_range(url, *, execution_session, **kwargs):
        # The declared range must cover the next synthetic session even at month end.
        return await seed_batch(
            url,
            execution_session=execution_session,
            calendar_through=next_fixture_session(execution_session),
            **kwargs,
        )

    monkeypatch.setattr(same_day, "seed_paper_batch", seed_calendar_range)

    normal_register = platform_profile.register_sol_business_profile
    normal_scalar = AsyncSession.scalar

    async def register(db, **kwargs):
        if clock.logical is None:
            # Use one database clock for both Python observations and SQL triggers;
            # the legacy candidate fixture otherwise substitutes only scalar reads.
            monkeypatch.setattr(AsyncSession, "scalar", normal_scalar)
            await db.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
            await db.execute(text("SET CONSTRAINTS ALL DEFERRED"))
            # Pricing must already exist at the formal decision slot.
            observed = candidates.AT - timedelta(minutes=1) if astra else candidates.AT
            await clock.set(db, observed, running=True, refresh_defaults=True)
        if astra:

            async def fetch():
                return _DOCUMENT.replace(_ROW, _ASTRA + "\n" + _ROW, 1)

            monkeypatch.setattr(sol_pricing_refresh, "_read_official_document", fetch)
            assert (await sol_pricing_refresh._check_due_price(db))["status"] == "verified"
            registered = await register_astra_profile(db)
            await clock.set(db, candidates.AT, running=True)
            return registered
        return await normal_register(db, **kwargs)

    monkeypatch.setattr(platform_profile, "register_sol_business_profile", register)

    async def scheduled(db, **kwargs):
        at = kwargs["decision_slot_at"]
        assert clock.now().date() == at.date()
        from nexus.settings import EngineSettings

        info = EngineSettings(database_url=controlled_url).model_copy(
            update={
                "agent_paper_account_id": kwargs["authority"].account_id,
                "agent_paper_candidate_batch_id": kwargs["candidate_batch_id"],
                "agent_paper_formal_model_config_id": kwargs["formal_model_config_id"],
                "agent_daily_budget_usd": limit,
                "openai_reasoning_model": selected,
                "openai_extraction_model": selected,
            }
        )
        db.info["engine_settings"] = info
        # The older cycle fixture has only yesterday/today. A running service
        # needs the next session too; append it without rewriting that authority.
        ny = ZoneInfo("America/New_York")
        next_day = next_fixture_session(at.astimezone(ny).date())
        db.add(
            ExchangeCalendarSessionRecord(
                calendar_authority_id=CALENDAR_ID,
                session=next_day,
                decision_at=datetime.combine(next_day, datetime.min.time(), tzinfo=ny).replace(
                    hour=16
                ),
                market_open_at=datetime.combine(next_day, datetime.min.time(), tzinfo=ny).replace(
                    hour=9, minute=30
                ),
                market_close_at=datetime.combine(next_day, datetime.min.time(), tzinfo=ny).replace(
                    hour=16
                ),
            )
        )
        await db.flush()
        await enable_scope(
            db,
            account_id=info.agent_paper_account_id,
            candidate_batch_id=info.agent_paper_candidate_batch_id,
        )
        ticket = await agent_cycle.reserve_schwab_agent_paper_trigger(
            db,
            account_id=info.agent_paper_account_id,
            client_idempotency_key="routine-natural-test",
            now=at,
            candidate_batch_id=info.agent_paper_candidate_batch_id,
            formal_stage_capacity=True,
            formal_model_config_id=info.agent_paper_formal_model_config_id,
        )
        result = await original(db, **(kwargs | {"daily_limit_usd": limit}))
        await agent_cycle.finish_schwab_agent_paper_trigger(db, reservation=ticket, result=result)
        if result.status != "researching":
            rows = (
                await db.execute(
                    text(
                        "SELECT result_code,fact_ids FROM agent_paper_cycle_events "
                        "WHERE cycle_id=:cycle"
                    ),
                    {"cycle": result.cycle_id},
                )
            ).all()
            raise AssertionError(repr((rows, errors)))
        return result

    monkeypatch.setattr(candidates, "start_schwab_agent_paper_cycle", scheduled)

    async def verify(factory, settings, cycle):
        async with factory.begin() as db:
            g = await scope(db, clock.now().date())
            assert g is not None
            tasks, recorded = await remaining(db, g, now=clock.now())
            assert tasks == {"synthesis", "increment"}
            assert len(recorded) == 3 and all(t.startswith("research:") for t in recorded)
            assert (
                await _shared_daily_budget_used(db, business_date=g["budget_day"])
                == 3 * g["maximum"]
            )
            assert (
                await db.scalar(text("SELECT count(DISTINCT run_id) FROM routine_budget_credits"))
                == 3
            )
            assert await db.scalar(text("SELECT count(*) FROM single_sol_budget_scopes")) == 0

            assert g["daily_limit"] == limit
            if not astra:
                return
            assert g["maximum"] * 5 == Decimal("42.43840")
            routes = (
                await db.execute(text("SELECT run_id,job_id FROM research_stage_route"))
            ).all()
        from nexus import worker
        from nexus.persistence.models.agents import AgentResearchRunRecord

        settings = settings.model_copy(
            update={
                "openai_extraction_model": selected,
                "openai_reasoning_model": selected,
                "agent_daily_budget_usd": limit,
                "agent_paper_account_id": g["account_id"],
                "agent_paper_candidate_batch_id": g["batch_id"],
            }
        )

        # The production Worker reads wall time, the isolated DB is on a synthetic trading day.
        class TradingClock:
            @staticmethod
            def now(tz):
                return clock.now().astimezone(tz)

        monkeypatch.setattr(worker, "datetime", TradingClock)
        monkeypatch.setattr(worker, "_ONCE_STARTED_AT", clock.now())
        requests, _ = install_sol_http(monkeypatch, None, expected_model=selected)
        if failed_first:
            import json

            import httpx
            from nexus.agents import platform_native
            from unit.agents.test_http_stage_lifecycle import Body, terminal

            def fail(request):
                wire = json.loads(request.content)
                assert wire["model"] == ASTRA_MODEL and wire["stream"] and not wire["store"]
                requests.append(json.loads(wire["input"][1]["content"])["stage"])
                event = terminal("failed", usage=False)
                event["response"].update(model=ASTRA_MODEL, output=[], usage=None, error=None)
                return httpx.Response(
                    200,
                    headers={"content-type": "text/event-stream"},
                    stream=Body(("data: " + json.dumps(event) + "\n\n").encode()),
                )

            monkeypatch.setattr(
                platform_native,
                "native_http_client",
                lambda: httpx.AsyncClient(transport=httpx.MockTransport(fail)),
            )
        for rid, jid in routes:
            assert await worker.run_agent_worker_once(
                settings, job_ids=(jid,), formal_stage_capacity=True
            )
            async with factory() as session:
                run = await session.get(AgentResearchRunRecord, rid)
                assert run.model_config_id == settings.agent_paper_formal_model_config_id
                if failed_first:
                    assert requests == ["research"] and run.status == "failed"
                    assert run.settled_cost_usd is None and run.reserved_cost_usd == Decimal(
                        "8.48768"
                    )
                    failure = (
                        await session.execute(
                            text(
                                "SELECT payload FROM audit_events "
                                "WHERE action='research.stage_failure' AND payload->>'run_id'=:run"
                            ),
                            {"run": str(rid)},
                        )
                    ).scalar_one()
                    assert failure["failure_code"] == "RESPONSES_PROVIDER_FAILED"
                    assert failure["response_terminal"]["error_state"] == "null"
                    assert failure["response_terminal"]["usage_field"] == "null"
                    assert failure["usage_failure_code"] == "RESPONSES_USAGE_UNKNOWN"
                    return
                assert run.status == "completed"
                assert run.settled_cost_usd == Decimal("0.3588")
        assert len(requests) == 9

    await native.test_formal_root_preserves_cycle_owner_and_freezes_native_sol_routes(
        controlled_url, monkeypatch, after_prepared=verify, natural_time=True
    )
