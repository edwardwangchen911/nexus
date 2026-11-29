import asyncio
from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

import pytest
from alembic import command
from alembic.config import Config
from integration.test_single_sol_request_pg import single_scope
from integration.test_sol_native_stage_pg import install_sol_http
from nexus.agents import execution
from nexus.agents.budget import ResearchAccountingBusy
from nexus.agents.persistence import ActionableResearchError, load_actionable_research_output
from nexus.monitoring import auto_increment_policy, source_qualification
from nexus.ops import manual_paper
from nexus.ops.agent_paper_loop import AgentPaperLoopSnapshot
from nexus.ops.manual_paper_host import (
    dispatch_pure_research_request,
    inspect_manual_queue,
)
from nexus.paper import research_request
from nexus.paper.manual_request import read_manual_request
from nexus.paper.single_sol_owner import OFF_SESSION_VERSION
from nexus.persistence.models.manual_paper import ManualPaperRequest
from nexus.workbench.research_summary import research_candidates
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError


@pytest.mark.asyncio
@pytest.mark.parametrize("cross_at_headers", [False, True])
async def test_weekend_pure_research_uses_one_owner_and_shared_reservation(
    migrated_database_url, tmp_path, monkeypatch, cross_at_headers
):
    today = datetime.now(UTC).date()
    sunday = today - timedelta(days=(today.weekday() + 1) % 7)
    target = datetime.combine(sunday, time(15), UTC)
    if target >= datetime.now(UTC):
        target -= timedelta(days=7)
    factory, settings, store, ids, calendar, _ = await single_scope(
        migrated_database_url, tmp_path, monkeypatch, target=target
    )

    async def call(*args):
        return await manual_paper.run(settings, manual_paper.parser().parse_args(list(args)))

    selection = ("--instrument-id", str(ids[0]))
    off_session = ("--admission-policy", "off-session", *selection)
    try:
        async with factory.begin() as db:
            await db.execute(
                text("""CREATE FUNCTION fixture_clock.transaction_timestamp()
                RETURNS timestamptz LANGUAGE sql STABLE AS $$ SELECT fixture_clock.now() $$""")
            )
            await db.execute(text("CREATE SCHEMA fixture_after_midnight"))
            await db.execute(
                text("""CREATE FUNCTION fixture_after_midnight.clock_timestamp()
                RETURNS timestamptz LANGUAGE sql STABLE
                AS $$ SELECT fixture_clock.clock_timestamp() + interval '1 day' $$""")
            )
            for function in (
                "auto_increment_scope_guard",
                "routine_budget_scope_guard",
                "off_session_single_sol_request_guard",
            ):
                await db.execute(
                    text(
                        f"ALTER FUNCTION public.{function}() "
                        "SET search_path TO fixture_clock,public,pg_catalog"
                    )
                )
            with monkeypatch.context() as patch:
                patch.setattr(
                    auto_increment_policy,
                    "text",
                    lambda sql: text(
                        sql.replace(
                            "pg_catalog.clock_timestamp()", "fixture_clock.clock_timestamp()"
                        )
                    ),
                )
                await auto_increment_policy.enable_scope(
                    db,
                    account_id=settings.agent_paper_account_id,
                    candidate_batch_id=settings.agent_paper_candidate_batch_id,
                )
        with pytest.raises(ValueError, match="SINGLE_SOL_NATURAL_WINDOW_PROTECTED"):
            await call(
                "inspect-single-sol-intent", "--admission-policy", "shared-budget", *selection
            )
        offer = await call("inspect-single-sol-intent", *off_session)
        submit = ("start-single-sol", *off_session, "--expected-intent-hash", offer.intent_hash)
        key = ("--idempotency-key", "authorized-off-session")
        concurrent = await asyncio.gather(
            call(*submit, *key), call(*submit, *key), return_exceptions=True
        )
        accepted = [value for value in concurrent if not isinstance(value, ResearchAccountingBusy)]
        assert accepted and all(not isinstance(value, BaseException) for value in accepted)
        receipt = accepted[0]
        assert all(value == receipt for value in accepted)
        assert receipt.status == "queued"
        work = await inspect_manual_queue(
            settings,
            account_id=settings.agent_paper_account_id,
            snapshot=AgentPaperLoopSnapshot(now=target, calendar_authority_id=calendar),
        )
        assert work.manual_research_only and work.manual_pending_request_id == receipt.request_id
        assert await call(*submit, "--idempotency-key", "authorized-off-session") == receipt
        with pytest.raises(ValueError, match="OFF_SESSION_SOL_ONCE_CONSUMED"):
            await call(*submit, "--idempotency-key", "another-key")

        if not cross_at_headers:
            config = Config("engine/alembic.ini")
            with pytest.raises(DBAPIError, match="OFF_SESSION_SOL_DOWNGRADE_FORBIDDEN"):
                await asyncio.to_thread(command.downgrade, config, "0141_sol_price_authority")

            prepare = research_request.prepare_research_request
            settle = execution.settle_daily_budget
            finish = research_request.finish_research_request

            async def prepare_with_downgrade_check(session, *args, **kwargs):
                with pytest.raises(DBAPIError, match="OFF_SESSION_SOL_DOWNGRADE_FORBIDDEN"):
                    await asyncio.to_thread(command.downgrade, config, "0141_sol_price_authority")
                return await prepare(session, *args, **kwargs)

            async def update_after_midnight(session, original, *args, **kwargs):
                await session.execute(
                    text("""SET LOCAL search_path TO
                    fixture_after_midnight,fixture_clock,public,pg_catalog""")
                )
                assert (
                    await session.scalar(text("SELECT clock_timestamp()"))
                ).date() > target.date()
                return await original(session, *args, **kwargs)

            async def settle_after_midnight(session, *args, **kwargs):
                return await update_after_midnight(session, settle, *args, **kwargs)

            async def finish_after_midnight(session, *args, **kwargs):
                return await update_after_midnight(session, finish, *args, **kwargs)

            monkeypatch.setattr(
                research_request, "prepare_research_request", prepare_with_downgrade_check
            )
            monkeypatch.setattr(execution, "settle_daily_budget", settle_after_midnight)
            monkeypatch.setattr(research_request, "finish_research_request", finish_after_midnight)

        async def at_headers(request, payload):
            trace = request.extensions["trace"]
            if cross_at_headers and payload["stage"] == "critique":

                async def after_midnight(_db):
                    return datetime.combine(target.date() + timedelta(days=1), time.min, UTC)

                with monkeypatch.context() as patch:
                    patch.setattr(research_request, "database_now", after_midnight)
                    await trace("http11.send_request_headers.started", {})
            else:
                await trace("http11.send_request_headers.started", {})
            await trace("http11.send_request_headers.complete", {})

        sent, clients = install_sol_http(monkeypatch, store, before_headers=at_headers)
        assert await dispatch_pure_research_request(
            settings, request_id=receipt.request_id, calendar_authority_id=calendar
        )
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, receipt.request_id)
            assert row.contract_version == OFF_SESSION_VERSION
            view = await read_manual_request(db, row)
            assert view.research is not None
            (member,) = view.research.members
            assert member.instrument_id == ids[0]
            for mutation, expected in (
                (
                    "UPDATE agent_research_runs SET actor_id='wrong-owner' WHERE id=:run",
                    "agent run authority is immutable",
                ),
                (
                    "UPDATE research_stage_route SET scope_id=gen_random_uuid() WHERE run_id=:run",
                    "immutable",
                ),
            ):
                with pytest.raises(DBAPIError, match=expected):
                    async with db.begin_nested():
                        await db.execute(text(mutation), {"run": member.run_id})
            assert await db.scalar(text("SELECT count(*) FROM manual_paper_requests")) == 1
            assert await db.scalar(text("SELECT count(*) FROM single_sol_budget_scopes")) == 0
            assert await db.scalar(text("SELECT count(*) FROM routine_budget_credits")) == 0
            assert await db.scalar(text("SELECT count(*) FROM agent_paper_cycles")) == 0
            reserve = (
                await db.execute(
                    text("""SELECT b.business_date,b.state,b.reserved_usd,g.maximum,g.daily_limit
                FROM agent_daily_budget_reservations b
                JOIN routine_budget_scopes g ON g.budget_day=b.business_date
                WHERE b.run_id=:run AND NOT g.day_is_session"""),
                    {"run": member.run_id},
                )
            ).one()
            assert reserve.business_date == target.date()
            assert reserve.reserved_usd == reserve.maximum
            assert reserve.daily_limit == 13
            if cross_at_headers:
                assert view.status in {"failed", "unknown", "unavailable"}
                assert reserve.state in {"reserved", "settled"}
            else:
                assert (
                    view.status == "completed" and member.usage_known and reserve.state == "settled"
                )
                now = await db.scalar(text("SELECT clock_timestamp()"))
                (candidate,) = await research_candidates(db, row, view, read_at=now)
                assert candidate.run_id == member.run_id and candidate.read_status == "verified"
                with pytest.raises(ActionableResearchError):
                    await load_actionable_research_output(
                        db, run_id=member.run_id, decision_time=now
                    )
                output = await db.scalar(
                    text(
                        "SELECT id FROM agent_research_outputs WHERE run_id=:run AND role IS NULL"
                    ),
                    {"run": member.run_id},
                )
                assert output is not None
                with pytest.raises(ValueError):
                    await source_qualification.load_qualified_source(
                        db, account_id=settings.agent_paper_account_id, output_id=output, now=now
                    )
        assert sent == (["research"] if cross_at_headers else ["research", "critique", "synthesis"])
        assert all(client.is_closed for client in clients)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_utc_trading_day_is_protected_while_new_york_is_still_sunday(
    migrated_database_url, tmp_path, monkeypatch
):
    today = datetime.now(UTC).date()
    monday = today - timedelta(days=today.weekday())
    target = datetime.combine(monday, time(1), UTC)
    if target >= datetime.now(UTC):
        target -= timedelta(days=7)
    factory, settings, _, ids, _, now = await single_scope(
        migrated_database_url, tmp_path, monkeypatch, "overnight", target=target
    )
    try:
        assert now.date().weekday() == 0
        assert now.astimezone(ZoneInfo("America/New_York")).date().weekday() == 6
        args = manual_paper.parser().parse_args(
            [
                "inspect-single-sol-intent",
                "--admission-policy",
                "off-session",
                "--instrument-id",
                str(ids[0]),
            ]
        )
        with pytest.raises(ValueError, match="OFF_SESSION_SOL_WINDOW_CLOSED"):
            await manual_paper.run(settings, args)
        async with factory.begin() as db:
            assert await db.scalar(text("SELECT count(*) FROM manual_paper_requests")) == 0
            assert await db.scalar(text("SELECT count(*) FROM routine_budget_scopes")) == 0
    finally:
        await factory.kw["bind"].dispose()
