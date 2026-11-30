import asyncio
from datetime import UTC, datetime, time, timedelta
from decimal import Decimal
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
from alembic import command
from alembic.config import Config
from integration.test_single_sol_request_pg import single_scope
from integration.test_sol_native_stage_pg import install_sol_http
from nexus.agents import execution
from nexus.agents.budget import ResearchAccountingBusy
from nexus.agents.persistence import (
    ActionableResearchError,
    load_actionable_research_output,
    reserve_daily_budget,
)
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
from nexus.persistence.models.agents import AgentModelConfigRecord, AgentResearchRunRecord
from nexus.persistence.models.backtest import (
    ExchangeCalendarAuthorityRecord,
    ExchangeCalendarSessionRecord,
)
from nexus.persistence.models.manual_paper import ManualPaperRequest
from nexus.workbench.research_summary import research_candidates
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("cross_at_headers", "trading_utc_day", "revised_open"),
    [
        (False, False, None),
        (True, False, None),
        (False, True, None),
        (True, True, None),
        (False, True, time(7, 59)),
        (False, True, time(9)),
    ],
)
async def test_weekend_pure_research_uses_one_owner_and_shared_reservation(
    migrated_database_url, tmp_path, monkeypatch, cross_at_headers, trading_utc_day, revised_open
):
    ny = ZoneInfo("America/New_York")
    today = datetime.now(UTC).date()
    sunday = today - timedelta(days=(today.weekday() + 1) % 7)
    target = datetime.combine(
        sunday + timedelta(days=int(trading_utc_day)), time(1 if trading_utc_day else 15), UTC
    )
    if revised_open is not None:
        target = datetime.combine(target.date(), time(8), ny).astimezone(UTC)
    if target >= datetime.now(UTC):
        target -= timedelta(days=7)
    factory, settings, store, ids, calendar, _ = await single_scope(
        migrated_database_url,
        tmp_path,
        monkeypatch,
        "overnight" if trading_utc_day else "complete",
        target=target,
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
        if not trading_utc_day:
            with pytest.raises(ValueError, match="SINGLE_SOL_NATURAL_WINDOW_PROTECTED"):
                await call(
                    "inspect-single-sol-intent", "--admission-policy", "shared-budget", *selection
                )
        offer = await call("inspect-single-sol-intent", *off_session)
        if trading_utc_day:
            assert target.astimezone(ny).date().weekday() == (6 if revised_open is None else 0)
            assert offer.binding.deadline == datetime.combine(
                target.date(), time(9, 30), ZoneInfo("America/New_York")
            )
            from nexus.paper.single_sol_research import single_sol_authority

            async with factory() as db, db.begin():
                db.info["engine_settings"] = settings
                current = await db.scalar(text("SELECT clock_timestamp()"))
                model = await db.get(
                    AgentModelConfigRecord, settings.agent_paper_formal_model_config_id
                )
                run = AgentResearchRunRecord(
                    instrument_id=ids[0],
                    data_snapshot_id=await db.scalar(text("SELECT id FROM data_snapshots LIMIT 1")),
                    prompt_version_id=await db.scalar(
                        text("SELECT id FROM agent_prompt_versions LIMIT 1")
                    ),
                    model_config_id=model.id,
                    decision_time=current,
                    actor_id="other-budget-owner",
                    idempotency_key="budget-competition",
                    status="prepared",
                    schema_hash="a" * 64,
                    model_hash=model.config_hash,
                    prompt_hash="a" * 64,
                    prompt_manifest={},
                    evidence_hash="a" * 64,
                    evidence_manifest=[{"synthetic": True}],
                    tool_hash="a" * 64,
                    input_hash="a" * 64,
                    reserved_cost_usd=Decimal("0.30"),
                    pricing_version=model.version,
                )
                db.add(run)
                await db.flush()
                await reserve_daily_budget(
                    db,
                    run_id=run.id,
                    now=current,
                    daily_limit_usd=Decimal(13),
                    worst_case_usd=run.reserved_cost_usd,
                    pricing_version=model.version,
                    pricing_fresh=True,
                )
                with pytest.raises(ValueError, match="SINGLE_SOL_NATURAL_BUDGET_PROTECTED"):
                    await single_sol_authority(db, settings, instrument_id=ids[0], off_session=True)
                # Remove only this test transaction's competing reservation.
                await db.rollback()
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

        if not cross_at_headers and revised_open is None:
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
            if revised_open is not None and payload["stage"] == "research":
                latest = uuid4()
                day = target.date()
                start = datetime.combine(day, revised_open, ny).astimezone(UTC)
                close = datetime.combine(day, time(16), ny).astimezone(UTC)
                async with factory.begin() as db:
                    current = await db.scalar(text("SELECT clock_timestamp()"))
                    db.add(
                        ExchangeCalendarAuthorityRecord(
                            id=latest,
                            exchange="XNYS",
                            version=str(latest),
                            source="fixture",
                            range_start=day,
                            range_end=day,
                            query_parameters={},
                            completeness_status="complete",
                            content_hash="d" * 64,
                            published_at=current,
                        )
                    )
                    await db.flush()
                    db.add(
                        ExchangeCalendarSessionRecord(
                            calendar_authority_id=latest,
                            session=day,
                            market_open_at=start,
                            market_close_at=close,
                            decision_at=close,
                        )
                    )
                    await db.flush()
                    observed = (
                        await db.execute(
                            text("""SELECT calendar_id
                        FROM public.off_session_sol_window(clock_timestamp())""")
                        )
                    ).scalar_one_or_none()
                    assert observed == (None if start < current else latest)
            if cross_at_headers and payload["stage"] == "critique":

                async def after_midnight(_db):
                    if trading_utc_day:
                        return offer.binding.deadline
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
                    text("""SELECT b.business_date,b.state,b.reserved_usd,g.maximum,g.daily_limit,
                g.day_is_session
                FROM agent_daily_budget_reservations b
                JOIN routine_budget_scopes g ON g.budget_day=b.business_date
                WHERE b.run_id=:run"""),
                    {"run": member.run_id},
                )
            ).one()
            assert reserve.business_date == target.date()
            assert reserve.day_is_session is trading_utc_day
            assert reserve.reserved_usd == reserve.maximum
            assert reserve.daily_limit == 13
            if cross_at_headers or revised_open is not None:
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
        if revised_open is not None:
            assert sent == []
        else:
            assert sent == (
                ["research"] if cross_at_headers else ["research", "critique", "synthesis"]
            )
        assert all(client.is_closed for client in clients)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("when", [time(9, 25), time(9, 30), time(12)])
async def test_trading_session_and_inadequate_preopen_headroom_stay_protected(
    migrated_database_url, tmp_path, monkeypatch, when
):
    today = datetime.now(UTC).date()
    monday = today - timedelta(days=today.weekday())
    ny = ZoneInfo("America/New_York")
    target = datetime.combine(monday, when, ny).astimezone(UTC)
    if target >= datetime.now(UTC):
        target -= timedelta(days=7)
    factory, settings, _, ids, _, now = await single_scope(
        migrated_database_url, tmp_path, monkeypatch, "overnight", target=target
    )
    try:
        assert now.date().weekday() == 0
        assert now.astimezone(ny).date().weekday() == 0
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


@pytest.mark.asyncio
async def test_window_uses_published_early_close_and_requires_next_open(
    migrated_database_url, tmp_path, monkeypatch
):
    ny = ZoneInfo("America/New_York")
    today = datetime.now(UTC).date()
    day = today - timedelta(days=today.weekday() + 7)
    target = datetime.combine(day, time(10), ny).astimezone(UTC)
    factory, _, _, _, _, _ = await single_scope(
        migrated_database_url, tmp_path, monkeypatch, target=target
    )
    close = datetime.combine(day, time(13), ny).astimezone(UTC)

    async def publish(db, *, publish_at, include_next):
        calendar = uuid4()
        db.add(
            ExchangeCalendarAuthorityRecord(
                id=calendar,
                exchange="XNYS",
                version=str(calendar),
                source="fixture",
                range_start=day,
                range_end=day + timedelta(days=8),
                query_parameters={},
                completeness_status="complete",
                content_hash="c" * 64,
                published_at=publish_at,
            )
        )
        await db.flush()
        for offset in range(2 if include_next else 1):
            session = day + timedelta(days=offset)
            open_at = datetime.combine(session, time(9, 30), ny).astimezone(UTC)
            shut_at = close + timedelta(days=offset)
            db.add(
                ExchangeCalendarSessionRecord(
                    calendar_authority_id=calendar,
                    session=session,
                    market_open_at=open_at,
                    market_close_at=shut_at,
                    decision_at=shut_at,
                )
            )
        return calendar

    async def window(db, instant):
        return (
            await db.execute(
                text("SELECT * FROM public.off_session_sol_window(:at)"), {"at": instant}
            )
        ).one_or_none()

    try:
        async with factory.begin() as db:
            fresh = await db.scalar(text("SELECT clock_timestamp()"))
            first = await publish(db, publish_at=fresh, include_next=True)
        async with factory.begin() as db:
            assert await window(db, close - timedelta(microseconds=1)) is None
            observed = await window(db, close)
            assert observed.calendar_id == first and observed.day_is_session
            assert observed.deadline == datetime.combine(day, time.max, UTC)
            await publish(db, publish_at=fresh + timedelta(hours=2), include_next=False)
        async with factory.begin() as db:
            assert await window(db, close) is None
    finally:
        await factory.kw["bind"].dispose()
