"""Preserve nonempty old facts; never downgrade away a new independent owner."""

import asyncio
from datetime import timedelta
from functools import partial

import pytest
from alembic import command
from alembic.config import Config
from helpers.budgeted_single_readback import facts
from helpers.single_sol_clock import preopen_target
from integration import test_budgeted_single_sol_pg as v5
from integration import test_single_sol_request_pg as legacy
from nexus.ops import manual_paper
from nexus.ops.manual_paper_host import dispatch_pure_research_request
from nexus.paper.manual_request import read_manual_request
from nexus.paper.single_sol_owner import binding_for
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.manual_paper import ManualPaperRequest
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from nexus.workbench.research_summary import research_candidates
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError


@pytest.mark.asyncio
async def test_nonempty_v4_roundtrip_and_v5_downgrade_fence(
    migrated_database_url, tmp_path, monkeypatch, capsys
):
    clock = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with clock() as db:
            cutover = await db.scalar(text("SELECT public.nexus_sol_price_policy_cutover()"))
    finally:
        await clock.kw["bind"].dispose()
    # The predecessor must belong to the legacy policy even when the session
    # template was migrated before the current test's simulated preopen.
    target = preopen_target(cutover - timedelta(days=1))
    monkeypatch.setattr(legacy, "single_scope", partial(legacy.single_scope, target=target))
    settings, store, ids = await v5.completed_predecessor(
        migrated_database_url, tmp_path, monkeypatch, capsys
    )
    factory = session_factory(settings)
    monkeypatch.setenv("DATABASE_URL", migrated_database_url)
    config = Config("engine/alembic.ini")
    try:
        async with factory() as db:
            old = (await db.scalars(select(ManualPaperRequest))).one()
            old_id = old.id
            old_view = await read_manual_request(db, old)
            old_summary = await research_candidates(
                db, old, old_view, read_at=await db.scalar(text("SELECT clock_timestamp()"))
            )
            assert len(old_summary) == 1 and old_summary[0].read_status == "verified"
            assert old_summary[0].run_id == old_view.research.members[0].run_id
            calendar = binding_for(old).calendar_id
            before = await facts(db)
        await asyncio.to_thread(command.downgrade, config, "0116_single_sol_request")
        async with factory() as db:
            assert (
                await db.scalar(text("SELECT version_num FROM alembic_version"))
                == "0116_single_sol_request"
            )
            assert await facts(db) == before
            assert (
                await read_manual_request(db, await db.get(ManualPaperRequest, old_id)) == old_view
            )
        await asyncio.to_thread(command.upgrade, config, "head")
        async with factory() as db:
            # Keep the non-default clock schema: the product migration must place
            # its function in public rather than inheriting the caller's path.
            assert "fixture_clock" in await db.scalar(text("SHOW search_path"))
            assert await db.scalar(
                text("""SELECT to_regprocedure(
                'public.single_sol_budget_model_compatible(uuid,uuid,numeric)') IS NOT NULL""")
            )
            assert await db.scalar(
                text("""SELECT to_regprocedure(
                'fixture_clock.single_sol_budget_model_compatible(uuid,uuid,numeric)') IS NULL""")
            )
            assert await db.scalar(
                text("""SELECT to_regclass('public.sec_monitor_rule_states') IS NOT NULL
                  AND to_regclass('fixture_clock.sec_monitor_rule_states') IS NULL""")
            )
            assert await facts(db) == before

        async def call(*args):
            return await manual_paper.run(settings, manual_paper.parser().parse_args(list(args)))

        policy = ("--admission-policy", "shared-budget")
        offer = await call("inspect-single-sol-intent", "--instrument-id", str(ids[0]), *policy)
        receipt = await call(
            "start-single-sol",
            "--instrument-id",
            str(ids[0]),
            "--idempotency-key",
            "roundtrip-v5",
            "--expected-intent-hash",
            offer.intent_hash,
            *policy,
        )
        sent, _ = legacy.install_sol_http(monkeypatch, store)
        assert await dispatch_pure_research_request(
            settings, request_id=receipt.request_id, calendar_authority_id=calendar
        )
        assert sent == ["research", "critique", "synthesis"]
        async with factory() as db:
            preserved = await facts(db)
            row = await db.get(ManualPaperRequest, receipt.request_id)
            assert (await read_manual_request(db, row)).status == "completed"
        with pytest.raises(DBAPIError, match="BUDGETED_SINGLE_SOL_DOWNGRADE_FORBIDDEN"):
            await asyncio.to_thread(command.downgrade, config, "0116_single_sol_request")
        async with factory() as db:
            assert (
                await db.scalar(text("SELECT version_num FROM alembic_version"))
                == CURRENT_MIGRATION_HEAD
            )
            assert await facts(db) == preserved
            assert (
                await read_manual_request(db, await db.get(ManualPaperRequest, old_id)) == old_view
            )
    finally:
        await factory.kw["bind"].dispose()
