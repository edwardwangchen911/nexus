"""The existing schema lock fences old budget registrations through version publication."""

import asyncio
from argparse import Namespace
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from nexus.agents.sol_price_authority import require_final_sol_price
from nexus.audit.service import append_audit_event
from nexus.ops import research_monitor
from nexus.paper.routine_managed_calendar import ACTION, SCHEMA
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

_PREVIOUS = "0148_sec_object_probe_hold"
_TEST_GATE = 14920261206


async def _blocked_pid(session: AsyncSession, blocker: int, mode: str) -> int:
    async with asyncio.timeout(4):
        while True:
            pid = await session.scalar(
                text("""
                SELECT pid FROM pg_locks
                WHERE locktype='advisory' AND NOT granted AND mode=:mode
                    AND :blocker = ANY(pg_blocking_pids(pid))
                LIMIT 1
                """),
                {"blocker": blocker, "mode": mode},
            )
            if isinstance(pid, int):
                return pid
            await asyncio.sleep(0.02)


@pytest.mark.asyncio
async def test_upgrade_waits_for_older_reader_and_preserves_started_protocol(
    migrated_database_url,
):
    config = Config("engine/alembic.ini")
    await asyncio.to_thread(command.downgrade, config, _PREVIOUS)
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as old, factory.begin() as observer:
            await old.execute(
                text("SELECT pg_advisory_xact_lock_shared(hashtextextended(:scope, 0))"),
                {"scope": SCHEMA_ADMISSION_LOCK_KEY},
            )
            pid = await old.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(pid, int)
            upgrade = asyncio.create_task(asyncio.to_thread(command.upgrade, config, "head"))
            await _blocked_pid(observer, pid, "ExclusiveLock")
            assert await old.scalar(text("SELECT version_num FROM alembic_version")) == _PREVIOUS
        await upgrade
        async with factory.begin() as db:
            assert await db.scalar(text("SELECT version_num FROM alembic_version")) == (
                CURRENT_MIGRATION_HEAD
            )
            # Once a managed startup has published its audit, old writers must
            # never regain access by downgrading the version marker.
            event = await append_audit_event(
                db,
                actor_id="test:calendar-migration",
                action=ACTION,
                schema_version=SCHEMA,
                payload={"fixture_startup": True},
                occurred_at=datetime.now(UTC),
            )
            original_hash = event.event_hash
        with pytest.raises(DBAPIError, match="ROUTINE_BUDGET_MANAGED_CALENDAR_DOWNGRADE_BLOCKED"):
            await asyncio.to_thread(command.downgrade, config, _PREVIOUS)
        async with factory.begin() as db:
            assert await db.scalar(text("SELECT version_num FROM alembic_version")) == (
                CURRENT_MIGRATION_HEAD
            )
            assert (
                await db.scalar(
                    text("SELECT event_hash FROM audit_events WHERE action=:action"),
                    {"action": ACTION},
                )
                == original_hash
            )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_legacy_budget_entry_rechecks_version_after_waiting_for_real_migration(
    migrated_database_url, monkeypatch
):
    config = Config("engine/alembic.ini")
    await asyncio.to_thread(command.downgrade, config, _PREVIOUS)
    settings = EngineSettings(database_url=migrated_database_url, agent_paper_account_id=uuid4())
    factory = session_factory(settings)
    try:
        async with factory.begin() as db:
            # Let the real Alembic transaction hold the schema lock, then park
            # it at the version-row update so the legacy writer arrives second.
            await db.execute(
                text("""
                CREATE FUNCTION wait_for_calendar_test_gate() RETURNS trigger
                LANGUAGE plpgsql AS $$
                BEGIN
                    PERFORM pg_advisory_xact_lock(14920261206);
                    RETURN NEW;
                END $$;
            """)
            )
            await db.execute(
                text("""
                CREATE TRIGGER wait_for_calendar_test_gate BEFORE UPDATE ON alembic_version
                FOR EACH ROW EXECUTE FUNCTION wait_for_calendar_test_gate();
            """)
            )
            before = await db.scalar(text("SELECT count(*) FROM routine_budget_scopes"))
        monkeypatch.setattr(research_monitor, "CURRENT_MIGRATION_HEAD", _PREVIOUS)
        async with factory.begin() as gate, factory.begin() as observer:
            await gate.execute(text("SELECT pg_advisory_xact_lock(:gate)"), {"gate": _TEST_GATE})
            pid = await gate.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(pid, int)
            upgrade = asyncio.create_task(asyncio.to_thread(command.upgrade, config, "head"))
            migration_pid = await _blocked_pid(observer, pid, "ExclusiveLock")
            legacy = asyncio.create_task(
                research_monitor.run(settings, Namespace(action="ensure-budget-protection"))
            )
            await _blocked_pid(observer, migration_pid, "ShareLock")
        await upgrade
        with pytest.raises(ValueError, match="MONITOR_SCHEMA_UNAVAILABLE"):
            await legacy
        async with factory.begin() as db:
            assert await db.scalar(text("SELECT version_num FROM alembic_version")) == (
                CURRENT_MIGRATION_HEAD
            )
            assert await db.scalar(text("SELECT count(*) FROM routine_budget_scopes")) == before
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("old_lock", ["claim", "send"])
async def test_old_writer_can_delay_upgrade_without_publishing_half_an_upgrade(
    migrated_database_url, old_lock
):
    config = Config("engine/alembic.ini")
    await asyncio.to_thread(command.downgrade, config, _PREVIOUS)
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as old:
            # Neither old transaction takes the schema advisory lock.
            if old_lock == "claim":
                await old.execute(text("LOCK TABLE idempotency_records IN ROW EXCLUSIVE MODE"))
            else:
                await old.execute(
                    text("""
                        SELECT pg_advisory_xact_lock_shared(
                            hashtextextended('nexus:sol-price-publication',0))
                    """)
                )
            with pytest.raises(DBAPIError, match="lock timeout"):
                await asyncio.to_thread(command.upgrade, config, "head")
            assert await old.scalar(text("SELECT version_num FROM alembic_version")) == _PREVIOUS
            assert (
                await old.scalar(
                    text("SELECT to_regprocedure('public.nexus_sol_portfolio_cycle(uuid)')")
                )
                is None
            )
        await asyncio.to_thread(command.upgrade, config, "head")
        async with factory() as db:
            assert await db.scalar(text("SELECT version_num FROM alembic_version")) == (
                CURRENT_MIGRATION_HEAD
            )
            assert (
                await db.scalar(
                    text("""
                    SELECT count(*) FROM pg_trigger
                    WHERE tgname IN ('nexus_sol_portfolio_resume_claim_writer',
                                     'nexus_sol_portfolio_run_writer')
                """)
                )
                == 2
            )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_paid_schema_check_is_only_required_on_the_final_send_lock(migrated_database_url):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    model_id = uuid4()
    status = text("SELECT nexus_sol_paid_price_status(:model,clock_timestamp(),NULL)")
    params = {"model": model_id}
    lock_key = "hashtextextended('nexus:sol-price-publication',0)"
    try:
        async with factory.begin() as old_sender, factory.begin() as observer:
            await old_sender.execute(text(f"SELECT pg_advisory_xact_lock_shared({lock_key})"))
            assert await observer.scalar(status, params) == "PLATFORM_PRICE_SOURCE_MISSING"
            with pytest.raises(DBAPIError, match="SOL_PAID_WRITER_SCHEMA_MISMATCH"):
                async with old_sender.begin_nested():
                    await old_sender.scalar(status, params)
            with pytest.raises(ValueError, match="^PLATFORM_PRICE_SOURCE_MISSING$"):
                await require_final_sol_price(
                    old_sender, model_id=model_id, owner_created_at=datetime.now(UTC)
                )
        async with factory.begin() as publisher:
            await publisher.execute(text(f"SELECT pg_advisory_xact_lock({lock_key})"))
            assert await publisher.scalar(status, params) == "PLATFORM_PRICE_SOURCE_MISSING"
            await publisher.execute(text(f"SELECT pg_advisory_xact_lock_shared({lock_key})"))
            with pytest.raises(DBAPIError, match="SOL_PAID_WRITER_SCHEMA_MISMATCH"):
                async with publisher.begin_nested():
                    await publisher.scalar(status, params)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_old_sol_portfolio_resume_cannot_create_a_claim(
    migrated_database_url, monkeypatch, tmp_path
):
    from integration import test_sol_native_stage_pg as native
    from nexus.jobs.models import job_input_hash
    from nexus.ops import agent_paper_once as once
    from nexus.reconciliation.admission_claim import claim_or_lock
    from sqlalchemy import func, select

    async def verify_boundary(factory, host, cycle_id, *_):
        route = "agent-paper-schwab-resume-v1"
        actor = f"local-agent-paper-schwab-resume:{cycle_id}"
        schema = "agent_paper_schwab_resume_v1"
        key = "test-managed-portfolio-resume"
        digest = job_input_hash({"schema": route, "cycle_id": str(cycle_id)})

        async def read_claims():
            async with factory() as db:
                return await db.scalar(
                    text("SELECT count(*) FROM idempotency_records WHERE actor_id=:actor"),
                    {"actor": actor},
                )

        before = await read_claims()
        with pytest.raises(DBAPIError, match="SOL_PORTFOLIO_WRITER_SCHEMA_MISMATCH"):
            async with factory.begin() as db:
                await claim_or_lock(db, actor, route, key, digest, schema)
        assert await read_claims() == before
        async with factory.begin() as db:
            previous_xact = await db.scalar(text("SELECT pg_current_xact_id()::text"))
        with pytest.raises(DBAPIError, match="SOL_PORTFOLIO_WRITER_SCHEMA_MISMATCH"):
            async with factory.begin() as db:
                await db.execute(
                    text("SELECT set_config('nexus.sol_portfolio_writer',:previous,true)"),
                    {"previous": f"sol-portfolio-v1:{CURRENT_MIGRATION_HEAD}:{previous_xact}"},
                )
                await claim_or_lock(db, actor, route, key, digest, schema)
        assert await read_claims() == before

        # Use the same logical clock as the existing native research fixture.
        async with factory() as db:
            at = await db.scalar(select(func.clock_timestamp()))
        assert isinstance(at, datetime)

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return at if tz is None else at.astimezone(tz)

        monkeypatch.setattr(once, "datetime", Clock)
        request = once.AgentPaperResumeRequest(
            action="resume", cycle_id=cycle_id, idempotency_key=key, formal_stage_capacity=True
        )
        attempts = await asyncio.gather(
            once.resume_once(host, request),
            once.resume_once(host, request),
        )
        assert [result.result_code for result in attempts] == ["PORTFOLIO_SYNTHESIS_PENDING"] * 2
        assert await read_claims() == before + 1
        async with factory() as db:
            counts = await db.execute(
                text("""
                    SELECT count(*),
                           (SELECT count(*) FROM agent_portfolio_synthesis_budget_reservations b
                            JOIN agent_portfolio_synthesis_runs r ON r.id=b.run_id
                            WHERE r.cycle_id=:cycle),
                           (SELECT count(*) FROM jobs j JOIN agent_portfolio_synthesis_runs r
                            ON j.payload->>'run_id'=r.id::text
                            WHERE r.cycle_id=:cycle AND j.job_type='agent.portfolio_synthesis')
                    FROM agent_portfolio_synthesis_runs WHERE cycle_id=:cycle
                """),
                {"cycle": cycle_id},
            )
            assert tuple(counts.one()) == (1, 1, 1)

        async with factory.begin() as db:
            original, inserted = await claim_or_lock(db, actor, route, key, digest, schema)
            assert not inserted and original.request_hash == digest
        assert await read_claims() == before + 1

    monkeypatch.setattr(native, "_verify_native_portfolio_boundary", verify_boundary)
    await native.test_normal_sol_formal_research_reconciles_monitor_plans_once(
        migrated_database_url, monkeypatch, tmp_path
    )
