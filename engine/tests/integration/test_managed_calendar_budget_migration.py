"""The existing schema lock fences old budget registrations through version publication."""

import asyncio
from argparse import Namespace
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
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
