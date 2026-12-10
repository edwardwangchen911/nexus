"""Stable outbound filing ownership before any SEC transport."""

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from nexus.ops.filing_collection_once import (
    FilingCollectionClaim,
    FilingCollectionHeld,
    claim_filing_collection,
    record_filing_collection_failure,
)
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.research.sec_disclosure_index import SecIndexEntry
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


@pytest.mark.asyncio
async def test_failed_or_unconfirmed_original_cannot_claim_again_with_a_new_index(
    migrated_database_url, tmp_path
):
    engine = create_async_engine(migrated_database_url)
    factory = async_sessionmaker(engine)
    issuer = "0000123456"
    instrument = uuid4()
    now = datetime(2026, 11, 12, 15, tzinfo=UTC)
    entry = SecIndexEntry(
        accession_number="0000123456-26-000097",
        form="8-K",
        accepted_at=now,
        filed_at=now.replace(hour=0),
        primary_document="original.htm",
    )

    async def take(filing: SecIndexEntry, directory: str):
        async with factory.begin() as db:
            return await claim_filing_collection(
                db,
                instrument_id=instrument,
                issuer_cik=issuer,
                entry=filing,
                index_snapshot_id=uuid4(),
                archive_dir=tmp_path / directory,
                now=now,
            )

    try:
        original = await take(entry, "first")
        assert isinstance(original, FilingCollectionClaim)
        with pytest.raises(FilingCollectionHeld, match="SEC_MONITOR_CONTENT_REQUEST_UNCONFIRMED"):
            await take(entry, "new-capture")
        with pytest.raises(FilingCollectionHeld, match="SEC_MONITOR_CONTENT_IDENTITY_CONFLICT"):
            await take(entry.model_copy(update={"primary_document": "changed.htm"}), "conflict")

        async with factory.begin() as db:
            await record_filing_collection_failure(db, original, stage="documents", requests=2)
        with pytest.raises(FilingCollectionHeld, match="SEC_MONITOR_CONTENT_REQUEST_FAILED"):
            await take(entry, "new-operation")

        new = await take(
            entry.model_copy(update={"accession_number": "0000123456-26-000098"}), "different"
        )
        assert isinstance(new, FilingCollectionClaim) and new.id != original.id
    finally:
        await engine.dispose()

    config = Config(str(Path(__file__).parents[2] / "alembic.ini"))
    with pytest.raises(RuntimeError, match="SEC_FILING_COLLECTION_DOWNGRADE_REFUSED"):
        await asyncio.to_thread(command.downgrade, config, "0150_sec_synthesis_timeout_hold")
    verification_engine = create_async_engine(migrated_database_url)
    try:
        async with verification_engine.connect() as connection:
            # A refused downgrade rolls back every intermediate revision.
            assert (
                await connection.scalar(text("SELECT version_num FROM alembic_version"))
                == CURRENT_MIGRATION_HEAD
            )
    finally:
        await verification_engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("order", ["writer_first", "downgrade_first"])
async def test_downgrade_orders_against_actual_schema_admission(migrated_database_url, order):
    from nexus.ops.filing_collection_once import _record_values
    from nexus.ops.research_monitor import parser, run
    from nexus.ops.unbound_sec_content import POLICY
    from nexus.persistence.models.runtime import IdempotencyRecord
    from nexus.settings import EngineSettings

    engine = create_async_engine(migrated_database_url)
    factory = async_sessionmaker(engine)
    config = Config(str(Path(__file__).parents[2] / "alembic.ini"))
    old = "0150_sec_synthesis_timeout_hold"
    lock_args = {"key": SCHEMA_ADMISSION_LOCK_KEY}

    async def lock_seen(mode, granted):
        # Separate snapshot from the write and migration. Wait for the exact
        # advisory lock state, without timing the critical section with sleeps.
        async with engine.connect() as probe:
            async with asyncio.timeout(4):
                while not await probe.scalar(
                    text("""
                        SELECT EXISTS (
                            SELECT FROM pg_locks
                            WHERE locktype = 'advisory' AND mode = :mode AND granted = :granted
                              AND database = (
                                  SELECT oid FROM pg_database WHERE datname=current_database()
                              )
                              AND classid::bigint = ((hashtextextended(:key,0) >> 32) & 4294967295)
                              AND objid::bigint = (hashtextextended(:key,0) & 4294967295)
                        )
                    """),
                    {**lock_args, "mode": mode, "granted": granted},
                ):
                    await asyncio.sleep(0.01)

    def downgrade():
        return asyncio.create_task(asyncio.to_thread(command.downgrade, config, old))

    try:
        if order == "writer_first":
            async with factory.begin() as db:
                await db.execute(
                    text("SELECT pg_advisory_xact_lock_shared(hashtextextended(:key,0))"),
                    lock_args,
                )
                upgrade_or_rollback = downgrade()
                await lock_seen("ExclusiveLock", False)
                db.add(IdempotencyRecord(**_record_values(POLICY, str(uuid4()), {"fixture": True})))
            with pytest.raises(RuntimeError, match="SEC_FILING_COLLECTION_DOWNGRADE_REFUSED"):
                await upgrade_or_rollback
        else:
            async with factory.begin() as blocker:
                # Allow the migration's emptiness query, and hold the DDL until
                # the normal CLI is confirmed waiting on the shared schema lock.
                await blocker.execute(text("LOCK TABLE idempotency_records IN ACCESS SHARE MODE"))
                upgrade_or_rollback = downgrade()
                await lock_seen("ExclusiveLock", True)
                writer = asyncio.create_task(
                    run(
                        EngineSettings(
                            database_url=migrated_database_url,
                            agent_paper_account_id=uuid4(),
                        ),
                        parser().parse_args(["pause-sec-filing-auto"]),
                    )
                )
                await lock_seen("ShareLock", False)
            await upgrade_or_rollback
            with pytest.raises(ValueError, match="MONITOR_SCHEMA_UNAVAILABLE"):
                await writer
        async with engine.connect() as observed:
            assert await observed.scalar(text("SELECT version_num FROM alembic_version")) == (
                CURRENT_MIGRATION_HEAD if order == "writer_first" else old
            )
            assert bool(
                await observed.scalar(
                    text(
                        "SELECT EXISTS (SELECT FROM pg_trigger "
                        "WHERE tgname='nexus_protect_sec_filing_collection')"
                    )
                )
            ) is (order == "writer_first")
            assert await observed.scalar(
                text("SELECT count(*) FROM idempotency_records WHERE route=:route"),
                {"route": POLICY},
            ) == (1 if order == "writer_first" else 0)
    finally:
        await engine.dispose()
