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
            assert await connection.scalar(text("SELECT version_num FROM alembic_version")) == (
                "0151_sec_filing_collection_once"
            )
    finally:
        await verification_engine.dispose()
