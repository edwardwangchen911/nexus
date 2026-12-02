from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from nexus.monitoring import batch_inputs
from nexus.research.sec_exhibit_storage import configured_exhibit_store
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
async def test_preparation_reuses_exact_originals_only_within_each_assembly(monkeypatch):
    batch = Mock(id=uuid4(), account_id=uuid4(), instrument_id=uuid4())
    key = "raw/capture"
    uri = f"s3://fixture/{key}?versionId=frozen"
    store = Mock(read_raw=AsyncMock(return_value=b"original"))
    session = AsyncMock(spec=AsyncSession)
    session.info = {"sec_exhibit_store": store}
    session.get.return_value = batch
    session.scalar.return_value = None
    monkeypatch.setattr(batch_inputs, "lock_security", AsyncMock())

    async def assemble(session, _batch, _now, **_kwargs):
        for _ in range(2):
            assert await configured_exhibit_store(session).read_raw(key, uri=uri) == b"original"
        raise batch_inputs.MaterialGap("MONITOR_CONTENT_MISSING", 1)

    monkeypatch.setattr(batch_inputs, "_inputs", assemble)
    now = datetime(2026, 12, 1, tzinfo=UTC)
    for expected_reads in (1, 2):
        result = await batch_inputs.prepare_batch_inputs(
            session, account_id=batch.account_id, batch_id=batch.id, now=now
        )
        assert result["status"] == "blocked"
        assert result["reason"] == "MONITOR_CONTENT_MISSING"
        assert result["missing_content"] == 1
        assert result["provider_requests"] == 0
        assert result["job_created"] is False
        assert store.read_raw.await_count == expected_reads
        assert session.info == {"sec_exhibit_store": store}
    session.add.assert_not_called()
