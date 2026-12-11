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


@pytest.mark.asyncio
async def test_display_reuses_exact_batch_rebuild_but_rechecks_database_and_next_read(monkeypatch):
    from datetime import timedelta
    from hashlib import sha256

    from nexus.persistence.models.data import DataSnapshot
    from nexus.persistence.models.monitoring import MonitorObservationBatch

    now = datetime(2026, 12, 1, tzinfo=UTC)
    material = batch_inputs.BatchInputs(
        account_id=uuid4(),
        instrument_id=uuid4(),
        batch_id=uuid4(),
        prepared_at=now,
        parents=({"kind": "disclosure"},),
        members=({"event_key": "synthetic"},),
        contents=(),
    )
    snapshot = DataSnapshot(
        id=uuid4(),
        source=batch_inputs.SOURCE,
        schema_version=batch_inputs.SCHEMA,
        provider_object_id=str(material.batch_id),
        revision=sha256(material.canonical()).hexdigest(),
        payload=material.model_dump(mode="json"),
        created_at=now,
        observed_at=now,
        available_at=now,
        received_at=now,
    )
    batch = MonitorObservationBatch(
        id=material.batch_id,
        account_id=material.account_id,
        instrument_id=material.instrument_id,
    )
    rebuild = AsyncMock(return_value=material)
    monkeypatch.setattr(batch_inputs, "_inputs_with_original_reuse", rebuild)
    async with AsyncSession() as session:
        monkeypatch.setattr(
            session,
            "get",
            AsyncMock(side_effect=lambda model, _: snapshot if model is DataSnapshot else batch),
        )
        execute = AsyncMock()
        monkeypatch.setattr(session, "execute", execute)
        monkeypatch.setattr(session, "scalar", AsyncMock(return_value="on"))

        async def read(as_of=now):
            return await batch_inputs.read_batch_inputs(
                session, snapshot_id=snapshot.id, as_of=as_of
            )

        async with session.begin():
            with batch_inputs.verified_batch_readback(session):
                assert await read() == await read() == material
                assert rebuild.await_count == 1
                assert execute.await_count == 1
                assert "nexus_monitor_validate_batch_readonly" in str(execute.call_args.args[0])
                assert await read(now + timedelta(seconds=1)) == material
                assert rebuild.await_count == 2
            with batch_inputs.verified_batch_readback(session):
                rebuild.return_value = material.model_copy(
                    update={"members": ({"event_key": "different"},)}
                )
                assert await read() is None
                assert await read() is None
                assert rebuild.await_count == 4
