"""Preparation dispositions are re-read on every host poll, including late audit rows."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.paper import current_preparation_acceptance as current
from nexus.paper import manual_preparation_close as stopped
from nexus.paper import preparation_unknown_ack as ack
from nexus.paper.research_request import pending_manifest_reads
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["current", "legacy", "ack", "unrelated", "missing"])
async def test_queue_reads_all_preparation_dispositions_once_and_rechecks(monkeypatch, kind):
    row = SimpleNamespace(id=uuid4(), account_id=uuid4())
    now = datetime.now(UTC)
    matching = SimpleNamespace(action=ack.ACTION, payload={"request_id": str(row.id)})
    other = SimpleNamespace(action=ack.ACTION, payload={"request_id": str(uuid4())})
    rows = {
        "current": [SimpleNamespace(action=current.ACTION, occurred_at=now), other],
        "legacy": [SimpleNamespace(action=stopped.ACTION, occurred_at=now), other],
        "ack": [matching],
        "unrelated": [other],
        "missing": [],
    }[kind]
    validate = AsyncMock(return_value=matching.payload)
    monkeypatch.setattr(ack, "_validate", validate)
    async with AsyncSession() as session:
        read = AsyncMock(side_effect=[rows, [other, matching]])
        monkeypatch.setattr(session, "scalars", read)
        with pending_manifest_reads(session):
            if kind in ("current", "legacy"):
                # The first matching branch still verifies the canonical receipt.
                async def reject(*args, **kwargs):
                    raise ValueError("MALFORMED_SYNTHETIC_PROOF")

                monkeypatch.setattr(current.recovery, "_now", reject)
                monkeypatch.setattr(stopped, "_proof", reject)
                with pytest.raises(
                    ValueError,
                    match=current.BLOCKED if kind == "current" else "MALFORMED_SYNTHETIC_PROOF",
                ):
                    await stopped.preparation_closed(session, row, now=now, queue_read_only=True)
            else:
                assert await stopped.preparation_closed(
                    session, row, now=now, queue_read_only=True
                ) is (kind == "ack")
            with pytest.raises(ValueError, match=ack.BLOCKED):
                await stopped.preparation_closed(session, row, now=now, queue_read_only=True)
        assert read.await_count == 2
        assert validate.await_count == int(kind == "ack")
        for call in read.await_args_list:
            query = call.args[0]
            compiled = query.compile(
                dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
            )
            sql = str(compiled)
            assert all(
                x in sql
                for x in (
                    current.ACTION,
                    stopped.ACTION,
                    ack.ACTION,
                    str(row.id),
                    str(row.account_id),
                )
            )
            assert query.get_execution_options()["populate_existing"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("action", [current.ACTION, stopped.ACTION, ack.ACTION])
async def test_duplicate_audits_still_block_the_first_matching_disposition(monkeypatch, action):
    row = SimpleNamespace(id=uuid4(), account_id=uuid4())
    audit = SimpleNamespace(action=action, payload={"request_id": str(row.id)})
    async with AsyncSession() as session:
        read = AsyncMock(return_value=[audit, audit])
        monkeypatch.setattr(session, "scalars", read)
        with pending_manifest_reads(session), pytest.raises(ValueError):
            await stopped.preparation_closed(
                session, row, now=datetime.now(UTC), queue_read_only=True
            )
        read.assert_awaited_once()
