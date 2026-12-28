"""Before the decision date an empty current-day read is not an integrity finding."""

from datetime import UTC, date, datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.research import current_identity_storage as identity


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("target", "hour"),
    [(date(2026, 12, 21), 5), (date(2026, 7, 6), 4)],
)
async def test_wait_for_new_york_session_keeps_same_day_validation(monkeypatch, target, hour):
    read = AsyncMock(return_value={})
    monkeypatch.setattr(identity, "read_identity_bindings", read)
    db = AsyncMock()
    instrument = uuid4()

    async def status(at, day=target):
        return await identity.inspect_identity_binding_snapshot(
            db, instrument_id=instrument, as_of=at, snapshot=None, decision_session=day
        )

    before = datetime(target.year, target.month, target.day, hour - 1, 59, 59, tzinfo=UTC)
    assert await status(before) == {
        "reason": "RESEARCH_IDENTITY_AWAITING_DECISION_DATE",
        "evidence_status": "unknown",
        "snapshot_status": "missing",
    }
    read.assert_not_awaited()
    midnight = before.replace(hour=hour, minute=0, second=0)
    missing = await status(midnight)
    assert missing == {
        "reason": "RESEARCH_IDENTITY_EVIDENCE_MISSING_OR_INVALID",
        "evidence_status": "unknown",
        "snapshot_status": "missing",
    }
    read.assert_awaited_once_with(
        db, instrument_id=instrument, as_of=midnight, decision_session=target
    )
    read.return_value = {uuid4(): object()}
    assert await status(midnight) == {
        "reason": "RESEARCH_IDENTITY_SNAPSHOT_MISSING",
        "evidence_status": "ready",
        "snapshot_status": "missing",
    }
    read.return_value = {}
    assert await status(midnight, target.replace(day=target.day - 1)) == missing
