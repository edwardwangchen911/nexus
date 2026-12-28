"""The DB proof cannot mint an attempt or hide a failed inspection."""

from datetime import UTC, datetime
from unittest.mock import create_autospec
from uuid import UUID, uuid4

import pytest
from nexus.ops import monitor_unpublished
from nexus.ops.monitor_unpublished import require_unpublished_monitor
from sqlalchemy.ext.asyncio import AsyncSession

_INVALID = "^AGENT_PAPER_RECOVERY_SCOPE_INVALID$"
_AT = datetime(2025, 12, 1, tzinfo=UTC)
pytestmark = pytest.mark.asyncio


@pytest.fixture(autouse=True)
def original_monitor_schema(monkeypatch):
    monkeypatch.setattr(monitor_unpublished, "CURRENT_MIGRATION_HEAD", "0158_astra_budget")


async def test_needs_a_real_identity_aware_time_and_existing_outer_transaction():
    async with AsyncSession() as session:
        with pytest.raises(ValueError, match=_INVALID):
            await require_unpublished_monitor(session, attempt_id=uuid4(), started_at=_AT)
        assert not session.in_transaction()
        async with session.begin():
            for attempt, at in [(UUID(int=0), _AT), (uuid4(), _AT.replace(tzinfo=None))]:
                with pytest.raises(ValueError, match=_INVALID):
                    await require_unpublished_monitor(session, attempt_id=attempt, started_at=at)
            async with session.begin_nested():
                with pytest.raises(ValueError, match=_INVALID):
                    await require_unpublished_monitor(session, attempt_id=uuid4(), started_at=_AT)


@pytest.mark.parametrize("answers", [[None], [False, None], [False, RuntimeError("private")]])
async def test_unknown_results_and_query_failures_are_not_absence(answers):
    session = create_autospec(AsyncSession, instance=True)
    session.in_transaction.return_value = True
    session.in_nested_transaction.return_value = False
    session.new = session.dirty = session.deleted = set()
    session.scalar.side_effect = answers
    with pytest.raises(ValueError, match=_INVALID):
        await require_unpublished_monitor(session, attempt_id=uuid4(), started_at=_AT)
    assert session.scalar.await_count == len(answers)
    session.commit.assert_not_called()
    session.rollback.assert_not_called()
