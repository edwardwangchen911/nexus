"""Only a rolled-back local receipt can be retried, with the original confirmation."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from nexus.notifications import schwab_alert
from nexus.outbox.failure import ProviderAcceptedAuditBusy
from sqlalchemy.exc import DBAPIError

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize(
    "sqlstate,disconnected,active",
    [("57014", False, True), ("55P03", True, True), ("55P03", False, False)],
)
async def test_statement_timeout_or_damaged_transaction_never_retries(
    monkeypatch, sqlstate, disconnected, active
):
    now = datetime.now(UTC)
    session = MagicMock(is_active=active)
    session.scalar = AsyncMock(return_value=now)
    failure = DBAPIError(
        None, None, SimpleNamespace(sqlstate=sqlstate), connection_invalidated=disconnected
    )
    append = AsyncMock(side_effect=failure)
    monkeypatch.setattr(schwab_alert, "append_audit_event", append)
    with pytest.raises(DBAPIError) as caught:
        await schwab_alert._record_acceptance(
            session,
            worker="schwab-alert",
            accepted=schwab_alert.ACCEPTED,
            schema=schwab_alert.EVENT[1],
            event_id=uuid4(),
            deadline=now + timedelta(seconds=10),
        )
    assert caught.value is failure
    append.assert_awaited_once()


async def test_receipt_wait_cannot_restart_the_send_clock(monkeypatch):
    now = datetime.now(UTC)
    session = MagicMock(is_active=True)
    session.scalar = AsyncMock(side_effect=[now, now + timedelta(seconds=1)])
    append = AsyncMock(side_effect=DBAPIError(None, None, SimpleNamespace(sqlstate="55P03")))
    monkeypatch.setattr(schwab_alert, "append_audit_event", append)
    with pytest.raises(ProviderAcceptedAuditBusy):
        await schwab_alert._record_acceptance(
            session,
            worker="schwab-alert",
            accepted=schwab_alert.ACCEPTED,
            schema=schwab_alert.EVENT[1],
            event_id=uuid4(),
            deadline=now + timedelta(seconds=2),
        )
    append.assert_awaited_once()
