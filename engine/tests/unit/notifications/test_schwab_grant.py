"""The Schwab operator grant does not inherit the other Bark senders' permissions."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.notifications import schwab_grant as grants
from nexus.notifications.bark_sec_permits import BarkSecConsumer
from nexus.paper.host_probe_state import ResearchOnlyState
from nexus.persistence.models.runtime import AuditEvent
from sqlalchemy.ext.asyncio import AsyncSession

pytestmark = pytest.mark.asyncio


@pytest.fixture
def scope(monkeypatch):
    now = datetime(2026, 12, 29, 15, tzinfo=UTC)
    # Default authorization still requires a healthy host without a separate opt-in.
    monkeypatch.setattr("nexus.notifications.fault_grant._latest", AsyncMock(return_value=None))
    hold_id = uuid4()
    monkeypatch.setattr(grants, "_clock", AsyncMock(return_value=now))
    monkeypatch.setattr(grants, "_holds", AsyncMock(return_value={hold_id: "d" * 64}))
    monkeypatch.setattr(grants, "_fence_change", AsyncMock())
    monkeypatch.setattr(grants, "require_bark_sec_send_fence", AsyncMock())
    monkeypatch.setattr(grants, "require_bark_sec_host_send", AsyncMock())
    monkeypatch.setattr(grants, "append_audit_event", AsyncMock())
    host = ResearchOnlyState.model_construct(operation_id=str(uuid4()), consecutive=0)
    monkeypatch.setattr(grants, "latest_probe_state", AsyncMock(return_value=host))
    return {
        "grant_id": uuid4(),
        "account_id": uuid4(),
        "consumer": BarkSecConsumer("b" * 64, "c" * 64),
        "hold_ids": (hold_id,),
    }


def _empty():
    session = AsyncMock(spec=AsyncSession)
    session.get.return_value = None
    session.scalars.return_value = []
    session.scalar.side_effect = [None, "71"]
    return session


async def _issued(scope):
    session = _empty()
    await grants.issue(session, **scope)
    session.get.return_value = session.add.call_args.args[0]
    issued = AuditEvent(**grants.append_audit_event.await_args.kwargs)
    session.scalars.return_value = [issued]
    session.scalar.side_effect = None
    session.scalar.return_value = "72"
    return session


async def test_grant_requires_separate_commit_and_exact_consumer(scope):
    key = scope["grant_id"]
    session = _empty()
    assert (
        await grants.read_status(session, grant_id=key, account_id=scope["account_id"])
        == "not_found"
    )
    with pytest.raises(ValueError, match=grants.INACTIVE):
        await grants.require_live(session, grant_id=key)
    session = await _issued(scope)
    session.scalar.return_value = "71"
    with pytest.raises(ValueError, match=grants.INVALID):
        await grants.require_live(session, grant_id=key)
    session.scalar.return_value = "72"
    assert (
        await grants.read_status(session, grant_id=key, account_id=scope["account_id"]) == "issued"
    )
    grant = await grants.require_live(session, grant_id=key)
    assert grant.account_id == scope["account_id"]
    assert await grants.require_live(session, grant_id=key, consumer=scope["consumer"]) == grant
    for wrong in [BarkSecConsumer("a" * 64, "c" * 64), BarkSecConsumer("b" * 64, "a" * 64)]:
        with pytest.raises(ValueError, match=grants.INACTIVE):
            await grants.require_live(session, grant_id=key, consumer=wrong)
    grants.require_bark_sec_send_fence.assert_awaited_with(session)


async def test_revocation_survives_host_outage_and_cannot_be_reissued(scope):
    session = await _issued(scope)
    key = scope["grant_id"]
    await grants.issue(session, **scope)
    grants.append_audit_event.assert_awaited_once()
    grants.latest_probe_state.return_value = None
    await grants.revoke(session, grant_id=key, account_id=scope["account_id"])
    session.scalars.return_value.append(AuditEvent(**grants.append_audit_event.await_args.kwargs))
    await grants.revoke(session, grant_id=key, account_id=scope["account_id"])
    grants._fence_change.assert_awaited_with(session)
    assert grants.append_audit_event.await_count == 2
    assert (
        await grants.read_status(session, grant_id=key, account_id=scope["account_id"]) == "revoked"
    )
    with pytest.raises(ValueError, match=grants.INACTIVE):
        await grants.require_live(session, grant_id=key)
    with pytest.raises(ValueError, match=grants.INVALID):
        await grants.issue(session, **scope)


async def test_reject_second_grant_and_partial_or_duplicate_coverage(scope):
    session = _empty()
    session.scalar.side_effect = [uuid4()]
    with pytest.raises(ValueError, match=grants.INVALID):
        await grants.issue(session, **scope)
    for ids in ((), scope["hold_ids"] * 2, (uuid4(),)):
        with pytest.raises(ValueError, match=grants.INVALID):
            await grants.issue(session, **(scope | {"hold_ids": ids}))
    grants.append_audit_event.assert_not_awaited()


@pytest.mark.parametrize("change", ["owner", "route", "hash", "timestamp", "audit", "duplicate"])
async def test_reject_mismatched_records(scope, change):
    session = await _issued(scope)
    row = session.get.return_value
    if change == "owner":
        row.actor_id = "another-actor"
    elif change == "route":
        row.route = "bark-diagnostic-single-v1"
    elif change == "hash":
        row.request_hash = "0" * 64
    elif change == "timestamp":
        row.created_at -= timedelta(seconds=1)
    elif change == "audit":
        session.scalars.return_value[0].payload = {}
    elif change == "duplicate":
        session.scalars.return_value *= 2
    with pytest.raises(ValueError, match=grants.INVALID):
        await grants.require_live(session, grant_id=scope["grant_id"])


@pytest.mark.parametrize("change", ["pause", "missing", "changed_hold", "new_hold", "future"])
async def test_require_live_rechecks_operational_limits(scope, change):
    session = await _issued(scope)
    key = scope["grant_id"]
    await grants.require_live(session, grant_id=key)
    host = grants.latest_probe_state.return_value
    if change == "pause":
        grants.latest_probe_state.return_value = host.model_copy(update={"consecutive": 1})
    elif change == "missing":
        grants.latest_probe_state.return_value = None
    elif change == "changed_hold":
        grants._holds.return_value[scope["hold_ids"][0]] = "0" * 64
    elif change == "new_hold":
        grants._holds.return_value[uuid4()] = "0" * 64
    elif change == "future":
        grants._clock.return_value -= timedelta(seconds=1)
    with pytest.raises(ValueError, match=grants.INACTIVE):
        await grants.require_live(session, grant_id=key, consumer=scope["consumer"])
