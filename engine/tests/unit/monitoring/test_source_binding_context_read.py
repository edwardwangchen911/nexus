"""The source consumer uses the context it just validated, never a prior call's result."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.monitoring import admission, source_qualification
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.monitoring import MonitorTrigger


class ConsumerBoundary(Exception):
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize("scope", ["verified", "absent", "changed"])
async def test_source_binding_reuses_context_only_with_the_same_verified_owner(monkeypatch, scope):
    from nexus.agents import comparison_manifest

    account = uuid4()
    run = SimpleNamespace(
        id=uuid4(),
        data_snapshot_id=uuid4(),
        instrument_id=uuid4(),
        decision_time=datetime(2026, 12, 11, tzinfo=UTC),
        actor_id=f"monitor:{account}",
    )
    member = SimpleNamespace(account_id=account, job_id=uuid4(), trigger_id=uuid4())
    bound = (object(), object())
    reader = AsyncMock(return_value=bound)
    monkeypatch.setattr(comparison_manifest, "require_business_run", lambda *_: None)
    monkeypatch.setattr(source_qualification, "is_monitor_snapshot", lambda _: True)
    owner = object()
    if scope != "absent":
        monkeypatch.setattr(
            source_qualification,
            "current_daily_sec_parses",
            lambda _: owner if scope == "verified" else object(),
        )
    monkeypatch.setattr(admission, "read_monitor_context", reader)
    reread = AsyncMock(return_value=bound)
    monkeypatch.setattr(source_qualification, "read_monitor_context", reread)
    identity = AsyncMock(return_value=member)
    monkeypatch.setattr(admission, "_require_increment_binding_identity", identity)
    trigger_reads = 0

    async def get(model, _id):
        nonlocal trigger_reads
        if model is DataSnapshot:
            return SimpleNamespace(payload={})
        if model is MonitorTrigger:
            trigger_reads += 1
            if trigger_reads % 2 == 0:
                raise ConsumerBoundary  # Stop after binding, before remaining independent gates.
        return object()

    session = SimpleNamespace(scalar=AsyncMock(return_value=member), get=AsyncMock(side_effect=get))
    kwargs = dict(run=run, output=None, intent=None, account_id=account, now=run.decision_time)
    for call in range(2):
        with pytest.raises(ConsumerBoundary):
            await source_qualification._qualify_source(session, **kwargs)
        assert reader.await_count == call + 1
        assert reread.await_count == (0 if scope == "verified" else call + 1)
        assert identity.await_args.kwargs["bound"] is bound
    # Failure in the actual source read must never reuse either previous result.
    reader.side_effect = ValueError("SOURCE_NO_LONGER_VALID")
    with pytest.raises(ValueError, match="SOURCE_NO_LONGER_VALID"):
        await source_qualification._qualify_source(session, **kwargs)
    assert reader.await_count == 3
    assert identity.await_count == 2
    reader.side_effect = None
    reader.return_value = None
    trigger_reads = 0  # Begin a new failed-read case, before the consumer boundary.
    with pytest.raises(ValueError, match="MONITOR_INCREMENT_BINDING_INVALID"):
        await source_qualification._qualify_source(session, **kwargs)
    assert identity.await_count == 2
    assert reader.await_count == 4
    assert reread.await_count == (0 if scope == "verified" else 2)
