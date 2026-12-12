"""A saved cancellation is readable only with its original zero-call proof."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.execution import _hash
from nexus.api.research_failure import read_unused_native_cancellation


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        "none",
        "prepared_event",
        "job_duplicate",
        "output_duplicate",
        "output_hash",
        "event_hash",
        "future",
        "executed",
        "route",
        "cleanup",
        "authorization",
    ],
)
async def test_unused_cancel_keeps_exact_proof_and_never_accepts_a_model_call(monkeypatch, damage):
    from nexus.agents.research_stages import routes
    from nexus.paper import research_failure

    now = datetime(2026, 12, 12, tzinfo=UTC)
    rid, iid, jid, oid, owner = (uuid4() for _ in range(5))
    reason = {"reason": "manual_unused_research_cancelled"}
    run = SimpleNamespace(
        id=rid, instrument_id=iid, status="abstained", created_at=now, decision_time=now
    )
    output = SimpleNamespace(
        id=oid,
        run_id=rid,
        sequence=1,
        status="abstained",
        role=None,
        prompt_hash=None,
        intent=None,
        payload=reason,
        created_at=now,
        content_hash=_hash(
            {"status": "abstained", "role": None, "payload": reason, "intent": None}
        ),
    )
    job = SimpleNamespace(
        id=jid,
        payload={"run_id": str(rid)},
        job_type="agent.paper.research",
        scope_kind="instrument",
        scope_id=str(iid),
        effective_at=now,
        created_at=now,
        finished_at=now,
    )
    events = [
        SimpleNamespace(
            sequence=1,
            state="abstained",
            details=reason,
            created_at=now,
            event_hash=_hash({"state": "abstained", "details": reason}),
        )
    ]
    if damage == "prepared_event":
        events[0].sequence = 2
        events.insert(
            0,
            SimpleNamespace(
                sequence=1,
                state="prepared",
                details={},
                created_at=now,
                event_hash=_hash({"state": "prepared", "details": {}}),
            ),
        )
    if damage == "output_hash":
        output.content_hash = "0" * 64
    if damage == "event_hash":
        events[0].event_hash = "0" * 64
    if damage == "future":
        job.finished_at = now + timedelta(seconds=1)
    if damage == "executed":
        events[0].state = "running"
    session = AsyncMock()
    session.scalars.side_effect = [
        [job, job] if damage == "job_duplicate" else [job],
        events,
        [output, output] if damage == "output_duplicate" else [output],
    ]
    session.scalar.return_value = damage == "authorization"
    monkeypatch.setattr(
        routes,
        "selected_route",
        AsyncMock(
            return_value={"kind": "increment" if damage == "route" else "formal", "scope_id": owner}
        ),
    )
    closed = AsyncMock(
        side_effect=ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN") if damage == "cleanup" else None
    )
    monkeypatch.setattr(research_failure, "require_unused_research_member_closed", closed)
    if damage in {"none", "prepared_event"}:
        assert await read_unused_native_cancellation(session, run=run, output=output, now=now)
        assert closed.await_args.kwargs["owner_id"] == owner
        assert closed.await_args.kwargs["member"].run_id == rid
    else:
        with pytest.raises(ValueError):
            await read_unused_native_cancellation(session, run=run, output=output, now=now)


@pytest.mark.asyncio
async def test_unrelated_failure_still_uses_normal_terminal_reader():
    session = AsyncMock()
    assert not await read_unused_native_cancellation(
        session, run=SimpleNamespace(status="failed"), output=None, now=datetime.now(UTC)
    )
    session.scalars.assert_not_awaited()
