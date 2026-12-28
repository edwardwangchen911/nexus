"""Only the final native claim check can finish a read-only queue inspection."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.ops import manual_paper_host as host
from nexus.paper import current_preparation_acceptance as current
from nexus.paper import independent_unknown_acceptance as independent
from nexus.paper import preparation_unknown_ack as ack
from nexus.paper import scheduled_unknown_acceptance as scheduled


@pytest.fixture
def queue(monkeypatch):
    account = uuid4()
    rows = [SimpleNamespace(account_id=account, id=uuid4()) for _ in range(4)]
    payload = {"request_id": str(rows[1].id), "claim_ids": [str(uuid4()) for _ in range(4)]}
    audit = SimpleNamespace(payload=payload)
    audits = AsyncMock(return_value=(audit,))
    validate = AsyncMock(return_value=payload)
    accepted = AsyncMock(return_value=True)
    monkeypatch.setattr(ack, "_audits", audits)
    monkeypatch.setattr(ack, "_validate", validate)
    monkeypatch.setattr(current, "current_unknown_accepted", AsyncMock(return_value=False))
    monkeypatch.setattr(current, "accepted_claim_ids", AsyncMock(return_value=set()))
    monkeypatch.setattr(scheduled, "_accepted_claims", AsyncMock(return_value=set()))
    monkeypatch.setattr(independent, "independent_unknown_accepted", accepted)

    async def read(_session, row):
        return SimpleNamespace(request_id=row.id, status="unknown")

    monkeypatch.setattr(host, "read_manual_request", read)

    async def peek(*, read_only=True, claims=()):
        session = SimpleNamespace(
            scalar=AsyncMock(side_effect=[datetime.now(UTC), "on"]),
            # Queue candidates, per-request legacy close proofs, then all native claims.
            scalars=AsyncMock(
                side_effect=[SimpleNamespace(all=lambda: rows), *[()] * len(rows), claims]
            ),
        )
        return await host.peek_manual_request(session, account_id=account, read_only=read_only)

    return SimpleNamespace(
        rows=rows, audit=audit, audits=audits, validate=validate, accepted=accepted, peek=peek
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(("read_only", "proofs"), [(True, 2), (False, 5)])
async def test_queue_only_defers_unrelated_proofs_and_preserves_pending(queue, read_only, proofs):
    queue.accepted.side_effect = [True, False, True]
    pending = await queue.peek(read_only=read_only)
    assert pending.request_id == queue.rows[2].id
    assert queue.audits.await_count == 5
    assert queue.validate.await_count == proofs
    assert [call.args[1] for call in queue.accepted.await_args_list] == [
        queue.rows[i] for i in (0, 2, 3)
    ]


@pytest.mark.asyncio
async def test_matching_request_needs_full_proof_even_before_final_account_check(queue):
    queue.validate.side_effect = ValueError(ack.BLOCKED)
    with pytest.raises(ValueError, match=ack.BLOCKED):
        await queue.peek()
    assert queue.audits.await_count == 2
    assert queue.accepted.await_count == 1


@pytest.mark.asyncio
async def test_late_proof_failure_blocks_even_previously_idle_queue(queue):
    proof = queue.audit.payload
    queue.validate.side_effect = [proof, proof, proof, ValueError(ack.BLOCKED)]
    assert await queue.peek() is None
    with pytest.raises(ValueError, match=ack.BLOCKED):
        await queue.peek()
    assert queue.audits.await_count == 10
    assert queue.validate.await_count == 4


@pytest.mark.asyncio
async def test_unrelated_ack_never_releases_an_unsettled_native_claim(queue):
    queue.audit.payload["request_id"] = str(uuid4())
    claim = SimpleNamespace(
        id=uuid4(),
        route="agent-paper-schwab-trigger-v2",
        schema_version="agent_paper_schwab_trigger_v2",
        idempotency_key="2026-12-18T15:00:00+00:00",
        response_payload={},
    )
    with pytest.raises(ValueError, match=ack.BLOCKED):
        await queue.peek(claims=(claim,))
    queue.validate.assert_awaited_once()
    assert queue.accepted.await_count == 4


@pytest.mark.asyncio
async def test_invalid_unrelated_proof_blocks_idle_result(queue):
    queue.audit.payload["request_id"] = str(uuid4())
    queue.validate.side_effect = ValueError(ack.BLOCKED)
    with pytest.raises(ValueError, match=ack.BLOCKED):
        await queue.peek()
    assert queue.audits.await_count == 5
    queue.validate.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["malformed", "duplicate", "late_duplicate"])
async def test_bad_or_extra_acknowledgement_cannot_clear_the_queue(queue, case):
    if case == "malformed":
        queue.audit.payload["request_id"] = "invalid"
    else:
        prior = 4 if case == "late_duplicate" else 0
        queue.audits.side_effect = [(queue.audit,)] * prior + [(queue.audit, queue.audit)]
    with pytest.raises(ValueError, match=ack.BLOCKED):
        await queue.peek()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "account",
        "batch",
        "time",
        "manual_request_id",
        "manual_mode",
        "formal_model_config_id",
        "formal_model_hash",
    ],
)
async def test_pending_explicit_claim_rechecks_the_complete_first_event(monkeypatch, change):
    from datetime import timedelta

    from nexus.paper.research_request import pending_manifest_reads
    from sqlalchemy.ext.asyncio import AsyncSession

    at = datetime.now(UTC)
    row = SimpleNamespace(
        id=uuid4(),
        account_id=uuid4(),
        candidate_batch_id=uuid4(),
        requested_at=at,
        model_config_id=uuid4(),
        mode="research_and_paper",
        model_hash="a" * 64,
    )
    cycle = SimpleNamespace(
        id=uuid4(),
        account_id=row.account_id,
        candidate_batch_id=row.candidate_batch_id,
        decision_time=at,
    )
    event = SimpleNamespace(
        fact_ids={
            "manual_request_id": str(row.id),
            "manual_mode": row.mode,
            "formal_model_config_id": str(row.model_config_id),
            "formal_model_hash": row.model_hash,
        }
    )
    claim = SimpleNamespace(
        route="agent-paper-explicit-manual-v1",
        schema_version="agent_paper_explicit_manual_v1",
        idempotency_key=str(row.id),
        response_payload={
            "outcome": "completed",
            "result": {
                "cycle_id": str(cycle.id),
                "status": "researching",
                "result_code": "RESEARCH_JOBS_PREPARED",
                "replayed": False,
            },
        },
    )
    found = (row, cycle, event)
    async with AsyncSession() as session:
        execute = AsyncMock(return_value=SimpleNamespace(one_or_none=lambda: found))
        monkeypatch.setattr(session, "execute", execute)
        monkeypatch.setattr(
            session, "get", AsyncMock(side_effect=AssertionError("unexpected lazy read"))
        )
        with pending_manifest_reads(session):
            assert await ack._terminal_claim(session, claim, account_id=row.account_id)
            if change == "missing":
                found = None
            elif change == "account":
                cycle.account_id = uuid4()
            elif change == "batch":
                cycle.candidate_batch_id = uuid4()
            elif change == "time":
                cycle.decision_time -= timedelta(seconds=1)
            else:
                event.fact_ids.pop(change)
            assert not await ack._terminal_claim(session, claim, account_id=row.account_id)
        assert execute.await_count == 2
        for call in execute.await_args_list:
            assert call.args[0].get_execution_options()["populate_existing"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("late", [False, True])
async def test_read_only_queue_groups_audits_and_refuses_late_dispositions(
    queue, monkeypatch, late
):
    from nexus.paper.research_request import pending_manifest_reads
    from sqlalchemy.dialects import postgresql
    from sqlalchemy.ext.asyncio import AsyncSession

    rows = queue.rows
    account = rows[0].account_id
    queue.audit.id = uuid4()
    queue.audit.action = ack.ACTION
    accepted = SimpleNamespace(
        id=uuid4(), action=current.ACTION, payload={"request_id": str(rows[0].id)}
    )
    checks = []

    async def validate(_session, row, audits):
        checks.append((row, audits))
        return bool(audits)

    monkeypatch.setattr(current, "_validate_acceptances", validate)
    ids = [queue.audit.id, accepted.id] + ([uuid4()] if late else [])
    async with AsyncSession() as session:
        monkeypatch.setattr(session, "scalar", AsyncMock(side_effect=[datetime.now(UTC), "on"]))
        read = AsyncMock(
            side_effect=[
                SimpleNamespace(all=lambda: rows),
                (accepted, queue.audit),
                (),
                ids,
            ]
        )
        monkeypatch.setattr(session, "scalars", read)
        with pending_manifest_reads(session):
            if late:
                with pytest.raises(ValueError, match="MANUAL_RESULT_UNKNOWN"):
                    await host.peek_manual_request(session, account_id=account, read_only=True)
            else:
                assert (
                    await host.peek_manual_request(session, account_id=account, read_only=True)
                    is None
                )
        assert checks == [(rows[0], [accepted])] + [(row, []) for row in rows[1:]]
        assert queue.validate.await_count == 2
        assert queue.accepted.await_count == 2
        assert read.await_count == 4
        first, last = [
            str(
                call.args[0].compile(
                    dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
                )
            )
            for call in read.await_args_list[1::2]
        ]
        assert all(str(row.id) in first and str(row.id) in last for row in rows)
        assert last.startswith("SELECT audit_events.id ")
