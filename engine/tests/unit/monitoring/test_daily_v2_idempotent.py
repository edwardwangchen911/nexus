"""Immutable daily results need their original scope, receipts and audit trail."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, call
from uuid import uuid4

import pytest
from nexus.agents import paper_context
from nexus.monitoring import daily_v2_consumption, daily_v2_reconciliation, reconciliation, storage
from nexus.persistence.models.monitoring import MonitorCoverageReceipt, MonitorDailyEventReceipt
from nexus.persistence.models.runtime import AuditEvent


@pytest.fixture
def history(monkeypatch):
    now = datetime.now(UTC)
    account, instrument = uuid4(), uuid4()
    run = SimpleNamespace(
        id=uuid4(), instrument_id=instrument, decision_time=now, status="completed"
    )
    cycle = SimpleNamespace(id=uuid4(), account_id=account, decision_time=now)
    pending = SimpleNamespace(
        cycle_id=cycle.id, account_id=account, instrument_id=instrument, decision_time=now
    )
    paper = SimpleNamespace(cycle_id=cycle.id, pending_monitoring_v2=pending)
    rows = [
        MonitorCoverageReceipt(
            id=uuid4(),
            account_id=account,
            instrument_id=instrument,
            run_id=run.id,
            kind=kind,
            research_as_of=now,
            status="gap",
            reason="MONITOR_NO_APPROVED_CONDITION",
        )
        for kind in ("price", "disclosure")
    ]
    proofs = [
        MonitorDailyEventReceipt(
            id=uuid4(),
            account_id=account,
            instrument_id=instrument,
            run_id=run.id,
            cycle_id=cycle.id,
        )
        for _ in range(2)
    ]

    def audit(action, **payload):
        return AuditEvent(
            actor_id="research-monitor",
            action="research.monitor." + action,
            schema_version="daily_monitor_consumption_v2",
            payload={"run_id": str(run.id), **payload},
        )

    result = audit(
        "daily_events_reconciled",
        consumed_count=2,
        coverage_ids=[str(r.id) for r in rows],
        execution_locked=True,
    )
    audits = [result, *(audit("daily_event_covered", receipt_id=str(p.id)) for p in proofs)]
    lock = AsyncMock()
    full = AsyncMock(side_effect=ValueError("original source rejected"))
    frozen = AsyncMock(return_value=paper)
    validate = AsyncMock(return_value=True)
    monkeypatch.setattr(storage, "lock_security", lock)
    monkeypatch.setattr(reconciliation, "_scope_evidence", full)
    monkeypatch.setattr(paper_context, "read_frozen_daily_monitoring_context", frozen)
    monkeypatch.setattr(daily_v2_consumption, "validate_daily_event_receipt", validate)

    async def scalars(query):
        lock.assert_awaited_once_with(session, account_id=account, instrument_id=instrument)
        return {MonitorCoverageReceipt: rows, MonitorDailyEventReceipt: proofs, AuditEvent: audits}[
            query.column_descriptions[0]["expr"]
        ]

    session = SimpleNamespace(scalars=scalars, get=AsyncMock(return_value=cycle))

    async def reconcile(*, new=False):
        return await daily_v2_reconciliation.reconcile_daily_event_run(
            session, account_id=account, run=run, now=now, new_receipts_only=new
        )

    return SimpleNamespace(
        rows=rows,
        proofs=proofs,
        audits=audits,
        result=result,
        frozen=frozen,
        cycle=cycle,
        pending=pending,
        full=full,
        validate=validate,
        reconcile=reconcile,
        session=session,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("new", [False, True])
async def test_history_checks_every_consumption_without_reissuing(history, new):
    h = history
    assert await h.reconcile(new=new) == (() if new else tuple(h.rows))
    assert h.validate.await_args_list == [call(h.session, proof.id) for proof in h.proofs]
    h.full.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        "missing_side",
        "duplicate_side",
        "extra_side",
        "wrong_stock",
        "wrong_account",
        "wrong_run",
        "wrong_cycle_owner",
        "wrong_cycle_time",
        "wrong_pending_owner",
        "wrong_pending_stock",
        "wrong_pending_cycle",
        "wrong_pending_time",
        "missing_snapshot",
        "missing_proof",
        "broken_proof",
        "orphan_proof",
        "orphan_audit",
        "orphan_covered",
        "wrong_proof_account",
        "wrong_proof_stock",
        "missing_audit",
        "duplicate_audit",
        "wrong_actor",
        "wrong_schema",
        "wrong_action",
        "wrong_audit_run",
        "duplicate_ids",
        "mapping_ids",
        "wrong_id",
        "boolean_count",
        "wrong_count",
        "wrong_covered_id",
    ],
)
async def test_partial_or_conflicting_history_never_reopens_issuance(history, damage):
    h = history
    payload = h.result.payload
    match damage:
        case "missing_side":
            h.rows.pop()
        case "duplicate_side":
            h.rows[1].kind = "price"
        case "extra_side":
            h.rows.append(h.rows[0])
        case "wrong_stock":
            h.rows[0].instrument_id = uuid4()
        case "wrong_account":
            h.rows[0].account_id = uuid4()
        case "wrong_run":
            h.rows[0].run_id = uuid4()
        case "wrong_cycle_owner":
            h.cycle.account_id = uuid4()
        case "wrong_cycle_time":
            h.cycle.decision_time = None
        case "wrong_pending_owner":
            h.pending.account_id = uuid4()
        case "wrong_pending_stock":
            h.pending.instrument_id = uuid4()
        case "wrong_pending_cycle":
            h.pending.cycle_id = uuid4()
        case "wrong_pending_time":
            h.pending.decision_time = None
        case "missing_snapshot":
            h.frozen.return_value = None
        case "missing_proof":
            h.proofs.pop()
        case "broken_proof":
            h.validate.side_effect = [True, False]
        case "orphan_proof":
            h.rows.clear()
            h.audits.clear()
        case "orphan_audit" | "orphan_covered":
            h.rows.clear()
            h.proofs.clear()
            h.audits[:] = [h.audits[0 if damage == "orphan_audit" else 1]]
        case "wrong_proof_account":
            h.proofs[0].account_id = uuid4()
        case "wrong_proof_stock":
            h.proofs[0].instrument_id = uuid4()
        case "missing_audit":
            h.audits.remove(h.result)
        case "duplicate_audit":
            h.audits.append(h.result)
        case "wrong_actor":
            h.result.actor_id = "other"
        case "wrong_schema":
            h.result.schema_version = "other"
        case "wrong_action":
            h.result.action = "other"
        case "wrong_audit_run":
            payload["run_id"] = str(uuid4())
        case "duplicate_ids":
            payload["coverage_ids"] *= 2
        case "mapping_ids":
            payload["coverage_ids"] = dict.fromkeys(payload["coverage_ids"])
        case "wrong_id":
            payload["coverage_ids"][0] = str(uuid4())
        case "boolean_count":
            payload["consumed_count"] = True
        case "wrong_count":
            payload["consumed_count"] = 0
        case "wrong_covered_id":
            h.audits[1].payload["receipt_id"] = str(uuid4())
        case _:
            raise AssertionError(damage)
    with pytest.raises(ValueError, match="MONITOR_DAILY_EVENT_RESULT_UNVERIFIED"):
        await h.reconcile(new=True)
    h.full.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode", ["zero", "zero_no_audit", "gap", "mixed", "wrong_status", "gap_audit", "gap_proof"]
)
async def test_empty_consumption_requires_precise_original_outcome(history, mode):
    h = history
    h.result.payload["consumed_count"] = 0
    if mode != "gap_proof":
        h.proofs.clear()
    h.audits[:] = [h.result] if mode in {"zero", "gap_audit", "mixed"} else []
    if not mode.startswith("zero"):
        for row in h.rows:
            row.reason = "MONITOR_DAILY_REPLACEMENT_REJECTED"
    if mode == "mixed":
        h.rows[0].reason = "MONITOR_NO_APPROVED_CONDITION"
    if mode == "wrong_status":
        h.rows[0].status = "unknown"
    if mode in {"zero", "gap"}:
        assert await h.reconcile() == tuple(h.rows)
    else:
        with pytest.raises(ValueError, match="MONITOR_DAILY_EVENT_RESULT_UNVERIFIED"):
            await h.reconcile()
    h.full.assert_not_awaited()
    h.validate.assert_not_awaited()


@pytest.mark.asyncio
async def test_only_first_result_reaches_full_source_proof(history):
    h = history
    h.rows.clear()
    h.proofs.clear()
    h.audits.clear()
    with pytest.raises(ValueError, match="original source rejected"):
        await h.reconcile()
    h.full.assert_awaited_once()
    h.frozen.assert_not_awaited()
