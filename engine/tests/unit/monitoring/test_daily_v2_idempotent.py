"""Existing immutable results retain exact ownership and consumption completeness."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.monitoring import daily_v2_consumption, daily_v2_reconciliation, reconciliation, storage


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        "none",
        "missing_side",
        "wrong_stock",
        "wrong_account",
        "missing_consumption",
        "bad_consumption",
        "missing_audit",
        "duplicate_ids",
        "mapping_ids",
        "boolean_count",
    ],
)
async def test_receipt_readback_rejects_incomplete_or_misbound_history(monkeypatch, damage):
    account, instrument, run_id = uuid4(), uuid4(), uuid4()
    run = SimpleNamespace(id=run_id, instrument_id=instrument)
    rows = [
        SimpleNamespace(
            id=uuid4(),
            account_id=account,
            instrument_id=instrument,
            kind=kind,
            reason="MONITOR_INSTALLED",
        )
        for kind in ("price", "disclosure")
    ]
    proof = SimpleNamespace(id=uuid4())
    audit = SimpleNamespace(
        payload={"consumed_count": 1, "coverage_ids": [str(r.id) for r in rows]}
    )
    if damage == "duplicate_ids":
        audit.payload["coverage_ids"].append(str(rows[0].id))
    if damage == "mapping_ids":
        audit.payload["coverage_ids"] = dict.fromkeys(audit.payload["coverage_ids"])
    if damage == "boolean_count":
        audit.payload["consumed_count"] = True
    if damage == "missing_side":
        rows.pop()
    if damage == "wrong_stock":
        rows[0].instrument_id = uuid4()
    if damage == "wrong_account":
        rows[0].account_id = uuid4()
    session = SimpleNamespace(
        scalars=AsyncMock(
            side_effect=[
                rows,
                [] if damage == "missing_consumption" else [proof],
                [] if damage == "missing_audit" else [audit],
            ]
        )
    )
    monkeypatch.setattr(storage, "lock_security", AsyncMock())
    full = AsyncMock(side_effect=AssertionError("no history rebuild"))
    monkeypatch.setattr(reconciliation, "_scope_evidence", full)
    monkeypatch.setattr(
        daily_v2_consumption,
        "validate_daily_event_receipt",
        AsyncMock(return_value=damage != "bad_consumption"),
    )
    call = daily_v2_reconciliation.reconcile_daily_event_run(
        session, account_id=account, run=run, now=datetime.now(UTC)
    )
    if damage == "none":
        assert await call == tuple(rows)
    else:
        with pytest.raises(ValueError, match="MONITOR_DAILY_EVENT_RESULT_UNVERIFIED"):
            await call
    full.assert_not_awaited()


@pytest.mark.asyncio
async def test_first_result_still_requires_original_full_source_proof(monkeypatch):
    session = SimpleNamespace(scalars=AsyncMock(return_value=[]))
    monkeypatch.setattr(storage, "lock_security", AsyncMock())
    full = AsyncMock(side_effect=ValueError("original source rejected"))
    monkeypatch.setattr(reconciliation, "_scope_evidence", full)
    with pytest.raises(ValueError, match="original source rejected"):
        await daily_v2_reconciliation.reconcile_daily_event_run(
            session,
            account_id=uuid4(),
            run=SimpleNamespace(id=uuid4(), instrument_id=uuid4()),
            now=datetime.now(UTC),
        )
    full.assert_awaited_once()
