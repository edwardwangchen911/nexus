"""Mature regular windows require both exact full-universe data and publication."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.notifications import fault_probe as probe
from nexus.ops import longbridge_research as lb

START = datetime(2026, 12, 30, 14, 30, tzinfo=UTC)
END = START + timedelta(minutes=210)
DAY = SimpleNamespace(market_open_at=START, market_close_at=END)
FIRST = START + lb.INTERVAL


@pytest.mark.parametrize(
    ("at", "slot"),
    [
        (START, None),
        (FIRST + lb.GRACE - timedelta(microseconds=1), None),
        (FIRST + lb.GRACE, FIRST),
        (FIRST + lb.GRACE + lb.INTERVAL, FIRST + lb.INTERVAL),
        (END + lb.GRACE, END),
        (END + lb.GRACE + lb.INTERVAL, None),
    ],
)
def test_deadline_and_short_session(at, slot):
    assert probe.mature_slot(DAY, START, at) == slot
    assert probe.mature_slot(DAY, at, at) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["ok", "claim_missing", "no_publication", "partial", "wrong_attempt", "invalid", "late"]
)
async def test_only_exact_full_publication_can_clear_missing(case):
    instrument, batch, attempt = uuid4(), uuid4(), uuid4()
    now = FIRST + timedelta(seconds=10)
    bars = [
        dict(
            timestamp=int((START + timedelta(minutes=i)).timestamp()),
            high="22",
            low="11",
            open="12",
            close="21",
            volume=2,
        )
        for i in range(6)
    ]
    window = lb.Window(START, FIRST, FIRST + lb.GRACE, FIRST + lb.INTERVAL + lb.GRACE, False, False)
    receipt = lb.Receipt(now, {"symbol": "AAPL.US", "candlesticks": bars})
    row = lb.analyze(window, "AAPL", instrument, batch, attempt, receipt, None, now)
    row.id = uuid4()
    claim = SimpleNamespace(id=attempt, payload={"historical": False})
    publication = SimpleNamespace(available_at=now, payload={"batch_id": str(batch), "count": 1})
    if case == "claim_missing":
        claim = None
    if case == "no_publication":
        publication = None
    if case == "wrong_attempt":
        row.payload["attempt"] = str(uuid4())
    if case == "late":
        row.available_at = now + timedelta(seconds=1)
    if case == "invalid":
        row.payload["status"] = "unknown"
    permit = SimpleNamespace(batch_id=batch, account_id=uuid4())
    binding = SimpleNamespace(account_id=permit.account_id, candidate_instrument_ids=[instrument])
    db = SimpleNamespace(
        get=AsyncMock(return_value=binding),
        scalar=AsyncMock(side_effect=[claim, publication]),
        scalars=AsyncMock(return_value=[] if case == "partial" else [row]),
    )
    assert await probe.complete(db, permit, FIRST) is (case == "ok")


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["sec", "stage", "cycle", "closed"])
async def test_research_only_looks_forward_from_grant_and_current_window(kind):
    now = FIRST + lb.GRACE
    cycle = uuid4()
    permit = SimpleNamespace(account_id=uuid4(), batch_id=uuid4(), issued_at=FIRST)
    execute = AsyncMock(
        return_value=SimpleNamespace(first=lambda: SimpleNamespace(kind=kind, cycle_id=cycle))
    )
    db = SimpleNamespace(execute=execute)
    assert await probe.read(db, permit, now, "research") == (kind, cycle)
    assert execute.await_args.args[1] == dict(
        since=FIRST, now=now, account=permit.account_id, batch=permit.batch_id
    )
    permit.issued_at = START
    execute.return_value = SimpleNamespace(first=lambda: None)
    assert await probe.read(db, permit, now, "research") is None
    assert execute.await_args.args[1]["since"] == now - lb.INTERVAL
