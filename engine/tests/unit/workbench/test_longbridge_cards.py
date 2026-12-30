"""The workbench projects persisted research without changing the paper decision."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.api.schemas.workbench import LongbridgeCard, WorkbenchLoopResponse, WorkbenchResponse
from nexus.workbench import read_service
from pydantic import ValidationError
from unit.workbench.test_readiness import cycle, summary

CUTOFF = datetime(2026, 9, 17, 15, 5, tzinfo=UTC)
NOW = CUTOFF + timedelta(seconds=10)


def _card(**changes: object) -> LongbridgeCard:
    return LongbridgeCard.model_validate(
        {
            "symbol": "ONE",
            "cutoff": CUTOFF,
            "received_at": NOW,
            "status": "observed",
            "summary": "已收录常规时段分钟线。",
            "change": None,
            "volume_revisions": 0,
            **changes,
        }
    )


@pytest.mark.parametrize("status", ["unknown", "expired"])
def test_unavailable_card_never_publishes_prices_or_diagnostics(status: str) -> None:
    card = _card(status=status, received_at=None, summary=None, volume_revisions=None)
    assert set(card.model_dump(exclude_none=True)) == {"symbol", "cutoff", "status"}
    for field, value in (("summary", "price"), ("change", "change"), ("volume_revisions", 1)):
        with pytest.raises(ValidationError, match="LONGBRIDGE_CARD_UNAVAILABLE"):
            LongbridgeCard.model_validate({**card.model_dump(), field: value})


@pytest.mark.parametrize("status", ["observed", "previous_close"])
def test_observed_card_requires_a_summary_and_causal_receipt(status: str) -> None:
    row = _card(status=status)
    assert row.status == status
    for invalid in (
        {"summary": None},
        {"received_at": None},
        {"received_at": CUTOFF - timedelta(seconds=1)},
    ):
        with pytest.raises(ValidationError, match="LONGBRIDGE_CARD_INVALID"):
            LongbridgeCard.model_validate({**row.model_dump(), **invalid})
    for key in row.model_dump():
        with pytest.raises(ValidationError, match="Field required"):
            LongbridgeCard.model_validate(row.model_dump(exclude={key}))


@pytest.mark.asyncio
@pytest.mark.parametrize("include_activity", [False, True])
async def test_projection_uses_the_same_account_and_snapshot_without_changing_cycle(
    monkeypatch: pytest.MonkeyPatch, include_activity: bool
) -> None:
    session = AsyncMock()
    account_id = UUID(int=2)
    existing = cycle()
    paper = AsyncMock()
    paper.workbench_cycles.return_value = account_id, (existing,), summary()
    paper.active_orders.return_value = ()
    paper.portfolio.return_value = SimpleNamespace(
        portfolio_id=UUID(int=3), performance=None, initial_capital="100", data_state="EMPTY"
    )
    monkeypatch.setattr(read_service, "PaperReadService", lambda *args: paper)
    loop = WorkbenchLoopResponse(
        status="online",
        reason_code=None,
        started_at=CUTOFF,
        last_seen_at=NOW,
        stale_after_seconds=30,
    )
    service = read_service.WorkbenchReadService(session, NOW)
    compatibility = read_service.WorkbenchCompatibilityResponse(
        status="unknown",
        release_status="unknown",
        expected_process_version="test",
        expected_migration_head="test",
        reported_process_version=None,
        reported_release_revision=None,
        reported_migration_head=None,
        database_migration_heads=(),
    )
    monkeypatch.setattr(service, "_loop_status", AsyncMock(return_value=(loop, compatibility)))
    monkeypatch.setattr(read_service, "read_activity", AsyncMock(return_value=None))
    monkeypatch.setattr(read_service, "read_recent_requests", AsyncMock(return_value=()))
    rows = (_card(),)
    projection = AsyncMock(return_value=rows)
    monkeypatch.setattr(read_service, "workbench_observations", projection)
    result = await service._project(include_activity=include_activity)
    projection.assert_awaited_once_with(session, account_id, NOW)
    assert result.longbridge_observations == rows
    assert result.execution_locked and result.latest_cycle == existing
    assert (
        result.latest_cycle is not None and result.latest_cycle.execution_market.source == "schwab"
    )
    legacy = result.model_dump(exclude={"longbridge_observations"})
    assert WorkbenchResponse.model_validate(legacy).longbridge_observations is None
