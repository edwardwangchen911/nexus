"""A bounded job heartbeat cannot certify a resident general queue consumer."""

from datetime import UTC, datetime, timedelta

import pytest
from nexus import worker
from nexus.domain.ids import new_uuid7
from nexus.persistence.migrations import (
    CURRENT_GENERAL_WORKER_PROCESS_VERSION,
    CURRENT_MIGRATION_HEAD,
)
from nexus.persistence.models.runtime import WorkerHeartbeat
from nexus.readiness import probe_general_worker
from sqlalchemy import create_engine

_NOW = datetime(2026, 12, 10, 14, tzinfo=UTC)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "once",
    [worker._ONCE_WORKER_ID, worker._PORTFOLIO_ONCE_WORKER_ID],
    ids=["agent", "portfolio-decision"],
)
@pytest.mark.parametrize(
    ("resident_age", "expected"),
    [(None, "unavailable"), (31, "stale"), (30, "ready")],
)
async def test_general_readiness_ignores_newer_run_once_heartbeat(once, resident_age, expected):
    seen = {once: _NOW}
    if resident_age is not None:
        seen[f"agent-general-{new_uuid7()}"] = _NOW - timedelta(seconds=resident_age)

    engine = create_engine("sqlite://")
    try:
        with engine.begin() as db:
            table = WorkerHeartbeat.__table__
            table.create(db)
            db.execute(
                table.insert(),
                [
                    {
                        "worker_id": identity,
                        "queue": "general",
                        "process_version": CURRENT_GENERAL_WORKER_PROCESS_VERSION,
                        "migration_head": CURRENT_MIGRATION_HEAD,
                        "started_at": _NOW - timedelta(minutes=1),
                        "seen_at": when,
                    }
                    for identity, when in seen.items()
                ],
            )

            class _Session:
                async def scalar(self, query):
                    # Run the real filter/order/limit while preserving the fixture's UTC
                    # time instead of using SQLite's timezone-naive timestamp decoder.
                    selected = db.scalar(query.with_only_columns(WorkerHeartbeat.worker_id))
                    return None if selected is None else WorkerHeartbeat(seen_at=seen[selected])

            assert await probe_general_worker(_Session(), now=_NOW) == expected
    finally:
        engine.dispose()
