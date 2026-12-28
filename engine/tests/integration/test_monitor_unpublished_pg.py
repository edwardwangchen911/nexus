"""Isolated 0158 monitor recovery. No service, credentials or live database."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import asyncpg
import pytest
from alembic import command
from alembic.config import Config
from integration.test_job_leases import _NOW, _enqueue
from nexus.audit.service import append_audit_event
from nexus.jobs.models import JobType, QueueName
from nexus.jobs.repository import claim_next_job, upsert_worker_heartbeat
from nexus.ops import monitor_unpublished
from nexus.ops.monitor_unpublished import require_unpublished_monitor
from nexus.paper.host_probe_state import ROUTE
from nexus.persistence.models.runtime import IdempotencyRecord, OutboxEvent
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

_AT = datetime(2025, 12, 1, tzinfo=UTC)
_INVALID = "^AGENT_PAPER_RECOVERY_SCOPE_INVALID$"
pytestmark = pytest.mark.asyncio


@pytest.fixture(autouse=True)
def original_monitor_schema(migrated_database_url, monkeypatch):
    """Exercise the original 0158 fence on a disposable clone at that exact revision."""
    command.downgrade(Config("engine/alembic.ini"), "0158_astra_budget")
    monkeypatch.setattr(monitor_unpublished, "CURRENT_MIGRATION_HEAD", "0158_astra_budget")


async def _check(session: AsyncSession, target: UUID) -> None:
    await require_unpublished_monitor(session, attempt_id=target, started_at=_AT)


async def _heartbeat(session: AsyncSession, worker: str) -> None:
    await upsert_worker_heartbeat(
        session,
        queue=QueueName.AGENT_PAPER,
        worker_id=worker,
        process_version="monitor-test",
        migration_head="0158_astra_budget",
        started_at=_AT - timedelta(days=8),
        seen_at=_AT - timedelta(days=7),
    )


async def _seed(session: AsyncSession, target: UUID, kind: str) -> None:
    base = f"agent-paper-loop-{target}"
    worker = f"{base}:manual:{'a' * 64}"
    if kind in {"heartbeat", "manual"}:
        await _heartbeat(session, base if kind == "heartbeat" else worker)
    elif kind in {"key", "operation"}:
        session.add(
            IdempotencyRecord(
                actor_id="local-test",
                route=ROUTE,
                idempotency_key=worker if kind == "key" else "unrelated",
                request_hash="1" * 64,
                schema_version="probe-v1",
                response_payload={"operation_id": str(target)} if kind == "operation" else {},
            )
        )
    elif kind in {"restricted", "managed"}:
        payload: dict[str, object] = {"operation_id": str(uuid4())}
        if kind == "restricted":
            payload["restricted_worker"] = worker
        else:
            payload["managed_capture"] = {"activation": str(target)}
        await append_audit_event(
            session,
            actor_id="research-monitor",
            action="research.monitor.disclosure_refresh_claimed",
            schema_version="monitor-test",
            occurred_at=_AT - timedelta(days=30),
            payload=payload,
        )
    elif kind in {"job", "claim"}:
        await _enqueue(
            session,
            job_type=JobType.QUALITY_FREEZE,
            payload={"worker": worker} if kind == "job" else {},
        )
        if kind == "claim":
            assert await claim_next_job(
                session, queue=QueueName.GENERAL, worker_id=worker, now=_NOW
            )
    else:
        assert kind == "notification"
        session.add(
            OutboxEvent(
                aggregate_id=uuid4(),
                event_type="test",
                schema_version="notice-test",
                payload={"operation_id": str(target)},
            )
        )


@pytest.mark.parametrize(
    "kind",
    [
        "heartbeat",
        "manual",
        "key",
        "operation",
        "managed",
        "restricted",
        "job",
        "claim",
        "notification",
    ],
)
async def test_any_historical_residue_blocks_only_its_own_attempt(migrated_database_url, kind):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    target, other = uuid4(), uuid4()
    try:
        async with factory.begin() as session:
            await _seed(session, target, kind)
            await _heartbeat(session, f"agent-paper-loop-{uuid4()}")
        async with factory.begin() as session:
            await _check(session, other)
            # Same transaction may publish the new host after the proof.
            await _heartbeat(session, f"agent-paper-loop-{uuid4()}")
        with pytest.raises(ValueError, match=_INVALID):
            async with factory.begin() as session:
                await _check(session, target)
    finally:
        await factory.kw["bind"].dispose()


async def test_no_stale_snapshot_or_late_commit_gap(migrated_database_url):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    target = uuid4()
    try:
        # Even an idle transaction with no writes might issue one later.
        async with factory.begin() as other:
            await other.execute(text("SELECT 1"))
            with pytest.raises(ValueError, match=_INVALID):
                async with factory.begin() as session:
                    await _check(session, target)
            await _heartbeat(other, f"agent-paper-loop-{target}")
            with pytest.raises(ValueError, match=_INVALID):
                async with factory.begin() as session:
                    await _check(session, target)
            await other.rollback()
        async with factory.begin() as session:
            await _check(session, target)
            with pytest.raises(DBAPIError):
                async with factory.begin() as other:
                    await other.execute(
                        text("LOCK public.worker_heartbeats IN ROW EXCLUSIVE MODE NOWAIT")
                    )
        with pytest.raises(ValueError, match=_INVALID):
            async with factory.begin() as session:
                await session.execute(text("SELECT 1"))
                async with factory.begin() as other:
                    await _heartbeat(other, f"agent-paper-loop-{target}")
                await _check(session, target)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.parametrize("mode", ["READ ONLY", "ISOLATION LEVEL REPEATABLE READ"])
async def test_insufficient_transaction_mode_is_invalid(migrated_database_url, mode):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        with pytest.raises(ValueError, match=_INVALID):
            async with factory.begin() as session:
                await session.execute(text("SET TRANSACTION " + mode))
                await _check(session, uuid4())
    finally:
        await factory.kw["bind"].dispose()


async def test_prepared_transaction_without_a_heartbeat_still_blocks(migrated_database_url):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    connection = await asyncpg.connect(migrated_database_url.replace("+asyncpg", "", 1))
    name = "monitor_0158_" + uuid4().hex
    try:
        if await connection.fetchval("SHOW max_prepared_transactions") == "0":
            pytest.skip("Two-phase commit disabled on this PostgreSQL server")
        await connection.execute(f"BEGIN; SELECT 1; PREPARE TRANSACTION '{name}'")
        try:
            with pytest.raises(ValueError, match=_INVALID):
                async with factory.begin() as session:
                    await _check(session, uuid4())
        finally:
            await connection.execute(f"ROLLBACK PREPARED '{name}'")
        async with factory.begin() as session:
            await _check(session, uuid4())
    finally:
        await connection.close()
        await factory.kw["bind"].dispose()
