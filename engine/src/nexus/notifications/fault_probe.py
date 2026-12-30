"""Read only persisted operational evidence. No host RPC or provider calls."""

from datetime import datetime, timedelta
from typing import Literal
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.service import append_audit_event
from nexus.notifications.bark_sec_permits import _clock
from nexus.notifications.fault_discovery import discovery, discovery_slot
from nexus.notifications.fault_grant import ACTOR, Permit
from nexus.paper.host_probe_state import (
    MonitorOnlyState,
    ResearchOnlyState,
    _verified_host,
    latest_probe_state,
)
from nexus.paper.manual_host_exit import valid_host_exit
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord as TradingDay
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.paper import AgentPaperCandidateBatchRecord as Batch
from nexus.persistence.models.runtime import AuditEvent
from nexus.persistence.models.runtime import WorkerHeartbeat as Beat
from nexus.research.longbridge_observation import (
    CLAIM,
    EASTERN,
    GRACE,
    INTERVAL,
    PUBLICATION,
    SOURCE,
    VERSION,
    object_key,
    project,
)

Family = Literal["host", "intake", "longbridge", "research", "discovery"]
Kind = Literal["offline", "monitor", "paused", "missing", "sec", "stage", "cycle", "gap", "closed"]
FAMILIES: tuple[Family, ...] = ("host", "intake", "longbridge", "research", "discovery")
STALE = timedelta(seconds=90)


MAINTENANCE = "notification.operations.planned_stop"
STOP_SCHEMA = "operations_stop_v1"


async def mark_maintenance(session: AsyncSession, permit: Permit) -> None:
    """Bounded, explicit operator intent for just the process that is about to stop."""
    state = await latest_probe_state(session, permit.account_id)
    if not state:
        raise ValueError("NO_CURRENT_HOST")
    now = await _clock(session)
    heartbeat = await session.scalar(
        select(Beat.id).where(
            Beat.queue == "agent_paper",
            Beat.worker_id == state.worker,
            Beat.process_version == state.version,
            Beat.started_at == datetime.fromisoformat(state.started),
            Beat.seen_at.between(now - STALE, now),
            ~valid_host_exit(),
        )
    )
    if not heartbeat:
        raise ValueError("NO_CURRENT_HOST")
    await append_audit_event(
        session,
        actor_id=ACTOR,
        action=MAINTENANCE,
        schema_version=STOP_SCHEMA,
        occurred_at=now,
        payload={"grant_id": str(permit.grant_id), "heartbeat": str(heartbeat)},
    )


async def _planned(session: AsyncSession, permit: Permit, heartbeat: UUID, now: datetime) -> bool:
    event = await session.scalar(
        select(AuditEvent.id)
        .where(
            AuditEvent.actor_id == ACTOR,
            AuditEvent.action == MAINTENANCE,
            AuditEvent.schema_version == STOP_SCHEMA,
            AuditEvent.payload == {"grant_id": str(permit.grant_id), "heartbeat": str(heartbeat)},
            AuditEvent.occurred_at.between(max(permit.issued_at, now - timedelta(minutes=10)), now),
        )
        .limit(1)
    )
    return event is not None


def mature_slot(day: TradingDay, since: datetime, now: datetime) -> datetime | None:
    start = day.market_open_at
    if now >= day.market_close_at + GRACE + INTERVAL:
        return None
    cutoff = start + ((now - GRACE - start) // INTERVAL) * INTERVAL
    return cutoff if start < cutoff <= day.market_close_at and cutoff >= since else None


async def complete(session: AsyncSession, permit: Permit, cutoff: datetime) -> bool:
    batch = await session.get(Batch, permit.batch_id)
    if not batch or batch.account_id != permit.account_id:
        raise ValueError("FAULT_BATCH_INVALID")
    expected = set(batch.candidate_instrument_ids)
    snapshots = select(DataSnapshot).where(
        DataSnapshot.schema_version == VERSION,
        DataSnapshot.revision == cutoff.isoformat(),
        DataSnapshot.observed_at == cutoff,
        DataSnapshot.available_at.between(cutoff, cutoff + GRACE),
    )
    claim = await session.scalar(
        snapshots.where(
            DataSnapshot.source == CLAIM, DataSnapshot.provider_object_id == str(permit.batch_id)
        )
    )
    if claim is None or claim.payload.get("historical") is not False:
        return False
    publication = await session.scalar(
        snapshots.where(
            DataSnapshot.source == PUBLICATION, DataSnapshot.provider_object_id == str(claim.id)
        )
    )
    if not publication or publication.payload != {
        "count": len(expected),
        "batch_id": str(permit.batch_id),
    }:
        return False
    targets = {object_key(i, permit.batch_id): i for i in expected}
    rows = list(
        await session.scalars(
            snapshots.where(
                DataSnapshot.source == SOURCE, DataSnapshot.provider_object_id.in_(targets)
            )
        )
    )
    if not rows or len(rows) != len(expected):
        return False
    for row in rows:
        if (
            row.payload.get("attempt") != str(claim.id)
            or row.available_at > publication.available_at
            or row.payload.get("batch_id") != str(permit.batch_id)
        ):
            return False
        try:
            if (
                project(row, instrument_id=targets[row.provider_object_id], as_of=cutoff + GRACE)
                is None
            ):
                return False
        except (KeyError, ValueError, TypeError):
            return False
    return True


# Cycle timestamps can be frozen at the decision slot. Use the actual insert time.
_RESEARCH = text("""
WITH facts AS (
    SELECT e.cycle_id, e.created_at, CASE e.to_status WHEN 'completed' THEN 'closed'
             ELSE 'cycle' END AS kind
      FROM agent_paper_cycle_events e
     WHERE e.to_status IN ('failed','unavailable','completed')
       AND e.created_at BETWEEN :since AND :now
    UNION ALL
    SELECT s.cycle_id, a.created_at,
           CASE WHEN a.payload->>'failure_code' = 'SEC_RESEARCH_PERMISSION_INVALID'
                THEN 'sec' ELSE 'stage' END
      FROM audit_events a
      JOIN research_stage_member m ON m.run_id::text = a.payload->>'run_id'
      JOIN research_stage_scope s ON s.id = m.scope_id
     WHERE a.action='research.stage_failure' AND a.created_at BETWEEN :since AND :now
)
SELECT f.cycle_id, CASE WHEN bool_or(f.kind='closed') THEN 'closed'
    WHEN bool_or(f.kind='sec') THEN 'sec'
    WHEN bool_or(f.kind='stage') THEN 'stage' ELSE 'cycle' END AS kind
FROM facts f JOIN agent_paper_cycles c ON c.id=f.cycle_id
WHERE c.account_id=:account AND c.candidate_batch_id=:batch AND c.execution_locked
GROUP BY f.cycle_id ORDER BY max(f.created_at) DESC, f.cycle_id DESC LIMIT 1
""")


async def read(
    session: AsyncSession, permit: Permit, now: datetime, family: Family
) -> tuple[Kind, UUID | None] | None:
    """None is unknown or out of scope. Only an explicit closed reading can clear an incident."""
    if family == "research":
        event = (
            await session.execute(
                _RESEARCH,
                dict(
                    since=max(permit.issued_at, now - INTERVAL),
                    now=now,
                    account=permit.account_id,
                    batch=permit.batch_id,
                ),
            )
        ).first()
        return (event.kind, event.cycle_id) if event else None
    state = await latest_probe_state(session, permit.account_id)
    if state is None:
        return ("offline", None) if family == "host" else None
    started = datetime.fromisoformat(state.started)
    beat = (
        await session.execute(
            select(Beat.seen_at, valid_host_exit(), Beat.id, Beat.migration_head).where(
                Beat.queue == "agent_paper",
                Beat.worker_id == state.worker,
                Beat.started_at == started,
                Beat.process_version == state.version,
            )
        )
    ).first()
    if beat and (beat[0] > now or (beat[1] and now - beat[0] <= STALE)):
        return None
    if not beat or now - beat[0] > STALE:
        if beat and family == "host" and await _planned(session, permit, beat[2], now):
            return None
        return ("offline", None) if family == "host" else None
    if now - beat[0] > timedelta(seconds=30) or beat[3] != CURRENT_MIGRATION_HEAD:
        return None
    try:
        await _verified_host(session, worker=state.worker, started=started, version=state.version)
    except ValueError:
        return None
    if family == "host":
        return ("closed", None)
    ready = type(state) is ResearchOnlyState and not state.consecutive and not state.pause_outcome
    if family == "intake":
        if isinstance(state, MonitorOnlyState):
            return ("monitor", None)
        return ("closed", None) if ready else ("paused", None)
    if not ready and not (family == "discovery" and isinstance(state, MonitorOnlyState)):
        return None
    day = await session.get(TradingDay, (permit.calendar_id, now.astimezone(EASTERN).date()))
    if family == "discovery":
        slot = await discovery_slot(session, permit, day, started, now)
        if slot is None:
            return None
        result = await discovery(session, permit, slot, now)
        return (result, None) if result else None
    if not day:
        return None
    cutoff = mature_slot(day, max(started, permit.issued_at), now)
    if not cutoff:
        return None
    return ("closed", None) if await complete(session, permit, cutoff) else ("missing", None)
