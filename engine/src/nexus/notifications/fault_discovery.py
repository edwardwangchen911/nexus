"""Detect a missing scheduled check, never infer that all filings are known."""

from datetime import datetime, timedelta
from typing import Literal

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.service import append_audit_event
from nexus.notifications.fault_grant import Permit
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord as TradingDay
from nexus.persistence.models.runtime import AuditEvent
from nexus.research.longbridge_observation import INTERVAL

START = "notification.operations.discovery_started"
SCHEMA = "operations_discovery_v1"
ACTOR = "operations-observer"


async def started_at(session: AsyncSession, permit: Permit) -> datetime | None:
    row = await session.scalar(
        select(AuditEvent)
        .where(
            AuditEvent.action == START,
            AuditEvent.payload["grant_id"].astext == str(permit.grant_id),
        )
        .order_by(AuditEvent.event_seq)
        .limit(1)
    )
    if row is None:
        return None
    if (
        row.schema_version != SCHEMA
        or row.actor_id != ACTOR
        or row.payload != {"grant_id": str(permit.grant_id)}
        or row.occurred_at < permit.issued_at
    ):
        raise ValueError("DISCOVERY_START_INVALID")
    return row.occurred_at


async def start(session: AsyncSession, permit: Permit, now: datetime) -> None:
    await append_audit_event(
        session,
        actor_id=ACTOR,
        action=START,
        schema_version=SCHEMA,
        payload={"grant_id": str(permit.grant_id)},
        occurred_at=now,
    )


async def discovery_slot(
    session: AsyncSession, permit: Permit, day: TradingDay | None, started: datetime, now: datetime
) -> datetime | None:
    if not day:
        return None
    enabled = await started_at(session, permit)
    if not enabled:
        return None
    # The full writing window has ended. Allow an in-flight commit to become visible.
    first = day.market_open_at
    end = first + ((now - timedelta(seconds=30) - first) // INTERVAL) * INTERVAL
    slot = end - INTERVAL
    if slot < max(first, enabled, permit.issued_at, started) or end > day.market_close_at:
        return None
    return slot


# Match the same per-row immutable bindings as the SEC coverage report. Only
# current active rules that were also active for this entire bucket qualify.
_ROWS = text("""
WITH rules AS (
    SELECT r.* FROM agent_paper_candidate_batches b JOIN sec_monitor_rules r
      ON r.account_id=b.account_id AND r.instrument_id=ANY(b.candidate_instrument_ids)
    WHERE b.id=:batch AND b.account_id=:account AND b.created_at<=:slot
      AND r.policy_version='durable_sec_v1' AND r.created_at=r.effective_at
      AND r.effective_at<=:slot
), states AS (
    SELECT DISTINCT ON (s.rule_id) s.* FROM sec_monitor_rule_states s
    JOIN rules r ON r.id=s.rule_id ORDER BY s.rule_id,s.sequence DESC
), checks AS (
    SELECT c.* FROM sec_discovery_checks c JOIN rules r ON c.rule_id=r.id
    WHERE c.scheduled_at=:slot
), facts(kind,id,at_time,binding) AS (
    SELECT 'sec_monitor_rules',id,created_at,to_jsonb(r)-'created_at' FROM rules r
    UNION ALL SELECT 'sec_monitor_rule_states',id,created_at,to_jsonb(s)-'created_at' FROM states s
    UNION ALL SELECT 'sec_discovery_checks',id,created_at,to_jsonb(c)-'created_at' FROM checks c
), proof AS (
    SELECT f.id,f.kind,min(a.created_at) seen FROM facts f JOIN audit_events a
      ON a.occurred_at=f.at_time AND a.payload->>'table'=f.kind
     AND a.payload->>'row_id'=f.id::text AND a.payload->'binding'=f.binding
    WHERE a.actor_id='research-monitor' AND a.action='research.monitor.durable_fact'
      AND a.schema_version='durable_sec_v1' AND a.created_at<=:now
    GROUP BY f.id,f.kind
)
SELECT r.instrument_id, s.state='active' AND s.created_at=s.effective_at
       AND s.effective_at<=:slot AND rp.seen<=:slot AND sp.seen<=:slot AS active,
       c.id IS NULL AS missing,
       cp.seen IS NOT NULL AND c.checked_at=c.created_at AND c.checked_at<:until
       AND c.coverage='unknown' AND c.reason='DURABLE_SEC_SOURCE_STALE'
       AND d.source='sec_durable_disclosure_index' AND d.available_at<=c.checked_at
       AND d.payload#>>'{index,instrument_id}'=r.instrument_id::text
       AND d.payload#>>'{index,issuer_cik}'=r.issuer_cik
       AND c.checked_at-(d.payload#>>'{index,received_at}')::timestamptz
           > interval '300 seconds' AS stale,
       cp.seen IS NOT NULL AND c.checked_at=c.created_at AND c.checked_at>=:slot
       AND c.checked_at<:until AND c.coverage IN ('partial','complete')
       AND (c.reason IS NULL OR c.reason='DURABLE_SEC_ACCEPTED_CUTOFF_UNPROVEN')
       AND d.source='sec_durable_disclosure_index' AND d.available_at<=c.checked_at
       AND d.payload#>>'{index,instrument_id}'=r.instrument_id::text
       AND d.payload#>>'{index,issuer_cik}'=r.issuer_cik AS recorded
FROM rules r LEFT JOIN states s ON s.rule_id=r.id LEFT JOIN checks c ON c.rule_id=r.id
LEFT JOIN data_snapshots d ON d.id=c.capture_id
LEFT JOIN proof rp ON rp.kind='sec_monitor_rules' AND rp.id=r.id
LEFT JOIN proof sp ON sp.kind='sec_monitor_rule_states' AND sp.id=s.id
LEFT JOIN proof cp ON cp.kind='sec_discovery_checks' AND cp.id=c.id
""")


async def discovery(
    session: AsyncSession, permit: Permit, start: datetime, now: datetime
) -> Literal["gap", "closed"] | None:
    from nexus.persistence.models.paper import AgentPaperCandidateBatchRecord as Batch

    batch = await session.get(Batch, permit.batch_id)
    if not batch or batch.account_id != permit.account_id or now < start + INTERVAL:
        return None
    rows = (
        await session.execute(
            _ROWS,
            dict(
                account=permit.account_id,
                batch=permit.batch_id,
                slot=start,
                until=start + INTERVAL,
                now=now,
            ),
        )
    ).all()
    if not rows or {r.instrument_id for r in rows} != set(batch.candidate_instrument_ids):
        return None
    if any(r.active is not True for r in rows):
        return None
    if any(r.missing or r.stale for r in rows):
        return "gap"
    return "closed" if all(r.recorded is True for r in rows) else None
