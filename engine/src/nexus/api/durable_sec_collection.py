"""Project an existing SEC collection receipt without fetching or interpreting filings."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from re import fullmatch
from uuid import UUID

from sqlalchemy import literal_column, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement, TextClause

from nexus.api.schemas.durable_sec import DurableSecCollectionView
from nexus.domain.time import require_utc
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.runtime import AuditEvent
from nexus.persistence.models.sec_monitor import SecMonitorRule
from nexus.research.durable_sec_index_storage import SCHEMA as CAPTURE_SCHEMA
from nexus.research.durable_sec_index_storage import SOURCE as CAPTURE_SOURCE


@dataclass(frozen=True)
class SavedSecCollection:
    view: DurableSecCollectionView
    capture_id: UUID | None = None
    restricted_receipt_id: UUID | None = None
    restricted_calendar_id: UUID | None = None


async def read_latest_sec_collection(
    session: AsyncSession, rule: SecMonitorRule, now: datetime
) -> DurableSecCollectionView | None:
    record = await _read_sec_collection(session, rule, now)
    return record.view if record is not None else None


async def read_saved_sec_collection(
    session: AsyncSession, rule: SecMonitorRule, *, now: datetime, scheduled_at: datetime
) -> SavedSecCollection | None:
    now = require_utc(now)
    scheduled_at = require_utc(scheduled_at)
    if (
        scheduled_at > now
        or scheduled_at.minute % 5
        or scheduled_at.second
        or scheduled_at.microsecond
    ):
        raise ValueError("DURABLE_SEC_BUCKET_INVALID")
    return await _read_sec_collection(session, rule, now, scheduled_at=scheduled_at)


async def _read_sec_collection(
    session: AsyncSession,
    rule: SecMonitorRule,
    now: datetime,
    *,
    scheduled_at: datetime | None = None,
) -> SavedSecCollection | None:
    from nexus.ops.monitor_disclosure_refresh import CLAIM, FEED, RESULT, SCHEMA

    visible = (
        AuditEvent.actor_id == "research-monitor",
        AuditEvent.schema_version == SCHEMA,
        AuditEvent.created_at <= now,
        AuditEvent.occurred_at <= now,
    )
    query = (
        select(AuditEvent)
        .where(
            *visible,
            AuditEvent.action == CLAIM,
            AuditEvent.occurred_at >= rule.effective_at,
            AuditEvent.payload["rule_id"].astext == str(rule.id),
            AuditEvent.payload["account_id"].astext == str(rule.account_id),
            AuditEvent.payload["instrument_id"].astext == str(rule.instrument_id),
            AuditEvent.payload["issuer_cik"].astext == rule.issuer_cik,
            AuditEvent.payload["feed"].astext == FEED,
            AuditEvent.payload["durable_sec"].astext == "true",
        )
        .order_by(AuditEvent.event_seq.desc())
    )
    if scheduled_at is None:
        claim = await session.scalar(query.limit(1))
    else:
        claims = (
            await session.scalars(
                query.where(
                    # Literal predicate and JSON keys let PostgreSQL use the
                    # partial index even with a generic prepared plan.
                    text(
                        "audit_events.actor_id = 'research-monitor' "
                        "AND audit_events.schema_version = 'monitor_disclosure_refresh_v1' "
                        "AND audit_events.action = 'research.monitor.disclosure_refresh_claimed'"
                    ),
                    literal_column("(audit_events.payload->>'rule_id')") == str(rule.id),
                    literal_column("(audit_events.payload->>'scheduled_at')")
                    == scheduled_at.isoformat(),
                    AuditEvent.occurred_at >= scheduled_at,
                    AuditEvent.occurred_at < scheduled_at + timedelta(minutes=5),
                ).limit(2)
            )
        ).all()
        if len(claims) > 1:
            raise ValueError("DURABLE_SEC_BUCKET_COLLECTION_UNCONFIRMED")
        claim = claims[0] if claims else None
    if claim is None or claim.payload.get("durable_sec") is not True:
        return None
    try:
        scheduled = require_utc(datetime.fromisoformat(str(claim.payload["scheduled_at"])))
        operation = UUID(str(claim.payload["operation_id"]))
        identity = UUID(str(claim.payload["identity_snapshot_id"]))
    except (KeyError, ValueError):
        return None
    if (
        scheduled.minute % 5
        or scheduled.second
        or scheduled.microsecond
        or not scheduled <= claim.occurred_at < scheduled + timedelta(minutes=5)
    ):
        return None
    unknown = SavedSecCollection(
        DurableSecCollectionView(
            scheduled_at=scheduled, claimed_at=claim.occurred_at, finished_at=None, status="unknown"
        )
    )
    operation_scope: tuple[ColumnElement[bool] | TextClause, ...]
    if scheduled_at is None:
        operation_scope = (
            AuditEvent.action.in_((CLAIM, RESULT)),
            AuditEvent.payload["operation_id"].astext == str(operation),
        )
    else:
        # Match the existing unique operation receipt index in generic plans.
        operation_scope = (
            text(
                "audit_events.actor_id = 'research-monitor' "
                "AND audit_events.schema_version = 'monitor_disclosure_refresh_v1' "
                "AND audit_events.action IN ('research.monitor.disclosure_refresh_claimed', "
                "'research.monitor.disclosure_refresh_result')"
            ),
            literal_column("(audit_events.payload->>'operation_id')") == str(operation),
        )
    markers = (
        await session.scalars(
            select(AuditEvent)
            .where(*visible, *operation_scope)
            .order_by(AuditEvent.event_seq)
            .limit(3)
        )
    ).all()
    if len(markers) != 2 or markers[0].id != claim.id or markers[1].action != RESULT:
        return unknown
    receipt = markers[1]
    if receipt.occurred_at < claim.occurred_at or any(
        receipt.payload.get(key) != value for key, value in claim.payload.items()
    ):
        return unknown
    if scheduled_at is not None and claim.payload != {
        key: value
        for key, value in receipt.payload.items()
        if key not in {"status", "snapshot_id", "snapshot_hash", "reason", "provider_requests"}
    }:
        return unknown
    worker = claim.payload.get("restricted_worker")
    calendar_id = claim.payload.get("calendar_authority_id")
    restricted_calendar_id = None
    if isinstance(worker, str) and worker and isinstance(calendar_id, str):
        try:
            restricted_calendar_id = UUID(calendar_id)
        except ValueError:
            pass
    restricted_receipt_id = receipt.id if restricted_calendar_id is not None else None
    if (
        receipt.payload.get("status") == "failed"
        and receipt.payload.get("reason") == "SEC_INDEX_REFRESH_FAILED"
    ):
        return SavedSecCollection(
            unknown.view.model_copy(
                update={"status": "failed", "finished_at": receipt.occurred_at}
            ),
            restricted_receipt_id=restricted_receipt_id,
            restricted_calendar_id=restricted_calendar_id,
        )
    if receipt.payload.get("status") != "refreshed":
        return unknown
    try:
        snapshot_id = UUID(str(receipt.payload["snapshot_id"]))
        revision = receipt.payload["snapshot_hash"]
    except (KeyError, ValueError):
        return unknown
    if not isinstance(revision, str) or fullmatch(r"[0-9a-f]{64}", revision) is None:
        return unknown
    index = DataSnapshot.payload["index"]
    archived = await session.scalar(
        select(DataSnapshot.id).where(
            DataSnapshot.id == snapshot_id,
            DataSnapshot.source == CAPTURE_SOURCE,
            DataSnapshot.schema_version == CAPTURE_SCHEMA,
            DataSnapshot.revision == revision,
            DataSnapshot.created_at <= receipt.occurred_at,
            DataSnapshot.available_at <= receipt.occurred_at,
            DataSnapshot.observed_at <= receipt.occurred_at,
            DataSnapshot.received_at <= receipt.occurred_at,
            index["instrument_id"].astext == str(rule.instrument_id),
            index["issuer_cik"].astext == rule.issuer_cik,
            index["identity_snapshot_id"].astext == str(identity),
        )
    )
    if archived is None:
        return unknown
    return SavedSecCollection(
        unknown.view.model_copy(update={"status": "archived", "finished_at": receipt.occurred_at}),
        capture_id=snapshot_id,
        restricted_receipt_id=restricted_receipt_id,
        restricted_calendar_id=restricted_calendar_id,
    )
