"""Execution disposition of a durable SEC capture, separate from its result."""

import re
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import literal_column, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.paper.sec_capture_close import ACTOR, BLOCKED, CLAIM_ACTION, RESULT_ACTION, _canonical
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord

ACTION = "research.monitor.capture_execution_quiesced"
SCHEMA = "sec_capture_quiesced_v2"
ROUTE = "sec-capture-execution-quiescence"
CLAIM_SCHEMA = "monitor_disclosure_refresh_v1"


class CaptureQuiesced(ValueError):
    """The operation cannot publish an ordinary result after its retirement."""


async def lock_capture_outcome(session: AsyncSession, operation: str) -> None:
    if await session.scalar(text("SHOW transaction_isolation")) != "read committed":
        raise ValueError(BLOCKED)
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),
        {"key": f"sec-capture-outcome:{operation}"},
    )


async def _receipt(session: AsyncSession, operation: str) -> IdempotencyRecord | None:
    return await session.scalar(
        select(IdempotencyRecord)
        .where(
            IdempotencyRecord.actor_id == ACTOR,
            IdempotencyRecord.route == ROUTE,
            IdempotencyRecord.idempotency_key == operation,
        )
        .execution_options(populate_existing=True)
    )


async def quiesced_operations(session: AsyncSession) -> frozenset[str]:
    return frozenset(
        await session.scalars(
            select(IdempotencyRecord.idempotency_key).where(
                IdempotencyRecord.actor_id == ACTOR,
                IdempotencyRecord.route == ROUTE,
            )
        )
    )


async def require_capture_can_finish(session: AsyncSession, operation: str) -> None:
    if operation != str(UUID(operation)):
        raise ValueError(BLOCKED)
    await lock_capture_outcome(session, operation)
    if await _receipt(session, operation) is not None:
        raise CaptureQuiesced(BLOCKED)


async def original_markers(
    session: AsyncSession, operation: str
) -> tuple[AuditEvent, AuditEvent | None]:
    markers = (
        await session.scalars(
            select(AuditEvent)
            .where(
                text(
                    "audit_events.actor_id='research-monitor' AND "
                    "audit_events.schema_version='monitor_disclosure_refresh_v1' AND "
                    "audit_events.action IN ('research.monitor.disclosure_refresh_claimed',"
                    "'research.monitor.disclosure_refresh_result')"
                ),
                literal_column("(audit_events.payload->>'operation_id')") == operation,
            )
            .order_by(AuditEvent.event_seq)
            .limit(3)
            .execution_options(populate_existing=True)
        )
    ).all()
    if not markers or len(markers) > 2 or markers[0].action != CLAIM_ACTION:
        raise ValueError(BLOCKED)
    claim = markers[0]
    await _canonical(session, claim)
    if len(markers) == 1:
        return claim, None
    terminal = markers[1]
    await _canonical(session, terminal)
    if (
        terminal.action != RESULT_ACTION
        or terminal.occurred_at < claim.occurred_at
        or terminal.payload.get("status") not in {"refreshed", "failed"}
        or {
            key: value
            for key, value in terminal.payload.items()
            if key not in {"status", "reason", "provider_requests", "snapshot_id", "snapshot_hash"}
        }
        != claim.payload
    ):
        raise ValueError(BLOCKED)
    return claim, terminal


def ordinary_capture_bucket(claim: AuditEvent, account: UUID) -> datetime:
    body = claim.payload
    try:
        operation = UUID(str(body["operation_id"]))
        for field in ("rule_id", "instrument_id", "identity_snapshot_id"):
            if str(UUID(str(body[field]))) != body[field]:
                raise ValueError(BLOCKED)
        slot = datetime.fromisoformat(str(body["scheduled_at"]))
    except (KeyError, ValueError):
        raise ValueError(BLOCKED) from None
    fields = {
        "operation_id",
        "account_id",
        "instrument_id",
        "rule_id",
        "durable_sec",
        "identity_snapshot_id",
        "issuer_cik",
        "feed",
        "listed_history",
        "scheduled_at",
        "archive_dir",
    }
    if (
        (claim.action, claim.actor_id, claim.schema_version)
        != (CLAIM_ACTION, "research-monitor", CLAIM_SCHEMA)
        or (body.keys() - {"managed_capture"}) != fields
        or body["account_id"] != str(account)
        or body["durable_sec"] is not True
        or body["listed_history"] is not False
        or body["feed"] != "sec_disclosure_index"
        or re.fullmatch(r"[0-9]{10}", str(body["issuer_cik"])) is None
        or operation.version != 4
        or str(operation) != body["operation_id"]
        or slot.utcoffset() != timedelta(0)
        or slot.astimezone(UTC).isoformat() != body["scheduled_at"]
        or slot.minute % 5
        or slot.second
        or slot.microsecond
        or not slot <= claim.occurred_at < slot + timedelta(minutes=5)
    ):
        raise ValueError(BLOCKED)
    return slot


async def read_quiescence(session: AsyncSession, claim: AuditEvent) -> AuditEvent | None:
    operation = str(claim.payload.get("operation_id"))
    saved = await _receipt(session, operation)
    if saved is None:
        return None
    current, result = await original_markers(session, operation)
    body = saved.response_payload
    try:
        event = await session.get(AuditEvent, UUID(str(body["audit_id"])), populate_existing=True)
        ordinary_capture_bucket(current, UUID(str(current.payload["account_id"])))
    except (KeyError, ValueError):
        raise ValueError(BLOCKED) from None
    if (
        result is not None
        or current.event_hash != claim.event_hash
        or saved.schema_version != SCHEMA
        or body.get("account_id") != claim.payload["account_id"]
        or event is None
        or (event.actor_id, event.action, event.schema_version) != (ACTOR, ACTION, SCHEMA)
        or event.event_hash != body.get("audit_hash")
        or event.payload.get("claim_id") != str(claim.id)
        or event.payload.get("claim_hash") != claim.event_hash
        or event.payload.get("operation_id") != operation
        or event.payload.get("account_id") != claim.payload["account_id"]
        or event.payload.get("execution") != "quiesced"
        or event.payload.get("collection_result") != "unknown"
        or event.event_seq <= claim.event_seq
        or event.occurred_at <= claim.occurred_at
        or saved.request_hash != job_input_hash(event.payload)
    ):
        raise ValueError(BLOCKED)
    await _canonical(session, event)
    return event


async def quiescences_for_origin(
    session: AsyncSession, account: UUID, *, started: datetime
) -> tuple[tuple[AuditEvent, AuditEvent], ...]:
    receipts = await session.scalars(
        select(IdempotencyRecord).where(
            IdempotencyRecord.actor_id == ACTOR,
            IdempotencyRecord.route == ROUTE,
            IdempotencyRecord.response_payload["account_id"].astext == str(account),
            IdempotencyRecord.created_at >= started,
        )
    )
    found = []
    for saved in receipts:
        claim, _ = await original_markers(session, saved.idempotency_key)
        if claim.payload.get("account_id") == str(account) and claim.occurred_at >= started:
            close = await read_quiescence(session, claim)
            if close is None:
                raise ValueError(BLOCKED)
            found.append((claim, close))
    return tuple(sorted(found, key=lambda pair: pair[0].event_seq))


async def append_quiescence(
    session: AsyncSession,
    claim: AuditEvent,
    evidence: dict[str, object],
    *,
    now: datetime,
    check_only: bool,
) -> AuditEvent | None:
    """The maintenance caller owns the lifecycle, account and source fences."""
    operation = str(claim.payload["operation_id"])
    await lock_capture_outcome(session, operation)
    current, original_result = await original_markers(session, operation)
    if current.event_hash != claim.event_hash:
        raise ValueError(BLOCKED)
    ordinary_capture_bucket(current, UUID(str(current.payload["account_id"])))
    prior = await read_quiescence(session, current)
    if original_result is not None:
        return original_result
    payload = {
        "claim_id": str(current.id),
        "claim_hash": current.event_hash,
        "account_id": current.payload["account_id"],
        "operation_id": operation,
        "execution": "quiesced",
        "collection_result": "unknown",
        "evidence": evidence,
    }
    if prior is not None:
        if prior.payload != payload:
            raise ValueError(BLOCKED)
        return prior
    if check_only:
        return None
    event = await append_audit_event(
        session,
        actor_id=ACTOR,
        action=ACTION,
        schema_version=SCHEMA,
        payload=payload,
        occurred_at=now,
    )
    session.add(
        IdempotencyRecord(
            actor_id=ACTOR,
            route=ROUTE,
            idempotency_key=operation,
            request_hash=job_input_hash(payload),
            schema_version=SCHEMA,
            response_payload={
                "audit_id": str(event.id),
                "audit_hash": event.event_hash,
                "account_id": str(current.payload["account_id"]),
            },
        )
    )
    await session.flush()
    return event
