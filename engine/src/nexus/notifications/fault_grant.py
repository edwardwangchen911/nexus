"""An explicit, revocable exception for the existing device's operational notices only."""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.notifications import schwab_grant
from nexus.notifications.bark_sec_permits import (
    BarkSecConsumer,
    _clock,
    _fence_change,
    _hold_digest,
    _holds,
    require_bark_sec_send_fence,
)
from nexus.persistence.models.backtest import ExchangeCalendarAuthorityRecord
from nexus.persistence.models.paper import AgentPaperCandidateBatchRecord
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord

ISSUED = "notification.operations.issued"
REVOKED = "notification.operations.revoked"
ROUTE = "bark-operational-fault-v1"
SCHEMA = "operational_grant_v1"
ACTOR = "bark-operations-operator"
INVALID = "OPERATIONAL_GRANT_INACTIVE"


class Permit(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)
    grant_id: UUID
    account_id: UUID
    batch_id: UUID
    calendar_id: UUID
    schwab_id: UUID
    binding: str
    issued_at: datetime
    xid: str


async def _read(session: AsyncSession, grant_id: UUID) -> tuple[Permit, bool] | None:
    rows = list(
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.action.in_((ISSUED, REVOKED)),
                AuditEvent.payload["grant_id"].astext == str(grant_id),
            )
            .order_by(AuditEvent.event_seq)
            .limit(3)
            .execution_options(populate_existing=True)
        )
    )
    record = await session.get(IdempotencyRecord, grant_id, populate_existing=True)
    if not rows and record is None:
        return None
    if (
        not record
        or not rows
        or record.actor_id != ACTOR
        or record.route != ROUTE
        or record.schema_version != SCHEMA
        or record.idempotency_key != str(grant_id)
        or record.formal_budget_binding_id is not None
        or record.response_payload != rows[0].payload
        or record.created_at != rows[0].occurred_at
        or record.request_hash != job_input_hash(rows[0].payload)
    ):
        raise ValueError(INVALID)
    if [r.action for r in rows] not in ([ISSUED], [ISSUED, REVOKED]) or any(
        r.actor_id != ACTOR or r.schema_version != SCHEMA for r in rows
    ):
        raise ValueError(INVALID)
    permit = Permit.model_validate(rows[0].payload)
    if (
        permit.grant_id != grant_id
        or permit.issued_at != rows[0].occurred_at
        or permit.model_dump(mode="json") != rows[0].payload
        or permit.xid == await session.scalar(text("SELECT pg_current_xact_id_if_assigned()::text"))
        or len(rows) == 2
        and rows[1].payload != rows[0].payload
    ):
        raise ValueError(INVALID)
    return permit, len(rows) == 2


async def _latest(session: AsyncSession, account_id: UUID) -> Permit | None:
    row = await session.scalar(
        select(AuditEvent)
        .where(
            AuditEvent.action == ISSUED,
            AuditEvent.payload["account_id"].astext == str(account_id),
        )
        .order_by(AuditEvent.event_seq.desc())
        .limit(1)
    )
    if row is None:
        return None
    result = await _read(session, UUID(str(row.payload["grant_id"])))
    if result is None or result[1]:
        return None
    return result[0]


async def _binding(
    session: AsyncSession,
    schwab_id: UUID,
    account_id: UUID,
    consumer: BarkSecConsumer | None,
) -> schwab_grant.Grant:
    # The old recipient and independently committed hold list must still match exactly.
    pair = await schwab_grant._read(session, schwab_id)
    if not pair or pair[1] or pair[0].account_id != account_id:
        raise ValueError(INVALID)
    grant = pair[0]
    holds = await _holds(session, account_id)
    if (
        grant.hold_ids != tuple(sorted(holds))
        or grant.hold_digest != _hold_digest(holds)
        or grant.issued_at > await _clock(session)
        or consumer is not None
        and consumer != BarkSecConsumer(grant.recipient_digest, grant.consumer_digest)
    ):
        raise ValueError(INVALID)
    return grant


async def issue(
    session: AsyncSession,
    *,
    grant_id: UUID,
    account_id: UUID,
    schwab_id: UUID,
    batch_id: UUID,
    calendar_id: UUID,
    consumer: BarkSecConsumer,
    hold_ids: tuple[UUID, ...],
) -> None:
    await _fence_change(session)
    old = await _read(session, grant_id)
    original = await _binding(session, schwab_id, account_id, consumer)
    batch = await session.get(AgentPaperCandidateBatchRecord, batch_id)
    calendar = await session.get(ExchangeCalendarAuthorityRecord, calendar_id)
    now = await _clock(session)
    if (
        tuple(sorted(hold_ids)) != original.hold_ids
        or grant_id == schwab_id
        or not batch
        or batch.account_id != account_id
        or batch.created_at > now
        or not calendar
        or calendar.exchange != "XNYS"
        or calendar.completeness_status != "complete"
        or calendar.published_at > now
    ):
        raise ValueError(INVALID)
    permit = Permit(
        grant_id=grant_id,
        account_id=account_id,
        batch_id=batch_id,
        calendar_id=calendar_id,
        schwab_id=schwab_id,
        binding=job_input_hash(original.model_dump(mode="json")),
        issued_at=old[0].issued_at if old else now,
        xid=old[0].xid
        if old
        else str(await session.scalar(text("SELECT pg_current_xact_id()::text"))),
    )
    if old:
        if old != (permit, False):
            raise ValueError(INVALID)
        return
    if await _latest(session, account_id):
        raise ValueError(INVALID)
    payload = permit.model_dump(mode="json")
    session.add(
        IdempotencyRecord(
            id=grant_id,
            actor_id=ACTOR,
            route=ROUTE,
            idempotency_key=str(grant_id),
            created_at=now,
            schema_version=SCHEMA,
            request_hash=job_input_hash(payload),
            response_payload=payload,
        )
    )
    await append_audit_event(
        session,
        actor_id=ACTOR,
        action=ISSUED,
        schema_version=SCHEMA,
        payload=permit.model_dump(mode="json"),
        occurred_at=now,
    )


async def revoke(session: AsyncSession, *, grant_id: UUID, account_id: UUID) -> None:
    await _fence_change(session)
    pair = await _read(session, grant_id)
    if pair is None or pair[0].account_id != account_id:
        raise ValueError(INVALID)
    if not pair[1]:
        await append_audit_event(
            session,
            actor_id=ACTOR,
            action=REVOKED,
            schema_version=SCHEMA,
            payload=pair[0].model_dump(mode="json"),
            occurred_at=await _clock(session),
        )


async def require_live(
    session: AsyncSession,
    grant_id: UUID,
    consumer: BarkSecConsumer,
) -> Permit:
    await require_bark_sec_send_fence(session)
    return await inspect_live(session, grant_id, consumer)


async def inspect_live(session: AsyncSession, grant_id: UUID, consumer: BarkSecConsumer) -> Permit:
    """Read for an idle tick. All transitions and deliveries revalidate under the send fence."""
    pair = await _read(session, grant_id)
    if not pair or pair[1]:
        raise ValueError(INVALID)
    permit = pair[0]
    original = await _binding(session, permit.schwab_id, permit.account_id, consumer)
    if permit.binding != job_input_hash(
        original.model_dump(mode="json")
    ) or permit.issued_at > await _clock(session):
        raise ValueError(INVALID)
    return permit


async def covers_auth(session: AsyncSession, original: schwab_grant.Grant) -> bool:
    """Only after the original grant, recipient, revocation and hold checks have passed."""
    permit = await _latest(session, original.account_id)
    return bool(
        permit
        and permit.schwab_id == original.grant_id
        and permit.binding == job_input_hash(original.model_dump(mode="json"))
        and permit.issued_at <= await _clock(session)
    )
