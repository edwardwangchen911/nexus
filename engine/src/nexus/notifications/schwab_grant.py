"""Prospective, revocable authority for Schwab authentication notices only."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import exists, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.notifications.bark_sec_permits import (
    BarkSecConsumer,
    _clock,
    _fence_change,
    _hold_digest,
    _holds,
    require_bark_sec_send_fence,
)
from nexus.paper.host_probe_state import (
    ResearchOnlyState,
    latest_probe_state,
    require_bark_sec_host_send,
)
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord

ACTOR = "bark-schwab-operator"
ROUTE = "bark-schwab-auth-alerts-v1"
SCHEMA = "bark_schwab_grant_v1"
ISSUED = "notification.bark_schwab_granted"
REVOKED = "notification.bark_schwab_revoked"
INVALID = "BARK_SCHWAB_SCOPE_INVALID"
INACTIVE = "BARK_SCHWAB_SEND_UNAVAILABLE"
_DIGEST = r"^[a-f0-9]{64}$"


class Grant(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    grant_id: UUID
    account_id: UUID
    recipient_digest: str = Field(pattern=_DIGEST)
    consumer_digest: str = Field(pattern=_DIGEST)
    hold_ids: tuple[UUID, ...] = Field(min_length=1)
    hold_digest: str = Field(pattern=_DIGEST)
    issued_at: datetime
    issuing_xid: str = Field(pattern=r"^[1-9][0-9]*$")


async def _read(session: AsyncSession, grant_id: UUID) -> tuple[Grant, bool] | None:
    """Match the original immutable audit to the complete, committed grant."""
    record = await session.get(IdempotencyRecord, grant_id, populate_existing=True)
    events = list(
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
    if record is None and not events:
        return None
    if (
        record is None
        or record.actor_id != ACTOR
        or record.route != ROUTE
        or record.schema_version != SCHEMA
        or record.formal_budget_binding_id is not None
        or record.idempotency_key != str(grant_id)
        or [e.action for e in events] not in ([ISSUED], [ISSUED, REVOKED])
        or any(e.actor_id != ACTOR or e.schema_version != SCHEMA for e in events)
    ):
        raise ValueError(INVALID)
    try:
        grant = Grant.model_validate(record.response_payload)
    except ValidationError:
        raise ValueError(INVALID) from None
    payload = grant.model_dump(mode="json")
    if (
        grant.grant_id != grant_id
        or record.created_at != grant.issued_at
        or events[0].occurred_at != grant.issued_at
        or events[0].payload != payload
        or record.response_payload != payload
        or record.request_hash != job_input_hash(payload)
        or grant.issuing_xid
        == await session.scalar(text("SELECT pg_catalog.pg_current_xact_id_if_assigned()::text"))
    ):
        raise ValueError(INVALID)
    revoked = len(events) == 2
    if revoked and (
        events[1].occurred_at < grant.issued_at
        or events[1].payload != {"grant_id": str(grant_id), "grant_hash": record.request_hash}
    ):
        raise ValueError(INVALID)
    return grant, revoked


async def read_status(
    session: AsyncSession, *, grant_id: UUID, account_id: UUID
) -> Literal["not_found", "issued", "revoked"]:
    """Receipt only. A stored grant does not establish live sending eligibility."""
    original = await _read(session, grant_id)
    if original is None or original[0].account_id != account_id:
        return "not_found"
    return "revoked" if original[1] else "issued"


async def _require_host(session: AsyncSession, account_id: UUID) -> None:
    state = await latest_probe_state(session, account_id)
    # Reject specialized holds, including those allowing observation-only SEC delivery.
    if type(state) is not ResearchOnlyState or state.consecutive or state.pause_outcome:
        raise ValueError(INACTIVE)
    await require_bark_sec_host_send(session, account_id, research_operation_id=state.operation_id)


async def issue(
    session: AsyncSession,
    *,
    grant_id: UUID,
    account_id: UUID,
    consumer: BarkSecConsumer,
    hold_ids: tuple[UUID, ...],
) -> None:
    await _fence_change(session)
    original = await _read(session, grant_id)
    covered = tuple(sorted(hold_ids))
    holds = await _holds(session, account_id)
    if not covered or tuple(sorted(holds)) != covered:
        raise ValueError(INVALID)
    digest = _hold_digest(holds)
    if original is not None:
        grant, revoked = original
        if (
            revoked
            or grant.account_id != account_id
            or grant.recipient_digest != consumer.recipient_digest
            or grant.consumer_digest != consumer.consumer_digest
            or grant.hold_ids != covered
            or grant.hold_digest != digest
        ):
            raise ValueError(INVALID)
        return

    # A fresh operation ID cannot silently install a second delivery destination.
    revocation = aliased(AuditEvent)
    if (
        await session.scalar(
            select(AuditEvent.id)
            .where(
                AuditEvent.action == ISSUED,
                AuditEvent.payload["account_id"].astext == str(account_id),
                ~exists().where(
                    revocation.action == REVOKED,
                    revocation.payload["grant_id"].astext == AuditEvent.payload["grant_id"].astext,
                ),
            )
            .limit(1)
        )
        is not None
    ):
        raise ValueError(INVALID)
    await _require_host(session, account_id)
    now = await _clock(session)
    xid = await session.scalar(text("SELECT pg_catalog.pg_current_xact_id()::text"))
    if not isinstance(xid, str):
        raise ValueError(INVALID)
    grant = Grant(
        grant_id=grant_id,
        account_id=account_id,
        recipient_digest=consumer.recipient_digest,
        consumer_digest=consumer.consumer_digest,
        hold_ids=covered,
        hold_digest=digest,
        issued_at=now,
        issuing_xid=xid,
    )
    payload = grant.model_dump(mode="json")
    session.add(
        IdempotencyRecord(
            id=grant_id,
            actor_id=ACTOR,
            route=ROUTE,
            schema_version=SCHEMA,
            created_at=now,
            idempotency_key=str(grant_id),
            response_payload=payload,
            request_hash=job_input_hash(payload),
        )
    )
    await append_audit_event(
        session,
        actor_id=ACTOR,
        action=ISSUED,
        schema_version=SCHEMA,
        payload=payload,
        occurred_at=now,
    )


async def revoke(session: AsyncSession, *, grant_id: UUID, account_id: UUID) -> None:
    """Revocation must remain possible even with the host down or a new hold."""
    await _fence_change(session)
    original = await _read(session, grant_id)
    if original is None or original[0].account_id != account_id:
        raise ValueError(INVALID)
    grant, revoked = original
    if not revoked:
        await append_audit_event(
            session,
            actor_id=ACTOR,
            action=REVOKED,
            schema_version=SCHEMA,
            payload={
                "grant_id": str(grant_id),
                "grant_hash": job_input_hash(grant.model_dump(mode="json")),
            },
            occurred_at=await _clock(session),
        )


async def require_live(
    session: AsyncSession, *, grant_id: UUID, consumer: BarkSecConsumer | None = None
) -> Grant:
    """Producer may omit the consumer. Claim and publish must pass its current identity."""
    await require_bark_sec_send_fence(session)
    original = await _read(session, grant_id)
    if original is None or original[1]:
        raise ValueError(INACTIVE)
    grant = original[0]
    if consumer is not None and (
        grant.recipient_digest != consumer.recipient_digest
        or grant.consumer_digest != consumer.consumer_digest
    ):
        raise ValueError(INACTIVE)
    holds = await _holds(session, grant.account_id)
    if (
        grant.hold_ids != tuple(sorted(holds))
        or grant.hold_digest != _hold_digest(holds)
        or grant.issued_at > await _clock(session)
    ):
        raise ValueError(INACTIVE)
    from nexus.notifications.fault_grant import covers_auth

    if not await covers_auth(session, grant):
        await _require_host(session, grant.account_id)
    return grant
