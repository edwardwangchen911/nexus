"""Forward-only Schwab authorization incidents. Never consume SEC or legacy permits."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.audit.service import append_audit_event
from nexus.domain.ids import new_uuid7
from nexus.domain.time import require_utc
from nexus.notifications.bark_sec_permits import BarkSecConsumer
from nexus.notifications.schwab_grant import require_live
from nexus.outbox.dispatcher import dispatch_outbox_once
from nexus.outbox.failure import ProviderAcceptedAuditBusy
from nexus.outbox.models import OutboxMessage, Publisher, PublisherSpec
from nexus.outbox.registry import PublisherRegistry
from nexus.persistence.models.runtime import AuditEvent, OutboxDeliveryAttempt, OutboxEvent

EVENT = ("notification.schwab.authorization", "schwab_notice_v1")
ACTOR = "schwab-health-observer"
ACCEPTED = "notification.schwab.provider_accepted"
INVALID = "SCHWAB_NOTICE_INVALID"
LIFETIME = timedelta(minutes=5)
SEND_LIMIT = 10
_RECEIPT_WRITES = 3
_COPY = {
    "rejected": (
        "嘉信需要重新授权",
        "续期被拒，正式研究无法取得实时报价。请在 Mac 上重新授权嘉信。",
    ),
    "invalid": ("嘉信授权不可用", "正式研究的报价凭据无法读取。请在 Mac 上检查嘉信授权。"),
    "uncertain": (
        "嘉信续期结果待核实",
        "正式研究的报价可能受阻。请在 Mac 上核对原续期记录，勿重复刷新。",
    ),
    "recovered": ("嘉信实时报价已恢复", "整批实时报价已重新验证。研究结果请另看工作台。"),
}


class Notice(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)
    event_id: UUID
    grant_id: UUID
    incident_id: UUID
    kind: Literal["rejected", "invalid", "uncertain", "recovered", "closed"]
    observed_at: datetime
    evidence_at: datetime | None

    def render(self) -> dict[str, str]:
        if self.kind not in _COPY:
            raise ValueError(INVALID)
        title, body = _COPY[self.kind]
        return {
            "title": title,
            "body": body,
            "group": "NEXUS 运维",
            "id": f"schwab:{self.incident_id}",
            "message_id": str(self.event_id),
        }


async def _now(session: AsyncSession) -> datetime:
    now = await session.scalar(select(func.pg_catalog.clock_timestamp()))
    if not isinstance(now, datetime):
        raise ValueError(INVALID)
    return require_utc(now)


async def _serialize(session: AsyncSession, grant_id: UUID) -> None:
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:scope, 0))"),
        {"scope": f"nexus:schwab-notice:{grant_id}"},
    )


async def latest(session: AsyncSession, grant_id: UUID) -> Notice | None:
    # Immutable audit order, not mutable queue order or the workstation clock.
    audit = await session.scalar(
        select(AuditEvent)
        .where(
            AuditEvent.action == EVENT[0],
            AuditEvent.payload["grant_id"].astext == str(grant_id),
        )
        .order_by(AuditEvent.event_seq.desc())
        .limit(1)
    )
    if audit is None:
        return None
    notice = Notice.model_validate(audit.payload)
    if (
        audit.actor_id != ACTOR
        or audit.schema_version != EVENT[1]
        or notice.grant_id != grant_id
        or notice.observed_at != audit.occurred_at
        or audit.payload != notice.model_dump(mode="json")
        or (notice.kind in {"recovered", "closed"}) == (notice.incident_id == notice.event_id)
    ):
        raise ValueError(INVALID)
    return notice


async def _read(session: AsyncSession, notice: Notice, *, lock: bool = False) -> OutboxEvent:
    query = select(OutboxEvent).where(OutboxEvent.id == notice.event_id)
    row = await session.scalar(
        (query.with_for_update() if lock else query).execution_options(populate_existing=True)
    )
    if (
        row is None
        or row.aggregate_id != notice.incident_id
        or (row.event_type, row.schema_version) != EVENT
        or row.max_attempts != 1
        or row.created_at != notice.observed_at
        or row.payload != notice.model_dump(mode="json")
    ):
        raise ValueError(INVALID)
    return row


async def _waiting_for_commit(session: AsyncSession, row: OutboxEvent, now: datetime) -> bool:
    # Sender holds the incident lock from its final check through the ack receipt.
    # A claim alone is still safe to supersede. The dispatcher commits separately.
    if row.status != "delivering" or row.available_at <= now:
        return False
    return (
        await session.scalar(
            select(AuditEvent.id)
            .where(
                AuditEvent.action == ACCEPTED,
                AuditEvent.payload["event_id"].astext == str(row.id),
            )
            .limit(1)
        )
        is not None
    )


async def record(
    session: AsyncSession, *, grant_id: UUID, kind: str, evidence_at: datetime | None
) -> UUID | None:
    """Serialize observation transitions. Reuse only a fresh, never-claimed envelope."""
    await _serialize(session, grant_id)
    grant = await require_live(session, grant_id=grant_id)
    previous = await latest(session, grant_id)
    now = await _now(session)
    if evidence_at is not None:
        evidence_at = require_utc(evidence_at)
        if not grant.issued_at <= evidence_at <= now:
            return None
    if kind not in {*_COPY, "clear", "pending"}:
        raise ValueError(INVALID)
    if kind == "clear" or (kind == "pending" and evidence_at is None):
        return None
    if kind == "rejected" and evidence_at is None:
        return None
    active = previous is not None and previous.kind not in {"recovered", "closed"}
    if previous is not None and now < previous.observed_at:
        raise ValueError(INVALID)
    if kind == "pending":
        # Only a confirmed newer credential can retire an unattempted failure.
        if not active or previous is None:
            return None
        pending = await _read(session, previous, lock=True)
        if pending.status == "published" or await _waiting_for_commit(session, pending, now):
            return None
        kind = "closed"
    if previous is not None:
        if active == (kind not in {"recovered", "closed"}):
            if previous.kind == "closed":
                return None
            row = await _read(session, previous, lock=True)
            # Each credential version has one create-only rejection receipt. Another
            # credential can fail before the first full quote proves a recovery.
            distinct_refusal = (
                kind == previous.kind == "rejected"
                and evidence_at is not None
                and evidence_at > previous.observed_at
            )
            if not distinct_refusal:
                if row.status != "queued" or row.attempt_count:
                    return None
                # A confirmed refusal supersedes an unsent ambiguous warning.
                if not (kind == "rejected" and previous.kind in {"invalid", "uncertain"}):
                    return row.id if now - previous.observed_at < LIFETIME else None
        if evidence_at is not None and evidence_at <= previous.observed_at:
            return None
    event_id = new_uuid7()
    incident_id = event_id
    if kind == "closed" and previous is not None:
        incident_id = previous.incident_id
    if kind == "recovered":
        if not active or previous is None or evidence_at is None or now - evidence_at > LIFETIME:
            return None
        incident_id = previous.incident_id
        original = await _read(session, previous, lock=True)
        if await _waiting_for_commit(session, original, now):
            # Provider acknowledgement and dispatcher commit are separate transactions.
            return None
        if (
            original.status != "published"
            or original.attempt_count != 1
            or original.published_at is None
        ):
            # Retire superseded alerts even after a lost Bark acknowledgement.
            kind = "closed"
        elif evidence_at <= original.published_at:
            return None
    payload = Notice.model_validate(
        dict(
            event_id=event_id,
            grant_id=grant_id,
            incident_id=incident_id,
            kind=kind,
            observed_at=now,
            evidence_at=evidence_at,
        )
    ).model_dump(mode="json")
    if kind != "closed":
        session.add(
            OutboxEvent(
                id=event_id,
                event_type=EVENT[0],
                schema_version=EVENT[1],
                aggregate_id=incident_id,
                payload=payload,
                status="queued",
                max_attempts=1,
                attempt_count=0,
                created_at=now,
                available_at=now,
            )
        )
    await append_audit_event(
        session,
        actor_id=ACTOR,
        action=EVENT[0],
        schema_version=EVENT[1],
        payload=payload,
        occurred_at=now,
    )
    return event_id if kind != "closed" else None


async def dispatch(
    factory: async_sessionmaker[AsyncSession],
    *,
    grant_id: UUID,
    event_id: UUID,
    consumer: BarkSecConsumer,
    publisher: Publisher,
    verify_config: Callable[[], None],
) -> bool:
    """Use an exact ID so neither the shared reclaim sweep nor an unrelated event can run."""

    async def check(session: AsyncSession, lock: bool = False) -> OutboxEvent:
        grant = await require_live(session, grant_id=grant_id, consumer=consumer)
        notice = await latest(session, grant_id)
        if notice is None or notice.kind == "closed" or notice.event_id != event_id:
            raise ValueError(INVALID)
        row = await _read(session, notice, lock=lock)
        now = await _now(session)
        if not grant.issued_at <= row.created_at <= now < row.created_at + LIFETIME:
            raise ValueError(INVALID)
        if (
            notice.evidence_at is not None
            and not grant.issued_at <= notice.evidence_at <= row.created_at
        ):
            raise ValueError(INVALID)
        if notice.kind in {"rejected", "recovered"} and notice.evidence_at is None:
            raise ValueError(INVALID)
        if (
            notice.kind == "recovered"
            and notice.evidence_at
            and now - notice.evidence_at > LIFETIME
        ):
            raise ValueError(INVALID)
        verify_config()
        return row

    return await deliver_once(
        factory,
        grant_id=grant_id,
        event_id=event_id,
        publisher=publisher,
        check=check,
        event_type=EVENT,
        accepted=ACCEPTED,
        worker="schwab-alert",
    )


async def _record_acceptance(
    session: AsyncSession,
    *,
    worker: str,
    accepted: str,
    schema: str,
    event_id: UUID,
    deadline: datetime,
) -> None:
    """Retry only the local append after a confirmed send, under the original incident lock."""
    received_at = await _now(session)
    for write in range(_RECEIPT_WRITES):
        try:
            # A PostgreSQL lock timeout aborts its transaction. Roll back only the
            # receipt, preserving ownership, claim checks and the original acknowledgement.
            async with session.begin_nested():
                await append_audit_event(
                    session,
                    actor_id=f"{worker}-sender",
                    action=accepted,
                    schema_version=schema,
                    payload={"event_id": str(event_id)},
                    occurred_at=received_at,
                )
            return
        except DBAPIError as error:
            if (
                error.connection_invalidated
                or not session.is_active
                or getattr(error.orig, "sqlstate", None) != "55P03"
            ):
                raise
            # Only start another write if its one-second lock wait still fits.
            if (
                write + 1 == _RECEIPT_WRITES
                or await _now(session) + timedelta(seconds=1) >= deadline
            ):
                raise ProviderAcceptedAuditBusy from None


async def deliver_once(
    factory: async_sessionmaker[AsyncSession],
    *,
    grant_id: UUID,
    event_id: UUID,
    publisher: Publisher,
    check: Callable[[AsyncSession, bool], Awaitable[OutboxEvent]],
    event_type: tuple[str, str],
    accepted: str,
    worker: str,
) -> bool:
    """Both operational senders use the same exact-ID claim and single-attempt fence."""

    async def limit_wait(session: AsyncSession) -> None:
        await session.execute(text("SET LOCAL lock_timeout='1s'"))
        await session.execute(text("SET LOCAL statement_timeout='5s'"))

    async def guard(session: AsyncSession, event: OutboxEvent) -> bool:
        await limit_wait(session)
        try:
            return (
                event.id == event_id
                and event.attempt_count == 0
                and (await check(session, False)).status == "queued"
            )
        except ValueError:
            return False

    async def publish(message: OutboxMessage) -> None:
        delivery = message.delivery
        if delivery is None or delivery.attempt_no != 1 or message.event_id != event_id:
            raise ValueError(INVALID)
        async with factory.begin() as session:
            await limit_wait(session)
            await _serialize(session, grant_id)
            row = await check(session, True)
            attempt = (
                await session.scalars(
                    select(OutboxDeliveryAttempt)
                    .where(OutboxDeliveryAttempt.outbox_event_id == event_id)
                    .with_for_update()
                )
            ).one()
            if (
                row.status != "delivering"
                or row.attempt_count != 1
                or row.payload != message.payload
                or row.aggregate_id != message.aggregate_id
                or row.available_at != delivery.expires_at
                or (attempt.worker_id, attempt.lease_token, attempt.attempt_no)
                != (delivery.worker_id, delivery.lease_token, 1)
                or attempt.outcome != "delivering"
                or attempt.finished_at is not None
            ):
                raise ValueError(INVALID)
            await check(session, False)
            now = await _now(session)
            if (
                now < attempt.started_at
                or now + timedelta(seconds=SEND_LIMIT) >= delivery.expires_at
            ):
                raise ValueError(INVALID)
            async with asyncio.timeout(SEND_LIMIT):
                await publisher(message)
            await _record_acceptance(
                session,
                worker=worker,
                accepted=accepted,
                schema=event_type[1],
                event_id=event_id,
                deadline=now + timedelta(seconds=SEND_LIMIT),
            )

    return await dispatch_outbox_once(
        factory,
        registry=PublisherRegistry([PublisherSpec(*event_type, True, publish)]),
        clock=lambda: datetime.now(UTC),
        worker_id=f"{worker}-{new_uuid7()}",
        event_id=event_id,
        claim_registered_only=True,
        claim_guard=guard,
    )
