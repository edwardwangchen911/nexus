"""Single-use Bark diagnostic authority, separate from prospective SEC permits."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.audit.canonical import canonical_json
from nexus.audit.service import append_audit_event
from nexus.domain.ids import new_uuid7
from nexus.domain.time import require_utc
from nexus.jobs.models import job_input_hash
from nexus.notifications.bark_sec_permits import (
    BarkSecConsumer,
    _fence_change,
    _hold_digest,
    _holds,
    require_bark_sec_send_fence,
)
from nexus.notifications.diagnostic import (
    DIAGNOSTIC_EVENT,
    enqueue_diagnostic_notification,
    lock_diagnostic_notification,
    read_diagnostic_notification,
)
from nexus.outbox.dispatcher import dispatch_outbox_once
from nexus.outbox.models import OutboxMessage, Publisher, PublisherSpec
from nexus.outbox.registry import PublisherRegistry
from nexus.paper.host_probe_state import (
    ResearchOnlyState,
    latest_probe_state,
    require_bark_sec_host_send,
)
from nexus.persistence.models.runtime import (
    AuditEvent,
    IdempotencyRecord,
    OutboxDeliveryAttempt,
    OutboxEvent,
)

ROUTE = "bark-diagnostic-single-v1"
ACTOR = "bark-diagnostic-operator"
SCHEMA = "bark_diagnostic_grant_v1"
ISSUED = "notification.bark_diagnostic_granted"
REVOKED = "notification.bark_diagnostic_revoked"
INVALID = "BARK_DIAGNOSTIC_SCOPE_INVALID"
INACTIVE = "BARK_DIAGNOSTIC_SEND_UNAVAILABLE"
LIFETIME = timedelta(minutes=15)
DIGEST = r"^[0-9a-f]{64}$"


class DiagnosticScope(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    test_id: UUID
    account_id: UUID
    authorization_message_id: UUID
    recipient_digest: str = Field(pattern=DIGEST)
    consumer_digest: str = Field(pattern=DIGEST)
    hold_ids: tuple[UUID, ...] = Field(min_length=1)


class DiagnosticGrant(DiagnosticScope):
    activation_id: UUID
    worker_id: str
    worker_started_at: datetime
    process_version: str
    hold_digest: str = Field(pattern=DIGEST)
    outbox_hash: str = Field(pattern=DIGEST)
    issued_at: datetime
    expires_at: datetime
    issuing_xid: str = Field(pattern=r"^[1-9][0-9]*$")

    @model_validator(mode="after")
    def validate_authority(self) -> "DiagnosticGrant":
        issued = require_utc(self.issued_at)
        expires = require_utc(self.expires_at)
        if (
            not require_utc(self.worker_started_at) <= issued < expires <= issued + LIFETIME
            or tuple(sorted(set(self.hold_ids))) != self.hold_ids
            or not self.worker_id
            or not self.process_version
        ):
            raise ValueError(INVALID)
        return self


async def _now(session: AsyncSession) -> datetime:
    at = await session.scalar(select(func.pg_catalog.clock_timestamp()))
    if not isinstance(at, datetime):
        raise ValueError(INVALID)
    return require_utc(at)


async def _audits(session: AsyncSession, test_id: UUID, action: str) -> list[AuditEvent]:
    return list(
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.action == action,
                AuditEvent.payload["test_id"].astext == str(test_id),
            )
            .limit(2)
        )
    )


async def _read_grant(
    session: AsyncSession, test_id: UUID, *, committed: bool = True
) -> tuple[DiagnosticGrant, AuditEvent | None] | None:
    record = await session.get(IdempotencyRecord, test_id, populate_existing=True)
    if record is None:
        if await _audits(session, test_id, ISSUED):
            raise ValueError(INVALID)
        return None
    if record.actor_id != ACTOR or record.route != ROUTE or record.schema_version != SCHEMA:
        raise ValueError(INVALID)
    grant = DiagnosticGrant.model_validate(record.response_payload)
    if grant.test_id != test_id or record.idempotency_key != str(test_id):
        raise ValueError(INVALID)
    # Verify both hashes in PostgreSQL and bind the canonical JSON to the exact
    # persisted rows. The immutable, independently verified audit owns the grant.
    receipt = await read_diagnostic_notification(session, test_id=test_id)
    row = await session.get(OutboxEvent, test_id, populate_existing=True)
    asserted = await session.scalar(
        text("""
            SELECT EXISTS (
                SELECT 1 FROM idempotency_records g JOIN outbox_events o ON o.id=g.id
                WHERE g.id=:id AND g.idempotency_key=o.id::text
                  AND g.created_at=:issued_at
                  AND o.id=o.aggregate_id AND o.event_type=:event_type
                  AND o.schema_version=:event_schema AND o.max_attempts=1
                  AND o.created_at>=g.created_at AND o.created_at<:expires_at
                  AND g.response_payload=CAST(CAST(:grant_json AS text) AS jsonb)
                  AND o.payload=CAST(CAST(:outbox_json AS text) AS jsonb)
                  AND encode(sha256(convert_to(CAST(:grant_json AS text),'UTF8')),'hex')
                        =g.request_hash
                  AND encode(sha256(convert_to(CAST(:outbox_json AS text),'UTF8')),'hex')
                        =:outbox_hash
                  AND (:own_transaction OR g.response_payload->>'issuing_xid'
                         IS DISTINCT FROM pg_catalog.pg_current_xact_id_if_assigned()::text)
            )
        """),
        {
            "id": test_id,
            "issued_at": grant.issued_at,
            "expires_at": grant.expires_at,
            "event_type": DIAGNOSTIC_EVENT[0],
            "event_schema": DIAGNOSTIC_EVENT[1],
            "grant_json": canonical_json(record.response_payload),
            "outbox_json": canonical_json(row.payload) if row is not None else "{}",
            "outbox_hash": grant.outbox_hash,
            "own_transaction": not committed,
        },
    )
    audit = await _audits(session, test_id, ISSUED)
    diagnostic = await _audits(session, test_id, DIAGNOSTIC_EVENT[0])
    revoked = await _audits(session, test_id, REVOKED)
    if (
        asserted is not True
        or row is None
        or receipt["status"] == "not_found"
        or len(audit) != 1
        or audit[0].actor_id != ACTOR
        or audit[0].schema_version != SCHEMA
        or audit[0].occurred_at != grant.issued_at
        or audit[0].payload != record.response_payload
        or len(diagnostic) != 1
        or diagnostic[0].actor_id != "local-diagnostic-notification"
        or diagnostic[0].schema_version != DIAGNOSTIC_EVENT[1]
        or diagnostic[0].occurred_at != row.created_at
        or diagnostic[0].payload != row.payload
        or len(revoked) > 1
        or revoked
        and (
            revoked[0].actor_id != ACTOR
            or revoked[0].schema_version != SCHEMA
            or revoked[0].occurred_at < grant.issued_at
            or revoked[0].payload != {"test_id": str(test_id), "grant_hash": record.request_hash}
        )
    ):
        raise ValueError(INVALID)
    return grant, revoked[0] if revoked else None


def _scope_matches(grant: DiagnosticGrant, scope: DiagnosticScope) -> bool:
    return all(getattr(grant, key) == getattr(scope, key) for key in DiagnosticScope.model_fields)


async def issue_diagnostic(
    session: AsyncSession, scope: DiagnosticScope, expires_at: datetime
) -> None:
    await _fence_change(session)
    await lock_diagnostic_notification(session, scope.test_id)
    expires_at = require_utc(expires_at)
    previous = await _read_grant(session, scope.test_id)
    if previous is not None:
        grant, _ = previous
        if not _scope_matches(grant, scope) or grant.expires_at != expires_at:
            raise ValueError(INVALID)
        return
    if await session.get(OutboxEvent, scope.test_id) is not None:
        raise ValueError(INVALID)
    holds = await _holds(session, scope.account_id)
    if tuple(sorted(holds)) != scope.hold_ids:
        raise ValueError(INVALID)
    state = await latest_probe_state(session, scope.account_id)
    if not isinstance(state, ResearchOnlyState) or state.pause_outcome is not None:
        raise ValueError(INACTIVE)
    await require_bark_sec_host_send(
        session, scope.account_id, research_operation_id=state.operation_id
    )
    now = await _now(session)
    if not now < expires_at <= now + LIFETIME:
        raise ValueError(INVALID)
    await enqueue_diagnostic_notification(session, test_id=scope.test_id, activated_at=now)
    row = await session.get(OutboxEvent, scope.test_id)
    if (
        row is None
        or row.status != "queued"
        or row.attempt_count
        or not now <= row.created_at < expires_at
    ):
        raise ValueError(INVALID)
    issuing_xid = await session.scalar(text("SELECT pg_catalog.pg_current_xact_id()::text"))
    if not isinstance(issuing_xid, str):
        raise ValueError(INVALID)
    grant = DiagnosticGrant(
        **scope.model_dump(),
        activation_id=UUID(state.operation_id),
        worker_id=state.worker,
        worker_started_at=datetime.fromisoformat(state.started),
        process_version=state.version,
        hold_digest=_hold_digest(holds),
        outbox_hash=job_input_hash(row.payload),
        issued_at=now,
        expires_at=expires_at,
        issuing_xid=issuing_xid,
    )
    payload = grant.model_dump(mode="json")
    session.add(
        IdempotencyRecord(
            id=scope.test_id,
            created_at=now,
            actor_id=ACTOR,
            route=ROUTE,
            idempotency_key=str(scope.test_id),
            request_hash=job_input_hash(payload),
            schema_version=SCHEMA,
            response_payload=payload,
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
    if await _read_grant(session, scope.test_id, committed=False) is None:
        raise ValueError(INVALID)


async def revoke_diagnostic(session: AsyncSession, scope: DiagnosticScope) -> None:
    await _fence_change(session)
    original = await _read_grant(session, scope.test_id)
    if original is None:
        raise ValueError(INVALID)
    grant, revoked = original
    if not _scope_matches(grant, scope):
        raise ValueError(INVALID)
    if revoked is None:
        await append_audit_event(
            session,
            actor_id=ACTOR,
            action=REVOKED,
            schema_version=SCHEMA,
            payload={
                "test_id": str(scope.test_id),
                "grant_hash": job_input_hash(grant.model_dump(mode="json")),
            },
            occurred_at=await _now(session),
        )


async def read_diagnostic_authority(
    session: AsyncSession, scope: DiagnosticScope
) -> dict[str, object]:
    result = await read_diagnostic_notification(session, test_id=scope.test_id)
    original = await _read_grant(session, scope.test_id)
    if original is None:
        if result["status"] != "not_found":
            raise ValueError(INVALID)
        return {**result, "grant_status": "not_found"}
    grant, revoked = original
    if not _scope_matches(grant, scope):
        raise ValueError(INVALID)
    status = "issued"
    if revoked is not None:
        status = "revoked"
    elif grant.expires_at <= await _now(session):
        status = "expired"
    return {
        **result,
        "grant_status": status,
        "expires_at": grant.expires_at.isoformat(),
    }


async def _require_live(
    session: AsyncSession, test_id: UUID, consumer: BarkSecConsumer
) -> DiagnosticGrant:
    await require_bark_sec_send_fence(session)
    original = await _read_grant(session, test_id)
    if original is None:
        raise ValueError(INACTIVE)
    grant, revoked = original
    if revoked is not None or (grant.recipient_digest, grant.consumer_digest) != (
        consumer.recipient_digest,
        consumer.consumer_digest,
    ):
        raise ValueError(INACTIVE)
    await require_bark_sec_host_send(
        session, grant.account_id, research_operation_id=str(grant.activation_id)
    )
    state = await latest_probe_state(session, grant.account_id)
    if (
        not isinstance(state, ResearchOnlyState)
        or state.pause_outcome is not None
        or (state.operation_id, state.worker, datetime.fromisoformat(state.started), state.version)
        != (
            str(grant.activation_id),
            grant.worker_id,
            grant.worker_started_at,
            grant.process_version,
        )
        or _hold_digest(await _holds(session, grant.account_id)) != grant.hold_digest
        or not grant.issued_at <= await _now(session) < grant.expires_at
    ):
        raise ValueError(INACTIVE)
    return grant


async def dispatch_one_diagnostic(
    factory: async_sessionmaker[AsyncSession],
    *,
    test_id: UUID,
    consumer: BarkSecConsumer,
    publisher: Publisher,
    verify_config: Callable[[], None],
) -> bool:
    async def guard(session: AsyncSession, event: OutboxEvent) -> bool:
        try:
            verify_config()
            await _require_live(session, event.id, consumer)
        except ValueError:
            return False
        return event.id == test_id

    async def publish(message: OutboxMessage) -> None:
        delivery = message.delivery
        if message.event_id != test_id or delivery is None or delivery.attempt_no != 1:
            raise ValueError(INACTIVE)
        async with factory.begin() as session:
            await _require_live(session, test_id, consumer)
            row = await session.scalar(
                select(OutboxEvent).where(OutboxEvent.id == test_id).with_for_update()
            )
            attempts = list(
                await session.scalars(
                    select(OutboxDeliveryAttempt)
                    .where(OutboxDeliveryAttempt.outbox_event_id == test_id)
                    .limit(2)
                )
            )
            if (
                row is None
                or row.status != "delivering"
                or row.attempt_count != 1
                or (row.event_type, row.schema_version) != DIAGNOSTIC_EVENT
                or row.aggregate_id != message.aggregate_id
                or row.payload != message.payload
                or len(attempts) != 1
                or row.available_at != delivery.expires_at
            ):
                raise ValueError(INACTIVE)
            attempt = attempts[0]
            if (
                (attempt.attempt_no, attempt.worker_id, attempt.lease_token)
                != (1, delivery.worker_id, delivery.lease_token)
                or attempt.outcome != "delivering"
                or attempt.finished_at is not None
            ):
                raise ValueError(INACTIVE)
            verify_config()
            # The row lock may outlast the original, time-bounded host proof.
            grant = await _require_live(session, test_id, consumer)
            if (
                not attempt.started_at
                <= await _now(session)
                < min(grant.expires_at, delivery.expires_at)
            ):
                raise ValueError(INACTIVE)
            await publisher(message)

    return await dispatch_outbox_once(
        factory,
        registry=PublisherRegistry([PublisherSpec(*DIAGNOSTIC_EVENT, True, publish)]),
        worker_id=f"bark-diagnostic-{new_uuid7()}",
        clock=lambda: datetime.now(UTC),
        claim_registered_only=True,
        claim_guard=guard,
        event_id=test_id,
    )
