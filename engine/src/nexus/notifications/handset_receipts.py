"""Independent operator-attested receipt of one existing SEC notice."""

from datetime import datetime
from hashlib import sha256
from typing import Annotated, Self
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)
from sqlalchemy import or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.canonical import (
    AuditChainInput,
    audit_event_hash,
    canonical_audit_event,
    canonical_json,
)
from nexus.audit.service import append_audit_event
from nexus.domain.time import require_utc
from nexus.outbox.failure import FailureReason
from nexus.persistence.models.runtime import AuditEvent, OutboxDeliveryAttempt, OutboxEvent
from nexus.persistence.models.sec_monitor import SecDiscoveryEvent

ACTION = "notification.sec_handset_confirmation"
SCHEMA = "sec_handset_confirmation_v1"
ACTOR = "local-bark-receipt-operator"
NOT_ELIGIBLE = "BARK_SEC_RECEIPT_NOT_ELIGIBLE"
CONFLICT = "BARK_SEC_RECEIPT_CONFLICT"
UNVERIFIED = "BARK_SEC_RECEIPT_UNVERIFIED"

type CodexMessageId = Annotated[
    str,
    StringConstraints(
        pattern=r"^msg_(?:[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}|[0-9a-f]{50})$"
    ),
]
type SourceMessageId = UUID | CodexMessageId
type CodexPromptCallId = Annotated[
    str,
    StringConstraints(pattern=r"\Acall_[0-9a-f]{32}\z"),
]
type SourceQuestionId = SourceMessageId | CodexPromptCallId

_POSSIBLY_SENT = frozenset(
    {
        FailureReason.READ_TIMEOUT,
        FailureReason.WRITE_TIMEOUT,
        FailureReason.HTTP_REJECTED,
        FailureReason.RESPONSE_DECODE,
        FailureReason.PROVIDER_REJECTED,
    }
)


class HandsetApproval(BaseModel):
    """One explicitly approved operation, with distinct question and user response references."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    operation_id: UUID
    rule_id: UUID
    event_id: UUID
    outbox_id: UUID
    attempt_id: UUID
    source_thread_id: UUID
    source_question_id: SourceQuestionId
    source_answer_id: SourceMessageId
    source_authorization_id: SourceMessageId
    confirmed_at: datetime

    @field_validator("confirmed_at")
    @classmethod
    def utc(cls, value: datetime) -> datetime:
        return require_utc(value)

    @model_validator(mode="after")
    def separate_question(self) -> Self:
        question = str(self.source_question_id).removeprefix("msg_")
        other_references = (self.source_answer_id, self.source_authorization_id)
        if any(question == str(reference).removeprefix("msg_") for reference in other_references):
            raise ValueError("The user's confirmation and authorization cannot be the question")
        return self


class _Receipt(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    account_id: UUID
    approval: HandsetApproval
    binding_hash: str = Field(pattern=r"^[a-f0-9]{64}$")


def eligible_attempt(server_result: str, failure_reason: FailureReason | None) -> bool:
    return server_result == "accepted" or failure_reason in _POSSIBLY_SENT


def _binding(event: SecDiscoveryEvent, outbox: OutboxEvent, attempt: OutboxDeliveryAttempt) -> str:
    immutable = {
        "event_id": str(event.id),
        "event_key": event.event_key,
        "event_metadata_hash": event.metadata_hash,
        "outbox_id": str(outbox.id),
        "event_type": outbox.event_type,
        "schema_version": outbox.schema_version,
        "payload": outbox.payload,
        "attempt_id": str(attempt.id),
        "attempt_no": attempt.attempt_no,
        "attempt_started_at": attempt.started_at.isoformat(),
    }
    return sha256(canonical_json(immutable).encode()).hexdigest()


def _valid_record(row: AuditEvent) -> _Receipt:
    payload = _Receipt.model_validate(row.payload)
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=row.event_seq,
            occurred_at=row.occurred_at,
            actor_id=row.actor_id,
            action=row.action,
            schema_version=row.schema_version,
            payload=row.payload,
        )
    )
    if (
        row.actor_id != ACTOR
        or row.schema_version != SCHEMA
        or row.canonical_event != canonical
        or row.event_hash != audit_event_hash(row.previous_hash, canonical)
        or payload.approval.confirmed_at > row.occurred_at
    ):
        raise ValueError(UNVERIFIED)
    return payload


def _matches(
    approval: HandsetApproval,
    event: SecDiscoveryEvent,
    outbox: OutboxEvent,
    attempt: OutboxDeliveryAttempt,
    now: datetime,
) -> bool:
    return (approval.rule_id, approval.event_id, approval.outbox_id, approval.attempt_id) == (
        event.rule_id,
        event.id,
        outbox.id,
        attempt.id,
    ) and attempt.started_at < approval.confirmed_at <= now


async def read_handset_confirmation(
    session: AsyncSession,
    event: SecDiscoveryEvent,
    outbox: OutboxEvent,
    attempt: OutboxDeliveryAttempt,
    now: datetime,
) -> datetime | None:
    rows = (
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.action == ACTION,
                AuditEvent.payload["approval"]["outbox_id"].astext == str(outbox.id),
                AuditEvent.created_at <= now,
                AuditEvent.occurred_at <= now,
            )
            .limit(2)
        )
    ).all()
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError(UNVERIFIED)
    record = _valid_record(rows[0])
    if (
        record.account_id != event.account_id
        or not _matches(record.approval, event, outbox, attempt, now)
        or record.binding_hash != _binding(event, outbox, attempt)
    ):
        raise ValueError(UNVERIFIED)
    return record.approval.confirmed_at


async def append_handset_confirmation(
    session: AsyncSession,
    event: SecDiscoveryEvent,
    outbox: OutboxEvent,
    attempt: OutboxDeliveryAttempt,
    approval: HandsetApproval,
    now: datetime,
) -> bool:
    if not _matches(approval, event, outbox, attempt, now):
        raise ValueError(NOT_ELIGIBLE)
    # Serializes exact and conflicting approvals using the same lock as the audit append.
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended('nexus:audit-chain', 2020))")
    )
    receipt = _Receipt(
        account_id=event.account_id,
        approval=approval,
        binding_hash=_binding(event, outbox, attempt),
    )
    records = (
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.action == ACTION,
                or_(
                    AuditEvent.payload["approval"]["operation_id"].astext
                    == str(approval.operation_id),
                    AuditEvent.payload["approval"]["outbox_id"].astext == str(outbox.id),
                ),
            )
            .limit(2)
        )
    ).all()
    if records:
        if len(records) == 1 and _valid_record(records[0]) == receipt:
            return True
        await append_audit_event(
            session,
            actor_id=ACTOR,
            action=f"{ACTION}_rejected",
            schema_version=SCHEMA,
            payload={"operation_id": str(approval.operation_id), "reason": CONFLICT},
            occurred_at=now,
        )
        return False
    await append_audit_event(
        session,
        actor_id=ACTOR,
        action=ACTION,
        schema_version=SCHEMA,
        payload=receipt.model_dump(mode="json"),
        occurred_at=now,
    )
    return True


async def read_registered_operation(
    session: AsyncSession,
    event: SecDiscoveryEvent,
    outbox: OutboxEvent,
    attempt: OutboxDeliveryAttempt,
    approval: HandsetApproval,
    now: datetime,
) -> datetime | None:
    rows = (
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.action == ACTION,
                AuditEvent.payload["approval"]["operation_id"].astext == str(approval.operation_id),
                AuditEvent.created_at <= now,
                AuditEvent.occurred_at <= now,
            )
            .limit(2)
        )
    ).all()
    if not rows:
        return None
    if len(rows) != 1 or _valid_record(rows[0]).approval != approval:
        raise ValueError(CONFLICT)
    return await read_handset_confirmation(session, event, outbox, attempt, now)
