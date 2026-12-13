"""Prospective permissions for the dedicated SEC Bark sender."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from re import fullmatch
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import Select, and_, exists, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from nexus.audit.service import append_audit_event
from nexus.domain.time import require_utc
from nexus.jobs.models import job_input_hash
from nexus.notifications.durable_sec import DURABLE_SEC_EVENT, DurableSecNotification
from nexus.paper.host_probe_state import (
    BARK_HOLD_ROUTE,
    BARK_SEND_SCOPE,
    HostSendBlocked,
    MonitorOnlyState,
    latest_probe_state,
    require_bark_sec_host_send,
)
from nexus.persistence.models.backtest import (
    ExchangeCalendarAuthorityRecord,
    ExchangeCalendarSessionRecord,
)
from nexus.persistence.models.runtime import IdempotencyRecord, OutboxEvent
from nexus.persistence.models.sec_monitor import (
    BarkSecNoticeBinding,
    BarkSecNoticePermit,
    BarkSecNoticeRevocation,
    BarkSecObservationEnable,
    BarkSecObservationNotice,
    SecDiscoveryCheck,
    SecDiscoveryEvent,
    SecMonitorRule,
    SecMonitorRuleState,
)
from nexus.research.sec_disclosure_index import SecIndexEntry

SCOPE_INVALID = "BARK_SEC_PERMIT_SCOPE_INVALID"
FENCE_BUSY = "BARK_SEC_SEND_FENCE_BUSY"


@dataclass(frozen=True)
class BarkSecConsumer:
    recipient_digest: str
    consumer_digest: str


async def _clock(session: AsyncSession) -> datetime:
    at = await session.scalar(select(func.pg_catalog.clock_timestamp()))
    if not isinstance(at, datetime):
        raise ValueError(SCOPE_INVALID)
    return require_utc(at)


async def _fence_change(session: AsyncSession) -> None:
    if (
        await session.scalar(text("SHOW transaction_isolation")) != "read committed"
        or await session.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended(:scope, 0))"),
            {"scope": BARK_SEND_SCOPE},
        )
        is not True
    ):
        raise ValueError(FENCE_BUSY)


async def require_bark_sec_send_fence(session: AsyncSession) -> None:
    if (
        await session.scalar(text("SHOW transaction_isolation")) != "read committed"
        or await session.scalar(
            text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:scope, 0))"),
            {"scope": BARK_SEND_SCOPE},
        )
        is not True
    ):
        raise HostSendBlocked(FENCE_BUSY)


def _valid_hold(record: IdempotencyRecord, account_id: UUID) -> bool:
    value = record.response_payload
    seal = value.get("seal")
    return (
        record.schema_version == "host_bark_hold_v1"
        and record.actor_id == f"host-read-probe:{account_id}"
        and set(value) == {"account_id", "attempt_id", "seal", "notifications_allowed"}
        and value["account_id"] == str(account_id)
        and value["attempt_id"] == record.idempotency_key
        and type(seal) is str
        and fullmatch(r"[a-f0-9]{64}", seal) is not None
        and value["notifications_allowed"] is False
        and job_input_hash(value) == record.request_hash
    )


async def _holds(session: AsyncSession, account_id: UUID) -> dict[UUID, str]:
    records = (
        await session.scalars(
            select(IdempotencyRecord)
            .where(IdempotencyRecord.route == BARK_HOLD_ROUTE)
            .order_by(IdempotencyRecord.id)
        )
    ).all()
    if not records or not all(_valid_hold(row, account_id) for row in records):
        raise ValueError(SCOPE_INVALID)
    return {row.id: row.request_hash for row in records}


def _hold_digest(holds: dict[UUID, str]) -> str:
    return job_input_hash({str(key): value for key, value in holds.items()})


def permit_live_at(expires_at: datetime | None, at: datetime) -> bool:
    return expires_at is None or at < expires_at


def _permit_unexpired() -> ColumnElement[bool]:
    return or_(
        BarkSecNoticePermit.expires_at.is_(None),
        BarkSecNoticePermit.expires_at > func.pg_catalog.clock_timestamp(),
    )


async def notice_deadline(
    session: AsyncSession, first_seen_at: datetime, permit: BarkSecNoticePermit
) -> tuple[UUID, datetime] | None:
    # Select only evidence already available at the original discovery time.
    # Once bound, senders read this immutable deadline, never the latest calendar.
    local_date = require_utc(first_seen_at).astimezone(ZoneInfo("America/New_York")).date()
    authority = await session.scalar(
        select(ExchangeCalendarAuthorityRecord)
        .where(
            ExchangeCalendarAuthorityRecord.exchange == "XNYS",
            ExchangeCalendarAuthorityRecord.completeness_status == "complete",
            ExchangeCalendarAuthorityRecord.range_start <= local_date,
            ExchangeCalendarAuthorityRecord.range_end >= local_date,
            ExchangeCalendarAuthorityRecord.published_at <= first_seen_at,
            ExchangeCalendarAuthorityRecord.created_at <= first_seen_at,
        )
        .order_by(
            ExchangeCalendarAuthorityRecord.published_at.desc(),
            ExchangeCalendarAuthorityRecord.id.desc(),
        )
        .limit(1)
    )
    if authority is None:
        return None
    calendar = await session.get(ExchangeCalendarSessionRecord, (authority.id, local_date))
    if (
        calendar is None
        or calendar.created_at > first_seen_at
        or not calendar.market_open_at <= first_seen_at < calendar.market_close_at
    ):
        return None
    deadline = calendar.market_close_at
    if permit.expires_at is not None:
        deadline = min(deadline, permit.expires_at)
    return calendar.calendar_authority_id, deadline


def _live_permits(rule_id: UUID) -> Select[tuple[BarkSecNoticePermit]]:
    return select(BarkSecNoticePermit).where(
        BarkSecNoticePermit.rule_id == rule_id,
        _permit_unexpired(),
        ~exists().where(BarkSecNoticeRevocation.permit_id == BarkSecNoticePermit.id),
    )


async def read_active_permit(session: AsyncSession, *, rule_id: UUID) -> BarkSecNoticePermit | None:
    """Read a committed grant against the original global hold facts."""
    grants = (
        await session.scalars(
            _live_permits(rule_id)
            .where(
                BarkSecNoticePermit.created_at <= func.pg_catalog.clock_timestamp(),
                text(
                    "bark_sec_notice_permits.issuing_xid IS DISTINCT FROM "
                    "pg_catalog.pg_current_xact_id_if_assigned()::text"
                ),
            )
            .limit(2)
        )
    ).all()
    if len(grants) != 1:
        return None
    permit = grants[0]
    rule = await session.get(SecMonitorRule, permit.rule_id)
    if rule is None:
        return None
    state = await session.scalar(
        select(SecMonitorRuleState)
        .where(SecMonitorRuleState.rule_id == rule.id)
        .order_by(SecMonitorRuleState.sequence.desc())
        .limit(1)
    )
    if state is None or state.state != "active" or state.effective_at > permit.effective_at:
        return None
    try:
        digest = _hold_digest(await _holds(session, rule.account_id))
    except ValueError:
        return None
    return permit if digest == permit.hold_digest else None


def prospective_notice_condition(consumer: BarkSecConsumer) -> ColumnElement[bool]:
    return exists(
        select(BarkSecNoticeBinding.outbox_id)
        .join(BarkSecNoticePermit, BarkSecNoticePermit.id == BarkSecNoticeBinding.permit_id)
        .where(
            BarkSecNoticeBinding.outbox_id == OutboxEvent.id,
            or_(
                and_(
                    BarkSecNoticeBinding.calendar_authority_id.is_not(None),
                    BarkSecNoticeBinding.delivery_expires_at > func.pg_catalog.clock_timestamp(),
                ),
                and_(
                    BarkSecNoticeBinding.delivery_expires_at.is_(None),
                    BarkSecNoticeBinding.calendar_authority_id.is_(None),
                    BarkSecNoticePermit.expires_at.is_not(None),
                ),
            ),
            ~exists().where(
                SecMonitorRuleState.rule_id == BarkSecNoticePermit.rule_id,
                SecMonitorRuleState.effective_at > BarkSecNoticePermit.created_at,
            ),
            BarkSecNoticePermit.consumer_digest == consumer.consumer_digest,
            BarkSecNoticePermit.recipient_digest == consumer.recipient_digest,
            _permit_unexpired(),
            ~exists().where(BarkSecNoticeRevocation.permit_id == BarkSecNoticePermit.id),
        )
        .correlate(OutboxEvent)
    )


async def enable_observation_notices(
    session: AsyncSession, *, permit_id: UUID, effective_at: datetime
) -> BarkSecObservationEnable:
    """Activate an additional origin for this exact permit, without issuing a new permit."""
    await _fence_change(session)
    await session.execute(text("SET LOCAL transaction_timeout='8s'"))
    effective_at = require_utc(effective_at)
    prior = await session.get(BarkSecObservationEnable, permit_id)
    if prior is not None:
        if prior.effective_at != effective_at:
            raise ValueError(SCOPE_INVALID)
        return prior
    permit = await session.get(BarkSecNoticePermit, permit_id)
    if permit is None or await read_active_permit(session, rule_id=permit.rule_id) != permit:
        raise ValueError(SCOPE_INVALID)
    if await _clock(session) + timedelta(seconds=30) > effective_at or not permit_live_at(
        permit.expires_at, effective_at
    ):
        raise ValueError(SCOPE_INVALID)
    enabled = BarkSecObservationEnable(permit_id=permit.id, effective_at=effective_at)
    session.add(enabled)
    await session.flush()
    return enabled


async def read_observation_enable(
    session: AsyncSession, rule_id: UUID
) -> BarkSecObservationEnable | None:
    if session.in_nested_transaction():
        return None
    enables = (
        await session.scalars(
            select(BarkSecObservationEnable)
            .join(BarkSecNoticePermit, BarkSecNoticePermit.id == BarkSecObservationEnable.permit_id)
            .where(
                BarkSecNoticePermit.rule_id == rule_id,
                BarkSecObservationEnable.effective_at < func.pg_catalog.transaction_timestamp(),
                _permit_unexpired(),
                ~exists().where(BarkSecNoticeRevocation.permit_id == BarkSecNoticePermit.id),
            )
            .limit(2)
        )
    ).all()
    return enables[0] if len(enables) == 1 else None


async def stage_observation_notice(
    session: AsyncSession,
    *,
    discovery: SecDiscoveryEvent,
    check: SecDiscoveryCheck,
    enable: BarkSecObservationEnable,
    outbox_id: UUID,
    delivery_deadline: tuple[UUID, datetime] | None = None,
) -> bool:
    """Stage the origin proof before the original claim/outbox/binding are inserted."""
    if session.in_nested_transaction() or discovery.observation_receipt_id is None:
        return False
    try:
        await require_bark_sec_send_fence(session)
        state = await latest_probe_state(session, discovery.account_id)
        if not isinstance(state, MonitorOnlyState):
            return False
        await require_bark_sec_host_send(
            session, discovery.account_id, monitor_operation_id=state.operation_id
        )
    except HostSendBlocked:
        return False
    permit = await read_active_permit(session, rule_id=discovery.rule_id)
    rule = await session.get(SecMonitorRule, discovery.rule_id)
    entry = SecIndexEntry.model_validate(discovery.entry)
    if (
        permit is None
        or rule is None
        or enable.permit_id != permit.id
        or not max(rule.effective_at, permit.effective_at, enable.effective_at)
        < entry.accepted_at
        <= discovery.first_seen_at
        or not permit_live_at(permit.expires_at, await _clock(session))
    ):
        return False
    if delivery_deadline is None or await _clock(session) >= delivery_deadline[1]:
        return False
    session.add(
        BarkSecObservationNotice(
            discovery_id=discovery.id,
            outbox_id=outbox_id,
            permit_id=permit.id,
            check_id=check.id,
            host_operation_id=UUID(state.operation_id),
        )
    )
    await session.flush()
    return True


async def require_prospective_sec_notice(
    session: AsyncSession, outbox: OutboxEvent, consumer: BarkSecConsumer
) -> datetime:
    """Verify the original prospective binding while the caller holds the send fence."""
    if (outbox.event_type, outbox.schema_version) != DURABLE_SEC_EVENT:
        raise HostSendBlocked(SCOPE_INVALID)
    if outbox.max_attempts != 1:
        raise HostSendBlocked(SCOPE_INVALID)
    binding = await session.get(BarkSecNoticeBinding, outbox.id)
    if binding is None or binding.discovery_id != outbox.aggregate_id:
        raise HostSendBlocked(SCOPE_INVALID)
    original = await session.get(SecDiscoveryEvent, binding.discovery_id)
    if original is None:
        raise HostSendBlocked(SCOPE_INVALID)
    rule = await session.get(SecMonitorRule, original.rule_id)
    permit = await read_active_permit(session, rule_id=original.rule_id)
    if (
        permit is None
        or permit.id != binding.permit_id
        or permit.consumer_digest != consumer.consumer_digest
        or permit.recipient_digest != consumer.recipient_digest
        or rule is None
        or rule.account_id != original.account_id
        or rule.instrument_id != original.instrument_id
    ):
        raise HostSendBlocked(SCOPE_INVALID)
    try:
        entry = SecIndexEntry.model_validate(original.entry)
        notice = DurableSecNotification.model_validate(outbox.payload)
    except ValueError as error:
        raise HostSendBlocked(SCOPE_INVALID) from error
    if (
        notice.discovery_id != original.id
        or notice.instrument_id != rule.instrument_id
        or notice.rule_id != rule.id
        or notice.event_key != original.event_key
        or notice.event_key != f"sec:{rule.issuer_cik}:{entry.accession_number}"
        or notice.form != entry.form
        or notice.form not in rule.forms
        or notice.accepted_at != entry.accepted_at
        or notice.discovered_at != original.first_seen_at
        or outbox.created_at != original.first_seen_at
        or not permit.effective_at < entry.accepted_at <= original.first_seen_at
        or original.first_seen_at > binding.created_at
        or not permit_live_at(permit.expires_at, binding.created_at)
    ):
        raise HostSendBlocked(SCOPE_INVALID)
    monitor_operation_id = None
    if original.observation_receipt_id is not None:
        proof = await session.get(BarkSecObservationNotice, original.id)
        enabled = await session.get(BarkSecObservationEnable, permit.id)
        if (
            proof is None
            or enabled is None
            or (proof.outbox_id, proof.permit_id) != (outbox.id, permit.id)
            or proof.created_at != binding.created_at
            or not max(rule.effective_at, permit.effective_at, enabled.effective_at)
            < entry.accepted_at
            <= original.first_seen_at
        ):
            raise HostSendBlocked(SCOPE_INVALID)
        monitor_operation_id = str(proof.host_operation_id)
    await require_bark_sec_host_send(
        session, original.account_id, monitor_operation_id=monitor_operation_id
    )
    deadline = binding.delivery_expires_at
    if (deadline is None) != (binding.calendar_authority_id is None):
        raise HostSendBlocked(SCOPE_INVALID)
    if deadline is None and binding.calendar_authority_id is None:
        deadline = permit.expires_at  # Only pre-migration finite bindings.
    now = await _clock(session)
    if deadline is None or now >= deadline or not permit_live_at(permit.expires_at, now):
        raise HostSendBlocked(SCOPE_INVALID)
    return min(deadline, permit.expires_at) if permit.expires_at is not None else deadline


async def bind_prospective_notice(
    session: AsyncSession,
    *,
    candidate: BarkSecNoticePermit,
    discovery: SecDiscoveryEvent,
    outbox_id: UUID,
    accepted_at: datetime,
) -> None:
    if (
        # The database binding verifies that the original rows belong to the
        # current top-level discovery transaction. Keep nested scans read-only
        # with respect to notification authority.
        session.in_nested_transaction()
        or candidate.rule_id != discovery.rule_id
        or discovery.observation_receipt_id is not None
        or not candidate.effective_at < accepted_at <= discovery.first_seen_at
    ):
        return
    now = await _clock(session)
    if discovery.first_seen_at > now or not permit_live_at(candidate.expires_at, now):
        return
    # Discovery already holds its normal rule lock. Never wait on a permission change.
    if (
        await session.scalar(
            text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:scope, 0))"),
            {"scope": BARK_SEND_SCOPE},
        )
        is not True
    ):
        return
    permit = await read_active_permit(session, rule_id=discovery.rule_id)
    if permit is None or permit.id != candidate.id:
        return
    deadline = await notice_deadline(session, discovery.first_seen_at, permit)
    now = await _clock(session)
    if deadline is None or now >= deadline[1]:
        return
    session.add(
        BarkSecNoticeBinding(
            outbox_id=outbox_id,
            discovery_id=discovery.id,
            permit_id=permit.id,
            created_at=now,
            calendar_authority_id=deadline[0],
            delivery_expires_at=deadline[1],
        )
    )
    await session.flush()


async def bind_observation_notice(
    session: AsyncSession,
    discovery_id: UUID,
    outbox_id: UUID,
    *,
    delivery_deadline: tuple[UUID, datetime] | None,
) -> None:
    proof = await session.get(BarkSecObservationNotice, discovery_id)
    if proof is None or proof.outbox_id != outbox_id:
        raise ValueError(SCOPE_INVALID)
    deadline = delivery_deadline
    if deadline is None:
        raise ValueError(SCOPE_INVALID)
    # The observation proof may have crossed close while being persisted. Keep
    # its already-expired deadline; neither claim nor final send can use it.
    session.add(
        BarkSecNoticeBinding(
            calendar_authority_id=deadline[0],
            delivery_expires_at=deadline[1],
            outbox_id=outbox_id,
            discovery_id=discovery_id,
            permit_id=proof.permit_id,
            created_at=proof.created_at,
        )
    )
    await session.flush()


async def issue_permit(
    session: AsyncSession,
    *,
    operation_id: UUID,
    account_id: UUID,
    rule_id: UUID,
    recipient_digest: str,
    consumer_digest: str,
    covered_hold_ids: tuple[UUID, ...],
    expires_at: datetime | None,
) -> BarkSecNoticePermit:
    """Append one scoped permission. The caller must confirm it after commit."""
    from nexus.paper.host_probe_state import (
        MonitorOnlyState,
        latest_probe_state,
        monitor_activation_bark_hold,
    )

    await _fence_change(session)
    host = await latest_probe_state(session, account_id)
    if (
        isinstance(host, MonitorOnlyState)
        and await monitor_activation_bark_hold(session, account_id, host) is not None
    ):
        raise ValueError(SCOPE_INVALID)
    rule = await session.get(SecMonitorRule, rule_id)
    if (
        rule is None
        or rule.account_id != account_id
        or not all(
            fullmatch(r"[a-f0-9]{64}", value) for value in (recipient_digest, consumer_digest)
        )
    ):
        raise ValueError(SCOPE_INVALID)
    if expires_at is not None:
        require_utc(expires_at)
    holds = await _holds(session, account_id)
    if len(holds) != len(covered_hold_ids) or set(holds) != set(covered_hold_ids):
        raise ValueError(SCOPE_INVALID)
    digest = _hold_digest(holds)
    prior = await session.get(BarkSecNoticePermit, operation_id)
    if prior is not None:
        if (
            prior.rule_id,
            prior.recipient_digest,
            prior.consumer_digest,
            prior.hold_digest,
            prior.expires_at,
        ) != (rule_id, recipient_digest, consumer_digest, digest, expires_at):
            raise ValueError(SCOPE_INVALID)
        return prior
    state = await session.scalar(
        select(SecMonitorRuleState.state)
        .where(SecMonitorRuleState.rule_id == rule_id)
        .order_by(SecMonitorRuleState.sequence.desc())
        .limit(1)
    )
    now = await _clock(session)
    if (
        state != "active"
        or not permit_live_at(expires_at, now)
        or await session.scalar(_live_permits(rule_id).limit(1)) is not None
    ):
        raise ValueError(SCOPE_INVALID)
    permit = BarkSecNoticePermit(
        id=operation_id,
        created_at=now,
        rule_id=rule_id,
        recipient_digest=recipient_digest,
        consumer_digest=consumer_digest,
        hold_digest=digest,
        expires_at=expires_at,
        until_revoked=expires_at is None,
    )
    session.add(permit)
    await append_audit_event(
        session,
        actor_id="bark-sec-operator",
        action="notification.bark_sec_permit_issued",
        schema_version="bark_sec_permit_v1",
        payload={
            "permit_id": str(operation_id),
            "account_id": str(account_id),
            "rule_id": str(rule_id),
            "covered_hold_ids": [str(value) for value in holds],
            "recipient_digest": recipient_digest,
            "consumer_digest": consumer_digest,
            "effective_at": now.isoformat(),
            "expires_at": expires_at.isoformat() if expires_at is not None else None,
        },
        occurred_at=now,
    )
    return permit


async def revoke_permit(
    session: AsyncSession, *, permit_id: UUID, operation_id: UUID
) -> BarkSecNoticeRevocation:
    """Append a revocation under the same exclusive fence as permit issuance."""
    await _fence_change(session)
    prior = await session.get(BarkSecNoticeRevocation, operation_id)
    if prior is not None:
        if prior.permit_id != permit_id:
            raise ValueError(SCOPE_INVALID)
        return prior
    permit = await session.get(BarkSecNoticePermit, permit_id)
    if (
        permit is None
        or await session.scalar(
            select(BarkSecNoticeRevocation.id).where(BarkSecNoticeRevocation.permit_id == permit_id)
        )
        is not None
    ):
        raise ValueError(SCOPE_INVALID)
    now = await _clock(session)
    revocation = BarkSecNoticeRevocation(id=operation_id, permit_id=permit_id, created_at=now)
    session.add(revocation)
    await append_audit_event(
        session,
        actor_id="bark-sec-operator",
        action="notification.bark_sec_permit_revoked",
        schema_version="bark_sec_permit_v1",
        payload={"permit_id": str(permit_id), "operation_id": str(operation_id)},
        occurred_at=now,
    )
    return revocation
