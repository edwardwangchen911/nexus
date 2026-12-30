"""One operational incident per family. Unknown evidence never proves a recovery."""

from collections.abc import Callable
from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy import and_, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.audit.service import append_audit_event
from nexus.domain.ids import new_uuid7
from nexus.notifications import fault_discovery, fault_grant, fault_probe
from nexus.notifications.bark_sec_permits import BarkSecConsumer, _clock
from nexus.notifications.fault_probe import Family, Kind
from nexus.notifications.schwab_alert import LIFETIME, _serialize, deliver_once
from nexus.outbox.dispatcher import _reclaim_expired
from nexus.outbox.models import Publisher
from nexus.persistence.models.runtime import AuditEvent, OutboxDeliveryAttempt, OutboxEvent

EVENT = ("notification.operations.fault", "operations_notice_v1")
ACCEPTED = "notification.operations.provider_accepted"
ACTOR = "operations-observer"
INVALID = "OPERATIONAL_NOTICE_INVALID"
_COPY = {
    ("discovery", "gap"): ("公告监控有缺口", "本轮公告检查记录缺失或原件已过期，请核对采集状态。"),
    ("host", "offline"): (
        "研究宿主失联",
        "未检测到研究宿主的有效心跳。请在 Mac 上检查宿主和研究任务。",
    ),
    ("intake", "monitor"): (
        "研究已停止接单",
        "检测到宿主切换为仅监控公告。请检查研究暂停原因和待核实的任务。",
    ),
    ("intake", "paused"): ("研究接单受阻", "宿主仍有心跳，但研究接单已暂停。请检查宿主状态。"),
    ("longbridge", "missing"): (
        "长桥行情未及时发布",
        "本轮常规时段分钟行情到期仍不完整。请检查采集与发布记录。",
    ),
    ("research", "sec"): (
        "研究发送前校验未通过",
        "本轮 SEC 证据复核未通过。请检查公告采集和研究状态。",
    ),
    ("research", "stage"): ("研究阶段失败", "本轮研究有阶段未完成。请检查任务和结算状态。"),
    ("research", "cycle"): ("研究周期未完成", "本轮研究失败或结果不可用。请检查任务记录。"),
}


class Notice(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)
    event_id: UUID
    incident_id: UUID
    grant_id: UUID
    family: Family
    kind: Kind
    observed_at: datetime
    cycle_id: UUID | None

    def render(self) -> dict[str, str]:
        key = (self.family, self.kind)
        if (
            key not in _COPY
            or self.event_id != self.incident_id
            or (self.family == "research") != (self.cycle_id is not None)
        ):
            raise ValueError(INVALID)
        title, body = _COPY[key]
        return {
            "title": title,
            "body": body,
            "group": "NEXUS 运维",
            "id": f"operations:{self.incident_id}",
            "message_id": str(self.event_id),
        }


async def latest(session: AsyncSession, grant_id: UUID, family: Family) -> Notice | None:
    audit = await session.scalar(
        select(AuditEvent)
        .where(
            AuditEvent.action == EVENT[0],
            AuditEvent.payload["grant_id"].astext == str(grant_id),
            AuditEvent.payload["family"].astext == family,
        )
        .order_by(AuditEvent.event_seq.desc())
        .limit(1)
        .execution_options(populate_existing=True)
    )
    if audit is None:
        return None
    notice = Notice.model_validate(audit.payload)
    if (
        audit.actor_id != ACTOR
        or audit.schema_version != EVENT[1]
        or audit.occurred_at != notice.observed_at
        or audit.payload != notice.model_dump(mode="json")
        or notice.grant_id != grant_id
        or notice.family != family
    ):
        raise ValueError(INVALID)
    if notice.kind != "closed":
        notice.render()
    return notice


async def _unsent(session: AsyncSession, old: Notice, now: datetime) -> bool:
    if now < old.observed_at + LIFETIME:
        return False
    row = await session.get(OutboxEvent, old.event_id, with_for_update=True, populate_existing=True)
    if (
        not row
        or row.status != "queued"
        or row.attempt_count
        or row.max_attempts != 1
        or row.aggregate_id != old.incident_id
        or (row.event_type, row.schema_version) != EVENT
        or row.created_at != old.observed_at
        or row.payload != old.model_dump(mode="json")
    ):
        return False
    attempted = await session.scalar(
        select(OutboxDeliveryAttempt.outbox_event_id)
        .where(OutboxDeliveryAttempt.outbox_event_id == old.event_id)
        .limit(1)
    )
    accepted = await session.scalar(
        select(AuditEvent.id)
        .where(
            AuditEvent.action == ACCEPTED,
            AuditEvent.payload["event_id"].astext == str(old.event_id),
        )
        .limit(1)
    )
    return attempted is None and accepted is None


async def _record(
    session: AsyncSession, permit: fault_grant.Permit, family: Family, consumer: BarkSecConsumer
) -> UUID | None:
    now = await _clock(session)
    result = await fault_probe.read(session, permit, now, family)
    if not result:
        return None
    kind, cycle = result
    old = await latest(session, permit.grant_id, family)
    opened = old is not None and old.kind != "closed"
    if kind == "closed":
        if not opened or not old:
            return None
        incident = old.incident_id
    else:
        if opened and old and old.cycle_id == cycle and not await _unsent(session, old, now):
            return None
        incident = new_uuid7()
    if permit != await fault_grant.require_live(session, permit.grant_id, consumer):
        raise ValueError(INVALID)
    notice = Notice(
        event_id=new_uuid7() if kind == "closed" else incident,
        incident_id=incident,
        grant_id=permit.grant_id,
        family=family,
        kind=kind,
        observed_at=now,
        cycle_id=cycle,
    )
    payload = notice.model_dump(mode="json")
    if kind != "closed":
        notice.render()
        session.add(
            OutboxEvent(
                id=incident,
                event_type=EVENT[0],
                schema_version=EVENT[1],
                aggregate_id=incident,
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
    return incident if kind != "closed" else None


async def inspect_family(
    factory: async_sessionmaker[AsyncSession],
    *,
    grant_id: UUID,
    consumer: BarkSecConsumer,
    family: Family,
) -> UUID | None:
    async with factory.begin() as session:
        await session.execute(text("SET LOCAL lock_timeout='1s'"))
        await session.execute(text("SET LOCAL statement_timeout='5s'"))
        await _serialize(session, grant_id)
        permit = await fault_grant.inspect_live(session, grant_id, consumer)
        if family == "discovery" and await fault_discovery.started_at(session, permit) is None:
            current = await fault_grant.require_live(session, grant_id, consumer)
            await fault_discovery.start(session, current, await _clock(session))
            return None
        return await _record(session, permit, family, consumer)


async def retire_expired(factory: async_sessionmaker[AsyncSession], grant_id: UUID) -> None:
    async with factory.begin() as session:
        await session.execute(text("SET LOCAL lock_timeout='1s'"))
        await session.execute(text("SET LOCAL statement_timeout='5s'"))
        if await fault_grant._read(session, grant_id) is None:
            raise ValueError(INVALID)
        # Expire only our lost, single-attempt leases. Never queue another attempt.
        await _reclaim_expired(
            session,
            now=await _clock(session),
            condition=and_(
                OutboxEvent.event_type == EVENT[0],
                OutboxEvent.schema_version == EVENT[1],
                OutboxEvent.payload["grant_id"].astext == str(grant_id),
                OutboxEvent.attempt_count == 1,
                OutboxEvent.max_attempts == 1,
            ),
        )


async def observe(
    factory: async_sessionmaker[AsyncSession], *, grant_id: UUID, consumer: BarkSecConsumer
) -> list[UUID]:
    created = []
    for family in fault_probe.FAMILIES:
        event = await inspect_family(factory, grant_id=grant_id, consumer=consumer, family=family)
        if event:
            created.append(event)
    await retire_expired(factory, grant_id)
    return created


async def pending(
    session: AsyncSession, grant_id: UUID, families: tuple[Family, ...] = fault_probe.FAMILIES
) -> list[UUID]:
    events = []
    now = await _clock(session)
    for family in families:
        notice = await latest(session, grant_id, family)
        if notice and notice.kind != "closed" and now < notice.observed_at + LIFETIME:
            row = await session.get(OutboxEvent, notice.event_id)
            if row and row.status == "queued" and row.attempt_count == 0:
                events.append(notice.event_id)
    return events


async def dispatch(
    factory: async_sessionmaker[AsyncSession],
    *,
    grant_id: UUID,
    event_id: UUID,
    consumer: BarkSecConsumer,
    publisher: Publisher,
    verify_config: Callable[[], None],
) -> bool:
    async def check(session: AsyncSession, lock: bool) -> OutboxEvent:
        permit = await fault_grant.require_live(session, grant_id, consumer)
        row = await session.get(OutboxEvent, event_id, with_for_update=lock, populate_existing=True)
        if not row or (row.event_type, row.schema_version) != EVENT:
            raise ValueError(INVALID)
        notice = Notice.model_validate(row.payload)
        notice.render()
        now = await _clock(session)
        if (
            notice.grant_id != grant_id
            or notice.event_id != event_id
            or notice.incident_id != row.aggregate_id
            or notice.observed_at != row.created_at
            or notice.model_dump(mode="json") != row.payload
            or row.max_attempts != 1
            or not permit.issued_at <= notice.observed_at <= now < notice.observed_at + LIFETIME
            or notice != await latest(session, grant_id, notice.family)
        ):
            raise ValueError(INVALID)
        reading = await fault_probe.read(session, permit, now, notice.family)
        if (
            not reading
            or reading[0] == "closed"
            or reading[1] != notice.cycle_id
            or notice.family not in ("research", "intake")
            and reading[0] != notice.kind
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
        worker="operations-alert",
    )
