"""Exact calendar selected by the managed research activation and its budget readers."""

from datetime import date, datetime, timedelta
from uuid import UUID

from sqlalchemy import exists, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.paper.agent_cycle_authority import (
    load_agent_paper_service_calendar_authority,
    select_agent_paper_service_calendar_authority,
)
from nexus.paper.host_probe_state import (
    ResearchOnlyState,
    latest_probe_state,
    verify_research_only_binding,
)
from nexus.paper.manual_entry import MANUAL_HOST_PROTOCOL, manual_host_scope
from nexus.paper.manual_host_exit import valid_host_exit
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.backtest import (
    ExchangeCalendarAuthorityRecord,
    ExchangeCalendarSessionRecord,
)
from nexus.persistence.models.runtime import AuditEvent, WorkerHeartbeat
from nexus.settings import EngineSettings

ACTION = "research.routine_budget.managed_calendar"
SCHEMA = "routine_managed_calendar_v1"
UNCONFIRMED = "ROUTINE_BUDGET_MANAGED_CALENDAR_UNCONFIRMED"
CONFLICT = "ROUTINE_BUDGET_MANAGED_CALENDAR_CONFLICT"


def _binding(settings: EngineSettings, state: ResearchOnlyState) -> dict[str, str]:
    scope = manual_host_scope(settings)
    if (
        settings.agent_paper_account_id is None
        or settings.agent_paper_candidate_batch_id is None
        or settings.release_revision is None
        or state.worker != f"agent-paper-loop-{state.operation_id}:manual:{scope}"
        or state.version != f"{MANUAL_HOST_PROTOCOL}+{settings.release_revision}"
    ):
        raise ValueError(UNCONFIRMED)
    return {
        "account_id": str(settings.agent_paper_account_id),
        "batch_id": str(settings.agent_paper_candidate_batch_id),
        "operation_id": state.operation_id,
        "worker": state.worker,
        "version": state.version,
        "started": state.started,
        "migration_head": CURRENT_MIGRATION_HEAD,
        "scope_digest": scope,
        "start_digest": job_input_hash(
            {
                "operation_id": state.operation_id,
                "recorded_at": state.recorded_at,
                "clean_stop": state.clean_stop,
                "source_hold": state.source_hold,
                "sealed_history": state.sealed_history,
            }
        ),
    }


async def record_startup_calendar(
    session: AsyncSession,
    settings: EngineSettings,
    state: ResearchOnlyState,
    *,
    calendar_id: UUID,
    first_seen: datetime,
) -> None:
    at = datetime.fromisoformat(state.recorded_at)
    await load_agent_paper_service_calendar_authority(
        session, now=at, expected_calendar_authority_id=calendar_id
    )
    root = await session.get(ExchangeCalendarAuthorityRecord, calendar_id)
    if root is None or not datetime.fromisoformat(state.started) <= first_seen <= at:
        raise ValueError(UNCONFIRMED)
    await append_audit_event(
        session,
        actor_id=f"host-read-probe:{settings.agent_paper_account_id}",
        action=ACTION,
        schema_version=SCHEMA,
        occurred_at=at,
        payload={
            **_binding(settings, state),
            "calendar_authority_id": str(calendar_id),
            "calendar_content_hash": root.content_hash,
            "first_seen": first_seen.isoformat(),
        },
    )


def _host_identity(state: ResearchOnlyState) -> tuple[ColumnElement[bool], ...]:
    return (
        WorkerHeartbeat.queue == "agent_paper",
        WorkerHeartbeat.worker_id == state.worker,
        WorkerHeartbeat.started_at == datetime.fromisoformat(state.started),
        WorkerHeartbeat.process_version == state.version,
    )


async def _read_startup_calendar(
    session: AsyncSession,
    settings: EngineSettings,
    state: ResearchOnlyState,
    *,
    startup_seen: datetime | None = None,
) -> ExchangeCalendarAuthorityRecord:
    expected = _binding(settings, state)
    await verify_research_only_binding(session, state)
    events = (
        await session.scalars(
            select(AuditEvent)
            .where(
                or_(AuditEvent.action == ACTION, AuditEvent.schema_version == SCHEMA),
                or_(
                    AuditEvent.payload["operation_id"].astext == state.operation_id,
                    AuditEvent.payload["worker"].astext == state.worker,
                ),
            )
            .limit(2)
        )
    ).all()
    if len(events) != 1:
        raise ValueError(UNCONFIRMED)
    event = events[0]
    try:
        encoded_calendar_id = event.payload["calendar_authority_id"]
        encoded_seen = event.payload["first_seen"]
        if not isinstance(encoded_calendar_id, str) or not isinstance(encoded_seen, str):
            raise ValueError(UNCONFIRMED)
        calendar_id = UUID(encoded_calendar_id)
        first_seen = datetime.fromisoformat(encoded_seen)
        root = await session.get(ExchangeCalendarAuthorityRecord, calendar_id)
        evidence = canonical_audit_event(
            AuditChainInput(
                event_seq=event.event_seq,
                occurred_at=event.occurred_at,
                actor_id=event.actor_id,
                action=event.action,
                schema_version=event.schema_version,
                payload=event.payload,
            )
        )
        if (
            root is None
            or event.actor_id != f"host-read-probe:{settings.agent_paper_account_id}"
            or event.action != ACTION
            or event.schema_version != SCHEMA
            or event.chain_version != "audit_jcs_sha256_v1"
            or event.occurred_at != datetime.fromisoformat(state.recorded_at)
            or event.canonical_event != evidence
            or event.event_hash != audit_event_hash(event.previous_hash, evidence)
            or not datetime.fromisoformat(state.started) <= first_seen <= event.occurred_at
            or event.payload
            != {
                **expected,
                "calendar_authority_id": str(calendar_id),
                "calendar_content_hash": root.content_hash,
                "first_seen": first_seen.isoformat(),
            }
        ):
            raise ValueError(UNCONFIRMED)
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(UNCONFIRMED) from error
    heartbeat = await session.scalar(
        select(WorkerHeartbeat)
        .where(*_host_identity(state), ~valid_host_exit())
        .execution_options(populate_existing=True)
    )
    if (
        heartbeat is None
        or heartbeat.migration_head != CURRENT_MIGRATION_HEAD
        or not first_seen <= heartbeat.seen_at
        or startup_seen is not None
        and first_seen != startup_seen
        or startup_seen is not None
        and heartbeat.seen_at != startup_seen
    ):
        raise ValueError(UNCONFIRMED)
    return root


async def confirm_startup_calendar(
    session: AsyncSession,
    settings: EngineSettings,
    state: ResearchOnlyState,
    *,
    calendar_id: UUID,
    first_seen: datetime,
) -> None:
    root = await _read_startup_calendar(session, settings, state, startup_seen=first_seen)
    if root.id != calendar_id:
        raise ValueError(UNCONFIRMED)


async def current_managed_calendar(
    session: AsyncSession,
    settings: EngineSettings,
    *,
    now: datetime,
    existing_id: UUID | None,
) -> UUID | None:
    """Check the live research activation without taking an account lock or writing."""
    account_id = settings.agent_paper_account_id
    if account_id is None:
        return None
    state = await latest_probe_state(session, account_id)
    if not isinstance(state, ResearchOnlyState):
        # A live startup witness cannot be treated as an ordinary writer just
        # because the matching durable research state is missing or displaced.
        if await session.scalar(
            select(
                exists(
                    select(WorkerHeartbeat.id).where(
                        WorkerHeartbeat.queue == "agent_paper",
                        WorkerHeartbeat.seen_at >= now - timedelta(seconds=30),
                        ~valid_host_exit(),
                        exists(
                            select(AuditEvent.id).where(
                                AuditEvent.actor_id == f"host-read-probe:{account_id}",
                                or_(
                                    AuditEvent.action == ACTION, AuditEvent.schema_version == SCHEMA
                                ),
                                AuditEvent.payload["worker"].astext == WorkerHeartbeat.worker_id,
                            )
                        ),
                    )
                )
            )
        ):
            raise ValueError(UNCONFIRMED)
        return None
    if (
        await session.scalar(
            select(valid_host_exit()).select_from(WorkerHeartbeat).where(*_host_identity(state))
        )
        is True
    ):
        # A retired binding cannot vouch for an unclassified replacement.
        if (
            await session.scalar(
                select(WorkerHeartbeat.id)
                .where(
                    WorkerHeartbeat.queue == "agent_paper",
                    or_(
                        WorkerHeartbeat.started_at >= datetime.fromisoformat(state.started),
                        WorkerHeartbeat.seen_at >= now - timedelta(seconds=30),
                    ),
                    ~valid_host_exit(),
                )
                .limit(1)
            )
            is not None
        ):
            raise ValueError(UNCONFIRMED)
        return None
    if state.consecutive or state.pause_outcome is not None:
        raise ValueError(UNCONFIRMED)
    root = await _read_startup_calendar(session, settings, state)
    if existing_id is not None and existing_id != root.id:
        raise ValueError(CONFLICT)
    newest = await select_agent_paper_service_calendar_authority(session, now=now)
    first_day = min(now.date(), newest.local_date)
    last_day = newest.next_session
    if not root.range_start <= first_day <= last_day <= root.range_end:
        raise ValueError(CONFLICT)
    if newest.calendar_authority_id != root.id:
        bound = await select_agent_paper_service_calendar_authority(
            session, now=now, calendar_authority_id=root.id
        )
        if (bound.session, bound.next_session) != (newest.session, newest.next_session):
            raise ValueError(CONFLICT)
        latest = await session.get(ExchangeCalendarAuthorityRecord, newest.calendar_authority_id)
        if latest is None or not latest.range_start <= first_day <= last_day <= latest.range_end:
            raise ValueError(CONFLICT)
        rows = await session.execute(
            select(
                ExchangeCalendarSessionRecord.calendar_authority_id,
                ExchangeCalendarSessionRecord.session,
                ExchangeCalendarSessionRecord.market_open_at,
                ExchangeCalendarSessionRecord.market_close_at,
                ExchangeCalendarSessionRecord.decision_at,
            ).where(
                ExchangeCalendarSessionRecord.calendar_authority_id.in_((root.id, latest.id)),
                ExchangeCalendarSessionRecord.session.between(first_day, last_day),
                ExchangeCalendarSessionRecord.created_at <= now,
            )
        )
        schedules: dict[UUID, dict[date, tuple[datetime, datetime, datetime]]] = {
            root.id: {},
            latest.id: {},
        }
        for root_id, day, market_open, market_close, decision in rows:
            schedules[root_id][day] = market_open, market_close, decision
        if schedules[root.id] != schedules[latest.id]:
            raise ValueError(CONFLICT)
    return root.id
