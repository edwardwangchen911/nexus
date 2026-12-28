"""A separately approved, non-replay disposition for a closed SDK execution.

Never repairs missing usage, alters a reservation, or authorizes an old job.
Every consumer checks the original stopped scope, the exact immutable handoff
and the two audit events. No proof is cached between transactions.
"""

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.persistence import try_lock_budget_day
from nexus.audit.service import append_audit_event, fence_sdk_proof
from nexus.jobs.models import job_input_hash
from nexus.paper.manual_astra import RegistrationReview
from nexus.paper.sdk_execution_loss import (
    ACTION as LOSS,
)
from nexus.paper.sdk_execution_loss import (
    BLOCKED,
    SourceExit,
    _read_loss,
    archived_sdk_scope,
    fence_loss,
    lock_closed_scope,
    read_execution_loss,
)
from nexus.paper.synthesis_usage_acceptance import _require_canonical_audit_event
from nexus.paper.target_service import try_lock_portfolio_account
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.persistence.models.runtime import AuditEvent
from nexus.settings import EngineSettings

ACTION = "research.formal.sdk_new_slots_only"
SCHEMA = "sdk_new_slots_only_v1"
_ACTOR = "local-research-maintenance"


@dataclass(frozen=True)
class Handoff:
    source: SourceExit
    monitor: UUID
    parent: UUID
    seal: str
    stop: str
    stopped_at: datetime
    lineage: str

    def fields(self) -> dict[str, str]:
        if (
            len({self.monitor, self.parent, self.source.host}) != 3
            or self.stopped_at.tzinfo != UTC
            or self.stopped_at <= self.source.exited_at
            or not all(
                re.fullmatch("[a-f0-9]{64}", x) for x in (self.seal, self.stop, self.lineage)
            )
        ):
            raise ValueError(BLOCKED)
        return {
            **self.source.fields(),
            "monitor": str(self.monitor),
            "parent": str(self.parent),
            "seal": self.seal,
            "stop": self.stop,
            "stopped_at": self.stopped_at.isoformat(),
            "lineage": self.lineage,
        }


def _handoff(data: dict[str, object]) -> Handoff:
    try:
        return Handoff(
            SourceExit(
                UUID(str(data["host"])),
                str(data["revision"]),
                str(data["receipt"]),
                datetime.fromisoformat(str(data["exited_at"])),
            ),
            UUID(str(data["monitor"])),
            UUID(str(data["parent"])),
            str(data["seal"]),
            str(data["stop"]),
            datetime.fromisoformat(str(data["stopped_at"])),
            str(data["lineage"]),
        )
    except (ValueError, KeyError, TypeError):
        raise ValueError(BLOCKED) from None


async def _events(
    session: AsyncSession, account: UUID, *, display_start: bool = False
) -> tuple[AuditEvent | None, AuditEvent | None]:
    from nexus.workbench.snapshot_mode import display_mode

    query = (
        select(AuditEvent)
        .where(
            AuditEvent.action.in_((LOSS, ACTION)),
            AuditEvent.payload["account"].astext == str(account),
        )
        .execution_options(populate_existing=True)
        .limit(3)
    )
    if display_start and (mode := display_mode(session)) is not None:
        # Read the two chain links with the initial candidate set. Do not
        # filter on a valid predecessor: a broken link must reach validation.
        # The final refresh below still issues the original independent query.
        previous = AuditEvent.__table__.alias()
        link = (
            select(previous.c.event_hash)
            .where(previous.c.event_seq == AuditEvent.event_seq - 1)
            .scalar_subquery()
        )
        pairs = (
            await session.execute(query.add_columns(AuditEvent.id, AuditEvent.event_seq, link))
        ).all()
        rows = [row for row, *_ in pairs]
        if display_mode(session) is mode:
            mode.predecessors = {
                (key, seq): value for _, key, seq, value in pairs if value is not None
            }
    else:
        rows = list((await session.scalars(query)).all())
    items = {row.action: row for row in rows}
    if len(items) != len(rows) or (ACTION in items and LOSS not in items):
        raise ValueError(BLOCKED)
    return items.get(LOSS), items.get(ACTION)


async def _now(session: AsyncSession) -> datetime:
    at = await session.scalar(text("SELECT clock_timestamp()"))
    if not isinstance(at, datetime) or at.tzinfo is None:
        raise ValueError(BLOCKED)
    return at.astimezone(UTC)


async def _chain(
    session: AsyncSession, account: UUID, h: Handoff, *, batch: UUID, model: UUID, signing: bool
) -> str:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.paper.host_probe_state import (
        MonitorOnlyState,
        _archived_probe_state,
        latest_probe_state,
        monitor_activation_bark_hold,
    )

    settings: EngineSettings = session.info["engine_settings"]
    if signing:
        if (batch, model) != (
            settings.agent_paper_candidate_batch_id,
            settings.agent_paper_formal_model_config_id,
        ):
            raise ValueError(BLOCKED)
    else:
        # Only derive the archived key here. Each monitor's own version and
        # original heartbeat remain bound by the signed chain below.
        settings = archived_sdk_scope(settings, h.source.revision, batch, model)
    previous = h.source.exited_at
    chain = []
    for attempt in (h.parent, h.monitor):
        worker, _ = agent_paper_host_identity(
            settings,
            worker_id=f"agent-paper-loop-{attempt}",
            account_id=account,
        )
        state = await _archived_probe_state(session, account, worker)
        if not isinstance(state, MonitorOnlyState) or state.operation_id != str(attempt):
            raise ValueError(BLOCKED)
        hold = await monitor_activation_bark_hold(session, account, state)
        heartbeat = (
            await session.execute(
                text("""
            SELECT started_at,seen_at,migration_head FROM worker_heartbeats
            WHERE queue='agent_paper' AND worker_id=:worker AND process_version=:version
        """),
                dict(worker=worker, version=state.version),
            )
        ).one()
        if (
            hold is None
            or hold.response_payload["seal"] != h.seal
            or heartbeat.migration_head != "0162_sdk_astra_budget"
            or heartbeat.started_at != datetime.fromisoformat(state.started)
            or not previous < heartbeat.started_at <= heartbeat.seen_at < h.stopped_at
            or not heartbeat.started_at <= datetime.fromisoformat(state.recorded_at) < h.stopped_at
            or (
                signing
                and attempt == h.monitor
                and await latest_probe_state(session, account) != state
            )
        ):
            raise ValueError(BLOCKED)
        previous = heartbeat.seen_at
        chain.append(
            dict(
                hold=hold.request_hash,
                worker=worker,
                version=state.version,
                started=state.started,
                recorded=state.recorded_at,
                seen=previous.isoformat(),
            )
        )
    return job_input_hash({"history": chain})


async def _facts(
    session: AsyncSession,
    account: UUID,
    cycle: UUID,
    h: Handoff,
    loss: AuditEvent,
    at: datetime,
    *,
    write: bool,
    signing: bool = False,
    display_at: datetime | None = None,
    registration: RegistrationReview | None = None,
) -> dict[str, object]:
    if registration is not None and (not write or signing or display_at is not None):
        raise ValueError(BLOCKED)
    if display_at is not None and (write or signing or at > display_at):
        raise ValueError(BLOCKED)
    if loss.payload.get("cycle") != str(cycle) or not loss.occurred_at < h.stopped_at <= at:
        raise ValueError(BLOCKED)
    handoff = h.fields()
    scope = (
        await session.execute(
            text("""
        SELECT b.business_date,c.candidate_batch_id,x.model_config_id
        FROM agent_daily_budget_reservations b
        JOIN agent_research_runs x ON x.id=b.run_id
        JOIN research_stage_route r ON b.run_id=r.run_id
        JOIN agent_paper_cycles c ON c.id=r.scope_id
        WHERE c.id=:cycle AND c.account_id=:account
        GROUP BY b.business_date,c.candidate_batch_id,x.model_config_id
        HAVING count(*)=3 AND bool_and(b.business_date=(c.decision_time AT TIME ZONE 'UTC')::date)
    """),
            dict(cycle=cycle, account=account),
        )
    ).one_or_none()
    if scope is None:
        raise ValueError(BLOCKED)
    day, batch, model = scope
    if not batch or not model or day is None or day >= at.astimezone(UTC).date():
        raise ValueError(BLOCKED)
    if write:
        if not await try_lock_portfolio_account(session, account) or not await try_lock_budget_day(
            session, day.isoformat()
        ):
            raise ValueError(BLOCKED)
        await fence_loss(session)
        await lock_closed_scope(session, cycle)
        if signing and await _events(session, account) != (loss, None):
            raise ValueError(BLOCKED)
    if signing:
        run = await read_execution_loss(
            session, account=account, cycle_id=cycle, expected_source=h.source, now=at
        )
    else:
        run = await _read_loss(
            session,
            account=account,
            cycle_id=cycle,
            expected_source=h.source,
            now=at,
            display_at=display_at,
            registration=registration,
            disposition=display_at is None and registration is None,
        )
    if run is None or str(run) != loss.payload.get("run"):
        raise ValueError(BLOCKED)
    chain = await _chain(session, account, h, batch=batch, model=model, signing=signing)
    return {
        **handoff,
        "loss_hash": loss.event_hash,
        "account": str(account),
        "cycle": str(cycle),
        "run": str(run),
        "day": day.isoformat(),
        "chain": chain,
        "effect": "later_slots_only_usage_unknown_reservation_retained",
    }


async def _verify(
    session: AsyncSession,
    account: UUID,
    loss: AuditEvent,
    event: AuditEvent,
    *,
    write: bool,
    display_at: datetime | None = None,
    registration: RegistrationReview | None = None,
) -> tuple[UUID, str]:
    await _require_canonical_audit_event(session, event)
    at = await _now(session)
    if (
        event.actor_id != _ACTOR
        or event.schema_version != SCHEMA
        or event.event_seq <= loss.event_seq
        or max(event.occurred_at, event.created_at) > at
    ):
        raise ValueError(BLOCKED)
    h = _handoff(event.payload)
    cycle = UUID(str(event.payload.get("cycle")))
    facts = await _facts(
        session,
        account,
        cycle,
        h,
        loss,
        event.occurred_at,
        write=write,
        display_at=display_at,
        registration=registration,
    )
    digest = job_input_hash(facts)
    if event.payload != {**facts, "precondition": digest} or await _events(session, account) != (
        loss,
        event,
    ):
        raise ValueError(BLOCKED)
    return cycle, digest


async def display_disposed_cycle(
    session: AsyncSession, *, account: UUID, read_at: datetime
) -> UUID | None:
    """Verify one historical occupancy for display. No authorization or usage inference."""
    from nexus.paper.sdk_execution_loss import _require_display_snapshot

    await _require_display_snapshot(session, account, read_at)
    loss, event = await _events(session, account, display_start=True)
    if loss is None or event is None:
        return None
    if any(max(row.occurred_at, row.created_at) > read_at for row in (loss, event)):
        return None
    cycle, _ = await _verify(session, account, loss, event, write=False, display_at=read_at)
    return cycle


async def registration_disposed_cycle(
    session: AsyncSession, account: UUID, registration: RegistrationReview
) -> UUID | None:
    """Same locks, signed cross-day audit and original evidence as the host."""
    await registration.require(session, account)
    loss, event = await _events(session, account)
    if loss is None:
        return None
    if event is None or any(
        max(row.created_at, row.occurred_at) > registration.checked_at for row in (loss, event)
    ):
        raise ValueError(BLOCKED)
    cycle, _ = await _verify(session, account, loss, event, write=True, registration=registration)
    return cycle


async def disposed_cycle(session: AsyncSession, *, account: UUID, read_only: bool) -> UUID | None:
    loss, event = await _events(session, account)
    if loss is None or event is None:
        return None
    cycle, _ = await _verify(session, account, loss, event, write=not read_only)
    return cycle


async def pin_dispatch_scope(session: AsyncSession, *, account: UUID) -> None:
    """Pin historical owners and evidence through submission, before the readback savepoint.

    Acquire the account-specific audit key before discovery, including the no-loss path.
    The caller must still revalidate the complete history after all pins are acquired.
    """
    await fence_sdk_proof(session, keys={("account", str(account))}, reading=True)
    loss, event = await _events(session, account)
    if loss is None:
        return
    if event is None:
        raise ValueError(BLOCKED)
    cycle = UUID(str(loss.payload.get("cycle")))
    await lock_closed_scope(session, cycle)
    rows = (
        (
            await session.execute(
                text("""
        SELECT r.run_id, r.job_id, c.scope_id
        FROM research_stage_route r
        JOIN routine_budget_credits c ON c.run_id = r.run_id
        WHERE r.scope_id = :cycle
        """),
                {"cycle": cycle},
            )
        )
        .mappings()
        .all()
    )
    if len(rows) != 3 or len({row["run_id"] for row in rows}) != 3:
        raise ValueError(BLOCKED)
    await fence_sdk_proof(
        session,
        keys={("cycle", str(cycle))}
        | {(k, str(row[k])) for row in rows for k in ("run_id", "job_id", "scope_id")},
        reading=True,
    )


async def require_dispatch_clear(session: AsyncSession, *, account: UUID) -> None:
    loss, event = await _events(session, account)
    if loss is None:
        return
    if event is None:
        raise ValueError(BLOCKED)
    await _verify(session, account, loss, event, write=True)


async def read_release(
    session: AsyncSession, *, account: UUID, cycle: UUID, handoff: Handoff, expected: str
) -> bool:
    loss, event = await _events(session, account)
    if loss is None or event is None or _handoff(event.payload) != handoff:
        return False
    return (await _verify(session, account, loss, event, write=False)) == (cycle, expected)


async def release(
    session: AsyncSession, *, account: UUID, cycle: UUID, handoff: Handoff, expected: str | None
) -> tuple[str, str]:
    """Maintenance only. Caller holds the service and process locks over commit and readback."""
    if session.new or session.dirty or session.deleted or session.in_nested_transaction():
        raise ValueError(BLOCKED)
    await session.execute(text("SET LOCAL TIME ZONE 'UTC'"))
    await session.execute(text("SET LOCAL lock_timeout='1s'"))
    if (
        CURRENT_MIGRATION_HEAD != "0162_sdk_astra_budget"
        or not await session.scalar(
            text("""
       SELECT current_setting('transaction_isolation')='read committed'
          AND current_setting('transaction_read_only')='off'
          AND pg_try_advisory_xact_lock_shared(hashtextextended(:key,0))
          AND (SELECT CASE WHEN count(*)=1 THEN min(version_num) END
               FROM public.alembic_version)=:ver
    """),
            dict(key=SCHEMA_ADMISSION_LOCK_KEY, ver=CURRENT_MIGRATION_HEAD),
        )
        or not await try_lock_portfolio_account(session, account)
    ):
        raise ValueError(BLOCKED)
    loss, event = await _events(session, account)
    if loss is None:
        raise ValueError(BLOCKED)
    if event is not None:
        found, digest = await _verify(session, account, loss, event, write=True)
        if (
            found != cycle
            or _handoff(event.payload) != handoff
            or (expected is not None and expected != digest)
        ):
            raise ValueError(BLOCKED)
        return "already_released", digest
    from nexus.paper.host_probe_state import _require_bark_publication_fence
    from nexus.paper.sdk_execution_maintenance import _require_idle

    await _require_bark_publication_fence(session)
    await _require_idle(
        session,
        SourceExit(handoff.monitor, handoff.source.revision, handoff.stop, handoff.stopped_at),
        cycle,
    )
    at = await _now(session)
    facts = await _facts(session, account, cycle, handoff, loss, at, write=True, signing=True)
    digest = job_input_hash(facts)
    if expected is None:
        return "eligible", digest
    if expected != digest:
        raise ValueError(BLOCKED)
    await append_audit_event(
        session,
        actor_id=_ACTOR,
        action=ACTION,
        schema_version=SCHEMA,
        payload={**facts, "precondition": digest},
        occurred_at=at,
    )
    if not await read_release(
        session, account=account, cycle=cycle, handoff=handoff, expected=digest
    ):
        raise ValueError(BLOCKED)
    return "released", digest
