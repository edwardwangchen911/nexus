"""Bounded request-aware selection, using persisted facts and no admission locks."""

from contextlib import ExitStack
from datetime import UTC, date, datetime, time, timedelta
from typing import cast
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import String, exists, func, or_, select
from sqlalchemy.exc import MultipleResultsFound, NoResultFound
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.selectable import CompoundSelect

from nexus.agents.paper_context import (
    can_reuse_batch_registrations,
    current_daily_sec_parses,
    verified_paper_context_scope,
)
from nexus.api.errors import NexusError
from nexus.api.schemas.paper import AgentPaperCycleResponse
from nexus.market.current_identity import identity_parse_scope
from nexus.monitoring.filing_content import filing_text_parse_scope
from nexus.paper.independent_unknown_acceptance import read_independent_disposition
from nexus.paper.manual_preparation_close import preparation_closed
from nexus.paper.manual_request import (
    ManualMode,
    _cycle_research_ids,
    _load_terminal_cycle_runs,
    _require_cycle_jobs_settled,
    _TerminalCycleRuns,
    account_history_evidence_scope,
    read_manual_request,
)
from nexus.paper.read_service import PaperReadService
from nexus.paper.research_request import require_research_jobs_settled
from nexus.persistence.models.agents import AgentPortfolioSynthesisRunRecord, AgentResearchRunRecord
from nexus.persistence.models.manual_paper import (
    ManualPaperRequest,
    ManualPaperRequestEvent,
    ResearchRequestManifest,
    ResearchRequestMember,
)
from nexus.persistence.models.monitoring import MonitorIncrement
from nexus.persistence.models.paper import AgentPaperCycleEventRecord, AgentPaperCycleRecord
from nexus.persistence.models.runtime import Job, JobLease
from nexus.research.durable_sec_index import durable_sec_row_parse_scope
from nexus.research.identity_sources import identity_source_parse_scope
from nexus.workbench.activity import ActivityObject, choose_activity
from nexus.workbench.activity_schema import (
    WorkbenchActivityResponse,
    WorkbenchActivityScopeResponse,
)
from nexus.workbench.cycle_display_rows import cycle_display_rows
from nexus.workbench.history_delta import FullCheckRequired, HistoryRead, reviewing_history
from nexus.workbench.history_versions import inputs_supported
from nexus.workbench.manual_rows import load_manual_rows, prefetch_manual_history, use_manual_rows
from nexus.workbench.research_summary import cycle_candidates, research_candidates

_LIMIT = 20
_SCHEDULED_SCAN_LIMIT = 40
_NY = ZoneInfo("America/New_York")
_CLOSED = frozenset({"completed", "unavailable", "failed"})


def _previous_budget_day(
    cycle: AgentPaperCycleRecord,
    group: _TerminalCycleRuns,
    status: str,
    now: datetime,
    day: date,
) -> bool:
    # The UTC budget day can close before New York midnight. A failed research
    # cycle in that gap still needs a positive settlement/closure proof on the
    # first read. Keep the local day for selection and all manual requests.
    if cycle.decision_time.astimezone(UTC).date() >= now.astimezone(UTC).date():
        return False
    return cycle.decision_session < day or (
        cycle.decision_session == day
        and status in {"failed", "unavailable"}
        and not group.synthesis
        and any(run.status == "failed" and run.settled_cost_usd is None for run in group.research)
    )


def _job_unsettled(run_id: InstrumentedAttribute[UUID], now: datetime) -> ColumnElement[bool]:
    jobs = (
        select(Job.id)
        .where(Job.payload["run_id"].as_string() == run_id.cast(String))
        .correlate(run_id.class_)
    )
    return or_(
        ~exists(jobs),
        exists(jobs.where(Job.status.not_in(("succeeded", "failed", "skipped", "dead_letter")))),
        exists(select(JobLease.id).where(JobLease.job_id.in_(jobs), JobLease.expires_at > now)),
    )


def _unsettled_run(now: datetime) -> ColumnElement[bool]:
    return or_(
        AgentResearchRunRecord.settled_cost_usd.is_(None),
        AgentResearchRunRecord.status.not_in(("completed", "failed", "abstained")),
        _job_unsettled(AgentResearchRunRecord.id, now),
    )


def _unsettled_cycles(now: datetime) -> CompoundSelect[tuple[UUID]]:
    research = (
        select(AgentPaperCycleEventRecord.cycle_id)
        .join(
            AgentResearchRunRecord,
            AgentPaperCycleEventRecord.fact_ids["research_run_ids"].op("?")(
                AgentResearchRunRecord.id.cast(String)
            ),
        )
        .where(_unsettled_run(now))
    )
    synthesis = select(AgentPortfolioSynthesisRunRecord.cycle_id).where(
        or_(
            AgentPortfolioSynthesisRunRecord.settled_cost_usd.is_(None),
            AgentPortfolioSynthesisRunRecord.status.not_in(("completed", "failed", "abstained")),
            _job_unsettled(AgentPortfolioSynthesisRunRecord.id, now),
        )
    )
    return research.union(synthesis)


async def _cycle_display(paper: PaperReadService, cycle_id: UUID) -> AgentPaperCycleResponse:
    # Keep the complete detail read, including its order and manifest checks.
    detail = await paper.agent_cycle_detail(cycle_id)
    if detail is None:
        raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
    return detail.cycle


async def _scheduled_inputs(
    session: AsyncSession,
    displays: dict[UUID, AgentPaperCycleResponse],
    now: datetime,
    *,
    expanded: bool = False,
) -> dict[UUID, _TerminalCycleRuns]:
    closed = [key for key, cycle in displays.items() if cycle.status in _CLOSED]
    # Twenty live candidates can coexist with just one closed, disposed cycle.
    minimum = 1 if expanded else 2
    if len(closed) < minimum or not can_reuse_batch_registrations(session):
        return {}
    # Occupancy checks the entire history, including events beyond the display cutoff.
    facts: dict[UUID, list[dict[str, object]]] = {key: [] for key in closed}
    for key, payload in await session.execute(
        select(AgentPaperCycleEventRecord.cycle_id, AgentPaperCycleEventRecord.fact_ids).where(
            AgentPaperCycleEventRecord.cycle_id.in_(closed)
        )
    ):
        facts[key].append(payload)
    valid = []
    for key in closed:
        try:
            _cycle_research_ids(facts[key])
        except ValueError as error:
            if str(error) != "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN":
                raise
            # Let this cycle's ordinary reader classify its own malformed facts.
            continue
        valid.append(key)
    if not valid or not can_reuse_batch_registrations(session):
        return {}
    return await _load_terminal_cycle_runs(session, valid, facts, now)


async def _event_owners(
    session: AsyncSession, groups: dict[UUID, _TerminalCycleRuns], eligible: set[UUID]
) -> dict[UUID, UUID]:
    """Associate only uniquely owned failed runs that cannot be a monitor source."""
    owners: dict[UUID, UUID] = {}
    seen: set[UUID] = set()
    shared: set[UUID] = set()
    for cycle, group in groups.items():
        shared.update(group.research_ids & seen)
        seen.update(group.research_ids)
        if cycle not in eligible:
            continue
        for run in group.research:
            if (
                run.status == "failed"
                and run.settled_cost_usd is None
                and run.actor_id == "local-agent-paper-cycle"
                and run.id in group.research_ids
                and run.idempotency_key == f"agent-paper:{cycle}:{run.instrument_id}"
            ):
                owners[run.id] = cycle
    if not owners:
        return {}
    shared.update(
        await session.scalars(
            select(MonitorIncrement.run_id).where(MonitorIncrement.run_id.in_(owners.keys()))
        )
    )
    return {run: cycle for run, cycle in owners.items() if run not in shared}


async def _cycle_settled(
    session: AsyncSession,
    cycle_id: UUID,
    now: datetime,
    inputs: _TerminalCycleRuns | None = None,
) -> bool:
    try:
        await _require_cycle_jobs_settled(
            session,
            cycle_id=cycle_id,
            now=now,
            allow_accepted_synthesis=True,
            read_only=True,
            _terminal_runs=inputs,
        )
        return True
    except ValueError as error:
        if str(error) != "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN":
            raise
        return False


async def _sdk_release(
    session: AsyncSession,
    account_id: UUID,
    now: datetime,
    displays: dict[UUID, AgentPaperCycleResponse],
) -> UUID | None:
    """Recheck the exact scheduling disposition in this workbench snapshot."""
    from nexus.paper import sdk_crossday

    if not any(
        item.status == "unavailable" and item.result_code == "RESEARCH_OUTPUT_NOT_ACTIONABLE"
        for item in displays.values()
    ):
        return None
    try:
        cycle_id = await sdk_crossday.display_disposed_cycle(
            session, account=account_id, read_at=now
        )
    except (KeyError, NoResultFound, MultipleResultsFound):
        raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED") from None
    if cycle_id is None or cycle_id not in displays:
        return None
    display = displays[cycle_id]
    if (
        display.cycle_id != cycle_id
        or display.execution_locked is not True
        or display.status != "unavailable"
        or display.result_code != "RESEARCH_OUTPUT_NOT_ACTIONABLE"
    ):
        raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
    return cycle_id


async def read_activity(
    session: AsyncSession, *, read_at: datetime, decision_session: date | None
) -> WorkbenchActivityResponse:
    # Contexts and ORM rows never outlive the current snapshot.
    with (
        identity_parse_scope(reuse_cover_parses=True),
        account_history_evidence_scope(session, registration_limit=512),
        filing_text_parse_scope(),
    ):
        async with verified_paper_context_scope(
            session,
            reuse_native_semantics=True,
            batch_cycle_members=True,
            reuse_daily_sec_parses=True,
        ):
            with ExitStack() as syntax:
                # Single-event and grouped reads share the same task-bound syntax.
                # Each still verifies its own originals, receipts and filing ownership.
                if (parses := current_daily_sec_parses(session)) is not None:
                    syntax.enter_context(identity_source_parse_scope(reuse=parses.mappings))
                    syntax.enter_context(durable_sec_row_parse_scope(reuse=parses.index))
                return await _read_activity(
                    session, read_at=read_at, decision_session=decision_session
                )


async def _read_activity(
    session: AsyncSession, *, read_at: datetime, decision_session: date | None
) -> WorkbenchActivityResponse:
    paper = PaperReadService(session, read_at)
    account, _ = await paper.account()

    def unverified(mode: ManualMode) -> WorkbenchActivityScopeResponse:
        return WorkbenchActivityScopeResponse(
            mode=mode,
            registration_date=read_at.astimezone(_NY).date(),
            decision_session=decision_session if mode == "research_and_paper" else None,
            selection="unavailable",
            occupancy="unverified",
            reason_code="WORKBENCH_ACTIVITY_UNVERIFIED",
            portfolio_status="unavailable" if mode == "research_and_paper" else "not_applicable",
        )

    scopes = []
    history = HistoryRead()
    if reviewing_history(session) and await history.open(session, account.id, read_at) is None:
        # A changed witness must never fall through to an implicit full read.
        raise FullCheckRequired
    for mode in ("research_and_paper", "research_only", "research_and_monitor"):
        try:
            scopes.append(
                await _scope(
                    session,
                    paper,
                    account.id,
                    cast(ManualMode, mode),
                    read_at,
                    decision_session,
                    history,
                )
            )
        except (ValueError, TypeError, NexusError):
            scopes.append(unverified(cast(ManualMode, mode)))
    if not await history.finish(session):
        if reviewing_history(session):
            raise FullCheckRequired
        scopes = [unverified(item.mode) if item.mode in history.used else item for item in scopes]
    return WorkbenchActivityResponse(
        read_at=read_at,
        read_status="partial"
        if any(
            s.selection in {"unavailable", "ambiguous"}
            or any(c.read_status == "unavailable" for c in s.candidates)
            for s in scopes
        )
        else "complete",
        scopes=tuple(scopes),
    )


async def _scope(
    session: AsyncSession,
    paper: PaperReadService,
    account_id: UUID,
    mode: ManualMode,
    now: datetime,
    decision_session: date | None,
    history: HistoryRead,
) -> WorkbenchActivityScopeResponse:
    day = now.astimezone(_NY).date()
    start = datetime.combine(day, time.min, _NY)
    end = start + timedelta(days=1)
    base = (
        ManualPaperRequest.account_id == account_id,
        ManualPaperRequest.mode == mode,
        ManualPaperRequest.requested_at <= now,
        ManualPaperRequest.created_at <= now,
    )
    count = await session.scalar(
        select(func.count())
        .select_from(ManualPaperRequest)
        .where(
            *base, ManualPaperRequest.requested_at >= start, ManualPaperRequest.requested_at < end
        )
    )
    latest_status = (
        select(ManualPaperRequestEvent.status)
        .where(
            ManualPaperRequestEvent.request_id == ManualPaperRequest.id,
            ManualPaperRequestEvent.occurred_at <= now,
            ManualPaperRequestEvent.created_at <= now,
        )
        .order_by(ManualPaperRequestEvent.sequence.desc())
        .limit(1)
        .correlate(ManualPaperRequest)
        .scalar_subquery()
    )
    unsettled_cycle = exists().where(
        ManualPaperRequestEvent.request_id == ManualPaperRequest.id,
        ManualPaperRequestEvent.occurred_at <= now,
        ManualPaperRequestEvent.created_at <= now,
        ManualPaperRequestEvent.cycle_id == AgentPaperCycleRecord.id,
        AgentPaperCycleRecord.account_id == ManualPaperRequest.account_id,
        AgentPaperCycleRecord.account_id == account_id,
        AgentPaperCycleRecord.decision_time <= now,
        AgentPaperCycleRecord.created_at <= now,
        ManualPaperRequest.mode == mode,
        AgentPaperCycleRecord.id.in_(_unsettled_cycles(now)),
    )
    unsettled_pure = exists(
        select(ResearchRequestMember.id)
        .join(
            ResearchRequestManifest, ResearchRequestManifest.id == ResearchRequestMember.manifest_id
        )
        .join(AgentResearchRunRecord, AgentResearchRunRecord.id == ResearchRequestMember.run_id)
        .where(ResearchRequestManifest.request_id == ManualPaperRequest.id, _unsettled_run(now))
    )
    pending = tuple(
        await session.scalars(
            select(ManualPaperRequest)
            .where(
                *base,
                or_(
                    latest_status.in_(("queued", "preparing", "active", "unknown")),
                    latest_status.is_(None),
                    unsettled_cycle,
                    unsettled_pure,
                ),
            )
            .order_by(ManualPaperRequest.requested_at.desc())
            .limit(_LIMIT + 1)
        )
    )
    result = WorkbenchActivityScopeResponse(
        mode=mode,
        today_registered=count,
        registration_date=day,
        decision_session=decision_session if mode == "research_and_paper" else None,
        selection="none",
        portfolio_status="not_applicable" if mode != "research_and_paper" else None,
    )
    if len(pending) > _LIMIT:
        return result.model_copy(
            update={
                "selection": "unavailable",
                "reason_code": "WORKBENCH_ACTIVITY_LIMIT",
                "occupancy": "unverified",
                "portfolio_status": "unavailable"
                if mode == "research_and_paper"
                else "not_applicable",
            }
        )
    latest = await session.scalar(
        select(ManualPaperRequest)
        .where(*base)
        .order_by(ManualPaperRequest.requested_at.desc(), ManualPaperRequest.id.desc())
        .limit(1)
    )
    requests = {row.id: row for row in pending}
    if latest is not None:
        requests[latest.id] = latest
    objects = []
    views = {}
    released = {}
    future_event = or_(
        ManualPaperRequestEvent.occurred_at > now,
        ManualPaperRequestEvent.created_at > now,
    )
    future_ids = None
    if len(requests) > 1 and can_reuse_batch_registrations(session):
        future_ids = set(
            await session.scalars(
                select(ManualPaperRequestEvent.request_id)
                .distinct()
                .where(ManualPaperRequestEvent.request_id.in_(tuple(requests)), future_event)
            )
        )
    inputs = await load_manual_rows(session, requests)
    prefetched = False
    for row in requests.values():
        with use_manual_rows(inputs.get(row.id)):
            view = await read_manual_request(session, row)
        event_future: bool | None
        if future_ids is not None and can_reuse_batch_registrations(session):
            event_future = row.id in future_ids
        else:
            future_ids = None
            event_future = await session.scalar(
                select(exists().where(ManualPaperRequestEvent.request_id == row.id, future_event))
            )
        if event_future:
            raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
        # Read the manifest and the full event horizon on every request.
        # Only an exact prior positive proof may skip its terminal expansion.
        historical = (
            row.requested_at < start
            and row.requested_at.date() < now.date()
            and view.status in {"unknown", "completed", "failed", "unavailable"}
            and (view.cycle_id is not None or view.research is not None)
        )
        manual = await history.open(session, account_id, now) if historical else None
        if manual is not None and row.id in manual.manual:
            history.used.add(mode)
            objects.append(ActivityObject(row.id, row.requested_at, False, False))
            views[row.id] = view
            released[row.id] = view.status == "unknown"
            continue
        # A cross-request witness can be unavailable (e.g. version capacity).
        # The current snapshot still permits batching raw inputs, never verdicts.
        if (
            historical
            and view.research is not None
            and not prefetched
            and (manual is not None or inputs_supported(session))
        ):
            prefetched = True
            await prefetch_manual_history(
                session,
                inputs,
                before=min(start, datetime.combine(now.date(), time.min, now.tzinfo)),
                released=manual.manual if manual is not None else set(),
            )
        with use_manual_rows(inputs.get(row.id)):
            disposition = (
                await read_independent_disposition(session, row, now=now)
                if row.contract_version in {3, 4, 5}
                and view.status == "unknown"
                and view.research is not None
                else None
            )
        closed = view.status == "unknown" and (
            disposition == "unknown_acknowledged"
            or disposition is None
            and await preparation_closed(session, row, now=now)
        )
        unresolved = (
            view.status in {"queued", "preparing", "active"}
            or view.status == "unknown"
            and not closed
        )
        if view.cycle_id is not None:
            with history.display(mode, eligible=manual is not None):
                unresolved = unresolved or not await _cycle_settled(session, view.cycle_id, now)
        # The display proof already checks the full manifest and native closure.
        # A changed proof remains unresolved. Neither presentation result may
        # enter the READ COMMITTED/locking admission exception from this snapshot.
        if view.research is not None and disposition is None:
            try:
                await require_research_jobs_settled(session, row=row, view=view.research, now=now)
            except ValueError as error:
                if str(error) != "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN":
                    raise
                unresolved = True
        if (
            manual is not None
            and not unresolved
            and (view.status != "unknown" or disposition == "unknown_acknowledged")
        ):
            manual.manual.add(row.id)
        objects.append(
            ActivityObject(row.id, row.requested_at, start <= row.requested_at < end, unresolved)
        )
        views[row.id] = view
        released[row.id] = closed
    # Scheduled cycles are independently scoped. Manual cycles are represented once via request.
    linked_cycle = (
        select(ManualPaperRequestEvent.id)
        .join(ManualPaperRequest, ManualPaperRequest.id == ManualPaperRequestEvent.request_id)
        .where(
            ManualPaperRequestEvent.cycle_id == AgentPaperCycleRecord.id,
            ManualPaperRequestEvent.occurred_at <= now,
            ManualPaperRequestEvent.created_at <= now,
            ManualPaperRequest.requested_at <= now,
            ManualPaperRequest.created_at <= now,
            ManualPaperRequest.account_id == account_id,
            ManualPaperRequest.account_id == AgentPaperCycleRecord.account_id,
            ManualPaperRequest.mode.in_(("research_only", "research_and_paper")),
        )
        .correlate(AgentPaperCycleRecord)
    )
    manual_cycle = exists(linked_cycle)
    cyclebase = (
        AgentPaperCycleRecord.account_id == account_id,
        AgentPaperCycleRecord.decision_time <= now,
        AgentPaperCycleRecord.created_at <= now,
    )
    started_cycles = (
        select(func.count())
        .select_from(AgentPaperCycleRecord)
        .where(*cyclebase, AgentPaperCycleRecord.decision_session == decision_session)
    )
    pure_cycle = exists(linked_cycle.where(ManualPaperRequest.mode == "research_only"))
    if mode == "research_and_paper":
        result.today_started = (
            await session.scalar(started_cycles.where(~pure_cycle)) if decision_session else None
        )
    else:
        active_event = exists().where(
            ManualPaperRequestEvent.request_id == ManualPaperRequest.id,
            ManualPaperRequestEvent.status == "active",
            ManualPaperRequestEvent.occurred_at <= now,
            ManualPaperRequestEvent.created_at <= now,
        )
        result.today_started = await session.scalar(
            select(func.count())
            .select_from(ManualPaperRequest)
            .where(
                *base,
                ManualPaperRequest.requested_at >= start,
                ManualPaperRequest.requested_at < end,
                active_event,
            )
        )
    overflow: WorkbenchActivityScopeResponse | None = None
    scan_owner = current_daily_sec_parses(session) if mode == "research_and_paper" else None
    cycle_rows = {}
    displays: dict[UUID, AgentPaperCycleResponse] = {}
    sdk_release = None
    if mode == "research_and_paper":
        status = (
            select(AgentPaperCycleEventRecord.to_status)
            .where(
                AgentPaperCycleEventRecord.cycle_id == AgentPaperCycleRecord.id,
                AgentPaperCycleEventRecord.occurred_at <= now,
                AgentPaperCycleEventRecord.created_at <= now,
            )
            .order_by(AgentPaperCycleEventRecord.sequence.desc())
            .limit(1)
            .correlate(AgentPaperCycleRecord)
            .scalar_subquery()
        )
        scan_limit = _SCHEDULED_SCAN_LIMIT if scan_owner is not None else _LIMIT
        scheduled = tuple(
            await session.scalars(
                select(AgentPaperCycleRecord)
                .where(
                    *cyclebase,
                    ~manual_cycle,
                    or_(
                        status.not_in(("completed", "unavailable", "failed")),
                        status.is_(None),
                        AgentPaperCycleRecord.id.in_(_unsettled_cycles(now)),
                    ),
                )
                .order_by(
                    AgentPaperCycleRecord.decision_time.desc(), AgentPaperCycleRecord.id.desc()
                )
                .limit(scan_limit + 1)
            )
        )
        if len(scheduled) > _LIMIT:
            overflow = result.model_copy(
                update={
                    "selection": "unavailable",
                    "reason_code": "WORKBENCH_ACTIVITY_LIMIT",
                    "occupancy": "unverified",
                    "portfolio_status": "unavailable",
                }
            )
            if len(scheduled) > scan_limit or current_daily_sec_parses(session) is not scan_owner:
                return overflow
        last_cycle = await session.scalar(
            select(AgentPaperCycleRecord)
            .where(*cyclebase, ~manual_cycle)
            .order_by(AgentPaperCycleRecord.decision_time.desc(), AgentPaperCycleRecord.id.desc())
            .limit(1)
        )
        cycle_rows = {row.id: row for row in scheduled}
        if last_cycle is not None:
            cycle_rows[last_cycle.id] = last_cycle
        async with cycle_display_rows(session, account_id, set(cycle_rows), now):
            for key in cycle_rows:
                if not can_reuse_batch_registrations(session):
                    break
                displays[key] = await _cycle_display(paper, key)
        groups = await _scheduled_inputs(session, displays, now, expanded=overflow is not None)
        must_close: set[UUID] = set()
        if overflow is not None:
            if (
                current_daily_sec_parses(session) is not scan_owner
                or displays.keys() != cycle_rows.keys()
                or any(
                    display.status in _CLOSED and key not in groups
                    for key, display in displays.items()
                )
            ):
                return overflow
            # A missing cost only identifies a possible disposition. Each such
            # cycle must pass the normal occupancy proof below, even if the
            # other dispositions alone would have been enough to fit.
            must_close = {
                key
                for key, group in groups.items()
                if any(run.settled_cost_usd is None for run in group.research)
                or any(run.settled_cost_usd is None for run in group.synthesis)
            }
            # The separately selected latest cycle never consumes a scan slot.
            if sum(row.id not in must_close for row in scheduled) > _LIMIT:
                return overflow
        from nexus.agents.research_stages.proof_rows import terminal_proof_rows
        from nexus.paper.history_seal import history_seal_rows

        # This disposition is never part of the cross-request occupancy cache.
        if scan_owner is not None and current_daily_sec_parses(session) is scan_owner:
            sdk_release = await _sdk_release(session, account_id, now, displays)
        # Unknown cost keeps the run in the candidate set. A previously
        # released historical cycle can reuse only its display disposition,
        # after rechecking its dependencies in this exact snapshot.
        eligible = {
            key
            for key, group in groups.items()
            if key != sdk_release
            and isinstance(group, _TerminalCycleRuns)
            and _previous_budget_day(cycle_rows[key], group, displays[key].status, now, day)
            and not group.live_leases
            and (
                any(run.settled_cost_usd is None for run in group.research)
                or any(run.settled_cost_usd is None for run in group.synthesis)
            )
        }
        delta = await history.open(session, account_id, now) if eligible else None
        if delta is not None and not reviewing_history(session):
            # The cycle events, run state and current jobs remain globally
            # stamped. Only research event rows may have changed independently.
            owners = await _event_owners(session, groups, eligible)
            members = {c: frozenset(groups[c].research_ids) for c in eligible}
            if delta.partial and (owners != delta.owners or members != delta.members):
                delta.released.clear()
            delta.owners = owners
            delta.members = members
        reused = delta.released.intersection(eligible) if delta is not None else set()
        if reused:
            history.used.add(mode)
        # The independently checked SDK disposition below still verifies live
        # leases. It never calls _cycle_settled, so do not preload its proofs.
        unknown = {
            run.id
            for key, group in groups.items()
            if key != sdk_release and key not in reused
            for run in group.research
            if run.settled_cost_usd is None
        }
        staged = {
            run.id
            for key, group in groups.items()
            if key != sdk_release
            and key not in reused
            and isinstance(group, _TerminalCycleRuns)
            and group.stage_jobs is not None
            for run in group.research
        }
        from nexus.workbench.history_selectors import history_selectors

        # A missing cross-request witness must not force one-query-per-run
        # expansion inside an otherwise eligible repeatable-read snapshot.
        cold = (
            {key: groups[key] for key in eligible - reused}
            if delta is not None or inputs_supported(session)
            else {}
        )
        # Unsettled synthesis also reads the underlying security outputs.
        # These extra IDs are only lookup hints, never research seal candidates.
        output_runs = unknown | {
            run_id
            for group in cold.values()
            if any(run.settled_cost_usd is None for run in group.synthesis)
            for run_id in group.research_ids
        }
        async with (
            history_selectors(session, cold, output_runs=output_runs),
            history_seal_rows(session, unknown),
            terminal_proof_rows(session, staged, display=bool(cold)),
        ):
            for cycle_row in cycle_rows.values():
                if overflow is not None and current_daily_sec_parses(session) is not scan_owner:
                    return overflow
                if not can_reuse_batch_registrations(session):
                    displays.clear()
                    groups.clear()
                display = displays.get(cycle_row.id) or await _cycle_display(paper, cycle_row.id)
                if reused and (delta is None or not delta.active(session)):
                    raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
                if cycle_row.id == sdk_release:
                    if (
                        current_daily_sec_parses(session) is not scan_owner
                        or display.status != "unavailable"
                        or (cycle_row.id in groups and groups[cycle_row.id].live_leases)
                    ):
                        raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
                    unresolved = False
                else:
                    with history.display(mode, eligible=cycle_row.id in eligible):
                        unresolved = display.status not in _CLOSED or (
                            cycle_row.id not in reused
                            and not await _cycle_settled(
                                session, cycle_row.id, now, groups.get(cycle_row.id)
                            )
                        )
                if not unresolved and delta is not None and cycle_row.id in eligible:
                    delta.released.add(cycle_row.id)
                if overflow is not None and (
                    current_daily_sec_parses(session) is not scan_owner
                    or (unresolved and cycle_row.id in must_close)
                ):
                    return overflow
                # Disposed cycles remain eligible for today/historical display.
                objects.append(
                    ActivityObject(
                        cycle_row.id,
                        cycle_row.decision_time,
                        cycle_row.decision_session == decision_session,
                        unresolved,
                    )
                )
        if reused and (delta is None or not delta.active(session)):
            raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
    selected, selection = choose_activity(objects)
    result.selection = selection
    if selected is None:
        if selection == "ambiguous":
            result.occupancy = "unverified"
            result.reason_code = "WORKBENCH_ACTIVITY_AMBIGUOUS"
            result.portfolio_status = (
                "unavailable" if mode == "research_and_paper" else "not_applicable"
            )
        return result
    result.historical = selection in {"historical", "historical_unresolved"}
    result.occupancy = "unresolved" if selected.unresolved else "not_indicated"
    cycle = None
    if selected.identity in requests:
        row = requests[selected.identity]
        view = views[row.id]
        result.request_id = row.id
        result.requested_at = row.requested_at
        result.status = view.status
        result.reason_code = view.code
        result.trigger = "manual"
        result.cycle_id = view.cycle_id
        if mode == "research_and_paper" and view.cycle_id is None:
            result.portfolio_status = "awaiting_cycle"
        if released[row.id]:
            result.occupancy = "released"
        if view.cycle_id is not None:
            cycle = await session.get(AgentPaperCycleRecord, view.cycle_id)
            if (
                cycle is None
                or cycle.account_id != account_id
                or cycle.created_at > now
                or cycle.decision_time > now
            ):
                raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
        elif view.research is not None:
            with use_manual_rows(inputs.get(row.id)):
                proof = history.delta
                if (
                    mode == "research_and_monitor"
                    and not selected.unresolved
                    and result.historical
                    and proof is not None
                    and row.id in proof.manual
                    and proof.active(session)
                ):
                    history.used.add(mode)
                    result.candidates = await research_candidates(
                        session, row, view, read_at=now, history=proof
                    )
                else:
                    result.candidates = await research_candidates(session, row, view, read_at=now)
    else:
        cycle = cycle_rows[selected.identity]
        result.cycle_id = cycle.id
        result.trigger = "scheduled"
        if cycle.id == sdk_release:
            result.occupancy = "released"
    if cycle is not None:
        selected_display = (
            displays.get(cycle.id)
            if result.trigger == "scheduled" and can_reuse_batch_registrations(session)
            else None
        )
        if selected_display is None:
            selected_display = await _cycle_display(paper, cycle.id)
        result.selected_decision_session = cycle.decision_session
        result.href = f"/decisions/{cycle.id}"
        if result.trigger == "scheduled":
            result.status = selected_display.status
        # Keep rebuilding the visible candidates, outputs, and job statuses.
        # Only already released historical displays can share the much larger
        # verification of their frozen context binding.
        delta = history.delta
        if (
            delta is not None
            and delta.active(session)
            and not selected.unresolved
            and selected_display.status in _CLOSED
            and cycle.decision_time.date() < now.date()
            and (
                cycle.decision_session < day
                or (result.trigger == "scheduled" and cycle.id in delta.released)
            )
            and (
                cycle.id in delta.released
                or result.request_id in delta.manual
                or result.trigger == "scheduled"
                and result.historical
                # SDK dispositions are proved again above on every read.
                # Only their exact historical candidate bindings may be reused.
                and (cycle.id == sdk_release or not reviewing_history(session))
            )
        ):
            if delta.bindings:
                history.used.add(mode)
            with history.display(mode):
                result.candidates = await cycle_candidates(
                    session, cycle, read_at=now, history=delta
                )
        else:
            result.candidates = await cycle_candidates(session, cycle, read_at=now)
        if mode == "research_and_paper":
            code = selected_display.result_code
            # Only fixed code classification, no free-text inference of a no-trade conclusion.
            known = {
                "PORTFOLIO_ASSESSMENT_DEFERRED",
                "NO_ORDER_REQUIRED",
                "PAPER_CYCLE_COMPLETED",
                "RESEARCH_OUTPUT_NOT_ACTIONABLE",
                "RESEARCH_JOBS_PREPARED",
                "PORTFOLIO_DECISION_RECORDED",
            }
            result.portfolio_reason_code = (
                code if code in known else "WORKBENCH_PORTFOLIO_DETAIL_REQUIRED"
            )
            result.portfolio_status = (
                "deferred"
                if code == "PORTFOLIO_ASSESSMENT_DEFERRED"
                else "no_order_required"
                if code == "NO_ORDER_REQUIRED"
                else "recorded"
                if selected_display.decision is not None
                else "unavailable"
                if selected_display.status in {"unavailable", "failed"}
                else "pending"
            )
    if overflow is not None and current_daily_sec_parses(session) is not scan_owner:
        return overflow
    if sdk_release is not None and current_daily_sec_parses(session) is not scan_owner:
        raise ValueError("WORKBENCH_ACTIVITY_UNVERIFIED")
    return result
