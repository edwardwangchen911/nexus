"""Normal manual request admission. No provider/model calls or execution in GET/POST."""

import json
from collections import defaultdict
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from typing import Literal, cast
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.codex_formal_stage import require_formal_stage_model_profile
from nexus.jobs.models import job_input_hash
from nexus.market.current_identity import identity_parse_scope
from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch
from nexus.paper.current_preparation_recovery import PreparationRecoveryView
from nexus.paper.projection import load_paper_projection
from nexus.paper.single_sol_owner import OFF_SESSION_SCOPE, OFF_SESSION_VERSION, binding_for
from nexus.paper.target_service import (
    lock_portfolio_account,
    require_activation_projection_unoccupied,
    require_no_unknown_cancel_requests,
)
from nexus.persistence.models.agents import (
    AgentPortfolioSynthesisRunRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.manual_paper import ManualPaperRequest, ManualPaperRequestEvent
from nexus.persistence.models.paper import AgentPaperCycleEventRecord, AgentPaperCycleRecord
from nexus.persistence.models.runtime import Job, JobLease, WorkerHeartbeat
from nexus.settings import EngineSettings

ManualMode = Literal["research_only", "research_and_paper", "research_and_monitor"]
ManualStatus = Literal["queued", "preparing", "active", "completed", "unavailable", "unknown"]
_TERMINAL = {"completed", "unavailable", "unknown"}
_HISTORY_EVIDENCE_SCOPE = "nexus_account_history_evidence_scope"
_TRANSITIONS = {
    "queued": {"preparing", "unavailable"},
    "preparing": {"active", "unavailable", "unknown"},
    "active": {"completed", "unavailable", "unknown"},
}
_SAFE_CODES = {
    "MANUAL_REQUEST_QUEUED",
    "MANUAL_PREPARATION_STARTED",
    "MANUAL_CYCLE_CREATED",
    "MANUAL_RESEARCH_STARTED",
    "MANUAL_RESEARCH_FINISHED",
    "MANUAL_RESEARCH_COMPLETED",
    "MANUAL_PAPER_COMPLETED",
    "MANUAL_INPUTS_UNAVAILABLE",
    "MANUAL_PREPARATION_CANCELLED",
    "MANUAL_RESULT_UNKNOWN",
}


class ManualRequestInput(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)
    mode: ManualMode


class ResearchMemberView(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    instrument_id: UUID
    run_id: UUID
    job_id: UUID
    status: str
    quality: str | None
    usage_known: bool


class ResearchManifestView(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    manifest_id: UUID
    research_as_of: datetime
    manifest_hash: str
    members: list[ResearchMemberView]
    remote_latest_verified: Literal[False] = False
    execution_locked: Literal[True] = True


class ManualRequestView(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    request_id: UUID
    mode: ManualMode
    requested_at: datetime
    status: ManualStatus
    code: str
    cycle_id: UUID | None
    execution_locked: Literal[True] = True
    research_contract: (
        Literal["research_only_v2", "independent_monitor_research_v1", "single_sol_research_v1"]
        | None
    ) = Field(default=None, exclude_if=lambda value: value is None)
    research: ResearchManifestView | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    preparation_recovery: PreparationRecoveryView | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    preparation_disposition: Literal["unknown_acknowledged"] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    independent_disposition: Literal["unknown_acknowledged", "recheck_required"] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def require_disposition_scope(self) -> "ManualRequestView":
        if self.independent_disposition is not None and (
            (self.mode, self.research_contract)
            not in {
                ("research_and_monitor", "independent_monitor_research_v1"),
                ("research_only", "single_sol_research_v1"),
            }
            or (
                self.research_contract == "single_sol_research_v1"
                and (
                    self.research is None
                    or len(self.research.members) != 1
                    or (
                        self.independent_disposition == "unknown_acknowledged"
                        and (
                            self.research.members[0].status != "failed"
                            or self.research.members[0].usage_known
                        )
                    )
                )
            )
            or self.research is None
            or self.status != "unknown"
            or self.code != "MANUAL_RESULT_UNKNOWN"
            or self.cycle_id is not None
            or self.preparation_disposition is not None
            or self.preparation_recovery is not None
        ):
            raise ValueError("MANUAL_RESULT_UNKNOWN")
        if self.preparation_disposition is not None and (
            self.status != "unknown"
            or self.code != "MANUAL_RESULT_UNKNOWN"
            or self.cycle_id is not None
        ):
            raise ValueError("MANUAL_RESULT_UNKNOWN")
        return self


def manual_request_hash(
    *,
    account_id: UUID,
    batch_id: UUID,
    mode: ManualMode,
    contract_version: int = 1,
    research_profile: dict[str, object] | None = None,
) -> str:
    if (
        contract_version not in {1, 2, 3, 4, 5, 6, OFF_SESSION_VERSION}
        or (contract_version in {3, 6}) != (mode == "research_and_monitor")
        or contract_version in {2, 4, 5, OFF_SESSION_VERSION}
        and mode != "research_only"
    ):
        raise ValueError("MANUAL_REQUEST_INVALID")
    return job_input_hash(
        {
            "contract": {
                1: "manual_paper_v1",
                2: "research_only_v2",
                3: "independent_monitor_research_v1",
                4: "single_sol_research_v1",
                5: "budgeted_single_sol_research_v1",
                6: "single_monitor_sol_once_v1",
                OFF_SESSION_VERSION: OFF_SESSION_SCOPE,
            }[contract_version],
            "account_id": str(account_id),
            "candidate_batch_id": str(batch_id),
            "mode": mode,
            **(
                {"research_profile": research_profile}
                if contract_version in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}
                else {}
            ),
        }
    )


async def read_manual_request(session: AsyncSession, row: ManualPaperRequest) -> ManualRequestView:
    from nexus.workbench.manual_rows import current_manual_rows

    prepared = current_manual_rows(session, row)
    events = (
        prepared.events
        if prepared is not None
        else (
            await session.scalars(
                select(ManualPaperRequestEvent)
                .where(ManualPaperRequestEvent.request_id == row.id)
                .order_by(ManualPaperRequestEvent.sequence)
            )
        ).all()
    )
    if row.contract_version in {4, 5, 6, OFF_SESSION_VERSION}:
        binding_for(row)
    from nexus.paper.independent_history_scope import binding as history_binding

    history_binding(row)
    from nexus.paper.independent_priority import binding as priority_binding

    priority_binding(row)
    if row.mode not in {"research_only", "research_and_paper", "research_and_monitor"}:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    if row.request_hash != manual_request_hash(
        account_id=row.account_id,
        batch_id=row.candidate_batch_id,
        mode=cast(ManualMode, row.mode),
        contract_version=row.contract_version,
        research_profile=row.research_profile,
    ):
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    previous = None
    prior = None
    for sequence, event in enumerate(events, 1):
        _validate_event(row, event, prior)
        if event.sequence != sequence or event.event_hash != _event_hash(row, event, previous):
            raise ValueError("MANUAL_RESULT_UNKNOWN")
        previous = event.event_hash
        prior = event
    if not events:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    if events[-1].cycle_id is not None:
        await _require_manual_cycle_binding(session, row, events[-1].cycle_id)
    research = None
    if row.contract_version in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}:
        from nexus.paper.research_request import read_research_manifest

        research = await read_research_manifest(session, row)
        if events[-1].status in {"active", "completed"} and research is None:
            raise ValueError("MANUAL_RESULT_UNKNOWN")
    return ManualRequestView(
        research_contract=(
            "research_only_v2"
            if row.contract_version == 2
            else "independent_monitor_research_v1"
            if row.contract_version in {3, 6}
            else "single_sol_research_v1"
            if row.contract_version in {4, 5, 6, OFF_SESSION_VERSION}
            else None
        ),
        research=research,
        request_id=row.id,
        mode=cast(ManualMode, row.mode),
        requested_at=row.requested_at,
        status=cast(ManualStatus, events[-1].status),
        code=events[-1].code,
        cycle_id=events[-1].cycle_id,
    )


def _validate_event(
    row: ManualPaperRequest,
    event: ManualPaperRequestEvent,
    prior: ManualPaperRequestEvent | None,
) -> None:
    pure = getattr(row, "contract_version", 1) in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}
    if (
        pure
        and row.mode
        != {
            2: "research_only",
            3: "research_and_monitor",
            4: "research_only",
            5: "research_only",
            6: "research_and_monitor",
            OFF_SESSION_VERSION: "research_only",
        }[row.contract_version]
    ):
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    codes = {
        "queued": {"MANUAL_REQUEST_QUEUED"},
        "preparing": {"MANUAL_PREPARATION_STARTED"},
        "active": {"MANUAL_RESEARCH_STARTED"} if pure else {"MANUAL_CYCLE_CREATED"},
        "completed": {"MANUAL_RESEARCH_FINISHED"}
        if pure
        else {"MANUAL_RESEARCH_COMPLETED"}
        if row.mode == "research_only"
        else {"MANUAL_PAPER_COMPLETED"},
        "unavailable": {"MANUAL_INPUTS_UNAVAILABLE", "MANUAL_PREPARATION_CANCELLED"},
        "unknown": {"MANUAL_RESULT_UNKNOWN"},
    }
    if (
        event.code not in codes.get(event.status, set())
        or event.occurred_at.utcoffset() is None
        or event.occurred_at < row.requested_at
        or (prior is None and (event.status != "queued" or event.cycle_id is not None))
        or (
            prior is not None
            and (
                event.status not in _TRANSITIONS.get(prior.status, set())
                or event.occurred_at < prior.occurred_at
                or (prior.cycle_id is not None and event.cycle_id != prior.cycle_id)
            )
        )
        or (event.status in {"queued", "preparing"} and event.cycle_id is not None)
        or (pure and event.cycle_id is not None)
        or (not pure and event.status in {"active", "completed"} and event.cycle_id is None)
    ):
        raise ValueError("MANUAL_RESULT_UNKNOWN")


def _event_hash(
    row: ManualPaperRequest, event: ManualPaperRequestEvent, previous: str | None
) -> str:
    return job_input_hash(
        {
            "request_id": str(row.id),
            "request_hash": row.request_hash,
            "sequence": event.sequence,
            "status": event.status,
            "code": event.code,
            "cycle_id": None if event.cycle_id is None else str(event.cycle_id),
            "occurred_at": event.occurred_at.isoformat(),
            "previous": previous,
        }
    )


async def _append(
    session: AsyncSession,
    row: ManualPaperRequest,
    *,
    status: ManualStatus,
    code: str,
    at: datetime,
    cycle_id: UUID | None = None,
) -> ManualRequestView:
    await lock_portfolio_account(session, row.account_id)
    await session.scalar(
        select(ManualPaperRequest).where(ManualPaperRequest.id == row.id).with_for_update()
    )
    if code not in _SAFE_CODES:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    prior = await session.scalar(
        select(ManualPaperRequestEvent)
        .where(ManualPaperRequestEvent.request_id == row.id)
        .order_by(ManualPaperRequestEvent.sequence.desc())
        .limit(1)
    )
    if prior is not None and status not in _TRANSITIONS.get(prior.status, set()):
        raise ValueError("MANUAL_REQUEST_TERMINAL_OR_UNKNOWN")
    if prior is None and status != "queued":
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    event = ManualPaperRequestEvent(
        request_id=row.id,
        sequence=1 if prior is None else prior.sequence + 1,
        status=status,
        code=code,
        cycle_id=cycle_id,
        occurred_at=at,
    )
    _validate_event(row, event, prior)
    event.event_hash = _event_hash(row, event, None if prior is None else prior.event_hash)
    session.add(event)
    await session.flush()
    return await read_manual_request(session, row)


async def require_manual_account_available(
    session: AsyncSession,
    *,
    account_id: UUID,
    now: datetime,
    excluding_request_id: UUID | None = None,
    allow_scheduled_completion: bool = False,
    read_only: bool = False,
) -> None:
    from nexus.paper.preparation_unknown_ack import require_acknowledged_native_claims

    # Exactly the target activation lock and projection authority, not a parallel lock system.
    await lock_portfolio_account(session, account_id)
    # Keep the primary request/occupancy diagnostic before its auxiliary claim.
    # Both guards remain required before admitting any new request.
    with account_history_evidence_scope(session):
        await require_manual_account_state_available(
            session,
            account_id=account_id,
            now=now,
            excluding_request_id=excluding_request_id,
            allow_scheduled_completion=allow_scheduled_completion,
            read_only=read_only,
        )
        await require_acknowledged_native_claims(
            session, account_id=account_id, now=now, excluding_request_id=excluding_request_id
        )


async def require_manual_account_state_available(
    session: AsyncSession,
    *,
    account_id: UUID,
    now: datetime,
    excluding_request_id: UUID | None = None,
    allow_scheduled_completion: bool = False,
    read_only: bool = False,
) -> None:
    """Account state gates independent of native claim acceptance checks."""
    await _require_account_state(
        session,
        account_id=account_id,
        now=now,
        excluding_request_id=excluding_request_id,
        allow_scheduled_completion=allow_scheduled_completion,
        read_only=read_only,
    )


@contextmanager
def account_history_evidence_scope(
    session: AsyncSession, *, registration_limit: int = 256
) -> Iterator[None]:
    """Share immutable evidence inputs for one check; retain no admission result."""
    from nexus.agents.research_stages.catalog import stage_catalog_scope
    from nexus.backtest.universe import universe_definition_parse_scope
    from nexus.research.artifact_read_scope import artifact_read_scope
    from nexus.research.durable_sec_index import durable_sec_row_parse_scope
    from nexus.research.identity_sources import identity_source_parse_scope
    from nexus.workbench.evidence_read_scope import evidence_read_scope

    if session.info.get(_HISTORY_EVIDENCE_SCOPE):
        yield
        return
    with (
        stage_catalog_scope(session),
        identity_parse_scope(reuse_active=True),
        identity_source_parse_scope(),
        durable_sec_row_parse_scope(),
        artifact_read_scope(session, max_entries=registration_limit),
        evidence_read_scope(session),
        universe_definition_parse_scope(),
    ):
        session.info[_HISTORY_EVIDENCE_SCOPE] = True
        try:
            yield
        finally:
            session.info.pop(_HISTORY_EVIDENCE_SCOPE, None)


async def _require_account_state(
    session: AsyncSession,
    *,
    account_id: UUID,
    now: datetime,
    excluding_request_id: UUID | None = None,
    allow_scheduled_completion: bool,
    read_only: bool,
    terminal_holds: list[UUID] | None = None,
    _monitor_synthesis_run: UUID | None = None,
    _recovery_history: "RecoveryHistoryReadback | None" = None,
) -> None:
    await lock_portfolio_account(session, account_id)
    from nexus.monitoring.admission import require_monitor_account_available

    with account_history_evidence_scope(session):
        await require_monitor_account_available(session, account_id=account_id, now=now)
        await require_manual_request_history(
            session, account_id=account_id, now=now, excluding_request_id=excluding_request_id
        )
        await require_settled_account_cycle_history(
            session,
            account_id=account_id,
            now=now,
            allow_scheduled_completion=allow_scheduled_completion,
            read_only=read_only,
            _terminal_holds=terminal_holds,
            _monitor_synthesis_run=_monitor_synthesis_run,
            _recovery_history=_recovery_history,
        )
    projection = await load_paper_projection(session, account_id=account_id, as_of=now)
    await require_no_unknown_cancel_requests(session, account_id=account_id, as_of=now)
    await require_activation_projection_unoccupied(
        session, account_id=account_id, projection=projection
    )


async def require_manual_request_history(
    session: AsyncSession,
    *,
    account_id: UUID,
    now: datetime,
    excluding_request_id: UUID | None = None,
) -> None:
    """Shared request-history check; no cycle usage exemption is implied."""
    requests = (
        await session.scalars(
            select(ManualPaperRequest).where(ManualPaperRequest.account_id == account_id)
        )
    ).all()
    for request in requests:
        if request.id == excluding_request_id:
            continue
        view = await read_manual_request(session, request)
        if request.contract_version == 5 or (
            request.contract_version in {3, 4} and view.status == "unknown"
        ):
            from nexus.paper.independent_unknown_acceptance import independent_unknown_accepted

            if await independent_unknown_accepted(session, request, now=now):
                continue
        if (
            request.contract_version in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}
            and view.research is not None
        ):
            from nexus.paper.research_request import require_research_jobs_settled

            await require_research_jobs_settled(session, row=request, view=view.research, now=now)
        if view.code == "MANUAL_PREPARATION_CANCELLED":
            from nexus.paper.current_preparation_recovery import read_preparation_recovery

            recovery = await read_preparation_recovery(session, request)
            if recovery is None or recovery.disposition != "cancelled_before_call":
                raise ValueError("MANUAL_PREPARATION_RECOVERY_BLOCKED")
        if view.status == "unknown":
            from nexus.paper.manual_preparation_close import preparation_closed

            if await preparation_closed(session, request, now=now):
                continue
        if view.status not in _TERMINAL or view.status == "unknown":
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")


async def _require_stopped_manual_monitor_execution(
    session: AsyncSession,
    row: ManualPaperRequest,
    view: ManualRequestView,
    *,
    now: datetime,
    shared_receipt: bool = False,
) -> None:
    """Verify original execution facts. A receipt and authorization are checked separately."""
    from nexus.agents.research_stages.proof import read_terminal_proof
    from nexus.agents.research_stages.public import (
        _require_stopped_terminal,
        _selected_member_settled,
    )
    from nexus.agents.research_stages.routes import _selected_route_row
    from nexus.paper.research_request import require_research_jobs_settled

    invalid = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"
    if (
        row.contract_version not in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}
        or not isinstance(row.research_profile, dict)
        or row.research_profile.get("runtime_mode") != "responses"
        or view.status != "unknown"
        or view.research is None
        or not view.research.members
        or not any(not member.usage_known for member in view.research.members)
    ):
        raise ValueError(invalid)
    # Only the v5 single-member READ ONLY observation can combine both
    # predicates on one fresh terminal. Never carry it into another read,
    # a writable admission, or a mixed/legacy manifest.
    if (
        shared_receipt
        and row.contract_version == 5
        and len(view.research.members) == 1
        and await session.scalar(
            text(
                "SELECT current_setting('transaction_read_only') = 'on' "
                "AND current_setting('transaction_isolation') = 'read committed'"
            )
        )
        is True
    ):
        if not await _selected_member_settled(
            session,
            owner_id=row.id,
            kind="independent",
            member=view.research.members[0],
            now=now,
            allow_unknown_usage=True,
            require_stopped_platform=True,
        ):
            raise ValueError(invalid)
        return
    # Preserve every known member's ordinary settlement check and the full manifest.
    await require_research_jobs_settled(
        session, row=row, view=view.research, now=now, allow_unknown_usage=True
    )
    for member in view.research.members:
        route = await _selected_route_row(session, member.job_id)
        if route is None or not route.get("platform_binding"):
            raise ValueError(invalid)
        proof = await read_terminal_proof(
            session,
            run_id=member.run_id,
            now=now,
            expected_owner=(row.id, "independent"),
            expected_job_id=member.job_id,
        )
        await _require_stopped_terminal(session, row.id, member.usage_known, proof)


def _cycle_research_ids(facts: list[dict[str, object]]) -> set[UUID]:
    run_ids: set[UUID] = set()
    try:
        for fact_ids in facts:
            raw = fact_ids.get("research_run_ids", [])
            if not isinstance(raw, list):
                raise ValueError
            run_ids.update(UUID(str(value)) for value in raw)
    except (ValueError, TypeError):
        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN") from None
    return run_ids


@dataclass(frozen=True)
class _TerminalCycleRuns:
    research_ids: set[UUID]
    research: Sequence[AgentResearchRunRecord]
    synthesis: Sequence[AgentPortfolioSynthesisRunRecord]
    jobs: Sequence[Job]
    live_leases: list[JobLease]
    stage_jobs: Sequence[tuple[Job, bool]] | None


def _settled_terminal_run(run: AgentResearchRunRecord | AgentPortfolioSynthesisRunRecord) -> bool:
    return run.status in {"completed", "failed", "abstained"} and run.settled_cost_usd is not None


def _run_batch_values(
    cycles: dict[UUID, _TerminalCycleRuns],
) -> dict[UUID, tuple[object, ...]]:
    def rows(
        entries: Sequence[
            AgentResearchRunRecord | AgentPortfolioSynthesisRunRecord | Job | JobLease
        ],
    ) -> tuple[tuple[object, ...], ...]:
        return tuple(
            tuple(deepcopy(getattr(row, column.key)) for column in row.__table__.columns)
            for row in sorted(entries, key=lambda row: row.id)
        )

    return {
        cycle_id: (
            frozenset(group.research_ids),
            rows(group.research),
            rows(group.synthesis),
            rows(group.jobs),
            rows(group.live_leases),
            None
            if group.stage_jobs is None
            else (
                rows([job for job, _ in group.stage_jobs]),
                tuple(sorted((job.id, unselected) for job, unselected in group.stage_jobs)),
            ),
        )
        for cycle_id, group in cycles.items()
    }


class RecoveryHistoryReadback:
    """Inputs reused only in the research handoff, rechecked before its commit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._transaction = session.sync_session.get_transaction()
        self._as_of: datetime | None = None
        self._statuses: dict[UUID, str] = {}
        self._facts: dict[UUID, list[str]] = {}
        self._rows: dict[UUID, tuple[object, ...]] = {}

    def can_prefetch(self, count: int) -> bool:
        # Larger histories keep the original page checks after this bound.
        return len(self._rows) + count <= 256

    def remember(
        self,
        now: datetime,
        statuses: dict[UUID, str],
        facts: dict[UUID, list[dict[str, object]]],
        cycles: dict[UUID, _TerminalCycleRuns],
    ) -> None:
        if self._rows.keys() & cycles.keys() or (self._as_of is not None and now != self._as_of):
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
        self._as_of = now
        self._statuses.update({cycle_id: statuses[cycle_id] for cycle_id in cycles})
        self._facts.update(
            {
                cycle_id: sorted(json.dumps(fact, sort_keys=True) for fact in facts[cycle_id])
                for cycle_id in cycles
            }
        )
        self._rows.update(_run_batch_values(cycles))

    async def verify(self, session: AsyncSession, *, account_id: UUID) -> None:
        if not self._rows or self._as_of is None:
            return
        history_rows = (
            AgentPaperCycleRecord,
            AgentPaperCycleEventRecord,
            AgentResearchRunRecord,
            AgentPortfolioSynthesisRunRecord,
            Job,
            JobLease,
        )
        if (
            session is not self._session
            or self._transaction is None
            or session.sync_session.get_transaction() is not self._transaction
            or session.in_nested_transaction()
            or any(
                isinstance(row, history_rows)
                for changes in (session.new, session.dirty, session.deleted)
                for row in changes
            )
            or await session.scalar(text("SHOW transaction_isolation")) != "read committed"
        ):
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
        event = AgentPaperCycleEventRecord
        cycle = AgentPaperCycleRecord
        statuses: dict[UUID, str] = {}
        facts: dict[UUID, list[dict[str, object]]] = defaultdict(list)
        for cycle_id, status, fact_ids in await session.execute(
            select(event.cycle_id, event.to_status, event.fact_ids)
            .join(cycle, cycle.id == event.cycle_id)
            .where(cycle.account_id == account_id, event.cycle_id.in_(self._rows))
            .order_by(event.cycle_id, event.sequence)
        ):
            statuses[cycle_id] = status
            facts[cycle_id].append(fact_ids)
        if (
            statuses != self._statuses
            or {
                cycle_id: sorted(json.dumps(fact, sort_keys=True) for fact in values)
                for cycle_id, values in facts.items()
            }
            != self._facts
        ):
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
        from nexus.agents.research_stages.catalog import stage_catalog_scope

        # Reopen schema inspection after the original evidence scope has closed.
        # Refresh ORM rows from PostgreSQL against independently saved values.
        with stage_catalog_scope(session):
            fresh = await _load_terminal_cycle_runs(
                session, list(self._rows), facts, self._as_of, refresh=True
            )
        if _run_batch_values(fresh) != self._rows:
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")


_RESEARCH_JOB_TYPES = ("agent.research", "agent.paper.research", "agent.portfolio_synthesis")


async def _load_terminal_cycle_runs(
    session: AsyncSession,
    cycle_ids: list[UUID],
    facts: dict[UUID, list[dict[str, object]]],
    now: datetime,
    *,
    refresh: bool = False,
) -> dict[UUID, _TerminalCycleRuns]:
    # Each caller reads its own batch while holding the account lock. Writable
    # activation compares the used inputs again before committing its first beat.
    requested = {cycle_id: _cycle_research_ids(facts[cycle_id]) for cycle_id in cycle_ids}
    research_ids = set().union(*requested.values())
    research = {
        row.id: row
        for row in await session.scalars(
            select(AgentResearchRunRecord)
            .where(AgentResearchRunRecord.id.in_(research_ids))
            .execution_options(populate_existing=refresh)
        )
    }
    synthesis: dict[UUID, list[AgentPortfolioSynthesisRunRecord]] = defaultdict(list)
    for row in await session.scalars(
        select(AgentPortfolioSynthesisRunRecord)
        .where(AgentPortfolioSynthesisRunRecord.cycle_id.in_(cycle_ids))
        .execution_options(populate_existing=refresh)
    ):
        synthesis[row.cycle_id].append(row)
    all_run_ids = research_ids | {row.id for rows in synthesis.values() for row in rows}
    jobs: dict[str, list[Job]] = defaultdict(list)
    from nexus.agents.research_stages.catalog import uses_current_stage_schema
    from nexus.agents.research_stages.public import _terminal_job_without_stage

    stage_jobs: dict[str, list[tuple[Job, bool]]] | None = None
    query = (
        select(Job)
        .where(Job.payload["run_id"].astext.in_([str(run_id) for run_id in all_run_ids]))
        .execution_options(populate_existing=refresh)
    )
    if await uses_current_stage_schema(session):
        # The stage reader checks every job with this run ID, including any
        # unexpected type. Only the legacy occupancy list filters by type.
        stage_jobs = defaultdict(list)
        for job, unselected in await session.execute(
            query.add_columns(_terminal_job_without_stage())
        ):
            key = str(job.payload.get("run_id"))
            stage_jobs[key].append((job, unselected))
            if job.job_type in _RESEARCH_JOB_TYPES:
                jobs[key].append(job)
    else:
        for job in await session.scalars(query.where(Job.job_type.in_(_RESEARCH_JOB_TYPES))):
            jobs[str(job.payload.get("run_id"))].append(job)
    leases: dict[UUID, list[JobLease]] = defaultdict(list)
    for lease in await session.scalars(
        select(JobLease)
        .where(
            JobLease.job_id.in_([job.id for group in jobs.values() for job in group]),
            JobLease.expires_at > now,
        )
        .execution_options(populate_existing=refresh)
    ):
        leases[lease.job_id].append(lease)
    result = {}
    for cycle_id, identities in requested.items():
        members = [research[run_id] for run_id in identities if run_id in research]
        related_run_ids = [row.id for row in members] + [row.id for row in synthesis[cycle_id]]
        related = [job for run_id in related_run_ids for job in jobs[str(run_id)]]
        result[cycle_id] = _TerminalCycleRuns(
            identities,
            members,
            synthesis[cycle_id],
            related,
            [lease for job in related for lease in leases[job.id]],
            (
                [entry for run_id in identities for entry in stage_jobs[str(run_id)]]
                if stage_jobs is not None
                else None
            ),
        )
    return result


async def require_settled_account_cycle_history(
    session: AsyncSession,
    *,
    account_id: UUID,
    now: datetime | None = None,
    allow_scheduled_completion: bool = False,
    read_only: bool = False,
    _terminal_holds: list[UUID] | None = None,
    _monitor_synthesis_run: UUID | None = None,
    _recovery_history: RecoveryHistoryReadback | None = None,
) -> None:
    """Share historical research safety without changing entry scheduling priority."""
    await lock_portfolio_account(session, account_id)
    if now is None:
        now = await _database_now(session)
    latest_status = (
        select(AgentPaperCycleEventRecord.to_status)
        .where(AgentPaperCycleEventRecord.cycle_id == AgentPaperCycleRecord.id)
        .order_by(AgentPaperCycleEventRecord.sequence.desc())
        .limit(1)
        .scalar_subquery()
    )
    cycles = await session.execute(
        select(AgentPaperCycleRecord.id, latest_status).where(
            AgentPaperCycleRecord.account_id == account_id
        )
    )
    terminal_statuses = {"completed", "unavailable", "failed"}
    for page in cycles.partitions(64):
        terminal_facts: dict[UUID, list[dict[str, object]]] = defaultdict(list)
        terminal_runs: dict[UUID, _TerminalCycleRuns] = {}
        if not (session.new or session.dirty or session.deleted):
            closed = [cycle_id for cycle_id, status in page if status in terminal_statuses]
            if closed:
                # The cycle-event triggers forbid mutations and appends after
                # a terminal state. Other evidence is still read per cycle.
                facts = await session.execute(
                    select(
                        AgentPaperCycleEventRecord.cycle_id, AgentPaperCycleEventRecord.fact_ids
                    ).where(AgentPaperCycleEventRecord.cycle_id.in_(closed))
                )
                for cycle_id, fact_ids in facts:
                    terminal_facts[cycle_id].append(fact_ids)
                if read_only and _terminal_holds is not None:
                    terminal_runs = await _load_terminal_cycle_runs(
                        session, closed, terminal_facts, now
                    )
                elif (
                    not read_only
                    and _recovery_history is not None
                    and _recovery_history.can_prefetch(len(closed))
                ):
                    grouped = await _load_terminal_cycle_runs(session, closed, terminal_facts, now)
                    terminal_runs = {
                        cycle_id: group
                        for cycle_id, group in grouped.items()
                        if group.stage_jobs is not None
                        and not group.live_leases
                        and all(map(_settled_terminal_run, group.research))
                        and all(map(_settled_terminal_run, group.synthesis))
                    }
                    if terminal_runs:
                        _recovery_history.remember(
                            now,
                            {cycle_id: status for cycle_id, status in page if status is not None},
                            terminal_facts,
                            terminal_runs,
                        )
        for cycle_id, status in page:
            if status not in terminal_statuses:
                # Scheduled execution has no manual finalization event. Preserve
                # its existing deterministic completion projection without writing
                # history or treating an unfinished manual request as completed.
                if (
                    not allow_scheduled_completion
                    or status != "awaiting_market"
                    or await manual_request_for_cycle(session, cycle_id=cycle_id) is not None
                ):
                    raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
                from nexus.paper.read_service import PaperReadService

                detail = await PaperReadService(session, now).agent_cycle_detail(cycle_id)
                if (
                    detail is None
                    or detail.cycle.status != "completed"
                    or detail.cycle.result_code != "PAPER_CYCLE_COMPLETED"
                ):
                    raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
            await _require_cycle_jobs_settled(
                session,
                cycle_id=cycle_id,
                now=now,
                allow_accepted_synthesis=True,
                read_only=read_only,
                terminal_holds=_terminal_holds,
                _monitor_synthesis_run=_monitor_synthesis_run,
                _terminal_event_facts=terminal_facts.get(cycle_id),
                _terminal_runs=terminal_runs.get(cycle_id),
            )


async def inspect_recovery_terminal_holds(
    session: AsyncSession,
    *,
    account_id: UUID,
    now: datetime,
    read_only: bool,
    _monitor_synthesis_run: UUID | None = None,
    _recovery_history: RecoveryHistoryReadback | None = None,
) -> tuple[UUID, ...]:
    """Classify only a stopped natural execution. This grants no paid permission."""
    from nexus.paper.preparation_unknown_ack import require_acknowledged_native_claims

    if read_only:
        from nexus.paper.manual_host_exit import valid_host_exit

        # READ ONLY still permits the exclusive account lock used by heartbeats.
        # Match recovery admission, using DB transaction time, not the as-of cutoff.
        live = await session.scalar(
            select(WorkerHeartbeat.id)
            .where(
                WorkerHeartbeat.queue == "agent_paper",
                WorkerHeartbeat.seen_at >= func.now() - timedelta(seconds=30),
                ~valid_host_exit(),
            )
            .limit(1)
        )
        if live is not None:
            raise ValueError("AGENT_PAPER_RECOVERY_HOST_PRESENT")
    await lock_portfolio_account(session, account_id)
    holds: list[UUID] = []
    with account_history_evidence_scope(session):
        await _require_account_state(
            session,
            account_id=account_id,
            now=now,
            allow_scheduled_completion=True,
            read_only=read_only,
            terminal_holds=holds,
            _monitor_synthesis_run=_monitor_synthesis_run,
            _recovery_history=_recovery_history,
        )
        await require_acknowledged_native_claims(
            session, account_id=account_id, now=now, excluding_request_id=None, read_only=read_only
        )
    return tuple(holds)


async def admit_manual_request(
    session: AsyncSession,
    *,
    account_id: UUID,
    batch_id: UUID,
    model_config_id: UUID,
    mode: ManualMode,
    idempotency_key: str,
    contract_version: int = 1,
    runtime_mode: str = "codex_sdk",
    daily_limit_usd: Decimal = Decimal("3.00"),
    two_flight: bool = False,
    intent_id: UUID | None = None,
    single_sol_settings: EngineSettings | None = None,
    selected_instrument_id: UUID | None = None,
    expected_intent_hash: str | None = None,
) -> ManualRequestView:
    ManualRequestInput(mode=mode)
    if contract_version in {4, 5, 6, OFF_SESSION_VERSION}:
        if (
            single_sol_settings is None
            or selected_instrument_id is None
            or not expected_intent_hash
            or mode != ("research_and_monitor" if contract_version == 6 else "research_only")
            or two_flight
            or intent_id is not None
            or account_id != single_sol_settings.agent_paper_account_id
            or batch_id != single_sol_settings.agent_paper_candidate_batch_id
            or model_config_id != single_sol_settings.agent_paper_formal_model_config_id
            or daily_limit_usd != single_sol_settings.agent_daily_budget_usd
        ):
            raise ValueError("SINGLE_SOL_REQUEST_BINDING_INVALID")
    elif any(
        x is not None for x in (single_sol_settings, selected_instrument_id, expected_intent_hash)
    ):
        raise ValueError("SINGLE_SOL_REQUEST_BINDING_INVALID")
    if (
        type(two_flight) is not bool
        or two_flight
        and (
            contract_version not in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}
            or mode not in {"research_only", "research_and_monitor"}
        )
    ):
        raise ValueError("MANUAL_REQUEST_INVALID")
    if not idempotency_key.strip() or len(idempotency_key) > 255:
        raise ValueError("MANUAL_REQUEST_INVALID")
    await lock_portfolio_account(session, account_id)
    key_hash = sha256(idempotency_key.encode()).hexdigest()
    from nexus.persistence.models.manual_paper import FormalIntradayIntent

    if intent_id is not None:
        consent = await session.get(FormalIntradayIntent, intent_id)
        if (
            consent is None
            or consent.state != "checking"
            or consent.account_id != account_id
            or mode != "research_and_paper"
            or consent.batch_id != batch_id
            or consent.model_id != model_config_id
            or idempotency_key != str(consent.id)
        ):
            raise ValueError("MANUAL_IDEMPOTENCY_CONFLICT")
        key_hash = consent.key_hash
    elif (
        await session.scalar(
            select(FormalIntradayIntent.id).where(
                FormalIntradayIntent.account_id == account_id,
                FormalIntradayIntent.key_hash == key_hash,
            )
        )
        is not None
    ):
        raise ValueError("MANUAL_IDEMPOTENCY_CONFLICT")
    identity = manual_request_hash(
        account_id=account_id, batch_id=batch_id, mode=mode, contract_version=contract_version
    )
    existing = await session.scalar(
        select(ManualPaperRequest).where(
            ManualPaperRequest.account_id == account_id, ManualPaperRequest.key_hash == key_hash
        )
    )
    if existing is not None:
        if (existing.research_profile or {}).get(
            "historical_exception"
        ) is not None and existing.model_config_id != model_config_id:
            raise ValueError("MANUAL_IDEMPOTENCY_CONFLICT")
        if contract_version in {4, 5, 6, OFF_SESSION_VERSION} and (
            existing.contract_version != contract_version
            or existing.model_config_id != model_config_id
            or binding_for(existing).instrument_id != selected_instrument_id
            or binding_for(existing).intent_hash != expected_intent_hash
        ):
            raise ValueError("MANUAL_IDEMPOTENCY_CONFLICT")
        if existing.request_hash != (
            manual_request_hash(
                account_id=account_id,
                batch_id=batch_id,
                mode=mode,
                contract_version=contract_version,
                research_profile=existing.research_profile,
            )
        ):
            raise ValueError("MANUAL_IDEMPOTENCY_CONFLICT")
        # Read historical receipt before validating today's model/batch/availability.
        return await read_manual_request(session, existing)
    if contract_version == 5:
        from nexus.paper.budgeted_single_sol import require_shared_sol_schema

        await require_shared_sol_schema(session)
    from nexus.agents.research_maintenance import require_research_open

    require_research_open()
    single_sol = None
    if single_sol_settings is not None and selected_instrument_id is not None:
        from nexus.paper.manual_entry import require_configured_manual_host
        from nexus.paper.research_request import database_now
        from nexus.paper.single_sol_research import single_sol_authority

        single_sol = await single_sol_authority(
            session,
            single_sol_settings,
            instrument_id=selected_instrument_id,
            shared_budget=contract_version in {5, 6},
            monitoring=contract_version == 6,
            off_session=contract_version == OFF_SESSION_VERSION,
            initialize_budget=contract_version == OFF_SESSION_VERSION,
        )
        if single_sol.intent_hash != expected_intent_hash:
            raise ValueError("MANUAL_IDEMPOTENCY_CONFLICT")
        await require_configured_manual_host(
            session, single_sol_settings, now=await database_now(session)
        )
    now = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    now = now.astimezone(UTC)
    history = None
    priority = None
    if contract_version == 3:
        from nexus.paper.independent_history_scope import capture, require_capacity

        history = await capture(
            session, account_id=account_id, model_config_id=model_config_id, now=now
        )
        if history is not None:
            priority = await require_capacity(
                session,
                account_id=account_id,
                batch_id=batch_id,
                model_id=model_config_id,
                daily_limit=daily_limit_usd,
                now=now,
                key_hash=key_hash,
            )
    await require_manual_account_available(session, account_id=account_id, now=now)
    batch, _ = await validate_agent_paper_candidate_batch(
        session, batch_id=batch_id, account_id=account_id, as_of=now
    )
    model = await require_formal_stage_model_profile(
        session, model_config_id=model_config_id, now=now
    )
    from nexus.agents.platform_profile import sol_business_model_matches

    platform = sol_business_model_matches(model)
    if platform and (
        runtime_mode != "responses" or contract_version not in {1, 3, 4, 5, 6, OFF_SESSION_VERSION}
    ):
        raise ValueError("MANUAL_CONFIGURATION_UNAVAILABLE")
    if single_sol is not None and (
        not platform or single_sol.instrument_id not in batch.instrument_ids
    ):
        raise ValueError("SINGLE_SOL_REQUEST_BINDING_INVALID")
    if two_flight:
        from nexus.agents.codex_versions import BOUNDED_STAGE_BUDGET_CONFIG_VERSION

        if model.version != BOUNDED_STAGE_BUDGET_CONFIG_VERSION and not platform:
            raise ValueError("MANUAL_CONFIGURATION_UNAVAILABLE")
    profile: dict[str, object] | None = None
    if contract_version in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}:
        from nexus.agents.independent_monitor import ensure_prompts
        from nexus.agents.research_only import ensure_research_only_prompts

        if runtime_mode != ("responses" if platform else "codex_sdk"):
            raise ValueError("MANUAL_CONFIGURATION_UNAVAILABLE")
        prompts = await (
            ensure_prompts(session)
            if contract_version in {3, 6}
            else ensure_research_only_prompts(session)
        )
        profile = {
            "runtime_mode": runtime_mode,
            "daily_limit_usd": format(daily_limit_usd.normalize(), "f"),
            "orchestrator_id": str(prompts["orchestrator"].id),
            "prompt_hashes": {role: prompt.content_hash for role, prompt in prompts.items()},
        }
        if history is not None:
            profile["historical_exception"] = history.model_dump(mode="json")
        if priority is not None:
            profile["budget_priority"] = priority
        if single_sol is not None:
            profile["single_sol"] = single_sol.model_dump(mode="json")
        if two_flight:
            from nexus.agents.research_dispatch import two_flight_policy

            profile["execution_policy"] = two_flight_policy()
        identity = manual_request_hash(
            account_id=account_id,
            batch_id=batch_id,
            mode=mode,
            contract_version=contract_version,
            research_profile=profile,
        )
    row = ManualPaperRequest(
        research_profile=profile,
        contract_version=contract_version,
        account_id=account_id,
        candidate_batch_id=batch_id,
        model_config_id=model.id,
        model_hash=model.config_hash,
        batch_hash=batch.batch_hash,
        mode=mode,
        key_hash=key_hash,
        request_hash=identity,
        requested_at=now,
    )
    if intent_id is not None:
        row.id = intent_id
    session.add(row)
    await session.flush()
    from nexus.paper.independent_priority import consume

    await consume(session, row, now=now)
    return await _append(session, row, status="queued", code="MANUAL_REQUEST_QUEUED", at=now)


async def _legacy_require_cycle_jobs_settled(
    session: AsyncSession,
    *,
    cycle_id: UUID,
    now: datetime,
    require_no_live_lease: bool = True,
    allow_accepted_synthesis: bool = False,
    read_only: bool = False,
    terminal_holds: list[UUID] | None = None,
    _monitor_synthesis_run: UUID | None = None,
    _terminal_event_facts: list[dict[str, object]] | None = None,
    _terminal_runs: _TerminalCycleRuns | None = None,
) -> set[UUID]:
    """A terminal cycle cannot hide a queued job, lease, or unknown model usage."""
    if _terminal_runs is not None:
        run_ids = _terminal_runs.research_ids
        research = _terminal_runs.research
        synthesis = _terminal_runs.synthesis
    else:
        facts = _terminal_event_facts
        if facts is None:
            facts = list(
                await session.scalars(
                    select(AgentPaperCycleEventRecord.fact_ids).where(
                        AgentPaperCycleEventRecord.cycle_id == cycle_id
                    )
                )
            )
        run_ids = _cycle_research_ids(facts)
        research = (
            (
                await session.scalars(
                    select(AgentResearchRunRecord).where(AgentResearchRunRecord.id.in_(run_ids))
                )
            ).all()
            if run_ids
            else []
        )
        synthesis = (
            await session.scalars(
                select(AgentPortfolioSynthesisRunRecord).where(
                    AgentPortfolioSynthesisRunRecord.cycle_id == cycle_id
                )
            )
        ).all()
    runs: list[AgentResearchRunRecord | AgentPortfolioSynthesisRunRecord] = [*research, *synthesis]
    if len(research) != len(run_ids):
        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    for candidate_run in runs:
        if isinstance(candidate_run, AgentPortfolioSynthesisRunRecord):
            from nexus.paper.synthesis_prepared_disposition import prepared_synthesis_disposed
            from nexus.paper.synthesis_usage_acceptance import synthesis_usage_accepted

            if await prepared_synthesis_disposed(
                session, cycle_id=cycle_id, run_id=candidate_run.id, now=now
            ) or await synthesis_usage_accepted(
                session, cycle_id=cycle_id, run_id=candidate_run.id, now=now
            ):
                if not allow_accepted_synthesis:
                    raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
                # Scheduling only; never report financial settlement or output qualification.
                continue

        if _settled_terminal_run(candidate_run):
            continue
        from nexus.paper.history_seal import legacy_research_sealed

        if isinstance(candidate_run, AgentPortfolioSynthesisRunRecord):
            # Only recovery supplies this exact, independently revalidated run.
            # Keep going through the ordinary job/lease/stage checks below.
            if terminal_holds is not None and candidate_run.id == _monitor_synthesis_run:
                continue
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
        if not await legacy_research_sealed(
            session, cycle_id=cycle_id, run_id=candidate_run.id, now=now, read_only=read_only
        ):
            if terminal_holds is not None:
                from nexus.paper.history_seal import prove_recovery_terminal_hold

                await prove_recovery_terminal_hold(
                    session,
                    cycle_id=cycle_id,
                    run_id=candidate_run.id,
                    now=now,
                    read_only=read_only,
                )
                terminal_holds.append(candidate_run.id)
                continue
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    if not runs:
        return run_ids
    if _terminal_runs is not None:
        jobs = _terminal_runs.jobs
    else:
        jobs = (
            await session.scalars(
                select(Job).where(
                    Job.job_type.in_(_RESEARCH_JOB_TYPES),
                    Job.payload["run_id"].as_string().in_([str(run.id) for run in runs]),
                )
            )
        ).all()
    if len(jobs) != len(runs) or any(
        job.status not in {"succeeded", "failed", "skipped", "dead_letter"} for job in jobs
    ):
        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    # Equal totals can hide two Jobs for one Run and none for another. A terminal
    # controller must prove each binding, not merely count terminal consumers.
    for candidate_run in runs:
        bound = [job for job in jobs if job.payload.get("run_id") == str(candidate_run.id)]
        allowed_types = (
            {"agent.research", "agent.paper.research"}
            if isinstance(candidate_run, AgentResearchRunRecord)
            else {"agent.portfolio_synthesis"}
        )
        if (
            len(bound) != 1
            or bound[0].payload != {"run_id": str(candidate_run.id)}
            or bound[0].job_type not in allowed_types
        ):
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    if require_no_live_lease:
        from nexus.jobs.repository import job_lease_consumed

        leases = (
            _terminal_runs.live_leases
            if _terminal_runs is not None
            else list(
                await session.scalars(
                    select(JobLease).where(
                        JobLease.job_id.in_([job.id for job in jobs]), JobLease.expires_at > now
                    )
                )
            )
        )
        jobs_by_id = {job.id: job for job in jobs}
        runs_by_id = {str(run.id): run for run in research}
        for lease in leases:
            job = jobs_by_id[lease.job_id]
            # A successful native finalization can retain its immutable lease
            # audit until expiry. Exact attempt/fence/finish matching proves
            # the lease is consumed, not model usage or cleanup; the original
            # run settlement and shared staged terminal checks remain required.
            if job.status == "succeeded" and await job_lease_consumed(
                session, job=job, lease=lease, now=now
            ):
                continue
            run = runs_by_id.get(str(job.payload.get("run_id")))
            # A freshly finalized cancellation retains its fenced lease audit.
            # Only its exact skipped attempt and untouched zero-cost Run prove
            # the lease is consumed; other unexpired leases remain blocking.
            if (
                job.status != "skipped"
                or job.result_code != "MANUAL_UNUSED_RESEARCH_CANCELLED"
                or job.attempt_count != 1
                or job.manual_retry_count != 0
                or lease.worker_id != f"manual-cancel:{cycle_id}"
                or run is None
                or run.status != "abstained"
                or run.settled_cost_usd != 0
                or run.input_tokens != 0
                or run.output_tokens != 0
                or not await job_lease_consumed(session, job=job, lease=lease, now=now)
            ):
                raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    return run_ids


async def _database_now(session: AsyncSession) -> datetime:
    now = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    return now.astimezone(UTC)


async def close_failed_manual_request(
    session: AsyncSession, *, request_id: UUID, cancel_unused: bool = False
) -> ManualRequestView:
    """Reconcile a persisted native terminal only after all account work is settled."""
    from nexus.paper.agent_cycle_models import CycleStatus, canonical_cycle_event_hash

    row = await session.get(ManualPaperRequest, request_id)
    if row is None:
        raise ValueError("MANUAL_NOT_FOUND")
    await lock_portfolio_account(session, row.account_id)
    view = await read_manual_request(session, row)
    if view.status == "unavailable":
        return view
    if view.status != "active" or view.cycle_id is None:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    await _require_manual_cycle_binding(session, row, view.cycle_id)
    now = await _database_now(session)
    cycle = await session.scalar(
        select(AgentPaperCycleRecord)
        .where(AgentPaperCycleRecord.id == view.cycle_id)
        .with_for_update()
    )
    if cycle is None:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    events = tuple(
        await session.scalars(
            select(AgentPaperCycleEventRecord)
            .where(AgentPaperCycleEventRecord.cycle_id == cycle.id)
            .order_by(AgentPaperCycleEventRecord.sequence)
        )
    )
    prior = None
    for sequence, event in enumerate(events, start=1):
        if (
            event.sequence != sequence
            or event.from_status != prior
            or event.occurred_at > now
            or event.event_hash
            != canonical_cycle_event_hash(
                cycle_id=cycle.id,
                sequence=event.sequence,
                from_status=cast(CycleStatus | None, event.from_status),
                to_status=cast(CycleStatus, event.to_status),
                result_code=event.result_code,
                fact_ids=event.fact_ids,
                occurred_at=event.occurred_at,
            )
        ):
            raise ValueError("MANUAL_RESULT_UNKNOWN")
        prior = event.to_status
    if prior not in {"failed", "unavailable"}:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    if cancel_unused:
        from nexus.paper.manual_cancel import cancel_unused_manual_research

        await cancel_unused_manual_research(session, cycle=cycle, events=events, now=now)
    await require_manual_account_available(
        session, account_id=row.account_id, now=now, excluding_request_id=row.id
    )
    return await record_manual_request_event(
        session, row, status="unavailable", code="MANUAL_INPUTS_UNAVAILABLE"
    )


async def claim_manual_request(
    session: AsyncSession,
    *,
    request_id: UUID,
) -> tuple[ManualRequestView, bool]:
    row = await session.get(ManualPaperRequest, request_id)
    if row is None:
        raise ValueError("MANUAL_REQUEST_INVALID")
    from nexus.paper.host_probe_state import require_host_admitting

    await require_host_admitting(session, row.account_id)
    row = await session.scalar(
        select(ManualPaperRequest).where(ManualPaperRequest.id == request_id).with_for_update()
    )
    assert row is not None
    view = await read_manual_request(session, row)
    if view.status != "queued":
        # Preparing is durable intent, never permission to repeat external work.
        return view, False
    from nexus.agents.research_maintenance import require_research_open

    require_research_open()
    now = await _database_now(session)
    from nexus.paper.independent_history_scope import recheck

    await recheck(session, row, now=now)
    await require_manual_account_available(
        session, account_id=row.account_id, now=now, excluding_request_id=row.id
    )
    batch, _ = await validate_agent_paper_candidate_batch(
        session, batch_id=row.candidate_batch_id, account_id=row.account_id, as_of=now
    )
    model = await require_formal_stage_model_profile(
        session, model_config_id=row.model_config_id, now=now, owner_created_at=row.created_at
    )
    if batch.batch_hash != row.batch_hash or model.config_hash != row.model_hash:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    # Other gates may have waited on locks. Check the frozen intent deadline
    # again immediately before granting the first execution.
    from nexus.persistence.models.manual_paper import FormalIntradayIntent

    if row.mode == "research_and_paper":
        consent = await session.get(FormalIntradayIntent, row.id)
        if consent is not None:
            now = await _database_now(session)
            if (
                consent.state != "converted"
                or consent.request_id != row.id
                or now >= consent.expires_at
            ):
                return await _append(
                    session, row, status="unavailable", code="MANUAL_INPUTS_UNAVAILABLE", at=now
                ), False
    return await _append(
        session, row, status="preparing", code="MANUAL_PREPARATION_STARTED", at=now
    ), True


async def record_manual_request_event(
    session: AsyncSession,
    row: ManualPaperRequest,
    *,
    status: ManualStatus,
    code: str,
    cycle_id: UUID | None = None,
) -> ManualRequestView:
    await lock_portfolio_account(session, row.account_id)
    view = await read_manual_request(session, row)
    if cycle_id is not None:
        await _require_manual_cycle_binding(session, row, cycle_id)
    return await _append(
        session,
        row,
        status=status,
        code=code,
        at=await _database_now(session),
        cycle_id=cycle_id if cycle_id is not None else view.cycle_id,
    )


async def _require_manual_cycle_binding(
    session: AsyncSession,
    row: ManualPaperRequest,
    cycle_id: UUID,
) -> None:
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    first = await session.scalar(
        select(AgentPaperCycleEventRecord).where(
            AgentPaperCycleEventRecord.cycle_id == cycle_id,
            AgentPaperCycleEventRecord.sequence == 1,
        )
    )
    if (
        cycle is None
        or first is None
        or cycle.account_id != row.account_id
        or cycle.candidate_batch_id != row.candidate_batch_id
        or cycle.decision_time < row.requested_at
        or first.fact_ids.get("manual_request_id") != str(row.id)
        or first.fact_ids.get("manual_mode") != row.mode
        or first.fact_ids.get("formal_model_config_id") != str(row.model_config_id)
        or first.fact_ids.get("formal_model_hash") != row.model_hash
    ):
        raise ValueError("MANUAL_RESULT_UNKNOWN")


async def require_preparing_manual_request(
    session: AsyncSession,
    *,
    request_id: UUID,
    account_id: UUID,
    batch_id: UUID | None,
    model_config_id: UUID | None,
    now: datetime,
    execution_id: UUID | None = None,
) -> ManualPaperRequest:
    row = await session.get(ManualPaperRequest, request_id)
    if (
        row is None
        or row.account_id != account_id
        or row.candidate_batch_id != batch_id
        or row.model_config_id != model_config_id
    ):
        raise ValueError("MANUAL_REQUEST_INVALID")
    await lock_portfolio_account(session, account_id)
    view = await read_manual_request(session, row)
    if view.status != "preparing":
        raise ValueError("MANUAL_REQUEST_TERMINAL_OR_UNKNOWN")
    from nexus.paper.current_preparation_recovery import require_preparation_execution

    await require_preparation_execution(session, row, execution_id=execution_id)
    await require_manual_account_available(
        session,
        account_id=account_id,
        now=now,
        excluding_request_id=request_id,
    )
    batch, _ = await validate_agent_paper_candidate_batch(
        session, batch_id=batch_id, account_id=account_id, as_of=now
    )
    model = await require_formal_stage_model_profile(
        session, model_config_id=model_config_id, now=now, owner_created_at=row.created_at
    )
    if batch.batch_hash != row.batch_hash or model.config_hash != row.model_hash:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    return row


async def require_no_running_manual_request(
    session: AsyncSession, *, account_id: UUID, current_trigger_key: str | None = None
) -> None:
    from nexus.paper.preparation_unknown_ack import require_acknowledged_native_claims

    await lock_portfolio_account(session, account_id)
    from nexus.monitoring.admission import require_monitor_account_available

    await require_monitor_account_available(
        session, account_id=account_id, now=await _database_now(session)
    )
    await require_acknowledged_native_claims(
        session,
        account_id=account_id,
        now=await _database_now(session),
        current_trigger_key=current_trigger_key,
    )
    rows = (
        await session.scalars(
            select(ManualPaperRequest).where(ManualPaperRequest.account_id == account_id)
        )
    ).all()
    for row in rows:
        view = await read_manual_request(session, row)
        if view.code == "MANUAL_PREPARATION_CANCELLED":
            from nexus.paper.current_preparation_recovery import read_preparation_recovery

            recovery = await read_preparation_recovery(session, row)
            if recovery is None or recovery.disposition != "cancelled_before_call":
                raise ValueError("MANUAL_PREPARATION_RECOVERY_BLOCKED")
        # A pending click yields to the scheduled entry; started/unknown work never does.
        if row.contract_version == 5 or (
            view.status == "unknown" and row.contract_version in {3, 4}
        ):
            from nexus.paper.independent_unknown_acceptance import independent_unknown_accepted

            if await independent_unknown_accepted(session, row, now=await _database_now(session)):
                continue
        if view.status == "unknown":
            from nexus.paper.manual_preparation_close import preparation_closed

            if await preparation_closed(session, row, now=await _database_now(session)):
                continue
        if view.status in {"preparing", "active", "unknown"}:
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")


async def require_scheduled_account_available(
    session: AsyncSession,
    *,
    account_id: UUID,
    trigger_key: str,
    formal_stage_capacity: bool,
    now: datetime | None = None,
) -> None:
    """Check current occupancy and frozen history in the current admission transaction."""
    from nexus.research.artifact_read_scope import artifact_read_scope
    from nexus.research.identity_sources import identity_source_parse_scope
    from nexus.workbench.evidence_read_scope import evidence_read_scope

    # The same original may back several cycle proofs. Reuse its immutable
    # inputs only while these gates run. Each gate still validates its own state.
    with (
        identity_parse_scope(),
        identity_source_parse_scope(),
        artifact_read_scope(session),
        evidence_read_scope(session),
    ):
        await require_no_running_manual_request(
            session, account_id=account_id, current_trigger_key=trigger_key
        )
        if formal_stage_capacity:
            await require_settled_account_cycle_history(
                session, account_id=account_id, now=now, allow_scheduled_completion=True
            )


async def manual_request_for_cycle(
    session: AsyncSession, *, cycle_id: UUID
) -> ManualPaperRequest | None:
    first = await session.scalar(
        select(AgentPaperCycleEventRecord).where(
            AgentPaperCycleEventRecord.cycle_id == cycle_id,
            AgentPaperCycleEventRecord.sequence == 1,
        )
    )
    if first is None:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    raw = first.fact_ids.get("manual_request_id")
    if raw is None:
        if "manual_mode" in first.fact_ids:
            raise ValueError("MANUAL_RESULT_UNKNOWN")
        return None
    try:
        request_id = UUID(str(raw))
    except (ValueError, TypeError):
        raise ValueError("MANUAL_RESULT_UNKNOWN") from None
    row = await session.get(ManualPaperRequest, request_id)
    if row is None:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    await _require_manual_cycle_binding(session, row, cycle_id)
    view = await read_manual_request(session, row)
    if view.cycle_id != cycle_id:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    return row


async def require_cycle_execution_mode(session: AsyncSession, *, cycle_id: UUID) -> None:
    row = await manual_request_for_cycle(session, cycle_id=cycle_id)
    if row is not None and row.mode == "research_only":
        raise ValueError("MANUAL_RESEARCH_ONLY_EXECUTION_FORBIDDEN")


async def _require_cycle_jobs_settled(
    session: AsyncSession,
    *,
    cycle_id: UUID,
    now: datetime,
    require_no_live_lease: bool = True,
    allow_accepted_synthesis: bool = False,
    read_only: bool = False,
    terminal_holds: list[UUID] | None = None,
    _monitor_synthesis_run: UUID | None = None,
    _terminal_event_facts: list[dict[str, object]] | None = None,
    _terminal_runs: _TerminalCycleRuns | None = None,
) -> None:
    from nexus.agents.research_stages.public import _cycle_settled

    await _cycle_settled(
        session,
        cycle_id=cycle_id,
        now=now,
        require_no_live_lease=require_no_live_lease,
        allow_accepted_synthesis=allow_accepted_synthesis,
        read_only=read_only,
        _terminal_event_facts=_terminal_event_facts,
        **({"_terminal_runs": _terminal_runs} if _terminal_runs is not None else {}),
        **({"terminal_holds": terminal_holds} if terminal_holds is not None else {}),
        **(
            {"_monitor_synthesis_run": _monitor_synthesis_run}
            if _monitor_synthesis_run is not None
            else {}
        ),
    )
