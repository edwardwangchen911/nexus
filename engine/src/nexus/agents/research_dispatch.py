"""One foreground request's bounded slots and final SDK submission barrier."""

import asyncio
import json
import logging
import sys
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import monotonic_ns
from typing import cast as type_cast
from uuid import UUID

from sqlalchemy.engine import Connection, NestedTransaction
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction

from nexus.agents.codex_sdk import CodexInvocationError
from nexus.agents.responses_budget import UsageSnapshot
from nexus.jobs.repository import ClaimedJob
from nexus.paper.manual_request import ManualMode, ResearchManifestView, ResearchMemberView
from nexus.persistence.models.manual_paper import ManualPaperRequest

_LEGACY_LIMIT = 2


def two_flight_policy() -> dict[str, object]:
    return {
        "version": "research_two_flight_v1",
        "max_in_flight": _LEGACY_LIMIT,
        "dispatch_order": "manifest_order",
        "first_failure": "stop_at_stage_boundary",
    }


def manifest_policy() -> dict[str, object]:
    return {
        **two_flight_policy(),
        "version": "research_manifest_v2",
        "max_in_flight": "member_count",
    }


def formal_dispatch_by_count(facts: dict[str, object]) -> bool:
    if "execution_policy" not in facts:
        return False
    if facts["execution_policy"] != manifest_policy():
        raise ValueError("RESEARCH_DISPATCH_INVALID")
    return True


def uses_dispatch(profile: dict[str, object] | None) -> bool:
    from nexus.jobs.models import job_input_hash

    if profile is None:
        return False
    if not isinstance(profile, dict):
        raise ValueError("MANUAL_CONFIGURATION_UNAVAILABLE")
    if "execution_policy" not in profile:
        return False
    policy = profile["execution_policy"]
    if (
        not isinstance(policy, dict)
        or job_input_hash(policy)
        not in {job_input_hash(two_flight_policy()), job_input_hash(manifest_policy())}
        or policy == manifest_policy()
        and profile.get("runtime_mode") != "responses"
    ):
        raise ValueError("MANUAL_CONFIGURATION_UNAVAILABLE")
    return True


@dataclass
class ResearchDispatch:
    request_id: UUID
    manifest: ResearchManifestView
    # The default preserves requests frozen under research_two_flight_v1.
    by_manifest: bool = False
    formal: bool = False
    formal_by_count: bool = False
    stopped: bool = False
    active: dict[UUID, asyncio.Event] = field(default_factory=dict)
    claims: dict[UUID, ClaimedJob] = field(default_factory=dict)
    sequence: int = 0
    first_error: BaseException | None = None
    first_failure_run: UUID | None = None

    def trace(
        self, event: str, run_id: UUID, *, code: str | None = None, stage: str | None = None
    ) -> None:
        self.sequence += 1
        row: dict[str, object] = {
            "event": event,
            "sequence": self.sequence,
            "monotonic_ns": monotonic_ns(),
            "request_id": str(self.request_id),
            "run_id": str(run_id),
        }
        if code is not None:
            row["code"] = code
        if stage in {"research", "critique", "synthesis"}:
            row["stage"] = stage
        logging.getLogger("nexus.research_dispatch").info(json.dumps(row))

    def stop(self, run_id: UUID, error: BaseException | None = None) -> None:
        if not self.stopped:
            self.first_error = error
            self.first_failure_run = run_id
            code = (
                error.reason
                if isinstance(error, CodexInvocationError)
                else "RESEARCH_EXECUTION_FAILED"
            )
            self.stopped = True
            self.trace("first_failure", run_id, code=code)
        elif self.first_error is None and error is not None and run_id == self.first_failure_run:
            self.first_error = error
            code = (
                error.reason
                if isinstance(error, CodexInvocationError)
                else "RESEARCH_EXECUTION_FAILED"
            )
            self.trace("first_failure_cause", run_id, code=code)

    @property
    def limit(self) -> int:
        if self.by_manifest and (not self.formal or self.formal_by_count):
            return len(self.manifest.members)
        return _LEGACY_LIMIT

    @property
    def claim_members(self) -> list[ResearchMemberView]:
        # Never reclaim a completed sibling or start after a failed member.
        if not self.formal:
            return self.manifest.members
        if (
            not self.by_manifest
            or not 1 <= len(self.manifest.members) <= 5
            or any(m.status not in {"queued", "succeeded"} for m in self.manifest.members)
        ):
            return []
        return [m for m in self.manifest.members if m.status == "queued"][: self.limit]

    def start(self, run_id: UUID) -> None:
        if self.stopped or len(self.active) >= self.limit or run_id in self.active:
            raise ValueError("RESEARCH_DISPATCH_INVALID")
        if run_id not in {m.run_id for m in self.manifest.members}:
            raise ValueError("RESEARCH_DISPATCH_INVALID")
        self.active[run_id] = asyncio.Event()
        self.trace("slot_acquired", run_id)

    def bind_claim(self, run_id: UUID, claim: ClaimedJob) -> None:
        member = next((m for m in self.manifest.members if m.run_id == run_id), None)
        if run_id not in self.active or member is None or member.job_id != claim.job_id:
            raise ValueError("RESEARCH_DISPATCH_INVALID")
        if run_id in self.claims and self.claims[run_id] != claim:
            raise ValueError("RESEARCH_DISPATCH_INVALID")
        self.claims[run_id] = claim
        self.active[run_id].set()

    def guard(self) -> None:
        if self.stopped:
            raise CodexInvocationError(
                "CODEX_RESEARCH_STOPPED", usage=UsageSnapshot(), provider_call_started=False
            )


_DISPATCH: ContextVar[ResearchDispatch | None] = ContextVar("research_dispatch", default=None)
_RUN: ContextVar[UUID | None] = ContextVar("research_dispatch_run", default=None)
_BUDGET_CHECKPOINT_RELEASE: ContextVar[NestedTransaction | None] = ContextVar(
    "research_budget_checkpoint_release", default=None
)


def current_dispatch(run_id: UUID | None = None) -> ResearchDispatch | None:
    state = _DISPATCH.get()
    selected = _RUN.get()
    if state is None or selected not in state.active or run_id not in (None, selected):
        return None
    return state


def stop_current_dispatch(error: BaseException | None = None) -> None:
    state = current_dispatch()
    if state is not None:
        run_id = _RUN.get()
        assert run_id is not None
        state.stop(run_id, error)


async def release_checked_budget_savepoint(
    session: AsyncSession, checkpoint: AsyncSessionTransaction
) -> None:
    """Roll back the completed legacy budget check to release just its locks."""
    if current_dispatch() is None:
        await checkpoint.rollback()
        return

    try:
        connection = (await session.connection()).sync_connection
        if connection is None:
            raise ValueError("BUDGET_CHECKPOINT_ROLLBACK_UNCONFIRMED")
        nested = connection.get_nested_transaction()
        if (
            session.get_nested_transaction() is not checkpoint
            or nested is None
            or not nested.is_active
            or connection.invalidated
        ):
            raise ValueError("BUDGET_CHECKPOINT_ROLLBACK_UNCONFIRMED")
        token = _BUDGET_CHECKPOINT_RELEASE.set(nested)
        try:
            await checkpoint.rollback()
        finally:
            _BUDGET_CHECKPOINT_RELEASE.reset(token)
        if nested.is_active or connection.invalidated or not connection.in_transaction():
            raise ValueError("BUDGET_CHECKPOINT_ROLLBACK_UNCONFIRMED")
    except BaseException as error:
        stop_current_dispatch(error)
        raise


@asynccontextmanager
async def dispatch_failure_boundary(session: AsyncSession | None = None) -> AsyncIterator[None]:
    """Stop before body cleanup and SQLAlchemy's internal rollback I/O."""
    from sqlalchemy import event

    state, run_id = current_dispatch(), _RUN.get()
    engine = session.get_bind() if session is not None and state is not None else None

    def before_rollback(*_: object) -> None:
        if current_dispatch(run_id) is state:
            stop_current_dispatch(sys.exc_info()[1])

    def before_savepoint_rollback(connection: Connection, *_: object) -> None:
        expected = _BUDGET_CHECKPOINT_RELEASE.get()
        if expected is None or connection.get_nested_transaction() is not expected:
            before_rollback()

    if engine is not None:
        event.listen(engine, "rollback", before_rollback)
        event.listen(engine, "rollback_savepoint", before_savepoint_rollback)
    try:
        yield
    except BaseException as error:
        stop_current_dispatch(error)
        raise
    finally:
        if engine is not None:
            event.remove(engine, "rollback", before_rollback)
            event.remove(engine, "rollback_savepoint", before_savepoint_rollback)


@contextmanager
def dispatch_member(state: ResearchDispatch, run_id: UUID) -> Iterator[None]:
    token = _DISPATCH.set(state)
    run_token = _RUN.set(run_id)
    try:
        yield
    finally:
        _RUN.reset(run_token)
        _DISPATCH.reset(token)


async def require_dispatch_pool(
    session: AsyncSession,
    request: ManualPaperRequest,
    selected_run_id: UUID,
) -> tuple[ResearchManifestView, set[UUID]]:
    """Read brothers without taking their handler locks; never grants a claim."""
    from nexus.paper.manual_request import manual_request_hash, read_manual_request

    invalid = "RESEARCH_ONLY_POOL_BINDING_INVALID"
    state = current_dispatch(selected_run_id)
    receipt = await read_manual_request(session, request)
    manifest = receipt.research
    if (
        manifest is None
        or state is None
        or state.formal
        or state.manifest.manifest_id != manifest.manifest_id
        or state.manifest.research_as_of != manifest.research_as_of
        or [(m.instrument_id, m.run_id, m.job_id) for m in state.manifest.members]
        != [(m.instrument_id, m.run_id, m.job_id) for m in manifest.members]
        or state.request_id != request.id
        or state.manifest.manifest_hash != manifest.manifest_hash
        or request.research_profile is None
        or state.by_manifest
        != (request.research_profile.get("execution_policy") == manifest_policy())
        or receipt.status != "active"
        or request.mode not in {"research_only", "research_and_monitor"}
        or request.request_hash
        != manual_request_hash(
            account_id=request.account_id,
            batch_id=request.candidate_batch_id,
            mode=type_cast(ManualMode, request.mode),
            contract_version=request.contract_version,
            research_profile=request.research_profile,
        )
    ):
        raise ValueError(invalid)
    return manifest, await require_dispatch_members(session, state, selected_run_id)


async def require_dispatch_members(
    session: AsyncSession, state: ResearchDispatch, selected_run_id: UUID
) -> set[UUID]:
    from sqlalchemy import String, cast, select

    from nexus.paper.research_request import database_now
    from nexus.persistence.models.agents import AgentResearchRunRecord
    from nexus.persistence.models.runtime import Job, JobAttempt, JobLease

    invalid = "RESEARCH_DISPATCH_INVALID" if state.formal else "RESEARCH_ONLY_POOL_BINDING_INVALID"
    manifest = state.manifest
    state.guard()
    now = await database_now(session)
    # One MVCC statement: a brother may commit between two separate table reads.
    rows = (
        await session.execute(
            select(Job, AgentResearchRunRecord, JobLease, JobAttempt)
            .join(
                AgentResearchRunRecord,
                Job.payload["run_id"].astext == cast(AgentResearchRunRecord.id, String),
            )
            .outerjoin(JobLease, JobLease.job_id == Job.id)
            .outerjoin(JobAttempt, (JobAttempt.job_id == Job.id) & (JobAttempt.attempt_no == 1))
            .where(Job.id.in_([m.job_id for m in manifest.members]))
            .execution_options(populate_existing=True)
        )
    ).all()
    state.guard()
    if len(rows) != len(manifest.members):
        raise ValueError(invalid)
    expected = {m.job_id: m for m in manifest.members}
    running = set()
    for job, run, lease, attempt in rows:
        if (
            job.id not in expected
            or expected[job.id].run_id != run.id
            or (
                state.formal
                and (
                    expected[job.id].instrument_id != run.instrument_id
                    or (not state.claims and expected[job.id].status != job.status)
                )
            )
            or job.max_attempts != 1
            or job.manual_retry_count != 0
            or run.retry_count != 0
        ):
            raise ValueError(invalid)
        if (
            job.status == "queued"
            and job.attempt_count == 0
            and run.status == "prepared"
            and run.settled_cost_usd is None
        ):
            continue
        if (
            job.status == "succeeded"
            and run.status == "completed"
            and run.settled_cost_usd is not None
        ):
            continue
        claim = state.claims.get(run.id)
        if (
            job.status != "running"
            or job.attempt_count != 1
            or job.finished_at is not None
            or claim is None
            or claim.job_id != job.id
            or claim.attempt_no != 1
            or run.id not in state.active
            or run.status not in {"prepared", "running"}
            or run.settled_cost_usd is not None
        ):
            raise ValueError(invalid)
        if (
            lease is None
            or attempt is None
            or attempt.outcome != "running"
            or attempt.finished_at is not None
            or attempt.lease_token != claim.lease_token
            or attempt.fence_token != claim.fence_token
            or attempt.worker_id != claim.worker_id
            or lease.lease_token != claim.lease_token
            or lease.fence_token != claim.fence_token
            or lease.worker_id != claim.worker_id
            or lease.expires_at <= now
        ):
            raise ValueError(invalid)
        if run.id != selected_run_id:
            running.add(run.id)
    return running


@contextmanager
def sdk_submission_trace(stage: str) -> Iterator[None]:
    state, run_id = current_dispatch(), _RUN.get()
    if state is not None and run_id is not None:
        state.trace("sdk_submitted", run_id, stage=stage)
    try:
        yield
    finally:
        if state is not None and run_id is not None:
            state.trace("sdk_returned", run_id, stage=stage)


@contextmanager
def dispatch_trace_output() -> Iterator[None]:
    """CLI-only safe diagnostics; no account facts, prompts or SDK identities."""
    logger = logging.getLogger("nexus.research_dispatch")
    handler = logging.StreamHandler()
    previous_level, previous_propagate = logger.level, logger.propagate
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    try:
        yield
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous_level)
        logger.propagate = previous_propagate
        handler.close()
