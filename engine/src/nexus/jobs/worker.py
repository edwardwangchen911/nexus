"""One-tick generic worker with strict registry and fenced finalization."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from datetime import datetime
from math import ceil
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.agents.budget import ResearchAccountingBusy
from nexus.agents.codex_versions import BOUNDED_STAGE_BUDGET_CONFIG_VERSION
from nexus.agents.research_timing import observe_claim
from nexus.jobs.errors import RetryableJobError, UnsafeJobError
from nexus.jobs.models import QueueName
from nexus.jobs.registry import (
    JobHandlerContext,
    JobHandlerSpec,
    JobRegistry,
    job_payload_is_safe,
)
from nexus.jobs.repository import (
    ClaimedJob,
    JobCompletion,
    LeaseLostError,
    LockedJobGuard,
    claim_next_job,
    dead_letter_job,
    execute_and_finalize_job,
    fail_job,
    reclaim_expired_jobs,
    upsert_worker_heartbeat,
)

Clock = Callable[[], datetime]
PreclaimGuard = Callable[[AsyncSession], Awaitable[None]]


def _authority_matches(claim: ClaimedJob, spec: JobHandlerSpec) -> bool:
    return (
        claim.schema_version == spec.schema_version
        and claim.queue == spec.queue.value
        and claim.priority == spec.priority
        and claim.retry_policy == spec.retry_policy.value
        and claim.max_attempts == spec.max_attempts
    )


async def _dead_letter(
    factory: async_sessionmaker[AsyncSession],
    *,
    claim: ClaimedJob,
    now: datetime,
    error_code: str,
) -> None:
    try:
        async with factory() as session, session.begin():
            await dead_letter_job(
                session,
                claim=claim,
                now=now,
                error_code=error_code,
            )
    except LeaseLostError:
        return


async def _fail(
    factory: async_sessionmaker[AsyncSession],
    *,
    claim: ClaimedJob,
    now: datetime,
    error_code: str,
) -> None:
    try:
        async with factory() as session, session.begin():
            await fail_job(
                session,
                claim=claim,
                now=now,
                error_code=error_code,
                retry_delay_seconds=min(2**claim.attempt_no, 60),
            )
    except LeaseLostError:
        return


async def run_job_worker_once(
    factory: async_sessionmaker[AsyncSession],
    *,
    registry: JobRegistry,
    queue: QueueName,
    worker_id: str,
    worker_started_at: datetime,
    process_version: str,
    migration_head: str,
    clock: Clock,
    claim_registered_only: bool = False,
    preclaim_guard: PreclaimGuard | None = None,
    job_ids: tuple[UUID, ...] | None = None,
    locked_job_guard: LockedJobGuard | None = None,
    research_executor: Callable[..., Awaitable[object]] | None = None,
) -> bool:
    """Heartbeat, reclaim, claim, and terminalize at most one durable Job."""
    from nexus.agents.research_maintenance import require_research_open

    if any(str(spec.job_type).startswith("agent.") for spec in registry.specs):
        require_research_open()
    # Freeze one scope for both operations, including when an untyped caller
    # supplied a mutable sequence. None retains the existing queue-wide mode.
    job_ids = None if job_ids is None else tuple(job_ids)
    if locked_job_guard is not None and (job_ids is None or len(job_ids) != 1):
        raise ValueError("LOCKED_JOB_GUARD_REQUIRES_EXACT_SCOPE")
    profiles = {spec.research_budget_profile for spec in registry.specs}
    research_budget_profile = next(iter(profiles)) if len(profiles) == 1 else None
    if any(profile is not None for profile in profiles) and (
        len(registry.specs) != 1
        or research_budget_profile is None
        or locked_job_guard is None
        or job_ids is None
        or len(job_ids) != 1
    ):
        raise ValueError("RESEARCH_BUDGET_PROFILE_REQUIRES_LOCKED_SCOPE")
    # Preserve the normal 60s lease; a bounded research handler needs its full
    # runtime plus the same 15s margin before another worker may reclaim it.
    lease_seconds = max(
        60,
        ceil(
            max(
                (spec.timeout_seconds for spec in registry.specs if spec.queue is queue),
                default=45,
            )
        )
        + 15,
    )
    loop = asyncio.get_running_loop()
    from nexus.agents.research_dispatch import dispatch_failure_boundary

    async with (
        factory() as session,
        dispatch_failure_boundary(session),
        session.begin(),
        dispatch_failure_boundary(),
    ):
        if preclaim_guard is not None:
            await preclaim_guard(session)
        # Preparation has not claimed a Job yet. Anchor its lease to the actual
        # claim, so validating a complete candidate pool cannot consume it.
        claim_started_at = loop.time()
        claim_time = clock()
        await upsert_worker_heartbeat(
            session,
            queue=queue,
            worker_id=worker_id,
            process_version=process_version,
            migration_head=migration_head,
            started_at=worker_started_at,
            seen_at=claim_time,
        )
        job_types = tuple(sorted(registry.job_types)) if claim_registered_only else None
        if locked_job_guard is None:
            # GENERAL is shared with dedicated executors. A registered-only
            # consumer must not expire attempts it cannot claim.
            await reclaim_expired_jobs(
                session,
                queue=queue,
                now=claim_time,
                job_ids=job_ids,
                job_types=job_types if queue is QueueName.GENERAL else None,
            )
        # Qualification is a first-claim path, not a recovery operation. Do not
        # mutate an existing expired attempt before its authority is qualified.
        # Established recovery callers retain the original unguarded behavior.
        claim = await claim_next_job(
            session,
            queue=queue,
            worker_id=worker_id,
            now=claim_time,
            lease_seconds=lease_seconds,
            job_types=job_types,
            job_ids=job_ids,
            locked_job_guard=locked_job_guard,
            research_budget_profile=research_budget_profile,
        )
    if claim is None:
        return False
    return await execute_claimed_job(
        factory,
        registry=registry,
        clock=clock,
        claim=claim,
        claim_started_at=claim_started_at,
        research_budget_profile=research_budget_profile,
        research_executor=research_executor,
    )


async def execute_claimed_job(
    factory: async_sessionmaker[AsyncSession],
    *,
    registry: JobRegistry,
    clock: Clock,
    claim: ClaimedJob,
    claim_started_at: float,
    research_budget_profile: str | None,
    research_executor: Callable[..., Awaitable[object]] | None,
) -> bool:
    """Consume a committed claim under its original monotonic deadline."""
    from nexus.agents.research_dispatch import dispatch_failure_boundary, stop_current_dispatch

    loop = asyncio.get_running_loop()
    if not claim.dependencies_satisfied:
        try:
            async with factory() as session, session.begin():
                await execute_and_finalize_job(
                    session,
                    claim=claim,
                    checked_at=clock(),
                    execute=lambda _: _dependency_skip(claim, clock),
                )
        except LeaseLostError:
            pass
        return True
    spec = registry.resolve(claim.job_type)
    if spec is None:
        await _dead_letter(
            factory,
            claim=claim,
            now=clock(),
            error_code="HANDLER_UNREGISTERED",
        )
        return True
    if not _authority_matches(claim, spec):
        await _dead_letter(
            factory,
            claim=claim,
            now=clock(),
            error_code="HANDLER_AUTHORITY_MISMATCH",
        )
        return True
    if not job_payload_is_safe(claim.payload):
        await _dead_letter(
            factory,
            claim=claim,
            now=clock(),
            error_code="HANDLER_PAYLOAD_UNSAFE",
        )
        return True
    try:
        payload = spec.payload_model.model_validate_json(
            json.dumps(claim.payload, separators=(",", ":")),
            strict=True,
        )
    except ValidationError:
        await _dead_letter(
            factory,
            claim=claim,
            now=clock(),
            error_code="HANDLER_PAYLOAD_INVALID",
        )
        return True

    handler_deadline = (
        claim_started_at
        if research_budget_profile == BOUNDED_STAGE_BUDGET_CONFIG_VERSION
        else loop.time()
    ) + spec.timeout_seconds

    async def execute(target_session: AsyncSession) -> JobCompletion:
        context = JobHandlerContext(
            session=target_session,
            claim=claim,
            payload=payload,
            _clock=clock,
            _monotonic_deadline=handler_deadline,
        )
        result = await spec.handler(context)
        if (
            research_budget_profile == BOUNDED_STAGE_BUDGET_CONFIG_VERSION
            and loop.time() >= handler_deadline
        ):
            raise TimeoutError
        return JobCompletion(
            outcome=result.outcome,
            result_code=result.result_code,
            finished_at=clock(),
            error_code=result.error_code,
        )

    if research_executor is not None:
        try:
            async with asyncio.timeout_at(handler_deadline):
                if loop.time() >= handler_deadline:
                    raise TimeoutError
                with observe_claim(claim_started_at):
                    await research_executor(claim=claim, clock=clock, execute=execute)
        except BaseException as error:
            stop_current_dispatch(error)
            raise
        return True
    try:
        async with asyncio.timeout_at(handler_deadline):
            if loop.time() >= handler_deadline:
                raise TimeoutError
            async with (
                factory() as session,
                dispatch_failure_boundary(session),
                session.begin(),
                dispatch_failure_boundary(),
            ):
                await execute_and_finalize_job(
                    session,
                    claim=claim,
                    checked_at=clock(),
                    execute=execute,
                )
    except TimeoutError:
        stop_current_dispatch()
        await _fail(
            factory,
            claim=claim,
            now=clock(),
            error_code="HANDLER_TIMEOUT",
        )
    except ResearchAccountingBusy as error:
        # The handler's owning transaction has exited. Keep its exact claim and
        # reservation for readback/recovery; generic failure can schedule retry.
        stop_current_dispatch(error)
        raise
    except RetryableJobError as error:
        stop_current_dispatch()
        await _fail(
            factory,
            claim=claim,
            now=clock(),
            error_code=error.error_code,
        )
    except UnsafeJobError as error:
        stop_current_dispatch()
        await _dead_letter(
            factory,
            claim=claim,
            now=clock(),
            error_code=error.error_code,
        )
    except LeaseLostError:
        stop_current_dispatch()
    except Exception:
        stop_current_dispatch()
        await _fail(
            factory,
            claim=claim,
            now=clock(),
            error_code="HANDLER_FAILED",
        )
    return True


async def _dependency_skip(claim: ClaimedJob, clock: Clock) -> JobCompletion:
    return JobCompletion(
        outcome="skipped",
        result_code=claim.dependency_result_code or "DEPENDENCY_NOT_SATISFIED",
        finished_at=clock(),
    )
