"""Keep a verified stopped native manual failure supervised without granting dispatch."""

import asyncio
from datetime import datetime
from pathlib import Path
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.jobs.repository import job_lease_consumed
from nexus.paper.host_probe_state import (
    INVALID,
    MANUAL_UNKNOWN_SCHEMA,
    ManualUnknownResearchHold,
    ResearchOnlyState,
    _actor,
    _require_bark_publication_fence,
    _store_state,
    _verified_host,
    latest_probe_state,
    verify_research_only_binding,
)
from nexus.paper.independent_unknown_proof import FACT_FILTERS, load_independent_request
from nexus.paper.manual_request import (
    _require_stopped_manual_monitor_execution,
    read_manual_request,
)
from nexus.paper.synthesis_usage_acceptance import _require_canonical_audit_event
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.runtime import AuditEvent, Job, JobLease

ACTION = "paper.host.manual_unknown_hold"


async def closed_manual_proof(
    session: AsyncSession, *, account_id: UUID, request_id: UUID, now: datetime
) -> str:
    if await session.scalar(text("SHOW transaction_read_only")) != "on":
        await session.execute(
            text("SELECT id FROM research_stage_scope WHERE id=:id FOR SHARE NOWAIT"),
            {"id": request_id},
        )
    row = await load_independent_request(session, request_id=request_id, account_id=account_id)
    if row.contract_version != 5 or row.mode != "research_only":
        raise ValueError(INVALID)
    view = await read_manual_request(session, row)
    await _require_stopped_manual_monitor_execution(session, row, view, now=now)
    assert view.research is not None
    params = {
        "request": request_id,
        "runs": [m.run_id for m in view.research.members],
        "run_strings": [str(m.run_id) for m in view.research.members],
        "jobs": [m.job_id for m in view.research.members],
    }
    facts = {}
    for table, predicate in FACT_FILTERS.items():
        rows = sorted(
            await session.scalars(
                text(f"SELECT to_jsonb(t)::text FROM {table} t WHERE {predicate}"), params
            )
        )
        facts[table] = job_input_hash({"rows": rows})
    return job_input_hash({"account": str(account_id), "request": str(request_id), "facts": facts})


async def require_manual_hold_audit(
    session: AsyncSession,
    account_id: UUID,
    state: ManualUnknownResearchHold,
    *,
    recheck: bool = False,
) -> None:
    events = tuple(
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.actor_id == _actor(account_id),
                AuditEvent.action == ACTION,
                AuditEvent.payload["state"]["operation_id"].astext == state.operation_id,
            )
            .limit(2)
            .execution_options(populate_existing=True)
        )
    )
    if len(events) != 1:
        raise ValueError(INVALID)
    event = events[0]
    if (
        event.schema_version != MANUAL_UNKNOWN_SCHEMA
        or event.payload != {"state": state.model_dump(mode="json")}
        or event.occurred_at != datetime.fromisoformat(state.recorded_at)
    ):
        raise ValueError(INVALID)
    await _require_canonical_audit_event(session, event)
    if recheck:
        now = await _verified_host(
            session,
            worker=state.worker,
            started=datetime.fromisoformat(state.started),
            version=state.version,
        )
        if (
            await closed_manual_proof(
                session, account_id=account_id, request_id=UUID(state.request_id), now=now
            )
            != state.proof_hash
        ):
            raise ValueError(INVALID)


async def _confirm(
    factory: async_sessionmaker[AsyncSession], account_id: UUID, expected: ManualUnknownResearchHold
) -> ManualUnknownResearchHold:
    async with factory.begin() as session:
        await session.execute(text("SET TRANSACTION READ ONLY"))
        if await latest_probe_state(session, account_id) != expected:
            raise ValueError(INVALID)
        await verify_research_only_binding(session, expected)
        await require_manual_hold_audit(session, account_id, expected, recheck=True)
    return expected


async def publish_manual_unknown_hold(
    factory: async_sessionmaker[AsyncSession],
    *,
    account_id: UUID,
    request_id: UUID,
    operation_id: UUID,
    worker: str,
    repo_root: Path,
) -> ManualUnknownResearchHold:
    from nexus.ops.monitor_probe_idle import require_monitor_probe_idle
    from nexus.paper.current_preparation_acceptance import require_no_live_research_runs

    expected = None
    try:
        async with asyncio.timeout(5), factory.begin() as session:
            await lock_portfolio_account(session, account_id)
            old = await latest_probe_state(session, account_id)
            if (
                type(old) is not ResearchOnlyState
                or old.consecutive
                or old.pause_outcome is not None
                or old.operation_id != str(operation_id)
                or old.worker != worker
            ):
                raise ValueError(INVALID)
            await verify_research_only_binding(session, old)
            # Fence late inserts as well as updates; never wait while holding these facts.
            await session.execute(
                text("LOCK TABLE " + ", ".join(FACT_FILTERS) + " IN SHARE MODE NOWAIT")
            )
            if await session.scalar(
                text(
                    "SELECT EXISTS(SELECT FROM manual_paper_requests r "
                    "LEFT JOIN LATERAL (SELECT status FROM manual_paper_request_events "
                    "WHERE request_id=r.id ORDER BY sequence DESC LIMIT 1) e ON true "
                    "WHERE r.account_id=:account AND r.id<>:request "
                    "AND (e.status IS NULL OR e.status IN ('queued','preparing','active')))"
                ),
                {"account": account_id, "request": request_id},
            ):
                raise ValueError(INVALID)
            now = await _verified_host(
                session,
                worker=worker,
                started=datetime.fromisoformat(old.started),
                version=old.version,
            )
            if await session.scalar(
                text("SELECT EXISTS(SELECT FROM jobs WHERE status IN ('queued','running'))")
            ):
                raise ValueError(INVALID)
            for job, lease in await session.execute(
                select(Job, JobLease)
                .join(JobLease, Job.id == JobLease.job_id)
                .where(JobLease.expires_at > now)
            ):
                if not await job_lease_consumed(session, job=job, lease=lease, now=now):
                    raise ValueError(INVALID)
            await require_no_live_research_runs(session, now=now)
            proof = await closed_manual_proof(
                session, account_id=account_id, request_id=request_id, now=now
            )
            await require_monitor_probe_idle(
                session,
                account_id,
                continuation_repo_root=repo_root,
                accept_historical_capture_close=True,
                accept_quiesced_captures=True,
            )
            await _require_bark_publication_fence(session)
            recorded = await _verified_host(
                session,
                worker=worker,
                started=datetime.fromisoformat(old.started),
                version=old.version,
            )
            candidate = ManualUnknownResearchHold.model_validate(
                {
                    **old.model_dump(),
                    "reason": "MANUAL_RESEARCH_CLOSED_UNKNOWN",
                    "stage": "manual_unknown",
                    "consecutive": 1,
                    "total": old.total + 1,
                    "stage_ms": 0,
                    "elapsed_ms": 0,
                    "request_id": str(request_id),
                    "recorded_at": recorded.isoformat(),
                    "proof_hash": proof,
                }
            )
            await _store_state(
                session, account_id, candidate, MANUAL_UNKNOWN_SCHEMA, same=True, expected=old
            )
            await append_audit_event(
                session,
                actor_id=_actor(account_id),
                action=ACTION,
                schema_version=MANUAL_UNKNOWN_SCHEMA,
                occurred_at=recorded,
                payload={"state": candidate.model_dump(mode="json")},
            )
            await session.flush()
            expected = candidate
    except (SQLAlchemyError, OSError, TimeoutError, RuntimeError, ValueError):
        if expected is None:
            raise
    # A lost commit acknowledgement is not a failed write or permission to retry.
    return await _confirm(factory, account_id, expected)
