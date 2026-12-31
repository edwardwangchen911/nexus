"""Keep a verified stopped native research failure supervised without granting dispatch."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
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
    ResearchManifestView,
    _require_stopped_manual_monitor_execution,
    account_history_evidence_scope,
    read_manual_request,
)
from nexus.paper.synthesis_usage_acceptance import _require_canonical_audit_event
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import AuditEvent, Job, JobLease

ACTION = "paper.host.manual_unknown_hold"


_FORMAL_FACTS = {
    "agent_paper_cycles": "id=:request",
    "agent_portfolio_synthesis_runs": "cycle_id=:request",
    "research_monitor_increments": "run_id=ANY(:runs) OR job_id=ANY(:jobs)",
    "agent_paper_cycle_events": "cycle_id=:request",
    "idempotency_records": (
        "route='agent-paper-schwab-trigger-v2' "
        "AND response_payload->'result'->>'cycle_id'=cast(cast(:request as uuid) as text)"
    ),
}


async def stopped_formal_failure(
    session: AsyncSession,
    cycle: AgentPaperCycleRecord,
    run_id: UUID,
    job_id: UUID,
    now: datetime,
    *,
    usage_known: bool = False,
) -> None:
    """An already consumed attempt can stop dispatch, never settle money or grant a send."""
    from nexus.agents.research_stages.proof import _read_empty_formal_hold, read_terminal_proof
    from nexus.agents.research_stages.public import _require_stopped_terminal
    from nexus.paper.history_seal import _require_stopped_native_cycle_scope
    from nexus.paper.manual_request import manual_request_for_cycle
    from nexus.paper.synthesis_usage_acceptance import _require_original_scheduled_claim

    if (
        not cycle.execution_locked
        or await manual_request_for_cycle(session, cycle_id=cycle.id) is not None
    ):
        raise ValueError(INVALID)
    await _require_original_scheduled_claim(session, cycle, until=now)
    await _require_stopped_native_cycle_scope(
        session, cycle_id=cycle.id, run_id=run_id, read_only=True
    )
    if not usage_known and await session.scalar(
        text("SELECT evidence='[]'::jsonb FROM research_stage_terminal WHERE run_id=:run"),
        {"run": run_id},
    ):
        await _read_empty_formal_hold(
            session,
            account_id=cycle.account_id,
            cycle_id=cycle.id,
            run_id=run_id,
            job_id=job_id,
            now=now,
        )
        return
    proof = await read_terminal_proof(
        session, run_id=run_id, expected_owner=(cycle.id, "formal"), expected_job_id=job_id, now=now
    )
    await _require_stopped_terminal(session, cycle.id, usage_known, proof)


async def closed_manual_proof(
    session: AsyncSession, *, account_id: UUID, request_id: UUID, now: datetime
) -> str:
    writing = await session.scalar(text("SHOW transaction_read_only")) != "on"
    if writing:
        await session.execute(
            text("SELECT id FROM research_stage_scope WHERE id=:id FOR SHARE NOWAIT"),
            {"id": request_id},
        )
    cycle = await session.get(AgentPaperCycleRecord, request_id)
    filters = FACT_FILTERS
    if cycle is None:
        row = await load_independent_request(session, request_id=request_id, account_id=account_id)
        if row.contract_version != 5 or row.mode != "research_only":
            raise ValueError(INVALID)
        view = await read_manual_request(session, row)
        await _require_stopped_manual_monitor_execution(session, row, view, now=now)
        assert view.research is not None
        manifest = view.research
    else:
        from nexus.ops.agent_paper_loop import _read_portfolio_security_job
        from nexus.paper.agent_cycle import CycleStatus, _events, canonical_cycle_event_hash
        from nexus.paper.manual_request import _locked_admission_inputs

        if (
            cycle.account_id != account_id
            or cycle.candidate_batch_id is None
            or await session.scalar(
                text("""
            SELECT EXISTS(SELECT FROM manual_paper_requests WHERE id=:cycle)
                OR EXISTS(SELECT FROM agent_portfolio_synthesis_runs WHERE cycle_id=:cycle)
                OR research_stage_inflight(:cycle)<>0
            """),
                {"cycle": request_id},
            )
            is not False
        ):
            raise ValueError(INVALID)
        events = await _events(session, cycle.id)
        states: list[CycleStatus] = ["prepared", "researching", "unavailable"]
        if (
            [e.to_status for e in events] != states
            or events[-1].result_code != "RESEARCH_OUTPUT_NOT_ACTIONABLE"
            or events[-1].fact_ids.get("unused_research_cleanup_code")
            != "UNUSED_RESEARCH_CLEANUP_CHECKED"
        ):
            raise ValueError(INVALID)
        for seq, e in enumerate(events, 1):
            if (
                e.sequence != seq
                or e.from_status != (events[seq - 2].to_status if seq > 1 else None)
                or e.occurred_at > now
                or e.event_hash
                != canonical_cycle_event_hash(
                    cycle_id=cycle.id,
                    sequence=seq,
                    from_status=states[seq - 2] if seq > 1 else None,
                    to_status=states[seq - 1],
                    result_code=e.result_code,
                    fact_ids=e.fact_ids,
                    occurred_at=e.occurred_at,
                )
            ):
                raise ValueError(INVALID)
        with (
            _locked_admission_inputs(session)
            if writing
            else account_history_evidence_scope(session)
        ):
            _, manifest, _ = await _read_portfolio_security_job(session, cycle)
            unknown = False
            for member in manifest.members:
                # A failed member may have settled earlier stages. Settlement proves
                # usage, not a completed research result.
                if member.status == "failed":
                    await stopped_formal_failure(
                        session,
                        cycle,
                        member.run_id,
                        member.job_id,
                        now,
                        usage_known=member.usage_known,
                    )
                    unknown |= not member.usage_known
                else:
                    from nexus.agents.research_stages.closed_formal import (
                        read_closed_formal_execution,
                    )

                    await read_closed_formal_execution(
                        session,
                        account_id=account_id,
                        cycle_id=cycle.id,
                        run_id=member.run_id,
                        job_id=member.job_id,
                        now=now,
                    )
            if not unknown:
                raise ValueError(INVALID)
        filters = {**FACT_FILTERS, **_FORMAL_FACTS}

    return await _fact_digest(session, account_id, request_id, manifest, filters)


async def _fact_digest(
    session: AsyncSession,
    account_id: UUID,
    request_id: UUID,
    manifest: ResearchManifestView,
    filters: dict[str, str],
) -> str:
    params = {
        "request": request_id,
        "runs": [m.run_id for m in manifest.members],
        "run_strings": [str(m.run_id) for m in manifest.members],
        "jobs": [m.job_id for m in manifest.members],
    }
    facts = {}
    for table, predicate in filters.items():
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


@asynccontextmanager
async def _proof_snapshot(session: AsyncSession) -> AsyncIterator[None]:
    from nexus.agents.paper_context import verified_paper_context_scope
    from nexus.market.current_identity import identity_parse_scope
    from nexus.monitoring.filing_content import filing_text_parse_scope
    from nexus.workbench.snapshot_rows import snapshot_rows

    await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
    with (
        identity_parse_scope(reuse_active=True, reuse_cover_parses=True),
        filing_text_parse_scope(),
        account_history_evidence_scope(session, registration_limit=512),
    ):
        async with (
            verified_paper_context_scope(
                session,
                reuse_native_semantics=True,
                batch_cycle_members=True,
                reuse_daily_sec_parses=True,
            ),
            snapshot_rows(session),
        ):
            yield


async def _confirm(
    factory: async_sessionmaker[AsyncSession], account_id: UUID, expected: ManualUnknownResearchHold
) -> ManualUnknownResearchHold:
    async with factory.begin() as session, _proof_snapshot(session):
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
    from nexus.paper.research_request import database_now

    # Historical evidence can expand earlier monitor batches. Do that work in
    # a snapshot, then bind the exact execution facts under the write fences.
    # No capture is permitted until _confirm repeats the full proof after commit.
    original = None
    async with factory() as reader, _proof_snapshot(reader):
        if await reader.get(AgentPaperCycleRecord, request_id) is not None:
            original = await closed_manual_proof(
                reader,
                account_id=account_id,
                request_id=request_id,
                now=await database_now(reader),
            )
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
            filters = FACT_FILTERS if original is None else {**FACT_FILTERS, **_FORMAL_FACTS}
            await session.execute(
                text("LOCK TABLE " + ", ".join(filters) + " IN SHARE MODE NOWAIT")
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
            if original is None:
                proof = await closed_manual_proof(
                    session, account_id=account_id, request_id=request_id, now=now
                )
            else:
                from nexus.ops.agent_paper_loop import _read_portfolio_security_job

                cycle = await session.get(AgentPaperCycleRecord, request_id)
                if (
                    cycle is None
                    or cycle.account_id != account_id
                    or await session.scalar(
                        text("SELECT research_stage_inflight(:cycle)"), {"cycle": request_id}
                    )
                    != 0
                ):
                    raise ValueError(INVALID)
                _, manifest, _ = await _read_portfolio_security_job(session, cycle)
                proof = await _fact_digest(session, account_id, request_id, manifest, filters)
                if proof != original:
                    raise ValueError(INVALID)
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
