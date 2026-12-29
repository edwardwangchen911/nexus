"""Public consumers share the formal terminal proof and retain native eligibility policy."""

from typing import Any
from uuid import UUID

from sqlalchemy import ColumnElement, column, select, table, text
from sqlalchemy.ext.asyncio import async_sessionmaker

from nexus.agents.research_stages.catalog import uses_current_stage_schema
from nexus.agents.research_stages.proof import TerminalProof, read_terminal_proof
from nexus.agents.research_stages.proof_rows import member_rows, unstaged_route
from nexus.agents.research_stages.protocol import ProtocolRejected
from nexus.agents.research_stages.routes import owner, selected_route
from nexus.jobs.models import JobStatus
from nexus.monitoring import admission
from nexus.ops.pending_probe import probe_terminal_proof_step
from nexus.paper import (
    history_seal,
    manual_cancel,
    manual_request,
    research_orphan,
    research_orphan_proof,
    research_request,
)
from nexus.persistence.models.monitoring import MonitorTrigger
from nexus.persistence.models.runtime import Job

_STAGE_ROUTE = table("research_stage_route", column("job_id"), schema="public")


def _terminal_job_without_stage() -> ColumnElement[bool]:
    # The route can only be inserted for a newly prepared, queued job.
    # Selected and nonterminal jobs still need the normal closeout reader.
    has_route = select(_STAGE_ROUTE.c.job_id).where(_STAGE_ROUTE.c.job_id == Job.id).exists()
    return ~has_route & Job.status.in_(
        (JobStatus.SUCCEEDED, JobStatus.SKIPPED, JobStatus.FAILED, JobStatus.DEAD_LETTER)
    )


async def _zero_call_increment(session: Any, *, run_id: Any, now: Any) -> bool:
    from nexus.monitoring.preclaim import preclaim_rejection_qualified
    from nexus.persistence.models.agents import AgentResearchRunRecord

    if (
        not await uses_current_stage_schema(session)
        and await session.scalar(text("SELECT to_regclass('research_stage_route')")) is None
    ):
        return False
    run = await session.get(AgentResearchRunRecord, run_id)
    if run is None or not await preclaim_rejection_qualified(session, run=run, now=now):
        return False
    row = (
        (
            await session.execute(
                text(
                    "SELECT r.scope_id,s.stopped FROM research_stage_route r "
                    "JOIN research_stage_scope s ON s.id=r.scope_id "
                    "WHERE r.run_id=:run AND r.kind='increment'"
                ),
                {"run": run_id},
            )
        )
        .mappings()
        .one_or_none()
    )
    return bool(
        row is not None
        and row["stopped"]
        and not await session.scalar(
            text("SELECT 1 FROM research_stage_member WHERE run_id=:run"), {"run": run_id}
        )
    )


async def _member_available(session: Any, *, member: Any, now: Any, scheduled: bool = False) -> Any:
    if await _zero_call_increment(session, run_id=member.run_id, now=now):
        return await admission._legacy_require_monitor_member_available(
            session, member=member, now=now
        )
    from nexus.monitoring.original_occupancy import accepted

    try:
        # This one proof already establishes a native increment with no
        # authorizations. The normal terminal reader necessarily rejects that
        # shape after decoding the original research, so only other members
        # and an inapplicable disposition need to enter that reader.
        if await accepted(session, run_id=member.run_id, account_id=member.account_id, now=now):
            return
        from nexus.paper.recovery_history_inputs import pinned_inputs_active

        if scheduled and pinned_inputs_active(session):
            from nexus.agents.research_stages.proof import _read_terminal_proof

            proof = await _read_terminal_proof(
                session,
                run_id=member.run_id,
                now=now,
                closed_increment=member,
                expected_owner=(member.id, "increment"),
                expected_job_id=member.job_id,
            )
        else:
            proof = await read_terminal_proof(session, run_id=member.run_id, now=now)
    except (ProtocolRejected, ValueError) as error:
        from nexus.monitoring.original_occupancy import BLOCKED

        if isinstance(error, ProtocolRejected) or str(error) == BLOCKED:
            raise ValueError("MONITOR_ACCOUNT_BUSY_OR_UNKNOWN") from None
        raise
    if proof is None:
        return await admission._legacy_require_monitor_member_available(
            session, member=member, now=now
        )
    trigger = await session.get(MonitorTrigger, member.trigger_id)
    if (
        not proof.known
        or not proof.budget_settled
        or not proof.cleanup_confirmed
        or trigger is None
        or (trigger.status not in {"completed", "failed"})
    ):
        raise ValueError("MONITOR_ACCOUNT_BUSY_OR_UNKNOWN")


async def _finished(session: Any, **kwargs: Any) -> Any:
    if await _zero_call_increment(session, run_id=kwargs["run"].id, now=kwargs["now"]):
        return True
    try:
        proof = await read_terminal_proof(session, run_id=kwargs["run"].id, now=kwargs["now"])
    except ProtocolRejected:
        return False
    if proof is None:
        return await admission._legacy_monitor_job_finished(session, **kwargs)
    return proof.cleanup_confirmed and (not proof.known or proof.budget_settled)


async def _lock_orphans(session: Any, *, run_ids: Any, now: Any) -> Any:
    if await session.scalar(text("SELECT to_regclass('research_stage_scope')")) is not None:
        await session.execute(
            text(
                "SELECT s.id FROM research_stage_scope s JOIN research_stage_member m ON "
                "m.scope_id=s.id WHERE m.run_id=ANY(:runs) ORDER BY s.id FOR UPDATE OF s"
            ),
            {"runs": list(run_ids)},
        )
    return await research_orphan._legacy_lock_research_orphan_rows(
        session, run_ids=run_ids, now=now
    )


async def _close_orphan(session: Any, **binding: Any) -> Any:
    from nexus.agents.research_stages.protocol import StagedProtocol
    from nexus.jobs.repository import ClaimedJob

    job, lease = (binding["job"], binding["lease"])
    run_id = UUID(job.payload["run_id"])
    if await session.scalar(text("SELECT to_regclass('research_stage_member')")) is None:
        return await research_orphan._legacy_close_research_orphan(session, **binding)
    member = await session.scalar(
        text("SELECT 1 FROM research_stage_member WHERE run_id=:run"), {"run": run_id}
    )
    if member is None:
        if await session.scalar(
            text("SELECT to_regclass('research_stage_route')")
        ) is not None and await session.scalar(
            text("SELECT 1 FROM research_stage_route WHERE run_id=:run"), {"run": run_id}
        ):
            raise ProtocolRejected("STAGED_RECOVERY_EVIDENCE_REQUIRED")
        return await research_orphan._legacy_close_research_orphan(session, **binding)
    run, attempt = await research_orphan._require_research_orphan_binding(session, **binding)
    route = await selected_route(session, job.id)
    scope, kind = await owner(session, run, job)
    if kind != "increment" and route is None:
        raise ProtocolRejected("STAGED_RECOVERY_EVIDENCE_REQUIRED")
    stored_scope = await session.scalar(
        text("SELECT scope_id FROM research_stage_member WHERE run_id=:run"), {"run": run.id}
    )
    if scope != stored_scope:
        raise ProtocolRejected("STAGED_TERMINAL_PROOF_INVALID")
    claim = ClaimedJob(
        job_id=job.id,
        job_type=job.job_type,
        schema_version=job.schema_version,
        payload=job.payload,
        queue=job.queue,
        priority=job.priority,
        retry_policy=job.retry_policy,
        max_attempts=job.max_attempts,
        effective_at=job.effective_at,
        expires_at=lease.expires_at,
        version=job.version,
        dependencies_satisfied=False,
        dependency_result_code=None,
        attempt_no=attempt.attempt_no,
        worker_id=lease.worker_id,
        lease_token=lease.lease_token,
        fence_token=lease.fence_token,
    )
    await StagedProtocol(async_sessionmaker(bind=session.bind)).close_in_transaction(
        session, claim, now=binding["now"], orphan=True
    )


async def _expired_proof(session: Any, **kwargs: Any) -> Any:
    proof = await read_terminal_proof(session, run_id=kwargs["run"].id, now=kwargs["now"])
    if proof is None:
        return await research_orphan_proof._legacy_require_expired_research_proof(session, **kwargs)
    if proof.known or not proof.cleanup_confirmed or not proof.orphan:
        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    from nexus.persistence.models.agents import (
        AgentDailyBudgetReservationRecord,
        AgentResearchRunRecord,
    )
    from nexus.persistence.models.runtime import JobAttempt, JobLease

    # The reader establishes the persisted proof, while this interface also
    # validates the caller's exact component set, as its legacy contract did.
    persisted_run = await session.get(AgentResearchRunRecord, proof.run_id)
    for name, model, predicate in (
        (
            "reservation",
            AgentDailyBudgetReservationRecord,
            AgentDailyBudgetReservationRecord.run_id == proof.run_id,
        ),
        ("job", Job, Job.payload["run_id"].astext == str(proof.run_id)),
        ("attempt", JobAttempt, JobAttempt.job_id == kwargs["job"].id),
        ("lease", JobLease, JobLease.job_id == kwargs["job"].id),
    ):
        values = tuple(await session.scalars(select(model).where(predicate)))
        if len(values) != 1 or any(
            getattr(kwargs[name], column.key) != getattr(values[0], column.key)
            for column in model.__table__.columns
        ):
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    await research_orphan_proof._legacy_require_expired_research_proof(
        session,
        **kwargs,
        _verified_stage_usage=(persisted_run.input_tokens, persisted_run.output_tokens),
    )


async def _history_proof(session: Any, **kwargs: Any) -> Any:
    from nexus.jobs.models import job_input_hash

    native, proof = await history_seal._legacy_proof(session, **kwargs)
    # This read-only session can use the proof just validated for these exact
    # facts. Retain the second observation during writable closeout.
    if not (
        kwargs.get("read_only", False) and history_seal.terminal_proof_read_session.get() is session
    ):
        if kwargs.get("_empty_monitor_account") is not None:
            # Repeat the same owner, scope and absence checks on writable closeout.
            if (native, proof) != await history_seal._legacy_proof(session, **kwargs):
                raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
        else:
            proof = await read_terminal_proof(session, run_id=kwargs["run_id"], now=kwargs["now"])
    if proof is None:
        return native
    empty = kwargs.get("_empty_monitor_account") is not None
    if (
        proof.known
        or (empty and not proof.empty_authorizations)
        or (not empty and not proof.cleanup_confirmed)
    ):
        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    return {
        **native,
        "staged_protocol": "research-stages-v1",
        "stage_chain_hash": proof.evidence_hash,
        "cleanup_hash": proof.cleanup_hash,
        "fact_hash": job_input_hash(
            {
                "native_fact_hash": native["fact_hash"],
                "stage_chain_hash": proof.evidence_hash,
                "cleanup_hash": proof.cleanup_hash,
                "protocol": "research-stages-v1",
                "run_id": str(proof.run_id),
            }
        ),
    }


async def _research_settled(
    session: Any,
    *,
    row: Any,
    view: Any,
    now: Any,
    allow_unknown_usage: Any = False,
    close_empty_unknown: bool = False,
) -> Any:
    # finish_research_request already holds the scope fence via orphan recovery.
    # The independent opt-in is never forwarded by acceptance or admission.
    historical = []
    for member in view.members:
        # The formal proof validates the consumed fence and cleanup separately
        # from usage. A retained, unexpired lease must not prevent recording an
        # unknown outcome; it still cannot grant next-round admission.
        if not await _selected_member_settled(
            session,
            owner_id=row.id,
            kind="independent",
            member=member,
            now=now,
            allow_unknown_usage=allow_unknown_usage,
            close_empty_unknown=close_empty_unknown,
        ):
            historical.append(member)
    if historical:
        await research_request._legacy_require_research_jobs_settled(
            session,
            row=row,
            view=view.model_copy(update={"members": historical}),
            now=now,
            allow_unknown_usage=allow_unknown_usage,
        )


async def _selected_member_settled(
    session: Any,
    *,
    owner_id: Any,
    kind: Any,
    member: Any,
    now: Any,
    allow_unknown_usage: Any,
    close_empty_unknown: bool = False,
    require_stopped_platform: bool = False,
) -> bool:
    """Return false for an unselected member, otherwise require its native closeout."""
    from nexus.agents.research_stages.routes import (
        VERSION,
        _selected_route_row,
        _validate_selected_route,
    )
    from nexus.paper.recovery_history_inputs import pinned_inputs_active
    from nexus.paper.research_failure import require_unused_research_member_closed

    probe_terminal_proof_step("member_route")
    # Resolve the original route facts first. Staged members validate their
    # owner once in the canonical proof, with these caller constraints intact.
    joined_read = kind == "independent" and (
        research_request.pending_manifest_active(session) or pinned_inputs_active(session)
    )
    route = (
        await _selected_route_row(session, member.job_id, with_member=True)
        if joined_read
        else await _selected_route_row(session, member.job_id)
    )
    if route is None:
        return False
    if (
        route["kind"] != kind
        or route["scope_id"] != owner_id
        or route["run_id"] != member.run_id
        or route["job_id"] != member.job_id
        or route["version"] != VERSION
    ):
        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    adjacent = False
    if joined_read and type(route.get("member_present")) is bool:
        # No intervening await: the live binding and exact member predicate
        # came from one statement. Keep all owner and disposition checks.
        adjacent = not route["member_present"]
        staged = None if adjacent else 1
    elif member_rows(session, member.run_id) is not None:
        staged = 1
    elif unstaged_route(session, member.run_id) is not None:
        # No intervening await after fetching this exact job's live route.
        # Owner and unused-member validation still run below.
        adjacent = True
        staged = None
    else:
        staged = await session.scalar(
            text("SELECT 1 FROM research_stage_member WHERE run_id=:run"), {"run": member.run_id}
        )
    if require_stopped_platform:
        # The stopped-platform consumer needs a real terminal. Uncalled and
        # unused dispositions cannot establish this stricter condition.
        if staged is None or kind != "independent" or close_empty_unknown:
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
        # The live joined query already checked the platform binding and
        # member together. No await separates that observation from this
        # predicate. All other paths keep the independent reload.
        if not (
            joined_read
            and route.get("member_present") is True
            and (research_request.pending_manifest_active(session) or pinned_inputs_active(session))
        ):
            route = await _selected_route_row(session, member.job_id)
        if route is None or not route.get("platform_binding"):
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    if staged is None:
        # No terminal proof follows this path: keep the full legacy route
        # qualification before any unused/uncalled disposition.
        route = (
            await _validate_selected_route(session, route, member.job_id)
            if adjacent
            else await selected_route(session, member.job_id)
        )
        if route is None or route["kind"] != kind or route["scope_id"] != owner_id:
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
        job = await session.get(Job, member.job_id)
        if job.result_code == "AGENT_ABSTAINED":
            from nexus.paper.research_failure import require_claimed_uncalled_research_closed

            if not await session.scalar(
                text("SELECT stopped FROM research_stage_scope WHERE id=:scope"),
                {"scope": route["scope_id"]},
            ):
                raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
            await require_claimed_uncalled_research_closed(
                session, run_id=member.run_id, job_id=member.job_id, now=now
            )
            return True
        await require_unused_research_member_closed(
            session, owner_id=owner_id, member=member, now=now
        )
        return True
    try:
        proof = await read_terminal_proof(
            session,
            run_id=member.run_id,
            now=now,
            close_empty_unknown=close_empty_unknown and allow_unknown_usage,
            expected_owner=(owner_id, kind),
            expected_job_id=member.job_id,
        )
    except ProtocolRejected:
        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN") from None
    probe_terminal_proof_step("member_disposition")
    if (
        proof is None
        or (
            not proof.cleanup_confirmed
            and not (
                close_empty_unknown
                and allow_unknown_usage
                and proof.empty_authorizations
                and not proof.known
                and not proof.budget_settled
            )
        )
        or (proof.known and not proof.budget_settled)
        or (not allow_unknown_usage and (not proof.known))
    ):
        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    if require_stopped_platform:
        await _require_stopped_terminal(session, owner_id, member.usage_known, proof)
    return True


async def _require_stopped_terminal(
    session: Any, owner_id: UUID, usage_known: bool, proof: TerminalProof | None
) -> None:
    if (
        proof is None
        or proof.known != usage_known
        or proof.budget_settled != usage_known
        or not proof.cleanup_confirmed
        or proof.empty_authorizations
        or proof.orphan
        or await session.scalar(
            text("SELECT stopped FROM research_stage_scope WHERE id=:scope"),
            {"scope": owner_id},
        )
        is not True
    ):
        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")


async def _cycle_settled(session: Any, **kwargs: Any) -> Any:
    execution_account = kwargs.pop("_closed_execution_account", None)
    holds = kwargs.get("terminal_holds")
    start = len(holds) if holds is not None else 0
    sealed: set[UUID] = set()
    run_ids = await manual_request._legacy_require_cycle_jobs_settled(
        session, _sealed_runs=sealed, **kwargs
    )
    monitor_holds = (
        holds[start:]
        if execution_account is not None
        and holds is not None
        and kwargs.get("_sdk_monitor_account") == execution_account
        else ()
    )
    if not run_ids:
        return
    current = await uses_current_stage_schema(session)
    if (
        not current
        and await session.scalar(text("SELECT to_regclass('research_stage_route')")) is None
    ):
        return
    from types import SimpleNamespace

    query = select(Job).where(Job.payload["run_id"].astext.in_([str(run_id) for run_id in run_ids]))
    prefetched = kwargs.get("_terminal_runs")
    if current and prefetched is not None and prefetched.stage_jobs is not None:
        rows = prefetched.stage_jobs
    elif current:
        rows = await session.execute(query.add_columns(_terminal_job_without_stage()))
    else:
        rows = [(job, False) for job in await session.scalars(query)]
    by_run: dict[str, list[tuple[Job, bool]]] = {}
    for job, closed_without_route in rows:
        by_run.setdefault(str(job.payload["run_id"]), []).append((job, closed_without_route))
    for run_id in run_ids:
        matched = by_run.get(str(run_id), [])
        if len(matched) != 1:
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
        job, closed_without_route = matched[0]
        if job.status == JobStatus.FAILED and await history_seal._empty_stopped_terminal(
            session, cycle_id=kwargs["cycle_id"], run_id=run_id
        ):
            from nexus.agents.research_stages.proof import _read_empty_formal_hold

            if closed_without_route:
                raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
            if run_id not in monitor_holds:
                # Writers still hold the scope, run, job and reservation locks
                # from this invocation's double observation. Readers may not.
                if kwargs.get("read_only", False):
                    verified = await history_seal.legacy_research_sealed(
                        session,
                        cycle_id=kwargs["cycle_id"],
                        run_id=run_id,
                        now=kwargs["now"],
                        read_only=True,
                    )
                else:
                    verified = run_id in sealed
                if not verified:
                    raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
                continue
            try:
                await _read_empty_formal_hold(
                    session,
                    account_id=execution_account,
                    cycle_id=kwargs["cycle_id"],
                    run_id=run_id,
                    job_id=job.id,
                    now=kwargs["now"],
                )
            except ProtocolRejected:
                raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN") from None
            continue
        if closed_without_route:
            continue
        if execution_account is not None:
            from nexus.agents.research_stages.closed_formal import (
                closed_formal_execution_applicable,
                read_closed_formal_execution,
            )

            if await closed_formal_execution_applicable(
                session, cycle_id=kwargs["cycle_id"], run_id=run_id, job_id=job.id
            ):
                try:
                    await read_closed_formal_execution(
                        session,
                        account_id=execution_account,
                        cycle_id=kwargs["cycle_id"],
                        run_id=run_id,
                        job_id=job.id,
                        now=kwargs["now"],
                    )
                except ProtocolRejected:
                    raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN") from None
                continue
        await _selected_member_settled(
            session,
            owner_id=kwargs["cycle_id"],
            kind="formal",
            member=SimpleNamespace(run_id=run_id, job_id=job.id),
            now=kwargs["now"],
            allow_unknown_usage=True,
        )


async def _cancel_unused(session: Any, **kwargs: Any) -> Any:
    if await session.scalar(text("SELECT to_regclass('research_stage_route')")) is None:
        return await manual_cancel._legacy_cancel_unused_manual_research(session, **kwargs)
    old = await session.scalar(text("SELECT current_setting('nexus.stage_protocol',true)"))

    async def restore() -> Any:
        await session.execute(
            text("SELECT set_config('nexus.stage_protocol',:value,true)"), {"value": old or ""}
        )

    await session.execute(text("SET LOCAL nexus.stage_protocol='research-stages-v1'"))
    try:
        result = await manual_cancel._legacy_cancel_unused_manual_research(session, **kwargs)
    except BaseException as error:
        try:
            await restore()
        except BaseException:
            error.add_note("PROTOCOL_MARKER_RESTORE_UNCONFIRMED")
        raise
    await restore()
    return result
