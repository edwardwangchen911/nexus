"""Read-only stage proof shared by closeout, recovery and future admission consumers.

No result from this reader grants permission to accept unknown effects.
"""

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import Row, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.codex_formal_stage import _formal_stage_job_hash
from nexus.agents.execution import _hash, usage_cost
from nexus.agents.research_stages.catalog import uses_current_stage_schema
from nexus.agents.research_stages.proof_rows import (
    _STAGE_FACTS,
    display_evidence,
    execution_rows,
    frozen_evidence,
    member_rows,
    unstaged_route,
)
from nexus.agents.research_stages.protocol import (
    ProtocolRejected,
    _usage_and_accounting,
    evidence_digest,
    known_usage_lower_bound,
    stage_evidence,
)
from nexus.agents.research_stages.routes import (
    _current_route_guard,
    _selected_route_for_owner,
    owner,
)
from nexus.jobs.models import JOB_PRIORITIES, JobKeyV1, JobType, canonical_job_key, job_input_hash
from nexus.jobs.repository import job_attempt_consumed_lease
from nexus.ops.pending_probe import probe_terminal_proof_step
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentModelConfigRecord,
    AgentResearchEventRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.monitoring import MonitorIncrement, MonitorTrigger
from nexus.persistence.models.runtime import Job, JobAttempt, JobLease

_AUTHORIZATIONS = text(
    "SELECT * FROM research_stage_authorization WHERE run_id=:run ORDER BY stage"
)
_CLEANUP = text(
    "SELECT c.stage,c.confirmed,c.observed_at,a.authorized_at "
    "FROM research_stage_cleanup c JOIN research_stage_authorization a "
    "USING(run_id,stage) "
    "WHERE c.run_id=:run AND c.observed_at<=:now ORDER BY c.stage"
)
_TERMINAL_MEMBER = text("""
    SELECT m.job_id, m.scope_id, m.work_deadline, s.stopped,
           t.closed_at, t.known, t.evidence, t.observed_stages, t.chain_hash
    FROM research_stage_member m
    JOIN research_stage_scope s ON s.id = m.scope_id
    LEFT JOIN research_stage_terminal t ON t.run_id = m.run_id
    WHERE m.run_id = :run
""")


@dataclass(frozen=True)
class TerminalProof:
    run_id: UUID
    known: bool
    budget_settled: bool
    cleanup_confirmed: bool
    orphan: bool
    evidence_hash: str
    cleanup_hash: str

    @property
    def empty_authorizations(self) -> bool:
        # Classification of a fully validated close-only result, never authority.
        # Keep the original dataclass/public/audit projection exactly unchanged.
        return not self.known and self.evidence_hash == evidence_digest([])


async def _read_model_attempts(
    session: AsyncSession,
    *,
    run: AgentResearchRunRecord,
    job: Job,
    scope: UUID,
    kind: str,
    current: bool,
) -> tuple[Row[tuple[AgentModelConfigRecord, JobAttempt]], ...]:
    from nexus.agents.paper_context import current_daily_sec_parses
    from nexus.paper.recovery_history_inputs import pinned_inputs_active
    from nexus.paper.research_request import pending_manifest_active

    reader = current_daily_sec_parses(session)
    pinned = pinned_inputs_active(session)
    pending = pending_manifest_active(session)

    def active() -> bool:
        if pending:
            return pending_manifest_active(session)
        if pinned:
            return pinned_inputs_active(session)
        return reader is not None and current_daily_sec_parses(session) is reader

    if reader is not None or pinned or pending:
        refresh = (
            select(AgentModelConfigRecord, JobAttempt)
            .join(JobAttempt, JobAttempt.job_id == job.id)
            .where(AgentModelConfigRecord.id == run.model_config_id)
            .execution_options(populate_existing=True)
        )
        if current and kind != "increment":
            guard = _current_route_guard(run, job, scope, kind)
            if guard is not None:
                pairs = tuple(await session.execute(refresh.where(guard)))
                if pairs and active():
                    probe_terminal_proof_step("job_reservation")
                    return pairs
    # An empty join does not distinguish a rejected route from a missing
    # model or attempt. Keep the original errors and independent reloads.
    # owner() already verifies the frozen evidence binding for increments.
    if (
        kind != "increment"
        and await _selected_route_for_owner(session, run, job, scope, kind) is None
    ):
        raise ProtocolRejected("STAGED_TERMINAL_PROOF_INVALID")
    probe_terminal_proof_step("job_reservation")
    if active():
        return tuple(await session.execute(refresh))
    return ()


async def read_terminal_proof(
    session: AsyncSession,
    *,
    run_id: UUID,
    now: datetime,
    close_empty_unknown: bool = False,
    expected_owner: tuple[UUID, str] | None = None,
    expected_job_id: UUID | None = None,
) -> TerminalProof | None:
    return await _read_terminal_proof(
        session,
        run_id=run_id,
        now=now,
        close_empty_unknown=close_empty_unknown,
        expected_owner=expected_owner,
        expected_job_id=expected_job_id,
    )


async def _read_empty_formal_hold(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    run_id: UUID,
    job_id: UUID,
    now: datetime,
) -> TerminalProof:
    """Recheck a stopped monitor hold without granting a settlement or a seal."""
    proof = await _read_terminal_proof(
        session,
        run_id=run_id,
        now=now,
        expected_owner=(cycle_id, "formal"),
        expected_job_id=job_id,
        monitor_execution_account=account_id,
        close_empty_unknown=True,
    )
    if (
        proof is None
        or not proof.empty_authorizations
        or proof.budget_settled
        or proof.cleanup_confirmed
        or proof.orphan
    ):
        raise ProtocolRejected("STAGED_TERMINAL_PROOF_INVALID")
    return proof


async def _read_terminal_proof(
    session: AsyncSession,
    *,
    run_id: UUID,
    now: datetime,
    close_empty_unknown: bool = False,
    expected_owner: tuple[UUID, str] | None = None,
    expected_job_id: UUID | None = None,
    monitor_execution_account: UUID | None = None,
    closed_formal_account: UUID | None = None,
    closed_increment: MonitorIncrement | None = None,
) -> TerminalProof | None:
    """Same frozen membership for accounting, closeout, seal inspection and admission.

    Empty stages can close an independent request or classify a stopped
    formal hold for monitoring. They never prove cleanup or grant acceptance.
    A result is neither host-exit evidence nor permission to accept unknown effects.
    Late diagnostic rows cannot retroactively enlarge the terminal's proof.
    """
    from nexus.agents.paper_context import current_daily_sec_parses

    reader = current_daily_sec_parses(session)
    probe_terminal_proof_step("terminal_record")
    invalid = "STAGED_TERMINAL_PROOF_INVALID"
    current = await uses_current_stage_schema(session)
    if (
        not current
        and await session.scalar(text("SELECT to_regclass('research_stage_member')")) is None
    ):
        return None
    if current and (routed := unstaged_route(session, run_id)) is not None:
        if routed:
            raise ProtocolRejected(invalid)
        return None
    member = member_rows(session, run_id)
    terminal = (
        member.terminal
        if member is not None
        else (await session.execute(_TERMINAL_MEMBER, {"run": run_id})).mappings().one_or_none()
    )
    if terminal is None:
        if (
            current
            or await session.scalar(text("SELECT to_regclass('research_stage_route')")) is not None
        ):
            if await session.scalar(
                text("SELECT 1 FROM research_stage_route WHERE run_id=:run"), {"run": run_id}
            ):
                raise ProtocolRejected(invalid)
        return None
    if terminal["closed_at"] is None or terminal["closed_at"] > now:
        raise ProtocolRejected(invalid)
    probe_terminal_proof_step("owner_binding")
    run = await session.get(AgentResearchRunRecord, run_id)
    execution = await execution_rows(session, run_id)
    jobs = (
        (execution.job,)
        if execution is not None
        else tuple(
            await session.scalars(select(Job).where(Job.payload["run_id"].astext == str(run_id)))
        )
    )
    if run is None or len(jobs) != 1 or jobs[0].id != terminal["job_id"]:
        raise ProtocolRejected(invalid)
    job = jobs[0]
    if expected_job_id is not None and job.id != expected_job_id:
        raise ProtocolRejected(invalid)
    if closed_increment is not None and (
        monitor_execution_account is not None
        or closed_formal_account is not None
        or close_empty_unknown
        or expected_owner != (closed_increment.id, "increment")
        or expected_job_id != closed_increment.job_id
        or closed_increment.batch_id is None
    ):
        raise ProtocolRejected(invalid)
    if (
        closed_increment is not None
        and terminal["known"] is True
        and run.settled_cost_usd is not None
        and run.status in {"completed", "failed"}
    ):
        from nexus.agents.comparison_routes import comparison_owner
        from nexus.monitoring.admission import _require_increment_binding_identity
        from nexus.monitoring.mixed_context import _read_mixed_context

        scope, kind = closed_increment.id, "increment"
        if (
            closed_increment.run_id != run_id
            or closed_increment.job_id != job.id
            or await comparison_owner(session, run, job) is not None
            or await _selected_route_for_owner(session, run, job, scope, kind) is None
        ):
            raise ProtocolRejected(invalid)
        bound = await _read_mixed_context(
            session,
            snapshot_id=run.data_snapshot_id,
            instrument_id=run.instrument_id,
            as_of=run.decision_time,
            closed=True,
        )
        await _require_increment_binding_identity(
            session,
            run,
            member=closed_increment,
            job=job,
            trigger=await session.get(MonitorTrigger, closed_increment.trigger_id),
            bound=bound,
        )
    elif closed_formal_account is not None:
        from nexus.agents.research_stages.closed_formal import _closed_formal_owner

        if (
            monitor_execution_account is not None
            or expected_owner is None
            or expected_owner[1] != "formal"
            or expected_job_id is None
            or close_empty_unknown
        ):
            raise ProtocolRejected(invalid)
        scope, kind = await _closed_formal_owner(
            session,
            run=run,
            job=job,
            account_id=closed_formal_account,
            cycle_id=expected_owner[0],
        )
    elif monitor_execution_account is None:
        scope, kind = await owner(session, run, job)
    else:
        # Only the private SEC-only recovery reader uses this branch. It
        # validates execution ownership, not historical investment usability.
        from nexus.agents.research_stages.routes import (
            VERSION,
            _selected_route_row,
            stage_send_account,
        )

        route = await _selected_route_row(session, job.id)
        if (
            route is None
            or route["kind"] != "formal"
            or route["run_id"] != run.id
            or route["job_id"] != job.id
            or expected_owner != (route["scope_id"], "formal")
            or run.actor_id != "local-agent-paper-cycle"
            or await stage_send_account(session, run.id) != monitor_execution_account
        ):
            raise ProtocolRejected(invalid)
        scope, kind = route["scope_id"], "formal"
        # An empty formal hold still requires the full original owner and job.
        if close_empty_unknown and (
            not current
            or route["version"] != VERSION
            or not route["platform_binding"]
            or expected_job_id != job.id
            or await owner(session, run, job) != (scope, kind)
        ):
            raise ProtocolRejected(invalid)
    if expected_owner is not None and (scope, kind) != expected_owner:
        raise ProtocolRejected(invalid)
    if scope != terminal["scope_id"]:
        raise ProtocolRejected(invalid)
    from nexus.agents.platform_stage_accounting import read_stage_accounting_model
    from nexus.paper.recovery_history_inputs import pinned_inputs_active
    from nexus.paper.research_request import pending_manifest_active

    # Always reload these pairs after owner verification. An earlier read
    # (including a previous queue poll) is never a lease or budget proof.
    paired = await _read_model_attempts(
        session,
        run=run,
        job=job,
        scope=scope,
        kind=kind,
        current=current
        and (
            (reader is not None and current_daily_sec_parses(session) is reader)
            or pinned_inputs_active(session)
            or pending_manifest_active(session)
        ),
    )
    # If either side is missing, preserve the original independent reloads.
    model = (
        paired[0][0] if paired else await read_stage_accounting_model(session, run.model_config_id)
    )
    # The owner check may await an evidence store. An expired or detached
    # row, or a different verified scope, must go back to the original reads.
    if execution is not None and await execution_rows(session, run_id) is not execution:
        execution = None
    # For a writer the owner check above can use the object store. Fetch
    # both live relations AFTER it. Never infer a missing lease from a
    # missing budget or collapse an ambiguous join into one matching pair.
    if execution is None and (pinned_inputs_active(session) or pending_manifest_active(session)):
        row = await session.execute(
            select(AgentDailyBudgetReservationRecord, JobLease)
            .join(JobLease, JobLease.job_id == job.id)
            .where(AgentDailyBudgetReservationRecord.run_id == run.id)
            .execution_options(populate_existing=True)
            .limit(2)
        )
        matches = row.all()
        if len(matches) == 1 and (
            pinned_inputs_active(session) or pending_manifest_active(session)
        ):
            from nexus.agents.research_stages.proof_rows import ExecutionRows

            execution = ExecutionRows(job, matches[0][0], matches[0][1])
    budget = (
        execution.budget
        if execution is not None
        else await session.scalar(
            select(AgentDailyBudgetReservationRecord).where(
                AgentDailyBudgetReservationRecord.run_id == run.id
            )
        )
    )
    probe_terminal_proof_step("lease_attempt")
    leases = (
        (execution.lease,)
        if execution is not None
        else tuple(await session.scalars(select(JobLease).where(JobLease.job_id == job.id)))
    )
    attempts = (
        tuple(row[1] for row in paired)
        if paired
        else tuple(
            await session.scalars(
                select(JobAttempt)
                .where(JobAttempt.job_id == job.id)
                .execution_options(populate_existing=True)
            )
        )
    )
    probe_terminal_proof_step("job_reservation")
    if model is None or budget is None:
        raise ProtocolRejected(invalid)
    probe_terminal_proof_step("lease_attempt")
    if len(leases) != 1 or len(attempts) != 1:
        raise ProtocolRejected(invalid)
    probe_terminal_proof_step("job_reservation")
    if (
        model.config_hash != run.model_hash
        or model.version != run.pricing_version
        or budget.pricing_version != run.pricing_version
        or budget.reserved_usd != run.reserved_cost_usd
        or run.retry_count != 0
        or run.status not in {"completed", "failed", "abstained"}
        or job.job_type
        != ("agent.research.comparison" if kind == "comparison" else "agent.paper.research")
        or job.queue != ("strategy_rnd" if kind == "comparison" else "general")
        or job.schema_version
        != ("comparison-v1" if kind == "comparison" else "agent_research_job_v1")
        or job.scope_kind != "instrument"
        or job.scope_id != str(run.instrument_id)
        or job.effective_at != run.decision_time
        or job.priority
        != (0 if kind == "comparison" else JOB_PRIORITIES[JobType.AGENT_PAPER_RESEARCH])
        or job.payload != {"run_id": str(run.id)}
        or job.input_hash
        != (job_input_hash(job.payload) if kind == "comparison" else _formal_stage_job_hash(run))
        or job.max_attempts != 1
        or job.manual_retry_count != 0
        or job.attempt_count != 1
        or job.retry_policy != ("never" if kind == "comparison" else "automatic_safe")
        or job.finished_at != terminal["closed_at"]
        or job.job_key
        != (
            run.idempotency_key
            if kind == "comparison"
            else canonical_job_key(
                JobKeyV1(
                    job_type=JobType.AGENT_PAPER_RESEARCH,
                    scope_kind="instrument",
                    scope_id=job.scope_id,
                    effective_at=job.effective_at,
                    input_hash=job.input_hash,
                )
            )
        )
    ):
        raise ProtocolRejected(invalid)
    probe_terminal_proof_step("lease_attempt")
    lease, attempt = leases[0], attempts[0]
    if (
        job.started_at != lease.acquired_at
        or attempt.started_at != job.started_at
        or attempt.finished_at != job.finished_at
        or attempt.worker_id != lease.worker_id
        or attempt.lease_token != lease.lease_token
        or attempt.fence_token != lease.fence_token
        or attempt.attempt_no != 1
        or not lease.acquired_at <= lease.heartbeat_at < lease.expires_at
    ):
        raise ProtocolRejected(invalid)
    orphan = job.status == "dead_letter"
    if orphan:
        if (
            not terminal["stopped"]
            or run.status != "failed"
            or job.last_error_code != "LEASE_EXPIRED"
            or job.result_code is not None
            or attempt.outcome != "lost"
            or attempt.error_code != "LEASE_EXPIRED"
            or lease.expires_at > now
            or job.finished_at < lease.expires_at
        ):
            raise ProtocolRejected(invalid)
    elif job.status not in {"succeeded", "failed"} or not job_attempt_consumed_lease(
        job=job, lease=lease, attempt=attempt, now=now
    ):
        raise ProtocolRejected(invalid)
    probe_terminal_proof_step("stage_evidence")
    member = member_rows(session, run_id)
    # After owner, budget and lease checks, read one settled run's immutable
    # facts together. No cross-run pins or earlier execution rows are used.
    settled_stages = None
    if member is not None:
        auths = member.stages
    elif (
        current
        and pinned_inputs_active(session)
        and terminal["known"] is True
        and budget.state == "settled"
        and not orphan
        and not close_empty_unknown
    ):
        facts = await session.execute(_STAGE_FACTS, {"runs": [run.id], "cap": 4})
        auths = tuple(facts.mappings())
        if pinned_inputs_active(session):
            settled_stages = auths
    else:
        auths = tuple((await session.execute(_AUTHORIZATIONS, {"run": run.id})).mappings().all())
    if not auths and not (
        close_empty_unknown
        and (kind == "independent" or (kind == "formal" and monitor_execution_account is not None))
        and not orphan
        and terminal["stopped"]
        and run.status == "failed"
        and job.status == "failed"
        and terminal["known"] is False
        and terminal["evidence"] == []
        and terminal["observed_stages"] == []
    ):
        raise ProtocolRejected(invalid)
    if [a["stage"] for a in auths] != list(range(1, len(auths) + 1)) or len(auths) > 3:
        raise ProtocolRejected(invalid)
    if not auths:
        # Absence in the frozen terminal is not absence in current durable facts.
        # The finish caller retains the original scope lock until root commit.
        from nexus.agents.research_stages.proof_rows import display_owner

        if display_owner(session) is not None:
            # This read-only snapshot needs proof of absence in all four
            # independent relations, including orphaned non-authorization rows.
            if (
                await session.scalar(
                    text("""
                    SELECT EXISTS (SELECT FROM research_stage_authorization WHERE run_id=:run)
                        OR EXISTS (SELECT FROM research_stage_observation WHERE run_id=:run)
                        OR EXISTS (SELECT FROM research_stage_verification WHERE run_id=:run)
                        OR EXISTS (SELECT FROM research_stage_cleanup WHERE run_id=:run)
                """),
                    {"run": run.id},
                )
                is not False
            ):
                raise ProtocolRejected(invalid)
        else:
            for table in ("authorization", "observation", "verification", "cleanup"):
                if await session.scalar(
                    text(f"SELECT 1 FROM research_stage_{table} WHERE run_id=:run LIMIT 1"),
                    {"run": run.id},
                ):
                    raise ProtocolRejected(invalid)
    for auth in auths:
        if (
            (
                auth["job_id"],
                auth["attempt_no"],
                auth["worker_id"],
                auth["lease_token"],
                auth["fence_token"],
                auth["reserved_id"],
                auth["schema_hash"],
            )
            != (
                job.id,
                attempt.attempt_no,
                attempt.worker_id,
                attempt.lease_token,
                attempt.fence_token,
                budget.id,
                run.schema_hash,
            )
            or not lease.acquired_at
            <= auth["authorized_at"]
            < min(lease.expires_at, terminal["work_deadline"])
            or auth["authorized_at"] > terminal["closed_at"]
        ):
            raise ProtocolRejected(invalid)
    rows = (
        frozen_evidence(run.id, terminal, settled_stages)
        if settled_stages is not None
        else display_evidence(session, run.id, member, terminal)
    )
    if rows is None:
        rows = await stage_evidence(session, run.id, terminal["evidence"])
    if (
        rows != terminal["evidence"]
        or evidence_digest(rows) != terminal["chain_hash"]
        or terminal["observed_stages"]
        != [r["stage"] for r in rows if r["response_hash"] is not None]
    ):
        raise ProtocolRejected(invalid)
    known, accounting = _usage_and_accounting(rows, model=model)
    if terminal["known"] is not known:
        raise ProtocolRejected(invalid)
    from nexus.agents.platform_stage_accounting import (
        is_platform_stage_model,
        platform_accounting_for_model,
    )

    probe_terminal_proof_step("accounting")
    platform = is_platform_stage_model(model)
    if platform and accounting is None:
        # Missing totals can still leave a verified prefix or an exceeded limit.
        accounting = platform_accounting_for_model(model, rows)
    settled = budget.state == "settled"
    held = (
        budget.state == "reserved" and budget.settled_usd is None and run.settled_cost_usd is None
    )
    if known:
        tokens = (sum(r["input_tokens"] for r in rows), sum(r["output_tokens"] for r in rows))
        if (run.input_tokens, run.output_tokens) != tokens:
            raise ProtocolRejected(invalid)
        if settled:
            try:
                expected_cost = (
                    accounting._require_settlement_cost(model, *tokens)
                    if accounting is not None
                    else usage_cost(model, *tokens)
                )
            except ValueError as error:
                raise ProtocolRejected(invalid) from error
            if run.settled_cost_usd != budget.settled_usd or run.settled_cost_usd != expected_cost:
                raise ProtocolRejected(invalid)
        elif (
            held
            and run.status == "failed"
            and terminal["stopped"]
            and job.status == ("dead_letter" if orphan else "failed")
        ):
            from nexus.agents.synthesis import observed_usage_cost

            if not platform:
                observed_usage_cost(model, *tokens)
            output = await session.scalar(
                select(AgentResearchOutputRecord)
                .where(AgentResearchOutputRecord.run_id == run.id)
                .order_by(AgentResearchOutputRecord.sequence.desc())
                .limit(1)
            )
            event = await session.scalar(
                select(AgentResearchEventRecord)
                .where(AgentResearchEventRecord.run_id == run.id)
                .order_by(AgentResearchEventRecord.sequence.desc())
                .limit(1)
            )
            if (
                output is None
                or event is None
                or output.status != "failed"
                or output.role is not None
                or output.prompt_hash is not None
                or output.intent is not None
                or output.payload.get("reason") != "usage_accounting_failed"
                or output.content_hash
                != _hash(
                    {"status": "failed", "role": None, "payload": output.payload, "intent": None}
                )
                or event.state != "failed"
                or event.details != {"reason": "usage_accounting_failed"}
                or event.event_hash != _hash({"state": "failed", "details": event.details})
                or output.created_at > terminal["closed_at"]
                or event.created_at > terminal["closed_at"]
            ):
                raise ProtocolRejected(invalid)
        else:
            raise ProtocolRejected(invalid)
    elif not held:
        raise ProtocolRejected(invalid)
    if not known:
        lower_bound = known_usage_lower_bound(rows)
        expected = (
            (lower_bound.input_tokens, lower_bound.output_tokens)
            if lower_bound.input_tokens or lower_bound.output_tokens
            else (None, None)
        )
        if (run.input_tokens, run.output_tokens) != expected:
            raise ProtocolRejected(invalid)
        from nexus.agents.synthesis import observed_usage_cost

        cost_lower_bound = (
            accounting.known_cost_usd
            if accounting is not None
            else observed_usage_cost(model, lower_bound.input_tokens, lower_bound.output_tokens)
        )
        if cost_lower_bound > budget.reserved_usd or (
            accounting is not None and accounting.limit_exceeded
        ):
            # Unknown-history acceptance cannot waive a separately known cost
            # overrun, including after the original reservation's business day.
            raise ProtocolRejected(invalid)
    probe_terminal_proof_step("closed_output")
    if orphan or not auths:
        outputs = tuple(
            await session.scalars(
                select(AgentResearchOutputRecord).where(AgentResearchOutputRecord.run_id == run.id)
            )
        )
        events = tuple(
            await session.scalars(
                select(AgentResearchEventRecord)
                .where(AgentResearchEventRecord.run_id == run.id)
                .order_by(AgentResearchEventRecord.sequence)
            )
        )
        reason = {
            "reason": ("STAGED_RESEARCH_CLOSED" if settled else "usage_accounting_failed")
            if known
            else "RESEARCH_LEASE_EXPIRED_RESULT_UNKNOWN"
        }
        if not auths:
            reason = {"reason": "model_usage_uncertain"}
            events = events[-1:]
        if len(outputs) != 1 or len(events) != 1:
            raise ProtocolRejected(invalid)
        output, event = outputs[0], events[0]
        if (
            output.sequence != 1
            or output.status != "failed"
            or output.role is not None
            or output.prompt_hash is not None
            or output.intent is not None
            or (
                output.payload != reason
                if orphan
                else output.payload.get("reason") != reason["reason"]
            )
            or output.content_hash
            != _hash({"status": "failed", "role": None, "payload": output.payload, "intent": None})
            or (event.sequence != 1 if orphan else event.sequence != 3)
            or event.state != "failed"
            or event.details != reason
            or event.event_hash != _hash({"state": "failed", "details": reason})
            or output.created_at > (now if orphan else terminal["closed_at"])
            or event.created_at > (now if orphan else terminal["closed_at"])
        ):
            raise ProtocolRejected(invalid)
    # Financial membership stays frozen; lifecycle may gain a later, immutable
    # confirmation from the exact original authorization. As-of filtering also
    # pins historical seal readback to the facts available at that seal.
    probe_terminal_proof_step("cleanup")
    member = member_rows(session, run_id)
    # Missing cleanup may still arrive after the terminal. Only an existing
    # immutable row for every stage can replace the final live lookup.
    if member is not None:
        cleanup_rows = [
            c for c in member.stages if c["observed_at"] is not None and c["observed_at"] <= now
        ]
    elif (
        settled_stages is not None
        and pinned_inputs_active(session)
        and all(c["observed_at"] is not None for c in settled_stages)
    ):
        cleanup_rows = [c for c in settled_stages if c["observed_at"] <= now]
    else:
        cleanup_rows = list(
            (await session.execute(_CLEANUP, {"run": run.id, "now": now})).mappings()
        )
    if any(c["observed_at"] < c["authorized_at"] for c in cleanup_rows):
        raise ProtocolRejected(invalid)
    cleanup_facts = [
        {
            "run_id": str(run.id),
            "stage": c["stage"],
            "confirmed": c["confirmed"],
            "observed_at": c["observed_at"].isoformat(),
        }
        for c in cleanup_rows
    ]
    confirmed = (
        bool(auths)
        and len(cleanup_rows) == len(auths)
        and all(c["confirmed"] is True for c in cleanup_rows)
    )
    return TerminalProof(
        run.id,
        known,
        settled,
        confirmed,
        orphan,
        terminal["chain_hash"],
        evidence_digest(cleanup_facts),
    )
