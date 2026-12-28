"""Accept one failed synthesis scheduling hold; never settle usage or replay it."""

import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Literal, cast
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy import String, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.synthesis_lifecycle import SYNTHESIS_JOB_VERSIONS
from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.audit.service import append_audit_event
from nexus.domain.time import require_utc
from nexus.jobs.models import JobKeyV1, JobType, canonical_job_key, job_input_hash
from nexus.paper.agent_cycle_models import CycleStatus, canonical_cycle_event_hash
from nexus.paper.history_seal import _row_hash as _legacy_row_hash
from nexus.paper.manual_preparation_close import (
    require_preparation_host_stopped,
    require_preparation_processes_quiescent,
    require_preparation_producers_stopped,
    require_synthesis_archive_sources,
)
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.base import Base
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentModelConfigRecord,
    AgentPortfolioSynthesisBudgetReservationRecord,
    AgentPortfolioSynthesisOutputRecord,
    AgentPortfolioSynthesisRunRecord,
    AgentPromptVersionRecord,
    AgentResearchEventRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.paper import (
    AgentPaperCandidateBatchRecord,
    AgentPaperCycleEventRecord,
    AgentPaperCycleRecord,
    StrategyDecisionRecord,
)
from nexus.persistence.models.runtime import (
    AuditEvent,
    IdempotencyRecord,
    Job,
    JobAttempt,
    JobLease,
)
from nexus.settings import EngineSettings

if TYPE_CHECKING:
    from nexus.paper.host_probe_state import SynthesisTimeoutResearchHold

ACTION = "paper.synthesis.unknown_usage_accepted"
SCHEMA = "synthesis_usage_acceptance_v1"
ACTOR = "local-user:synthesis-usage-acceptance"
BLOCKED = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"


def _row_hash(row: Base) -> str:
    # The v1 acceptance proof predates diagnostics. Freeze its original business
    # columns so nullable additions cannot revoke historical acceptance or make
    # diagnostic metadata a budget/scheduling-release authority.
    if isinstance(row, AgentPortfolioSynthesisOutputRecord):
        values = {
            key: getattr(row, key)
            for key in (
                "id",
                "run_id",
                "status",
                "intent",
                "content_hash",
                "binding_hash",
                "created_at",
            )
        }
        return job_input_hash(json.loads(json.dumps(values, default=str)))
    return _legacy_row_hash(row)


class SynthesisUsageDiagnosticError(ValueError):
    """Fixed phase/code only; never surface source data or exception text."""

    def __init__(self, stage: str, code: str) -> None:
        super().__init__(BLOCKED)
        self.stage, self.code = stage, code

    def safe_diagnostics(self) -> dict[str, str]:
        pairs = {
            ("synthesis_history", "BINDING_INVALID"),
            ("synthesis_acceptance", "PROOF_INVALID"),
            ("synthesis_occupancy", "ACCOUNT_NOT_IDLE"),
            ("synthesis_fence", "WRITER_BUSY"),
            ("synthesis_recovery_target", "SOURCE_CONFIGURATION_UNSAFE"),
            ("synthesis_recovery_target", "SOURCE_CONFIGURATION_CHANGED"),
            ("synthesis_recovery_target", "SOURCE_TARGET_DATABASE_IDENTICAL"),
            ("synthesis_recovery_target", "ACTUAL_DATABASE_MISMATCH"),
            ("synthesis_recovery_target", "PRODUCER_ARGUMENT_PAIR_REQUIRED"),
            ("synthesis_recovery_target", "RECOVERY_DATABASE_REQUIRED"),
        }
        if (self.stage, self.code) not in pairs:
            return {}
        return {"diagnostic_stage": self.stage, "diagnostic_code": self.code}


class SynthesisUsageDisposition(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    status: Literal["not_accepted", "accepted", "invalid"]
    usage: Literal["unknown"] = "unknown"
    budget_preserved: Literal[True] = True
    execution_allowed: Literal[False] = False


class SynthesisUsageReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    cycle_id: UUID
    run_id: UUID
    status: Literal["eligible_at_check", "accepted_usage_unknown"]
    replayed: bool = False
    check_only: bool = False
    usage: Literal["unknown"] = "unknown"
    budget_preserved: Literal[True] = True
    execution_locked: Literal[True] = True


async def _audits(session: AsyncSession, run_id: UUID) -> list[AuditEvent]:
    return list(
        await session.scalars(
            select(AuditEvent).where(
                AuditEvent.action == ACTION, AuditEvent.payload["run_id"].astext == str(run_id)
            )
        )
    )


async def require_synthesis_not_accepted(session: AsyncSession, run_id: UUID) -> None:
    # A damaged disposition still cannot resurrect the original execution identity.
    from nexus.paper.synthesis_prepared_disposition import _records

    if await _audits(session, run_id) or await _records(session, run_id):
        raise ValueError(BLOCKED)


async def _display_job_rows(
    session: AsyncSession, ids: set[UUID]
) -> dict[UUID, tuple[Job, JobAttempt, JobLease]]:
    """One complete association per run, including jobs with missing children."""
    keys = {str(identity): identity for identity in ids}
    key = Job.payload["run_id"].astext
    # Partition by the persisted value. Already-loaded entities can disagree
    # with SQL (including a bare JSON edit not tracked by session.dirty).
    models = (Job, JobAttempt, JobLease)
    columns = [col for model in models for col in model.__table__.columns]
    result = await session.execute(
        select(Job, JobAttempt, JobLease, key, *columns)
        .select_from(Job)
        .outerjoin(JobAttempt, JobAttempt.job_id == Job.id)
        .outerjoin(JobLease, JobLease.job_id == Job.id)
        .where(key.in_(keys))
        .limit(len(keys) + 1)
    )
    grouped: dict[UUID, tuple[Job, JobAttempt, JobLease]] = {}
    for job, attempt, lease, persisted_key, *stored in result:
        identity = keys.get(persisted_key)
        if (
            identity is None
            or identity in grouped
            or attempt is None
            or lease is None
            or job.payload != {"run_id": persisted_key}
            or attempt.job_id != job.id
            or lease.job_id != job.id
            or stored
            != [
                getattr(row, col.key)
                for row in (job, attempt, lease)
                for col in row.__table__.columns
            ]
        ):
            raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
        grouped[identity] = (job, attempt, lease)
    if grouped.keys() != ids:
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    return grouped


async def _collect_proof(
    session: AsyncSession,
    *,
    cycle_id: UUID,
    run_id: UUID,
    now: datetime,
    monitor_exit_at: datetime | None = None,
    monitor_source_started: datetime | None = None,
) -> dict[str, object]:
    from nexus.agents.persistence import load_actionable_research_output
    from nexus.paper.historical_assessment import source_for_cycle
    from nexus.paper.management_read_authority import load_synthesis_read_authority

    require_utc(now)
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    run = await session.get(AgentPortfolioSynthesisRunRecord, run_id)
    if (
        cycle is None
        or run is None
        or run.cycle_id != cycle_id
        or not cycle.execution_locked
        or cycle.decision_time > now
        or run.status != "failed"
        or run.completed_at is None
        or run.completed_at > now
        or run.input_tokens is not None
        or run.output_tokens is not None
        or run.settled_cost_usd is not None
        or await source_for_cycle(session, cycle_id) is not None
    ):
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    all_runs = list(
        await session.scalars(
            select(AgentPortfolioSynthesisRunRecord).where(
                AgentPortfolioSynthesisRunRecord.cycle_id == cycle_id
            )
        )
    )
    if len(all_runs) != 1 or all_runs[0].id != run_id:
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    events = list(
        await session.scalars(
            select(AgentPaperCycleEventRecord)
            .where(AgentPaperCycleEventRecord.cycle_id == cycle_id)
            .order_by(AgentPaperCycleEventRecord.sequence)
        )
    )
    prior = None
    research_ids: set[UUID] = set()
    for sequence, event in enumerate(events, 1):
        if (
            event.sequence != sequence
            or event.from_status != prior
            or event.occurred_at > now
            or event.to_status not in {"prepared", "researching", "unavailable", "failed"}
            or event.event_hash
            != canonical_cycle_event_hash(
                cycle_id=cycle_id,
                sequence=sequence,
                from_status=cast(CycleStatus | None, prior),
                to_status=cast(CycleStatus, event.to_status),
                result_code=event.result_code,
                fact_ids=event.fact_ids,
                occurred_at=event.occurred_at,
            )
        ):
            raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
        raw = event.fact_ids.get("research_run_ids", [])
        if not isinstance(raw, list):
            raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
        try:
            research_ids.update(UUID(str(value)) for value in raw)
        except (ValueError, TypeError):
            raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID") from None
        prior = event.to_status
    if (
        prior not in {"failed", "unavailable"}
        or not 1 <= len(research_ids) <= 5
        or events[-1].result_code != "PORTFOLIO_SYNTHESIS_UNAVAILABLE"
    ):
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    # Only an already disposed failed synthesis needs execution history here.
    # Creating a disposition and reading an investment result keep full verification.
    from nexus.paper.synthesis_prepared_disposition import _records

    disposed = monitor_exit_at is not None and len(await _records(session, run.id)) == 1
    authority = await load_synthesis_read_authority(
        session, cycle=cycle, read_as_of=now, closed_execution=disposed
    )
    if authority is None or authority.run.id != run_id or authority.intent is not None:
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    frozen = authority.frozen
    batch = await session.get(AgentPaperCandidateBatchRecord, run.candidate_batch_id)
    model = await session.get(AgentModelConfigRecord, run.model_config_id)
    prompt = await session.get(AgentPromptVersionRecord, run.prompt_version_id)
    reserves = list(
        await session.scalars(
            select(AgentPortfolioSynthesisBudgetReservationRecord).where(
                AgentPortfolioSynthesisBudgetReservationRecord.run_id == run_id
            )
        )
    )
    outputs = list(
        await session.scalars(
            select(AgentPortfolioSynthesisOutputRecord).where(
                AgentPortfolioSynthesisOutputRecord.run_id == run_id
            )
        )
    )
    if (
        batch is None
        or model is None
        or prompt is None
        or len(reserves) != 1
        or len(outputs) != 1
        or outputs[0].id != authority.output.id
        or outputs[0].status != "failed"
        or outputs[0].intent is not None
        or model.config_hash != run.model_hash
        or model.version != run.pricing_version
        or reserves[0].state != "reserved"
        or reserves[0].settled_usd is not None
        or reserves[0].reserved_usd != model.worst_case_cost_usd
        or reserves[0].pricing_version != run.pricing_version
        or reserves[0].business_date != frozen.admitted_at.date()
    ):
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    # No execution product from this failed cycle, including a later inserted decision.
    if (
        await session.scalar(
            select(StrategyDecisionRecord.id)
            .where(StrategyDecisionRecord.agent_paper_cycle_id == cycle_id)
            .limit(1)
        )
        is not None
    ):
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    rows: list[Base] = [cycle, run, batch, model, prompt, *reserves, *outputs, *events]
    observed_research: set[UUID] = set()
    formal = bool(events[0].fact_ids.get("formal_stage_capacity") is True)
    for source in frozen.security_outputs:
        output = await session.get(AgentResearchOutputRecord, source.research_output_id)
        research = (
            None if output is None else await session.get(AgentResearchRunRecord, output.run_id)
        )
        if (
            research is None
            or output is None
            or research.id not in research_ids
            or research.id in observed_research
            or research.status != "completed"
            or research.settled_cost_usd is None
            or research.input_tokens is None
            or research.output_tokens is None
            or research.idempotency_key != f"agent-paper:{cycle_id}:{source.instrument_id}"
        ):
            raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
        observed_research.add(research.id)
        # Native source bindings, cleanup and accounting were verified at admission
        # time by load_synthesis_read_authority. SDK keeps its own historical verifier.
        if authority.platform_receipt is None:
            action = await load_actionable_research_output(
                session,
                run_id=research.id,
                decision_time=frozen.admitted_at,
                allow_safe_no_trade=True,
                formal_stage_capacity=formal,
            )
            if (
                action.output_id != output.id
                or action.intent_hash != source.intent_hash
                or output.content_hash != source.content_hash
                or action.evidence_ref_ids != source.evidence_ref_ids
            ):
                raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
        research_reserves = list(
            await session.scalars(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id == research.id
                )
            )
        )
        if (
            len(research_reserves) != 1
            or research_reserves[0].state != "settled"
            or research_reserves[0].settled_usd != research.settled_cost_usd
        ):
            raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
        research_outputs = list(
            await session.scalars(
                select(AgentResearchOutputRecord)
                .where(AgentResearchOutputRecord.run_id == research.id)
                .order_by(AgentResearchOutputRecord.sequence)
            )
        )
        research_events = list(
            await session.scalars(
                select(AgentResearchEventRecord)
                .where(AgentResearchEventRecord.run_id == research.id)
                .order_by(AgentResearchEventRecord.sequence)
            )
        )
        rows.extend([research, *research_reserves, *research_outputs, *research_events])
    associated_research = set(
        await session.scalars(
            select(AgentResearchRunRecord.id).where(
                AgentResearchRunRecord.idempotency_key.like(f"agent-paper:{cycle_id}:%")
            )
        )
    )
    if associated_research != research_ids:
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    if observed_research != research_ids:
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    monitor_execution_proof = None
    # Query the entire associated sets, not just IDs recorded by the original audit.
    from nexus.workbench.history_delta import historical_display

    identities = research_ids | {run_id}
    display = historical_display(session, now) if monitor_exit_at is None else None
    state = display.delta if display else None
    grouped = None
    if display is not None and state is not None and state.account == cycle.account_id:
        grouped = await _display_job_rows(session, identities)
        if historical_display(session, now) is not display or display.delta is not state:
            raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    for identity in sorted(identities, key=str):
        if grouped is None:
            jobs = list(
                await session.scalars(
                    select(Job).where(Job.payload["run_id"].astext == str(identity))
                )
            )
            if len(jobs) != 1:
                raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
            job = jobs[0]
        else:
            job = grouped[identity][0]
        synthesis = identity == run_id
        if (
            job.payload != {"run_id": str(identity)}
            or job.attempt_count != 1
            or job.max_attempts != 1
            or job.manual_retry_count != 0
            or job.finished_at is None
            or job.finished_at > now
            or job.status not in ({"failed", "dead_letter"} if synthesis else {"succeeded"})
            or job.job_type
            not in ({"agent.portfolio_synthesis"} if synthesis else {"agent.paper.research"})
        ):
            raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
        if synthesis and not _synthesis_job_matches(job, run, cycle):
            raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
        if grouped is None:
            attempts = list(
                await session.scalars(select(JobAttempt).where(JobAttempt.job_id == job.id))
            )
            leases = list(await session.scalars(select(JobLease).where(JobLease.job_id == job.id)))
            if len(attempts) != 1 or len(leases) != 1:
                raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
            attempt, lease = attempts[0], leases[0]
        else:
            _, attempt, lease = grouped[identity]
        if (
            attempt.attempt_no != 1
            or attempt.outcome
            != (
                "lost"
                if synthesis and job.status == "dead_letter"
                else "failed"
                if synthesis
                else "succeeded"
            )
            or attempt.error_code != job.last_error_code
            or attempt.started_at != job.started_at
            or attempt.finished_at != job.finished_at
            or attempt.worker_id != lease.worker_id
            or attempt.lease_token != lease.lease_token
            or attempt.fence_token != lease.fence_token
            or lease.expires_at > now
        ):
            raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
        if synthesis and model.platform_profile is not None:
            from nexus.agents.platform_portfolio import native_unknown_receipts

            if monitor_exit_at is not None:
                from nexus.paper.synthesis_prepared_hold import (
                    native_actor_events,
                    require_closed_prepared_orphan,
                )

                observed = await native_actor_events(session, job)
            else:
                observed = []
            if len(observed) == 1 and observed[0].action == "portfolio.responses.prepared":
                assert monitor_exit_at is not None
                if monitor_source_started is None:
                    raise ValueError(BLOCKED)
                monitor_execution_proof = await require_closed_prepared_orphan(
                    session,
                    job=job,
                    attempt=attempt,
                    lease=lease,
                    run=run,
                    model=model,
                    prompt=prompt,
                    receipts=observed,
                    source_started=monitor_source_started,
                    exited_at=monitor_exit_at,
                    now=now,
                )
                receipts = observed
            else:
                receipts = await native_unknown_receipts(session, job, attempt, now)
            if monitor_exit_at is not None and monitor_execution_proof is None:
                await _require_closed_native_timeout(
                    session, job, receipts, exited_at=monitor_exit_at
                )
            rows.extend(receipts)
        elif synthesis and monitor_exit_at is not None:
            raise ValueError(BLOCKED)
        rows.extend([job, attempt, lease])
    if grouped is not None and (
        display is None
        or historical_display(session, now) is not display
        or display.delta is not state
    ):
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    if any(getattr(row, "created_at", now) > now for row in rows):
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID")
    return {
        "account_id": str(cycle.account_id),
        "cycle_id": str(cycle_id),
        "run_id": str(run_id),
        "usage": "unknown",
        "budget_preserved": True,
        "disposition": (
            "monitor_only_without_usage_settlement"
            if monitor_execution_proof is not None
            else "scheduling_hold_accepted_without_usage_settlement"
        ),
        "fact_hash": job_input_hash(
            {
                "rows": [_row_hash(row) for row in rows],
                **(
                    {"monitor_execution": monitor_execution_proof}
                    if monitor_execution_proof
                    else {}
                ),
            }
        ),
    }


def _synthesis_job_matches(
    job: Job, run: AgentPortfolioSynthesisRunRecord, cycle: AgentPaperCycleRecord
) -> bool:
    return (
        job.retry_policy == "never"
        and job.input_hash == run.input_hash
        and job.scope_kind == "portfolio"
        and job.scope_id == str(cycle.portfolio_id)
        and job.schema_version in SYNTHESIS_JOB_VERSIONS
        and job.effective_at == run.decision_time
        and (job.status, job.last_error_code)
        in {("failed", "PORTFOLIO_SYNTHESIS_CALL_UNCERTAIN"), ("dead_letter", "LEASE_EXPIRED")}
        and job.job_key
        == canonical_job_key(
            JobKeyV1(
                job_type=JobType.AGENT_PORTFOLIO_SYNTHESIS,
                scope_kind="portfolio",
                scope_id=str(cycle.portfolio_id),
                effective_at=run.decision_time,
                input_hash=run.input_hash,
            )
        )
    )


async def _require_closed_native_timeout(
    session: AsyncSession, job: Job, receipts: list[AuditEvent], *, exited_at: datetime
) -> None:
    from nexus.agents.http_failure import HttpFailureFacts

    # Every event for this native actor must belong to the one authorized wire.
    observed = tuple(
        await session.scalars(
            select(AuditEvent.id)
            .where(AuditEvent.actor_id == f"sol-portfolio:{job.id}")
            .order_by(AuditEvent.event_seq)
        )
    )
    if (
        len(receipts) != 3
        or observed != tuple(row.id for row in receipts)
        or not receipts[0].occurred_at <= receipts[1].occurred_at <= receipts[2].occurred_at
        or job.finished_at is None
        or not receipts[2].occurred_at <= job.finished_at <= exited_at
        or (job.status, job.last_error_code) != ("failed", "PORTFOLIO_SYNTHESIS_CALL_UNCERTAIN")
        or not re.fullmatch(r"[a-f0-9]{64}", str(receipts[0].payload.get("body_hash")))
    ):
        raise ValueError(BLOCKED)
    close = receipts[2].payload
    failure = HttpFailureFacts.model_validate(close.get("failure_facts"))
    if (
        any(close.get(key) is not True for key in ("sent", "failed", "terminal_write_confirmed"))
        or close.get("pre_send_rejected") is not False
        or failure.phase != "stream"
        or failure.error_kind != "timeout"
        or failure.protocol_code != "RESPONSES_WORK_DEADLINE"
        or failure.http_status != 200
        or failure.terminal_seen is not False
        or not failure.cleanup_confirmed
        or failure.cleanup_error_kind is not None
        or failure.proof_error_phase is not None
    ):
        raise ValueError(BLOCKED)


async def _require_canonical_audit_event(session: AsyncSession, event: AuditEvent) -> None:
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=event.event_seq,
            occurred_at=event.occurred_at,
            actor_id=event.actor_id,
            action=event.action,
            schema_version=event.schema_version,
            payload=event.payload,
        )
    )
    from nexus.workbench.snapshot_mode import display_mode

    # Only a same-snapshot raw predecessor hash may replace this one SELECT.
    # Never reuse the canonical body, chain decision or SDK disposition.
    mode = display_mode(session)
    previous = (
        mode.predecessors.pop((event.id, event.event_seq), None)
        if mode is not None and mode.predecessors
        else None
    )
    if previous is None:
        previous = await session.scalar(
            select(AuditEvent.event_hash).where(AuditEvent.event_seq == event.event_seq - 1)
        )
    if (
        event.chain_version != "audit_jcs_sha256_v1"
        or event.canonical_event != canonical
        or event.previous_hash != ("0" * 64 if event.event_seq == 1 else previous)
        or event.event_hash != audit_event_hash(event.previous_hash, canonical)
    ):
        raise ValueError(BLOCKED)


@dataclass(frozen=True)
class MonitorSynthesisEvidence:
    """Ephemeral result of this invocation, never a persisted or reusable permit."""

    account_id: UUID
    proof_at: datetime
    fact_hash: str
    once_hash: str
    prepared_only: bool


@dataclass(frozen=True)
class MonitorSynthesisHold:
    cycle_id: UUID
    run_id: UUID
    fact_hash: str
    evidence: MonitorSynthesisEvidence | None = field(default=None, compare=False, repr=False)

    def payload(self) -> dict[str, str]:
        return {
            "cycle_id": str(self.cycle_id),
            "run_id": str(self.run_id),
            "fact_hash": self.fact_hash,
        }


async def inspect_monitor_synthesis_hold(
    session: AsyncSession,
    *,
    account_id: UUID,
    source_started: datetime,
    exited_at: datetime,
    now: datetime,
) -> MonitorSynthesisHold | None:
    """Prove a stopped scheduled attempt for monitoring; grant no scheduling disposition."""
    rows = (
        await session.execute(
            select(AgentPaperCycleRecord, AgentPortfolioSynthesisRunRecord)
            .join(
                AgentPortfolioSynthesisRunRecord,
                AgentPortfolioSynthesisRunRecord.cycle_id == AgentPaperCycleRecord.id,
            )
            .where(
                AgentPaperCycleRecord.account_id == account_id,
                AgentPaperCycleRecord.decision_slot_at >= source_started,
                AgentPaperCycleRecord.decision_slot_at <= exited_at,
                AgentPortfolioSynthesisRunRecord.status == "failed",
                AgentPortfolioSynthesisRunRecord.settled_cost_usd.is_(None),
            )
        )
    ).all()
    unaccepted = [
        (cycle, run)
        for cycle, run in rows
        if not await synthesis_usage_accepted(session, cycle_id=cycle.id, run_id=run.id, now=now)
    ]
    if not unaccepted:
        return None
    if len(unaccepted) != 1:
        raise ValueError(BLOCKED)
    cycle, run = unaccepted[0]
    claim = await _require_original_scheduled_claim(session, cycle, until=exited_at)
    from nexus.agents.paper_context import verified_paper_context_scope
    from nexus.market.current_identity import identity_parse_scope
    from nexus.paper.manual_request import account_history_evidence_scope

    try:
        with (
            identity_parse_scope(reuse_active=True, reuse_cover_parses=True),
            account_history_evidence_scope(session),
        ):
            async with verified_paper_context_scope(
                session, reuse_native_semantics=True, reuse_active=True
            ):
                proof = await _collect_proof(
                    session,
                    cycle_id=cycle.id,
                    run_id=run.id,
                    now=now,
                    monitor_exit_at=exited_at,
                    monitor_source_started=source_started,
                )
    except ValueError:
        raise ValueError(BLOCKED) from None
    once_hash = _row_hash(claim)
    return MonitorSynthesisHold(
        cycle.id,
        run.id,
        job_input_hash({"facts": proof["fact_hash"], "once": once_hash}),
        MonitorSynthesisEvidence(
            UUID(cast(str, proof["account_id"])),
            now,
            cast(str, proof["fact_hash"]),
            once_hash,
            proof["disposition"] == "monitor_only_without_usage_settlement",
        ),
    )


async def _require_original_scheduled_claim(
    session: AsyncSession, cycle: AgentPaperCycleRecord, *, until: datetime
) -> IdempotencyRecord:
    claim = (
        await session.scalars(
            select(IdempotencyRecord).where(
                IdempotencyRecord.actor_id == f"local-agent-paper-schwab:{cycle.account_id}",
                IdempotencyRecord.route == "agent-paper-schwab-trigger-v2",
                IdempotencyRecord.idempotency_key == cycle.decision_slot_at.isoformat(),
            )
        )
    ).one_or_none()
    if (
        claim is None
        or claim.schema_version != "agent_paper_schwab_trigger_v2"
        or claim.created_at > until
        or claim.formal_budget_binding_id != cycle.formal_budget_binding_id
        or claim.response_payload.get("outcome") != "completed"
        or not isinstance(result := claim.response_payload.get("result"), dict)
        or result.get("cycle_id") != str(cycle.id)
    ):
        raise ValueError(BLOCKED)
    return claim


@dataclass(frozen=True)
class LiveSynthesisTimeout:
    cycle_id: UUID
    run_id: UUID
    job_id: UUID
    finished_at: datetime
    lease_expires_at: datetime
    fact_hash: str


async def inspect_live_synthesis_timeout(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    source_started: datetime,
    now: datetime,
) -> LiveSynthesisTimeout:
    """Prove only enough to deny dispatch while the original leases remain."""
    from nexus.agents.platform_portfolio import native_unknown_receipts

    require_utc(now)
    require_utc(source_started)
    cycle = await session.get(AgentPaperCycleRecord, cycle_id, populate_existing=True)
    if (
        cycle is None
        or cycle.account_id != account_id
        or not cycle.execution_locked
        or not source_started <= cycle.decision_slot_at <= now
    ):
        raise ValueError(BLOCKED)
    claim = await _require_original_scheduled_claim(session, cycle, until=now)
    terminal = await session.scalar(
        select(AgentPaperCycleEventRecord)
        .where(AgentPaperCycleEventRecord.cycle_id == cycle_id)
        .order_by(AgentPaperCycleEventRecord.sequence.desc())
        .limit(1)
        .execution_options(populate_existing=True)
    )
    if (
        terminal is None
        or terminal.to_status not in {"unavailable", "failed"}
        or terminal.result_code != "PORTFOLIO_SYNTHESIS_UNAVAILABLE"
        or terminal.occurred_at > now
        or terminal.created_at > now
        or terminal.event_hash
        != canonical_cycle_event_hash(
            cycle_id=cycle_id,
            sequence=terminal.sequence,
            from_status=cast(CycleStatus | None, terminal.from_status),
            to_status=cast(CycleStatus, terminal.to_status),
            result_code=terminal.result_code,
            fact_ids=terminal.fact_ids,
            occurred_at=terminal.occurred_at,
        )
    ):
        raise ValueError(BLOCKED)
    owners = (
        await session.execute(
            select(AgentPortfolioSynthesisRunRecord, Job, JobAttempt, JobLease)
            .join(
                Job,
                Job.payload["run_id"].astext == AgentPortfolioSynthesisRunRecord.id.cast(String),
            )
            .join(JobAttempt, JobAttempt.job_id == Job.id)
            .join(JobLease, JobLease.job_id == Job.id)
            .where(AgentPortfolioSynthesisRunRecord.cycle_id == cycle_id)
            .limit(2)
            .execution_options(populate_existing=True)
        )
    ).all()
    if len(owners) != 1:
        raise ValueError(BLOCKED)
    run, job, attempt, lease = owners[0]
    if (
        run.status != "failed"
        or run.completed_at is None
        or run.completed_at > now
        or run.input_tokens is not None
        or run.output_tokens is not None
        or run.settled_cost_usd is not None
        or await _audits(session, run.id)
        or job.job_type != "agent.portfolio_synthesis"
        or job.payload != {"run_id": str(run.id)}
        or job.attempt_count != 1
        or job.max_attempts != 1
        or job.manual_retry_count != 0
        or job.finished_at is None
        or job.finished_at > terminal.created_at
        or not _synthesis_job_matches(job, run, cycle)
        or attempt.attempt_no != 1
        or attempt.outcome != "failed"
        or attempt.error_code != job.last_error_code
        or attempt.started_at != job.started_at
        or attempt.finished_at != job.finished_at
        or attempt.worker_id != lease.worker_id
        or attempt.lease_token != lease.lease_token
        or attempt.fence_token != lease.fence_token
    ):
        raise ValueError(BLOCKED)
    receipts = await native_unknown_receipts(session, job, attempt, now)
    await _require_closed_native_timeout(session, job, receipts, exited_at=now)
    for receipt in receipts:
        await _require_canonical_audit_event(session, receipt)
    reserve = await session.scalar(
        select(AgentPortfolioSynthesisBudgetReservationRecord)
        .where(AgentPortfolioSynthesisBudgetReservationRecord.run_id == run.id)
        .execution_options(populate_existing=True)
    )
    if (
        reserve is None
        or reserve.state != "reserved"
        or reserve.settled_usd is not None
        or reserve.pricing_version != run.pricing_version
    ):
        raise ValueError(BLOCKED)
    return LiveSynthesisTimeout(
        cycle_id,
        run.id,
        job.id,
        job.finished_at,
        lease.expires_at,
        job_input_hash(
            {
                "facts": [
                    _row_hash(row)
                    for row in (
                        cycle,
                        claim,
                        terminal,
                        run,
                        reserve,
                        job,
                        attempt,
                        lease,
                        *receipts,
                    )
                ]
            }
        ),
    )


async def confirm_live_synthesis_timeout(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    source_started: datetime,
    expected: LiveSynthesisTimeout,
    now: datetime,
) -> None:
    """Recheck the original owner after its unmodified lease has elapsed."""
    if now < expected.lease_expires_at or expected.cycle_id != cycle_id:
        raise ValueError(BLOCKED)
    actual = await inspect_live_synthesis_timeout(
        session, account_id=account_id, cycle_id=cycle_id, source_started=source_started, now=now
    )
    if expected != actual:
        raise ValueError(BLOCKED)
    await _collect_proof(
        session, cycle_id=cycle_id, run_id=expected.run_id, now=now, monitor_exit_at=now
    )


async def _proof(
    session: AsyncSession, *, cycle_id: UUID, run_id: UUID, now: datetime
) -> dict[str, object]:
    try:
        return await _collect_proof(session, cycle_id=cycle_id, run_id=run_id, now=now)
    except SynthesisUsageDiagnosticError:
        raise
    except ValueError:
        raise SynthesisUsageDiagnosticError("synthesis_history", "BINDING_INVALID") from None


async def synthesis_usage_accepted(
    session: AsyncSession, *, cycle_id: UUID, run_id: UUID, now: datetime
) -> bool:
    audits = await _audits(session, run_id)
    if not audits:
        return False
    if len(audits) != 1:
        raise SynthesisUsageDiagnosticError("synthesis_acceptance", "PROOF_INVALID")
    row = audits[0]
    if row.occurred_at > now or row.schema_version != SCHEMA or row.actor_id != ACTOR:
        raise SynthesisUsageDiagnosticError("synthesis_acceptance", "PROOF_INVALID")
    proof = await _proof(session, cycle_id=cycle_id, run_id=run_id, now=row.occurred_at)
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=row.event_seq,
            occurred_at=row.occurred_at,
            actor_id=row.actor_id,
            action=row.action,
            schema_version=row.schema_version,
            payload=row.payload,
        )
    )
    previous = await session.scalar(
        select(AuditEvent.event_hash).where(AuditEvent.event_seq == row.event_seq - 1)
    )
    if (
        row.payload != proof
        or row.chain_version != "audit_jcs_sha256_v1"
        or row.canonical_event != canonical
        or row.previous_hash != ("0" * 64 if row.event_seq == 1 else previous)
        or row.event_hash != audit_event_hash(row.previous_hash, canonical)
    ):
        raise SynthesisUsageDiagnosticError("synthesis_acceptance", "PROOF_INVALID")
    return True


async def read_synthesis_usage_disposition(
    session: AsyncSession, *, cycle_id: UUID, now: datetime
) -> SynthesisUsageDisposition | None:
    run = await session.scalar(
        select(AgentPortfolioSynthesisRunRecord).where(
            AgentPortfolioSynthesisRunRecord.cycle_id == cycle_id
        )
    )
    if run is None:
        return None
    audits = await _audits(session, run.id)
    if not audits and (run.status != "failed" or run.settled_cost_usd is not None):
        return None
    try:
        accepted = await synthesis_usage_accepted(
            session, cycle_id=cycle_id, run_id=run.id, now=now
        )
    except ValueError:
        return SynthesisUsageDisposition(status="invalid")
    return SynthesisUsageDisposition(status="accepted" if accepted else "not_accepted")


async def require_synthesis_execution_quiescent(session: AsyncSession, *, now: datetime) -> None:
    from nexus.paper.current_preparation_acceptance import require_no_live_research_runs

    kinds = ("agent.research", "agent.paper.research", "agent.portfolio_synthesis")
    if (
        await session.scalar(
            select(Job.id)
            .where(Job.job_type.in_(kinds), Job.status.in_(["queued", "running"]))
            .limit(1)
        )
        is not None
    ):
        raise SynthesisUsageDiagnosticError("synthesis_occupancy", "ACCOUNT_NOT_IDLE")
    if (
        await session.scalar(
            select(JobLease.job_id)
            .join(Job, Job.id == JobLease.job_id)
            .where(Job.job_type.in_(kinds), JobLease.expires_at > now)
            .limit(1)
        )
        is not None
    ):
        raise SynthesisUsageDiagnosticError("synthesis_occupancy", "ACCOUNT_NOT_IDLE")
    await require_no_live_research_runs(session, now=now)


@dataclass(frozen=True)
class SettledSynthesisOutputFailure:
    cycle_id: UUID
    run_id: UUID
    job_id: UUID
    lease_expires_at: datetime
    fact_hash: str
    observed_at: datetime

    @property
    def still_leased(self) -> bool:
        return self.lease_expires_at > self.observed_at


async def inspect_settled_synthesis_output_failure(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    now: datetime,
    stabilize: bool = False,
) -> SettledSynthesisOutputFailure:
    """Verify original settlement separately from the natural end of its exact leases."""
    from nexus.agents.platform_portfolio import require_portfolio_settlement_read
    from nexus.agents.portfolio_synthesis_contracts import canonical_portfolio_synthesis_hash
    from nexus.agents.portfolio_synthesis_persistence import (
        load_frozen_synthesis_authority,
        require_frozen_sol_sources,
    )
    from nexus.paper.agent_cycle_models import AgentPaperCycleResult

    await lock_portfolio_account(session, account_id)
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    if cycle is None or cycle.account_id != account_id or not cycle.execution_locked:
        raise ValueError(BLOCKED)
    claim = await _require_original_scheduled_claim(session, cycle, until=now)
    original = AgentPaperCycleResult.model_validate(claim.response_payload["result"])
    if not original.research_run_ids or original.order_ids or original.strategy_decision_id:
        raise ValueError(BLOCKED)
    event = await session.scalar(
        select(AgentPaperCycleEventRecord)
        .where(AgentPaperCycleEventRecord.cycle_id == cycle_id)
        .order_by(AgentPaperCycleEventRecord.sequence.desc())
        .limit(1)
    )
    if (
        event is None
        or (event.from_status, event.to_status, event.result_code)
        != ("researching", "unavailable", "PORTFOLIO_SYNTHESIS_UNAVAILABLE")
        or event.created_at > now
        or event.event_hash
        != canonical_cycle_event_hash(
            cycle_id=cycle_id,
            sequence=event.sequence,
            from_status="researching",
            to_status="unavailable",
            result_code=event.result_code,
            fact_ids=event.fact_ids,
            occurred_at=event.occurred_at,
        )
        or await session.scalar(
            select(StrategyDecisionRecord.id)
            .where(StrategyDecisionRecord.agent_paper_cycle_id == cycle_id)
            .limit(1)
        )
        is not None
    ):
        raise ValueError(BLOCKED)

    settlement_query = (
        select(AgentPortfolioSynthesisRunRecord, AgentPortfolioSynthesisOutputRecord, Job)
        .join(
            AgentPortfolioSynthesisOutputRecord,
            AgentPortfolioSynthesisOutputRecord.run_id == AgentPortfolioSynthesisRunRecord.id,
        )
        .join(
            Job,
            Job.payload["run_id"].astext == AgentPortfolioSynthesisRunRecord.id.cast(String),
        )
        .where(AgentPortfolioSynthesisRunRecord.cycle_id == cycle_id)
    )
    if stabilize:
        settlement_query = settlement_query.with_for_update(nowait=True)
    record = (await session.execute(settlement_query)).one_or_none()
    if record is None:
        raise ValueError(BLOCKED)
    run, output, job = record
    content_hash = canonical_portfolio_synthesis_hash(
        {"schema_version": "portfolio_synthesis_terminal_v1", "status": "failed", "intent": None}
    )
    if (
        run.status != "failed"
        or run.settled_cost_usd is None
        or run.completed_at is None
        or job.finished_at is None
        or not run.completed_at <= job.finished_at <= event.created_at
        or job.last_error_code != "PORTFOLIO_SYNTHESIS_FAILED"
        or output.status != "failed"
        or output.intent is not None
        or output.content_hash != content_hash
        or output.binding_hash
        != canonical_portfolio_synthesis_hash(
            {
                "schema_version": "portfolio_synthesis_binding_v1",
                "run_id": run.id,
                "input_hash": run.input_hash,
                "content_hash": content_hash,
            }
        )
    ):
        raise ValueError(BLOCKED)

    receipts = list(
        await session.scalars(
            select(AuditEvent)
            .where(AuditEvent.actor_id == f"sol-portfolio:{job.id}")
            .order_by(AuditEvent.event_seq)
        )
    )
    if [row.action for row in receipts] != [
        "portfolio.responses." + phase
        for phase in ("prepared", "authorized", "terminal", "cleanup")
    ] or any(row.schema_version != "sol_portfolio_responses_v1" for row in receipts):
        raise ValueError(BLOCKED)
    prepared, authorized, terminal, cleanup = receipts
    if (
        not prepared.occurred_at
        <= authorized.occurred_at
        <= terminal.occurred_at
        <= cleanup.occurred_at
        <= job.finished_at
        or terminal.payload.get("status") != "completed"
        or terminal.payload.get("intent_hash") is not None
        or cleanup.payload.get("failed") is not True
        or cleanup.payload.get("pre_send_rejected") is not False
    ):
        raise ValueError(BLOCKED)
    for receipt in receipts:
        await _require_canonical_audit_event(session, receipt)

    model = await session.get(AgentModelConfigRecord, run.model_config_id)
    if model is None or model.platform_profile is None:
        raise ValueError(BLOCKED)
    frozen = await load_frozen_synthesis_authority(session, run)
    await require_frozen_sol_sources(session, frozen)
    members = tuple(
        await session.scalars(
            select(AgentResearchOutputRecord.run_id).where(
                AgentResearchOutputRecord.id.in_(run.research_output_ids),
            )
        )
    )
    if len(members) != len(original.research_run_ids) or set(members) != set(
        original.research_run_ids
    ):
        raise ValueError(BLOCKED)
    checked = await require_portfolio_settlement_read(session, run, frozen, output, model, now)
    failure = checked.failure
    if (
        checked.reported_model is None
        or failure is None
        or (failure.phase, failure.error_kind) != ("response_validation", "output_validation")
        or failure.terminal_seen is not True
        or not failure.cleanup_confirmed
        or failure.cleanup_error_kind is not None
        or failure.proof_error_phase is not None
    ):
        raise ValueError(BLOCKED)
    return await _settled_synthesis_lease_boundary(
        session,
        now=now,
        cycle=cycle,
        run=run,
        combination_job=job,
        members=members,
        stabilize=stabilize,
        settlement_hash=job_input_hash(
            {
                "claim": _row_hash(claim),
                "event": event.event_hash,
                "run": _row_hash(run),
                "output": _row_hash(output),
                "receipts": [receipt.event_hash for receipt in receipts],
            }
        ),
    )


async def _settled_synthesis_lease_boundary(
    session: AsyncSession,
    *,
    now: datetime,
    cycle: AgentPaperCycleRecord,
    run: AgentPortfolioSynthesisRunRecord,
    combination_job: Job,
    members: tuple[UUID, ...],
    stabilize: bool,
    settlement_hash: str,
) -> SettledSynthesisOutputFailure:
    from nexus.agents.synthesis_lifecycle import SYNTHESIS_LEASE_SECONDS
    from nexus.paper.current_preparation_acceptance import require_no_live_research_runs

    kinds = ("agent.research", "agent.paper.research", "agent.portfolio_synthesis")
    if (
        await session.scalar(
            select(Job.id)
            .where(Job.job_type.in_(kinds), Job.status.in_(("queued", "running")))
            .limit(1)
        )
        is not None
    ):
        raise ValueError(BLOCKED)
    await require_no_live_research_runs(session, now=now)

    owners = {str(member) for member in (*members, run.id)}
    lease_query = (
        select(Job, JobAttempt, JobLease)
        .join(JobAttempt, JobAttempt.job_id == Job.id)
        .join(JobLease, JobLease.job_id == Job.id)
        .where(Job.payload["run_id"].astext.in_(owners))
        .order_by(Job.id)
    )
    if stabilize:
        lease_query = lease_query.with_for_update(nowait=True).execution_options(
            populate_existing=True
        )
    rows = (await session.execute(lease_query)).all()
    if len(rows) != len(owners) or {job.payload.get("run_id") for job, _, _ in rows} != owners:
        raise ValueError(BLOCKED)
    for job, attempt, lease in rows:
        expected_type = (
            "agent.portfolio_synthesis" if job.id == combination_job.id else "agent.paper.research"
        )
        expected_status = "failed" if job.id == combination_job.id else "succeeded"
        if (
            job.job_type != expected_type
            or job.status != expected_status
            or attempt.outcome != expected_status
            or attempt.attempt_no != 1
            or job.attempt_count != 1
            or job.manual_retry_count != 0
            or job.finished_at is None
            or not lease.heartbeat_at <= job.finished_at <= now
            or job.finished_at != attempt.finished_at
            or job.started_at != attempt.started_at
            or attempt.worker_id != lease.worker_id
            or attempt.lease_token != lease.lease_token
            or attempt.fence_token != lease.fence_token
            or lease.expires_at > now + timedelta(seconds=SYNTHESIS_LEASE_SECONDS)
        ):
            raise ValueError(BLOCKED)

    exact_jobs = {job.id for job, _, _ in rows}
    live = set(
        await session.scalars(
            select(JobLease.job_id)
            .join(Job, Job.id == JobLease.job_id)
            .where(Job.job_type.in_(kinds), JobLease.expires_at > now)
        )
    )
    if not live.issubset(exact_jobs):
        raise ValueError(BLOCKED)
    return SettledSynthesisOutputFailure(
        cycle_id=cycle.id,
        run_id=run.id,
        job_id=combination_job.id,
        lease_expires_at=max(lease.expires_at for _, _, lease in rows),
        fact_hash=job_input_hash(
            {
                "settlement": settlement_hash,
                "owners": [[_row_hash(row) for row in entry] for entry in rows],
            }
        ),
        observed_at=now,
    )


async def _eligibility(
    session: AsyncSession, *, account_id: UUID, cycle_id: UUID, run_id: UUID, now: datetime
) -> dict[str, object]:
    proof = await _proof(session, cycle_id=cycle_id, run_id=run_id, now=now)
    if proof["account_id"] != str(account_id):
        raise SynthesisUsageDiagnosticError("synthesis_occupancy", "ACCOUNT_NOT_IDLE")
    await require_other_synthesis_maintenance_history(
        session, account_id=account_id, cycle_id=cycle_id, now=now
    )
    return proof


async def require_other_synthesis_maintenance_history(
    session: AsyncSession, *, account_id: UUID, cycle_id: UUID, now: datetime
) -> None:
    from nexus.paper.manual_request import (
        _require_cycle_jobs_settled,
        require_manual_request_history,
    )
    from nexus.paper.preparation_unknown_ack import require_acknowledged_native_claims
    from nexus.paper.projection import load_paper_projection
    from nexus.paper.target_service import (
        require_activation_projection_unoccupied,
        require_no_unknown_cancel_requests,
    )

    await require_manual_request_history(session, account_id=account_id, now=now)
    await require_acknowledged_native_claims(session, account_id=account_id, now=now)
    cycles = list(
        await session.scalars(
            select(AgentPaperCycleRecord).where(AgentPaperCycleRecord.account_id == account_id)
        )
    )
    for cycle in cycles:
        if cycle.id == cycle_id:
            continue
        status = await session.scalar(
            select(AgentPaperCycleEventRecord.to_status)
            .where(AgentPaperCycleEventRecord.cycle_id == cycle.id)
            .order_by(AgentPaperCycleEventRecord.sequence.desc())
            .limit(1)
        )
        if status not in {"completed", "failed", "unavailable"}:
            raise SynthesisUsageDiagnosticError("synthesis_occupancy", "ACCOUNT_NOT_IDLE")
        await _require_cycle_jobs_settled(
            session, cycle_id=cycle.id, now=now, allow_accepted_synthesis=True
        )
    await require_synthesis_execution_quiescent(session, now=now)
    projection = await load_paper_projection(session, account_id=account_id, as_of=now)
    await require_no_unknown_cancel_requests(session, account_id=account_id, as_of=now)
    await require_activation_projection_unoccupied(
        session, account_id=account_id, projection=projection
    )


@dataclass(frozen=True)
class StoppedResearchSynthesisHold:
    clean_stop: str
    attempt: dict[str, object]
    source_schema: str
    exited_at: datetime
    state: "SynthesisTimeoutResearchHold"
    origin: str


async def _stopped_research_source(
    session: AsyncSession,
    *,
    account_id: UUID,
    state: "SynthesisTimeoutResearchHold",
    repo_root: Path,
    env_file: Path,
    settings: EngineSettings,
) -> StoppedResearchSynthesisHold:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.ops.managed_exit_reconciliation import read_clean_monitor_stop
    from nexus.paper.host_probe_state import latest_probe_state, monitor_only_origin_hash

    require_synthesis_archive_sources(repo_root, settings.release_revision)
    source = read_clean_monitor_stop(repo_root, env_file, same_boot=True)
    if source is None:
        raise ValueError(BLOCKED)
    clean_stop, attempt, schema, exited_at = source
    if (
        attempt.get("runtime_mode") != "research_only"
        or attempt.get("id") != state.operation_id
        or not isinstance(source_revision := attempt.get("revision"), str)
        or attempt.get("clean_monitor_seal") != state.sealed_history
        or datetime.fromisoformat(state.recorded_at) > exited_at
        or await latest_probe_state(session, account_id) != state
    ):
        raise ValueError(BLOCKED)
    worker, version = agent_paper_host_identity(
        settings.model_copy(update={"release_revision": source_revision}),
        worker_id=f"agent-paper-loop-{state.operation_id}",
        account_id=account_id,
    )
    origin = await monitor_only_origin_hash(
        session,
        account_id=account_id,
        operation_id=UUID(state.operation_id),
        worker=worker,
        version=version,
        exited_at=exited_at,
        source_schema=schema,
        source_is_research=True,
        source_seal=state.sealed_history,
    )
    require_synthesis_archive_sources(repo_root, settings.release_revision)
    if read_clean_monitor_stop(repo_root, env_file, same_boot=True) != source:
        raise ValueError(BLOCKED)
    return StoppedResearchSynthesisHold(clean_stop, attempt, schema, exited_at, state, origin)


async def _native_maintenance_source(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    run_id: UUID,
    settings: EngineSettings,
    repo_root: Path,
    env_file: Path,
    now: datetime,
) -> (
    tuple[dict[str, object], str, datetime, dict[str, object]] | StoppedResearchSynthesisHold | None
):
    from nexus.agents.platform_native import native_runtime_matches
    from nexus.agents.platform_profile import sol_business_model_matches
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.ops.agent_paper_recovery import resolve_monitor_synthesis_ancestry
    from nexus.paper.host_probe_state import (
        SynthesisTimeoutResearchHold,
        _actor,
        inspect_monitor_synthesis_successor,
        latest_probe_state,
        monitor_only_origin_hash,
    )
    from nexus.paper.synthesis_live_hold import HOLD_ACTION, READY_ACTION
    from nexus.paper.synthesis_live_hold import _proof as hold_proof
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    if settings.agent_paper_account_id != account_id or not native_runtime_matches(settings):
        raise ValueError(BLOCKED)
    run = await session.get(AgentPortfolioSynthesisRunRecord, run_id)
    model = None if run is None else await session.get(AgentModelConfigRecord, run.model_config_id)
    if run is None or run.cycle_id != cycle_id or model is None:
        raise ValueError(BLOCKED)
    if model.platform_profile is None:
        return None
    if not sol_business_model_matches(model):
        raise ValueError(BLOCKED)
    state = await latest_probe_state(session, account_id)
    if isinstance(state, SynthesisTimeoutResearchHold):
        proof = hold_proof(state)
        if (proof.cycle_id, proof.run_id) != (cycle_id, run_id):
            raise ValueError(BLOCKED)
        stopped = await _stopped_research_source(
            session,
            account_id=account_id,
            state=state,
            repo_root=repo_root,
            env_file=env_file,
            settings=settings,
        )
        await confirm_live_synthesis_timeout(
            session,
            account_id=account_id,
            cycle_id=cycle_id,
            source_started=datetime.fromisoformat(state.started),
            expected=proof,
            now=now,
        )
        return stopped
    if (
        await session.scalar(
            select(AuditEvent.id)
            .where(
                AuditEvent.actor_id == _actor(account_id),
                AuditEvent.action.in_((HOLD_ACTION, READY_ACTION)),
                (AuditEvent.payload["state"]["worker"].astext == (state.worker if state else ""))
                | (AuditEvent.payload["state"]["run_id"].astext == str(run_id)),
            )
            .limit(1)
        )
        is not None
    ):
        raise ValueError(BLOCKED)
    source = _read_native_maintenance_source(repo_root, env_file, settings.release_revision)
    if source is None:
        return None
    attempt, _, exited_at, raw_ancestry = source
    attempt_id = UUID(str(attempt["id"]))
    worker, version = agent_paper_host_identity(
        settings.model_copy(update={"release_revision": attempt["revision"]}),
        worker_id=f"agent-paper-loop-{attempt_id}",
        account_id=account_id,
    )
    origin = await monitor_only_origin_hash(
        session,
        account_id=account_id,
        operation_id=attempt_id,
        worker=worker,
        version=version,
        exited_at=exited_at,
        source_schema=CURRENT_MIGRATION_HEAD,
    )
    if "clean_synthesis" in raw_ancestry:
        from nexus.paper.host_probe_state import (
            MonitorCleanSynthesis,
            inspect_clean_monitor_synthesis,
        )

        clean = raw_ancestry["clean_synthesis"]
        if (
            set(raw_ancestry) != {"clean_synthesis"}
            or not isinstance(clean, dict)
            or not isinstance(clean.get("ancestry"), dict)
        ):
            raise ValueError(BLOCKED)
        lineage = MonitorCleanSynthesis(
            resolve_monitor_synthesis_ancestry(settings, account_id, clean["ancestry"]),
            clean,
        )
        _, _, hold, _ = await inspect_clean_monitor_synthesis(
            session,
            account_id=account_id,
            lineage=lineage,
            attempt=attempt_id,
            worker=worker,
            source_schema=CURRENT_MIGRATION_HEAD,
            exited_at=exited_at,
            direct_origin=origin,
            clean_stop=source[1],
        )
    else:
        ancestry = resolve_monitor_synthesis_ancestry(settings, account_id, raw_ancestry)
        _, _, hold = await inspect_monitor_synthesis_successor(
            session,
            account_id=account_id,
            worker=worker,
            attempt=attempt_id,
            source_schema=CURRENT_MIGRATION_HEAD,
            ancestry=ancestry,
            direct_origin=origin,
            exited_at=exited_at,
        )
    if (hold.cycle_id, hold.run_id) != (cycle_id, run_id):
        raise ValueError(BLOCKED)
    return source


def _read_native_maintenance_source(
    repo_root: Path,
    env_file: Path,
    revision: str | None,
) -> tuple[dict[str, object], str, datetime, dict[str, object]] | None:
    from nexus.ops.managed_exit_reconciliation import archived_synthesis_maintenance_source

    require_synthesis_archive_sources(repo_root, revision)
    try:
        source = archived_synthesis_maintenance_source(repo_root, env_file)
    except (OSError, ValueError, TypeError, KeyError):
        raise SynthesisUsageDiagnosticError(
            "synthesis_recovery_target", "SOURCE_CONFIGURATION_CHANGED"
        ) from None
    require_synthesis_archive_sources(repo_root, revision)
    return source


async def check_failed_synthesis_usage(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    run_id: UUID,
    now: datetime,
    repo_root: Path,
    env_file: Path,
    inspector_repo_root: Path | None = None,
    inspector_revision: str | None = None,
    native_maintenance_settings: EngineSettings | None = None,
) -> SynthesisUsageReceipt:
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    if cycle is None or cycle.account_id != account_id:
        raise ValueError(BLOCKED)
    accepted = await synthesis_usage_accepted(session, cycle_id=cycle_id, run_id=run_id, now=now)
    if not accepted:
        if native_maintenance_settings is None:
            require_preparation_producers_stopped(
                repo_root,
                env_file,
                inspector_repo_root=inspector_repo_root,
                inspector_revision=inspector_revision,
            )
        else:
            require_preparation_host_stopped(
                repo_root,
                env_file,
                inspector_repo_root=inspector_repo_root,
                inspector_revision=inspector_revision,
            )
            source = await _native_maintenance_source(
                session,
                account_id=account_id,
                cycle_id=cycle_id,
                run_id=run_id,
                settings=native_maintenance_settings,
                repo_root=repo_root,
                env_file=env_file,
                now=now,
            )
            require_preparation_processes_quiescent(
                native_synthesis_settings=native_maintenance_settings
                if source is not None
                else None,
            )
        await _eligibility(
            session, account_id=account_id, cycle_id=cycle_id, run_id=run_id, now=now
        )
    return SynthesisUsageReceipt(
        cycle_id=cycle_id,
        run_id=run_id,
        status="accepted_usage_unknown" if accepted else "eligible_at_check",
        replayed=accepted,
        check_only=True,
    )


async def accept_failed_synthesis_usage(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    run_id: UUID,
    now: datetime,
    repo_root: Path,
    env_file: Path,
    accept_unknown_usage: bool,
    inspector_repo_root: Path | None = None,
    inspector_revision: str | None = None,
    native_maintenance_settings: EngineSettings | None = None,
) -> SynthesisUsageReceipt:
    if accept_unknown_usage is not True:
        raise ValueError("MANUAL_REQUEST_INVALID")
    await lock_portfolio_account(session, account_id)
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    if cycle is None or cycle.account_id != account_id:
        raise ValueError(BLOCKED)
    from nexus.paper.synthesis_prepared_disposition import _records

    if await _records(session, run_id):
        raise ValueError(BLOCKED)
    if await synthesis_usage_accepted(session, cycle_id=cycle_id, run_id=run_id, now=now):
        return SynthesisUsageReceipt(
            cycle_id=cycle_id, run_id=run_id, status="accepted_usage_unknown", replayed=True
        )
    check_host = (
        require_preparation_producers_stopped
        if native_maintenance_settings is None
        else require_preparation_host_stopped
    )
    check_host(
        repo_root,
        env_file,
        inspector_repo_root=inspector_repo_root,
        inspector_revision=inspector_revision,
    )
    # Match the existing maintenance lock order; never wait behind a writer with a
    # different table order. Table fences also cover previously absent associated rows.
    if not await session.scalar(
        text("SELECT pg_try_advisory_xact_lock(hashtextextended('nexus:audit-chain', 2020))")
    ):
        raise ValueError(BLOCKED)
    try:
        await session.execute(
            text(
                "LOCK TABLE jobs, job_leases, job_attempts, agent_research_runs, "
                "agent_research_outputs, agent_research_events, agent_daily_budget_reservations, "
                "agent_portfolio_synthesis_runs, agent_portfolio_synthesis_outputs, "
                "agent_portfolio_synthesis_budget_reservations, agent_paper_cycle_events, "
                "strategy_decisions IN SHARE MODE NOWAIT"
            )
        )
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) == "55P03":
            raise SynthesisUsageDiagnosticError("synthesis_fence", "WRITER_BUSY") from None
        raise
    selected = None
    if native_maintenance_settings is not None:
        # Keep the same routing decision across the write. An accepted run no
        # longer appears in the unaccepted archive query.
        selected = await _native_maintenance_source(
            session,
            account_id=account_id,
            cycle_id=cycle_id,
            run_id=run_id,
            settings=native_maintenance_settings,
            repo_root=repo_root,
            env_file=env_file,
            now=now,
        )
        require_preparation_processes_quiescent(
            native_synthesis_settings=native_maintenance_settings if selected is not None else None,
        )
    proof = await _eligibility(
        session, account_id=account_id, cycle_id=cycle_id, run_id=run_id, now=now
    )
    await append_audit_event(
        session,
        actor_id=ACTOR,
        action=ACTION,
        schema_version=SCHEMA,
        payload=proof,
        occurred_at=now,
    )
    from nexus.paper.manual_request import require_manual_account_available

    await require_manual_account_available(session, account_id=account_id, now=now)
    check_host(
        repo_root,
        env_file,
        inspector_repo_root=inspector_repo_root,
        inspector_revision=inspector_revision,
    )
    if native_maintenance_settings is not None:
        checked: (
            tuple[dict[str, object], str, datetime, dict[str, object]]
            | StoppedResearchSynthesisHold
            | None
        ) = None
        if isinstance(selected, StoppedResearchSynthesisHold):
            checked = await _stopped_research_source(
                session,
                account_id=account_id,
                state=selected.state,
                repo_root=repo_root,
                env_file=env_file,
                settings=native_maintenance_settings,
            )
        elif selected is not None:
            checked = _read_native_maintenance_source(
                repo_root, env_file, native_maintenance_settings.release_revision
            )
        if checked != selected:
            raise SynthesisUsageDiagnosticError(
                "synthesis_recovery_target", "SOURCE_CONFIGURATION_CHANGED"
            )
        require_preparation_processes_quiescent(
            native_synthesis_settings=native_maintenance_settings if selected is not None else None,
        )
    return SynthesisUsageReceipt(cycle_id=cycle_id, run_id=run_id, status="accepted_usage_unknown")
