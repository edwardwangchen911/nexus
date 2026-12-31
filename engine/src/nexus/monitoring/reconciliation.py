"""Reconcile terminal native research into immutable monitor coverage, without I/O."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from sqlalchemy import DateTime, Select, String, case, cast, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.committee import MONITORING_SCOPE_PROMPT_VERSIONS
from nexus.agents.execution_authority import load_frozen_evidence
from nexus.agents.synthesis import domain_evidence
from nexus.audit.service import append_audit_event
from nexus.domain.evidence import EvidenceRef
from nexus.domain.time import require_utc
from nexus.jobs.repository import job_lease_consumed
from nexus.market.current_identity import identity_parse_scope
from nexus.monitoring.admission import finish_increment, require_increment_binding
from nexus.monitoring.installation import install_plan_from_output
from nexus.monitoring.storage import lock_security
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.monitoring import (
    MonitorCoverageReceipt,
    MonitorIncrement,
    MonitorPlan,
)
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import Job, JobLease
from nexus.persistence.models.sec_conflicts import SecDisclosureKeyConflict
from nexus.persistence.models.sec_daily import SecDurableDailyEventReceipt
from nexus.persistence.models.sec_monitor import SecDiscoveryEvent, SecDiscoveryEventRevision
from nexus.persistence.models.sec_research import SecEventResearchBinding
from nexus.research.artifact_read_scope import artifact_read_scope
from nexus.research.identity_sources import identity_source_parse_scope
from nexus.workbench.evidence_read_scope import evidence_read_scope

_CONTEXT_SOURCES = frozenset({"nexus_agent_paper_context", "nexus_price_monitor_increment"})


def can_retain_plan(
    *,
    prior_evidence: tuple[EvidenceRef, ...],
    current_evidence: tuple[EvidenceRef, ...],
    valid_until: datetime,
    now: datetime,
    vetoed: bool,
    previously_active: bool = True,
) -> bool:
    # Exact factual inputs, not an LLM inference that a new disclosure is harmless.
    def facts(refs: tuple[EvidenceRef, ...]) -> set[str]:
        return {ref.model_dump_json() for ref in refs if ref.source not in _CONTEXT_SOURCES}

    prior, current = facts(prior_evidence), facts(current_evidence)
    return (
        previously_active and not vetoed and now < valid_until and bool(prior) and prior == current
    )


async def latest_coverage(
    session: AsyncSession,
    *,
    account_id: UUID,
    instrument_id: UUID,
    now: datetime,
    kind: Literal["price", "disclosure"] = "price",
) -> MonitorCoverageReceipt | None:
    row: MonitorCoverageReceipt | None = await session.scalar(
        select(MonitorCoverageReceipt)
        .where(
            MonitorCoverageReceipt.kind == kind,
            MonitorCoverageReceipt.account_id == account_id,
            MonitorCoverageReceipt.instrument_id == instrument_id,
            MonitorCoverageReceipt.observed_at <= now,
            MonitorCoverageReceipt.status != "superseded",
        )
        .order_by(
            MonitorCoverageReceipt.research_as_of.desc(), MonitorCoverageReceipt.created_at.desc()
        )
        .limit(1)
    )
    return row


def terminal_successors(
    plan: MonitorPlan, source: AgentResearchRunRecord, now: datetime
) -> Select[tuple[AgentResearchRunRecord]]:
    return (
        select(AgentResearchRunRecord)
        .join(DataSnapshot, DataSnapshot.id == AgentResearchRunRecord.data_snapshot_id)
        .outerjoin(
            AgentPaperCycleRecord,
            DataSnapshot.payload["agent_paper_context"]["cycle_id"].astext
            == cast(AgentPaperCycleRecord.id, String),
        )
        .outerjoin(MonitorIncrement, MonitorIncrement.run_id == AgentResearchRunRecord.id)
        .where(
            or_(
                AgentPaperCycleRecord.account_id == plan.account_id,
                MonitorIncrement.account_id == plan.account_id,
                DataSnapshot.payload["independent_monitor_context"]["account_id"].astext
                == str(plan.account_id),
            ),
            AgentResearchRunRecord.instrument_id == plan.instrument_id,
            AgentResearchRunRecord.status.in_(("completed", "failed", "abstained")),
            AgentResearchRunRecord.decision_time > source.decision_time,
            AgentResearchRunRecord.decision_time <= now,
            AgentResearchRunRecord.prompt_manifest["portfolio"]["version"].astext.in_(
                MONITORING_SCOPE_PROMPT_VERSIONS
            ),
        )
        .order_by(AgentResearchRunRecord.decision_time.desc(), AgentResearchRunRecord.id.desc())
    )


async def plan_covered(session: AsyncSession, *, plan: MonitorPlan, now: datetime) -> bool:
    if plan.kind != "price":
        return False
    receipt = await latest_coverage(
        session, account_id=plan.account_id, instrument_id=plan.instrument_id, now=now
    )
    source = await session.get(AgentResearchRunRecord, plan.source_run_id)
    if source is None:
        return False
    # Native completion and monitoring adoption are separate. Until a newer
    # result is reconciled, pending old triggers cannot bypass its possible veto.
    successor = await session.scalar(terminal_successors(plan, source, now).limit(1))
    if successor is not None:
        successor_receipt = await session.scalar(
            select(MonitorCoverageReceipt).where(
                MonitorCoverageReceipt.kind == "price",
                MonitorCoverageReceipt.account_id == plan.account_id,
                MonitorCoverageReceipt.run_id == successor.id,
            )
        )
        if successor_receipt is None or successor_receipt.active_plan_id != plan.id:
            return False
    if receipt is None or receipt.active_plan_id == plan.id:
        return True
    # An explicitly installed newer source is not stopped by an older gap receipt.
    return source.decision_time > receipt.research_as_of


async def _native_finished(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    now: datetime,
    *,
    coverage_account_id: UUID | None = None,
) -> bool:
    from nexus.agents.codex_formal_stage import _formal_stage_job_hash
    from nexus.monitoring.admission import _monitor_job_finished

    jobs = tuple(
        await session.scalars(
            select(Job).where(Job.payload["run_id"].astext == str(run.id)).limit(2)
        )
    )
    if len(jobs) != 1:
        return False
    job = jobs[0]
    if job.status == "skipped":
        from nexus.monitoring.preclaim import preclaim_rejection_qualified

        return await preclaim_rejection_qualified(session, run=run, now=now)
    leases = tuple(await session.scalars(select(JobLease).where(JobLease.job_id == job.id)))
    valid_identity = bool(
        job.job_type == "agent.paper.research"
        and job.schema_version == "agent_research_job_v1"
        and job.payload == {"run_id": str(run.id)}
        and job.max_attempts == 1
        and job.manual_retry_count == 0
        and job.attempt_count == 1
        and job.scope_kind == "instrument"
        and job.scope_id == str(run.instrument_id)
        and job.effective_at == run.decision_time
        and job.input_hash == _formal_stage_job_hash(run)
        and len(leases) == 1
    )
    if not valid_identity:
        return False
    if await job_lease_consumed(session, job=job, lease=leases[0], now=now):
        staged = await session.scalar(
            text(
                "SELECT EXISTS(SELECT 1 FROM research_stage_route WHERE job_id=:job) "
                "OR EXISTS(SELECT 1 FROM research_stage_member WHERE run_id=:run)"
            ),
            {"job": job.id, "run": run.id},
        )
        if not staged:
            return True
    # Under the existing account lock, a verified zero-authorization seal
    # permits unknown coverage only. It never qualifies a consumable source.
    if (
        coverage_account_id is not None
        and run.status == "failed"
        and job.status == "failed"
        and run.settled_cost_usd is None
    ):
        from nexus.paper.history_seal import _empty_stopped_terminal, legacy_research_sealed
        from nexus.paper.manual_request import _locked_admission_inputs

        cycle_id = await session.scalar(
            text("""
                SELECT c.id FROM research_stage_member m
                JOIN agent_paper_cycles c ON c.id=m.scope_id
                WHERE m.run_id=:run AND m.job_id=:job AND c.account_id=:account
            """),
            {"run": run.id, "job": job.id, "account": coverage_account_id},
        )
        if cycle_id is not None and await _empty_stopped_terminal(
            session, cycle_id=cycle_id, run_id=run.id
        ):
            # The daily event savepoint must own its own catalog and original inputs.
            with _locked_admission_inputs(session):
                return await legacy_research_sealed(
                    session, cycle_id=cycle_id, run_id=run.id, now=now
                )
    return await _monitor_job_finished(
        session,
        run=run,
        job=job,
        leases=leases,
        now=now,
        rejected_before_claim=False,
    )


async def _scope_evidence(
    session: AsyncSession, *, run: AgentResearchRunRecord, account_id: UUID
) -> tuple[tuple[EvidenceRef, ...], MonitorIncrement | None]:
    from nexus.agents.paper_context import (
        FrozenAgentPaperContextStatus,
        read_agent_paper_research_context,
        revalidate_frozen_agent_paper_context,
    )
    from nexus.monitoring.context import is_monitor_snapshot

    snapshot = await session.get(DataSnapshot, run.data_snapshot_id)
    rows = await load_frozen_evidence(session, run, allow_fixture_evidence=False)
    from nexus.monitoring.independent_context import is_independent_snapshot
    from nexus.monitoring.independent_storage import require_independent_run

    member = None
    if is_independent_snapshot(snapshot):
        independent = await require_independent_run(session, run)
        if independent.account_id != account_id:
            raise ValueError("MONITOR_SOURCE_INVALID")
    elif is_monitor_snapshot(snapshot):
        member = await require_increment_binding(session, run)
        if member.account_id != account_id:
            raise ValueError("MONITOR_SOURCE_INVALID")
    else:
        bound = await read_agent_paper_research_context(
            session,
            snapshot_id=run.data_snapshot_id,
            instrument_id=run.instrument_id,
            as_of=run.decision_time,
        )
        cycle = (
            None if bound is None else await session.get(AgentPaperCycleRecord, bound[0].cycle_id)
        )
        status = await revalidate_frozen_agent_paper_context(
            session, run=run, evidence_records=rows
        )
        if (
            cycle is None
            or cycle.account_id != account_id
            or status is not FrozenAgentPaperContextStatus.VALID
        ):
            raise ValueError("MONITOR_SOURCE_INVALID")
    return tuple(domain_evidence(row) for row in rows), member


async def reconcile_account_results(
    session: AsyncSession,
    *,
    account_id: UUID,
    instrument_ids: tuple[UUID, ...],
    now: datetime,
    reconcile_earlier_daily_sec: bool = False,
    completed_run_ids: frozenset[UUID] | None = None,
) -> dict[str, object]:
    with (
        identity_parse_scope(),
        identity_source_parse_scope(),
        evidence_read_scope(session),
        artifact_read_scope(session),
    ):
        return await _reconcile_candidates(
            session,
            account_id=account_id,
            instrument_ids=instrument_ids,
            now=now,
            reconcile_earlier_daily_sec=reconcile_earlier_daily_sec,
            completed_run_ids=completed_run_ids,
        )


async def _reconcile_daily_sec_receipts(
    session: AsyncSession,
    *,
    account_id: UUID,
    run: AgentResearchRunRecord,
    now: datetime,
    unclaimed_only: bool = False,
) -> None:
    from nexus.monitoring.durable_sec_daily import record_durable_sec_daily_consumption
    from nexus.monitoring.source_qualification import load_qualified_source

    async with session.begin_nested():
        if not await _native_finished(session, run, now):
            return
        output = await session.scalar(
            select(AgentResearchOutputRecord).where(
                AgentResearchOutputRecord.run_id == run.id,
                AgentResearchOutputRecord.role.is_(None),
                AgentResearchOutputRecord.status == "completed",
            )
        )
        if output is not None:
            qualified = await load_qualified_source(
                session, account_id=account_id, output_id=output.id, now=now
            )
            await record_durable_sec_daily_consumption(
                session,
                qualified=qualified,
                account_id=account_id,
                now=now,
                unclaimed_only=unclaimed_only,
            )


async def _earlier_daily_sec_runs(
    session: AsyncSession,
    *,
    account_id: UUID,
    instrument_ids: tuple[UUID, ...],
    latest_ids: tuple[UUID, ...],
    now: datetime,
) -> tuple[AgentResearchRunRecord, ...]:
    """Find unrecorded receipts independently of the latest plan candidate per stock."""
    context = DataSnapshot.payload["agent_paper_context"]
    expiry = AgentResearchOutputRecord.intent["valid_until"].astext
    valid_until = case(
        (
            func.pg_input_is_valid(expiry, "timestamp with time zone"),
            cast(expiry, DateTime(timezone=True)),
        )
    )
    event_id = cast(SecDiscoveryEvent.id, String)
    frozen_item = func.jsonb_build_array(func.jsonb_build_object("event_id", event_id))
    addressed_item = func.jsonb_build_array(
        func.jsonb_build_object("event_id", event_id, "status", "addressed")
    )
    eligible_event = (
        select(SecDiscoveryEvent.id)
        .where(
            SecDiscoveryEvent.account_id == account_id,
            SecDiscoveryEvent.instrument_id == AgentResearchRunRecord.instrument_id,
            SecDiscoveryEvent.observation_receipt_id.is_(None),
            SecDiscoveryEvent.first_seen_at <= AgentResearchRunRecord.decision_time,
            func.sec_durable_active(SecDiscoveryEvent.rule_id),
            context["pending_durable_sec"]["events"].contains(frozen_item),
            AgentResearchOutputRecord.intent["durable_sec_pending_proposal"]["items"].contains(
                addressed_item
            ),
            ~select(SecDurableDailyEventReceipt.id)
            .where(SecDurableDailyEventReceipt.event_id == SecDiscoveryEvent.id)
            .exists(),
            ~select(SecEventResearchBinding.id)
            .where(SecEventResearchBinding.event_id == SecDiscoveryEvent.id)
            .exists(),
            ~select(SecDiscoveryEventRevision.id)
            .where(SecDiscoveryEventRevision.event_id == SecDiscoveryEvent.id)
            .exists(),
            ~select(SecDisclosureKeyConflict.id)
            .where(
                SecDisclosureKeyConflict.account_id == SecDiscoveryEvent.account_id,
                SecDisclosureKeyConflict.instrument_id == SecDiscoveryEvent.instrument_id,
                SecDisclosureKeyConflict.event_key == SecDiscoveryEvent.event_key,
            )
            .exists(),
        )
        .correlate(AgentResearchRunRecord, AgentResearchOutputRecord, DataSnapshot)
        .exists()
    )
    terminal_output = (
        select(AgentResearchOutputRecord.id)
        .where(
            AgentResearchOutputRecord.run_id == AgentResearchRunRecord.id,
            AgentResearchOutputRecord.role.is_(None),
            AgentResearchOutputRecord.status == "completed",
            AgentResearchOutputRecord.created_at <= now,
            valid_until >= now,
            eligible_event,
        )
        .correlate(AgentResearchRunRecord, DataSnapshot)
        .exists()
    )
    return tuple(
        await session.scalars(
            select(AgentResearchRunRecord)
            .join(DataSnapshot, DataSnapshot.id == AgentResearchRunRecord.data_snapshot_id)
            .join(
                AgentPaperCycleRecord,
                cast(AgentPaperCycleRecord.id, String) == context["cycle_id"].astext,
            )
            .where(
                AgentPaperCycleRecord.account_id == account_id,
                AgentResearchRunRecord.instrument_id.in_(instrument_ids),
                AgentResearchRunRecord.id.not_in(latest_ids),
                AgentResearchRunRecord.status == "completed",
                AgentResearchRunRecord.settled_cost_usd.is_not(None),
                AgentResearchRunRecord.decision_time <= now,
                AgentResearchRunRecord.created_at <= now,
                AgentResearchRunRecord.prompt_manifest["portfolio"]["version"].astext.in_(
                    MONITORING_SCOPE_PROMPT_VERSIONS
                ),
                terminal_output,
            )
            .order_by(AgentResearchRunRecord.decision_time.desc(), AgentResearchRunRecord.id.desc())
        )
    )


async def _reconcile_candidates(
    session: AsyncSession,
    *,
    account_id: UUID,
    instrument_ids: tuple[UUID, ...],
    now: datetime,
    reconcile_earlier_daily_sec: bool,
    completed_run_ids: frozenset[UUID] | None,
) -> dict[str, object]:
    from nexus.paper.candidate_batch import CandidateBatchInput

    now = require_utc(now)
    instrument_ids = CandidateBatchInput(instrument_ids=instrument_ids).instrument_ids
    await lock_portfolio_account(session, account_id)
    # Exact persisted account lineage; do not infer ownership from symbol/model.
    candidates = tuple(
        await session.scalars(
            select(AgentResearchRunRecord)
            .join(DataSnapshot, DataSnapshot.id == AgentResearchRunRecord.data_snapshot_id)
            .outerjoin(
                AgentPaperCycleRecord,
                DataSnapshot.payload["agent_paper_context"]["cycle_id"].astext
                == cast(AgentPaperCycleRecord.id, String),
            )
            .outerjoin(MonitorIncrement, MonitorIncrement.run_id == AgentResearchRunRecord.id)
            .where(
                or_(
                    AgentPaperCycleRecord.account_id == account_id,
                    MonitorIncrement.account_id == account_id,
                    DataSnapshot.payload["independent_monitor_context"]["account_id"].astext
                    == str(account_id),
                ),
                AgentResearchRunRecord.instrument_id.in_(instrument_ids),
                AgentResearchRunRecord.status.in_(("completed", "failed", "abstained")),
                AgentResearchRunRecord.decision_time <= now,
                AgentResearchRunRecord.prompt_manifest["portfolio"]["version"].astext.in_(
                    MONITORING_SCOPE_PROMPT_VERSIONS
                ),
            )
            .distinct(AgentResearchRunRecord.instrument_id)
            .order_by(
                AgentResearchRunRecord.instrument_id,
                AgentResearchRunRecord.decision_time.desc(),
                AgentResearchRunRecord.id.desc(),
            )
        )
    )
    counts = {
        "recorded": 0,
        "installed": 0,
        "retained": 0,
        "gap": 0,
        "unknown": 0,
        "unverified": 0,
        "superseded": 0,
        "awaiting_native_finish": 0,
    }
    for run in candidates:
        # Select latest first so a late completion cannot revive a superseded run.
        if completed_run_ids is not None and run.id not in completed_run_ids:
            continue
        snapshot = await session.get(DataSnapshot, run.data_snapshot_id)
        paper = (
            None
            if snapshot is None
            else (
                snapshot.payload.get("agent_paper_context")
                or snapshot.payload.get("independent_monitor_context")
            )
        )
        if (
            isinstance(paper, dict)
            and paper.get("pending_durable_sec") is not None
            and run.status == "completed"
        ):
            try:
                await _reconcile_daily_sec_receipts(
                    session, account_id=account_id, run=run, now=now, unclaimed_only=True
                )
            except ValueError:
                counts["unverified"] += 1
        if isinstance(paper, dict) and paper.get("pending_monitoring_v2") is not None:
            from nexus.monitoring.daily_v2_reconciliation import (
                DailyEventReplacementRejected,
                reconcile_daily_event_run,
                record_daily_event_replacement_gap,
            )

            try:
                async with session.begin_nested():
                    daily_receipts = await reconcile_daily_event_run(
                        session, account_id=account_id, run=run, now=now, new_receipts_only=True
                    )
            except DailyEventReplacementRejected:
                daily_receipts = await record_daily_event_replacement_gap(
                    session, account_id=account_id, run=run, now=now
                )
            except ValueError:
                # Existing damaged/partial proof is a refusal, not an empty queue
                # that may dispatch another research job.
                counts["unverified"] += 1
                continue
            if daily_receipts is None:
                counts["awaiting_native_finish"] += 1
            else:
                for daily_receipt in daily_receipts:
                    counts["recorded"] += 1
                    counts[daily_receipt.status] += 1
            continue
        existing = await session.scalar(
            select(MonitorCoverageReceipt).where(
                MonitorCoverageReceipt.kind == "price",
                MonitorCoverageReceipt.account_id == account_id,
                MonitorCoverageReceipt.run_id == run.id,
            )
        )
        mixed_member = await session.scalar(
            select(MonitorIncrement).where(
                MonitorIncrement.run_id == run.id, MonitorIncrement.batch_id.is_not(None)
            )
        )
        if mixed_member is not None:
            if existing is not None:
                continue
            from nexus.monitoring.mixed_reconciliation import (
                MixedReplacementRejected,
                reconcile_mixed_run,
                record_replacement_gap,
            )

            try:
                async with session.begin_nested():
                    mixed_receipts = await reconcile_mixed_run(
                        session, account_id=account_id, run=run, member=mixed_member, now=now
                    )
            except MixedReplacementRejected as rejected:
                await finish_increment(
                    session, account_id=account_id, trigger_id=mixed_member.trigger_id, now=now
                )
                mixed_receipts = await record_replacement_gap(
                    session, account_id=account_id, run=run, rejected=rejected, now=now
                )

            if mixed_receipts is None:
                counts["awaiting_mixed_review"] = counts.get("awaiting_mixed_review", 0) + 1
            else:
                for mixed_receipt in mixed_receipts:
                    counts["recorded"] += 1
                    counts[mixed_receipt.status] += 1
            continue
        kinds: tuple[Literal["price", "disclosure"], ...] = ("price",)
        # Ordinary daily research adopts each independently audited kind. A
        # price-only incremental review cannot acquire disclosure authority.
        if isinstance(paper, dict) and (
            paper.get("disclosure_monitoring") is not None
            or await session.scalar(
                select(MonitorPlan.id)
                .where(
                    MonitorPlan.kind == "disclosure",
                    MonitorPlan.account_id == account_id,
                    MonitorPlan.instrument_id == run.instrument_id,
                )
                .limit(1)
            )
            is not None
        ):
            kinds = ("price", "disclosure")
        if existing is not None and (
            kinds == ("price",)
            or await session.scalar(
                select(MonitorCoverageReceipt.id).where(
                    MonitorCoverageReceipt.kind == "disclosure",
                    MonitorCoverageReceipt.account_id == account_id,
                    MonitorCoverageReceipt.run_id == run.id,
                )
            )
            is not None
        ):
            continue
        if not await _native_finished(session, run, now, coverage_account_id=account_id):
            counts["awaiting_native_finish"] += 1
            continue
        receipts = []
        try:
            # Both newly adopted kinds share a savepoint. A legal absent
            # proposal is a per-kind gap; a failed declared installation rolls
            # back this operation's plans, coverage and legacy consumption.
            async with session.begin_nested():
                await _require_independent_predecessor_pair(
                    session, account_id=account_id, run=run, now=now
                )
                verified_scope = None
                for kind in kinds:
                    if (
                        await session.scalar(
                            select(MonitorCoverageReceipt.id).where(
                                MonitorCoverageReceipt.kind == kind,
                                MonitorCoverageReceipt.account_id == account_id,
                                MonitorCoverageReceipt.run_id == run.id,
                            )
                        )
                        is not None
                    ):
                        continue
                    if verified_scope is None:
                        await lock_security(
                            session, account_id=account_id, instrument_id=run.instrument_id
                        )
                        verified_scope = await _scope_evidence(
                            session, run=run, account_id=account_id
                        )
                    receipt = await _record_validated_kind(
                        session,
                        account_id=account_id,
                        run=run,
                        now=now,
                        kind=kind,
                        atomic_pair=len(kinds) == 2,
                        scope=verified_scope,
                    )
                    if receipt is not None:
                        receipts.append(receipt)
        except ValueError as error:
            receipts = []
            pair_rejected = isinstance(error, _OrdinaryReplacementRejected)
            reason = str(error) if pair_rejected else "MONITOR_SOURCE_UNVERIFIED"
            status = (
                "superseded"
                if reason == "MONITOR_SOURCE_SUPERSEDED"
                else "gap"
                if pair_rejected
                else "unverified"
            )
            for kind in kinds:
                if (
                    await session.scalar(
                        select(MonitorCoverageReceipt.id).where(
                            MonitorCoverageReceipt.kind == kind,
                            MonitorCoverageReceipt.account_id == account_id,
                            MonitorCoverageReceipt.run_id == run.id,
                        )
                    )
                    is not None
                ):
                    continue
                receipt = MonitorCoverageReceipt(
                    kind=kind,
                    account_id=account_id,
                    instrument_id=run.instrument_id,
                    run_id=run.id,
                    output_id=None,
                    prior_plan_id=None,
                    active_plan_id=None,
                    research_as_of=run.decision_time,
                    observed_at=now,
                    status=status,
                    reason=reason,
                    quality_status=None,
                )
                session.add(receipt)
                await session.flush()
                await append_audit_event(
                    session,
                    actor_id="research-monitor",
                    action="research.monitor.coverage_recorded",
                    schema_version="monitor_coverage_v1",
                    occurred_at=now,
                    payload={
                        "receipt_id": str(receipt.id),
                        "run_id": str(run.id),
                        "status": status,
                        "reason": reason,
                        "active_plan_id": None,
                    },
                )
                receipts.append(receipt)
        for receipt in receipts:
            counts["recorded"] += 1
            counts[receipt.status] += 1
        if not receipts:
            # Existing per-kind receipts are idempotent; a legacy increment
            # without a terminal finish remains explicitly pending.
            if not await session.scalar(
                select(MonitorCoverageReceipt.id)
                .where(
                    MonitorCoverageReceipt.account_id == account_id,
                    MonitorCoverageReceipt.run_id == run.id,
                )
                .limit(1)
            ):
                counts["awaiting_native_finish"] += 1
    # A newer terminal Run controls plan reconciliation, but has no authority to
    # discard an independently addressed event from an earlier settled daily result.
    if reconcile_earlier_daily_sec:
        earlier = await _earlier_daily_sec_runs(
            session,
            account_id=account_id,
            instrument_ids=instrument_ids,
            latest_ids=tuple(candidate.id for candidate in candidates),
            now=now,
        )
        for run in earlier:
            try:
                await _reconcile_daily_sec_receipts(
                    session, account_id=account_id, run=run, now=now, unclaimed_only=True
                )
            except ValueError:
                counts["unverified"] += 1
    return {
        "status": "reconciled",
        **counts,
        "execution_locked": True,
        "model_requests": 0,
        "provider_requests": 0,
    }


class _OrdinaryReplacementRejected(ValueError):
    """Roll back a new ordinary daily replacement before recording its refusal."""


async def _require_independent_predecessor_pair(
    session: AsyncSession, *, account_id: UUID, run: AgentResearchRunRecord, now: datetime
) -> None:
    from nexus.monitoring.independent_context import is_independent_snapshot
    from nexus.monitoring.independent_storage import require_independent_run
    from nexus.monitoring.source_qualification import load_qualified_source

    snapshot = await session.get(DataSnapshot, run.data_snapshot_id)
    if not is_independent_snapshot(snapshot):
        return
    await lock_security(session, account_id=account_id, instrument_id=run.instrument_id)
    context = await require_independent_run(session, run)
    if context.account_id != account_id:
        raise ValueError("MONITOR_SOURCE_INVALID")
    for frozen in context.predecessors:
        current = await session.scalar(
            select(MonitorPlan)
            .where(
                MonitorPlan.account_id == account_id,
                MonitorPlan.instrument_id == run.instrument_id,
                MonitorPlan.kind == frozen.kind,
            )
            .order_by(MonitorPlan.generation.desc())
            .limit(1)
        )
        if current is not None and current.source_run_id == run.id:
            # A previously installed result from this exact run is idempotent,
            # but its original proposal and predecessor still need proof.
            source = await load_qualified_source(
                session, account_id=account_id, output_id=current.source_output_id, now=now
            )
            proposal = (
                source.intent.monitoring_proposal
                if frozen.kind == "price"
                else source.intent.disclosure_proposal
            )
            if (
                source.run.id != run.id
                or proposal is None
                or current.predecessor_id != frozen.plan_id
                or current.generation != (frozen.generation or 0) + 1
                or current.data_snapshot_id != run.data_snapshot_id
                or current.source_hash != source.output.content_hash
                or current.condition != proposal.condition.model_dump(mode="json")
            ):
                raise ValueError("MONITOR_SOURCE_INVALID")
            continue
        if (None if current is None else current.id) != frozen.plan_id or (
            None if current is None else current.generation
        ) != frozen.generation:
            raise _OrdinaryReplacementRejected("MONITOR_SOURCE_SUPERSEDED")


async def _record_validated_kind(
    session: AsyncSession,
    *,
    account_id: UUID,
    run: AgentResearchRunRecord,
    now: datetime,
    kind: Literal["price", "disclosure"],
    atomic_pair: bool,
    scope: tuple[tuple[EvidenceRef, ...], MonitorIncrement | None],
) -> MonitorCoverageReceipt | None:
    evidence, member = scope
    if member is not None:
        if kind != "price":
            raise ValueError("MONITOR_SOURCE_INVALID")
        trigger = await finish_increment(
            session, account_id=account_id, trigger_id=member.trigger_id, now=now
        )
        if trigger.status not in {"completed", "failed", "unknown"}:
            return None
    prior = await session.scalar(
        select(MonitorPlan)
        .where(
            MonitorPlan.kind == kind,
            MonitorPlan.account_id == account_id,
            MonitorPlan.instrument_id == run.instrument_id,
        )
        .order_by(MonitorPlan.generation.desc())
        .limit(1)
    )
    previous = await latest_coverage(
        session, account_id=account_id, instrument_id=run.instrument_id, now=now, kind=kind
    )
    prior_run = (
        None if prior is None else await session.get(AgentResearchRunRecord, prior.source_run_id)
    )
    superseded = (
        previous is not None
        and previous.research_as_of >= run.decision_time
        or prior_run is not None
        and prior_run.id != run.id
        and prior_run.decision_time >= run.decision_time
        or member is not None
        and prior is not None
        and prior.id != member.plan_id
        and prior.source_run_id != run.id
    )
    reservation = await session.scalar(
        select(AgentDailyBudgetReservationRecord).where(
            AgentDailyBudgetReservationRecord.run_id == run.id
        )
    )
    from nexus.monitoring.preclaim import preclaim_rejection_qualified

    rejected_before_claim = await preclaim_rejection_qualified(session, run=run, now=now)
    known = rejected_before_claim or (
        reservation is not None
        and reservation.state == "settled"
        and run.input_tokens is not None
        and run.output_tokens is not None
        and run.settled_cost_usd is not None
        and reservation.settled_usd == run.settled_cost_usd
    )
    status, reason, quality, active, output_id = "gap", "MONITOR_RUN_FAILED", None, None, None
    if rejected_before_claim:
        reason = "MONITOR_CAPACITY_REJECTED"
    vetoed = False
    if superseded:
        status, reason = "superseded", "MONITOR_SOURCE_SUPERSEDED"
    elif not known:
        status, reason = "unknown", "MONITOR_UNKNOWN_USAGE"
        # A sealed empty formal attempt can report the gap, never re-enable
        # a predecessor, even if the frozen evidence would otherwise match.
        if (
            prior is not None
            and run.status == "failed"
            and run.actor_id == "local-agent-paper-cycle"
        ):
            vetoed = bool(
                await session.scalar(
                    text(
                        "SELECT evidence='[]'::jsonb FROM research_stage_terminal WHERE run_id=:run"
                    ),
                    {"run": run.id},
                )
            )
    elif run.status == "completed":
        from nexus.monitoring.source_qualification import load_qualified_source

        terminal = await session.scalar(
            select(AgentResearchOutputRecord).where(
                AgentResearchOutputRecord.run_id == run.id,
                AgentResearchOutputRecord.role.is_(None),
                AgentResearchOutputRecord.status == "completed",
            )
        )
        if terminal is not None:
            output_id = terminal.id
            try:
                qualified = await load_qualified_source(
                    session, account_id=account_id, output_id=terminal.id, now=now
                )
                from nexus.monitoring.daily_consumption import record_daily_consumption

                if kind == "price":
                    async with session.begin_nested():
                        await record_daily_consumption(
                            session, qualified=qualified, account_id=account_id, now=now
                        )
                quality = qualified.intent.quality_status
                vetoed = any(
                    row.role == "evidence_audit" and row.vote != "support"
                    for row in qualified.role_outputs
                )
                for row in qualified.role_outputs:
                    review = row.monitoring_review if kind == "price" else row.disclosure_review
                    vetoed = vetoed or review is not None and review.decision == "rejected"
                declared = (
                    qualified.intent.monitoring_proposal
                    if kind == "price"
                    else qualified.intent.disclosure_proposal
                )
                if vetoed:
                    reason = "MONITOR_AUDIT_REJECTED"
                elif declared is None:
                    reason = "MONITOR_NO_APPROVED_CONDITION"
                else:
                    from nexus.monitoring.disclosure_installation import install_disclosure_plan

                    installer = (
                        install_plan_from_output if kind == "price" else install_disclosure_plan
                    )
                    try:
                        async with session.begin_nested():
                            installed = await installer(
                                session,
                                account_id=account_id,
                                output_id=terminal.id,
                                expected_predecessor_id=(
                                    member.plan_id
                                    if member is not None
                                    else None
                                    if prior is None
                                    else prior.predecessor_id
                                    if prior.source_run_id == run.id
                                    else prior.id
                                ),
                                now=now,
                            )
                        active, status = installed.id, "installed"
                        reason = (
                            "MONITOR_PARTIAL_CONDITION_APPROVED"
                            if quality == "partial"
                            else "MONITOR_INSTALLED"
                        )
                    except ValueError as error:
                        if atomic_pair:
                            raise _OrdinaryReplacementRejected(
                                "MONITOR_SOURCE_SUPERSEDED"
                                if str(error)
                                in {"MONITOR_PLAN_CONFLICT", "MONITOR_SOURCE_NOT_NEWER"}
                                else "MONITOR_CONDITION_REPLACEMENT_REJECTED"
                            ) from None
                        if str(error) in {"MONITOR_PLAN_CONFLICT", "MONITOR_SOURCE_NOT_NEWER"}:
                            status, reason = "superseded", "MONITOR_SOURCE_SUPERSEDED"
                        else:
                            reason = "MONITOR_NO_APPROVED_CONDITION"
            except _OrdinaryReplacementRejected:
                raise
            except ValueError:
                if atomic_pair:
                    raise _OrdinaryReplacementRejected(
                        "MONITOR_CONDITION_REPLACEMENT_REJECTED"
                    ) from None
                vetoed, reason = True, "MONITOR_SOURCE_INVALID"
    if status in {"gap", "unknown"} and prior is not None and not vetoed:
        assert prior_run is not None
        old = tuple(
            domain_evidence(row)
            for row in await load_frozen_evidence(session, prior_run, allow_fixture_evidence=False)
        )
        if can_retain_plan(
            prior_evidence=old,
            current_evidence=evidence,
            valid_until=prior.valid_until,
            now=now,
            vetoed=vetoed,
            previously_active=(
                previous is None
                or previous.active_plan_id == prior.id
                or prior_run.decision_time > previous.research_as_of
            ),
        ):
            active = prior.id
            if status != "unknown":
                status, reason = "retained", "MONITOR_PRIOR_EVIDENCE_UNCHANGED"
    receipt = MonitorCoverageReceipt(
        kind=kind,
        account_id=account_id,
        instrument_id=run.instrument_id,
        run_id=run.id,
        output_id=output_id,
        prior_plan_id=None if prior is None else prior.id,
        active_plan_id=active,
        research_as_of=run.decision_time,
        observed_at=now,
        status=status,
        reason=reason,
        quality_status=quality,
    )
    session.add(receipt)
    await session.flush()
    await append_audit_event(
        session,
        actor_id="research-monitor",
        action="research.monitor.coverage_recorded",
        schema_version="monitor_coverage_v1",
        occurred_at=now,
        payload={
            "receipt_id": str(receipt.id),
            "run_id": str(run.id),
            "status": status,
            "reason": reason,
            "active_plan_id": None if active is None else str(active),
        },
    )
    return receipt
