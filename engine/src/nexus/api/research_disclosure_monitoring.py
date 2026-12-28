"""Saved SEC coverage and per-event review, without collecting or admitting work."""

import json
from datetime import datetime
from typing import Literal
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.committee import CommitteeRoleOutput
from nexus.api.research_failure import read_failed_increment_terminal
from nexus.api.research_monitoring import _REASONS, state_without_source_plan
from nexus.api.schemas.research_monitoring import (
    NoticeCloseoutReason,
    ResearchDisclosureMonitorCheck,
    ResearchDisclosureMonitoringView,
    ResearchDisclosureMonitorTrigger,
    UsageStatus,
)
from nexus.domain.time import require_utc
from nexus.monitoring.batches import disclosure_source_current
from nexus.monitoring.contracts import DisclosureReviewCondition
from nexus.monitoring.daily_v2_consumption import validate_daily_event_receipt
from nexus.monitoring.disclosure_contracts import DisclosureMonitoringProposal
from nexus.monitoring.mixed_context import MixedMonitorContext
from nexus.monitoring.mixed_contracts import canonical_hash, compile_mixed_proposal
from nexus.monitoring.source_qualification import QualifiedSource, load_qualified_source
from nexus.outbox.failure import FailureReason, read_delivery_failure
from nexus.persistence.models.agents import AgentResearchOutputRecord, AgentResearchRunRecord
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.monitoring import (
    MonitorCheck,
    MonitorCoverageReceipt,
    MonitorDailyEventReceipt,
    MonitorIncrement,
    MonitorMixedEventReceipt,
    MonitorObservationBatch,
    MonitorPlan,
    MonitorTrigger,
)
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import Job, OutboxDeliveryAttempt, OutboxEvent
from nexus.persistence.models.sec_refreeze import SecResearchBatchSupersession
from nexus.persistence.models.sec_research import SecEventResearchBinding
from nexus.strategy.intents import ResearchIntent

type EventReview = Literal["addressed", "unresolved", "unverified", "not_performed"]


async def _legacy_notice_diagnostics(
    session: AsyncSession, notification: OutboxEvent, now: datetime
) -> tuple[FailureReason | None, NoticeCloseoutReason | None]:
    finished = notification.dead_lettered_at
    code = notification.last_error_code
    if finished is None or finished > now or code not in {"PUBLISHER_FAILED", "LEASE_EXPIRED"}:
        return None, None
    attempt = await session.scalar(
        select(OutboxDeliveryAttempt).where(
            OutboxDeliveryAttempt.outbox_event_id == notification.id,
            OutboxDeliveryAttempt.attempt_no == notification.attempt_count,
            OutboxDeliveryAttempt.outcome == ("lost" if code == "LEASE_EXPIRED" else "failed"),
            OutboxDeliveryAttempt.error_code == code,
            OutboxDeliveryAttempt.started_at >= notification.created_at,
            OutboxDeliveryAttempt.started_at <= finished,
            OutboxDeliveryAttempt.finished_at == finished,
            OutboxDeliveryAttempt.created_at <= now,
        )
    )
    if attempt is None:
        return None, None
    if code == "LEASE_EXPIRED":
        if (
            notification.published_at is None
            and notification.attempt_count == notification.max_attempts
            and attempt.worker_id.startswith("bark-notifications-")
        ):
            return None, "lease_expired"
        return None, None
    detail = await read_delivery_failure(
        session,
        event_id=notification.id,
        attempt_no=notification.attempt_count,
        as_of=now,
        finished_at=finished,
    )
    return (None if detail is None else FailureReason(detail["reason"])), None


async def _usage(
    session: AsyncSession, run: AgentResearchRunRecord | None, now: datetime
) -> UsageStatus:
    if run is None or run.created_at > now or run.status == "prepared":
        return "not_started"
    if run.status in {"completed", "failed", "abstained"}:
        job = await session.scalar(select(Job).where(Job.payload == {"run_id": str(run.id)}))
        if job is None or job.finished_at is None or job.finished_at > now:
            return "unknown"
    if (
        run.settled_cost_usd is not None
        and run.input_tokens is not None
        and run.output_tokens is not None
    ):
        return "known"
    return "unknown" if run.status in {"completed", "failed", "abstained"} else "in_progress"


async def _account(
    session: AsyncSession, run: AgentResearchRunRecord, now: datetime
) -> UUID | None:
    snapshot = await session.get(DataSnapshot, run.data_snapshot_id)
    if (
        snapshot is None
        or max(
            snapshot.created_at, snapshot.observed_at, snapshot.available_at, snapshot.received_at
        )
        > now
    ):
        return None
    member = await session.scalar(
        select(MonitorIncrement).where(
            MonitorIncrement.run_id == run.id,
            MonitorIncrement.instrument_id == run.instrument_id,
            MonitorIncrement.snapshot_id == run.data_snapshot_id,
            MonitorIncrement.created_at <= now,
        )
    )
    if member is not None:
        return member.account_id
    from nexus.monitoring.independent_context import is_independent_snapshot
    from nexus.monitoring.independent_storage import require_independent_run

    if is_independent_snapshot(snapshot):
        try:
            return (await require_independent_run(session, run)).account_id
        except ValueError:
            return None
    paper = snapshot.payload.get("agent_paper_context")
    if not isinstance(paper, dict) or paper.get("instrument_id") != str(run.instrument_id):
        return None
    try:
        cycle_id = UUID(str(paper["cycle_id"]))
    except (KeyError, ValueError):
        return None
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    return (
        None
        if cycle is None or cycle.created_at > now or cycle.decision_time != run.decision_time
        else cycle.account_id
    )


async def _mixed_review(
    session: AsyncSession,
    trigger: MonitorTrigger,
    child: AgentResearchRunRecord | None,
    proof: MonitorMixedEventReceipt | None,
    now: datetime,
    cache: dict[tuple[UUID, UUID], QualifiedSource],
) -> EventReview:
    if child is None or child.created_at > now or child.status in {"prepared", "running"}:
        return "unverified" if proof is not None else "not_performed"
    if child.status != "completed":
        return "unverified"
    try:
        output = await session.scalar(
            select(AgentResearchOutputRecord).where(
                AgentResearchOutputRecord.run_id == child.id,
                AgentResearchOutputRecord.role.is_(None),
                AgentResearchOutputRecord.status == "completed",
                AgentResearchOutputRecord.created_at <= now,
            )
        )
        job = await session.scalar(select(Job).where(Job.payload == {"run_id": str(child.id)}))
        if output is None or job is None or job.finished_at is None or job.finished_at > now:
            return "unverified"
        key = (child.id, output.id)
        source = cache.get(key)
        if source is None:
            source = await load_qualified_source(
                session, account_id=trigger.account_id, output_id=output.id, now=job.finished_at
            )
            if not isinstance(source.context, MixedMonitorContext):
                return "unverified"
            cache[key] = source
        context = source.context
        if not isinstance(context, MixedMonitorContext) or context.batch_id != trigger.batch_id:
            return "unverified"
        roles = {row.role: row for row in source.role_outputs}
        candidate = roles["market_state"].mixed_event_proposal
        if candidate is None:
            return "unverified"
        reviews = {
            str(role): row.mixed_event_review
            for role, row in roles.items()
            if role in {"bear", "evidence_audit"} and row.mixed_event_review is not None
        }
        proposal = compile_mixed_proposal(
            candidate,
            reviews,
            context=context.model_dump(mode="json"),
            evidence_refs=source.evidence,
            audit_vote=roles["evidence_audit"].vote,
            adoption_hash=roles["portfolio"].mixed_event_adoption_hash,
        )
        item = next((row for row in proposal.items if row.trigger_id == trigger.id), None)
        if item is None or item.kind != "disclosure" or item.event_key != trigger.event_key:
            return "unverified"
        if proof is None:
            return "unresolved" if item.status == "unresolved" else "unverified"
        if (
            proof.account_id != trigger.account_id
            or proof.instrument_id != trigger.instrument_id
            or proof.batch_id != trigger.batch_id
            or proof.run_id != child.id
            or proof.output_id != output.id
            or proof.materials_snapshot_id != context.materials_snapshot_id
            or proof.context_hash != proposal.context_hash
            or proof.proposal_hash != proposal.content_hash
            or proof.review_hash
            != canonical_hash({key: row.model_dump(mode="json") for key, row in reviews.items()})
            or proof.observed_at < job.finished_at
            or item.status != "addressed"
        ):
            return "unverified"
        coverage = tuple(
            await session.scalars(
                select(MonitorCoverageReceipt).where(
                    MonitorCoverageReceipt.run_id == child.id,
                    MonitorCoverageReceipt.output_id == output.id,
                    MonitorCoverageReceipt.account_id == trigger.account_id,
                    MonitorCoverageReceipt.instrument_id == trigger.instrument_id,
                    MonitorCoverageReceipt.research_as_of == child.decision_time,
                    MonitorCoverageReceipt.observed_at == proof.observed_at,
                    MonitorCoverageReceipt.created_at <= now,
                    MonitorCoverageReceipt.status.in_(
                        ("installed", "retained", "gap", "superseded")
                    ),
                )
            )
        )
        if (
            trigger.status != "completed"
            or len(coverage) != 2
            or {row.kind for row in coverage} != {"price", "disclosure"}
        ):
            return "unverified"
        return "addressed"
    except (ValueError, KeyError, TypeError):
        return "unverified"


async def _comparison_boundary(
    session: AsyncSession, check: MonitorCheck, plan: MonitorPlan
) -> tuple[datetime, datetime] | None:
    """Read saved custody bindings only; page loads never fetch or rebuild source archives."""
    from nexus.monitoring.disclosure_forward import ForwardObservation
    from nexus.monitoring.disclosure_inheritance import read_binding

    if not isinstance(check.observation, dict) or "policy" not in check.observation:
        return None
    document = dict(check.observation)
    if "entry" in document:
        document["added"] = [document.pop("entry")]
    from nexus.monitoring.recent_positive_policy import (
        POLICY as RECENT_POLICY,
    )
    from nexus.monitoring.recent_positive_policy import (
        RecentPositiveObservation,
        read_policy,
    )

    observation: ForwardObservation | RecentPositiveObservation
    from nexus.monitoring.recent_positive_chain import (
        POLICY as CHAIN_POLICY,
    )
    from nexus.monitoring.recent_positive_chain import (
        ChainPositiveObservation,
        read_member,
    )

    if document.get("policy") == CHAIN_POLICY:
        observation = ChainPositiveObservation.model_validate_json(json.dumps(document))
        member = await read_member(session, plan, check.checked_at)
        if member is None or (
            member[0].id,
            member[0].revision,
            member[1].scope_snapshot_id,
            member[1].scope_hash,
        ) != (
            observation.policy_snapshot_id,
            observation.policy_hash,
            observation.scope_snapshot_id,
            observation.scope_hash,
        ):
            raise ValueError("SEC_POSITIVE_CHAIN_SCOPE_INVALID")
    elif document.get("policy") == RECENT_POLICY:
        observation = RecentPositiveObservation.model_validate_json(json.dumps(document))
        selected = await read_policy(session, plan, check.checked_at)
        if selected is None or (selected[0].id, selected[0].revision) != (
            observation.policy_snapshot_id,
            observation.policy_hash,
        ):
            raise ValueError("SEC_RECENT_POSITIVE_POLICY_INVALID")
    else:
        observation = ForwardObservation.model_validate_json(json.dumps(document))
    binding = await read_binding(session, plan, check.checked_at)
    if binding is None:
        raise ValueError("SEC_INDEX_FORWARD_ORIGIN_INVALID")
    row, _, _, origin = binding
    if (
        row.id != observation.origin_id
        or (origin.capture_id, origin.capture_hash, origin.effective_at)
        != (
            observation.comparison_snapshot_id,
            observation.comparison_hash,
            observation.comparison_from,
        )
        or (
            observation.plan_id,
            observation.instrument_id,
            observation.baseline_snapshot_id,
            observation.baseline_as_of,
            observation.baseline_hash,
        )
        != (
            plan.id,
            plan.instrument_id,
            origin.baseline_snapshot_id,
            origin.baseline_as_of,
            origin.baseline_hash,
        )
        or observation.result != check.result
    ):
        raise ValueError("SEC_INDEX_FORWARD_ORIGIN_INVALID")
    return origin.effective_at, origin.baseline_as_of


def explain_disclosure_gap(
    view: ResearchDisclosureMonitoringView,
    outputs: tuple[CommitteeRoleOutput, ...],
    intent: ResearchIntent,
) -> ResearchDisclosureMonitoringView:
    """Only refine generic gaps with a matching proposal and verified same-run reviews."""
    from nexus.monitoring.disclosure_contracts import disclosure_context_ref

    if (
        view.plan_id
        or view.condition
        or view.coverage_reason not in {"no_condition", "audit_rejected"}
    ):
        return view
    roles = {row.role: row for row in outputs}
    if not {"market_state", "bear", "evidence_audit", "portfolio"} <= roles.keys():
        return view
    proposal = roles["market_state"].disclosure_proposal
    adopted = roles["portfolio"].disclosure_adoption_hash
    reviews = (roles["bear"].disclosure_review, roles["evidence_audit"].disclosure_review)
    if proposal is None:
        if any(reviews) or adopted or intent.disclosure_proposal:
            return view
        reason = "sec_not_proposed"
    elif any(r is None or r.proposal_hash != proposal.content_hash for r in reviews):
        return view
    elif (
        intent.disclosure_proposal is None
        and view.coverage_reason == "no_condition"
        and (
            context_ref := disclosure_context_ref(reviews[0].evidence_refs) if reviews[0] else None
        )
        and reviews[1] is not None
        and disclosure_context_ref(reviews[1].evidence_refs) == context_ref
        and context_ref not in proposal.evidence_refs
    ):
        reason = "sec_missing_baseline_citation"
    elif any(r is not None and r.decision == "rejected" for r in reviews):
        reason = "sec_review_rejected"
    elif roles["evidence_audit"].vote != "support":
        reason = "sec_audit_veto"
    elif adopted is None and intent.disclosure_proposal is None:
        reason = "sec_not_adopted"
    elif (
        adopted == proposal.content_hash
        and intent.disclosure_proposal
        and intent.disclosure_proposal.content_hash == adopted
        and view.coverage_reason == "no_condition"
    ):
        reason = "sec_not_installed"
    else:
        return view
    return view.model_copy(update={"coverage_reason": reason})


async def read_disclosure_monitoring_view(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    *,
    now: datetime,
) -> ResearchDisclosureMonitoringView:
    now = require_utc(now)
    account_id = await _account(session, run, now)
    unknown = ResearchDisclosureMonitoringView(
        observed_at=now, state="unknown", coverage_reason="source_invalid"
    )
    if account_id is None or run.created_at > now or run.decision_time > now:
        return unknown
    scope = (
        MonitorPlan.kind == "disclosure",
        MonitorPlan.account_id == account_id,
        MonitorPlan.instrument_id == run.instrument_id,
        MonitorPlan.created_at <= now,
        MonitorPlan.effective_at <= now,
    )
    plans = tuple(
        await session.scalars(
            select(MonitorPlan).where(*scope, MonitorPlan.source_run_id == run.id).limit(2)
        )
    )
    own = tuple(
        await session.scalars(
            select(MonitorCoverageReceipt)
            .where(
                MonitorCoverageReceipt.kind == "disclosure",
                MonitorCoverageReceipt.account_id == account_id,
                MonitorCoverageReceipt.instrument_id == run.instrument_id,
                MonitorCoverageReceipt.run_id == run.id,
                MonitorCoverageReceipt.created_at <= now,
                MonitorCoverageReceipt.observed_at <= now,
            )
            .limit(2)
        )
    )
    if len(plans) > 1 or len(own) > 1:
        return unknown
    original = plans[0] if plans else None
    receipt = own[0] if own else None
    reason = None if receipt is None else _REASONS.get(receipt.reason)
    if original is None:
        return ResearchDisclosureMonitoringView(
            observed_at=now,
            state=state_without_source_plan(receipt),
            coverage_reason=reason,
        )
    try:
        condition = DisclosureReviewCondition.model_validate(original.condition)
        output = await session.get(AgentResearchOutputRecord, original.source_output_id)
        if (
            output is None
            or output.run_id != run.id
            or output.created_at > now
            or output.intent is None
            or output.role is not None
            or output.status != "completed"
            or original.data_snapshot_id != run.data_snapshot_id
        ):
            return unknown
        proposal = DisclosureMonitoringProposal.model_validate(
            output.intent.get("disclosure_proposal")
        )
        if (
            condition.semantic_hash != original.condition_hash
            or condition != proposal.condition
            or original.baseline_snapshot_id != proposal.baseline_snapshot_id
            or original.baseline_as_of != proposal.baseline_as_of
            or original.review_due_at != proposal.review_due_at
            or original.valid_until != proposal.valid_until
            or original.source_hash != output.content_hash
            or output.content_hash
            != canonical_hash(
                {
                    "status": output.status,
                    "role": output.role,
                    "payload": output.payload,
                    "intent": output.intent,
                }
            )
        ):
            return unknown
    except (ValueError, TypeError):
        return unknown
    latest = await session.scalar(
        select(MonitorPlan).where(*scope).order_by(MonitorPlan.generation.desc()).limit(1)
    )
    receipt = await session.scalar(
        select(MonitorCoverageReceipt)
        .where(
            MonitorCoverageReceipt.kind == "disclosure",
            MonitorCoverageReceipt.account_id == account_id,
            MonitorCoverageReceipt.instrument_id == run.instrument_id,
            MonitorCoverageReceipt.created_at <= now,
            MonitorCoverageReceipt.observed_at <= now,
            MonitorCoverageReceipt.status != "superseded",
        )
        .order_by(
            MonitorCoverageReceipt.research_as_of.desc(), MonitorCoverageReceipt.created_at.desc()
        )
        .limit(1)
    )
    state, replacement = "valid", None
    if latest is not None and latest.id != original.id:
        state, replacement = "superseded", latest.source_run_id
    elif now >= original.valid_until:
        state = "expired"
    elif (
        receipt is not None
        and receipt.research_as_of >= run.decision_time
        and receipt.active_plan_id != original.id
    ):
        state = "unknown" if receipt.status == "unknown" else "withdrawn"
        reason = _REASONS.get(receipt.reason)
    elif not await disclosure_source_current(session, original, now):
        state, reason = "unknown", "awaiting_reconciliation"
    check_scope = (
        MonitorCheck.kind == "disclosure",
        MonitorCheck.plan_id == original.id,
        MonitorCheck.account_id == account_id,
        MonitorCheck.instrument_id == run.instrument_id,
        MonitorCheck.created_at <= now,
        MonitorCheck.checked_at <= now,
        MonitorCheck.scheduled_at <= now,
    )
    check = await session.scalar(
        select(MonitorCheck)
        .where(*check_scope)
        .order_by(MonitorCheck.checked_at.desc(), MonitorCheck.id.desc())
        .limit(1)
    )
    # A refreeze can carry an event to a new batch of the same plan. Keep the
    # predecessor visible before the replacement, or in its own historical plan.
    original_event = (
        select(SecEventResearchBinding.event_id)
        .where(SecEventResearchBinding.id == MonitorTrigger.durable_binding_id)
        .correlate(MonitorTrigger)
        .scalar_subquery()
    )
    replaced_in_plan = (
        select(SecResearchBatchSupersession.id)
        .join(
            SecEventResearchBinding,
            SecEventResearchBinding.batch_id == SecResearchBatchSupersession.new_batch_id,
        )
        .where(
            SecResearchBatchSupersession.old_batch_id == MonitorTrigger.batch_id,
            SecResearchBatchSupersession.created_at <= now,
            SecEventResearchBinding.event_id == original_event,
            SecEventResearchBinding.plan_id == original.id,
            SecEventResearchBinding.bound_at <= now,
        )
        .correlate(MonitorTrigger)
        .exists()
    )
    trigger_scope = (
        *check_scope,
        MonitorTrigger.kind == "disclosure",
        MonitorTrigger.account_id == account_id,
        MonitorTrigger.instrument_id == run.instrument_id,
        MonitorTrigger.event_key == MonitorCheck.event_key,
        MonitorTrigger.created_at <= now,
        ~replaced_in_plan,
    )
    rows = tuple(
        (
            await session.execute(
                select(MonitorTrigger, MonitorCheck)
                .join(MonitorCheck, MonitorCheck.id == MonitorTrigger.check_id)
                .where(*trigger_scope)
                .order_by(MonitorCheck.checked_at.desc(), MonitorTrigger.id.desc())
                .limit(5)
            )
        ).all()
    )
    count = await session.scalar(
        select(func.count())
        .select_from(MonitorTrigger)
        .join(MonitorCheck, MonitorCheck.id == MonitorTrigger.check_id)
        .where(*trigger_scope)
    )
    triggers = []
    cache: dict[tuple[UUID, UUID], QualifiedSource] = {}
    legacy_notice_diagnostics: dict[
        UUID, tuple[FailureReason | None, NoticeCloseoutReason | None]
    ] = {}
    for trigger, checked in rows:
        child = (
            None
            if trigger.research_run_id is None
            else await session.get(AgentResearchRunRecord, trigger.research_run_id)
        )
        hidden_child = child is not None and (
            child.instrument_id != trigger.instrument_id or child.created_at > now
        )
        if hidden_child:
            child = None
        notification_status = "unknown"
        notification_failure_reason = None
        notification_closeout_reason = None
        if trigger.durable_binding_id is not None:
            from nexus.api.durable_sec import read_bound_notice

            notice = await read_bound_notice(session, trigger, checked, now)
            if notice is not None:
                notification_status = notice.status
                notification_failure_reason = notice.failure_reason
                notification_closeout_reason = notice.closeout_reason
        elif trigger.outbox_id is not None:
            notification = await session.get(OutboxEvent, trigger.outbox_id)
            if (
                notification is not None
                and notification.created_at <= now
                and (notification.published_at is None or notification.published_at <= now)
                and (notification.dead_lettered_at is None or notification.dead_lettered_at <= now)
            ):
                notification_status = notification.status
                if notification_status == "dead_letter" and notification.aggregate_id == (
                    trigger.batch_id or trigger.id
                ):
                    if notification.id not in legacy_notice_diagnostics:
                        legacy_notice_diagnostics[
                            notification.id
                        ] = await _legacy_notice_diagnostics(session, notification, now)
                    notification_failure_reason, notification_closeout_reason = (
                        legacy_notice_diagnostics[notification.id]
                    )
        batch = (
            None
            if trigger.batch_id is None
            else await session.get(MonitorObservationBatch, trigger.batch_id)
        )
        valid_batch = (
            batch is not None
            and batch.account_id == account_id
            and batch.instrument_id == run.instrument_id
            and batch.created_at <= now
            and batch.sealed_at <= now
            and batch.checked_at == checked.checked_at
            and batch.outbox_id == trigger.outbox_id
            and str(trigger.id) in batch.trigger_ids
            and str(checked.id) in batch.check_ids
            and str(original.id) in batch.plan_ids
        )
        daily = await session.scalar(
            select(MonitorDailyEventReceipt).where(
                MonitorDailyEventReceipt.trigger_id == trigger.id,
                MonitorDailyEventReceipt.created_at <= now,
                MonitorDailyEventReceipt.observed_at <= now,
            )
        )
        mixed = await session.scalar(
            select(MonitorMixedEventReceipt).where(
                MonitorMixedEventReceipt.trigger_id == trigger.id,
                MonitorMixedEventReceipt.created_at <= now,
                MonitorMixedEventReceipt.observed_at <= now,
            )
        )
        covered, invalid = False, not valid_batch or hidden_child
        review: EventReview = "unverified" if invalid else "not_performed"
        if daily is not None:
            covered = (
                not invalid
                and daily.kind == "disclosure"
                and daily.account_id == account_id
                and daily.instrument_id == run.instrument_id
                and await validate_daily_event_receipt(session, daily.id)
            )
            invalid = not covered
            review = "addressed" if covered else "unverified"
            if covered:
                child = await session.get(AgentResearchRunRecord, daily.run_id)
        elif not invalid:
            review = await _mixed_review(session, trigger, child, mixed, now, cache)
            invalid = mixed is not None and review != "addressed"
        usage = await _usage(session, child, now)
        if child is not None and child.status == "completed" and usage != "known":
            invalid, review = True, "unverified"
        status = "unknown" if invalid else "covered" if covered else trigger.status
        if status == "admitted" and child is not None and child.status == "failed":
            job = await session.scalar(
                select(Job)
                .join(MonitorIncrement, MonitorIncrement.job_id == Job.id)
                .where(
                    MonitorIncrement.batch_id == trigger.batch_id,
                    MonitorIncrement.account_id == trigger.account_id,
                    MonitorIncrement.instrument_id == trigger.instrument_id,
                    MonitorIncrement.run_id == child.id,
                    MonitorIncrement.snapshot_id == child.data_snapshot_id,
                    MonitorIncrement.created_at <= now,
                )
            )
            if job is not None and await read_failed_increment_terminal(
                session, run=child, job=job, bound_at=checked.checked_at, now=now
            ):
                status = "failed"
        blocked = {
            "MONITOR_BUDGET_UNAVAILABLE": "budget",
            "MONITOR_DAILY_LIMIT_REACHED": "budget",
            "MONITOR_ACCOUNT_OCCUPIED": "account_occupied",
            "MONITOR_INPUTS_UNAVAILABLE": "inputs",
            "SINGLE_MONITOR_INCREMENT_ONCE_CONSUMED": "one_time_limit",
            "DURABLE_SEC_DAY_ALREADY_CLAIMED": "one_time_limit",
            "MONITOR_PENDING_OVERFLOW": "overflow",
        }
        triggers.append(
            ResearchDisclosureMonitorTrigger.model_validate(
                {
                    "trigger_id": trigger.id,
                    "batch_id": trigger.batch_id,
                    "event_key": trigger.event_key,
                    "checked_at": checked.checked_at,
                    "status": status,
                    "blocked_reason": blocked.get(trigger.reason, "unknown")
                    if trigger.status == "blocked" and not covered
                    else None,
                    "run_id": daily.run_id
                    if covered and daily is not None
                    else None
                    if hidden_child
                    else trigger.research_run_id,
                    "usage_status": usage,
                    "notification_status": notification_status,
                    "notification_failure_reason": notification_failure_reason,
                    "notification_closeout_reason": notification_closeout_reason,
                    "event_review": review,
                }
            )
        )
    comparison_from = None
    prior_history_from = None
    comparison_invalid = False
    if check is not None:
        try:
            boundary = await _comparison_boundary(session, check, original)
            if boundary is not None:
                comparison_from, prior_history_from = boundary
        except (ValueError, TypeError, KeyError):
            comparison_invalid = True
    return ResearchDisclosureMonitoringView.model_validate(
        {
            "observed_at": now,
            "state": state,
            "coverage_reason": reason,
            "plan_id": original.id,
            "condition": condition,
            "baseline_as_of": original.baseline_as_of,
            "review_due_at": original.review_due_at,
            "valid_until": original.valid_until,
            "replacement_run_id": replacement,
            "trigger_count": count or 0,
            "triggers": tuple(triggers),
            "latest_check": None
            if check is None
            else ResearchDisclosureMonitorCheck.model_validate(
                {
                    "result": "unknown" if comparison_invalid else check.result,
                    "scheduled_at": check.scheduled_at,
                    "checked_at": check.checked_at,
                    "reason": "observation_unverified"
                    if check.reason is not None or comparison_invalid
                    else None,
                    "comparison_from": comparison_from,
                    "prior_history_from": prior_history_from,
                    "prior_history_unknown": True if comparison_from is not None else None,
                }
            ),
        }
    )
