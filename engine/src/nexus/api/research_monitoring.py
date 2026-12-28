"""Bounded reads of saved price monitoring; never reconciles, collects or admits work."""

from datetime import datetime

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.committee import CommitteeRoleOutput
from nexus.api.schemas.research_monitoring import (
    BlockedReason,
    CoverageReason,
    MonitoringState,
    ResearchMonitorCheck,
    ResearchMonitoringView,
    ResearchMonitorTrigger,
    UsageStatus,
)
from nexus.domain.time import require_utc
from nexus.monitoring.contracts import PriceReviewCondition
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.monitoring import (
    MonitorCheck,
    MonitorCoverageReceipt,
    MonitorDailyEventReceipt,
    MonitorDailyTriggerReceipt,
    MonitorPlan,
    MonitorTrigger,
)
from nexus.persistence.models.runtime import Job, OutboxEvent
from nexus.strategy.intents import ResearchIntent

_REASONS: dict[str, CoverageReason] = {
    "MONITOR_AUDIT_REJECTED": "audit_rejected",
    "MONITOR_SOURCE_INVALID": "source_invalid",
    "MONITOR_SOURCE_UNVERIFIED": "source_invalid",
    "MONITOR_NO_APPROVED_CONDITION": "no_condition",
    "MONITOR_RUN_FAILED": "run_failed",
    "MONITOR_UNKNOWN_USAGE": "usage_unknown",
    "MONITOR_KIND_EVENTS_UNRESOLVED": "events_unresolved",
    "MONITOR_DAILY_EVENT_REVIEW_UNVERIFIED": "review_unverified",
    "MONITOR_DAILY_REPLACEMENT_REJECTED": "replacement_rejected",
    "MONITOR_AUDIT_OR_EVENT_REVIEW_UNVERIFIED": "review_unverified",
    "MONITOR_CONDITION_REPLACEMENT_REJECTED": "replacement_rejected",
}


def explain_price_gap(
    view: ResearchMonitoringView, outputs: tuple[CommitteeRoleOutput, ...], intent: ResearchIntent
) -> ResearchMonitoringView:
    """Refine a settled gap only with verified roles from this run."""
    if (
        view.plan_id
        or view.condition
        or view.coverage_reason not in {"no_condition", "audit_rejected"}
    ):
        return view
    roles = {row.role: row for row in outputs}
    if not {"market_state", "bear", "evidence_audit", "portfolio"} <= roles.keys():
        return view
    proposal = roles["market_state"].monitoring_proposal
    adopted = roles["portfolio"].monitoring_adoption_hash
    reviews = (roles["bear"].monitoring_review, roles["evidence_audit"].monitoring_review)
    if proposal is None:
        if any(reviews) or adopted or intent.monitoring_proposal:
            return view
        return view.model_copy(update={"coverage_reason": "price_not_proposed"})
    if any(r is None or r.proposal_hash != proposal.content_hash for r in reviews):
        return view
    if roles["evidence_audit"].vote != "support" or any(
        r is not None and r.decision == "rejected" for r in reviews
    ):
        reason = "price_rejected"
    elif adopted is None and intent.monitoring_proposal is None:
        reason = "price_not_adopted"
    elif adopted != proposal.content_hash or view.coverage_reason != "no_condition":
        return view
    elif intent.monitoring_proposal is None:
        reason = "price_rejected"
    elif intent.monitoring_proposal.content_hash == adopted:
        reason = "price_install_failed"
    else:
        return view
    return view.model_copy(update={"coverage_reason": reason})


def state_without_source_plan(receipt: MonitorCoverageReceipt | None) -> MonitoringState:
    if receipt is None or (receipt.status == "gap" and receipt.prior_plan_id is None):
        return "not_installed"
    return "unknown" if receipt.status == "unknown" else "withdrawn"


async def read_monitoring_view(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    *,
    now: datetime,
) -> ResearchMonitoringView:
    now = require_utc(now)
    plans = tuple(
        await session.scalars(
            select(MonitorPlan)
            .where(
                MonitorPlan.kind == "price",
                MonitorPlan.source_run_id == run.id,
                MonitorPlan.instrument_id == run.instrument_id,
                MonitorPlan.created_at <= now,
                MonitorPlan.effective_at <= now,
            )
            .limit(2)
        )
    )
    receipts = tuple(
        await session.scalars(
            select(MonitorCoverageReceipt)
            .where(
                MonitorCoverageReceipt.kind == "price",
                MonitorCoverageReceipt.run_id == run.id,
                MonitorCoverageReceipt.observed_at <= now,
                MonitorCoverageReceipt.created_at <= now,
            )
            .limit(2)
        )
    )
    if len(plans) > 1 or len(receipts) > 1:
        return ResearchMonitoringView(
            observed_at=now, state="unknown", coverage_reason="source_invalid"
        )
    original = plans[0] if plans else None
    own_receipt = receipts[0] if receipts else None
    reason = _REASONS.get(own_receipt.reason) if own_receipt is not None else None
    if original is None:
        return ResearchMonitoringView(
            observed_at=now,
            state=state_without_source_plan(own_receipt),
            coverage_reason=reason,
        )
    latest = await session.scalar(
        select(MonitorPlan)
        .where(
            MonitorPlan.kind == "price",
            MonitorPlan.account_id == original.account_id,
            MonitorPlan.instrument_id == original.instrument_id,
            MonitorPlan.created_at <= now,
            MonitorPlan.effective_at <= now,
        )
        .order_by(MonitorPlan.generation.desc())
        .limit(1)
    )
    receipt = await session.scalar(
        select(MonitorCoverageReceipt)
        .where(
            MonitorCoverageReceipt.kind == "price",
            MonitorCoverageReceipt.account_id == original.account_id,
            MonitorCoverageReceipt.instrument_id == original.instrument_id,
            MonitorCoverageReceipt.observed_at <= now,
            MonitorCoverageReceipt.created_at <= now,
            MonitorCoverageReceipt.status != "superseded",
        )
        .order_by(
            MonitorCoverageReceipt.research_as_of.desc(), MonitorCoverageReceipt.created_at.desc()
        )
        .limit(1)
    )
    state: MonitoringState = "valid"
    replacement = None
    if latest is not None and latest.id != original.id:
        state, replacement = "superseded", latest.source_run_id
    elif now >= original.valid_until:
        state = "expired"
    elif (
        receipt is not None
        and receipt.research_as_of >= run.decision_time
        and (receipt.active_plan_id != original.id)
    ):
        state = "unknown" if receipt.status == "unknown" else "withdrawn"
        reason = _REASONS.get(receipt.reason)
    # A completed newer result must be reconciled before claiming its prior
    # coverage survives; this read has no authority to perform reconciliation.
    from nexus.monitoring.reconciliation import plan_covered

    if state == "valid" and not await plan_covered(session, plan=original, now=now):
        state, reason = "unknown", "awaiting_reconciliation"
    check = await session.scalar(
        select(MonitorCheck)
        .where(
            MonitorCheck.kind == "price",
            MonitorCheck.plan_id == original.id,
            MonitorCheck.checked_at <= now,
            MonitorCheck.created_at <= now,
        )
        .order_by(MonitorCheck.checked_at.desc(), MonitorCheck.id.desc())
        .limit(1)
    )
    rows = (
        await session.execute(
            select(
                MonitorTrigger,
                MonitorCheck,
                AgentResearchRunRecord,
                OutboxEvent,
                MonitorDailyTriggerReceipt,
                MonitorDailyEventReceipt,
            )
            .join(MonitorCheck, MonitorCheck.id == MonitorTrigger.check_id)
            .outerjoin(
                MonitorDailyTriggerReceipt,
                (MonitorDailyTriggerReceipt.trigger_id == MonitorTrigger.id)
                & (MonitorDailyTriggerReceipt.created_at <= now)
                & (MonitorDailyTriggerReceipt.observed_at <= now),
            )
            .outerjoin(
                MonitorDailyEventReceipt,
                (MonitorDailyEventReceipt.trigger_id == MonitorTrigger.id)
                & (MonitorDailyEventReceipt.created_at <= now)
                & (MonitorDailyEventReceipt.observed_at <= now),
            )
            .outerjoin(
                AgentResearchRunRecord,
                AgentResearchRunRecord.id
                == func.coalesce(
                    MonitorDailyEventReceipt.run_id,
                    MonitorDailyTriggerReceipt.run_id,
                    MonitorTrigger.research_run_id,
                ),
            )
            .outerjoin(OutboxEvent, OutboxEvent.id == MonitorTrigger.outbox_id)
            .where(
                MonitorCheck.kind == "price",
                MonitorCheck.plan_id == original.id,
                MonitorTrigger.kind == "price",
                MonitorTrigger.account_id == original.account_id,
                MonitorTrigger.instrument_id == run.instrument_id,
                MonitorTrigger.created_at <= now,
                MonitorCheck.created_at <= now,
                MonitorCheck.checked_at <= now,
            )
            .order_by(MonitorCheck.checked_at.desc(), MonitorTrigger.id.desc())
            .limit(5)
        )
    ).all()
    count = await session.scalar(
        select(func.count())
        .select_from(MonitorTrigger)
        .join(MonitorCheck, MonitorCheck.id == MonitorTrigger.check_id)
        .where(
            MonitorCheck.kind == "price",
            MonitorCheck.plan_id == original.id,
            MonitorTrigger.kind == "price",
            MonitorTrigger.account_id == original.account_id,
            MonitorTrigger.instrument_id == run.instrument_id,
            MonitorTrigger.created_at <= now,
            MonitorCheck.checked_at <= now,
            MonitorCheck.created_at <= now,
        )
    )
    triggers = []
    for trigger, checked, child, notification, daily, daily_v2 in rows:
        invalid_proof = False
        if daily_v2 is not None and max(daily_v2.created_at, daily_v2.observed_at) <= now:
            from nexus.monitoring.daily_v2_consumption import validate_daily_event_receipt

            invalid_proof = not await validate_daily_event_receipt(session, daily_v2.id)
            if not invalid_proof:
                daily = daily_v2
            else:
                # A rejected proof cannot supply another Run's usage for the
                # original trigger identity returned below.
                child = (
                    None
                    if trigger.research_run_id is None
                    else await session.get(AgentResearchRunRecord, trigger.research_run_id)
                )
        hidden_child = child is not None and (
            child.created_at > now or child.instrument_id != trigger.instrument_id
        )
        if hidden_child:
            child = None
        terminal_unconfirmed = False
        if child is not None and child.status in {"completed", "failed", "abstained"}:
            job = await session.scalar(select(Job).where(Job.payload == {"run_id": str(child.id)}))
            terminal_unconfirmed = job is None or job.finished_at is None or job.finished_at > now
        covered = (
            daily is not None
            and max(daily.created_at, daily.observed_at) <= now
            and not hidden_child
            and not terminal_unconfirmed
        )
        usage: UsageStatus = (
            "not_started"
            if child is None or child.status == "prepared"
            else "unknown"
            if terminal_unconfirmed
            else (
                "known"
                if child.settled_cost_usd is not None
                and child.input_tokens is not None
                and child.output_tokens is not None
                else "unknown"
                if child.status in {"completed", "failed", "abstained"}
                else "in_progress"
            )
        )
        blocked_codes: dict[str, BlockedReason] = {
            "MONITOR_BUDGET_UNAVAILABLE": "budget",
            "MONITOR_DAILY_LIMIT_REACHED": "budget",
            "MONITOR_ACCOUNT_OCCUPIED": "account_occupied",
            "MONITOR_INPUTS_UNAVAILABLE": "inputs",
            "SINGLE_MONITOR_INCREMENT_ONCE_CONSUMED": "one_time_limit",
            "DURABLE_SEC_DAY_ALREADY_CLAIMED": "one_time_limit",
            "MONITOR_PENDING_OVERFLOW": "overflow",
        }
        blocked = (
            blocked_codes.get(trigger.reason, "unknown")
            if not covered and trigger.status == "blocked"
            else None
        )
        triggers.append(
            ResearchMonitorTrigger(
                trigger_id=trigger.id,
                cause=trigger.cause,
                checked_at=checked.checked_at,
                status="unknown"
                if invalid_proof or hidden_child or terminal_unconfirmed
                else "covered"
                if covered
                else trigger.status,
                blocked_reason=blocked,
                run_id=None if child is None else child.id,
                usage_status=usage,
                notification_status=notification.status
                if notification is not None
                and notification.created_at <= now
                and (notification.published_at is None or notification.published_at <= now)
                and (notification.dead_lettered_at is None or notification.dead_lettered_at <= now)
                else "unknown",
            )
        )
    return ResearchMonitoringView(
        observed_at=now,
        state=state,
        coverage_reason=reason,
        plan_id=original.id,
        condition=PriceReviewCondition.model_validate(original.condition),
        valid_until=original.valid_until,
        review_due_at=original.review_due_at,
        replacement_run_id=replacement,
        latest_check=None
        if check is None
        else ResearchMonitorCheck.model_validate(
            {
                "result": check.result,
                "scheduled_at": check.scheduled_at,
                "checked_at": check.checked_at,
                "reason": check.reason,
            }
        ),
        triggers=tuple(triggers),
        trigger_count=count or 0,
    )
