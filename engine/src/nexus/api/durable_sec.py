"""Read immutable discovery facts independently of the old research plan's TTL."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import and_, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.research_only import is_research_only, require_research_only_snapshot
from nexus.api.durable_sec_collection import read_latest_sec_collection
from nexus.api.research_disclosure_monitoring import _account as _monitor_account
from nexus.api.research_failure import read_failed_increment_terminal
from nexus.api.schemas.agents import DailySecReviewItem
from nexus.api.schemas.durable_sec import (
    DurableSecCheckView,
    DurableSecCollectionView,
    DurableSecEventView,
    DurableSecHandsetReceiptView,
    DurableSecNoticePermitView,
    DurableSecNoticeView,
    DurableSecPreparationRejection,
    DurableSecResearchStatus,
    DurableSecView,
)
from nexus.domain.evidence import EvidenceRef
from nexus.domain.time import require_utc
from nexus.monitoring.daily_contracts import DailyPendingProposal, validate_daily_pending_proposal
from nexus.monitoring.daily_v2_consumption import validate_daily_event_receipt
from nexus.monitoring.daily_v2_context import DailyEventContext
from nexus.monitoring.durable_sec_contracts import ACCEPTED_CUTOFF_EVALUATION, DurableSecPolicy
from nexus.monitoring.durable_sec_daily import DurableSecPendingContext
from nexus.monitoring.durable_sec_daily_contracts import (
    DurableSecPendingProposal,
    validate_durable_sec_pending_proposal,
)
from nexus.monitoring.durable_sec_refreeze import ACTION as REFREEZE_ACTION
from nexus.monitoring.durable_sec_refreeze import SCHEMA as REFREEZE_SCHEMA
from nexus.monitoring.durable_sec_research import POLICY as RESEARCH_BINDING_POLICY
from nexus.notifications.bark_sec_permits import read_active_permit
from nexus.notifications.durable_sec import DURABLE_SEC_EVENT, DurableSecNotification
from nexus.notifications.handset_receipts import eligible_attempt, read_handset_confirmation
from nexus.outbox.failure import FailureReason, read_delivery_failure
from nexus.paper.research_request import read_research_manifest
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.manual_paper import (
    ManualPaperRequest,
    ResearchRequestManifest,
    ResearchRequestMember,
)
from nexus.persistence.models.monitoring import (
    MonitorCheck,
    MonitorDailyEventReceipt,
    MonitorIncrement,
    MonitorTrigger,
)
from nexus.persistence.models.runtime import AuditEvent, Job, OutboxDeliveryAttempt, OutboxEvent
from nexus.persistence.models.sec_daily import SecDurableDailyEventReceipt
from nexus.persistence.models.sec_monitor import (
    BarkSecNoticeBinding,
    BarkSecNoticePermit,
    BarkSecNoticeRevocation,
    BarkSecObservationNotice,
    SecDiscoveryCheck,
    SecDiscoveryEvent,
    SecDiscoveryEventRevision,
    SecMonitorRule,
    SecMonitorRuleState,
    SecNotificationClaim,
)
from nexus.persistence.models.sec_refreeze import SecResearchBatchSupersession
from nexus.persistence.models.sec_research import (
    SecEventConsumptionReceipt,
    SecEventResearchBinding,
)
from nexus.research.sec_disclosure_index import SecIndexEntry

type ViewFact = (
    SecMonitorRule
    | SecMonitorRuleState
    | SecDiscoveryCheck
    | SecDiscoveryEvent
    | SecNotificationClaim
    | SecEventResearchBinding
    | SecEventConsumptionReceipt
    | SecDurableDailyEventReceipt
    | SecResearchBatchSupersession
)

_DISCOVERY_AUDIT = ("research.monitor.durable_fact", "durable_sec_v1")
_RESEARCH_AUDIT = ("research.monitor.sec_research_fact", "durable_sec_research_binding_v1")
_DAILY_AUDIT = ("research.monitor.sec_daily_consumed", "durable_sec_pending_v1")
_VIEW_AUDITS = {
    SecMonitorRule: _DISCOVERY_AUDIT,
    SecMonitorRuleState: _DISCOVERY_AUDIT,
    SecDiscoveryCheck: _DISCOVERY_AUDIT,
    SecDiscoveryEvent: _DISCOVERY_AUDIT,
    SecNotificationClaim: _DISCOVERY_AUDIT,
    SecEventResearchBinding: _RESEARCH_AUDIT,
    SecEventConsumptionReceipt: _RESEARCH_AUDIT,
    SecDurableDailyEventReceipt: _DAILY_AUDIT,
    SecResearchBatchSupersession: (REFREEZE_ACTION, REFREEZE_SCHEMA),
}


async def _audited(session: AsyncSession, row: ViewFact, now: datetime) -> bool:
    # Table names are supplied only by these concrete mapped classes, never user input.
    audit = _VIEW_AUDITS.get(type(row))
    if audit is None or row.created_at > now:
        return False
    action, schema = audit
    table = row.__tablename__
    binding = "to_jsonb(f)-'created_at'"
    if isinstance(row, SecDiscoveryEvent) and row.observation_receipt_id is None:
        binding += "-'observation_receipt_id'"
    return bool(
        await session.scalar(
            text(
                "SELECT EXISTS (SELECT 1 FROM audit_events a JOIN " + table + " f "
                "ON f.id=:id WHERE a.actor_id='research-monitor' "
                "AND a.action=:action AND a.schema_version=:schema "
                "AND a.occurred_at=f.created_at AND a.created_at<=:now "
                "AND a.payload->>'table' IS NOT DISTINCT FROM :audit_table "
                "AND a.payload->>'row_id'=:row_id "
                f"AND a.payload->'binding'={binding})"
            ),
            {
                "id": row.id,
                "row_id": str(row.id),
                "audit_table": None
                if isinstance(row, SecDurableDailyEventReceipt | SecResearchBatchSupersession)
                else table,
                "action": action,
                "schema": schema,
                "now": now,
            },
        )
    )


async def read_daily_sec_reviews(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    *,
    output_id: UUID,
    context: DurableSecPendingContext,
    proposal: DurableSecPendingProposal,
    evidence: tuple[EvidenceRef, ...],
    now: datetime,
) -> tuple[DailySecReviewItem, ...] | None:
    if (context.instrument_id, context.decision_time) != (run.instrument_id, run.decision_time):
        return None
    events = {event.event_id: event for event in context.events}
    context_hash = context.content_hash
    try:
        validate_durable_sec_pending_proposal(
            proposal, context_hash=context_hash, event_ids=tuple(events), evidence_refs=evidence
        )
    except ValueError:
        return None

    receipts = {
        row.event_id: row
        for row in await session.scalars(
            select(SecDurableDailyEventReceipt).where(
                SecDurableDailyEventReceipt.run_id == run.id,
                SecDurableDailyEventReceipt.event_id.in_(events),
                SecDurableDailyEventReceipt.created_at <= now,
            )
        )
    }
    proposal_hash = proposal.content_hash
    result = []
    for item in proposal.items:
        event = events[item.event_id]
        receipt = receipts.get(item.event_id)
        verified = (
            receipt is not None
            and item.status == "addressed"
            and (receipt.cycle_id, receipt.output_id, receipt.snapshot_id)
            == (context.cycle_id, output_id, run.data_snapshot_id)
            and (receipt.context_hash, receipt.proposal_hash) == (context_hash, proposal_hash)
            and event.first_seen_at
            <= context.decision_time
            <= receipt.observed_at
            == receipt.created_at
            and await _audited(session, receipt, now)
        )
        result.append(
            DailySecReviewItem(
                event_id=item.event_id,
                event_key=event.event_key,
                judgment="addressed" if item.status == "addressed" else "unresolved",
                rationale=item.rationale,
                receipt_status="recorded"
                if verified
                else "not_recorded"
                if receipt is None
                else "unverified",
                receipt_at=receipt.created_at if receipt is not None and verified else None,
            )
        )
    return tuple(result)


def project_check(
    row: SecDiscoveryCheck,
    now: datetime,
    *,
    collection: DurableSecCollectionView | None = None,
) -> DurableSecCheckView:
    if not row.scheduled_at <= row.checked_at <= now or row.created_at > now:
        raise ValueError("DURABLE_SEC_VIEW_INVALID")
    if row.result == "false" and row.coverage != "complete":
        raise ValueError("DURABLE_SEC_VIEW_INVALID")
    observation = row.observation or {}
    version = observation.get("evaluation_version")
    if version is not None and (
        version != ACCEPTED_CUTOFF_EVALUATION
        or row.coverage == "complete"
        or row.result == "false"
        or "coverage_proof" in observation
        or "accepted_complete_through_at" not in observation
        or observation["accepted_complete_through_at"] is not None
    ):
        raise ValueError("DURABLE_SEC_VIEW_INVALID")
    start, end = observation.get("interval_start"), observation.get("interval_end")
    if start is not None or end is not None:
        if not isinstance(start, str) or not isinstance(end, str):
            raise ValueError("DURABLE_SEC_VIEW_INVALID")
        start = require_utc(datetime.fromisoformat(start))
        end = require_utc(datetime.fromisoformat(end))
        if not start <= end <= row.checked_at:
            raise ValueError("DURABLE_SEC_VIEW_INVALID")
    if row.result == "false" and (start is None or end is None):
        raise ValueError("DURABLE_SEC_VIEW_INVALID")
    details = observation.get("coverage_details")
    if (
        row.coverage == "complete"
        and isinstance(details, dict)
        and (
            details.get("unread_history_files") != 0
            or details.get("invalid_rows") != 0
            or details.get("coverage_start_known") is not True
        )
    ):
        raise ValueError("DURABLE_SEC_VIEW_INVALID")
    view = DurableSecCheckView.model_validate(
        {
            "scheduled_at": row.scheduled_at,
            "checked_at": row.checked_at,
            "result": row.result,
            "coverage": row.coverage,
            "interval_start": start,
            "interval_end": end,
            "evaluation_version": version,
            "source_received_at": end if version == ACCEPTED_CUTOFF_EVALUATION else None,
            "reason": {
                "DURABLE_SEC_COVERAGE_INCOMPLETE": "coverage_incomplete",
                "DURABLE_SEC_ACCEPTED_CUTOFF_UNPROVEN": "accepted_cutoff_unproven",
                "DURABLE_SEC_COVERAGE_CONFLICT": "coverage_conflict",
                "DURABLE_SEC_SOURCE_STALE": "source_stale",
                "DURABLE_SEC_SOURCE_INVALID": "source_invalid",
                "SEC_INDEX_REFRESH_FAILED": "collection_failed",
                "DURABLE_SEC_TIME_INVALID": "time_invalid",
                "DURABLE_SEC_HISTORY_INVALID": "history_invalid",
                "DURABLE_SEC_RULE_INACTIVE": "rule_inactive",
            }.get(row.reason or "", "evidence_unverified")
            if row.result == "unknown"
            else None,
            "coverage_details": details,
        }
    )
    if (
        view.reason == "source_invalid"
        and row.capture_id is None
        and version == ACCEPTED_CUTOFF_EVALUATION
        and collection is not None
        and collection.status == "failed"
        and collection.scheduled_at == row.scheduled_at
        and collection.finished_at is not None
        and collection.finished_at <= row.checked_at
    ):
        return view.model_copy(update={"reason": "collection_failed"})
    return view


def project_event(
    row: SecDiscoveryEvent,
    policy: DurableSecPolicy,
    now: datetime,
    *,
    conflict: bool,
    notice: DurableSecNoticeView | None = None,
    research_status: DurableSecResearchStatus | None = None,
    preparation_rejection: DurableSecPreparationRejection | None = None,
) -> DurableSecEventView:
    entry = SecIndexEntry.model_validate(row.entry)
    if (
        row.account_id != policy.account_id
        or row.instrument_id != policy.instrument_id
        or row.event_key != f"sec:{policy.issuer_cik}:{entry.accession_number}"
        or entry.form not in policy.forms
        or not policy.effective_at < entry.accepted_at <= row.first_seen_at <= now
        or row.created_at > now
    ):
        raise ValueError("DURABLE_SEC_VIEW_INVALID")
    return DurableSecEventView.model_validate(
        {
            "event_id": row.id,
            "event_key": row.event_key,
            "form": entry.form,
            "accepted_at": entry.accepted_at,
            "first_seen_at": row.first_seen_at,
            "metadata_status": "conflict" if conflict else "recorded",
            "notice": notice,
            "research_status": research_status,
            "preparation_rejection": preparation_rejection,
        }
    )


async def _read_notice(
    session: AsyncSession, event: SecDiscoveryEvent, now: datetime, *, include_handset: bool = False
) -> DurableSecNoticeView | None:
    exact_outbox_id = None
    if event.observation_receipt_id is not None:
        proof = await session.get(BarkSecObservationNotice, event.id)
        if proof is None or proof.created_at > now:
            return None
        exact_outbox_id = proof.outbox_id
    rows = (
        await session.execute(
            select(SecNotificationClaim, OutboxEvent, OutboxDeliveryAttempt)
            .select_from(SecNotificationClaim)
            .join(OutboxEvent, OutboxEvent.id == SecNotificationClaim.outbox_id)
            .outerjoin(
                OutboxDeliveryAttempt, OutboxDeliveryAttempt.outbox_event_id == OutboxEvent.id
            )
            .where(
                SecNotificationClaim.account_id == event.account_id,
                SecNotificationClaim.instrument_id == event.instrument_id,
                SecNotificationClaim.event_key == event.event_key,
                SecNotificationClaim.legacy_trigger_id.is_(None),
                SecNotificationClaim.created_at <= now,
                OutboxEvent.created_at <= now,
                OutboxEvent.event_type == DURABLE_SEC_EVENT[0],
                OutboxEvent.schema_version == DURABLE_SEC_EVENT[1],
                OutboxEvent.aggregate_id == event.id,
                OutboxEvent.max_attempts == 1,
                *([OutboxEvent.id == exact_outbox_id] if exact_outbox_id is not None else []),
            )
            .limit(2)
        )
    ).all()
    if len(rows) != 1:
        return None
    claim, outbox, attempt = rows[0]
    if not await _audited(session, claim, now):
        return None
    try:
        frozen = DurableSecNotification.model_validate(outbox.payload)
        entry = SecIndexEntry.model_validate(event.entry)
    except ValueError:
        return None
    if (
        frozen.discovery_id != event.id
        or frozen.instrument_id != event.instrument_id
        or frozen.rule_id != event.rule_id
        or frozen.event_key != event.event_key
        or frozen.form != entry.form
        or frozen.accepted_at != entry.accepted_at
        or frozen.discovered_at != event.first_seen_at
        or not event.created_at <= outbox.created_at <= claim.created_at <= now
    ):
        return None
    if outbox.status == "queued" and outbox.attempt_count == 0 and attempt is None:
        original_permit = (
            await session.execute(
                select(
                    BarkSecNoticePermit.expires_at,
                    BarkSecNoticeBinding.delivery_expires_at,
                    BarkSecNoticeRevocation.created_at.label("revoked_at"),
                )
                .join(
                    BarkSecNoticeBinding, BarkSecNoticeBinding.permit_id == BarkSecNoticePermit.id
                )
                .outerjoin(
                    BarkSecNoticeRevocation,
                    and_(
                        BarkSecNoticeRevocation.permit_id == BarkSecNoticePermit.id,
                        BarkSecNoticeRevocation.created_at <= now,
                    ),
                )
                .where(
                    BarkSecNoticeBinding.outbox_id == outbox.id,
                    BarkSecNoticeBinding.discovery_id == event.id,
                    BarkSecNoticeBinding.created_at <= now,
                    BarkSecNoticePermit.rule_id == event.rule_id,
                )
            )
        ).one_or_none()
        permit_revoked = (
            original_permit is not None
            and original_permit.revoked_at is not None
            and (
                original_permit.expires_at is None
                or original_permit.revoked_at < original_permit.expires_at
            )
        )
        permit_expired = (
            original_permit is not None
            and original_permit.expires_at is not None
            and original_permit.expires_at <= now
        )
        notice_expired = (
            original_permit is not None
            and original_permit.delivery_expires_at is not None
            and original_permit.delivery_expires_at <= now
        )
        return DurableSecNoticeView(
            outbox_id=outbox.id,
            status="queued",
            attempt_count=0,
            closeout_reason=(
                "permit_revoked"
                if permit_revoked
                else "permit_expired"
                if permit_expired
                else "notice_expired"
                if notice_expired
                else None
            ),
        )
    if (
        outbox.attempt_count != 1
        or attempt is None
        or attempt.attempt_no != 1
        or not attempt.worker_id.startswith("bark-notifications-")
        or attempt.started_at < outbox.created_at
    ):
        return None
    finished = attempt.finished_at
    delivering = (
        outbox.status == "delivering" and attempt.outcome == "delivering" and finished is None
    )
    published = (
        outbox.status == "published"
        and finished is not None
        and outbox.published_at == finished
        and attempt.outcome == "published"
        and attempt.error_code is None
        and outbox.last_error_code is None
    )
    dead_letter = (
        outbox.status == "dead_letter"
        and finished is not None
        and outbox.dead_lettered_at == finished
        and attempt.outcome in {"failed", "lost"}
        and attempt.error_code is not None
        and outbox.last_error_code == attempt.error_code
    )
    if not (delivering or published or dead_letter) or (
        finished is not None and finished < attempt.started_at
    ):
        return None
    if max(attempt.started_at, attempt.created_at) > now:
        return DurableSecNoticeView(outbox_id=outbox.id, status="queued", attempt_count=0)
    if finished is None or finished > now:
        return DurableSecNoticeView(
            outbox_id=outbox.id,
            status="delivering",
            attempt_count=1,
            attempted_at=attempt.started_at,
        )
    if published:
        return DurableSecNoticeView(
            outbox_id=outbox.id,
            status="published",
            attempt_count=1,
            attempted_at=attempt.started_at,
            finished_at=finished,
            server_result="accepted",
            handset_receipt=await _handset_view(session, event, outbox, attempt, now)
            if include_handset
            else None,
        )
    detail = (
        await read_delivery_failure(
            session, event_id=outbox.id, attempt_no=1, as_of=now, finished_at=finished
        )
        if attempt.error_code == "PUBLISHER_FAILED"
        else None
    )
    reason = FailureReason(detail["reason"]) if detail is not None else None
    return DurableSecNoticeView(
        outbox_id=outbox.id,
        status="dead_letter",
        attempt_count=1,
        attempted_at=attempt.started_at,
        finished_at=finished,
        failure_reason=reason,
        closeout_reason=(
            "lease_expired"
            if attempt.outcome == "lost"
            and attempt.error_code == "LEASE_EXPIRED"
            and outbox.published_at is None
            else None
        ),
        server_result="http_error" if reason is FailureReason.HTTP_REJECTED else "unconfirmed",
        handset_receipt=await _handset_view(session, event, outbox, attempt, now)
        if include_handset and eligible_attempt("unconfirmed", reason)
        else None,
    )


async def _handset_view(
    session: AsyncSession,
    event: SecDiscoveryEvent,
    outbox: OutboxEvent,
    attempt: OutboxDeliveryAttempt,
    now: datetime,
) -> DurableSecHandsetReceiptView | None:
    try:
        confirmed = await read_handset_confirmation(session, event, outbox, attempt, now)
    except ValueError:
        return DurableSecHandsetReceiptView(status="unverified", confirmed_at=None)
    if confirmed is None:
        return None
    return DurableSecHandsetReceiptView(status="confirmed", confirmed_at=confirmed)


async def read_bound_daily_sec_reviews(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    *,
    output_id: UUID,
    context: DailyEventContext,
    proposal: DailyPendingProposal,
    evidence: tuple[EvidenceRef, ...],
    now: datetime,
) -> tuple[DailySecReviewItem, ...]:
    """Project judgments only for exact SEC events bound to the frozen daily input."""
    if (context.instrument_id, context.decision_time) != (run.instrument_id, run.decision_time):
        return ()
    checks = {
        check.trigger_id: check
        for check in context.trigger_checks
        if check.kind == "disclosure" and check.observation.get("policy") == RESEARCH_BINDING_POLICY
    }
    if not checks:
        return ()
    context_hash = context.content_hash
    try:
        validate_daily_pending_proposal(
            proposal,
            context_hash=context_hash,
            trigger_ids=tuple(check.trigger_id for check in context.trigger_checks),
            evidence_refs=evidence,
        )
    except ValueError:
        return ()

    bindings = {
        binding.trigger_id: (binding, event)
        for binding, event in (
            await session.execute(
                select(SecEventResearchBinding, SecDiscoveryEvent)
                .join(SecDiscoveryEvent, SecDiscoveryEvent.id == SecEventResearchBinding.event_id)
                .join(
                    MonitorTrigger, MonitorTrigger.durable_binding_id == SecEventResearchBinding.id
                )
                .where(
                    SecEventResearchBinding.trigger_id.in_(checks),
                    SecEventResearchBinding.account_id == context.account_id,
                    SecEventResearchBinding.instrument_id == run.instrument_id,
                    MonitorTrigger.id == SecEventResearchBinding.trigger_id,
                    SecDiscoveryEvent.observation_receipt_id.is_(None),
                )
            )
        ).all()
    }
    receipts = {
        row.trigger_id: row
        for row in await session.scalars(
            select(MonitorDailyEventReceipt).where(
                MonitorDailyEventReceipt.trigger_id.in_(bindings),
                MonitorDailyEventReceipt.run_id == run.id,
                MonitorDailyEventReceipt.created_at <= now,
            )
        )
    }
    proposal_hash = proposal.content_hash
    result: dict[UUID, DailySecReviewItem] = {}
    for item in proposal.items:
        match = bindings.get(item.trigger_id)
        if match is None:
            continue
        binding, event = match
        check = checks[item.trigger_id]
        if (
            (binding.check_id, binding.plan_id, binding.batch_id, binding.bound_at)
            != (check.check_id, check.plan_id, check.batch_id, check.checked_at)
            or event.event_key != check.event_key
            or check.observation.get("event_id") != str(event.id)
            or check.observation.get("binding_id") != str(binding.id)
            or binding.bound_at > context.decision_time
            or not await _verified_research_binding(session, binding, event, now)
            or not await _audited(session, event, now)
        ):
            continue
        receipt = receipts.get(item.trigger_id)
        verified = (
            receipt is not None
            and item.status == "addressed"
            and (receipt.account_id, receipt.instrument_id, receipt.kind, receipt.event_key)
            == (context.account_id, run.instrument_id, "disclosure", event.event_key)
            and (receipt.cycle_id, receipt.output_id, receipt.snapshot_id)
            == (context.cycle_id, output_id, run.data_snapshot_id)
            and (receipt.context_hash, receipt.proposal_hash) == (context_hash, proposal_hash)
            and context.decision_time <= receipt.observed_at <= now
            and await validate_daily_event_receipt(session, receipt.id)
        )
        result.setdefault(
            event.id,
            DailySecReviewItem(
                event_id=event.id,
                event_key=event.event_key,
                judgment=item.status,
                rationale=item.rationale,
                receipt_status="recorded"
                if verified
                else "not_recorded"
                if receipt is None
                else "unverified",
                receipt_at=receipt.observed_at if receipt is not None and verified else None,
            ),
        )
    return tuple(result.values())


async def _verified_research_binding(
    session: AsyncSession,
    binding: SecEventResearchBinding,
    event: SecDiscoveryEvent,
    now: datetime,
) -> bool:
    return (
        (binding.event_id, binding.account_id, binding.instrument_id, binding.rule_id)
        == (event.id, event.account_id, event.instrument_id, event.rule_id)
        and binding.metadata_hash == event.metadata_hash
        and event.first_seen_at <= binding.bound_at <= now
        and await _audited(session, binding, now)
    )


async def read_bound_notice(
    session: AsyncSession, trigger: MonitorTrigger, check: MonitorCheck, now: datetime
) -> DurableSecNoticeView | None:
    if trigger.durable_binding_id is None or trigger.outbox_id is not None:
        return None
    row = (
        await session.execute(
            select(SecEventResearchBinding, SecDiscoveryEvent)
            .join(SecDiscoveryEvent, SecDiscoveryEvent.id == SecEventResearchBinding.event_id)
            .where(
                SecEventResearchBinding.id == trigger.durable_binding_id,
                SecEventResearchBinding.trigger_id == trigger.id,
                SecEventResearchBinding.check_id == trigger.check_id,
                SecEventResearchBinding.check_id == check.id,
                SecEventResearchBinding.batch_id == trigger.batch_id,
                SecEventResearchBinding.plan_id == check.plan_id,
                SecEventResearchBinding.bound_at == check.checked_at,
                SecDiscoveryEvent.account_id == trigger.account_id,
                SecDiscoveryEvent.instrument_id == trigger.instrument_id,
                SecDiscoveryEvent.event_key == trigger.event_key,
                SecDiscoveryEvent.observation_receipt_id.is_(None),
            )
        )
    ).one_or_none()
    if row is None:
        return None
    binding, event = row
    if not await _verified_research_binding(session, binding, event, now) or not await _audited(
        session, event, now
    ):
        return None
    return await _read_notice(session, event, now)


async def read_event_research_status(
    session: AsyncSession, event: SecDiscoveryEvent, now: datetime
) -> DurableSecResearchStatus:
    status, _ = await _read_event_research(session, event, now)
    return status


async def _read_preparation_rejection(
    session: AsyncSession, binding: SecEventResearchBinding, now: datetime
) -> DurableSecPreparationRejection | None:
    from nexus.ops.monitor_batch_prepare import CLAIM, RESULT, SCHEMA

    # A lone pre-collection rejection can be read back without projecting a
    # later attempt, inferring a run, or running today's preparation checks.
    superseded = select(SecResearchBatchSupersession.id).where(
        SecResearchBatchSupersession.old_batch_id == binding.batch_id,
        SecResearchBatchSupersession.created_at <= now,
    )
    rows = (
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.action.in_((CLAIM, RESULT)),
                AuditEvent.payload["batch_id"].astext == str(binding.batch_id),
                AuditEvent.created_at <= now,
                AuditEvent.occurred_at <= now,
                ~superseded.exists(),
            )
            .limit(2)
        )
    ).all()
    if len(rows) != 1:
        return None
    receipt = rows[0]
    payload = receipt.payload
    if (
        receipt.actor_id != "research-monitor"
        or receipt.action != RESULT
        or receipt.schema_version != SCHEMA
        or receipt.occurred_at < binding.bound_at
        or payload.get("account_id") != str(binding.account_id)
        or payload.get("instrument_id") != str(binding.instrument_id)
        or payload.get("status") != "blocked"
        or "deferred_before_collection" in payload
        or any(
            type(payload.get(key)) is not int or payload[key] != 0
            for key in ("provider_requests", "model_requests")
        )
        or payload.get("job_created") is not False
        or payload.get("execution_locked") is not True
    ):
        return None
    operation = payload.get("operation_id")
    if not isinstance(operation, str):
        return None
    try:
        if str(UUID(operation)) != operation:
            return None
    except ValueError:
        return None
    reason = payload.get("reason")
    if reason == "MONITOR_PREPARATION_INELIGIBLE":
        return DurableSecPreparationRejection(rejected_at=receipt.occurred_at, reason="ineligible")
    if reason in ("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN", "MONITOR_ACCOUNT_BUSY_OR_UNKNOWN"):
        return DurableSecPreparationRejection(
            rejected_at=receipt.occurred_at, reason="account_unavailable"
        )
    return None


async def _read_event_research(
    session: AsyncSession,
    event: SecDiscoveryEvent,
    now: datetime,
    *,
    include_preparation: bool = False,
) -> tuple[DurableSecResearchStatus, DurableSecPreparationRejection | None]:
    """Project only saved research and per-event receipt facts for this exact event."""
    if max(event.created_at, event.first_seen_at) > now:
        return "unverified", None
    if event.observation_receipt_id is not None:
        return "observation_only", None
    daily_receipt = await session.scalar(
        select(SecDurableDailyEventReceipt).where(
            SecDurableDailyEventReceipt.event_id == event.id,
            SecDurableDailyEventReceipt.created_at <= now,
        )
    )
    mirrored = (
        await session.scalars(
            select(SecEventConsumptionReceipt)
            .where(
                SecEventConsumptionReceipt.event_id == event.id,
                SecEventConsumptionReceipt.created_at <= now,
            )
            .limit(2)
        )
    ).all()
    # Receipt writers enforce the exact underlying research, review and settlement.
    # Keep that receipt independent of a later plan, a run status or notification delivery.
    if daily_receipt is not None:
        if (
            mirrored
            or not event.first_seen_at <= daily_receipt.observed_at == daily_receipt.created_at
            or not await _audited(session, daily_receipt, now)
        ):
            return "unverified", None
        return "addressed_daily", None
    if mirrored:
        if len(mirrored) != 1:
            return "unverified", None
        receipt = mirrored[0]
        matched = await session.get(SecEventResearchBinding, receipt.binding_id)
        if (
            matched is None
            or receipt.status != "addressed"
            or (receipt.mixed_receipt_id is None) == (receipt.daily_receipt_id is None)
            or matched.bound_at > receipt.created_at
            or not await _verified_research_binding(session, matched, event, now)
            or not await _audited(session, receipt, now)
        ):
            return "unverified", None
        return (
            "addressed_daily" if receipt.daily_receipt_id is not None else "addressed_increment"
        ), None

    # A supersession retains the original binding. Read current candidates first
    # so earlier custody cannot hide the verified terminal of the current batch.
    bindings = (
        await session.execute(
            select(SecEventResearchBinding, SecResearchBatchSupersession)
            .outerjoin(
                SecResearchBatchSupersession,
                and_(
                    SecResearchBatchSupersession.old_batch_id == SecEventResearchBinding.batch_id,
                    SecResearchBatchSupersession.created_at <= now,
                ),
            )
            .where(
                SecEventResearchBinding.event_id == event.id,
                SecEventResearchBinding.created_at <= now,
            )
            .order_by(
                SecResearchBatchSupersession.id.is_(None).desc(),
                SecEventResearchBinding.bound_at.desc(),
                SecEventResearchBinding.id.desc(),
            )
            .limit(2)
        )
    ).all()
    if not bindings:
        return "no_receipt", None
    current: SecEventResearchBinding | None = None
    for binding, supersession in bindings:
        if not await _verified_research_binding(session, binding, event, now):
            return "unverified", None
        if supersession is not None:
            if not await _audited(session, supersession, now):
                return "unverified", None
        elif current is not None:
            return "unverified", None
        else:
            current = binding
    if current is not None:
        linked = (
            await session.execute(
                select(MonitorIncrement, AgentResearchRunRecord, Job)
                .join(AgentResearchRunRecord, AgentResearchRunRecord.id == MonitorIncrement.run_id)
                .join(Job, Job.id == MonitorIncrement.job_id)
                .where(
                    MonitorIncrement.batch_id == current.batch_id,
                    MonitorIncrement.created_at <= now,
                )
            )
        ).one_or_none()
        if linked is None and include_preparation:
            return "bound", await _read_preparation_rejection(session, current, now)
        if linked is not None:
            increment, run, job = linked
            if (
                (increment.account_id, increment.instrument_id, run.instrument_id)
                != (event.account_id, event.instrument_id, event.instrument_id)
                or job.job_type != "agent.paper.research"
                or job.payload != {"run_id": str(run.id)}
                or max(run.created_at, job.created_at) > now
            ):
                return "unverified", None
            if await read_failed_increment_terminal(
                session, run=run, job=job, bound_at=current.bound_at, now=now
            ):
                return "increment_failed", None
    return "bound", None


async def _account(
    session: AsyncSession, run: AgentResearchRunRecord, now: datetime
) -> UUID | None:
    snapshot = await session.get(DataSnapshot, run.data_snapshot_id)
    if snapshot is None or not is_research_only(snapshot):
        return await _monitor_account(session, run, now)
    if (
        max(snapshot.created_at, snapshot.observed_at, snapshot.available_at, snapshot.received_at)
        > now
    ):
        return None
    try:
        require_research_only_snapshot(snapshot)
        # Pure research has no portfolio context. Its verified request is the
        # account authority for displaying independently persisted discovery facts.
        request = await session.scalar(
            select(ManualPaperRequest)
            .join(
                ResearchRequestManifest, ResearchRequestManifest.request_id == ManualPaperRequest.id
            )
            .join(
                ResearchRequestMember,
                ResearchRequestMember.manifest_id == ResearchRequestManifest.id,
            )
            .join(Job, Job.id == ResearchRequestMember.job_id)
            .where(
                ManualPaperRequest.mode == "research_only",
                ManualPaperRequest.created_at <= now,
                ManualPaperRequest.requested_at <= now,
                ResearchRequestManifest.created_at <= now,
                ResearchRequestMember.created_at <= now,
                ResearchRequestMember.run_id == run.id,
                ResearchRequestMember.instrument_id == run.instrument_id,
                ResearchRequestMember.data_snapshot_id == snapshot.id,
                Job.created_at <= now,
            )
        )
        if request is None:
            return None
        manifest = await read_research_manifest(session, request)
    except ValueError:
        return None
    if manifest is None or not any(member.run_id == run.id for member in manifest.members):
        return None
    return request.account_id


async def read_durable_sec_view(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    *,
    now: datetime,
    include_notice: bool = False,
    include_notice_permit: bool = False,
    include_handset: bool = False,
    include_research: bool = False,
    include_collection: bool = False,
    include_preparation: bool = False,
) -> DurableSecView | None:
    now = require_utc(now)
    if max(run.created_at, run.decision_time) > now:
        return None
    account_id = await _account(session, run, now)
    if account_id is None:
        return None
    rule = await session.scalar(
        select(SecMonitorRule).where(
            SecMonitorRule.account_id == account_id,
            SecMonitorRule.instrument_id == run.instrument_id,
            SecMonitorRule.created_at <= now,
        )
    )
    if rule is None:
        return None
    unknown = DurableSecView(
        observed_at=now,
        rule_id=rule.id,
        state="unknown",
        effective_at=None,
        forms=(),
        latest_check=None,
        event_count=0,
        events=(),
        execution_locked=True,
    )
    state = await session.scalar(
        select(SecMonitorRuleState)
        .where(
            SecMonitorRuleState.rule_id == rule.id,
        )
        .order_by(SecMonitorRuleState.sequence.desc())
        .limit(1)
    )
    if (
        state is None
        or state.effective_at > now
        or not await _audited(session, rule, now)
        or not await _audited(session, state, now)
    ):
        return unknown
    try:
        policy = DurableSecPolicy.model_validate(
            {
                "account_id": account_id,
                "instrument_id": run.instrument_id,
                "issuer_cik": rule.issuer_cik,
                "forms": rule.forms,
                "effective_at": rule.effective_at,
                "policy_version": rule.policy_version,
            }
        )
        if policy.effective_at > now:
            return unknown
        if include_collection:
            collection = await read_latest_sec_collection(session, rule, now)
            unknown = unknown.model_copy(update={"latest_collection": collection})
        check = await session.scalar(
            select(SecDiscoveryCheck)
            .where(
                SecDiscoveryCheck.rule_id == rule.id,
                SecDiscoveryCheck.created_at <= now,
            )
            .order_by(SecDiscoveryCheck.checked_at.desc(), SecDiscoveryCheck.id.desc())
            .limit(1)
        )
        if check is not None and not await _audited(session, check, now):
            return unknown
        event_scope = (SecDiscoveryEvent.rule_id == rule.id, SecDiscoveryEvent.created_at <= now)
        count = await session.scalar(
            select(func.count()).select_from(SecDiscoveryEvent).where(*event_scope)
        )
        rows = list(
            (
                await session.scalars(
                    select(SecDiscoveryEvent)
                    .where(*event_scope)
                    .order_by(SecDiscoveryEvent.first_seen_at.desc(), SecDiscoveryEvent.id.desc())
                    .limit(5)
                )
            ).all()
        )
        conflicts = (
            set(
                (
                    await session.scalars(
                        select(SecDiscoveryEventRevision.event_id).where(
                            SecDiscoveryEventRevision.event_id.in_([row.id for row in rows]),
                            SecDiscoveryEventRevision.created_at <= now,
                        )
                    )
                ).all()
            )
            if rows
            else set()
        )
        events = []
        for row in rows:
            if not await _audited(session, row, now):
                return unknown
            research_status: DurableSecResearchStatus | None = None
            rejection = None
            notice = None
            if row.observation_receipt_id is not None:
                research_status = "observation_only"
            else:
                if include_research:
                    research_status, rejection = await _read_event_research(
                        session, row, now, include_preparation=include_preparation
                    )
            if include_notice:
                notice = await _read_notice(session, row, now, include_handset=include_handset)
            events.append(
                project_event(
                    row,
                    policy,
                    now,
                    conflict=row.id in conflicts,
                    notice=notice,
                    research_status=research_status,
                    preparation_rejection=rejection,
                )
            )
        notice_permit = None
        if include_notice_permit:
            permit = await read_active_permit(session, rule_id=rule.id)
            if permit is None:
                notice_permit = DurableSecNoticePermitView(active=False, expires_at=None)
            elif permit.created_at <= now and (
                permit.expires_at is None or now < permit.expires_at
            ):
                notice_permit = DurableSecNoticePermitView(
                    active=True, expires_at=permit.expires_at
                )
        return DurableSecView.model_validate(
            {
                "observed_at": now,
                "rule_id": rule.id,
                "state": state.state,
                "effective_at": policy.effective_at,
                "forms": policy.forms,
                "latest_check": (
                    project_check(check, now, collection=unknown.latest_collection)
                    if check is not None
                    else None
                ),
                "latest_collection": unknown.latest_collection,
                "notice_permit": notice_permit,
                "event_count": count or 0,
                "events": events,
                "execution_locked": True,
            }
        )
    except ValueError:
        return unknown
