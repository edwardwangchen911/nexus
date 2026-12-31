"""Atomically reconcile a new daily study and its exact historical event consumption."""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.monitoring.daily_contracts import compile_daily_pending_proposal
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.monitoring import (
    MonitorCoverageReceipt,
    MonitorDailyEventReceipt,
    MonitorPlan,
)
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import AuditEvent

_RESULT = "research.monitor.daily_events_reconciled"
_COVERED = "research.monitor.daily_event_covered"
_SCHEMA = "daily_monitor_consumption_v2"
_REJECTED = "MONITOR_DAILY_REPLACEMENT_REJECTED"
_INVALID = "MONITOR_DAILY_EVENT_RESULT_UNVERIFIED"


def frozen_daily_predecessor(context: BaseModel, kind: str) -> tuple[UUID | None, int | None]:
    try:
        value = context.model_dump(mode="json")["predecessors"][kind]
        identity = value["plan_id"]
        generation = value["generation"]
        if kind not in {"price", "disclosure"} or (identity is None) != (generation is None):
            raise ValueError
        return (None, None) if identity is None else (UUID(str(identity)), int(generation))
    except (KeyError, TypeError, ValueError):
        raise ValueError("MONITOR_DAILY_PREDECESSOR_INVALID") from None


async def _read_result(
    session: AsyncSession, *, account_id: UUID, run: AgentResearchRunRecord
) -> tuple[MonitorCoverageReceipt, ...]:
    """Under the security lock, only a completely absent result permits first issuance."""
    from nexus.agents.paper_context import read_frozen_daily_monitoring_context
    from nexus.monitoring.daily_v2_consumption import validate_daily_event_receipt

    rows = tuple(
        await session.scalars(
            select(MonitorCoverageReceipt).where(MonitorCoverageReceipt.run_id == run.id)
        )
    )
    proofs = tuple(
        await session.scalars(
            select(MonitorDailyEventReceipt).where(MonitorDailyEventReceipt.run_id == run.id)
        )
    )
    # Match by either end. Filtering to the expected actor/schema would hide
    # conflicting or orphaned audits and could authorize a fresh issuance.
    payload = AuditEvent.payload
    audits = tuple(
        await session.scalars(
            select(AuditEvent).where(
                or_(
                    (payload["run_id"].astext == str(run.id))
                    & or_(
                        AuditEvent.action.in_((_RESULT, _COVERED)),
                        AuditEvent.schema_version == _SCHEMA,
                        payload["coverage_ids"].is_not(None),
                        payload["consumed_count"].is_not(None),
                    ),
                    *(payload["coverage_ids"].contains([str(row.id)]) for row in rows),
                    payload["receipt_id"].astext.in_([str(proof.id) for proof in proofs])
                    & (AuditEvent.action == _COVERED),
                )
            )
        )
    )
    if not (rows or proofs or audits):
        return ()
    if (
        len(rows) != 2
        or {row.kind for row in rows} != {"price", "disclosure"}
        or any(
            row.run_id != run.id
            or row.account_id != account_id
            or row.instrument_id != run.instrument_id
            or row.research_as_of != run.decision_time
            for row in rows
        )
    ):
        raise ValueError(_INVALID)

    # Validate the frozen Run binding independently of the claimed receipts.
    # Do not reconstruct a historical decision using today's pending sources.
    paper = await read_frozen_daily_monitoring_context(session, run, include_bound_sec_reviews=True)
    if paper is None or paper.pending_monitoring_v2 is None:
        raise ValueError(_INVALID)
    pending = paper.pending_monitoring_v2
    cycle = await session.get(AgentPaperCycleRecord, paper.cycle_id)
    if (
        cycle is None
        or cycle.account_id != account_id
        or cycle.decision_time != run.decision_time
        or pending.cycle_id != cycle.id
        or pending.account_id != account_id
        or pending.instrument_id != run.instrument_id
        or pending.decision_time != run.decision_time
    ):
        raise ValueError(_INVALID)

    if any(row.reason == _REJECTED for row in rows):
        # The installer savepoint rolled back, including all its audit events.
        if (
            proofs
            or audits
            or any(
                row.reason != _REJECTED
                or row.status != "gap"
                or row.output_id is not None
                or row.active_plan_id is not None
                or row.quality_status is not None
                for row in rows
            )
        ):
            raise ValueError(_INVALID)
        return rows

    if any(
        audit.actor_id != "research-monitor"
        or audit.schema_version != _SCHEMA
        or audit.action not in {_RESULT, _COVERED}
        or audit.payload.get("run_id") != str(run.id)
        for audit in audits
    ):
        raise ValueError(_INVALID)
    results = [audit.payload for audit in audits if audit.action == _RESULT]
    covered = [audit.payload.get("receipt_id") for audit in audits if audit.action == _COVERED]
    if len(results) != 1:
        raise ValueError(_INVALID)
    ids = results[0].get("coverage_ids")
    count = results[0].get("consumed_count")
    if (
        type(count) is not int
        or count != len(proofs)
        or not isinstance(ids, list)
        or len(ids) != 2
        or not all(isinstance(value, str) for value in ids)
        or set(ids) != {str(row.id) for row in rows}
        or len(covered) != len(proofs)
        or not all(isinstance(value, str) for value in covered)
        or set(covered) != {str(proof.id) for proof in proofs}
    ):
        raise ValueError(_INVALID)
    for proof in proofs:
        if (
            proof.account_id != account_id
            or proof.instrument_id != run.instrument_id
            or proof.run_id != run.id
            or proof.cycle_id != cycle.id
            or not await validate_daily_event_receipt(session, proof.id)
        ):
            raise ValueError(_INVALID)
    return rows


async def reconcile_daily_event_run(
    session: AsyncSession,
    *,
    account_id: UUID,
    run: AgentResearchRunRecord,
    now: datetime,
    new_receipts_only: bool = False,
) -> tuple[MonitorCoverageReceipt, ...] | None:
    """Return verified receipts, or only new ones for counters. None means still pending."""
    from nexus.agents.paper_context import read_agent_paper_research_context
    from nexus.audit.service import append_audit_event
    from nexus.monitoring.daily_v2_consumption import record_daily_event_consumption
    from nexus.monitoring.disclosure_installation import _install_mixed_or_legacy_disclosure
    from nexus.monitoring.installation import _install_mixed_or_legacy_plan
    from nexus.monitoring.reconciliation import _native_finished, _scope_evidence
    from nexus.monitoring.source_qualification import load_qualified_source
    from nexus.monitoring.storage import lock_security

    await lock_security(session, account_id=account_id, instrument_id=run.instrument_id)
    existing = await _read_result(session, run=run, account_id=account_id)
    if existing:
        return () if new_receipts_only else existing
    # Share only immutable inputs within the locked daily savepoint. Keep the
    # seal's independent owner, budget and terminal observations below.
    from contextlib import nullcontext

    from nexus.paper.manual_request import _locked_admission_inputs

    with (
        _locked_admission_inputs(session)
        if run.status == "failed" and run.settled_cost_usd is None
        else nullcontext()
    ):
        await _scope_evidence(session, run=run, account_id=account_id)
        paper = await read_agent_paper_research_context(
            session,
            snapshot_id=run.data_snapshot_id,
            instrument_id=run.instrument_id,
            as_of=run.decision_time,
        )
    if paper is None or paper[0].pending_monitoring_v2 is None:
        raise ValueError("MONITOR_DAILY_EVENT_CONTEXT_INVALID")
    context = paper[0].pending_monitoring_v2
    if not await _native_finished(session, run, now, coverage_account_id=account_id):
        return None
    reservation = await session.scalar(
        select(AgentDailyBudgetReservationRecord).where(
            AgentDailyBudgetReservationRecord.run_id == run.id
        )
    )
    known = (
        reservation is not None
        and reservation.state == "settled"
        and run.input_tokens is not None
        and run.output_tokens is not None
        and run.settled_cost_usd is not None
        and reservation.settled_usd == run.settled_cost_usd
    )
    terminal = await session.scalar(
        select(AgentResearchOutputRecord).where(
            AgentResearchOutputRecord.run_id == run.id,
            AgentResearchOutputRecord.role.is_(None),
            AgentResearchOutputRecord.status == "completed",
        )
    )
    source = None
    proposal = None
    reason = "MONITOR_RUN_FAILED" if known else "MONITOR_UNKNOWN_USAGE"
    if known and terminal is not None and run.status == "completed":
        try:
            source = await load_qualified_source(
                session, account_id=account_id, output_id=terminal.id, now=now
            )
            roles = {row.role: row for row in source.role_outputs}
            candidate = source.intent.daily_pending_proposal
            if candidate is None or candidate != roles["orchestrator"].daily_pending_proposal:
                raise ValueError("MONITOR_DAILY_EVENT_ADOPTION_INVALID")
            proposal = compile_daily_pending_proposal(
                candidate,
                {
                    str(role): row.daily_pending_review
                    for role, row in roles.items()
                    if role in {"bear", "evidence_audit"} and row.daily_pending_review is not None
                },
                context_hash=context.content_hash,
                trigger_ids=tuple(row.trigger_id for row in context.trigger_checks),
                evidence_refs=source.evidence,
                audit_vote=roles["evidence_audit"].vote,
                adoption_hash=roles["portfolio"].daily_pending_adoption_hash,
            )
            reason = "MONITOR_NO_APPROVED_CONDITION"
        except ValueError:
            reason = "MONITOR_DAILY_EVENT_REVIEW_UNVERIFIED"
    priors = {}
    superseded = False
    for kind in ("price", "disclosure"):
        prior = await session.scalar(
            select(MonitorPlan)
            .where(
                MonitorPlan.account_id == account_id,
                MonitorPlan.instrument_id == run.instrument_id,
                MonitorPlan.kind == kind,
            )
            .order_by(MonitorPlan.generation.desc())
            .limit(1)
        )
        priors[kind] = prior
        expected_id, expected_generation = frozen_daily_predecessor(context, kind)
        if (None if prior is None else prior.id, None if prior is None else prior.generation) != (
            expected_id,
            expected_generation,
        ):
            superseded = True
    receipts = []
    for kind in ("price", "disclosure"):
        prior = priors[kind]
        active, status, fixed = None, "gap" if known else "unknown", reason
        if superseded:
            status, fixed = "superseded", "MONITOR_SOURCE_SUPERSEDED"
        elif proposal is not None and source is not None:
            kinds = {row.trigger_id: row.kind for row in context.trigger_checks}
            roles = {row.role: row for row in source.role_outputs}
            available = (
                source.intent.monitoring_proposal
                if kind == "price"
                else source.intent.disclosure_proposal
            )
            if any(
                item.status == "unresolved" and kinds[item.trigger_id] == kind
                for item in proposal.items
            ):
                fixed = "MONITOR_KIND_EVENTS_UNRESOLVED"
            elif available is not None:
                installer = (
                    _install_mixed_or_legacy_plan
                    if kind == "price"
                    else _install_mixed_or_legacy_disclosure
                )
                try:
                    installed = await installer(
                        session,
                        account_id=account_id,
                        output_id=source.output.id,
                        expected_predecessor_id=None if prior is None else prior.id,
                        now=now,
                    )
                except ValueError:
                    raise DailyEventReplacementRejected from None
                active, status, fixed = installed.id, "installed", "MONITOR_INSTALLED"
        row = MonitorCoverageReceipt(
            kind=kind,
            account_id=account_id,
            instrument_id=run.instrument_id,
            run_id=run.id,
            output_id=None if terminal is None else terminal.id,
            prior_plan_id=None if prior is None else prior.id,
            active_plan_id=active,
            research_as_of=run.decision_time,
            observed_at=now,
            status=status,
            reason=fixed,
            quality_status=None if source is None else source.intent.quality_status,
        )
        session.add(row)
        receipts.append(row)
    await session.flush()
    consumed = 0
    if proposal is not None and source is not None and not superseded:
        consumed = await record_daily_event_consumption(
            session, qualified=source, account_id=account_id, now=now
        )
    await append_audit_event(
        session,
        actor_id="research-monitor",
        action="research.monitor.daily_events_reconciled",
        schema_version="daily_monitor_consumption_v2",
        occurred_at=now,
        payload={
            "run_id": str(run.id),
            "coverage_ids": [str(row.id) for row in receipts],
            "consumed_count": consumed,
            "execution_locked": True,
        },
    )
    return tuple(receipts)


class DailyEventReplacementRejected(ValueError):
    def __init__(self) -> None:
        super().__init__("MONITOR_DAILY_REPLACEMENT_REJECTED")


async def record_daily_event_replacement_gap(
    session: AsyncSession, *, account_id: UUID, run: AgentResearchRunRecord, now: datetime
) -> tuple[MonitorCoverageReceipt, ...]:
    """After the atomic savepoint rolls back, preserve safe closeout without replay."""
    receipts = []
    for kind in ("price", "disclosure"):
        prior = await session.scalar(
            select(MonitorPlan)
            .where(
                MonitorPlan.account_id == account_id,
                MonitorPlan.instrument_id == run.instrument_id,
                MonitorPlan.kind == kind,
            )
            .order_by(MonitorPlan.generation.desc())
            .limit(1)
        )
        row = MonitorCoverageReceipt(
            kind=kind,
            account_id=account_id,
            instrument_id=run.instrument_id,
            run_id=run.id,
            output_id=None,
            prior_plan_id=None if prior is None else prior.id,
            active_plan_id=None,
            research_as_of=run.decision_time,
            observed_at=now,
            status="gap",
            reason="MONITOR_DAILY_REPLACEMENT_REJECTED",
            quality_status=None,
        )
        session.add(row)
        receipts.append(row)
    await session.flush()
    return tuple(receipts)
