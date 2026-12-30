"""Bounded persisted projection for the internal-paper workbench."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.api.schemas.paper import (
    AgentPaperCycleResponse,
    AgentPaperSessionSummaryResponse,
    PaperOrderResponse,
    PaperPortfolioResponse,
)
from nexus.api.schemas.workbench import (
    WorkbenchAccountSummaryResponse,
    WorkbenchAttentionResponse,
    WorkbenchCompatibilityResponse,
    WorkbenchLoopResponse,
    WorkbenchResponse,
    WorkbenchReviewResponse,
    WorkbenchReviewScope,
)
from nexus.ops.agent_paper_loop import (
    _classify_agent_paper_service_heartbeat,
    parse_agent_paper_process_version,
)
from nexus.paper.agent_cycle import _TRIGGER_FAILURE_CODES
from nexus.paper.portfolio_policy import PORTFOLIO_ALLOCATION_V1
from nexus.paper.read_service import PaperReadService
from nexus.persistence.migrations import (
    AGENT_PAPER_LOOP_PROCESS_VERSION,
    CURRENT_MIGRATION_HEAD,
)
from nexus.persistence.models.runtime import IdempotencyRecord, WorkerHeartbeat
from nexus.research.longbridge_observation import workbench_observations
from nexus.workbench.activity_read import read_activity
from nexus.workbench.history_delta import FullCheckRequired, review_read
from nexus.workbench.readiness import cycle_blocker, runtime_readiness
from nexus.workbench.saved_requests import read_recent_requests, research_preview


class WorkbenchReadService:
    def __init__(
        self,
        session: AsyncSession,
        request_time: datetime,
        *,
        expected_release_revision: str | None = None,
    ) -> None:
        if request_time.tzinfo is None or request_time.utcoffset() is None:
            raise ValueError("request_time must be timezone-aware")
        self._session = session
        self._request_time = request_time.astimezone(UTC)
        self._expected_release_revision = expected_release_revision

    async def read(self, *, include_activity: bool = True) -> WorkbenchResponse:
        """Project one snapshot. Overview never publishes or invalidates a review."""
        if not include_activity:
            return await self._project(include_activity=False)
        with review_read(
            self._session, incremental=False, revision=self._expected_release_revision
        ) as visit:
            result = await self._project(include_activity=True)
            if visit is not None:
                visit.complete = (
                    result.activity is not None
                    and result.activity.read_status == "complete"
                    and result.account is not None
                    and result.execution_locked
                )
            return result

    async def review(self) -> WorkbenchReviewResponse:
        """Recheck SQL activity with prior historical evidence, never issue a budget or action."""
        paper = PaperReadService(self._session, self._request_time)
        account, portfolio = await paper.account()

        def unavailable() -> WorkbenchReviewResponse:
            return WorkbenchReviewResponse(
                portfolio_id=portfolio.id,
                mode="full_required",
                observed_at=self._request_time,
                originals_verified_at=None,
                historical_originals_rechecked=False,
                execution_locked=True,
                can_start=False,
                scopes=(),
            )

        with review_read(self._session, incremental=True) as visit:
            if visit is None or visit.previous is None or visit.previous.account != account.id:
                return unavailable()
            decision_session = await paper._current_xnys_session()
            if not visit.current():
                return unavailable()
            try:
                activity = await read_activity(
                    self._session,
                    read_at=self._request_time,
                    decision_session=decision_session,
                )
            except FullCheckRequired:
                visit.invalidate()
                return unavailable()
            checked = visit.original_time()
            if checked is None or any(
                s.selection == "unavailable"
                or any(c.read_status == "unavailable" for c in s.candidates)
                for s in activity.scopes
            ):
                visit.invalidate()
                return unavailable()
            return WorkbenchReviewResponse(
                portfolio_id=portfolio.id,
                mode="incremental",
                observed_at=self._request_time,
                originals_verified_at=checked,
                historical_originals_rechecked=False,
                execution_locked=True,
                can_start=False,
                scopes=tuple(
                    WorkbenchReviewScope(mode=s.mode, selection=s.selection, occupancy=s.occupancy)
                    for s in activity.scopes
                ),
            )

    async def _project(self, *, include_activity: bool) -> WorkbenchResponse:
        paper = PaperReadService(self._session, self._request_time)
        account_id, cycles, summary = await paper.workbench_cycles()
        portfolio = await paper.portfolio(include_comparison=False)
        active_orders = await paper.active_orders(limit=20)
        latest = cycles[0] if cycles else None
        loop, compatibility = await self._loop_status(account_id)
        # Materialize every other database input before the final history
        # guard. No late reads may silently introduce an unstamped dependency.
        trigger_failure = (
            await self._trigger_failure(account_id, summary) if latest is None else None
        )
        return WorkbenchResponse(
            longbridge_observations=await workbench_observations(
                self._session, account_id, self._request_time
            ),
            recent_requests=await read_recent_requests(
                self._session, account_id, self._request_time
            ),
            research_preview=await research_preview(self._session, account_id, self._request_time)
            if include_activity
            and compatibility.database_migration_heads == (CURRENT_MIGRATION_HEAD,)
            else None,
            activity=await read_activity(
                self._session,
                read_at=self._request_time,
                decision_session=summary.decision_session,
            )
            if include_activity
            else None,
            mode="internal_paper",
            execution_locked=True,
            loop=loop,
            compatibility=compatibility,
            readiness=runtime_readiness(
                cycles,
                summary,
                active_orders,
                trigger_failure_code=trigger_failure,
            ),
            session=summary,
            latest_cycle=latest,
            active_orders=active_orders,
            account=_account_summary(portfolio),
            attention=_attention_items(
                latest=latest,
                orders=active_orders,
                loop=loop,
                session=summary,
            ),
        )

    async def _trigger_failure(
        self, account_id: UUID, summary: AgentPaperSessionSummaryResponse
    ) -> str | None:
        """Read this displayed session's exact natural claim, never the next slot."""
        if summary.decision_session is None or summary.status == "calendar_unavailable":
            return None
        slot = datetime.combine(
            summary.decision_session,
            PORTFOLIO_ALLOCATION_V1.decision_local_time,
            tzinfo=ZoneInfo(PORTFOLIO_ALLOCATION_V1.decision_timezone),
        ).astimezone(UTC)
        claim = await self._session.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.actor_id == f"local-agent-paper-schwab:{account_id}",
                IdempotencyRecord.route == "agent-paper-schwab-trigger-v2",
                IdempotencyRecord.idempotency_key == slot.isoformat(),
                IdempotencyRecord.schema_version == "agent_paper_schwab_trigger_v2",
                IdempotencyRecord.created_at <= self._request_time,
            )
        )
        if claim is None:
            return None
        payload = claim.response_payload
        if not isinstance(payload, dict) or set(payload) != {"outcome", "error_code"}:
            return "AGENT_PAPER_RESULT_UNKNOWN"
        code = payload.get("error_code")
        if (
            payload.get("outcome") == "failed"
            and isinstance(code, str)
            and code in _TRIGGER_FAILURE_CODES
            and code != "AGENT_PAPER_TRIGGER_FAILED"
        ):
            return code
        # A claim without a cycle is not proof of completion or failure.
        return "AGENT_PAPER_RESULT_UNKNOWN"

    async def _loop_status(
        self,
        account_id: UUID,
    ) -> tuple[WorkbenchLoopResponse, WorkbenchCompatibilityResponse]:
        from nexus.paper.host_probe_state import (
            AstraIntakeHold,
            ManualUnknownResearchHold,
            SynthesisTimeoutResearchHold,
            latest_probe_state,
        )
        from nexus.paper.manual_host_exit import valid_host_exit
        from nexus.paper.synthesis_live_hold import require_synthesis_hold_audit

        heads = tuple(
            await self._session.scalars(
                text("SELECT version_num FROM alembic_version ORDER BY version_num LIMIT 11")
            )
        )
        row = (
            await self._session.execute(
                select(func.clock_timestamp(), WorkerHeartbeat, valid_host_exit())
                .where(WorkerHeartbeat.queue == "agent_paper")
                .order_by(WorkerHeartbeat.seen_at.desc(), WorkerHeartbeat.id.desc())
                .limit(1)
            )
        ).one_or_none()
        heartbeat = row[1] if row else None
        classification = (
            "missing"
            if row is None
            else _classify_agent_paper_service_heartbeat(row[0], heartbeat)["status"]
        )
        _, reported_release_revision = parse_agent_paper_process_version(
            heartbeat.process_version if heartbeat else None
        )
        release_status: Literal["matching", "mismatching", "unknown"] = (
            "unknown"
            if self._expected_release_revision is None or reported_release_revision is None
            else (
                "matching"
                if self._expected_release_revision == reported_release_revision
                else "mismatching"
            )
        )
        if release_status == "mismatching":
            classification = "incompatible"
        compatibility = WorkbenchCompatibilityResponse(
            status="unknown"
            if classification in {"missing", "unavailable"} or release_status == "unknown"
            else (
                "incompatible"
                if classification == "incompatible" or heads != (CURRENT_MIGRATION_HEAD,)
                else "compatible"
            ),
            release_status=release_status,
            expected_process_version=AGENT_PAPER_LOOP_PROCESS_VERSION,
            expected_release_revision=self._expected_release_revision,
            expected_migration_head=CURRENT_MIGRATION_HEAD,
            reported_process_version=heartbeat.process_version if heartbeat else None,
            reported_release_revision=reported_release_revision,
            reported_migration_head=heartbeat.migration_head if heartbeat else None,
            database_migration_heads=heads,
        )
        if heads != (CURRENT_MIGRATION_HEAD,):
            compatibility.status = "incompatible"
            classification = "incompatible"
        hold_reason = None
        if classification == "fresh" or (row is not None and row[2] and classification == "stale"):
            state = await latest_probe_state(self._session, account_id)
            if isinstance(state, SynthesisTimeoutResearchHold) and (
                heartbeat is not None and heartbeat.worker_id == state.worker
            ):
                await require_synthesis_hold_audit(self._session, account_id, state)
                if row is not None and row[2]:
                    classification = "stopped_synthesis"
                else:
                    classification = "degraded"
                    hold_reason = (
                        "SYNTHESIS_TIMEOUT_SEC_ONLY"
                        if state.phase == "sec_ready"
                        else "SYNTHESIS_TIMEOUT_WAITING"
                    )
            elif classification == "fresh" and state and state.consecutive:
                classification = "degraded"
                if isinstance(state, AstraIntakeHold) and (
                    heartbeat is None
                    or heartbeat.worker_id != state.worker
                    or heartbeat.process_version != state.version
                    or heartbeat.started_at.astimezone(UTC).isoformat() != state.started
                ):
                    classification = "unavailable"
                elif isinstance(state, ManualUnknownResearchHold):
                    from nexus.paper.manual_unknown_hold import require_manual_hold_audit

                    await require_manual_hold_audit(self._session, account_id, state)
                    hold_reason = "RESEARCH_SETTLEMENT_HOLD"
                else:
                    hold_reason = state.reason
        reasons = {
            "degraded": hold_reason,
            "missing": "HEARTBEAT_MISSING",
            "unavailable": "HEARTBEAT_INVALID",
            "stale": "HEARTBEAT_STALE",
            "incompatible": "HEARTBEAT_INCOMPATIBLE",
            "stopped_synthesis": "SYNTHESIS_TIMEOUT_STOPPED",
        }
        loop = WorkbenchLoopResponse.model_validate(
            {
                "status": "online"
                if classification == "fresh"
                else "degraded"
                if classification == "degraded"
                else (
                    "offline"
                    if classification in {"stale", "incompatible", "stopped_synthesis"}
                    else "unknown"
                ),
                "reason_code": reasons.get(str(classification)),
                "started_at": heartbeat.started_at if heartbeat else None,
                "last_seen_at": heartbeat.seen_at if heartbeat else None,
                "stale_after_seconds": 30,
            }
        )
        return loop, compatibility


def _account_summary(portfolio: PaperPortfolioResponse) -> WorkbenchAccountSummaryResponse:
    performance = portfolio.performance
    return WorkbenchAccountSummaryResponse(
        portfolio_id=portfolio.portfolio_id,
        currency="USD",
        initial_capital=portfolio.initial_capital,
        data_state=portfolio.data_state,
        as_of=None if performance is None else performance.as_of,
        nav=None if performance is None else performance.nav,
        available_cash=None if performance is None else performance.available_cash,
        reserved_cash=None if performance is None else performance.reserved_cash,
        market_value=None if performance is None else performance.market_value,
        realized_pnl=None if performance is None else performance.realized_pnl,
        unrealized_pnl=None if performance is None else performance.unrealized_pnl,
    )


def _attention_items(
    *,
    latest: AgentPaperCycleResponse | None,
    orders: tuple[PaperOrderResponse, ...],
    loop: WorkbenchLoopResponse,
    session: AgentPaperSessionSummaryResponse,
) -> tuple[WorkbenchAttentionResponse, ...]:
    items: list[WorkbenchAttentionResponse] = []
    if latest is not None and latest.status == "unavailable":
        items.append(
            WorkbenchAttentionResponse(
                kind=(
                    "data"
                    if cycle_blocker(latest) in {"data_missing", "stale"}
                    else (
                        "model" if cycle_blocker(latest) == "research_not_actionable" else "service"
                    )
                ),
                severity="warning",
                title_code="AGENT_PAPER_BLOCKED",
                reason_code=latest.result_code,
                safe_action="view_evidence",
                href=f"/decisions/{latest.cycle_id}",
                cycle_id=latest.cycle_id,
            )
        )
    if latest is not None and latest.status == "failed":
        items.append(
            WorkbenchAttentionResponse(
                kind="model",
                severity="critical",
                title_code="AGENT_PAPER_MODEL_FAILED",
                reason_code=latest.result_code,
                safe_action="view_decision",
                href=f"/decisions/{latest.cycle_id}",
                cycle_id=latest.cycle_id,
            )
        )
    if (
        latest is not None
        and latest.decision is not None
        and "rejected" in latest.decision.risk_outcomes
    ):
        items.append(
            WorkbenchAttentionResponse(
                kind="risk",
                severity="warning",
                title_code="AGENT_PAPER_RISK_REJECTED",
                reason_code="RISK_REJECTED",
                safe_action="view_decision",
                href=f"/decisions/{latest.cycle_id}",
                cycle_id=latest.cycle_id,
            )
        )
    for order in orders:
        if order.status == "reconciling":
            items.append(
                WorkbenchAttentionResponse(
                    kind="execution",
                    severity="critical",
                    title_code="PAPER_ORDER_RECONCILING",
                    reason_code=order.events[-1].reason_code,
                    safe_action="verify_original_result",
                    href="/accounts",
                    order_id=order.order_id,
                )
            )
    if loop.status == "offline" and session.status in {"ready", "in_progress", "completed"}:
        items.append(
            WorkbenchAttentionResponse(
                kind="service",
                severity="warning",
                title_code="AGENT_PAPER_LOOP_OFFLINE",
                reason_code=loop.reason_code or "HEARTBEAT_STALE",
                safe_action="wait",
                href="/settings",
            )
        )
    return tuple(items[:10])
