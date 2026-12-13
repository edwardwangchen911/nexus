"""Single-host persisted queue inspection and one-time protected-scope claim."""

import asyncio
from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, Literal
from uuid import UUID, uuid4

from sqlalchemy import func, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from nexus.agents.research_stages.catalog import stage_catalog_scope
from nexus.market.current_identity import identity_parse_scope
from nexus.ops.pending_probe import ProbeTrace, ReadProbeSaturation, probe_stage, trace
from nexus.paper.agent_cycle_authority import select_agent_paper_service_calendar_authority
from nexus.paper.current_preparation_recovery import (
    begin_preparation_effects,
    start_preparation_execution,
)
from nexus.paper.host_probe_state import require_host_admitting
from nexus.paper.independent_history_scope import SAFE_CODES as HISTORY_SCOPE_CODES
from nexus.paper.manual_request import (
    ManualRequestView,
    claim_manual_request,
    read_manual_request,
    record_manual_request_event,
)
from nexus.paper.single_sol_owner import OFF_SESSION_VERSION
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.manual_paper import ManualPaperRequest, ManualPaperRequestEvent
from nexus.persistence.session import session_factory
from nexus.research.artifact_read_scope import artifact_read_scope
from nexus.research.durable_sec_index import durable_sec_row_parse_scope
from nexus.research.identity_sources import identity_source_parse_scope
from nexus.settings import EngineSettings
from nexus.workbench.evidence_read_scope import evidence_read_scope

if TYPE_CHECKING:
    from nexus.ops.agent_paper_loop import AgentPaperLoopSnapshot
    from nexus.ops.agent_paper_once import AgentPaperTriggerSettings


MANUAL_TRIGGER_PHASES = frozenset(
    {
        "trigger_request",
        "trigger_reservation",
        "trigger_provider",
        "preparation_journal",
        "preparation_effects",
    }
)
MANUAL_TRIGGER_KINDS = frozenset(
    {"timeout", "database", "name_error", "attribute_error", "validation", "unexpected_exception"}
)

MANUAL_TRIGGER_CODES = HISTORY_SCOPE_CODES | frozenset(
    {
        "MANUAL_REQUEST_INVALID",
        "MANUAL_REQUEST_TERMINAL_OR_UNKNOWN",
        "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN",
        "MANUAL_PREPARATION_ACK_BLOCKED",
        "MANUAL_PREPARATION_RECOVERY_BLOCKED",
        "MANUAL_RESULT_UNKNOWN",
        "AGENT_PAPER_REQUEST_INVALID",
        "AGENT_PAPER_OUTSIDE_WINDOW",
        "AGENT_PAPER_RESULT_UNKNOWN",
        "AGENT_PAPER_TRIGGER_FAILED",
        "AGENT_PAPER_IDEMPOTENCY_CONFLICT",
        "CANDIDATE_BATCH_INVALID",
        "CANDIDATE_BATCH_REQUIRED",
        "CODEX_FORMAL_CYCLE_PROFILE_INVALID",
        "CODEX_FORMAL_AUTHORITY_INVALID",
        "FORMAL_BUDGET_TRIGGER_BINDING_INVALID",
        "FORMAL_BUDGET_BINDING_INVALID",
        "PORTFOLIO_SYNTHESIS_PROMPT_INVALID",
        "PRIOR_DAILY_AUTHORITY_MISSING",
        "RESEARCH_SNAPSHOT_MISSING",
        "REVIEWED_SECTOR_MISSING",
        "AGENT_PAPER_CALENDAR_PRIOR_SESSION_MISSING",
    }
)


def annotate_manual_trigger_failure(error: Exception, *, phase: str) -> None:
    """Only fixed diagnostics cross the fail-closed manual wrapper."""
    if phase not in MANUAL_TRIGGER_PHASES:
        return
    try:
        setattr(error, "_nexus_agent_paper_failure_phase", phase)
        kind = (
            "timeout"
            if isinstance(error, TimeoutError)
            else "database"
            if isinstance(error, SQLAlchemyError)
            else "name_error"
            if isinstance(error, NameError)
            else "attribute_error"
            if isinstance(error, AttributeError)
            else "validation"
            if isinstance(error, ValueError)
            else "unexpected_exception"
        )
        setattr(error, "_nexus_agent_paper_failure_kind", kind)
        code = str(error)
        error._nexus_agent_paper_failure_code = (  # type: ignore[attr-defined]
            code if code in MANUAL_TRIGGER_CODES else "MANUAL_RESULT_UNKNOWN"
        )
    except Exception:
        return


async def dispatch_manual_request(
    settings: EngineSettings,
    trigger_settings: "AgentPaperTriggerSettings",
    *,
    request_id: UUID,
    repo_root: Path,
    calendar_authority_id: UUID | None,
    process_environment: Mapping[str, str],
) -> None:
    """Commit the claim before normal trigger; uncertain preparation is never replayed."""
    from nexus.agents.research_maintenance import require_research_open

    require_research_open()
    from nexus.ops.agent_paper_once import (
        AgentPaperTriggerRequest,
        _validate_trigger_dependencies,
        trigger_once,
    )
    from nexus.paper.manual_entry import manual_host_scope

    if manual_host_scope(settings) != manual_host_scope(trigger_settings):
        raise ValueError("MANUAL_CONFIGURATION_UNAVAILABLE")
    factory = session_factory(settings)
    failure: BaseException | None = None
    pure = False
    phase = "preparation_journal"
    execution_committed = False
    try:
        try:
            # Route under the same safe failure and cleanup boundary as the claim.
            async with factory.begin() as session:
                row = await session.get(ManualPaperRequest, request_id)
                is_pure = row is not None and row.contract_version in {
                    2,
                    3,
                    4,
                    5,
                    6,
                    OFF_SESSION_VERSION,
                }
            if is_pure:
                pure = True
                if row is not None and row.contract_version in {4, 5, 6, OFF_SESSION_VERSION}:
                    await dispatch_pure_research_request(
                        settings, request_id=request_id, calendar_authority_id=calendar_authority_id
                    )
                else:
                    await dispatch_pure_research_request(settings, request_id=request_id)
                return
            _validate_trigger_dependencies(trigger_settings)
            async with factory.begin() as session:
                _, claimed = await claim_configured_manual_request(
                    session, settings, request_id=request_id
                )
                execution_id = (
                    (
                        await start_preparation_execution(
                            session, request_id=request_id, revision=settings.release_revision
                        )
                    )
                    if claimed
                    else None
                )
            if not claimed:
                return
            execution_committed = True
            assert settings.agent_paper_account_id is not None
            assert settings.agent_paper_candidate_batch_id is not None
            phase = "preparation_effects"
            assert execution_id is not None
            async with factory.begin() as session:
                await begin_preparation_effects(
                    session, request_id=request_id, execution_id=execution_id
                )
            phase = "trigger_request"
            await trigger_once(
                trigger_settings,
                AgentPaperTriggerRequest(
                    action="trigger",
                    trigger_mode="manual",
                    manual_request_id=request_id,
                    manual_execution_id=execution_id,
                    account_id=settings.agent_paper_account_id,
                    candidate_batch_id=settings.agent_paper_candidate_batch_id,
                    formal_stage_capacity=True,
                    formal_model_config_id=settings.agent_paper_formal_model_config_id,
                    idempotency_key=f"manual-entry:{request_id}",
                ),
                repo_root=repo_root,
                expected_calendar_authority_id=calendar_authority_id,
                process_environment=process_environment,
            )
        except Exception as error:
            if pure:
                # Pure research owns its persisted stage diagnostics and closeout.
                failure = error
                raise
            failure = ValueError("MANUAL_RESULT_UNKNOWN")
            phase = getattr(error, "_nexus_agent_paper_failure_phase", phase)
            annotate_manual_trigger_failure(error, phase=phase)
            code = getattr(error, "_nexus_agent_paper_failure_code", None)
            annotate_manual_trigger_failure(failure, phase=phase)
            if code in MANUAL_TRIGGER_CODES:
                setattr(failure, "_nexus_agent_paper_failure_code", code)
            kind = getattr(error, "_nexus_agent_paper_failure_kind", None)
            if kind in MANUAL_TRIGGER_KINDS:
                setattr(failure, "_nexus_agent_paper_failure_kind", kind)
            # A failed claim transaction does not own any later preparing execution.
            if execution_committed:
                try:
                    async with factory.begin() as session:
                        row = await session.get(ManualPaperRequest, request_id)
                        if row is not None and row.account_id == settings.agent_paper_account_id:
                            view = await read_manual_request(session, row)
                            if view.status == "preparing":
                                await record_manual_request_event(
                                    session, row, status="unknown", code="MANUAL_RESULT_UNKNOWN"
                                )
                except Exception:
                    # A secondary persistence failure cannot replace the primary safe evidence.
                    # A preparing request also remains non-replayable if this transaction fails.
                    pass
            raise failure from None
    except BaseException as error:
        failure = error
        raise
    finally:
        try:
            await factory.kw["bind"].dispose()
        except BaseException:
            if failure is None:
                raise


def bind_manual_queue(
    snapshot: "AgentPaperLoopSnapshot", request: ManualRequestView
) -> "AgentPaperLoopSnapshot":
    if request.research_contract in {
        "research_only_v2",
        "independent_monitor_research_v1",
        "single_sol_research_v1",
    }:
        return replace(
            snapshot,
            manual_pending_request_id=request.request_id,
            manual_pending_status=request.status,
            manual_research_only=True,
            manual_finish_request_id=request.request_id if request.status == "active" else None,
        )
    if request.status == "active":
        if request.cycle_id != snapshot.cycle_id:
            raise ValueError("MANUAL_RESULT_UNKNOWN")
        return snapshot
    if request.status in {"queued", "preparing", "unknown"}:
        return replace(
            snapshot,
            manual_pending_request_id=request.request_id,
            manual_pending_status=request.status,
        )
    return snapshot


async def inspect_manual_queue(
    settings: EngineSettings, *, account_id: UUID, snapshot: "AgentPaperLoopSnapshot"
) -> "AgentPaperLoopSnapshot":
    if not settings.agent_paper_manual_enabled:
        return snapshot
    if settings.agent_paper_account_id != account_id:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    factory = session_factory(settings)
    try:
        async with factory.begin() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            view = await peek_manual_request(session, account_id=account_id, read_only=True)
            if view is not None:
                return bind_manual_queue(snapshot, view)
            from nexus.paper.formal_intraday_intent import due_intent

            return replace(snapshot, formal_intent_id=await due_intent(session, account_id))
    finally:
        await factory.kw["bind"].dispose()


def bind_manual_close(
    snapshot: "AgentPaperLoopSnapshot", request: ManualRequestView
) -> "AgentPaperLoopSnapshot":
    """A projected completion schedules a write; it never creates completion facts."""
    if request.status != "active":
        return snapshot
    if request.cycle_id is None or request.cycle_id != snapshot.cycle_id:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    if snapshot.cycle_status not in {"completed", "failed", "unavailable"}:
        return snapshot
    if (
        snapshot.evaluation_id is not None
        or snapshot.cycle_status == "completed"
        and request.mode != "research_and_paper"
    ):
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    return replace(snapshot, manual_finish_request_id=request.request_id)


async def inspect_manual_close(
    settings: EngineSettings, *, account_id: UUID, snapshot: "AgentPaperLoopSnapshot"
) -> "AgentPaperLoopSnapshot":
    from nexus.paper.manual_request import manual_request_for_cycle

    if (
        settings.agent_paper_account_id is None
        or snapshot.cycle_id is None
        or snapshot.cycle_status not in {"completed", "failed", "unavailable"}
    ):
        return snapshot
    factory = session_factory(settings)
    try:
        async with factory.begin() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            row = await manual_request_for_cycle(session, cycle_id=snapshot.cycle_id)
            if row is None:
                return snapshot
            if row.account_id != account_id or settings.agent_paper_account_id != account_id:
                raise ValueError("MANUAL_RESULT_UNKNOWN")
            return bind_manual_close(snapshot, await read_manual_request(session, row))
    finally:
        await factory.kw["bind"].dispose()


async def peek_manual_request(
    session: AsyncSession, *, account_id: UUID, read_only: bool = False
) -> ManualRequestView | None:
    latest_status = (
        select(ManualPaperRequestEvent.status)
        .where(ManualPaperRequestEvent.request_id == ManualPaperRequest.id)
        .order_by(ManualPaperRequestEvent.sequence.desc())
        .limit(1)
        .scalar_subquery()
    )
    probe_stage("candidates")
    rows = (
        await session.scalars(
            select(ManualPaperRequest).where(
                ManualPaperRequest.account_id == account_id,
                latest_status.is_(None) | latest_status.not_in(("completed", "unavailable")),
            )
        )
    ).all()
    from nexus.paper.independent_unknown_acceptance import independent_unknown_accepted
    from nexus.paper.manual_preparation_close import preparation_closed

    now = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    pending = []
    for row in rows:
        probe_stage("request_events")
        view = await read_manual_request(session, row)
        if view.status == "unknown":
            probe_stage("preparation")
            if await preparation_closed(session, row, now=now):
                continue
            probe_stage("independent_proof")
            if await independent_unknown_accepted(session, row, now=now):
                continue
        pending.append(view)
    from nexus.paper.preparation_unknown_ack import require_acknowledged_native_claims

    probe_stage("native_claims")
    await require_acknowledged_native_claims(
        session,
        account_id=account_id,
        now=now,
        excluding_request_id=pending[0].request_id
        if len(pending) == 1 and pending[0].status == "preparing"
        else None,
        read_only=read_only,
    )
    if len(pending) > 1:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    return None if not pending else pending[0]


PENDING_WORK_PHASES = frozenset(
    {
        "session_open",
        "read_setup",
        "manual_requests",
        "intraday_intents",
        "session_close",
        "engine_dispose",
    }
)
PENDING_WORK_KINDS = MANUAL_TRIGGER_KINDS | frozenset(
    {"connection_refused", "connection_reset", "os_error", "cancelled"}
)
PENDING_WORK_CODES = MANUAL_TRIGGER_CODES | frozenset({"INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"})


def _mark_pending_failure(error: BaseException, phase: str) -> None:
    try:
        existing = getattr(error, "_nexus_pending_work_phase", None)
        if not isinstance(existing, str) or existing not in PENDING_WORK_PHASES:
            setattr(error, "_nexus_pending_work_phase", phase)
            kind = (
                "cancelled"
                if isinstance(error, asyncio.CancelledError)
                else "timeout"
                if isinstance(error, TimeoutError)
                else "database"
                if isinstance(error, SQLAlchemyError)
                else "connection_refused"
                if isinstance(error, ConnectionRefusedError)
                else "connection_reset"
                if isinstance(error, ConnectionResetError)
                else "os_error"
                if isinstance(error, OSError)
                else "name_error"
                if isinstance(error, NameError)
                else "attribute_error"
                if isinstance(error, AttributeError)
                else "validation"
                if isinstance(error, ValueError)
                else "unexpected_exception"
            )
            setattr(error, "_nexus_pending_work_kind", kind)
            # Only a closed vocabulary crosses the public log boundary.
            if isinstance(error, ValueError) and str(error) in PENDING_WORK_CODES:
                setattr(error, "_nexus_pending_work_code", str(error))
            current = trace.get()
            if current is not None:
                setattr(error, "_nexus_pending_read_stage", current.stage)
                if phase == "manual_requests" and current.stage == "independent_proof":
                    setattr(
                        error,
                        "_nexus_pending_independent_proof_step",
                        current.independent_proof_step,
                    )
                    if current.independent_proof_step == "terminal_proof":
                        setattr(
                            error, "_nexus_pending_terminal_proof_step", current.terminal_proof_step
                        )
    except Exception:
        # Diagnostics must never replace the original failure or cancellation.
        return


_DISPOSE_DRAIN_SECONDS = 1.0


async def _dispose_completed_probe(engine: AsyncEngine, current: ProbeTrace) -> None:
    """Join the one close after a successful read-only transaction, even at the deadline."""
    started = monotonic()
    # Dispose replaces the pool. Inspect the original, since a checked-out
    # connection can outlive disposal and must never count as a closed read.
    pool = getattr(engine, "pool", None)
    cleanup = asyncio.create_task(engine.dispose())
    try:
        await asyncio.shield(cleanup)
    except asyncio.CancelledError as error:
        if (
            current.timer is None
            or not current.timer.expired()
            or current.owner is None
            or current.owner.cancelling() != 1
        ):
            cleanup.cancel()
            await asyncio.gather(cleanup, return_exceptions=True)
            raise
        cutoff = monotonic()
        # This grace only drains the existing task. Never reuse the read result.
        async with asyncio.timeout(_DISPOSE_DRAIN_SECONDS) as drain:
            await cleanup
        if drain.expired() or cleanup.cancelling() or monotonic() - cutoff > _DISPOSE_DRAIN_SECONDS:
            raise TimeoutError
        checked_out = getattr(pool, "checkedout", None)
        if not callable(checked_out) or checked_out() != 0 or current.owner.cancelling() != 1:
            raise
        current.interrupted = current.deadline(cutoff, dispose_started=started)
        current.closed_cancel = error
        # bounded_probe still checks the timer, cancellation identity and live readers.
        raise


async def manual_work_pending(settings: EngineSettings, *, account_id: UUID) -> bool:
    """Read-only wakeup signal, never permission to collect or resume unknown work."""
    if not settings.agent_paper_manual_enabled:
        return False
    if account_id != settings.agent_paper_account_id:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    factory = session_factory(settings)
    phase = "session_open"
    current = trace.get()
    cancelled = closed = None
    refused = None
    closed_saturation = False
    session_closed = False
    try:
        async with factory.begin() as session:
            try:
                phase = "read_setup"
                await session.execute(text("SET TRANSACTION READ ONLY"))
                from nexus.paper.formal_intraday_intent import due_intent
                from nexus.paper.research_request import pending_manifest_reads

                with (
                    pending_manifest_reads(session),
                    stage_catalog_scope(session),
                    identity_parse_scope(reuse_cover_parses=True),
                    identity_source_parse_scope(),
                    durable_sec_row_parse_scope(),
                    artifact_read_scope(session),
                    evidence_read_scope(session),
                ):
                    phase = "manual_requests"
                    probe_stage("manual_requests")
                    pending = (
                        await peek_manual_request(session, account_id=account_id, read_only=True)
                        is not None
                    )
                    phase = "intraday_intents"
                    intent = await due_intent(session, account_id)
                    pending = pending or intent is not None
            except (Exception, asyncio.CancelledError) as error:
                if (
                    current is not None
                    and isinstance(error, asyncio.CancelledError)
                    and phase == "manual_requests"
                ):
                    cancelled = error
                    current.interrupted = current.deadline(monotonic())
                elif (
                    current is not None
                    and error is current.refused_baseline_read
                    and phase == "manual_requests"
                ):
                    refused = error
                _mark_pending_failure(error, phase)
                raise
            finally:
                phase = "session_close"
        session_closed = True
        return pending
    except (Exception, asyncio.CancelledError) as error:
        if error is cancelled:
            closed = cancelled
        elif error is refused:
            closed_saturation = True
        _mark_pending_failure(error, phase)
        raise
    finally:
        try:
            if session_closed and current is not None and current.owner is asyncio.current_task():
                await _dispose_completed_probe(factory.kw["bind"], current)
            else:
                await factory.kw["bind"].dispose()
            if current is not None:
                current.closed_cancel = closed
                if closed_saturation:
                    end = monotonic()
                    current.closed_saturation = ReadProbeSaturation(
                        uuid4(),
                        int((end - current.since) * 1000),
                        int((end - current.started) * 1000),
                    )
        except (Exception, asyncio.CancelledError) as error:
            _mark_pending_failure(error, "engine_dispose")
            raise


async def claim_configured_manual_request(
    session: AsyncSession,
    settings: EngineSettings,
    *,
    request_id: UUID,
    calendar_authority_id: UUID | None = None,
) -> tuple[ManualRequestView, bool]:
    """Seal preparation once, or close a queued request that must not roll to tomorrow."""
    account_id = settings.agent_paper_account_id
    if account_id is None:
        raise ValueError("MANUAL_CONFIGURATION_UNAVAILABLE")
    await require_host_admitting(session, account_id)
    row = await session.get(ManualPaperRequest, request_id)
    if row is None or row.account_id != account_id:
        raise ValueError("MANUAL_NOT_FOUND")
    view = await read_manual_request(session, row)
    if view.status != "queued":
        return view, False
    now = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    available = (
        settings.agent_paper_cycle_enabled
        and settings.agent_paper_manual_enabled
        and not settings.formal_budget_protection_enabled
        and row.candidate_batch_id == settings.agent_paper_candidate_batch_id
        and row.model_config_id == settings.agent_paper_formal_model_config_id
        and (
            row.contract_version in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}
            or row.requested_at.date() == now.date()
        )
    )
    if available and row.contract_version in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}:
        from nexus.paper.research_request import require_research_profile

        try:
            if row.contract_version in {4, 5, 6, OFF_SESSION_VERSION}:
                from nexus.paper.single_sol_owner import binding_for
                from nexus.paper.single_sol_research import recheck_single_sol

                if calendar_authority_id != binding_for(row).calendar_id:
                    raise ValueError("SINGLE_SOL_HOST_CALENDAR_MISMATCH")
                await recheck_single_sol(session, settings, row)
            await require_research_profile(session, row=row, settings=settings)
        except ValueError:
            available = False
    if available and row.contract_version not in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}:
        try:
            calendar = await select_agent_paper_service_calendar_authority(session, now=now)
        except ValueError:
            available = False
        else:
            available = (
                calendar.local_date == calendar.session
                and calendar.market_open_at <= now < calendar.market_close_at
            )
    if available and row.mode == "research_and_paper":
        from nexus.paper.formal_intraday_intent import intent_claim_available

        available = await intent_claim_available(session, settings, request_id=row.id, now=now)
    if not available:
        return await record_manual_request_event(
            session, row, status="unavailable", code="MANUAL_INPUTS_UNAVAILABLE"
        ), False
    try:
        return await claim_manual_request(session, request_id=request_id)
    except ValueError as error:
        from nexus.paper.independent_history_scope import SAFE_CODES
        from nexus.paper.research_failure import record_research_failure

        if row.contract_version != 3 or str(error) not in SAFE_CODES:
            raise
        await record_research_failure(session, request_id=row.id, error=error, preparation=True)
        return await record_manual_request_event(
            session, row, status="unavailable", code="MANUAL_INPUTS_UNAVAILABLE"
        ), False


async def finish_configured_manual_request(
    session: AsyncSession,
    settings: EngineSettings,
    *,
    request_id: UUID,
    cancel_unused: bool = False,
) -> ManualRequestView:
    """Explicit persisted close via native execution facts, never a read-side action."""
    from nexus.paper.agent_cycle import finish_manual_paper_cycle

    account_id = settings.agent_paper_account_id
    if account_id is None:
        raise ValueError("MANUAL_CONFIGURATION_UNAVAILABLE")
    await lock_portfolio_account(session, account_id)
    row = await session.get(ManualPaperRequest, request_id)
    if row is None or row.account_id != account_id:
        raise ValueError("MANUAL_NOT_FOUND")
    if row.contract_version in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}:
        from nexus.paper.research_request import finish_research_request

        return await finish_research_request(session, row=row, cancel_unused=cancel_unused)
    view = await read_manual_request(session, row)
    if view.status in {"completed", "unavailable"}:
        return view
    if view.status != "active" or view.cycle_id is None:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    from nexus.paper.manual_request import close_failed_manual_request
    from nexus.persistence.models.paper import AgentPaperCycleEventRecord

    native_status = await session.scalar(
        select(AgentPaperCycleEventRecord.to_status)
        .where(AgentPaperCycleEventRecord.cycle_id == view.cycle_id)
        .order_by(AgentPaperCycleEventRecord.sequence.desc())
        .limit(1)
    )
    if native_status in {"failed", "unavailable"}:
        return await close_failed_manual_request(
            session, request_id=request_id, cancel_unused=cancel_unused
        )
    if view.mode != "research_and_paper":
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    now = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("MANUAL_RESULT_UNKNOWN")
    await finish_manual_paper_cycle(session, cycle_id=view.cycle_id, now=now)
    return await read_manual_request(session, row)


async def dispatch_pure_research_request(
    settings: EngineSettings, *, request_id: UUID, calendar_authority_id: UUID | None = None
) -> bool:
    from nexus.agents.research_maintenance import require_research_open

    require_research_open()
    from nexus.agents.preparation_reuse import research_preparation_scope

    with research_preparation_scope():
        if calendar_authority_id is not None:
            return await _dispatch_pure_research_request(
                settings, request_id=request_id, calendar_authority_id=calendar_authority_id
            )
        return await _dispatch_pure_research_request(settings, request_id=request_id)


async def _dispatch_pure_research_request(
    settings: EngineSettings, *, request_id: UUID, calendar_authority_id: UUID | None = None
) -> bool:
    """Execute a new claimed manifest once. Restart only closes; it never replays."""
    from nexus.ops.agent_paper_once import run_cycle_job_once
    from nexus.paper.research_request import finish_research_request, prepare_research_request

    factory = session_factory(settings)
    primary: BaseException | None = None
    failure_recorded = False
    close_error: BaseException | None = None
    try:
        async with factory.begin() as session:
            row = await session.get(ManualPaperRequest, request_id)
            if row is None or row.contract_version not in {2, 3, 4, 5, 6, OFF_SESSION_VERSION}:
                return False
            if row.contract_version in {4, 5, 6, OFF_SESSION_VERSION}:
                view, claimed = await claim_configured_manual_request(
                    session,
                    settings,
                    request_id=request_id,
                    calendar_authority_id=calendar_authority_id,
                )
            else:
                view, claimed = await claim_configured_manual_request(
                    session, settings, request_id=request_id
                )
        if not claimed:
            if view.status in {"active", "preparing"}:
                async with factory.begin() as session:
                    row = await session.get(ManualPaperRequest, request_id)
                    assert row is not None
                    await finish_research_request(session, row=row, cancel_unused=True)
            return True
        preparation_complete = False
        try:
            async with factory.begin() as session:
                view = await prepare_research_request(session, settings, request_id=request_id)
                preparation_complete = True
        except Exception as error:
            if row.contract_version == OFF_SESSION_VERSION and preparation_complete:
                # The final transaction exit may have lost a successful commit
                # acknowledgement. Leave the original identity for readback.
                raise
            # This transaction has no external calls, so its rollback proves no model started.
            # A secondary receipt write must not replace the preparation failure.
            primary = error
            from nexus.paper.research_failure import record_research_failure

            try:
                async with factory.begin() as session:
                    await record_research_failure(
                        session, request_id=request_id, error=error, preparation=True
                    )
            except BaseException as audit_error:
                error.add_note("RESEARCH_FAILURE_AUDIT_UNCONFIRMED")
                close_error = audit_error
            try:
                async with factory.begin() as session:
                    row = await session.get(ManualPaperRequest, request_id)
                    assert row is not None
                    await record_manual_request_event(
                        session, row, status="unavailable", code="MANUAL_INPUTS_UNAVAILABLE"
                    )
            except BaseException as receipt_error:
                raise error from receipt_error
            if close_error is not None:
                raise error from close_error
            raise
        assert view.research is not None
        try:
            from nexus.agents.research_dispatch import uses_two_flight

            parallel = uses_two_flight(row.research_profile)
            if parallel:
                await _dispatch_two_flight_members(settings, view=view)
            for member in () if parallel else view.research.members:
                worked = await run_cycle_job_once(
                    settings, job_id=member.job_id, formal_stage_capacity=True
                )
                if not worked:
                    break
                async with factory.begin() as session:
                    row = await session.get(ManualPaperRequest, request_id)
                    assert row is not None
                    current = await read_manual_request(session, row)
                    assert current.research is not None
                    result = next(m for m in current.research.members if m.run_id == member.run_id)
                    if result.status != "completed" or not result.usage_known:
                        break
        except BaseException as error:
            primary = error
            from nexus.paper.research_failure import record_research_failure

            try:
                async with factory.begin() as session:
                    await record_research_failure(session, request_id=request_id, error=error)
                failure_recorded = True
            except BaseException as persistence_error:
                error.add_note("RESEARCH_FAILURE_AUDIT_UNCONFIRMED")
                close_error = persistence_error
        finally:
            # Safe local cancellations commit independently of a still-live worker's close.
            try:
                async with factory.begin() as session:
                    from nexus.paper.manual_cancel import cancel_unused_manual_research
                    from nexus.paper.research_request import database_now

                    row = await session.get(ManualPaperRequest, request_id)
                    assert row is not None
                    await lock_portfolio_account(session, row.account_id)
                    await cancel_unused_manual_research(
                        session,
                        cycle=None,
                        events=(),
                        now=await database_now(session),
                        research_request=row,
                    )
                async with factory.begin() as session:
                    row = await session.get(ManualPaperRequest, request_id)
                    assert row is not None
                    await finish_research_request(session, row=row)
            except BaseException as error:
                close_error = error
                from nexus.paper.research_failure import record_research_failure

                try:
                    async with factory.begin() as session:
                        await record_research_failure(
                            session, request_id=request_id, error=error, cleanup=True
                        )
                except BaseException:
                    error.add_note("RESEARCH_FAILURE_AUDIT_UNCONFIRMED")
                if primary is None:
                    raise
        if primary is not None:
            from nexus.paper.research_failure import (
                PRECLAIM_CODES,
                CapacityPreclaimRejected,
                require_unused_request_closed,
            )

            if close_error is not None:
                raise primary from close_error
            if (
                not failure_recorded
                or not isinstance(primary, CapacityPreclaimRejected)
                or primary.code not in PRECLAIM_CODES
            ):
                raise primary
            try:
                async with factory.begin() as session:
                    await require_unused_request_closed(session, request_id=request_id)
            except BaseException as error:
                raise primary from error
            # A proved unused refusal is a finished request, not an unknown host failure.
            primary = None
        return True
    except BaseException as error:
        primary = error
        raise
    finally:
        try:
            await factory.kw["bind"].dispose()
        except BaseException:
            if primary is None:
                raise


async def _dispatch_two_flight_members(
    settings: EngineSettings, *, view: ManualRequestView
) -> None:
    import asyncio
    import sys

    from nexus.agents.research_dispatch import (
        ResearchDispatch,
        dispatch_failure_boundary,
        dispatch_member,
    )
    from nexus.ops.agent_paper_once import run_cycle_job_once
    from nexus.paper.manual_request import ResearchMemberView

    assert view.research is not None
    state = ResearchDispatch(view.request_id, view.research)
    factory = session_factory(settings)
    pending: set[asyncio.Task[None]] = set()
    primary: BaseException | None = None
    completed_normally = False

    async def execute(member: ResearchMemberView) -> None:
        ready = state.active[member.run_id]
        with dispatch_member(state, member.run_id):
            try:
                worked = await run_cycle_job_once(
                    settings, job_id=member.job_id, formal_stage_capacity=True
                )
                async with (
                    factory() as session,
                    dispatch_failure_boundary(session),
                    session.begin(),
                    dispatch_failure_boundary(),
                ):
                    row = await session.get(ManualPaperRequest, view.request_id)
                    assert row is not None
                    result = await read_manual_request(session, row)
                    assert result.research is not None
                    completed = next(
                        m for m in result.research.members if m.run_id == member.run_id
                    )
                    if not worked or completed.status != "completed" or not completed.usage_known:
                        state.stop(member.run_id)
                    state.trace("terminal_readback", member.run_id)
            except BaseException as error:
                state.stop(member.run_id, error)
                raise
            finally:
                ready.set()
                state.active.pop(member.run_id)
                state.trace("slot_released", member.run_id)

    try:
        remaining = iter(view.research.members)
        exhausted = False
        while pending or not exhausted:
            while len(pending) < 2 and not exhausted and not state.stopped:
                member = next(remaining, None)
                if member is None:
                    exhausted = True
                    break
                state.start(member.run_id)
                ready = state.active[member.run_id]
                pending.add(asyncio.create_task(execute(member)))
                # Publish the native claim before another preclaim can inspect it.
                # This wait is bounded by the original preclaim/handler lifecycle.
                await ready.wait()
            if not pending:
                break
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                try:
                    task.result()
                except BaseException as error:
                    state.stopped = True
                    if primary is None:
                        primary = error
        if primary is not None:
            raise state.first_error or primary
        completed_normally = True
    except BaseException:
        state.stopped = True
        # Only caller cancellation/exit reaches here with live siblings.
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        raise
    finally:
        # A successful direct await may inherit the caller's handled exception.
        # Only an abnormal exit here owns a propagating error, including cancel.
        propagating = None if completed_normally else sys.exc_info()[1]
        try:
            await factory.kw["bind"].dispose()
        except BaseException:
            if propagating is None:
                raise
            propagating.add_note("RESEARCH_DISPATCH_CLEANUP_UNCONFIRMED")


async def run_pure_research_once(
    settings: EngineSettings,
    *,
    idempotency_key: str,
    mode: Literal["research_only", "research_and_monitor"] = "research_only",
) -> ManualRequestView:
    """Normal bounded foreground entry; same admission/host lock, no calendar or scheduler."""
    from nexus.agents.research_maintenance import require_research_open

    require_research_open()
    import asyncio
    from datetime import UTC

    from nexus.domain.ids import new_uuid7
    from nexus.ops.agent_paper_loop import (
        acquire_agent_paper_lock,
        agent_paper_host_identity,
        heartbeat_agent_paper_loop,
    )
    from nexus.paper.manual_entry import (
        read_configured_manual_request,
        start_configured_manual_request,
    )
    from nexus.paper.manual_host_exit import host_drain_scope, record_host_exit

    factory = session_factory(settings)
    primary: BaseException | None = None
    try:
        with acquire_agent_paper_lock(), host_drain_scope() as drain:
            worker_id = f"agent-paper-loop-{new_uuid7()}"
            started = datetime.now(UTC)

            async def heartbeat() -> None:
                await heartbeat_agent_paper_loop(
                    settings,
                    worker_id=worker_id,
                    started_at=started,
                    seen_at=datetime.now(UTC),
                    account_id=settings.agent_paper_account_id,
                )

            await heartbeat()

            async def keepalive() -> None:
                while True:
                    await asyncio.sleep(15)
                    await heartbeat()

            task = asyncio.create_task(keepalive())
            try:
                async with factory.begin() as session:
                    view = await start_configured_manual_request(
                        session, settings, mode=mode, idempotency_key=idempotency_key
                    )
                await dispatch_pure_research_request(settings, request_id=view.request_id)
                async with factory.begin() as session:
                    return await read_configured_manual_request(
                        session, settings, request_id=view.request_id
                    )
            except BaseException as error:
                primary = error
                raise
            finally:
                try:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                    if not drain.confirmed:
                        raise ValueError("MANUAL_HOST_EXIT_UNCONFIRMED")
                    identity, version = agent_paper_host_identity(
                        settings, worker_id=worker_id, account_id=settings.agent_paper_account_id
                    )
                    async with factory.begin() as session:
                        await record_host_exit(
                            session, worker_id=identity, started_at=started, process_version=version
                        )
                except BaseException as exit_error:
                    if primary is None:
                        if isinstance(exit_error, asyncio.CancelledError):
                            exit_error.add_note("MANUAL_HOST_EXIT_UNCONFIRMED")
                            raise
                        raise ValueError("MANUAL_HOST_EXIT_UNCONFIRMED") from None
                    primary.add_note("MANUAL_HOST_EXIT_UNCONFIRMED")
    except BaseException as error:
        primary = error
        raise
    finally:
        try:
            await factory.kw["bind"].dispose()
        except BaseException:
            if primary is None:
                raise
