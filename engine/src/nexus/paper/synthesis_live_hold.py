"""Persist a same-host dispatch hold before granting any SEC-only work."""

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Final
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.audit.service import append_audit_event
from nexus.paper.host_probe_state import (
    INVALID,
    SYNTHESIS_TIMEOUT_SCHEMA,
    ResearchOnlyState,
    SynthesisTimeoutResearchHold,
    _actor,
    _store_state,
    _verified_host,
    latest_probe_state,
    verify_research_only_binding,
)
from nexus.paper.synthesis_usage_acceptance import (
    LiveSynthesisTimeout,
    _require_canonical_audit_event,
    confirm_live_synthesis_timeout,
    inspect_live_synthesis_timeout,
    require_synthesis_execution_quiescent,
)
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.runtime import AuditEvent

HOLD_ACTION: Final = "paper.host.synthesis_timeout_hold"
READY_ACTION: Final = "paper.host.synthesis_timeout_sec_ready"
_WRITE_SECONDS = 5


def _time(value: datetime) -> str:
    return value.astimezone(UTC).isoformat()


def _proof(state: SynthesisTimeoutResearchHold) -> LiveSynthesisTimeout:
    return LiveSynthesisTimeout(
        UUID(state.cycle_id),
        UUID(state.run_id),
        UUID(state.job_id),
        datetime.fromisoformat(state.transport_finished_at),
        datetime.fromisoformat(state.lease_expires_at),
        state.proof_hash,
    )


async def require_synthesis_hold_audit(
    session: AsyncSession, account_id: UUID, expected: SynthesisTimeoutResearchHold
) -> None:
    events = tuple(
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.actor_id == _actor(account_id),
                AuditEvent.action.in_((HOLD_ACTION, READY_ACTION)),
                AuditEvent.payload["state"]["operation_id"].astext == expected.operation_id,
            )
            .order_by(AuditEvent.event_seq)
            .limit(3)
            .execution_options(populate_existing=True)
        )
    )
    actions = (HOLD_ACTION,) if expected.phase == "waiting" else (HOLD_ACTION, READY_ACTION)
    if tuple(event.action for event in events) != actions:
        raise ValueError(INVALID)
    for event in events:
        state = SynthesisTimeoutResearchHold.model_validate(event.payload.get("state"))
        if (
            set(event.payload) != {"state"}
            or event.schema_version != SYNTHESIS_TIMEOUT_SCHEMA
            or event.occurred_at != datetime.fromisoformat(state.recorded_at)
        ):
            raise ValueError(INVALID)
        await _require_canonical_audit_event(session, event)
    if events[-1].payload != {"state": expected.model_dump(mode="json")}:
        raise ValueError(INVALID)
    if expected.phase == "sec_ready":
        paused = SynthesisTimeoutResearchHold.model_validate(events[0].payload["state"])
        if (
            paused.phase != "waiting"
            or paused.total + 1 != expected.total
            or paused.recorded_at >= expected.recorded_at
            or paused.model_dump(exclude={"phase", "total", "recorded_at"})
            != expected.model_dump(exclude={"phase", "total", "recorded_at"})
        ):
            raise ValueError(INVALID)


async def _verified_at(session: AsyncSession, state: ResearchOnlyState) -> datetime:
    return await _verified_host(
        session,
        worker=state.worker,
        started=datetime.fromisoformat(state.started),
        version=state.version,
    )


async def _publish(
    session: AsyncSession,
    account_id: UUID,
    previous: ResearchOnlyState,
    expected: SynthesisTimeoutResearchHold,
    *,
    action: str,
) -> None:
    await _store_state(
        session, account_id, expected, SYNTHESIS_TIMEOUT_SCHEMA, same=True, expected=previous
    )
    await _verified_at(session, expected)
    await append_audit_event(
        session,
        actor_id=_actor(account_id),
        action=action,
        schema_version=SYNTHESIS_TIMEOUT_SCHEMA,
        occurred_at=datetime.fromisoformat(expected.recorded_at),
        payload={"state": expected.model_dump(mode="json")},
    )


async def _confirm(
    factory: async_sessionmaker[AsyncSession],
    account_id: UUID,
    expected: SynthesisTimeoutResearchHold,
) -> SynthesisTimeoutResearchHold:
    async with factory.begin() as reader:
        await reader.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY"))
        if await latest_probe_state(reader, account_id) != expected:
            raise ValueError(INVALID)
        await verify_research_only_binding(reader, expected)
        await require_synthesis_hold_audit(reader, account_id, expected)
        if expected.phase == "sec_ready":
            from nexus.paper.sec_capture_close import read_approved_capture_close

            await read_approved_capture_close(reader, account_id, writing=False)
    return expected


async def publish_synthesis_timeout_hold(
    factory: async_sessionmaker[AsyncSession],
    *,
    account_id: UUID,
    cycle_id: UUID,
    operation_id: UUID,
    worker: str,
) -> SynthesisTimeoutResearchHold:
    expected = None
    try:
        async with asyncio.timeout(_WRITE_SECONDS), factory.begin() as session:
            await lock_portfolio_account(session, account_id)
            old = await latest_probe_state(session, account_id)
            if (
                type(old) is not ResearchOnlyState
                or old.consecutive
                or old.pause_outcome is not None
                or old.operation_id != str(operation_id)
                or old.worker != worker
            ):
                raise ValueError(INVALID)
            await verify_research_only_binding(session, old)
            proof = await inspect_live_synthesis_timeout(
                session,
                account_id=account_id,
                cycle_id=cycle_id,
                source_started=datetime.fromisoformat(old.started),
                now=await _verified_at(session, old),
            )
            recorded_at = await _verified_at(session, old)
            expected = SynthesisTimeoutResearchHold.model_validate(
                {
                    **old.model_dump(),
                    "phase": "waiting",
                    "reason": "PORTFOLIO_SYNTHESIS_CLOSED_TIMEOUT",
                    "stage": "synthesis_timeout",
                    "stage_ms": 0,
                    "elapsed_ms": 0,
                    "consecutive": 1,
                    "total": old.total + 1,
                    "recorded_at": _time(recorded_at),
                    "cycle_id": str(proof.cycle_id),
                    "run_id": str(proof.run_id),
                    "job_id": str(proof.job_id),
                    "transport_finished_at": _time(proof.finished_at),
                    "lease_expires_at": _time(proof.lease_expires_at),
                    "proof_hash": proof.fact_hash,
                }
            )
            await _publish(session, account_id, old, expected, action=HOLD_ACTION)
    except (SQLAlchemyError, OSError, TimeoutError, RuntimeError, ValueError):
        if expected is None:
            raise
    return await _confirm(factory, account_id, expected)


async def publish_synthesis_sec_ready(
    factory: async_sessionmaker[AsyncSession],
    *,
    account_id: UUID,
    waiting: SynthesisTimeoutResearchHold,
    repo_root: Path,
) -> SynthesisTimeoutResearchHold | None:
    from nexus.ops.monitor_probe_idle import require_monitor_probe_idle

    if waiting.phase != "waiting":
        raise ValueError(INVALID)
    expected = None
    try:
        async with asyncio.timeout(_WRITE_SECONDS), factory.begin() as session:
            await lock_portfolio_account(session, account_id)
            if await latest_probe_state(session, account_id) != waiting:
                raise ValueError(INVALID)
            await verify_research_only_binding(session, waiting)
            await require_synthesis_hold_audit(session, account_id, waiting)
            now = await _verified_at(session, waiting)
            proof = _proof(waiting)
            if now < proof.lease_expires_at:
                return None
            await confirm_live_synthesis_timeout(
                session,
                account_id=account_id,
                cycle_id=proof.cycle_id,
                source_started=datetime.fromisoformat(waiting.started),
                expected=proof,
                now=now,
            )
            await require_synthesis_execution_quiescent(session, now=now)
            await require_monitor_probe_idle(
                session,
                account_id,
                continuation_repo_root=repo_root,
                accept_historical_capture_close=True,
            )
            recorded_at = await _verified_at(session, waiting)
            expected = SynthesisTimeoutResearchHold.model_validate(
                {
                    **waiting.model_dump(),
                    "phase": "sec_ready",
                    "total": waiting.total + 1,
                    "recorded_at": _time(recorded_at),
                }
            )
            await _publish(session, account_id, waiting, expected, action=READY_ACTION)
    except (SQLAlchemyError, OSError, TimeoutError, RuntimeError, ValueError):
        if expected is None:
            await _confirm(factory, account_id, waiting)
            return None
    try:
        return await _confirm(factory, account_id, expected)
    except (SQLAlchemyError, OSError, TimeoutError, RuntimeError, ValueError):
        # A rolled-back readiness write can leave the independently confirmed
        # deny state in force. If neither state can be proved, surface the error.
        await _confirm(factory, account_id, waiting)
        return None
