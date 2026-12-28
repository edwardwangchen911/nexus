"""Fence dispatch until the original settled failure's leases expire."""

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.audit.service import append_audit_event
from nexus.paper.host_probe_state import (
    _SEND_SCOPE,
    INVALID,
    RESEARCH_SCHEMA,
    ROUTE,
    SETTLED_SYNTHESIS_REASON,
    SETTLED_SYNTHESIS_RELEASED_STAGE,
    SETTLED_SYNTHESIS_SCHEMA,
    ResearchOnlyState,
    SettledSynthesisResearchHold,
    _actor,
    _store_state,
    _verified_host,
    latest_probe_state,
    verify_research_only_binding,
)
from nexus.paper.synthesis_usage_acceptance import (
    SettledSynthesisOutputFailure,
    _require_canonical_audit_event,
    inspect_settled_synthesis_output_failure,
    require_synthesis_execution_quiescent,
)
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord

_WAIT = "paper.host.settled_synthesis_lease_wait"
_RELEASE = "paper.host.settled_synthesis_lease_release"
_IDENTITY = {
    "worker",
    "started",
    "version",
    "operation_id",
    "clean_stop",
    "source_hold",
    "sealed_history",
}


async def require_settled_synthesis_wait(
    session: AsyncSession, account_id: UUID, state: SettledSynthesisResearchHold
) -> AuditEvent:
    event = (
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.actor_id == _actor(account_id),
                AuditEvent.action == _WAIT,
                AuditEvent.payload["state"]["operation_id"].astext == state.operation_id,
                AuditEvent.payload["state"]["cycle_id"].astext == state.cycle_id,
            )
            .limit(2)
        )
    ).one_or_none()
    if (
        event is None
        or event.schema_version != SETTLED_SYNTHESIS_SCHEMA
        or event.occurred_at != datetime.fromisoformat(state.recorded_at)
        or event.payload != {"state": state.model_dump(mode="json")}
    ):
        raise ValueError(INVALID)
    await _require_canonical_audit_event(session, event)
    return event


async def require_settled_synthesis_release(
    session: AsyncSession, state: ResearchOnlyState
) -> None:
    from nexus.paper.host_probe_state import ASTRA_SCHEMA, AstraIntakeHold

    schema = ASTRA_SCHEMA if isinstance(state, AstraIntakeHold) else RESEARCH_SCHEMA
    record = (
        await session.scalars(
            select(IdempotencyRecord)
            .where(
                IdempotencyRecord.route == ROUTE,
                IdempotencyRecord.idempotency_key == state.worker,
                IdempotencyRecord.schema_version == schema,
                IdempotencyRecord.response_payload == state.model_dump(mode="json"),
            )
            .limit(2)
        )
    ).one_or_none()
    if record is None or not record.actor_id.startswith("host-read-probe:"):
        raise ValueError(INVALID)
    if isinstance(state, AstraIntakeHold):
        state = state.prior
    account_id = UUID(record.actor_id.removeprefix("host-read-probe:"))
    event = (
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.actor_id == _actor(account_id),
                AuditEvent.action == _RELEASE,
                AuditEvent.payload["state"]["operation_id"].astext == state.operation_id,
                AuditEvent.payload["state"]["total"].as_integer() == state.total,
            )
            .limit(2)
        )
    ).one_or_none()
    if (
        event is None
        or event.schema_version != SETTLED_SYNTHESIS_SCHEMA
        or event.occurred_at != datetime.fromisoformat(state.recorded_at)
        or set(event.payload) != {"state", "waiting_hash"}
        or event.payload["state"] != state.model_dump(mode="json")
    ):
        raise ValueError(INVALID)
    waiting_event = (
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.actor_id == event.actor_id,
                AuditEvent.action == _WAIT,
                AuditEvent.event_hash == event.payload["waiting_hash"],
            )
            .limit(2)
        )
    ).one_or_none()
    if waiting_event is None:
        raise ValueError(INVALID)
    waiting = SettledSynthesisResearchHold.model_validate(waiting_event.payload.get("state"))
    if (
        waiting.total + 1 != state.total
        or waiting.model_dump(include=_IDENTITY) != state.model_dump(include=_IDENTITY)
        or datetime.fromisoformat(waiting.lease_expires_at) > event.occurred_at
        or waiting_event.event_seq >= event.event_seq
    ):
        raise ValueError(INVALID)
    await require_settled_synthesis_wait(session, account_id, waiting)
    await _require_canonical_audit_event(session, event)


async def _lock_settled_transition(session: AsyncSession, account_id: UUID) -> None:
    await lock_portfolio_account(session, account_id)
    # Share both locks with the normal final-send and audit writers. The
    # receipt set is read only after the second lock has been acquired.
    for scope, seed in ((_SEND_SCOPE + str(account_id), 0), ("nexus:audit-chain", 2020)):
        held = await session.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended(:scope, :seed))"),
            {"scope": scope, "seed": seed},
        )
        if held is not True:
            raise ValueError(INVALID)


async def _verified_at(session: AsyncSession, state: ResearchOnlyState) -> datetime:
    return await _verified_host(
        session,
        worker=state.worker,
        started=datetime.fromisoformat(state.started),
        version=state.version,
    )


async def _confirm(
    factory: async_sessionmaker[AsyncSession], account_id: UUID, expected: ResearchOnlyState
) -> None:
    async with factory.begin() as session:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY"))
        if await latest_probe_state(session, account_id) != expected:
            raise ValueError(INVALID)
        await verify_research_only_binding(session, expected)
        if isinstance(expected, SettledSynthesisResearchHold):
            await require_settled_synthesis_wait(session, account_id, expected)


async def publish_settled_synthesis_wait(
    factory: async_sessionmaker[AsyncSession],
    *,
    account_id: UUID,
    operation_id: UUID,
    worker: str,
    proof: SettledSynthesisOutputFailure,
) -> SettledSynthesisResearchHold | None:
    expected = None
    try:
        async with asyncio.timeout(5), factory.begin() as session:
            await _lock_settled_transition(session, account_id)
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
            current = await inspect_settled_synthesis_output_failure(
                session,
                account_id=account_id,
                cycle_id=proof.cycle_id,
                now=await _verified_at(session, old),
                stabilize=True,
            )
            if (
                current.fact_hash != proof.fact_hash
                or current.lease_expires_at != proof.lease_expires_at
            ):
                raise ValueError(INVALID)
            recorded = await _verified_at(session, old)
            if recorded >= proof.lease_expires_at:
                await require_synthesis_execution_quiescent(session, now=recorded)
                return None
            expected = SettledSynthesisResearchHold.model_validate(
                {
                    **old.model_dump(),
                    "consecutive": 1,
                    "total": old.total + 1,
                    "stage": "settled_synthesis_lease",
                    "stage_ms": 0,
                    "elapsed_ms": 0,
                    "reason": SETTLED_SYNTHESIS_REASON,
                    "recorded_at": recorded.astimezone(UTC).isoformat(),
                    "cycle_id": str(proof.cycle_id),
                    "lease_expires_at": proof.lease_expires_at.astimezone(UTC).isoformat(),
                    "proof_hash": proof.fact_hash,
                }
            )
            await _store_state(
                session, account_id, expected, SETTLED_SYNTHESIS_SCHEMA, same=True, expected=old
            )
            await append_audit_event(
                session,
                actor_id=_actor(account_id),
                action=_WAIT,
                schema_version=SETTLED_SYNTHESIS_SCHEMA,
                occurred_at=recorded,
                payload={"state": expected.model_dump(mode="json")},
            )
    except (SQLAlchemyError, OSError, TimeoutError, RuntimeError, ValueError):
        if expected is None:
            raise
    await _confirm(factory, account_id, expected)
    return expected


async def release_settled_synthesis_wait(
    factory: async_sessionmaker[AsyncSession],
    *,
    account_id: UUID,
    waiting: SettledSynthesisResearchHold,
    repo_root: Path,
) -> bool:
    from nexus.ops.monitor_probe_idle import require_monitor_probe_idle

    expected = None
    try:
        async with asyncio.timeout(5), factory.begin() as session:
            await _lock_settled_transition(session, account_id)
            if await latest_probe_state(session, account_id) != waiting:
                raise ValueError(INVALID)
            await verify_research_only_binding(session, waiting)
            audit = await require_settled_synthesis_wait(session, account_id, waiting)
            now = await _verified_at(session, waiting)
            expiry = datetime.fromisoformat(waiting.lease_expires_at)
            if now < expiry:
                return False
            proof = await inspect_settled_synthesis_output_failure(
                session,
                account_id=account_id,
                cycle_id=UUID(waiting.cycle_id),
                now=now,
                stabilize=True,
            )
            if (
                proof.fact_hash != waiting.proof_hash
                or proof.lease_expires_at != expiry
                or proof.still_leased
            ):
                raise ValueError(INVALID)
            await require_synthesis_execution_quiescent(session, now=now)
            await require_monitor_probe_idle(
                session,
                account_id,
                continuation_repo_root=repo_root,
                accept_historical_capture_close=True,
            )
            recorded = await _verified_at(session, waiting)
            expected = ResearchOnlyState.model_validate(
                {
                    **waiting.model_dump(include=set(ResearchOnlyState.model_fields)),
                    "consecutive": 0,
                    "total": waiting.total + 1,
                    "stage": SETTLED_SYNTHESIS_RELEASED_STAGE,
                    "recorded_at": recorded.astimezone(UTC).isoformat(),
                }
            )
            await _store_state(
                session, account_id, expected, RESEARCH_SCHEMA, same=True, expected=waiting
            )
            await append_audit_event(
                session,
                actor_id=_actor(account_id),
                action=_RELEASE,
                schema_version=SETTLED_SYNTHESIS_SCHEMA,
                occurred_at=recorded,
                payload={
                    "state": expected.model_dump(mode="json"),
                    "waiting_hash": audit.event_hash,
                },
            )
    except (SQLAlchemyError, OSError, TimeoutError, RuntimeError, ValueError):
        if expected is None:
            raise
    await _confirm(factory, account_id, expected)
    return True
