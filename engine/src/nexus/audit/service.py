"""Transactional writer for the single global NEXUS audit chain."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.canonical import (
    AuditChainInput,
    audit_event_hash,
    canonical_audit_event,
)
from nexus.domain.ids import new_uuid7
from nexus.persistence.models.runtime import AuditEvent

_ZERO_HASH = "0" * 64
_CHAIN_VERSION = "audit_jcs_sha256_v1"


# Match every audit key used in sdk_execution_loss.evidence and sdk_crossday._events.
_SDK_PROOF_KEYS = {
    "research.formal.expired_sdk_execution": ("account", "cycle"),
    "research.formal.sdk_new_slots_only": ("account",),
    "research.stage_failure": ("run_id", "job_id"),
    "research.routine_budget.sdk_subscription": ("scope_id",),
}


async def fence_sdk_proof(
    session: AsyncSession, *, keys: set[tuple[str, str]], reading: bool
) -> None:
    """Serialize only conflicting events, never retain the global chain lock during inference."""
    if not keys:
        return
    lock = "pg_try_advisory_xact_lock_shared" if reading else "pg_try_advisory_xact_lock"
    if (
        await session.scalar(
            text(f"""
          SELECT bool_and({lock}(hashtextextended(item, 0)))
          FROM unnest(CAST(:keys AS text[])) AS items(item)
        """),
            {"keys": [f"nexus:sdk-proof:{field}:{value}" for field, value in sorted(keys)]},
        )
        is not True
    ):
        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")


async def append_audit_event(
    session: AsyncSession,
    *,
    actor_id: str,
    action: str,
    schema_version: str,
    payload: dict[str, object],
    occurred_at: datetime,
) -> AuditEvent:
    """Append and flush one event while holding the global transaction lock."""
    if fields := _SDK_PROOF_KEYS.get(action):
        await fence_sdk_proof(
            session,
            keys={(k, str(payload[k])) for k in fields if payload.get(k) is not None},
            reading=False,
        )
    if action == "research.stage_failure":
        from nexus.monitoring.original_occupancy import fence_failure_append

        await fence_failure_append(session, payload.get("run_id"))
    if action == "research.monitor.disclosure_refresh_result":
        from nexus.paper.sec_capture_quiescence import require_capture_can_finish

        await require_capture_can_finish(session, str(payload["operation_id"]))
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended('nexus:audit-chain', 2020))")
    )
    previous = await session.scalar(
        select(AuditEvent).order_by(AuditEvent.event_seq.desc()).limit(1)
    )
    event_seq = 1 if previous is None else previous.event_seq + 1
    previous_hash = _ZERO_HASH if previous is None else previous.event_hash
    chain_input = AuditChainInput(
        event_seq=event_seq,
        occurred_at=occurred_at,
        actor_id=actor_id,
        action=action,
        schema_version=schema_version,
        payload=payload,
    )
    canonical_event = canonical_audit_event(chain_input)
    event = AuditEvent(
        id=new_uuid7(),
        actor_id=actor_id,
        action=action,
        schema_version=schema_version,
        payload=payload,
        event_seq=event_seq,
        occurred_at=occurred_at,
        previous_hash=previous_hash,
        canonical_event=canonical_event,
        event_hash=audit_event_hash(previous_hash, canonical_event),
        chain_version=_CHAIN_VERSION,
    )
    session.add(event)
    await session.flush()
    return event
