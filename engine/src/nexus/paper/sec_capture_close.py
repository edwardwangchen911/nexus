"""Retire the one reviewed original capture, without asserting a collection result."""

import re
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.persistence.models.runtime import AuditEvent, WorkerHeartbeat

CLAIM_HASH = "e89feef7b4f04c24fba3fcfa9d65d5b78d39078c6e4c1ad86a060b155d40e47a"
ACCEPTED_CLOSURE_HASH = "89f266a64e39d7dde0dd8b90ee0dbda9f7b3476efaf8775439339960b544d57d"
CLAIM_ACTION = "research.monitor.disclosure_refresh_claimed"
RESULT_ACTION = "research.monitor.disclosure_refresh_result"
ACTION = "research.monitor.capture_quiesced_outcome_unknown"
ACTOR = "local-sec-capture-maintenance"
SCHEMA = "sec_capture_quiesced_v1"
SOURCE_SCHEMA = "0148_sec_object_probe_hold"
ISSUER = "0000320193"
SLOT = "2026-12-07T17:40:00+00:00"
ORIGINALS = {
    "directory.json": "a64333df6113dceaa173695b7efae3bf1c19701838c2eb19f4e941f0789d9b5a",
    "directory-receipt.json": "845e456cace723bd7107da9bd4d393f4fb95e6dc8046cf89f0ef818ab8de90d1",
    "AAPL-submissions.json": "ca5b426d5a337ffab725490acd7d096fdeb0a345e85daa845fcb111101db780a",
    "AAPL-submissions-receipt.json": (
        "44f401dc70ae1d4d527b847a371eb920a4f7eea0bb447a767161e8fb34de4b22"
    ),
}
BLOCKED = "SEC_CAPTURE_CLOSE_BLOCKED"


def stop_is_ordered(
    started: datetime, claimed: datetime, seen: datetime, exited: datetime, recorded: datetime
) -> bool:
    return started <= claimed < seen < exited < recorded


async def _canonical(session: AsyncSession, record: AuditEvent) -> None:
    previous = (
        "0" * 64
        if record.event_seq == 1
        else await session.scalar(
            select(AuditEvent.event_hash).where(AuditEvent.event_seq == record.event_seq - 1)
        )
    )
    body = canonical_audit_event(
        AuditChainInput(
            event_seq=record.event_seq,
            occurred_at=record.occurred_at,
            actor_id=record.actor_id,
            action=record.action,
            schema_version=record.schema_version,
            payload=record.payload,
        )
    )
    if (
        record.chain_version != "audit_jcs_sha256_v1"
        or previous != record.previous_hash
        or record.canonical_event != body
        or record.event_hash != audit_event_hash(record.previous_hash, body)
    ):
        raise ValueError(BLOCKED)


async def exact_claim(
    session: AsyncSession, account: UUID, heartbeat: WorkerHeartbeat
) -> AuditEvent | None:
    claim = await session.scalar(select(AuditEvent).where(AuditEvent.event_hash == CLAIM_HASH))
    if claim is None or claim.payload.get("restricted_worker") != heartbeat.worker_id:
        return None
    await _canonical(session, claim)
    if (
        (claim.action, claim.actor_id, claim.schema_version)
        != (CLAIM_ACTION, "research-monitor", "monitor_disclosure_refresh_v1")
        or claim.payload.get("account_id") != str(account)
        or claim.payload.get("issuer_cik") != ISSUER
        or claim.payload.get("scheduled_at") != SLOT
        or claim.payload.get("durable_sec") is not True
        or "restricted_probe_total" in claim.payload
        or heartbeat.migration_head != SOURCE_SCHEMA
    ):
        raise ValueError(BLOCKED)
    return claim


def capture_key(claim: AuditEvent) -> str:
    return f"{claim.payload['instrument_id']}:{ORIGINALS['AAPL-submissions-receipt.json']}"


async def has_pending_capture(
    session: AsyncSession,
    account: UUID,
    started: datetime,
    *,
    excluding: str | None,
    quiesced: tuple[str, ...] = (),
    until: datetime | None = None,
    worker: str | None = None,
) -> bool:
    return (
        await session.scalar(
            text("""
            SELECT EXISTS (
                SELECT FROM audit_events claim
                WHERE claim.action = 'research.monitor.disclosure_refresh_claimed'
                  AND claim.payload->>'account_id' = :account
                  AND claim.occurred_at >= :started
                  AND (CAST(:until AS timestamptz) IS NULL OR claim.occurred_at <= :until
                       OR claim.payload->>'restricted_worker' = :worker
                       OR claim.payload->'managed_capture'->>'worker' = :worker)
                  AND claim.event_hash IS DISTINCT FROM :closed_hash
                  AND NOT (claim.event_hash = ANY(CAST(:quiesced AS text[])))
                  AND NOT EXISTS (
                      SELECT FROM audit_events result
                      WHERE result.action = 'research.monitor.disclosure_refresh_result'
                        AND result.payload->>'account_id' = :account
                        AND result.payload->>'operation_id' = claim.payload->>'operation_id'
                        AND result.occurred_at >= claim.occurred_at
                  )
            )
            """),
            {
                "account": str(account),
                "started": started,
                "until": until,
                "worker": worker,
                "closed_hash": excluding,
                "quiesced": list(quiesced),
            },
        )
        is not False
    )


async def _no_conflicting_result(session: AsyncSession, claim: AuditEvent) -> None:
    conflict = await session.scalar(
        text("""
            SELECT
                EXISTS (SELECT FROM audit_events WHERE action=:action
                    AND payload->>'operation_id'=:operation)
                OR EXISTS (SELECT FROM data_snapshots
                    WHERE source='sec_durable_disclosure_index' AND provider_object_id=:capture)
                OR EXISTS (SELECT FROM data_artifacts WHERE sha256=:submissions_receipt)
        """),
        {
            "action": RESULT_ACTION,
            "operation": claim.payload["operation_id"],
            "capture": capture_key(claim),
            "submissions_receipt": ORIGINALS["AAPL-submissions-receipt.json"],
        },
    )
    if conflict is not False:
        raise ValueError(BLOCKED)


def _payload(
    claim: AuditEvent,
    heartbeat: WorkerHeartbeat,
    attempt: UUID,
    exited: datetime,
    stop_hash: str,
    activation_exit_hash: str,
) -> dict[str, object]:
    return {
        "claim_id": str(claim.id),
        "claim_hash": claim.event_hash,
        "claim_seq": claim.event_seq,
        "account_id": claim.payload["account_id"],
        "operation_id": claim.payload["operation_id"],
        "issuer_cik": ISSUER,
        "scheduled_at": SLOT,
        "old_attempt": str(attempt),
        "worker": heartbeat.worker_id,
        "process_version": heartbeat.process_version,
        "schema": heartbeat.migration_head,
        "heartbeat_id": str(heartbeat.id),
        "started_at": heartbeat.started_at.astimezone(UTC).isoformat(),
        "last_heartbeat": heartbeat.seen_at.astimezone(UTC).isoformat(),
        "exited_at": exited.astimezone(UTC).isoformat(),
        "clean_stop": stop_hash,
        "activation_exit": activation_exit_hash,
        "originals": ORIGINALS,
        "outcome": "unknown",
    }


async def read_capture_close(
    session: AsyncSession,
    claim: AuditEvent,
    heartbeat: WorkerHeartbeat,
    attempt: UUID,
    exited_at: datetime | None,
    stop_hash: str | None,
    *,
    now: datetime,
) -> AuditEvent | None:
    dispositions = (
        select(AuditEvent)
        .where(
            AuditEvent.action == ACTION,
            or_(
                AuditEvent.payload["claim_id"].astext == str(claim.id),
                AuditEvent.payload["claim_hash"].astext == claim.event_hash,
                AuditEvent.payload["operation_id"].astext == claim.payload["operation_id"],
            ),
        )
        .limit(2)
    )
    if await session.scalar(dispositions.with_only_columns(AuditEvent.id).limit(1)) is None:
        return None
    # Capture registration and the ordinary RESULT append share this audit fence.
    # Keep it through the caller's final pending read or publication transaction.
    if (
        await session.scalar(
            text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:key,2020))"),
            {"key": "nexus:audit-chain"},
        )
        is not True
    ):
        raise ValueError(BLOCKED)
    rows = tuple(await session.scalars(dispositions))
    if len(rows) != 1:
        raise ValueError(BLOCKED)
    event = rows[0]
    activation_exit = event.payload.get("activation_exit")
    if (
        exited_at is None
        or stop_hash is None
        or not isinstance(activation_exit, str)
        or re.fullmatch(r"[0-9a-f]{64}", activation_exit) is None
        or (event.actor_id, event.schema_version) != (ACTOR, SCHEMA)
        or event.event_seq <= claim.event_seq
        or not event.occurred_at <= now
        or not stop_is_ordered(
            heartbeat.started_at, claim.occurred_at, heartbeat.seen_at, exited_at, event.occurred_at
        )
    ):
        raise ValueError(BLOCKED)
    expected = _payload(claim, heartbeat, attempt, exited_at, stop_hash, activation_exit)
    if event.payload != {
        **expected,
        "maintenance_operation": maintenance_operation(claim, stop_hash),
    }:
        raise ValueError(BLOCKED)
    await _canonical(session, event)
    # A real result arriving later removes the original from the pending set.
    # Check the conflict here, independently of the normal pending query.
    await _no_conflicting_result(session, claim)
    return event


def maintenance_operation(claim: AuditEvent, stop_hash: str) -> str:
    return job_input_hash({"claim": claim.event_hash, "clean_stop": stop_hash, "action": ACTION})


async def append_capture_close(
    session: AsyncSession,
    claim: AuditEvent,
    heartbeat: WorkerHeartbeat,
    attempt: UUID,
    exited_at: datetime,
    stop_hash: str,
    activation_exit_hash: str,
    *,
    check_only: bool,
) -> None:
    """Caller owns both local lifecycle locks for the exact clean stop."""
    locks = (
        ("sec-index-current:" + str(claim.payload["instrument_id"]), 0),
        ("sec-durable-index:" + capture_key(claim), 0),
        ("nexus:audit-chain", 2020),
    )
    for key, namespace in locks:
        if (
            await session.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key,:namespace))"),
                {"key": key, "namespace": namespace},
            )
            is not True
        ):
            raise ValueError(BLOCKED)

    # Check after the source write fences and before touching the global audit.
    # Client backends in transactions or prepared commits can outlive their caller.
    await session.execute(text("SELECT pg_stat_clear_snapshot()"))
    if (
        await session.scalar(
            text("""
            SELECT EXISTS (SELECT FROM pg_stat_activity
                    WHERE datname=current_database() AND pid<>pg_backend_pid()
                      AND backend_type='client backend'
                      AND (xact_start IS NOT NULL OR state IS DISTINCT FROM 'idle'))
                OR EXISTS (SELECT FROM pg_prepared_xacts WHERE database=current_database())
                OR EXISTS (SELECT FROM outbox_delivery_attempts WHERE outcome='delivering')
        """)
        )
        is not False
    ):
        raise ValueError(BLOCKED)
    now = await session.scalar(text("SELECT clock_timestamp()"))
    if not isinstance(now, datetime) or not stop_is_ordered(
        heartbeat.started_at, claim.occurred_at, heartbeat.seen_at, exited_at, now
    ):
        raise ValueError(BLOCKED)
    prior = await read_capture_close(
        session, claim, heartbeat, attempt, exited_at, stop_hash, now=now
    )
    if await has_pending_capture(
        session,
        UUID(str(claim.payload["account_id"])),
        heartbeat.started_at,
        excluding=claim.event_hash,
    ):
        raise ValueError(BLOCKED)
    if prior is not None:
        if prior.payload["activation_exit"] != activation_exit_hash:
            raise ValueError(BLOCKED)
        return
    await _no_conflicting_result(session, claim)
    if not check_only:
        await append_audit_event(
            session,
            actor_id=ACTOR,
            action=ACTION,
            schema_version=SCHEMA,
            payload={
                **_payload(claim, heartbeat, attempt, exited_at, stop_hash, activation_exit_hash),
                "maintenance_operation": maintenance_operation(claim, stop_hash),
            },
            occurred_at=now,
        )


async def read_approved_capture_close(
    session: AsyncSession, account: UUID, *, writing: bool
) -> AuditEvent | None:
    """Consume only the original signed-off closure, without signing a new one."""
    claim = await session.scalar(select(AuditEvent).where(AuditEvent.event_hash == CLAIM_HASH))
    event = await session.scalar(
        select(AuditEvent).where(AuditEvent.event_hash == ACCEPTED_CLOSURE_HASH)
    )
    belongs = any(
        row is not None and row.payload.get("account_id") == str(account) for row in (claim, event)
    )
    if not belongs:
        return None
    if (
        claim is None
        or event is None
        or event.action != ACTION
        or claim.payload.get("account_id") != str(account)
    ):
        raise ValueError(BLOCKED)
    if writing and (
        await session.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended('nexus:audit-chain',2020))")
        )
        is not True
    ):
        raise ValueError(BLOCKED)
    try:
        heartbeat = await session.get(WorkerHeartbeat, UUID(str(event.payload["heartbeat_id"])))
        attempt = UUID(str(event.payload["old_attempt"]))
        exit_at = datetime.fromisoformat(str(event.payload["exited_at"]))
        stop_hash = event.payload["clean_stop"]
    except (TypeError, KeyError, ValueError):
        raise ValueError(BLOCKED) from None
    if (
        heartbeat is None
        or not isinstance(stop_hash, str)
        or re.fullmatch(r"[a-f0-9]{64}", stop_hash) is None
        or heartbeat.queue != "agent_paper"
        or not heartbeat.worker_id.startswith(f"agent-paper-loop-{attempt}:manual:")
        or await exact_claim(session, account, heartbeat) != claim
    ):
        raise ValueError(BLOCKED)
    now = await session.scalar(text("SELECT clock_timestamp()"))
    if not isinstance(now, datetime):
        raise ValueError(BLOCKED)
    verified = await read_capture_close(
        session, claim, heartbeat, attempt, exit_at, stop_hash, now=now
    )
    if verified is None or verified.event_hash != ACCEPTED_CLOSURE_HASH:
        raise ValueError(BLOCKED)
    return claim
