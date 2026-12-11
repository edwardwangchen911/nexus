"""Execution disposition of a durable SEC capture, separate from its result."""

import json
import re
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import cast
from uuid import UUID

from sqlalchemy import literal_column, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.paper.sec_capture_close import ACTOR, BLOCKED, CLAIM_ACTION, RESULT_ACTION, _canonical
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord
from nexus.persistence.models.sec_monitor import SecDiscoveryCheck, SecMonitorRule

ACTION = "research.monitor.capture_execution_quiesced"
SCHEMA = "sec_capture_quiesced_v2"
UNPROJECTED_SCHEMA = "sec_capture_quiesced_v3"
ROUTE = "sec-capture-execution-quiescence"
CLAIM_SCHEMA = "monitor_disclosure_refresh_v1"
POLICY = "no_claim_reentry_and_receipt_fence_v1"


def check_digest(check: SecDiscoveryCheck) -> str:
    return job_input_hash(
        {
            "id": str(check.id),
            "capture_id": str(check.capture_id),
            "rule_id": str(check.rule_id),
            "scheduled_at": check.scheduled_at.isoformat(),
            "checked_at": check.checked_at.isoformat(),
            "result": check.result,
            "coverage": check.coverage,
            "observation": check.observation,
            "reason": check.reason,
        }
    )


def validate_evidence(claim: AuditEvent, evidence: object, recorded: datetime) -> dict[str, object]:
    absent = isinstance(evidence, dict) and evidence.get("projection") == "absent"
    fields = {
        "source_attempt",
        "source_seal",
        "exit_at",
        "exit_hash",
        "producer",
        "snapshot_id",
        "snapshot_revision",
        "originals",
        "policy",
    } | ({"projection"} if absent else {"check_id", "check_hash"})
    if not isinstance(evidence, dict) or evidence.keys() != fields:
        raise ValueError(BLOCKED)
    try:
        for field in ("source_attempt", "snapshot_id") + (() if absent else ("check_id",)):
            if evidence[field] != str(UUID(evidence[field])):
                raise ValueError(BLOCKED)
        exited = datetime.fromisoformat(evidence["exit_at"])
        if exited.utcoffset() != timedelta(0) or exited.isoformat() != evidence["exit_at"]:
            raise ValueError(BLOCKED)
    except (TypeError, ValueError, AttributeError):
        raise ValueError(BLOCKED) from None
    if (
        evidence["policy"] != POLICY
        or not claim.occurred_at < exited < recorded
        or any(
            not isinstance(evidence[field], str)
            or re.fullmatch(r"[a-f0-9]{64}", evidence[field]) is None
            for field in ("source_seal", "exit_hash", "snapshot_revision")
            + (() if absent else ("check_hash",))
        )
        or evidence["producer"] != claim.payload.get("managed_capture", "unattributed")
    ):
        raise ValueError(BLOCKED)
    producer = evidence["producer"]
    if "managed_capture" in claim.payload:
        if (
            not isinstance(producer, dict)
            or producer.keys()
            != {
                "activation",
                "worker",
                "started_at",
                "process_version",
            }
            or producer["activation"] != evidence["source_attempt"]
        ):
            raise ValueError(BLOCKED)
        try:
            started = datetime.fromisoformat(producer["started_at"])
            if (
                started.utcoffset() != timedelta(0)
                or started.isoformat() != producer["started_at"]
                or started > claim.occurred_at
                or not isinstance(producer["worker"], str)
                or re.fullmatch(
                    r"agent-paper-loop-"
                    + re.escape(evidence["source_attempt"])
                    + r"(?::manual:[a-f0-9]{64})?",
                    producer["worker"],
                )
                is None
                or not isinstance(producer["process_version"], str)
                or not producer["process_version"]
            ):
                raise ValueError(BLOCKED)
        except (TypeError, ValueError):
            raise ValueError(BLOCKED) from None
    originals = evidence["originals"]
    if (
        not isinstance(originals, dict)
        or len(originals) != 5
        or any(
            not isinstance(name, str)
            or not isinstance(digest, str)
            or re.fullmatch(r"[a-f0-9]{64}", digest) is None
            for name, digest in originals.items()
        )
    ):
        raise ValueError(BLOCKED)
    source_names = [
        name for name in originals if re.fullmatch(r"[A-Z0-9.\-]+-submissions.json", name)
    ]
    if len(source_names) != 1 or originals.keys() != {
        "directory.json",
        "directory-receipt.json",
        "result.json",
        source_names[0],
        source_names[0].removesuffix(".json") + "-receipt.json",
    }:
        raise ValueError(BLOCKED)
    return evidence


def require_quiescent_time(slot: datetime, received: datetime, recorded: datetime) -> None:
    if recorded < max(slot + timedelta(minutes=5), received + timedelta(minutes=5)):
        raise ValueError(BLOCKED)


async def require_evidence_bindings(
    session: AsyncSession, claim: AuditEvent, evidence: dict[str, object], recorded: datetime
) -> None:
    """Recheck immutable DB bindings; source bytes were verified before issuance."""
    from nexus.persistence.models.data import DataArtifact, DataSnapshot
    from nexus.research.durable_sec_index_storage import SCHEMA as INDEX_SCHEMA
    from nexus.research.durable_sec_index_storage import SOURCE, DurableIndexCapture

    absent = evidence.get("projection") == "absent"
    check = (
        None
        if absent
        else await session.get(
            SecDiscoveryCheck, UUID(str(evidence["check_id"])), populate_existing=True
        )
    )
    snapshot = await session.get(
        DataSnapshot, UUID(str(evidence["snapshot_id"])), populate_existing=True
    )
    rule = await session.get(
        SecMonitorRule, UUID(str(claim.payload["rule_id"])), populate_existing=True
    )
    slot = ordinary_capture_bucket(claim, UUID(str(claim.payload["account_id"])))
    exited = datetime.fromisoformat(str(evidence["exit_at"]))
    if not absent and check is None:
        raise ValueError(BLOCKED)
    capture_before = min(slot + timedelta(minutes=5), exited) if check is None else check.checked_at
    if absent:
        if (
            await session.scalar(
                select(SecDiscoveryCheck.id)
                .where(
                    SecDiscoveryCheck.rule_id == UUID(str(claim.payload["rule_id"])),
                    SecDiscoveryCheck.scheduled_at == slot,
                )
                .limit(1)
            )
            is not None
        ):
            raise ValueError(BLOCKED)
        unique = await unique_unprojected_snapshot(session, claim, evidence["originals"], exited)
        if unique.id != UUID(str(evidence["snapshot_id"])):
            raise ValueError(BLOCKED)
    if (
        snapshot is None
        or rule is None
        or (str(rule.account_id), str(rule.instrument_id), rule.issuer_cik)
        != (
            claim.payload["account_id"],
            claim.payload["instrument_id"],
            claim.payload["issuer_cik"],
        )
        or not absent
        and (
            check is None
            or check.rule_id != rule.id
            or check.capture_id != snapshot.id
            or check.scheduled_at != slot
            or check_digest(check) != evidence["check_hash"]
            or check.result != "unknown"
            or check.coverage not in {"partial", "unknown"}
            or "observation_receipt_id" in check.observation
            or not claim.occurred_at <= check.checked_at < min(slot + timedelta(minutes=5), exited)
        )
        or (snapshot.source, snapshot.schema_version, snapshot.revision)
        != (SOURCE, INDEX_SCHEMA, evidence["snapshot_revision"])
        or max(
            snapshot.created_at, snapshot.observed_at, snapshot.available_at, snapshot.received_at
        )
        > capture_before
        or absent
        and snapshot is not None
        and max(
            snapshot.created_at, snapshot.observed_at, snapshot.available_at, snapshot.received_at
        )
        == capture_before
    ):
        raise ValueError(BLOCKED)
    capture = DurableIndexCapture.model_validate(snapshot.payload)
    require_quiescent_time(slot, capture.index.received_at, recorded)
    if (
        sha256(capture.canonical()).hexdigest() != snapshot.revision
        or (
            str(capture.index.instrument_id),
            str(capture.index.identity_snapshot_id),
            capture.index.issuer_cik,
        )
        != (
            claim.payload["instrument_id"],
            claim.payload["identity_snapshot_id"],
            claim.payload["issuer_cik"],
        )
        or not claim.occurred_at <= capture.index.received_at <= capture_before
        or absent
        and capture.index.received_at == capture_before
    ):
        raise ValueError(BLOCKED)
    originals = evidence["originals"]
    assert isinstance(originals, dict)
    name = next(name for name in originals if name.endswith("-submissions.json"))
    names = (
        "directory.json",
        "directory-receipt.json",
        name,
        name.removesuffix(".json") + "-receipt.json",
    )
    for name, binding in zip(names, capture.originals, strict=True):
        artifact = await session.get(DataArtifact, binding.artifact_id, populate_existing=True)
        if (
            artifact is None
            or artifact.source != "sec"
            or originals[name] != binding.sha256
            or (artifact.uri, artifact.sha256, artifact.byte_size)
            != (binding.uri, binding.sha256, binding.byte_size)
            or max(artifact.created_at, artifact.available_at, artifact.received_at)
            > snapshot.available_at
        ):
            raise ValueError(BLOCKED)


async def unique_unprojected_snapshot(
    session: AsyncSession, claim: AuditEvent, originals: object, exited: datetime
) -> DataSnapshot:
    """Identify the original capture from all matching immutable source bindings."""
    from nexus.persistence.models.data import DataSnapshot
    from nexus.research.durable_sec_index_storage import SCHEMA as INDEX_SCHEMA
    from nexus.research.durable_sec_index_storage import SOURCE

    if not isinstance(originals, dict) or any(
        not isinstance(k, str) or not isinstance(v, str) for k, v in originals.items()
    ):
        raise ValueError(BLOCKED)
    names = [name for name in originals if re.fullmatch(r"[A-Z0-9.\-]+-submissions.json", name)]
    if len(names) != 1:
        raise ValueError(BLOCKED)
    names = [
        "directory.json",
        "directory-receipt.json",
        names[0],
        names[0].removesuffix(".json") + "-receipt.json",
    ]
    slot = ordinary_capture_bucket(claim, UUID(str(claim.payload["account_id"])))
    rows = (
        await session.scalars(
            select(DataSnapshot)
            .where(
                DataSnapshot.source == SOURCE,
                DataSnapshot.schema_version == INDEX_SCHEMA,
                DataSnapshot.created_at >= claim.occurred_at,
                DataSnapshot.created_at < min(slot + timedelta(minutes=5), exited),
                DataSnapshot.payload["index"]["issuer_cik"].astext == claim.payload["issuer_cik"],
                DataSnapshot.payload["index"]["instrument_id"].astext
                == claim.payload["instrument_id"],
                DataSnapshot.payload["index"]["identity_snapshot_id"].astext
                == claim.payload["identity_snapshot_id"],
                *(
                    DataSnapshot.payload["originals"][i]["sha256"].astext == originals[name]
                    for i, name in enumerate(names)
                ),
            )
            .limit(2)
            .execution_options(populate_existing=True)
        )
    ).all()
    if len(rows) != 1:
        raise ValueError(BLOCKED)
    return rows[0]


class CaptureQuiesced(ValueError):
    """The operation cannot publish an ordinary result after its retirement."""


async def lock_capture_outcome(session: AsyncSession, operation: str) -> None:
    if await session.scalar(text("SHOW transaction_isolation")) != "read committed":
        raise ValueError(BLOCKED)
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),
        {"key": f"sec-capture-outcome:{operation}"},
    )


async def _receipt(session: AsyncSession, operation: str) -> IdempotencyRecord | None:
    return cast(
        IdempotencyRecord | None,
        await session.scalar(
            select(IdempotencyRecord)
            .where(
                IdempotencyRecord.actor_id == ACTOR,
                IdempotencyRecord.route == ROUTE,
                IdempotencyRecord.idempotency_key == operation,
            )
            .execution_options(populate_existing=True)
        ),
    )


async def quiesced_operations(session: AsyncSession) -> frozenset[str]:
    return frozenset(
        await session.scalars(
            select(IdempotencyRecord.idempotency_key).where(
                IdempotencyRecord.actor_id == ACTOR,
                IdempotencyRecord.route == ROUTE,
            )
        )
    )


async def require_capture_can_finish(session: AsyncSession, operation: str) -> None:
    if operation != str(UUID(operation)):
        raise ValueError(BLOCKED)
    await lock_capture_outcome(session, operation)
    if await _receipt(session, operation) is not None:
        raise CaptureQuiesced(BLOCKED)


async def require_discovery_can_finish(
    session: AsyncSession, *, rule_id: UUID, scheduled_at: datetime
) -> None:
    """Called under the same security lock as capture retirement."""
    if await session.scalar(text("SHOW transaction_isolation")) != "read committed":
        raise ValueError(BLOCKED)
    retired = await session.scalar(
        select(IdempotencyRecord.idempotency_key)
        .join(
            AuditEvent,
            AuditEvent.payload["operation_id"].astext == IdempotencyRecord.idempotency_key,
        )
        .where(
            IdempotencyRecord.actor_id == ACTOR,
            IdempotencyRecord.route == ROUTE,
            AuditEvent.actor_id == "research-monitor",
            AuditEvent.action == CLAIM_ACTION,
            AuditEvent.schema_version == CLAIM_SCHEMA,
            AuditEvent.payload["rule_id"].astext == str(rule_id),
            AuditEvent.payload["scheduled_at"].astext == scheduled_at.isoformat(),
        )
        .limit(1)
    )
    if retired is not None:
        raise CaptureQuiesced(BLOCKED)


async def original_markers(
    session: AsyncSession, operation: str
) -> tuple[AuditEvent, AuditEvent | None]:
    markers = (
        await session.scalars(
            select(AuditEvent)
            .where(
                text(
                    "audit_events.actor_id='research-monitor' AND "
                    "audit_events.schema_version='monitor_disclosure_refresh_v1' AND "
                    "audit_events.action IN ('research.monitor.disclosure_refresh_claimed',"
                    "'research.monitor.disclosure_refresh_result')"
                ),
                literal_column("(audit_events.payload->>'operation_id')") == operation,
            )
            .order_by(AuditEvent.event_seq)
            .limit(3)
            .execution_options(populate_existing=True)
        )
    ).all()
    if not markers or len(markers) > 2 or markers[0].action != CLAIM_ACTION:
        raise ValueError(BLOCKED)
    claim = markers[0]
    await _canonical(session, claim)
    if len(markers) == 1:
        return claim, None
    terminal = markers[1]
    await _canonical(session, terminal)
    if (
        terminal.action != RESULT_ACTION
        or terminal.occurred_at < claim.occurred_at
        or terminal.payload.get("status") not in {"refreshed", "failed"}
        or {
            key: value
            for key, value in terminal.payload.items()
            if key not in {"status", "reason", "provider_requests", "snapshot_id", "snapshot_hash"}
        }
        != claim.payload
    ):
        raise ValueError(BLOCKED)
    return claim, terminal


def ordinary_capture_bucket(claim: AuditEvent, account: UUID) -> datetime:
    body = claim.payload
    try:
        operation = UUID(str(body["operation_id"]))
        for field in ("rule_id", "instrument_id", "identity_snapshot_id"):
            if str(UUID(str(body[field]))) != body[field]:
                raise ValueError(BLOCKED)
        slot = datetime.fromisoformat(str(body["scheduled_at"]))
    except (KeyError, ValueError):
        raise ValueError(BLOCKED) from None
    fields = {
        "operation_id",
        "account_id",
        "instrument_id",
        "rule_id",
        "durable_sec",
        "identity_snapshot_id",
        "issuer_cik",
        "feed",
        "listed_history",
        "scheduled_at",
        "archive_dir",
    }
    if (
        (claim.action, claim.actor_id, claim.schema_version)
        != (CLAIM_ACTION, "research-monitor", CLAIM_SCHEMA)
        or (body.keys() - {"managed_capture"}) != fields
        or body["account_id"] != str(account)
        or body["durable_sec"] is not True
        or body["listed_history"] is not False
        or body["feed"] != "sec_disclosure_index"
        or re.fullmatch(r"[0-9]{10}", str(body["issuer_cik"])) is None
        or operation.version != 4
        or str(operation) != body["operation_id"]
        or slot.utcoffset() != timedelta(0)
        or slot.astimezone(UTC).isoformat() != body["scheduled_at"]
        or slot.minute % 5
        or slot.second
        or slot.microsecond
        or not slot <= claim.occurred_at < slot + timedelta(minutes=5)
    ):
        raise ValueError(BLOCKED)
    return slot


async def read_quiescence(session: AsyncSession, claim: AuditEvent) -> AuditEvent | None:
    operation = str(claim.payload.get("operation_id"))
    saved = await _receipt(session, operation)
    if saved is None:
        return None
    current, result = await original_markers(session, operation)
    body = saved.response_payload
    try:
        event = await session.get(AuditEvent, UUID(str(body["audit_id"])), populate_existing=True)
        ordinary_capture_bucket(current, UUID(str(current.payload["account_id"])))
    except (KeyError, ValueError):
        raise ValueError(BLOCKED) from None
    if (
        result is not None
        or body.keys() != {"audit_id", "audit_hash", "account_id"}
        or current.event_hash != claim.event_hash
        or saved.schema_version not in {SCHEMA, UNPROJECTED_SCHEMA}
        or body.get("account_id") != claim.payload["account_id"]
        or event is None
        or (event.actor_id, event.action, event.schema_version)
        != (ACTOR, ACTION, saved.schema_version)
        or event.payload.keys()
        != {
            "claim_id",
            "claim_hash",
            "account_id",
            "operation_id",
            "execution",
            "collection_result",
            "evidence",
        }
        or event.event_hash != body.get("audit_hash")
        or event.payload.get("claim_id") != str(claim.id)
        or event.payload.get("claim_hash") != claim.event_hash
        or event.payload.get("operation_id") != operation
        or event.payload.get("account_id") != claim.payload["account_id"]
        or event.payload.get("execution") != "quiesced"
        or event.payload.get("collection_result") != "unknown"
        or event.event_seq <= claim.event_seq
        or event.occurred_at <= claim.occurred_at
        or saved.request_hash != job_input_hash(event.payload)
    ):
        raise ValueError(BLOCKED)
    await _canonical(session, event)
    evidence = validate_evidence(current, event.payload.get("evidence"), event.occurred_at)
    if (evidence.get("projection") == "absent") != (saved.schema_version == UNPROJECTED_SCHEMA):
        raise ValueError(BLOCKED)
    await require_evidence_bindings(session, current, evidence, event.occurred_at)
    return event


async def require_no_capture_after_owner_exits(
    session: AsyncSession,
    account: UUID,
    owners: tuple[tuple[str, UUID, datetime], ...],
) -> None:
    """A completed late claim still contradicts its exact owner's recorded exit."""
    from nexus.domain.time import require_utc

    for _, _, exited in owners:
        require_utc(exited)
    conflict = await session.scalar(
        text("""
        SELECT EXISTS (
            SELECT FROM audit_events claim,
            jsonb_to_recordset(CAST(:owners AS jsonb))
                AS owner(worker text, activation text, exited_at timestamptz)
            WHERE claim.action = 'research.monitor.disclosure_refresh_claimed'
              AND claim.payload->>'account_id' = :account
              AND claim.occurred_at > owner.exited_at
              AND (claim.payload->>'restricted_worker' = owner.worker
                   OR claim.payload->'managed_capture'->>'worker' = owner.worker
                   OR claim.payload->'managed_capture'->>'activation' = owner.activation)
        )
        """),
        {
            "account": str(account),
            "owners": json.dumps(
                [
                    {
                        "worker": worker,
                        "activation": str(activation),
                        "exited_at": exited.isoformat(),
                    }
                    for worker, activation, exited in owners
                ]
            ),
        },
    )
    if conflict is not False:
        raise ValueError(BLOCKED)


async def quiescences_for_origin(
    session: AsyncSession,
    account: UUID,
    *,
    started: datetime,
    until: datetime | None = None,
    worker: str | None = None,
) -> tuple[tuple[AuditEvent, AuditEvent], ...]:
    receipts = await session.scalars(
        select(IdempotencyRecord).where(
            IdempotencyRecord.actor_id == ACTOR,
            IdempotencyRecord.route == ROUTE,
            IdempotencyRecord.response_payload["account_id"].astext == str(account),
            IdempotencyRecord.created_at >= started,
        )
    )
    found = []
    for saved in receipts:
        claim, _ = await original_markers(session, saved.idempotency_key)
        if (
            claim.payload.get("account_id") == str(account)
            and claim.occurred_at >= started
            and (
                until is None
                or claim.occurred_at <= until
                or claim.payload.get("restricted_worker") == worker
                or (
                    isinstance(producer := claim.payload.get("managed_capture"), dict)
                    and producer.get("worker") == worker
                )
            )
        ):
            close = await read_quiescence(session, claim)
            if close is None:
                raise ValueError(BLOCKED)
            found.append((claim, close))
    return tuple(sorted(found, key=lambda pair: pair[0].event_seq))


async def append_quiescence(
    session: AsyncSession,
    claim: AuditEvent,
    evidence: dict[str, object],
    *,
    now: datetime,
    check_only: bool,
) -> AuditEvent | None:
    """The maintenance caller owns the lifecycle, account and source fences."""
    operation = str(claim.payload["operation_id"])
    await lock_capture_outcome(session, operation)
    current, original_result = await original_markers(session, operation)
    if current.event_hash != claim.event_hash:
        raise ValueError(BLOCKED)
    ordinary_capture_bucket(current, UUID(str(current.payload["account_id"])))
    prior = await read_quiescence(session, current)
    if original_result is not None:
        return original_result
    validate_evidence(current, evidence, now)
    await require_evidence_bindings(session, current, evidence, now)
    payload = {
        "claim_id": str(current.id),
        "claim_hash": current.event_hash,
        "account_id": current.payload["account_id"],
        "operation_id": operation,
        "execution": "quiesced",
        "collection_result": "unknown",
        "evidence": evidence,
    }
    if prior is not None:
        if prior.payload != payload:
            raise ValueError(BLOCKED)
        return prior
    if check_only:
        return None
    schema = UNPROJECTED_SCHEMA if evidence.get("projection") == "absent" else SCHEMA
    event = await append_audit_event(
        session,
        actor_id=ACTOR,
        action=ACTION,
        schema_version=schema,
        payload=payload,
        occurred_at=now,
    )
    session.add(
        IdempotencyRecord(
            actor_id=ACTOR,
            route=ROUTE,
            idempotency_key=operation,
            request_hash=job_input_hash(payload),
            schema_version=schema,
            response_payload={
                "audit_id": str(event.id),
                "audit_hash": event.event_hash,
                "account_id": str(current.payload["account_id"]),
            },
        )
    )
    await session.flush()
    return event
