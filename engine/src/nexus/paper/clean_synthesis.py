"""Exact clean-stop edges for an already consumed SEC-only synthesis proof."""

import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.jobs.models import job_input_hash
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord, WorkerHeartbeat

if TYPE_CHECKING:
    from nexus.paper.host_probe_state import MonitorOnlyState
    from nexus.paper.prepared_synthesis_origin import MonitorCleanSynthesis
    from nexus.paper.synthesis_usage_acceptance import MonitorSynthesisHold

INVALID = "HOST_READ_PROBE_STATE_INVALID"


def clean_payload_fields(parent: object, clean_stop: str | None) -> dict[str, object]:
    if not isinstance(parent, dict) or set(parent) != {
        "source_attempt",
        "source_receipt",
        "root_digest",
        "source_exit_ns",
    }:
        raise ValueError(INVALID)
    if any(
        not isinstance(v, str) or re.fullmatch(r"[a-f0-9]{64}", v) is None
        for v in (parent["source_receipt"], parent["root_digest"], clean_stop)
    ):
        raise ValueError(INVALID)
    if type(parent["source_exit_ns"]) is not int or parent["source_exit_ns"] <= 0:
        raise ValueError(INVALID)
    UUID(parent["source_attempt"])
    return {
        "synthesis_root": parent["root_digest"],
        "clean_stop": clean_stop,
        "parent_receipt": parent["source_receipt"],
        "parent_exit_ns": str(parent["source_exit_ns"]),
    }


async def _state(
    session: AsyncSession, account_id: UUID, attempt: str
) -> tuple["MonitorOnlyState", WorkerHeartbeat]:
    from nexus.paper.host_probe_state import (
        MONITOR_SCHEMA,
        ROUTE,
        MonitorOnlyState,
        _actor,
        _validated,
    )

    rows = list(
        await session.scalars(
            select(IdempotencyRecord)
            .where(
                IdempotencyRecord.actor_id == _actor(account_id),
                IdempotencyRecord.route == ROUTE,
                IdempotencyRecord.response_payload["operation_id"].astext == attempt,
            )
            .limit(2)
            .execution_options(populate_existing=True)
        )
    )
    if len(rows) != 1 or rows[0].schema_version != MONITOR_SCHEMA:
        raise ValueError(INVALID)
    state = _validated(rows[0])
    if not isinstance(state, MonitorOnlyState):
        raise ValueError(INVALID)
    beat = await session.scalar(
        select(WorkerHeartbeat)
        .where(WorkerHeartbeat.queue == "agent_paper", WorkerHeartbeat.worker_id == state.worker)
        .execution_options(populate_existing=True)
    )
    if (
        beat is None
        or beat.process_version != state.version
        or beat.started_at != datetime.fromisoformat(state.started)
    ):
        raise ValueError(INVALID)
    return state, beat


async def inspect_clean_lineage(
    session: AsyncSession,
    *,
    account_id: UUID,
    lineage: "MonitorCleanSynthesis",
    attempt: UUID,
    worker: str,
    source_schema: str,
    exited_at: datetime,
    direct_origin: str,
    clean_stop: str | None,
    abnormal_exit_hash: str | None = None,
    proof_at: datetime,
) -> tuple[str, str, "MonitorSynthesisHold", str]:
    from nexus.paper.host_probe_state import (
        _SYNTHESIS_MONITOR_AUDIT,
        _SYNTHESIS_SUCCESSOR_AUDIT,
        _monitor_synthesis_event,
        _synthesis_monitor_payload,
    )
    from nexus.paper.prepared_synthesis_origin import (
        _CLEAN_SYNTHESIS_AUDIT,
        inspect_monitor_synthesis_successor,
    )

    source = lineage.source
    base = source["base_attempt"]
    links = source["links"]
    if not isinstance(base, dict) or not isinstance(links, list) or len(links) >= 128:
        raise ValueError(INVALID)
    base_id = UUID(str(base["id"]))
    if lineage.ancestry.root_exit_hash is None:
        raise ValueError(INVALID)
    base_state, base_beat = await _state(session, account_id, str(base_id))
    ns = source["base_exit_ns"]
    if type(ns) is not int:
        raise ValueError(INVALID)
    seconds, nanoseconds = divmod(ns, 1_000_000_000)
    base_exit = datetime.fromtimestamp(seconds, tz=UTC).replace(microsecond=nanoseconds // 1000)
    if base_beat.migration_head != source_schema or not base_beat.seen_at <= base_exit <= exited_at:
        raise ValueError(INVALID)
    _, seal, hold = await inspect_monitor_synthesis_successor(
        session,
        account_id=account_id,
        worker=base_state.worker,
        attempt=base_id,
        source_schema=source_schema,
        ancestry=lineage.ancestry,
        direct_origin=direct_origin,
        exited_at=base_exit,
        proof_at=proof_at,
    )
    parent_hash = await _monitor_synthesis_event(
        session,
        account_id=account_id,
        action=(
            _SYNTHESIS_MONITOR_AUDIT
            if base_id == lineage.ancestry.first_activation
            else _SYNTHESIS_SUCCESSOR_AUDIT
        ),
        payload=_synthesis_monitor_payload(
            hold,
            origin=(
                lineage.ancestry.root_origin
                if base_id == lineage.ancestry.first_activation
                else lineage.ancestry.parent_origin
            ),
            source=(
                lineage.ancestry.root_attempt
                if base_id == lineage.ancestry.first_activation
                else lineage.ancestry.parent_source
            ),
            activation=base_id,
            seal=seal,
            **(
                {"root_digest": lineage.ancestry.root_digest}
                if base_id != lineage.ancestry.first_activation
                else {}
            ),
        ),
        worker=base_state.worker,
        after=lineage.ancestry.root_exited_at,
        before=base_exit,
    )
    owners = [(base_state.worker, base_id, base_exit)]
    previous = str(base_id)
    previous_time = base_exit
    seen = {previous}
    for link in links:
        if (
            not isinstance(link, dict)
            or not isinstance(node := link.get("attempt"), dict)
            or not isinstance(parent := link.get("parent"), dict)
        ):
            raise ValueError(INVALID)
        identity = str(UUID(node["id"]))
        if (
            identity in seen
            or parent.get("source_attempt") != previous
            or parent.get("root_digest") != lineage.ancestry.root_digest
        ):
            raise ValueError(INVALID)
        seen.add(identity)
        state, beat = await _state(session, account_id, identity)
        own_ns = link.get("exit_ns")
        if type(own_ns) is not int:
            raise ValueError(INVALID)
        sec, nano = divmod(own_ns, 1_000_000_000)
        own_exit = datetime.fromtimestamp(sec, tz=UTC).replace(microsecond=nano // 1000)
        if (
            beat.migration_head != source_schema
            or not previous_time
            <= beat.started_at
            <= datetime.fromisoformat(state.recorded_at)
            <= beat.seen_at
            <= own_exit
            <= exited_at
        ):
            raise ValueError(INVALID)
        for gap in link.get("skipped", []):
            gap_ns = gap.get("receipt_ns")
            if type(gap_ns) is not int:
                raise ValueError(INVALID)
            sec, nano = divmod(gap_ns, 1_000_000_000)
            gap_time = datetime.fromtimestamp(sec, tz=UTC).replace(microsecond=nano // 1000)
            if not previous_time <= gap_time <= beat.started_at:
                raise ValueError(INVALID)
            gap_worker = "agent-paper-loop-" + str(UUID(gap["attempt"]))
            probe = select(IdempotencyRecord.id).where(
                IdempotencyRecord.idempotency_key.startswith(gap_worker)
            )
            heartbeat = select(WorkerHeartbeat.id).where(
                WorkerHeartbeat.worker_id.startswith(gap_worker)
            )
            audit = select(AuditEvent.id).where(
                AuditEvent.payload["activation"].astext == gap["attempt"]
            )
            if await session.scalar(select(probe.exists() | heartbeat.exists() | audit.exists())):
                raise ValueError(INVALID)

        payload = _synthesis_monitor_payload(
            hold,
            origin=node["clean_monitor_stop_hold"],
            source=UUID(previous),
            activation=UUID(identity),
            seal=seal,
        )
        payload.update(clean_payload_fields(parent, node["clean_monitor_stop"]))
        payload["parent_audit"] = parent_hash
        parent_hash = await _monitor_synthesis_event(
            session,
            account_id=account_id,
            action=_CLEAN_SYNTHESIS_AUDIT,
            payload=payload,
            worker=state.worker,
            after=previous_time,
            before=own_exit,
        )
        owners.append((state.worker, UUID(identity), own_exit))
        previous, previous_time = identity, own_exit
    parent = source["next_parent"]
    if (
        previous != str(attempt)
        or not isinstance(parent, dict)
        or parent.get("source_attempt") != previous
        or parent.get("root_digest") != lineage.ancestry.root_digest
        or parent.get("source_exit_ns") != (links[-1]["exit_ns"] if links else ns)
    ):
        raise ValueError(INVALID)
    state, _ = await _state(session, account_id, previous)
    if state.worker != worker:
        raise ValueError(INVALID)
    from nexus.paper.sec_capture_quiescence import require_no_capture_after_owner_exits

    await require_no_capture_after_owner_exits(session, account_id, tuple(owners))
    if abnormal_exit_hash is None:
        fields = clean_payload_fields(parent, clean_stop)
    else:
        fields = abnormal_payload_fields(
            parent,
            attempt=attempt,
            worker=worker,
            version=state.version,
            exited_at=exited_at,
            exit_hash=abnormal_exit_hash,
            clean_stop=clean_stop,
        )
    return (
        job_input_hash(
            {
                "direct_origin": direct_origin,
                "parent_audit": parent_hash,
                "closed_synthesis": hold.payload(),
                **fields,
            }
        ),
        seal,
        hold,
        parent_hash,
    )


def abnormal_payload_fields(
    parent: object,
    *,
    attempt: UUID,
    worker: str,
    version: str,
    exited_at: datetime,
    exit_hash: str,
    clean_stop: str | None,
) -> dict[str, object]:
    """Bind the real abnormal endpoint without manufacturing a clean stop."""
    if clean_stop is not None or not isinstance(parent, dict):
        raise ValueError(INVALID)
    # Validate the common parent structure; do not publish a clean-stop field.
    fields = clean_payload_fields(parent, exit_hash)
    if (
        parent["source_receipt"] != exit_hash
        or parent["source_attempt"] != str(attempt)
        or not worker.startswith(f"agent-paper-loop-{attempt}:manual:")
        or not version
        or exited_at.utcoffset() != UTC.utcoffset(exited_at)
    ):
        raise ValueError(INVALID)
    seconds, nanos = divmod(parent["source_exit_ns"], 1_000_000_000)
    expected = datetime.fromtimestamp(seconds, tz=UTC).replace(microsecond=nanos // 1000)
    if expected != exited_at:
        raise ValueError(INVALID)
    del fields["clean_stop"]
    return {
        **fields,
        "abnormal_exit_receipt": exit_hash,
        "source_attempt": str(attempt),
        "source_worker": worker,
        "source_version": version,
        "exited_at": exited_at.isoformat(),
    }
