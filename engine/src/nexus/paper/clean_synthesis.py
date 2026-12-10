"""Exact clean-stop edges for an already consumed SEC-only synthesis proof."""

import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.jobs.models import job_input_hash
from nexus.persistence.models.runtime import IdempotencyRecord, WorkerHeartbeat

if TYPE_CHECKING:
    from nexus.paper.host_probe_state import MonitorCleanSynthesis, MonitorOnlyState
    from nexus.paper.synthesis_usage_acceptance import MonitorSynthesisHold

INVALID = "HOST_READ_PROBE_STATE_INVALID"


def clean_payload_fields(parent: object, clean_stop: str | None) -> dict[str, object]:
    if not isinstance(parent, dict) or set(parent) != {
        "source_attempt",
        "source_receipt",
        "root_digest",
    }:
        raise ValueError(INVALID)
    if any(
        not isinstance(v, str) or re.fullmatch(r"[a-f0-9]{64}", v) is None
        for v in (parent["source_receipt"], parent["root_digest"], clean_stop)
    ):
        raise ValueError(INVALID)
    UUID(parent["source_attempt"])
    return {
        "synthesis_root": parent["root_digest"],
        "clean_stop": clean_stop,
        "parent_receipt": parent["source_receipt"],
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
    clean_stop: str,
) -> tuple[str, str, "MonitorSynthesisHold"]:
    from nexus.paper.host_probe_state import (
        _CLEAN_SYNTHESIS_AUDIT,
        _SYNTHESIS_MONITOR_AUDIT,
        _monitor_synthesis_event,
        _synthesis_monitor_payload,
        inspect_monitor_synthesis_successor,
    )

    source = lineage.source
    base = source["base_attempt"]
    links = source["links"]
    if not isinstance(base, dict) or not isinstance(links, list) or len(links) > 128:
        raise ValueError(INVALID)
    base_id = UUID(str(base["id"]))
    if base_id != lineage.ancestry.first_activation or lineage.ancestry.root_exit_hash is None:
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
    )
    parent_hash = await _monitor_synthesis_event(
        session,
        account_id=account_id,
        action=_SYNTHESIS_MONITOR_AUDIT,
        payload=_synthesis_monitor_payload(
            hold,
            origin=lineage.ancestry.root_origin,
            source=lineage.ancestry.root_attempt,
            activation=base_id,
            seal=seal,
        ),
        worker=base_state.worker,
        after=lineage.ancestry.root_exited_at,
        before=base_exit,
    )
    previous = str(base_id)
    previous_time = datetime.fromisoformat(base_state.recorded_at)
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
        if beat.migration_head != source_schema or beat.seen_at > exited_at:
            raise ValueError(INVALID)
        payload = _synthesis_monitor_payload(
            hold,
            origin=node["clean_monitor_stop_hold"],
            source=UUID(previous),
            activation=UUID(identity),
            seal=seal,
        )
        payload.update(clean_payload_fields(parent, node["clean_monitor_stop"]))
        parent_hash = await _monitor_synthesis_event(
            session,
            account_id=account_id,
            action=_CLEAN_SYNTHESIS_AUDIT,
            payload=payload,
            worker=state.worker,
            after=previous_time,
            before=exited_at,
        )
        previous, previous_time = identity, datetime.fromisoformat(state.recorded_at)
    parent = source["next_parent"]
    if (
        previous != str(attempt)
        or not isinstance(parent, dict)
        or parent.get("source_attempt") != previous
        or parent.get("root_digest") != lineage.ancestry.root_digest
    ):
        raise ValueError(INVALID)
    state, _ = await _state(session, account_id, previous)
    if state.worker != worker:
        raise ValueError(INVALID)
    fields = clean_payload_fields(parent, clean_stop)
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
    )
