"""Verify archived monitor exits for an existing prepared receipt.

The live recovery path keeps its own current-host and outbox requirements.
Only original archived workers, attempts and the receipt time are accepted here.
"""

from datetime import UTC, datetime
from typing import TYPE_CHECKING, NamedTuple
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.jobs.models import job_input_hash
from nexus.paper.host_probe_state import (
    _SYNTHESIS_MONITOR_AUDIT,
    _SYNTHESIS_SUCCESSOR_AUDIT,
    INVALID,
    SETTLED_SYNTHESIS_RELEASED_STAGE,
    ManualUnknownResearchHold,
    MonitorOnlyState,
    ProbeState,
    ResearchOnlyState,
    SettledSynthesisResearchHold,
    SynthesisTimeoutResearchHold,
    _archived_probe_state,
    _monitor_synthesis_event,
    _synthesis_monitor_payload,
    bind_monitor_synthesis_origin,
)
from nexus.persistence.models.runtime import WorkerHeartbeat

if TYPE_CHECKING:
    from nexus.paper.synthesis_usage_acceptance import MonitorSynthesisHold

_CLEAN_SYNTHESIS_AUDIT = "paper.host.monitor_only_clean_synthesis"


class MonitorSynthesisAncestry(NamedTuple):
    root_attempt: UUID
    root_worker: str
    root_version: str
    root_exited_at: datetime
    root_digest: str
    root_origin: str
    first_activation: UUID
    parent_digest: str
    parent_origin: str
    parent_source: UUID
    root_exit_hash: str | None = None
    clean_source: dict[str, object] | None = None


class MonitorCleanSynthesis(NamedTuple):
    ancestry: MonitorSynthesisAncestry
    source: dict[str, object]
    parent_hash: str | None = None


async def _monitor_only_origin_hash(
    session: AsyncSession,
    *,
    account_id: UUID,
    state: ProbeState | None,
    operation_id: UUID,
    worker: str,
    version: str,
    exited_at: datetime,
    source_schema: str | None = None,
    source_is_research: bool = False,
    source_seal: str | None = None,
    clean_stop_hash: str | None = None,
    source_exit_hash: str | None = None,
) -> str:
    """Read the old monitoring denial and its last heartbeat without granting recovery."""
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    if (
        await session.scalar(text("SELECT version_num FROM alembic_version"))
        != CURRENT_MIGRATION_HEAD
    ):
        raise ValueError(INVALID)
    from nexus.paper.sec_capture_quiescence import require_no_capture_after_owner_exits

    await require_no_capture_after_owner_exits(
        session, account_id, ((worker, operation_id, exited_at),)
    )
    if (
        not isinstance(state, ResearchOnlyState | MonitorOnlyState)
        or isinstance(state, ResearchOnlyState) != source_is_research
        or isinstance(state, ResearchOnlyState)
        and state.sealed_history != source_seal
        or state.operation_id != str(operation_id)
        or state.worker != worker
        or state.version != version
    ):
        raise ValueError(INVALID)
    if isinstance(state, ManualUnknownResearchHold):
        from nexus.paper.manual_unknown_hold import require_manual_hold_audit

        await require_manual_hold_audit(session, account_id, state)
    if isinstance(state, SynthesisTimeoutResearchHold):
        from nexus.paper.synthesis_live_hold import require_synthesis_hold_audit

        await require_synthesis_hold_audit(session, account_id, state)
    if isinstance(state, SettledSynthesisResearchHold):
        from nexus.paper.settled_synthesis_hold import require_settled_synthesis_wait

        await require_settled_synthesis_wait(session, account_id, state)
    if isinstance(state, ResearchOnlyState) and state.stage == SETTLED_SYNTHESIS_RELEASED_STAGE:
        from nexus.paper.settled_synthesis_hold import require_settled_synthesis_release

        await require_settled_synthesis_release(session, state)
    heartbeat = await session.scalar(
        select(WorkerHeartbeat)
        .where(
            WorkerHeartbeat.queue == "agent_paper",
            WorkerHeartbeat.worker_id == worker,
        )
        .execution_options(populate_existing=True)
    )
    now = await session.scalar(select(func.clock_timestamp()))
    if (
        heartbeat is None
        or not isinstance(now, datetime)
        or heartbeat.started_at != datetime.fromisoformat(state.started)
        or heartbeat.process_version != state.version
        or heartbeat.migration_head != (source_schema or CURRENT_MIGRATION_HEAD)
        or not heartbeat.started_at <= heartbeat.seen_at <= now
        or heartbeat.seen_at > exited_at
    ):
        raise ValueError(INVALID)
    from nexus.paper.sec_capture_close import exact_claim, has_pending_capture, read_capture_close
    from nexus.paper.sec_capture_quiescence import quiescences_for_origin

    claim = await exact_claim(session, account_id, heartbeat)
    closed_capture = None
    if claim is not None:
        closed_capture = await read_capture_close(
            session, claim, heartbeat, operation_id, exited_at, clean_stop_hash, now=now
        )
    capture_quiescences = (
        await quiescences_for_origin(
            session,
            account_id,
            started=heartbeat.started_at,
            until=exited_at,
            worker=worker,
        )
        if source_is_research and clean_stop_hash is None
        else ()
    )
    for original, close in capture_quiescences:
        evidence = close.payload.get("evidence")
        if (
            not isinstance(evidence, dict)
            or original.occurred_at > exited_at
            or close.occurred_at <= exited_at
            or evidence.get("source_attempt") != str(operation_id)
            or evidence.get("exit_at") != exited_at.astimezone(UTC).isoformat()
            or evidence.get("source_seal") != source_seal
            or source_exit_hash is None
            or evidence.get("exit_hash") != source_exit_hash
        ):
            raise ValueError(INVALID)
    outstanding_capture = await has_pending_capture(
        session,
        account_id,
        heartbeat.started_at,
        excluding=claim.event_hash if closed_capture is not None and claim else None,
        quiesced=tuple(original.event_hash for original, _ in capture_quiescences),
        until=exited_at,
        worker=worker,
    )
    if outstanding_capture is not False:
        raise ValueError(INVALID)
    return job_input_hash(
        {
            "denial": state.model_dump(mode="json"),
            "last_heartbeat": heartbeat.seen_at.astimezone(UTC).isoformat(),
            **(
                {"capture_quiescences": [close.event_hash for _, close in capture_quiescences]}
                if capture_quiescences
                else {}
            ),
            **(
                {
                    "capture_close": {
                        "id": str(closed_capture.id),
                        "hash": closed_capture.event_hash,
                        "claim": closed_capture.payload["claim_hash"],
                        "clean_stop": clean_stop_hash,
                    }
                }
                if closed_capture is not None
                else {}
            ),
        }
    )


async def inspect_research_exit_synthesis_hold(
    session: AsyncSession,
    *,
    account_id: UUID,
    worker: str,
    exited_at: datetime,
    proof_at: datetime,
) -> "MonitorSynthesisHold | None":
    from nexus.paper.synthesis_usage_acceptance import inspect_monitor_synthesis_hold

    source_started = await session.scalar(
        select(WorkerHeartbeat.started_at).where(
            WorkerHeartbeat.queue == "agent_paper", WorkerHeartbeat.worker_id == worker
        )
    )
    now = await session.scalar(select(func.clock_timestamp()))
    if (
        source_started is None
        or not isinstance(now, datetime)
        or not source_started <= exited_at <= now
    ):
        raise ValueError(INVALID)
    if not exited_at <= proof_at <= now:
        raise ValueError(INVALID)
    return await inspect_monitor_synthesis_hold(
        session,
        account_id=account_id,
        source_started=source_started,
        exited_at=exited_at,
        now=proof_at,
        historical_prepared=True,
    )


async def inspect_monitor_synthesis_successor(
    session: AsyncSession,
    *,
    account_id: UUID,
    worker: str,
    attempt: UUID,
    source_schema: str,
    ancestry: MonitorSynthesisAncestry,
    direct_origin: str,
    exited_at: datetime,
    proof_at: datetime,
) -> tuple[str, str, "MonitorSynthesisHold"]:
    if ancestry.clean_source is not None:
        from nexus.paper.clean_synthesis import inspect_clean_lineage

        source = ancestry.clean_source
        parent = source.get("next_parent")
        if not isinstance(parent, dict):
            raise ValueError(INVALID)
        result = await inspect_clean_lineage(
            session,
            account_id=account_id,
            lineage=MonitorCleanSynthesis(ancestry._replace(clean_source=None), source),
            attempt=attempt,
            worker=worker,
            source_schema=source_schema,
            exited_at=exited_at,
            direct_origin=direct_origin,
            clean_stop=None,
            abnormal_exit_hash=str(parent["source_receipt"]),
            proof_at=proof_at,
        )
        return result[0], result[1], result[2]
    root_state = await _archived_probe_state(session, account_id, ancestry.root_worker)
    beat = await session.scalar(
        select(WorkerHeartbeat)
        .where(
            WorkerHeartbeat.queue == "agent_paper",
            WorkerHeartbeat.worker_id == ancestry.root_worker,
        )
        .execution_options(populate_existing=True)
    )
    if (
        not isinstance(root_state, ResearchOnlyState)
        or beat is None
        or root_state.operation_id != str(ancestry.root_attempt)
        or beat.migration_head != source_schema
        or beat.process_version != ancestry.root_version
        or root_state.version != ancestry.root_version
        or beat.started_at != datetime.fromisoformat(root_state.started)
        or not beat.started_at <= beat.seen_at <= ancestry.root_exited_at < exited_at
    ):
        raise ValueError(INVALID)
    hold = await inspect_research_exit_synthesis_hold(
        session,
        account_id=account_id,
        worker=ancestry.root_worker,
        exited_at=ancestry.root_exited_at,
        proof_at=proof_at,
    )
    if ancestry.root_exit_hash is None:
        raise ValueError(INVALID)
    else:
        root_origin = await _monitor_only_origin_hash(
            session,
            state=root_state,
            account_id=account_id,
            operation_id=ancestry.root_attempt,
            worker=ancestry.root_worker,
            version=ancestry.root_version,
            exited_at=ancestry.root_exited_at,
            source_schema=source_schema,
            source_is_research=True,
            source_seal=root_state.sealed_history,
            source_exit_hash=ancestry.root_exit_hash,
        )
    if hold is None or bind_monitor_synthesis_origin(root_origin, hold) != ancestry.root_origin:
        raise ValueError(INVALID)
    seal = root_state.sealed_history
    root_event = await _monitor_synthesis_event(
        session,
        account_id=account_id,
        action=_SYNTHESIS_MONITOR_AUDIT,
        payload=_synthesis_monitor_payload(
            hold,
            origin=ancestry.root_origin,
            source=ancestry.root_attempt,
            activation=ancestry.first_activation,
            seal=seal,
        ),
        worker=worker if attempt == ancestry.first_activation else None,
        after=ancestry.root_exited_at,
        before=exited_at,
    )
    parent_event = root_event
    if attempt != ancestry.first_activation:
        parent_event = await _monitor_synthesis_event(
            session,
            account_id=account_id,
            action=_SYNTHESIS_SUCCESSOR_AUDIT,
            payload=_synthesis_monitor_payload(
                hold,
                origin=ancestry.parent_origin,
                source=ancestry.parent_source,
                activation=attempt,
                seal=seal,
                root_digest=ancestry.root_digest,
            ),
            worker=worker,
            after=ancestry.root_exited_at,
            before=exited_at,
        )
    digest = job_input_hash(
        {
            "direct_origin": direct_origin,
            "exited_at": exited_at.astimezone(UTC).isoformat(),
            "parent_proof": ancestry.parent_digest,
            "parent_activation_audit": parent_event,
            "root_proof": ancestry.root_digest,
            "first_activation_audit": root_event,
            "closed_synthesis": hold.payload(),
        }
    )
    return digest, seal, hold


async def inspect_clean_monitor_synthesis(
    session: AsyncSession,
    *,
    account_id: UUID,
    lineage: MonitorCleanSynthesis,
    attempt: UUID,
    worker: str,
    source_schema: str,
    exited_at: datetime,
    direct_origin: str,
    clean_stop: str,
    proof_at: datetime,
) -> tuple[str, str, "MonitorSynthesisHold", str]:
    """Recheck the immutable root once, and every actually consumed clean edge."""
    from nexus.paper.clean_synthesis import inspect_clean_lineage

    return await inspect_clean_lineage(
        session,
        account_id=account_id,
        lineage=lineage,
        attempt=attempt,
        worker=worker,
        source_schema=source_schema,
        exited_at=exited_at,
        direct_origin=direct_origin,
        clean_stop=clean_stop,
        proof_at=proof_at,
    )
