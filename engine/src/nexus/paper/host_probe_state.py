"""Host intake state, ordered with admissions by the existing account transaction lock."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Literal, NamedTuple, TypedDict
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import func, select, text, true, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.selectable import Exists

from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.ops.heartbeat_diagnostics import FirstPulsePhase, FirstPulseTrace
from nexus.ops.pending_probe import (
    STAGES,
    PauseCheck,
    PauseWritePhase,
    ReadProbeDeadline,
    ReadProbeSaturation,
    mark_pause_write,
    pause_diagnostic,
)
from nexus.paper.manual_host_exit import valid_host_exit
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord, WorkerHeartbeat

if TYPE_CHECKING:
    from nexus.ops.split_process import Supervisor
    from nexus.paper.manual_request import RecoveryHistoryReadback
    from nexus.paper.synthesis_usage_acceptance import MonitorSynthesisHold


class _MonitorHistoryOptions(TypedDict, total=False):
    _sdk_exit: "MonitorReplacement"
    _monitor_stopped_manual_execution: bool
    _monitor_synthesis_run: UUID
    _batch_research_history: bool
    _recovery_history: "RecoveryHistoryReadback"


ROUTE = "agent-paper-host-read-probe-v1"
SCHEMA = "host_read_probe_v1"
DENY_SCHEMA = "host_read_probe_deny_v1"
MONITOR_SCHEMA = "host_monitor_only_v1"
RESEARCH_SCHEMA = "host_research_only_v1"
ASTRA_SCHEMA = "host_astra_admission_v1"
MANUAL_UNKNOWN_SCHEMA = "host_manual_unknown_hold_v1"
SYNTHESIS_TIMEOUT_SCHEMA = "host_research_synth_timeout_v1"
SETTLED_SYNTHESIS_SCHEMA = "host_research_synth_settled_v1"
SETTLED_SYNTHESIS_REASON = "PORTFOLIO_SYNTHESIS_SETTLED_OUTPUT_FAILED"
SETTLED_SYNTHESIS_RELEASED_STAGE = "settled_synthesis_released"
BARK_HOLD_ROUTE = "agent-paper-bark-hold-v1"
_SYNTHESIS_MONITOR_AUDIT = "paper.host.monitor_only_closed_synthesis"
_CLEAN_SYNTHESIS_AUDIT = "paper.host.monitor_only_clean_synthesis"
_SYNTHESIS_SUCCESSOR_AUDIT = "paper.host.monitor_only_synthesis_successor"
MONITOR_REASON: Literal["RESEARCH_SETTLEMENT_HOLD"] = "RESEARCH_SETTLEMENT_HOLD"
DENY_REASON: Literal["READ_PROBE_PAUSE_UNCONFIRMED"] = "READ_PROBE_PAUSE_UNCONFIRMED"
SATURATION_REASON = "READ_PROBE_OBJECT_SATURATED"
_SATURATION_AUDIT = "research.monitor.pending_read_saturated"
INVALID = "HOST_READ_PROBE_STATE_INVALID"
PAUSED = "MANUAL_HOST_NOT_READY"
_PAUSE_PRIMARY_WRITE_SECONDS = 5


class HostSendBlocked(ValueError):
    """No new external call was authorized by the host's send boundary."""


class HostSendHeld(HostSendBlocked):
    def __init__(self, account_id: UUID, state: "ProbeState") -> None:
        super().__init__(PAUSED)
        self.account_id = account_id
        self.state_hash = job_input_hash(state.model_dump(mode="json"))
        self.sequence = state.total


_SEND_SCOPE = "agent-paper-host-send:"
BARK_SEND_SCOPE = "agent-paper-bark-send"


class ProbeState(BaseModel):
    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")
    worker: str
    started: str
    version: str
    consecutive: int = Field(ge=0)
    total: int = Field(ge=0)
    stage: str
    stage_ms: int = Field(ge=0)
    elapsed_ms: int = Field(ge=0)
    reason: str


class DeniedProbeState(ProbeState):
    reason: Literal["READ_PROBE_PAUSE_UNCONFIRMED"]
    operation_id: str
    recorded_at: str
    prior_hash: str | None = Field(pattern=r"^[a-f0-9]{64}$")
    pause_outcome: Literal["rejected", "commit_unknown"]
    admitting: Literal[False]


class MonitorOnlyState(ProbeState):
    reason: Literal["RESEARCH_SETTLEMENT_HOLD"]
    operation_id: str
    recorded_at: str
    admitting: Literal[False]


class ResearchOnlyState(ProbeState):
    """An activation can admit native research while every Bark boundary remains closed."""

    # Old readers forbid extra fields. Never omit this from a split activation.
    split_identity: str | None = Field(
        default=None, pattern=r"^[a-f0-9]{64}$", exclude_if=lambda v: v is None
    )
    operation_id: str
    recorded_at: str
    clean_stop: str = Field(pattern=r"^[a-f0-9]{64}$")
    source_hold: str = Field(pattern=r"^[a-f0-9]{64}$")
    sealed_history: str = Field(pattern=r"^[a-f0-9]{64}$")
    notifications_allowed: Literal[False]
    pause_outcome: Literal["rejected", "commit_unknown"] | None = None


class AstraIntakeHold(ResearchOnlyState):
    """Block all research. A worker loss says nothing about an outstanding submission."""

    stage: Literal["astra_admission"]
    reason: Literal[
        "ASTRA_NO_RELOAD_UNCONFIRMED",
        "ASTRA_SUBSCRIPTION_UNCONFIRMED",
        "RESEARCH_PROCESS_UNAVAILABLE",
    ]
    held_at: str
    next_slot_only: bool
    prior: ResearchOnlyState


class SaturatedResearchOnlyState(ResearchOnlyState):
    reason: Literal["READ_PROBE_OBJECT_SATURATED"]
    stage: Literal["independent_proof"]
    saturation_probe_id: str


class ManualUnknownResearchHold(ResearchOnlyState):
    reason: Literal["MANUAL_RESEARCH_CLOSED_UNKNOWN"]
    stage: Literal["manual_unknown"]
    request_id: str
    proof_hash: str = Field(pattern=r"^[a-f0-9]{64}$")


class SynthesisTimeoutResearchHold(ResearchOnlyState):
    reason: Literal["PORTFOLIO_SYNTHESIS_CLOSED_TIMEOUT"]
    stage: Literal["synthesis_timeout"]
    phase: Literal["waiting", "sec_ready"]
    cycle_id: str
    run_id: str
    job_id: str
    transport_finished_at: str
    lease_expires_at: str
    proof_hash: str = Field(pattern=r"^[a-f0-9]{64}$")


class SettledSynthesisResearchHold(ResearchOnlyState):
    reason: Literal["PORTFOLIO_SYNTHESIS_SETTLED_OUTPUT_FAILED"]
    stage: Literal["settled_synthesis_lease"]
    cycle_id: str
    lease_expires_at: str
    proof_hash: str = Field(pattern=r"^[a-f0-9]{64}$")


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


class MonitorReplacement(NamedTuple):
    attempt: UUID
    worker: str
    version: str
    digest: str
    source_schema: str | None = None
    exited_at: datetime | None = None
    sealed_history: str | None = None
    clean_stop: str | None = None
    source_is_research: bool = False
    synthesis_hold: "MonitorSynthesisHold | None" = None
    synthesis_ancestry: MonitorSynthesisAncestry | None = None
    sealed_monitor_exit: bool = False
    source_exit_hash: str | None = None
    clean_synthesis: MonitorCleanSynthesis | None = None
    unpublished_monitor: tuple[UUID, datetime] | None = None
    sdk_parent: "MonitorReplacement | None" = None
    unpublished_pair: tuple[tuple[UUID, datetime], tuple[UUID, datetime]] | None = None
    idle_split: dict[str, object] | None = None
    interrupted: MonitorSynthesisAncestry | None = None

    idle_successor: dict[str, str] | None = None
    idle_workers: str | None = None
    sealed_exit_lineage_digest: str | None = None

    def sdk_loss_source(self, settings: object) -> "MonitorReplacement | None":
        """Preserve the original SDK execution identity across one sealed monitor exit."""
        if self.idle_successor is not None:
            if (
                self.sdk_parent is None
                or self.sdk_parent.idle_split is None
                or self.sdk_parent.idle_successor is not None
                or self.idle_split is not None
                or self.interrupted is not None
                or self.unpublished_pair is not None
                or not self.allows_proven_natural_monitor_holds
                or not self.sdk_parent.sdk_research_exit(settings)
            ):
                raise ValueError(INVALID)
            # The published monitor is the stopped source. Its parent was idle,
            # so neither identity is eligible for an SDK execution-loss exception.
            return self
        if self.sdk_parent is None:
            return self if self.sdk_research_exit(settings) else None
        if self.sdk_parent.idle_split is not None:
            raise ValueError(INVALID)
        if not self.allows_proven_natural_monitor_holds or not self.sdk_parent.sdk_research_exit(
            settings
        ):
            raise ValueError(INVALID)
        return self.sdk_parent

    def sdk_research_exit(self, settings: object) -> bool:
        from nexus.ops.astra_subscription import sdk_configured
        from nexus.settings import EngineSettings

        return (
            self.source_is_research
            and self.sdk_parent is None
            and self.allows_proven_natural_monitor_holds
            and self.source_schema == "0162_sdk_astra_budget"
            and self.unpublished_monitor is None
            and not self.sealed_monitor_exit
            and isinstance(settings, EngineSettings)
            and sdk_configured(settings)
        )

    @property
    def clean_research_return(self) -> bool:
        """Select transaction-local input reuse only. Never confer admission or release a hold."""
        from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

        return (
            self.source_is_research is True
            and self.source_schema == CURRENT_MIGRATION_HEAD
            and self.clean_stop is not None
            and self.exited_at is not None
            and self.sealed_history is not None
            and self.source_exit_hash is None
            and not self.sealed_monitor_exit
            and self.unpublished_monitor is None
            and self.synthesis_hold is None
            and self.synthesis_ancestry is None
            and self.clean_synthesis is None
        )

    @property
    def allows_proven_natural_monitor_holds(self) -> bool:
        """Retain proven holds through research exit or verified monitor succession."""
        if self.sdk_parent is not None:
            parent = self.sdk_parent
            return (
                self.sealed_monitor_exit
                and not self.source_is_research
                and self.source_schema == parent.source_schema == "0162_sdk_astra_budget"
                and self.clean_stop is self.source_exit_hash is self.unpublished_monitor is None
                and self.synthesis_hold is self.synthesis_ancestry is self.clean_synthesis is None
                and self.exited_at is not None
                and parent.exited_at is not None
                and parent.exited_at < self.exited_at
                and self.attempt != parent.attempt
                and parent.sdk_parent is None
                and parent.source_is_research
                and parent.sealed_history == self.sealed_history
                and parent.allows_proven_natural_monitor_holds
            )
        return (
            self.exited_at is not None
            and self.sealed_history is not None
            and self.synthesis_hold is None
            and self.synthesis_ancestry is None
            and self.clean_synthesis is None
            and (
                (
                    self.source_is_research
                    and self.clean_stop is None
                    and self.source_exit_hash is not None
                )
                or (not self.source_is_research and self.clean_stop is not None)
            )
        )


def _sealed_exit_snapshot(replacement: MonitorReplacement | None, *, research_only: bool) -> bool:
    """An already published, sealed monitor exit can share one read snapshot."""
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    return (
        not research_only
        and replacement is not None
        and replacement.sealed_monitor_exit
        and not replacement.source_is_research
        and replacement.source_schema == CURRENT_MIGRATION_HEAD
        and replacement.exited_at is not None
        and replacement.sealed_history is not None
        and replacement.clean_stop is None
        and replacement.source_exit_hash is None
        and replacement.synthesis_hold is None
        and replacement.synthesis_ancestry is None
        and replacement.clean_synthesis is None
        and replacement.unpublished_monitor is None
    )


def _actor(account_id: UUID) -> str:
    return f"host-read-probe:{account_id}"


def _identity(worker: str, started: datetime, version: str) -> dict[str, str]:
    return {"worker": worker, "started": started.astimezone(UTC).isoformat(), "version": version}


def _validated(record: IdempotencyRecord) -> ProbeState:
    try:
        if record.schema_version == SCHEMA:
            state = ProbeState.model_validate(record.response_payload)
        elif record.schema_version == DENY_SCHEMA:
            state = DeniedProbeState.model_validate(record.response_payload)
            if (
                state.consecutive == 0
                or str(UUID(state.operation_id)) != state.operation_id
                or datetime.fromisoformat(state.recorded_at).utcoffset() != timedelta()
                or datetime.fromisoformat(state.recorded_at) < datetime.fromisoformat(state.started)
                or record.response_payload.get("admitting") is not False
            ):
                raise ValueError(INVALID)
        elif record.schema_version == MONITOR_SCHEMA:
            state = MonitorOnlyState.model_validate(record.response_payload)
            if (
                state.consecutive != 1
                or state.total != 1
                or state.stage != "monitor_only_startup"
                or str(UUID(state.operation_id)) != state.operation_id
                or not state.worker.startswith(f"agent-paper-loop-{state.operation_id}:manual:")
                or datetime.fromisoformat(state.recorded_at).utcoffset() != timedelta()
                or datetime.fromisoformat(state.recorded_at) < datetime.fromisoformat(state.started)
                or record.response_payload.get("admitting") is not False
            ):
                raise ValueError(INVALID)
        elif record.schema_version == MANUAL_UNKNOWN_SCHEMA:
            state = ManualUnknownResearchHold.model_validate(record.response_payload)
            recorded = datetime.fromisoformat(state.recorded_at)
            if (
                state.consecutive != 1
                or state.pause_outcome is not None
                or any(
                    str(UUID(value)) != value for value in (state.operation_id, state.request_id)
                )
                or not state.worker.startswith(f"agent-paper-loop-{state.operation_id}:manual:")
                or recorded.utcoffset() != timedelta()
                or recorded < datetime.fromisoformat(state.started)
            ):
                raise ValueError(INVALID)
        elif record.schema_version == SYNTHESIS_TIMEOUT_SCHEMA:
            state = SynthesisTimeoutResearchHold.model_validate(record.response_payload)
            finished = datetime.fromisoformat(state.transport_finished_at)
            expiry = datetime.fromisoformat(state.lease_expires_at)
            recorded = datetime.fromisoformat(state.recorded_at)
            if (
                state.consecutive != 1
                or state.pause_outcome is not None
                or any(
                    str(UUID(value)) != value
                    for value in (state.operation_id, state.cycle_id, state.run_id, state.job_id)
                )
                or not state.worker.startswith(f"agent-paper-loop-{state.operation_id}:manual:")
                or any(value.utcoffset() != timedelta() for value in (recorded, finished, expiry))
                or not datetime.fromisoformat(state.started) <= finished <= recorded
                or state.phase == "sec_ready"
                and expiry > recorded
            ):
                raise ValueError(INVALID)
        elif record.schema_version == SETTLED_SYNTHESIS_SCHEMA:
            state = SettledSynthesisResearchHold.model_validate(record.response_payload)
            recorded = datetime.fromisoformat(state.recorded_at)
            expires = datetime.fromisoformat(state.lease_expires_at)
            if (
                state.consecutive != 1
                or state.pause_outcome is not None
                or any(str(UUID(value)) != value for value in (state.operation_id, state.cycle_id))
                or not state.worker.startswith(f"agent-paper-loop-{state.operation_id}:manual:")
                or any(value.utcoffset() != timedelta() for value in (recorded, expires))
                or not datetime.fromisoformat(state.started) <= recorded < expires
            ):
                raise ValueError(INVALID)
        elif record.schema_version in (RESEARCH_SCHEMA, ASTRA_SCHEMA):
            if record.schema_version == ASTRA_SCHEMA:
                state = AstraIntakeHold.model_validate(record.response_payload)
                parent = state.prior
                held_at = datetime.fromisoformat(state.held_at)
                if (
                    state.consecutive != 1
                    or (
                        state.reason == "RESEARCH_PROCESS_UNAVAILABLE"
                        and (state.split_identity is None or state.next_slot_only)
                    )
                    or parent.consecutive
                    or parent.pause_outcome is not None
                    or state.total != parent.total + 1
                    or parent.stage == "astra_admission"
                    or held_at.utcoffset() != timedelta()
                    or held_at < datetime.fromisoformat(parent.recorded_at)
                    or state.model_dump(
                        exclude={
                            "prior",
                            "held_at",
                            "next_slot_only",
                            "stage",
                            "reason",
                            "total",
                            "consecutive",
                        }
                    )
                    != parent.model_dump(exclude={"stage", "reason", "total", "consecutive"})
                    or _validated(
                        IdempotencyRecord(
                            actor_id=record.actor_id,
                            idempotency_key=record.idempotency_key,
                            request_hash=record.request_hash,
                            schema_version=RESEARCH_SCHEMA,
                            response_payload=parent.model_dump(),
                        )
                    )
                    != parent
                ):
                    raise ValueError(INVALID)
            elif record.response_payload.get("reason") == SATURATION_REASON:
                state = SaturatedResearchOnlyState.model_validate(record.response_payload)
                if (
                    state.consecutive != 1
                    or state.pause_outcome is not None
                    or str(UUID(state.saturation_probe_id)) != state.saturation_probe_id
                ):
                    raise ValueError(INVALID)
            else:
                state = ResearchOnlyState.model_validate(record.response_payload)
            if (
                str(UUID(state.operation_id)) != state.operation_id
                or not state.worker.startswith(f"agent-paper-loop-{state.operation_id}:manual:")
                or datetime.fromisoformat(state.recorded_at).utcoffset() != timedelta()
                or datetime.fromisoformat(state.recorded_at) < datetime.fromisoformat(state.started)
                or record.response_payload.get("notifications_allowed") is not False
                or (
                    state.stage == "research_only_startup"
                    and (state.consecutive or state.total or state.reason != "RESEARCH_ONLY_ACTIVE")
                )
                or (
                    state.stage == SETTLED_SYNTHESIS_RELEASED_STAGE
                    and (
                        state.consecutive != 0
                        or state.total < 2
                        or state.pause_outcome is not None
                        or state.reason != SETTLED_SYNTHESIS_REASON
                    )
                )
                or (
                    state.pause_outcome is None
                    and state.stage in STAGES
                    and state.reason != "READ_PROBE_DEADLINE"
                    and not isinstance(state, SaturatedResearchOnlyState)
                )
                or (
                    state.pause_outcome is not None
                    and (
                        state.stage not in STAGES
                        or state.consecutive == 0
                        or state.reason != DENY_REASON
                    )
                )
            ):
                raise ValueError(INVALID)
        else:
            raise ValueError(INVALID)
    except (TypeError, ValueError):
        raise ValueError(INVALID) from None
    if (
        state.worker != record.idempotency_key
        or (
            record.schema_version
            not in {
                MONITOR_SCHEMA,
                MANUAL_UNKNOWN_SCHEMA,
                SYNTHESIS_TIMEOUT_SCHEMA,
                SETTLED_SYNTHESIS_SCHEMA,
            }
            and state.stage not in STAGES
            and not (
                (
                    record.schema_version == RESEARCH_SCHEMA
                    and state.stage in {"research_only_startup", SETTLED_SYNTHESIS_RELEASED_STAGE}
                )
                or (record.schema_version == ASTRA_SCHEMA and isinstance(state, AstraIntakeHold))
            )
        )
        or (record.schema_version == SCHEMA and state.reason != "READ_PROBE_DEADLINE")
        or state.total < state.consecutive
        or state.stage_ms > state.elapsed_ms
        or record.request_hash
        != job_input_hash(
            {"actor": record.actor_id, **state.model_dump(include={"worker", "started", "version"})}
        )
    ):
        raise ValueError(INVALID)
    return state


async def latest_probe_state(session: AsyncSession, account_id: UUID) -> ProbeState | None:
    row = await session.scalar(
        select(IdempotencyRecord)
        .where(IdempotencyRecord.actor_id == _actor(account_id), IdempotencyRecord.route == ROUTE)
        .order_by(IdempotencyRecord.created_at.desc(), IdempotencyRecord.id.desc())
        .limit(1)
        .execution_options(populate_existing=True)
    )
    return None if row is None else _validated(row)


async def monitor_only_origin_hash(
    session: AsyncSession,
    *,
    account_id: UUID,
    operation_id: UUID,
    worker: str,
    version: str,
    exited_at: datetime | None = None,
    source_schema: str | None = None,
    source_is_research: bool = False,
    source_seal: str | None = None,
    source_bark_seal: str | None = None,
    clean_stop_hash: str | None = None,
    source_exit_hash: str | None = None,
) -> str:
    return await _monitor_only_origin_hash(
        session,
        account_id=account_id,
        state=await latest_probe_state(session, account_id),
        operation_id=operation_id,
        worker=worker,
        version=version,
        exited_at=exited_at,
        source_schema=source_schema,
        source_is_research=source_is_research,
        source_seal=source_seal,
        source_bark_seal=source_bark_seal,
        clean_stop_hash=clean_stop_hash,
        source_exit_hash=source_exit_hash,
    )


async def _monitor_only_origin_hash(
    session: AsyncSession,
    *,
    account_id: UUID,
    state: ProbeState | None,
    operation_id: UUID,
    worker: str,
    version: str,
    exited_at: datetime | None = None,
    source_schema: str | None = None,
    source_is_research: bool = False,
    source_seal: str | None = None,
    source_bark_seal: str | None = None,
    clean_stop_hash: str | None = None,
    source_exit_hash: str | None = None,
    historical: bool = False,
) -> str:
    """Read the old monitoring denial and its last heartbeat without granting recovery."""
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    if (
        await session.scalar(text("SELECT version_num FROM alembic_version"))
        != CURRENT_MIGRATION_HEAD
    ):
        raise ValueError(INVALID)
    if historical and exited_at is None:
        raise ValueError(INVALID)
    if historical:
        from nexus.paper.sec_capture_quiescence import require_no_capture_after_owner_exits

        assert exited_at is not None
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
    origin = state.prior if isinstance(state, AstraIntakeHold) else state
    if isinstance(state, ResearchOnlyState) and origin.stage == SETTLED_SYNTHESIS_RELEASED_STAGE:
        from nexus.paper.settled_synthesis_hold import require_settled_synthesis_release

        await require_settled_synthesis_release(session, state)
    heartbeat = await session.scalar(
        select(WorkerHeartbeat).where(
            WorkerHeartbeat.queue == "agent_paper",
            WorkerHeartbeat.worker_id == worker,
        )
    )
    now = await session.scalar(select(func.clock_timestamp()))
    if (
        heartbeat is None
        or not isinstance(now, datetime)
        or heartbeat.started_at != datetime.fromisoformat(state.started)
        or heartbeat.process_version != state.version
        or heartbeat.migration_head != (source_schema or CURRENT_MIGRATION_HEAD)
        or not heartbeat.started_at <= heartbeat.seen_at <= now
        or exited_at is not None
        and heartbeat.seen_at > exited_at
    ):
        raise ValueError(INVALID)
    source_hold = None
    if source_bark_seal is not None:
        if not isinstance(state, MonitorOnlyState) or exited_at is None:
            raise ValueError(INVALID)
        source_hold = await monitor_activation_bark_hold(session, account_id, state)
        if (
            source_hold is None
            or source_hold.response_payload.get("seal") != source_bark_seal
            or not heartbeat.started_at <= source_hold.created_at <= exited_at
        ):
            raise ValueError(INVALID)
    from nexus.paper.sec_capture_close import exact_claim, has_pending_capture, read_capture_close
    from nexus.paper.sec_capture_quiescence import quiescences_for_origin

    if clean_stop_hash is not None and source_exit_hash is not None:
        raise ValueError(INVALID)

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
            until=exited_at if historical else None,
            worker=worker if historical else None,
        )
        if source_is_research and exited_at is not None
        else ()
    )
    # A normal exit is witnessed by the existing clean stop, never an
    # abnormal-exit receipt. Only a projected capture by this exact host qualifies.
    if capture_quiescences and clean_stop_hash is not None:
        from nexus.paper.sec_capture_quiescence import require_no_capture_after_owner_exits

        if type(state) is not ResearchOnlyState or state.pause_outcome or exited_at is None:
            raise ValueError(INVALID)
        await require_no_capture_after_owner_exits(
            session, account_id, ((worker, operation_id, exited_at),)
        )
    exit_digest = clean_stop_hash if clean_stop_hash is not None else source_exit_hash
    for original, close in capture_quiescences:
        evidence = close.payload.get("evidence")
        if (
            not isinstance(evidence, dict)
            or exited_at is None
            or original.occurred_at > exited_at
            or close.occurred_at <= exited_at
            or evidence.get("source_attempt") != str(operation_id)
            or evidence.get("exit_at") != exited_at.astimezone(UTC).isoformat()
            or evidence.get("source_seal") != source_seal
            or exit_digest is None
            or evidence.get("exit_hash") != exit_digest
            or clean_stop_hash is not None
            and (
                "check_id" not in evidence
                or evidence.get("producer")
                != {
                    "activation": str(operation_id),
                    "worker": worker,
                    "started_at": state.started,
                    "process_version": version,
                }
            )
        ):
            raise ValueError(INVALID)
    outstanding_capture = await has_pending_capture(
        session,
        account_id,
        heartbeat.started_at,
        excluding=claim.event_hash if closed_capture is not None and claim else None,
        quiesced=tuple(original.event_hash for original, _ in capture_quiescences),
        until=exited_at if historical else None,
        worker=worker if historical else None,
    )
    if (
        outstanding_capture is not False
        or not historical
        and await session.scalar(
            text(
                "SELECT EXISTS (SELECT FROM outbox_delivery_attempts WHERE outcome = 'delivering')"
            )
        )
        is not False
    ):
        raise ValueError(INVALID)
    return job_input_hash(
        {
            "denial": state.model_dump(mode="json"),
            "last_heartbeat": heartbeat.seen_at.astimezone(UTC).isoformat(),
            **(
                {"source_bark_hold": {"id": str(source_hold.id), "hash": source_hold.request_hash}}
                if source_hold is not None
                else {}
            ),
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
    proof_at: datetime | None = None,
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
    if proof_at is not None:
        if not exited_at <= proof_at <= now:
            raise ValueError(INVALID)
        now = proof_at
    return await inspect_monitor_synthesis_hold(
        session, account_id=account_id, source_started=source_started, exited_at=exited_at, now=now
    )


def sealed_monitor_exit_origin(
    origin: str, *, seal: str, exited_at: datetime, lineage_digest: str | None = None
) -> str:
    return job_input_hash(
        {
            "monitor_origin": origin,
            "seal": seal,
            "exit_at": exited_at.astimezone(UTC).isoformat(),
            **({"sealed_exit_lineage": lineage_digest} if lineage_digest is not None else {}),
        }
    )


def bind_monitor_synthesis_origin(origin: str, hold: "MonitorSynthesisHold | None") -> str:
    if hold is None:
        return origin
    return job_input_hash({"monitor_origin": origin, "closed_synthesis": hold.payload()})


async def _monitor_synthesis_event(
    session: AsyncSession,
    *,
    account_id: UUID,
    action: str,
    payload: dict[str, object],
    worker: str | None = None,
    after: datetime | None = None,
    before: datetime | None = None,
) -> str:
    events = (
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.action == action,
                AuditEvent.payload["activation"].astext == payload["activation"],
            )
            .limit(2)
            .execution_options(populate_existing=True)
        )
    ).all()
    if len(events) != 1:
        raise ValueError(INVALID)
    event = events[0]
    now = await session.scalar(select(func.clock_timestamp()))
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=event.event_seq,
            occurred_at=event.occurred_at,
            actor_id=event.actor_id,
            action=event.action,
            schema_version=event.schema_version,
            payload=event.payload,
        )
    )
    previous = await session.scalar(
        select(AuditEvent.event_hash).where(
            AuditEvent.event_seq == event.event_seq - 1,
        )
    )
    if (
        not isinstance(now, datetime)
        or event.occurred_at > now
        or after is not None
        and event.occurred_at <= after
        or before is not None
        and event.occurred_at > before
        or event.actor_id != _actor(account_id)
        or event.schema_version != MONITOR_SCHEMA
        or event.payload != payload
        or event.chain_version != "audit_jcs_sha256_v1"
        or event.canonical_event != canonical
        or event.previous_hash != ("0" * 64 if event.event_seq == 1 else previous)
        or event.event_hash != audit_event_hash(event.previous_hash, canonical)
    ):
        raise ValueError(INVALID)
    if worker is not None:
        state = await _archived_probe_state(session, account_id, worker)
        if (
            not isinstance(state, MonitorOnlyState)
            or state.operation_id != payload["activation"]
            or datetime.fromisoformat(state.recorded_at) != event.occurred_at
            or (hold := await monitor_activation_bark_hold(session, account_id, state)) is None
            or hold.response_payload["seal"] != payload["sealed_history"]
        ):
            raise ValueError(INVALID)
    return event.event_hash


async def _archived_probe_state(
    session: AsyncSession,
    account_id: UUID,
    worker: str,
) -> ProbeState:
    record = await session.scalar(
        select(IdempotencyRecord)
        .where(
            IdempotencyRecord.actor_id == _actor(account_id),
            IdempotencyRecord.route == ROUTE,
            IdempotencyRecord.idempotency_key == worker,
        )
        .execution_options(populate_existing=True)
    )
    if record is None:
        raise ValueError(INVALID)
    return _validated(record)


def _synthesis_monitor_payload(
    hold: "MonitorSynthesisHold",
    *,
    origin: str,
    source: UUID,
    activation: UUID,
    seal: str,
    root_digest: str | None = None,
) -> dict[str, object]:
    return {
        **hold.payload(),
        "origin": origin,
        "source_attempt": str(source),
        "sealed_history": seal,
        "activation": str(activation),
        "paid_dispatch_allowed": False,
        "notifications_allowed": False,
        **({"synthesis_root": root_digest} if root_digest is not None else {}),
    }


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
    historical: bool = False,
    proof_at: datetime | None = None,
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
            historical=historical,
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
    root_origin = job_input_hash(
        {
            "denial": root_state.model_dump(mode="json"),
            "last_heartbeat": beat.seen_at.astimezone(UTC).isoformat(),
        }
    )
    if ancestry.root_exit_hash is not None:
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
            historical=historical,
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
    historical: bool = False,
    proof_at: datetime | None = None,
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
        historical=historical,
        proof_at=proof_at,
    )


async def require_host_admitting(session: AsyncSession, account_id: UUID) -> ProbeState | None:
    from nexus.ops.split_process import check_child_intake

    state = await _require_admitting(session, account_id, capture=False)
    check_child_intake(state.split_identity if isinstance(state, ResearchOnlyState) else None)
    return state


async def require_observation_host(session: AsyncSession, account_id: UUID) -> ProbeState | None:
    """Only for price, disclosure and existing plan scans. Never claim research here."""
    return await _require_admitting(session, account_id, capture=True)


async def _require_admitting(
    session: AsyncSession, account_id: UUID, *, capture: bool
) -> ProbeState | None:
    """Caller holds the same account lock as publication, or is a read-only projection."""
    isolation, readonly = (
        await session.execute(
            text(
                "SELECT current_setting('transaction_isolation'), "
                "current_setting('transaction_read_only')"
            )
        )
    ).one()
    if readonly != "on":
        if isolation != "read committed":
            raise ValueError(INVALID)
        await lock_portfolio_account(session, account_id)
    state = await latest_probe_state(session, account_id)
    if (
        state is not None
        and state.consecutive
        and not (capture and isinstance(state, AstraIntakeHold))
    ):
        raise ValueError(PAUSED)
    if isinstance(state, ResearchOnlyState):
        await verify_research_only_binding(session, state)
    return state


async def require_host_send(
    session: AsyncSession, account_id: UUID, *, native_research: bool = False
) -> None:
    """Retain a shared hold through send submission without the portfolio lock."""
    await _host_send_fence(session, account_id)
    await check_host_send_state(session, account_id, native_research=native_research)


async def _host_send_fence(session: AsyncSession, account_id: UUID) -> None:
    if (
        await session.scalar(text("SHOW transaction_isolation")) != "read committed"
        or await session.scalar(
            text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:scope, 0))"),
            {"scope": _SEND_SCOPE + str(account_id)},
        )
        is not True
    ):
        raise HostSendBlocked(INVALID)


def split_admission_paused(state: ProbeState) -> bool:
    return (
        type(state) is AstraIntakeHold
        and state.split_identity is not None
        and state.reason in {"ASTRA_NO_RELOAD_UNCONFIRMED", "ASTRA_SUBSCRIPTION_UNCONFIRMED"}
    )


def split_scanning_paused(state: ProbeState) -> bool:
    # _validated ties each exact class to its marker schema. A wait, a
    # commit of unknown outcome and an ordinary probe cannot use this path.
    return (
        isinstance(state, ResearchOnlyState)
        and state.split_identity is not None
        and state.consecutive > 0
        and (
            type(state) in (SaturatedResearchOnlyState, ManualUnknownResearchHold)
            or (type(state) is SynthesisTimeoutResearchHold and state.phase == "sec_ready")
            or (type(state) is ResearchOnlyState and state.pause_outcome == "rejected")
        )
    )


async def _verify_scanning_pause(
    session: AsyncSession, account_id: UUID, state: ResearchOnlyState
) -> None:
    # Each audit publisher calls _store_state before append, in the same
    # transaction. The shared per-account fence thus protects the result set
    # (including absence and uniqueness). Canonical chain edges are immutable.
    await verify_research_only_binding(session, state)
    now = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(now, datetime) or datetime.fromisoformat(state.recorded_at) > now:
        raise ValueError(INVALID)
    if type(state) is ManualUnknownResearchHold:
        from nexus.paper.manual_unknown_hold import require_manual_hold_audit

        await require_manual_hold_audit(session, account_id, state)
    elif type(state) is SynthesisTimeoutResearchHold:
        from nexus.paper.synthesis_live_hold import require_synthesis_hold_audit

        await require_synthesis_hold_audit(session, account_id, state)
    elif type(state) is SaturatedResearchOnlyState:
        from nexus.paper.synthesis_usage_acceptance import _require_canonical_audit_event

        # The capture check counts exact matches. Also reject conflicting
        # receipts for this activation and verify the original chain edge.
        events = tuple(
            await session.scalars(
                select(AuditEvent)
                .where(
                    AuditEvent.actor_id == _actor(account_id),
                    AuditEvent.action == _SATURATION_AUDIT,
                    AuditEvent.payload["state"]["operation_id"].astext == state.operation_id,
                )
                .limit(2)
                .execution_options(populate_existing=True)
            )
        )
        if (
            len(events) != 1
            or events[0].schema_version != RESEARCH_SCHEMA
            or events[0].payload != {"state": state.model_dump(mode="json")}
            or events[0].occurred_at != datetime.fromisoformat(state.recorded_at)
        ):
            raise ValueError(INVALID)
        await _require_canonical_audit_event(session, events[0])
    elif type(state) is not ResearchOnlyState or state.pause_outcome != "rejected":
        raise ValueError(INVALID)


async def pulse_held_monitor(
    session: AsyncSession,
    account_id: UUID,
    expected: MonitorOnlyState | ResearchOnlyState,
    started: datetime,
    seen: datetime | None,
    verify_activation: Callable[[], None],
    *,
    supervisor: "Supervisor | None" = None,
) -> None:
    """Only advance a published, non-admitting monitor. This never creates a host.

    A disclosure scan may own the account lock longer than a pulse. Publication and
    replacement of the marker use _store_state's exclusive send fence. Take its
    nonblocking shared side, then pin only this host row, never the scan's lock.
    """
    from nexus.ops.heartbeat_diagnostics import (
        HeartbeatPhase,
        PulseDiagnostic,
        PulseRefusal,
        heartbeat_phase,
    )
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
    from nexus.persistence.models.runtime import ManualHostExit

    with heartbeat_phase(HeartbeatPhase.HOLD_VALIDATION):
        if (
            started.utcoffset() != timedelta()
            or started != datetime.fromisoformat(expected.started)
            or (seen is None and type(expected) is not MonitorOnlyState)
            or (seen is not None and (seen.utcoffset() != timedelta() or seen < started))
        ):
            raise ValueError(INVALID)
        await _host_send_fence(session, account_id)
        if await latest_probe_state(session, account_id) != expected:
            raise ValueError(INVALID)
        identity = (
            WorkerHeartbeat.queue == "agent_paper",
            WorkerHeartbeat.worker_id == expected.worker,
            WorkerHeartbeat.started_at == started,
            WorkerHeartbeat.process_version == expected.version,
            WorkerHeartbeat.migration_head == CURRENT_MIGRATION_HEAD,
        )
        # Timestamp an autonomous monitor observation in the database, before
        # activation is rechecked. Never rewrite a caller's explicit timestamp.
        clocks = (func.clock_timestamp().label("observed_at"),) if seen is None else ()
        query = select(WorkerHeartbeat.id, WorkerHeartbeat.seen_at, *clocks).where(*identity)
        before = datetime.now(UTC) if seen is None else None
        bound = (await session.execute(query)).one_or_none()
        if bound is None:
            raise ValueError(INVALID)
        after = datetime.now(UTC) if seen is None else None
        if seen is None:
            observed = bound.observed_at
            if not isinstance(observed, datetime) or observed.utcoffset() != timedelta():
                error = ValueError(INVALID)
                vars(error)["_nexus_pulse_diagnostic"] = PulseDiagnostic(PulseRefusal.CLOCK_INVALID)
                raise error
            seen = observed

        def refuse(reason: PulseRefusal, completed: datetime | None = None) -> ValueError:
            error = ValueError(INVALID)
            vars(error)["_nexus_pulse_diagnostic"] = PulseDiagnostic(
                reason,
                advance=seen - bound.seen_at,
                completion=completed - seen if completed is not None else None,
                host_before=before - seen if before is not None else None,
                host_after=after - seen if after is not None else None,
            )
            return error

        if seen < started:
            raise refuse(PulseRefusal.BEFORE_START)
        scanning = split_scanning_paused(expected)
        if type(expected) is MonitorOnlyState:
            await verify_monitor_only_binding(session, expected)
        elif isinstance(expected, ResearchOnlyState) and scanning:
            await _verify_scanning_pause(session, account_id, expected)
        elif (
            type(expected) is AstraIntakeHold
            and expected.split_identity is not None
            and (
                (expected.reason == "RESEARCH_PROCESS_UNAVAILABLE" and not expected.next_slot_only)
                or split_admission_paused(expected)
            )
        ):
            await verify_research_only_binding(session, expected)
        else:
            raise ValueError(INVALID)
    with heartbeat_phase(HeartbeatPhase.ACTIVATION):
        if isinstance(expected, ResearchOnlyState) and (
            scanning or split_admission_paused(expected)
        ):
            if scanning and supervisor is not None:
                raise ValueError(INVALID)
            from nexus.ops.split_pulse import verify_pause_writer

            await asyncio.to_thread(
                verify_pause_writer, expected, account_id, started, verify_activation, supervisor
            )
        else:
            await asyncio.to_thread(verify_activation)
    with heartbeat_phase(HeartbeatPhase.WRITE):
        # record_host_exit locks this same row. Take a new snapshot *after*
        # acquiring it to catch a close committed between read and lock.
        pinned = await session.scalar(
            select(WorkerHeartbeat.id)
            .where(
                *identity,
                WorkerHeartbeat.id == bound.id,
                WorkerHeartbeat.seen_at == bound.seen_at,
            )
            .with_for_update(nowait=True)
        )
        if pinned != bound.id:
            raise refuse(PulseRefusal.ROW_CHANGED)
        now = func.clock_timestamp()
        fresh = WorkerHeartbeat.seen_at >= now - timedelta(seconds=30)
        # Include peers of any revision. A competing publisher is not a reason
        # to repair, insert or silently select the matching host.
        sole = (
            select(func.count())
            .select_from(WorkerHeartbeat)
            .where(WorkerHeartbeat.queue == "agent_paper", fresh, ~valid_host_exit())
            .correlate(None)
            .scalar_subquery()
        )
        updated = (
            await session.execute(
                update(WorkerHeartbeat)
                .where(
                    WorkerHeartbeat.id == bound.id,
                    *identity,
                    WorkerHeartbeat.seen_at == bound.seen_at,
                    WorkerHeartbeat.seen_at < seen,
                    now >= seen,
                    fresh,
                    ~select(ManualHostExit.heartbeat_id)
                    .where(ManualHostExit.heartbeat_id == WorkerHeartbeat.id)
                    .exists(),
                    sole == 1,
                )
                .values(seen_at=seen)
                .returning(WorkerHeartbeat.id, WorkerHeartbeat.seen_at)
                .execution_options(synchronize_session=False)
            )
        ).one_or_none()
        if updated is None:
            raise refuse(
                PulseRefusal.NOT_ADVANCING if seen <= bound.seen_at else PulseRefusal.UPDATE_GUARD
            )
        if updated.id != bound.id or updated.seen_at != seen:
            raise refuse(PulseRefusal.RETURNING_MISMATCH)
        # RETURNING is evaluated before AFTER triggers. Check the old pulse
        # against a fresh database clock after the full UPDATE, while still
        # holding both fences, so crossing the deadline rolls back the write.
        completed = await session.scalar(select(func.clock_timestamp()))
        if not isinstance(completed, datetime) or completed.utcoffset() is None:
            raise refuse(PulseRefusal.COMPLETION_CLOCK_INVALID)
        if bound.seen_at < completed - timedelta(seconds=30):
            raise refuse(PulseRefusal.PREVIOUS_EXPIRED, completed)
        if seen <= bound.seen_at:
            raise refuse(PulseRefusal.NOT_ADVANCING, completed)
        if seen > completed:
            raise refuse(PulseRefusal.COMPLETED_BEFORE_SEEN, completed)


async def require_bark_sec_host_send(
    session: AsyncSession,
    account_id: UUID,
    *,
    research_operation_id: str | None = None,
    monitor_operation_id: str | None = None,
) -> None:
    """Verify host health for a scoped Bark send, optionally pinning a research activation."""
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    await _host_send_fence(session, account_id)
    try:
        state = await latest_probe_state(session, account_id)
        if research_operation_id is not None and (
            not isinstance(state, ResearchOnlyState) or state.operation_id != research_operation_id
        ):
            raise ValueError(PAUSED)
        if monitor_operation_id is not None and (
            not isinstance(state, MonitorOnlyState) or state.operation_id != monitor_operation_id
        ):
            raise ValueError(PAUSED)
        if isinstance(state, MonitorOnlyState):
            if await monitor_activation_bark_hold(session, account_id, state) is not None:
                raise ValueError(PAUSED)
            await verify_monitor_only_binding(session, state)
        elif isinstance(state, ResearchOnlyState) and (
            not state.consecutive
            or (
                isinstance(state, AstraIntakeHold)
                and research_operation_id is None
                and monitor_operation_id is None
            )
        ):
            await verify_research_only_binding(session, state)
        elif type(state) is ProbeState and not state.consecutive:
            await _verified_host(
                session,
                worker=state.worker,
                started=datetime.fromisoformat(state.started),
                version=state.version,
            )
        else:
            raise ValueError(PAUSED)
        if (
            await session.scalar(
                select(WorkerHeartbeat.migration_head).where(
                    WorkerHeartbeat.queue == "agent_paper",
                    WorkerHeartbeat.worker_id == state.worker,
                )
            )
            != CURRENT_MIGRATION_HEAD
        ):
            raise ValueError(INVALID)
    except ValueError as error:
        raise HostSendBlocked(str(error)) from error


def bark_hold_exists(*, sealed_history: str | None = None) -> Exists:
    query = select(IdempotencyRecord.id).where(IdempotencyRecord.route == BARK_HOLD_ROUTE)
    if sealed_history is not None:
        query = query.where(
            IdempotencyRecord.schema_version == "host_bark_hold_v1",
            IdempotencyRecord.response_payload["seal"].as_string() == sealed_history,
            func.jsonb_typeof(IdempotencyRecord.response_payload["notifications_allowed"])
            == "boolean",
            IdempotencyRecord.response_payload["notifications_allowed"].as_boolean().is_(False),
        )
    return query.exists()


async def require_bark_send(session: AsyncSession) -> None:
    """Fence even account-independent notices such as session summaries and diagnostics."""
    if (
        await session.scalar(text("SHOW transaction_isolation")) != "read committed"
        or await session.scalar(
            text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:scope, 0))"),
            {"scope": BARK_SEND_SCOPE},
        )
        is not True
        or await session.scalar(select(bark_hold_exists())) is not False
    ):
        raise HostSendBlocked(PAUSED)


async def check_host_send_state(
    session: AsyncSession, account_id: UUID, *, native_research: bool = False
) -> None:
    """Recheck the current marker after acquiring the shared send fence."""
    try:
        state = await latest_probe_state(session, account_id)
    except ValueError as error:
        raise HostSendBlocked(INVALID) from error
    if isinstance(state, ResearchOnlyState) and native_research and not state.consecutive:
        try:
            from nexus.ops.split_process import require_executor

            await verify_research_only_binding(session, state)
            require_executor(state.split_identity)
        except (ValueError, OSError, KeyError, TypeError) as error:
            raise HostSendBlocked(INVALID) from error
    elif isinstance(state, ResearchOnlyState) or (state is not None and state.consecutive):
        raise HostSendHeld(account_id, state)
    if native_research:
        from nexus.paper.independent_unknown_acceptance import (
            require_shared_single_sol_send_history,
        )
        from nexus.paper.synthesis_prepared_disposition import (
            require_prepared_dispositions_for_send,
        )

        now = await session.scalar(select(func.clock_timestamp()))
        if not isinstance(now, datetime):
            raise HostSendBlocked(INVALID)
        try:
            await require_prepared_dispositions_for_send(session, account_id, now=now)
            await require_shared_single_sol_send_history(session, account_id=account_id, now=now)
        except ValueError as error:
            raise HostSendBlocked(PAUSED) from error


async def _verified_host(
    session: AsyncSession, *, worker: str, started: datetime, version: str
) -> datetime:
    # The marker fence need not serialize readers with a pulse. Use one
    # statement snapshot, with DB time evaluated once after snapshot acquisition.
    clock = select(func.clock_timestamp().label("now")).cte().prefix_with("MATERIALIZED")
    live = (
        await session.execute(
            select(WorkerHeartbeat, clock.c.now)
            .join(clock, true())
            .where(
                WorkerHeartbeat.queue == "agent_paper",
                ~valid_host_exit(),
                WorkerHeartbeat.seen_at >= clock.c.now - timedelta(seconds=30),
            )
            .limit(2)
            .execution_options(populate_existing=True)
        )
    ).all()
    if len(live) != 1:
        raise ValueError(INVALID)
    heartbeat, now = live[0]
    if not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError(INVALID)
    if (
        heartbeat.worker_id != worker
        or heartbeat.started_at != started
        or heartbeat.process_version != version
        or heartbeat.seen_at > now
    ):
        raise ValueError(INVALID)
    return now


async def verify_research_only_binding(session: AsyncSession, state: ResearchOnlyState) -> None:
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    await _verified_host(
        session,
        worker=state.worker,
        started=datetime.fromisoformat(state.started),
        version=state.version,
    )
    if (
        await session.scalar(text("SELECT version_num FROM alembic_version"))
        != CURRENT_MIGRATION_HEAD
        or await session.scalar(select(bark_hold_exists(sealed_history=state.sealed_history)))
        is not True
    ):
        raise ValueError(INVALID)
    origin = state.prior if isinstance(state, AstraIntakeHold) else state
    if origin.stage == SETTLED_SYNTHESIS_RELEASED_STAGE:
        from nexus.paper.settled_synthesis_hold import require_settled_synthesis_release

        await require_settled_synthesis_release(session, state)


async def require_saturation_audit(
    session: AsyncSession, account_id: UUID, state: SaturatedResearchOnlyState
) -> None:
    from nexus.persistence.models.runtime import AuditEvent

    count = await session.scalar(
        select(func.count())
        .select_from(AuditEvent)
        .where(
            AuditEvent.actor_id == _actor(account_id),
            AuditEvent.action == _SATURATION_AUDIT,
            AuditEvent.schema_version == RESEARCH_SCHEMA,
            AuditEvent.payload == {"state": state.model_dump(mode="json")},
        )
    )
    if count != 1:
        raise ValueError(INVALID)


async def publish_probe_state(
    session: AsyncSession,
    *,
    account_id: UUID,
    worker: str,
    started: datetime,
    version: str,
    deadline: ReadProbeDeadline | None,
    repo_root: Path | None = None,
) -> ProbeState:
    from nexus.ops.monitor_probe_idle import require_monitor_probe_idle

    mark_pause_write(PauseWritePhase.ACCOUNT_LOCK)
    await lock_portfolio_account(session, account_id)
    if repo_root is None:
        mark_pause_write(PauseWritePhase.VERIFY_IDLE)
        await require_monitor_probe_idle(session, account_id)
        mark_pause_write(PauseWritePhase.VERIFY_HOST)
        await _verified_host(session, worker=worker, started=started, version=version)
    mark_pause_write(PauseWritePhase.CURRENT_STATE)
    old = await latest_probe_state(session, account_id)
    if isinstance(
        old,
        DeniedProbeState
        | MonitorOnlyState
        | SaturatedResearchOnlyState
        | AstraIntakeHold
        | ManualUnknownResearchHold
        | SynthesisTimeoutResearchHold
        | SettledSynthesisResearchHold,
    ):
        # A real pause or resume cannot overwrite a deny-only witness.
        raise ValueError(INVALID)
    identity = _identity(worker, started, version)
    same = old is not None and old.model_dump(include=set(identity)) == identity
    if old is not None and not same and datetime.fromisoformat(old.started) >= started:
        raise ValueError(INVALID)
    if isinstance(old, ResearchOnlyState) and (not same or old.pause_outcome is not None):
        raise ValueError(INVALID)
    if deadline is None and (old is None or not old.consecutive):
        raise ValueError(INVALID)
    if repo_root is not None:
        if type(old) is not ResearchOnlyState:
            raise ValueError(INVALID)
        mark_pause_write(PauseWritePhase.VERIFY_IDLE)
        # Fence late SEC results and snapshots through publication even if
        # the account has only quiesced captures and no pinned close.
        if (
            await session.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended('nexus:audit-chain',2020))")
            )
            is not True
        ):
            raise ValueError(INVALID)
        await require_monitor_probe_idle(
            session,
            account_id,
            continuation_repo_root=repo_root,
            accept_historical_capture_close=True,
            accept_quiesced_captures=True,
        )
        mark_pause_write(PauseWritePhase.VERIFY_HOST)
        await verify_research_only_binding(session, old)
    if deadline is not None:
        diagnostic = {
            "reason": "READ_PROBE_DEADLINE",
            "stage": deadline.stage,
            "stage_ms": deadline.stage_ms,
            "elapsed_ms": deadline.elapsed_ms,
        }
    else:
        assert old is not None
        diagnostic = old.model_dump(include={"reason", "stage", "stage_ms", "elapsed_ms"})
    data = {
        **identity,
        **diagnostic,
        "total": (old.total if same and old else 0) + int(deadline is not None),
        "consecutive": ((old.consecutive if same and old else 0) + 1) if deadline else 0,
    }
    state = (
        ResearchOnlyState.model_validate({**old.model_dump(), **data})
        if isinstance(old, ResearchOnlyState)
        else ProbeState.model_validate(data)
    )
    mark_pause_write(PauseWritePhase.PRIMARY_WRITE)
    await _store_state(
        session,
        account_id,
        state,
        RESEARCH_SCHEMA if isinstance(state, ResearchOnlyState) else SCHEMA,
        same=same,
        expected=old,
    )
    return state


async def publish_monitor_only_start(
    session: AsyncSession,
    *,
    trace: FirstPulseTrace | None = None,
    account_id: UUID,
    worker: str,
    started: datetime,
    version: str,
    operation_id: UUID,
    replacement: MonitorReplacement | None = None,
    verify_synthesis_ancestry: Callable[[], Awaitable[None]] | None = None,
) -> MonitorOnlyState:
    """Reuse immutable originals only within this locked publication transaction."""
    from nexus.market.current_identity import identity_parse_scope
    from nexus.monitoring.filing_content import filing_text_parse_scope
    from nexus.paper.manual_request import account_history_evidence_scope

    with (
        identity_parse_scope(reuse_active=True, reuse_cover_parses=True),
        account_history_evidence_scope(session, registration_limit=512)
        if replacement is not None
        and (
            replacement.clean_research_return
            or replacement.allows_proven_natural_monitor_holds
            or _sealed_exit_snapshot(replacement, research_only=False)
        )
        else account_history_evidence_scope(session),
        filing_text_parse_scope(),
    ):
        return await _publish_monitor_only_start(
            session,
            trace=trace or FirstPulseTrace(),
            account_id=account_id,
            worker=worker,
            started=started,
            version=version,
            operation_id=operation_id,
            replacement=replacement,
            verify_synthesis_ancestry=verify_synthesis_ancestry,
        )


async def _publish_monitor_only_start(
    session: AsyncSession,
    *,
    trace: FirstPulseTrace,
    account_id: UUID,
    worker: str,
    started: datetime,
    version: str,
    operation_id: UUID,
    replacement: MonitorReplacement | None = None,
    verify_synthesis_ancestry: Callable[[], Awaitable[None]] | None = None,
) -> MonitorOnlyState:
    """Record the capability ceiling in the same transaction as the first heartbeat."""
    from nexus.agents.research_usage import require_research_accounting_clear
    from nexus.ops.monitor_probe_idle import require_held_disclosure_closed
    from nexus.paper.history_seal import read_aapl_monitor_seal, terminal_proof_read_scope
    from nexus.paper.manual_request import (
        account_history_evidence_scope,
        inspect_recovery_terminal_holds,
    )

    await lock_portfolio_account(session, account_id)
    now = await _verified_host(session, worker=worker, started=started, version=version)
    await require_held_disclosure_closed(session, account_id)
    sdk_loss = (
        replacement.sdk_loss_source(session.info.get("engine_settings"))
        if replacement is not None
        else None
    )
    idle_split = replacement is not None and replacement.idle_split is not None
    successor = replacement is not None and replacement.idle_successor is not None
    if idle_split and (sdk_loss is None or sdk_loss is not replacement):
        raise ValueError(INVALID)
    if sdk_loss is not None:
        if sdk_loss.attempt == operation_id:
            raise ValueError(INVALID)
        if replacement is sdk_loss:
            await _require_bark_publication_fence(session)
    synthesis = replacement.synthesis_hold if replacement is not None else None
    ancestry = replacement.synthesis_ancestry if replacement is not None else None
    clean_lineage = replacement.clean_synthesis if replacement is not None else None
    if (
        replacement is not None
        and replacement.sealed_exit_lineage_digest is not None
        and (not replacement.sealed_monitor_exit or replacement.sdk_parent is not None)
    ):
        raise ValueError(INVALID)
    if replacement is not None and replacement.sealed_monitor_exit:
        if (
            replacement.clean_stop is not None
            or replacement.source_is_research
            or replacement.sealed_history is None
            or replacement.exited_at is None
            or replacement.attempt == operation_id
            or synthesis is not None
            or ancestry is not None
            or verify_synthesis_ancestry is None
        ):
            raise ValueError(INVALID)
        await _require_bark_publication_fence(session)
        await verify_synthesis_ancestry()
    if ancestry is not None and synthesis is None:
        raise ValueError(INVALID)
    if synthesis is not None:
        if (
            replacement is None
            or (replacement.source_is_research == (ancestry is not None) and clean_lineage is None)
            or (replacement.clean_stop is not None and clean_lineage is None)
            or (
                clean_lineage is not None
                and (
                    replacement.source_is_research
                    or ancestry is not None
                    or replacement.clean_stop is None
                )
            )
            or replacement.sealed_history is None
            or replacement.exited_at is None
            or replacement.attempt == operation_id
        ):
            raise ValueError(INVALID)
        await _require_bark_publication_fence(session)
        for scope, seed in ((_SEND_SCOPE + str(account_id), 0), ("nexus:audit-chain", 2020)):
            if (
                await session.scalar(
                    text("SELECT pg_try_advisory_xact_lock(hashtextextended(:scope, :seed))"),
                    {"scope": scope, "seed": seed},
                )
                is not True
            ):
                raise ValueError(INVALID)
        if ancestry is not None or clean_lineage is not None:
            if verify_synthesis_ancestry is None:
                raise ValueError(INVALID)
            await verify_synthesis_ancestry()
    trace.mark(FirstPulsePhase.ORIGIN)
    if replacement is not None:
        await _require_replacement_origin(session, account_id, replacement)
    prior = await latest_probe_state(session, account_id)
    if prior is not None and (
        datetime.fromisoformat(prior.started) >= started
        or (prior.consecutive and not isinstance(prior, MonitorOnlyState | ResearchOnlyState))
    ):
        raise ValueError(INVALID)
    trace.mark(FirstPulsePhase.HISTORY)
    with terminal_proof_read_scope(session), account_history_evidence_scope(session):
        holds: tuple[UUID, ...] | None = None
        sealed_research_exit = (
            replacement is not None
            and replacement.source_is_research
            and replacement.clean_stop is None
            and replacement.exited_at is not None
            and replacement.sealed_history is not None
            and synthesis is not None
            and ancestry is None
        )
        if sealed_research_exit or clean_lineage is not None:
            from nexus.paper.monitor_recovery_idle import _require_sealed_monitor_recovery_idle

            assert synthesis is not None
            await _require_sealed_monitor_recovery_idle(
                session, account_id=account_id, now=now, synthesis_run_id=synthesis.run_id
            )
        else:
            monitor_options: _MonitorHistoryOptions = {}
            if (
                replacement is not None
                and replacement.exited_at is not None
                and replacement.sealed_history is not None
            ):
                monitor_options["_monitor_stopped_manual_execution"] = True
                if sdk_loss is not None:
                    if not idle_split and not successor:
                        monitor_options["_sdk_exit"] = sdk_loss
                    monitor_options["_batch_research_history"] = True
                if replacement.clean_research_return or _sealed_exit_snapshot(
                    replacement, research_only=False
                ):
                    monitor_options["_batch_research_history"] = True
            if synthesis is not None:
                monitor_options["_monitor_synthesis_run"] = synthesis.run_id
            holds = await inspect_recovery_terminal_holds(
                session,
                account_id=account_id,
                now=now,
                read_only=False,
                **monitor_options,
            )
            if (
                replacement is not None
                and replacement.sealed_history is not None
                and holds
                and not replacement.allows_proven_natural_monitor_holds
            ):
                raise ValueError(INVALID)
        if replacement is not None and replacement.sealed_history is not None:
            trace.mark(FirstPulsePhase.SEAL)
            seal = await read_aapl_monitor_seal(
                session, account_id=account_id, now=now, read_only=False
            )
            if seal is None or seal.event_hash != replacement.sealed_history:
                raise ValueError(INVALID)
        elif holds is None or not holds:
            raise ValueError(INVALID)
    trace.mark(FirstPulsePhase.ACCOUNTING)
    if synthesis is not None:
        from nexus.paper.synthesis_usage_acceptance import require_synthesis_execution_quiescent

        await require_synthesis_execution_quiescent(session, now=now)
    await require_research_accounting_clear(session)
    trace.mark(FirstPulsePhase.STATE)
    state = MonitorOnlyState(
        **_identity(worker, started, version),
        consecutive=1,
        total=1,
        reason=MONITOR_REASON,
        stage="monitor_only_startup",
        stage_ms=0,
        elapsed_ms=0,
        operation_id=str(operation_id),
        recorded_at=now.astimezone(UTC).isoformat(),
        admitting=False,
    )
    if replacement is not None and replacement.sealed_monitor_exit:
        assert replacement.sealed_history is not None and verify_synthesis_ancestry is not None
        await verify_synthesis_ancestry()
    if clean_lineage is not None or (ancestry is not None and ancestry.clean_source is not None):
        if verify_synthesis_ancestry is None:
            raise ValueError(INVALID)
        await verify_synthesis_ancestry()
    if idle_split or successor:
        from nexus.paper.split_idle import require_idle_split, require_idle_successor

        if replacement is None or not replacement.sealed_history:
            raise ValueError(INVALID)
        verify = require_idle_successor if successor else require_idle_split
        await verify(session, account=account_id, source=replacement, read_only=False)
        # Late changes to either the source or the signed snapshot must abort the
        # publication. A prior denial is never removed or silently replaced.
        await _require_replacement_origin(session, account_id, replacement)
        if not await session.scalar(
            select(bark_hold_exists(sealed_history=replacement.sealed_history))
        ):
            raise ValueError(INVALID)
    await _store_state(session, account_id, state, MONITOR_SCHEMA, same=False, expected=prior)
    if successor and verify_synthesis_ancestry is not None:
        await verify_synthesis_ancestry()
    if (
        replacement is not None
        and not successor
        and (replacement.sealed_monitor_exit or sdk_loss and not idle_split)
    ):
        assert replacement.sealed_history is not None
        _append_bark_hold(session, account_id, operation_id, replacement.sealed_history)
    if synthesis is not None:
        assert replacement is not None and replacement.sealed_history is not None
        _append_bark_hold(session, account_id, operation_id, replacement.sealed_history)
        await append_audit_event(
            session,
            actor_id=_actor(account_id),
            action=_CLEAN_SYNTHESIS_AUDIT
            if replacement.clean_synthesis is not None
            else _SYNTHESIS_SUCCESSOR_AUDIT
            if ancestry is not None
            else _SYNTHESIS_MONITOR_AUDIT,
            schema_version=MONITOR_SCHEMA,
            occurred_at=now,
            payload=_activation_synthesis_payload(
                replacement,
                synthesis,
                origin=replacement.digest,
                source=replacement.attempt,
                activation=operation_id,
                seal=replacement.sealed_history,
                root_digest=ancestry.root_digest if ancestry is not None else None,
            ),
        )
    return state


def _activation_synthesis_payload(
    replacement: MonitorReplacement,
    hold: "MonitorSynthesisHold",
    *,
    origin: str,
    source: UUID,
    activation: UUID,
    seal: str,
    root_digest: str | None = None,
) -> dict[str, object]:
    payload = _synthesis_monitor_payload(
        hold,
        origin=origin,
        source=source,
        activation=activation,
        seal=seal,
        root_digest=root_digest,
    )
    if replacement.clean_synthesis is not None:
        from nexus.paper.clean_synthesis import clean_payload_fields

        payload["parent_audit"] = replacement.clean_synthesis.parent_hash
        payload.update(
            clean_payload_fields(
                replacement.clean_synthesis.source["next_parent"], replacement.clean_stop
            )
        )
    return payload


async def confirm_monitor_synthesis_activation(
    session: AsyncSession,
    account_id: UUID,
    state: MonitorOnlyState,
    replacement: MonitorReplacement,
) -> None:
    ancestry = replacement.synthesis_ancestry
    if replacement.synthesis_hold is None or replacement.sealed_history is None:
        raise ValueError(INVALID)
    await _monitor_synthesis_event(
        session,
        account_id=account_id,
        action=_CLEAN_SYNTHESIS_AUDIT
        if replacement.clean_synthesis is not None
        else _SYNTHESIS_SUCCESSOR_AUDIT
        if ancestry is not None
        else _SYNTHESIS_MONITOR_AUDIT,
        payload=_activation_synthesis_payload(
            replacement,
            replacement.synthesis_hold,
            origin=replacement.digest,
            source=replacement.attempt,
            activation=UUID(state.operation_id),
            seal=replacement.sealed_history,
            root_digest=ancestry.root_digest if ancestry is not None else None,
        ),
        worker=state.worker,
    )


async def _require_bark_publication_fence(session: AsyncSession) -> None:
    if (
        await session.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended(:scope, 0))"),
            {"scope": BARK_SEND_SCOPE},
        )
        is not True
        or await session.scalar(
            text(
                "SELECT EXISTS (SELECT FROM outbox_delivery_attempts WHERE outcome = 'delivering')"
            )
        )
        is not False
    ):
        raise ValueError(INVALID)


def _append_bark_hold(
    session: AsyncSession, account_id: UUID, operation_id: UUID, seal: str
) -> None:
    notification_hold = {
        "account_id": str(account_id),
        "attempt_id": str(operation_id),
        "seal": seal,
        "notifications_allowed": False,
    }
    session.add(
        IdempotencyRecord(
            actor_id=_actor(account_id),
            route=BARK_HOLD_ROUTE,
            idempotency_key=str(operation_id),
            request_hash=job_input_hash(notification_hold),
            schema_version="host_bark_hold_v1",
            response_payload=notification_hold,
        )
    )


async def monitor_activation_bark_hold(
    session: AsyncSession, account_id: UUID, state: MonitorOnlyState
) -> IdempotencyRecord | None:
    from nexus.notifications.bark_sec_permits import _valid_hold

    hold = await session.scalar(
        select(IdempotencyRecord).where(
            IdempotencyRecord.actor_id == _actor(account_id),
            IdempotencyRecord.route == BARK_HOLD_ROUTE,
            IdempotencyRecord.idempotency_key == state.operation_id,
        )
    )
    if hold is not None and not _valid_hold(hold, account_id):
        raise ValueError(INVALID)
    return hold


async def sdk_monitor_origin(
    session: AsyncSession,
    *,
    account_id: UUID,
    parent: MonitorReplacement,
    attempt: UUID,
    worker: str,
    exited_at: datetime,
    direct_origin: str,
    idle_successor: dict[str, str] | None = None,
    idle_workers: str | None = None,
) -> str:
    """Rebuild the archived v6 denial and this monitor's immutable notification fence."""
    state = await _archived_probe_state(session, account_id, worker)
    if (
        not parent.sdk_research_exit(session.info.get("engine_settings"))
        or parent.exited_at is None
        or not isinstance(state, MonitorOnlyState)
        or state.operation_id != str(attempt)
        or not parent.exited_at < datetime.fromisoformat(state.started) <= exited_at
    ):
        raise ValueError(INVALID)
    hold = await monitor_activation_bark_hold(session, account_id, state)
    if idle_successor is not None:
        from nexus.paper.split_idle import validate_idle_parent
        from nexus.paper.split_worker_history import worker_binding

        if (
            parent.idle_split is None
            or hold is not None
            or not parent.sealed_history
            or not await session.scalar(
                select(bark_hold_exists(sealed_history=parent.sealed_history))
            )
        ):
            raise ValueError(INVALID)
        if idle_workers is None or await worker_binding(session) != idle_workers:
            raise ValueError(INVALID)
        await validate_idle_parent(session, account_id, parent)
        return job_input_hash(
            {
                "published_idle_monitor_exit_v10": direct_origin,
                "research_idle_origin": parent.digest,
                "research_receipt": parent.source_exit_hash,
                "inherited_seal": parent.sealed_history,
                "chain": idle_successor,
                "workers": idle_workers,
            }
        )
    if (
        parent.idle_split is not None
        or hold is None
        or hold.response_payload.get("seal") != parent.sealed_history
    ):
        raise ValueError(INVALID)
    previous = await _monitor_only_origin_hash(
        session,
        account_id=account_id,
        state=await _archived_probe_state(session, account_id, parent.worker),
        operation_id=parent.attempt,
        worker=parent.worker,
        version=parent.version,
        source_schema=parent.source_schema,
        exited_at=parent.exited_at,
        source_is_research=True,
        source_seal=parent.sealed_history,
        source_exit_hash=parent.source_exit_hash,
        historical=True,
    )
    if (
        previous != parent.digest
        or await inspect_research_exit_synthesis_hold(
            session, account_id=account_id, worker=parent.worker, exited_at=parent.exited_at
        )
        is not None
    ):
        raise ValueError(INVALID)
    return job_input_hash(
        {
            "monitor_exit": direct_origin,
            "sdk_research_origin": previous,
            "sdk_receipt": parent.source_exit_hash,
            "bark_hold": hold.request_hash,
        }
    )


async def _require_replacement_origin(
    session: AsyncSession, account_id: UUID, replacement: MonitorReplacement
) -> None:
    """Rebuild the current stopped source with its complete immutable ancestry."""
    synthesis = replacement.synthesis_hold
    ancestry = replacement.synthesis_ancestry
    clean_lineage = replacement.clean_synthesis
    origin = await monitor_only_origin_hash(
        session,
        account_id=account_id,
        operation_id=replacement.attempt,
        worker=replacement.worker,
        version=replacement.version,
        source_schema=replacement.source_schema,
        exited_at=replacement.exited_at,
        source_is_research=replacement.source_is_research,
        source_seal=replacement.sealed_history,
        source_bark_seal=replacement.sealed_history
        if replacement.sealed_exit_lineage_digest
        else None,
        clean_stop_hash=replacement.clean_stop,
        source_exit_hash=replacement.source_exit_hash,
    )
    if clean_lineage is not None:
        if (
            replacement.exited_at is None
            or replacement.source_schema is None
            or replacement.clean_stop is None
        ):
            raise ValueError(INVALID)
        origin, seal_hash, observed, parent_hash = await inspect_clean_monitor_synthesis(
            session,
            account_id=account_id,
            lineage=clean_lineage,
            attempt=replacement.attempt,
            worker=replacement.worker,
            source_schema=replacement.source_schema,
            exited_at=replacement.exited_at,
            direct_origin=origin,
            clean_stop=replacement.clean_stop,
        )
        if (
            observed != synthesis
            or seal_hash != replacement.sealed_history
            or parent_hash != clean_lineage.parent_hash
        ):
            raise ValueError(INVALID)
    elif ancestry is not None:
        if replacement.exited_at is None or replacement.source_schema is None:
            raise ValueError(INVALID)
        origin, seal_hash, successor_hold = await inspect_monitor_synthesis_successor(
            session,
            account_id=account_id,
            worker=replacement.worker,
            attempt=replacement.attempt,
            source_schema=replacement.source_schema,
            ancestry=ancestry,
            direct_origin=origin,
            exited_at=replacement.exited_at,
        )
        if successor_hold != synthesis or seal_hash != replacement.sealed_history:
            raise ValueError(INVALID)
    elif replacement.source_is_research and replacement.clean_stop is None:
        if replacement.exited_at is None:
            raise ValueError(INVALID)
        original_hold = await inspect_research_exit_synthesis_hold(
            session,
            account_id=account_id,
            worker=replacement.worker,
            exited_at=replacement.exited_at,
        )
        if original_hold != synthesis:
            raise ValueError(INVALID)
    if ancestry is None and clean_lineage is None:
        origin = bind_monitor_synthesis_origin(origin, synthesis)
    if replacement is not None and replacement.sealed_monitor_exit:
        assert replacement.sealed_history is not None and replacement.exited_at is not None
        origin = sealed_monitor_exit_origin(
            origin,
            seal=replacement.sealed_history,
            exited_at=replacement.exited_at,
            lineage_digest=replacement.sealed_exit_lineage_digest,
        )
        if replacement.sdk_parent is not None:
            origin = await sdk_monitor_origin(
                session,
                account_id=account_id,
                parent=replacement.sdk_parent,
                idle_successor=replacement.idle_successor,
                idle_workers=replacement.idle_workers,
                attempt=replacement.attempt,
                worker=replacement.worker,
                exited_at=replacement.exited_at,
                direct_origin=origin,
            )
    if replacement.idle_split is not None:
        from nexus.ops.split_exit_evidence import idle_origin, load_idle_exit

        if (
            replacement.exited_at is None
            or replacement.clean_stop is not None
            or synthesis is not None
            or ancestry is not None
            or replacement.sdk_parent is not None
            or replacement.unpublished_monitor is not None
            or not replacement.sdk_research_exit(session.info.get("engine_settings"))
        ):
            raise ValueError(INVALID)
        evidence = load_idle_exit(
            account=account_id,
            attempt=replacement.attempt,
            revision=replacement.version[-40:],
            exit_hash=replacement.source_exit_hash,
            binding_seal=replacement.sealed_history,
            exited_at=replacement.exited_at,
        )
        if evidence is None or evidence != replacement.idle_split:
            raise ValueError(INVALID)
        origin = idle_origin(origin, evidence)
    if replacement.interrupted is not None:
        from nexus.paper.interrupted_origin import bind_interrupted_origin

        if (
            replacement.clean_stop is None
            or replacement.source_is_research
            or replacement.idle_split is not None
        ):
            raise ValueError(INVALID)
        origin = await bind_interrupted_origin(
            session,
            account=account_id,
            source=replacement.interrupted,
            monitor=replacement.attempt,
            stopped=replacement.exited_at,
            schema=replacement.source_schema,
            seal=replacement.sealed_history,
            direct=origin,
        )
    if origin != replacement.digest:
        raise ValueError(INVALID)


async def publish_research_only_start(
    session: AsyncSession,
    *,
    account_id: UUID,
    worker: str,
    started: datetime,
    version: str,
    operation_id: UUID,
    source: MonitorReplacement,
    model_id: UUID,
    split_identity: str | None = None,
    recovery_history: "RecoveryHistoryReadback | None" = None,
) -> ResearchOnlyState:
    from nexus.market.current_identity import identity_parse_scope
    from nexus.paper.manual_request import account_history_evidence_scope

    with (
        identity_parse_scope(reuse_active=True, reuse_cover_parses=True),
        account_history_evidence_scope(session, registration_limit=512),
    ):
        return await _publish_research_only_start(
            session,
            account_id=account_id,
            worker=worker,
            started=started,
            version=version,
            operation_id=operation_id,
            source=source,
            model_id=model_id,
            split_identity=split_identity,
            recovery_history=recovery_history,
        )


async def _publish_research_only_start(
    session: AsyncSession,
    *,
    account_id: UUID,
    worker: str,
    started: datetime,
    version: str,
    operation_id: UUID,
    source: MonitorReplacement,
    model_id: UUID,
    split_identity: str | None = None,
    recovery_history: "RecoveryHistoryReadback | None" = None,
) -> ResearchOnlyState:
    from nexus.agents.research_usage import require_research_accounting_clear
    from nexus.agents.sol_price_authority import require_sol_paid_price
    from nexus.ops.monitor_probe_idle import require_held_disclosure_closed
    from nexus.paper.history_seal import read_aapl_monitor_seal, terminal_proof_read_scope
    from nexus.paper.manual_request import (
        account_history_evidence_scope,
        inspect_recovery_terminal_holds,
    )

    await lock_portfolio_account(session, account_id)
    now = await _verified_host(session, worker=worker, started=started, version=version)
    await require_held_disclosure_closed(session, account_id)
    prior = await latest_probe_state(session, account_id)
    if (
        prior is None
        or datetime.fromisoformat(prior.started) >= started
        or source.clean_stop is None
        or source.sealed_history is None
        or source.exited_at is None
        or source.attempt == operation_id
    ):
        raise ValueError(INVALID)
    if source.synthesis_hold is not None:
        if (source.clean_synthesis is None) == (source.synthesis_ancestry is None):
            raise ValueError(INVALID)
        for scope, seed in ((_SEND_SCOPE + str(account_id), 0), ("nexus:audit-chain", 2020)):
            if (
                await session.scalar(
                    text("SELECT pg_try_advisory_xact_lock(hashtextextended(:scope, :seed))"),
                    {"scope": scope, "seed": seed},
                )
                is not True
            ):
                raise ValueError(INVALID)
    elif source.clean_synthesis is not None or source.synthesis_ancestry is not None:
        raise ValueError(INVALID)
    await _require_replacement_origin(session, account_id, source)
    from contextlib import nullcontext

    from nexus.market.current_identity import identity_parse_scope
    from nexus.monitoring.filing_content import filing_text_parse_scope
    from nexus.ops.astra_subscription import sdk_configured
    from nexus.paper.sdk_astra_budget import subscription_proof
    from nexus.persistence.models.agents import AgentModelConfigRecord
    from nexus.settings import AgentRuntimeMode, EngineSettings

    settings = session.info.get("engine_settings")
    sdk = (
        isinstance(settings, EngineSettings)
        and settings.agent_runtime_mode is AgentRuntimeMode.CODEX_SDK
    )
    from nexus.agents.platform_native import native_runtime_matches
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    batch_history = (
        (
            sdk
            or (
                isinstance(settings, EngineSettings)
                and native_runtime_matches(settings)
                and source.source_schema == CURRENT_MIGRATION_HEAD
            )
        )
        and source.synthesis_hold is None
        and source.clean_synthesis is None
        and source.synthesis_ancestry is None
    )
    history_options: _MonitorHistoryOptions = {}
    if batch_history:
        history_options["_batch_research_history"] = True
        if recovery_history is not None:
            history_options["_recovery_history"] = recovery_history
    with (
        terminal_proof_read_scope(session),
        identity_parse_scope(reuse_active=True, reuse_cover_parses=True)
        if batch_history
        else nullcontext(),
        account_history_evidence_scope(session, registration_limit=512)
        if batch_history
        else account_history_evidence_scope(session),
        filing_text_parse_scope() if batch_history else nullcontext(),
    ):
        seal = await read_aapl_monitor_seal(
            session, account_id=account_id, now=now, read_only=False
        )
        if (
            seal is None
            or seal.event_hash != source.sealed_history
            or await inspect_recovery_terminal_holds(
                session,
                account_id=account_id,
                now=now,
                read_only=False,
                _required_disposed_hold=source.synthesis_hold,
                **history_options,
            )
        ):
            raise ValueError(INVALID)
    await require_research_accounting_clear(session)
    if source.synthesis_hold is not None:
        from nexus.paper.synthesis_usage_acceptance import require_synthesis_execution_quiescent

        # Readiness is only an observation. Recheck global execution in this
        # writable publication transaction, not only the enumerated cycle jobs.
        await require_synthesis_execution_quiescent(session, now=now)
    if isinstance(prior, AstraIntakeHold):
        # Restart must not turn a denied old claim into an enabled research host.
        from nexus.agents.astra_sdk_runtime import require_no_reload

        if (
            not sdk
            or not prior.next_slot_only
            or not (datetime.fromisoformat(prior.held_at) < require_no_reload().observed_at <= now)
        ):
            raise ValueError(INVALID)
    if sdk:
        model = await session.get(AgentModelConfigRecord, model_id)
        if (
            not sdk_configured(settings)
            or model is None
            or settings.agent_paper_account_id != account_id
        ):
            raise ValueError(INVALID)
        subscription_proof(settings, model, now=now)
    else:
        await require_sol_paid_price(session, model_id=model_id, now=now)
    if (pair := getattr(source, "unpublished_pair", None)) is not None:
        from nexus.ops.monitor_unpublished import require_unpublished_pair

        # lock_portfolio_account is already held. Acquire the normal send fence
        # now, after history reads, and keep both plus the evidence locks to commit.
        if (
            not sdk
            or not source.clean_research_return
            or not split_identity
            or operation_id in {item[0] for item in pair}
            or await session.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended(:scope, 0))"),
                {"scope": _SEND_SCOPE + str(account_id)},
            )
            is not True
        ):
            raise ValueError(INVALID)
        await require_unpublished_pair(session, pair=pair)
    await _require_bark_publication_fence(session)
    if (
        await session.scalar(select(bark_hold_exists(sealed_history=source.sealed_history)))
        is not True
    ):
        _append_bark_hold(session, account_id, operation_id, source.sealed_history)
    state = ResearchOnlyState(
        split_identity=split_identity,
        **_identity(worker, started, version),
        consecutive=0,
        total=0,
        reason="RESEARCH_ONLY_ACTIVE",
        stage="research_only_startup",
        stage_ms=0,
        elapsed_ms=0,
        operation_id=str(operation_id),
        recorded_at=now.astimezone(UTC).isoformat(),
        clean_stop=source.clean_stop,
        source_hold=source.digest,
        sealed_history=source.sealed_history,
        notifications_allowed=False,
        pause_outcome=None,
    )
    await _store_state(session, account_id, state, RESEARCH_SCHEMA, same=False, expected=prior)
    return state


async def require_monitor_only_capture(
    session: AsyncSession,
    account_id: UUID,
    worker: str,
    *,
    expected_probe: ResearchOnlyState | None = None,
) -> None:
    await lock_portfolio_account(session, account_id)
    state = await latest_probe_state(session, account_id)
    if expected_probe is not None:
        from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

        if (
            not isinstance(state, ResearchOnlyState)
            or isinstance(state, SettledSynthesisResearchHold | AstraIntakeHold)
            or state != expected_probe
            or state.worker != worker
            or not state.consecutive
        ):
            raise ValueError(PAUSED)
        await verify_research_only_binding(session, state)
        if isinstance(state, SaturatedResearchOnlyState):
            await require_saturation_audit(session, account_id, state)
        if isinstance(state, ManualUnknownResearchHold):
            from nexus.paper.manual_unknown_hold import require_manual_hold_audit

            await require_manual_hold_audit(session, account_id, state, recheck=True)
        if isinstance(state, SynthesisTimeoutResearchHold):
            from nexus.paper.synthesis_live_hold import require_synthesis_hold_audit

            if state.phase != "sec_ready":
                raise ValueError(PAUSED)
            await require_synthesis_hold_audit(session, account_id, state)
        if (
            await session.scalar(
                select(WorkerHeartbeat.migration_head).where(
                    WorkerHeartbeat.queue == "agent_paper",
                    WorkerHeartbeat.worker_id == worker,
                )
            )
            != CURRENT_MIGRATION_HEAD
        ):
            raise ValueError(PAUSED)
        return
    if not isinstance(state, MonitorOnlyState) or state.worker != worker:
        raise ValueError(PAUSED)
    await verify_monitor_only_binding(session, state)


async def verify_monitor_only_binding(session: AsyncSession, state: MonitorOnlyState) -> None:
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    if (
        await session.scalar(text("SELECT version_num FROM alembic_version"))
        != CURRENT_MIGRATION_HEAD
    ):
        raise ValueError(PAUSED)
    await _verified_host(
        session,
        worker=state.worker,
        started=datetime.fromisoformat(state.started),
        version=state.version,
    )


async def publish_and_confirm_probe_state(
    factory: async_sessionmaker[AsyncSession],
    *,
    account_id: UUID,
    worker: str,
    started: datetime,
    version: str,
    deadline: ReadProbeDeadline | None,
    allow_denial: bool = False,
    repo_root: Path | None = None,
) -> ProbeState | None:
    """Return the verified durable state only when publication needed safe recovery."""
    from nexus.ops.monitor_probe_idle import has_null_disclosure_requests

    direct_denial = False
    denial = None
    expected = None
    previous = None
    previous_read = False
    # Leave time inside the foreground loop's deadline for transaction unwind,
    # exact readback and the existing independent denial, if it can be proven.
    write_timeout = _PAUSE_PRIMARY_WRITE_SECONDS if deadline is not None and allow_denial else None
    try:
        async with asyncio.timeout(write_timeout), factory.begin() as session:
            if deadline is not None and allow_denial:
                mark_pause_write(PauseWritePhase.ACCOUNT_LOCK)
                await lock_portfolio_account(session, account_id)
                mark_pause_write(PauseWritePhase.PRIOR_STATE)
                previous = await latest_probe_state(session, account_id)
                previous_read = True
                # Without the managed archive a null is conclusive. Otherwise
                # the full locked check must verify both reviewed originals.
                if (
                    repo_root is None
                    and type(previous) is ResearchOnlyState
                    and previous.pause_outcome is None
                    and await has_null_disclosure_requests(session, account_id)
                ):
                    direct_denial = True
                    mark_pause_write(PauseWritePhase.DENIAL_WRITE)
                    denial = await publish_probe_denial(
                        session,
                        account_id=account_id,
                        worker=worker,
                        started=started,
                        version=version,
                        previous=previous,
                        deadline=deadline,
                        operation_id=uuid4(),
                        pause_outcome="rejected",
                    )
                    mark_pause_write(PauseWritePhase.DENIAL_COMMIT)
            if not direct_denial:
                expected = await publish_probe_state(
                    session,
                    account_id=account_id,
                    worker=worker,
                    started=started,
                    version=version,
                    deadline=deadline,
                    repo_root=repo_root if allow_denial else None,
                )
                mark_pause_write(PauseWritePhase.PRIMARY_COMMIT)
    except (SQLAlchemyError, OSError, TimeoutError, RuntimeError, ValueError) as error:
        # Capture the failed phase before readback replaces it. Never log exception text.
        diagnostic = pause_diagnostic.get()
        if diagnostic is not None and diagnostic.first_failure is None:
            diagnostic.first_failure = diagnostic.write_failure_fields()
            if diagnostic.first_failure is not None:
                diagnostic.first_failure["kind"] = (
                    "timeout"
                    if isinstance(error, TimeoutError)
                    else "database"
                    if isinstance(error, SQLAlchemyError)
                    else "os_error"
                    if isinstance(error, OSError)
                    else "validation"
                    if isinstance(error, ValueError)
                    else "runtime"
                )
        if direct_denial:
            # Never publish a second denial on an ambiguous write or commit.
            if denial is None:
                raise
            return await _confirm_denial(
                factory, account_id, denial, PauseCheck.DISCLOSURE_PROVIDER_REQUESTS
            )
        if deadline is None or (expected is None and not previous_read):
            raise
        mark_pause_write(PauseWritePhase.PRIMARY_READBACK)
        async with factory.begin() as reader:
            await reader.execute(text("SET TRANSACTION READ ONLY"))
            observed = await latest_probe_state(reader, account_id)
        if expected is not None and observed == expected:
            return expected
        if not previous_read or not allow_denial or observed != previous:
            raise
        try:
            mark_pause_write(PauseWritePhase.DENIAL_WRITE)
            async with factory.begin() as session:
                denial = await publish_probe_denial(
                    session,
                    account_id=account_id,
                    worker=worker,
                    started=started,
                    version=version,
                    previous=previous,
                    deadline=deadline,
                    operation_id=uuid4(),
                    pause_outcome="rejected"
                    if isinstance(error, ValueError) and error.args == (INVALID,)
                    else "commit_unknown",
                )
                mark_pause_write(PauseWritePhase.DENIAL_COMMIT)
        except (SQLAlchemyError, OSError, TimeoutError, RuntimeError, ValueError):
            if denial is None:
                raise
        check = vars(error).get("_nexus_monitor_idle_check") if type(error) is ValueError else None
        return await _confirm_denial(factory, account_id, denial, check)
    if denial is not None:
        return await _confirm_denial(
            factory, account_id, denial, PauseCheck.DISCLOSURE_PROVIDER_REQUESTS
        )
    return None


async def _confirm_denial(
    factory: async_sessionmaker[AsyncSession],
    account_id: UUID,
    denial: DeniedProbeState | ResearchOnlyState,
    check: object,
) -> DeniedProbeState | ResearchOnlyState:
    mark_pause_write(PauseWritePhase.DENIAL_READBACK)
    async with factory.begin() as reader:
        await reader.execute(text("SET TRANSACTION READ ONLY"))
        if await latest_probe_state(reader, account_id) != denial:
            raise ValueError(INVALID)
    diagnostic = pause_diagnostic.get()
    if diagnostic is not None:
        diagnostic.outcome = denial.pause_outcome
        if denial.pause_outcome == "rejected" and isinstance(check, PauseCheck):
            diagnostic.check = check
    return denial


async def publish_and_confirm_saturation_hold(
    factory: async_sessionmaker[AsyncSession],
    *,
    account_id: UUID,
    worker: str,
    started: datetime,
    version: str,
    operation_id: UUID,
    proof: ReadProbeSaturation,
) -> SaturatedResearchOnlyState:
    from nexus.ops.monitor_probe_idle import require_monitor_probe_idle

    expected = None
    try:
        async with asyncio.timeout(_PAUSE_PRIMARY_WRITE_SECONDS), factory.begin() as session:
            await lock_portfolio_account(session, account_id)
            old = await latest_probe_state(session, account_id)
            identity = _identity(worker, started, version)
            if (
                not isinstance(old, ResearchOnlyState)
                or old.consecutive
                or old.operation_id != str(operation_id)
                or old.model_dump(include=set(identity)) != identity
            ):
                raise ValueError(INVALID)
            await require_monitor_probe_idle(session, account_id)
            await verify_research_only_binding(session, old)
            now = await _verified_host(session, worker=worker, started=started, version=version)
            expected = SaturatedResearchOnlyState.model_validate(
                {
                    **old.model_dump(),
                    "reason": SATURATION_REASON,
                    "stage": "independent_proof",
                    "stage_ms": proof.stage_ms,
                    "elapsed_ms": proof.elapsed_ms,
                    "total": old.total + 1,
                    "consecutive": 1,
                    "recorded_at": now.astimezone(UTC).isoformat(),
                    "saturation_probe_id": str(proof.probe_id),
                }
            )
            await _store_state(
                session, account_id, expected, RESEARCH_SCHEMA, same=True, expected=old
            )
            await _verified_host(session, worker=worker, started=started, version=version)
            await append_audit_event(
                session,
                actor_id=_actor(account_id),
                action=_SATURATION_AUDIT,
                schema_version=RESEARCH_SCHEMA,
                occurred_at=now,
                payload={"state": expected.model_dump(mode="json")},
            )
    except (SQLAlchemyError, OSError, TimeoutError, RuntimeError, ValueError):
        if expected is None:
            raise
    async with factory.begin() as reader:
        await reader.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        if await latest_probe_state(reader, account_id) != expected:
            raise ValueError(INVALID)
        await verify_research_only_binding(reader, expected)
        await require_saturation_audit(reader, account_id, expected)
    return expected


async def _store_state(
    session: AsyncSession,
    account_id: UUID,
    state: ProbeState,
    schema: str,
    *,
    same: bool,
    expected: ProbeState | None = None,
) -> None:
    # Account writers acquire this last. Publishers holding the shared lock do
    # not take the account lock or run provider cleanup inside the writer path.
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:scope, 0))"),
        {"scope": _SEND_SCOPE + str(account_id)},
    )
    if await latest_probe_state(session, account_id) != expected:
        raise ValueError(INVALID)
    identity = state.model_dump(include={"worker", "started", "version"})
    worker = state.worker
    actor = _actor(account_id)
    record = await session.scalar(
        select(IdempotencyRecord).where(
            IdempotencyRecord.actor_id == actor,
            IdempotencyRecord.route == ROUTE,
            IdempotencyRecord.idempotency_key == worker,
        )
    )
    if record is None:
        record = IdempotencyRecord(
            actor_id=actor,
            route=ROUTE,
            idempotency_key=worker,
            request_hash=job_input_hash({"actor": actor, **identity}),
            schema_version=schema,
        )
        session.add(record)
    elif not same:
        raise ValueError(INVALID)
    record.schema_version = schema
    record.response_payload = state.model_dump()
    _validated(record)


async def publish_probe_denial(
    session: AsyncSession,
    *,
    account_id: UUID,
    worker: str,
    started: datetime,
    version: str,
    previous: ProbeState | None,
    deadline: ReadProbeDeadline,
    operation_id: UUID,
    pause_outcome: Literal["rejected", "commit_unknown"],
) -> DeniedProbeState | ResearchOnlyState:
    """Persist denial under the existing lock without claiming monitoring is idle."""
    await lock_portfolio_account(session, account_id)
    now = await _verified_host(session, worker=worker, started=started, version=version)
    old = await latest_probe_state(session, account_id)
    if (
        old != previous
        or isinstance(
            old,
            DeniedProbeState
            | SaturatedResearchOnlyState
            | AstraIntakeHold
            | ManualUnknownResearchHold
            | SynthesisTimeoutResearchHold
            | SettledSynthesisResearchHold,
        )
        or (isinstance(old, ResearchOnlyState) and old.pause_outcome is not None)
    ):
        raise ValueError(INVALID)
    identity = _identity(worker, started, version)
    same = old is not None and old.model_dump(include=set(identity)) == identity
    if old is not None and not same and datetime.fromisoformat(old.started) >= started:
        raise ValueError(INVALID)
    if isinstance(old, ResearchOnlyState):
        if not same:
            raise ValueError(INVALID)
        research_denial = ResearchOnlyState.model_validate(
            {
                **old.model_dump(),
                "consecutive": old.consecutive + 1,
                "total": old.total + 1,
                "reason": DENY_REASON,
                "stage": deadline.stage,
                "stage_ms": deadline.stage_ms,
                "elapsed_ms": deadline.elapsed_ms,
                "pause_outcome": pause_outcome,
            }
        )
        await _store_state(
            session, account_id, research_denial, RESEARCH_SCHEMA, same=True, expected=old
        )
        return research_denial
    state = DeniedProbeState(
        **identity,
        consecutive=(old.consecutive if same and old else 0) + 1,
        total=(old.total if same and old else 0) + 1,
        reason=DENY_REASON,
        stage=deadline.stage,
        stage_ms=deadline.stage_ms,
        elapsed_ms=deadline.elapsed_ms,
        operation_id=str(operation_id),
        recorded_at=now.astimezone(UTC).isoformat(),
        prior_hash=job_input_hash(old.model_dump()) if old is not None else None,
        pause_outcome=pause_outcome,
        admitting=False,
    )
    await _store_state(session, account_id, state, DENY_SCHEMA, same=same, expected=old)
    return state
