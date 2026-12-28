"""Identify pending-read failures after the exact operation has been released."""

import asyncio
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from enum import StrEnum
from threading import Thread
from time import monotonic
from uuid import UUID

from nexus.market.object_store import ObjectIOSlotUnavailable, track_object_readers

STAGES = frozenset(
    {
        "manual_requests",
        "candidates",
        "request_events",
        "preparation",
        "independent_proof",
        "native_claims",
    }
)
BEFORE_MANUAL_REQUESTS = "before_manual_requests"
READ_PHASES = STAGES | {BEFORE_MANUAL_REQUESTS, "engine_dispose"}

INDEPENDENT_PROOF_STEPS = frozenset(
    {
        "audit_records",
        "read_scope",
        "request_binding",
        "terminal_proof",
        "fact_digests",
        "single_sol_history",
        "audit_chain",
    }
)
TERMINAL_PROOF_STEPS = frozenset(
    {
        "member_route",
        "terminal_record",
        "owner_binding",
        "sec_baseline_storage_connection",
        "sec_baseline_storage_read_timeout",
        "sec_baseline_storage_saturated",
        "sec_baseline_storage_deadline_exceeded",
        "sec_baseline_storage_unavailable",
        "sec_baseline_rejected",
        "job_reservation",
        "lease_attempt",
        "stage_evidence",
        "accounting",
        "closed_output",
        "cleanup",
        "member_disposition",
    }
)


class PauseCheck(StrEnum):
    MONITOR_ACTIVITY = "monitor_activity"
    PRICE_HISTORY = "price_history"
    MARKET_HISTORY = "market_history"
    MATERIAL_HISTORY = "material_history"
    DISCLOSURE_QUIESCENCE = "disclosure_quiescence"
    DISCLOSURE_EVENT_COUNT = "disclosure_event_count"
    DISCLOSURE_PAIR = "disclosure_pair"
    DISCLOSURE_AUDIT = "disclosure_audit"
    DISCLOSURE_PROVIDER_REQUESTS = "disclosure_provider_requests"
    DISCLOSURE_HELD_RECEIPT = "disclosure_held_receipt"


class PauseWritePhase(StrEnum):
    ACCOUNT_LOCK = "account_lock"
    PRIOR_STATE = "prior_state"
    VERIFY_IDLE = "verify_idle"
    VERIFY_HOST = "verify_host"
    CURRENT_STATE = "current_state"
    PRIMARY_WRITE = "primary_write"
    PRIMARY_COMMIT = "primary_commit"
    PRIMARY_READBACK = "primary_readback"
    DENIAL_WRITE = "denial_write"
    DENIAL_COMMIT = "denial_commit"
    DENIAL_READBACK = "denial_readback"


@dataclass
class PauseDiagnostic:
    """One foreground publication only. Never part of the durable probe state."""

    outcome: str | None = None
    check: PauseCheck | None = None
    started: float = field(default_factory=monotonic)
    since: float = 0.0
    phase: PauseWritePhase | None = None
    first_failure: dict[str, str | int] | None = None

    def write_failure_fields(self) -> dict[str, str | int] | None:
        if not isinstance(self.phase, PauseWritePhase):
            return None
        end = monotonic()
        return {
            "phase": self.phase.value,
            "phase_ms": int((end - self.since) * 1000),
            "elapsed_ms": int((end - self.started) * 1000),
        }


pause_diagnostic: ContextVar[PauseDiagnostic | None] = ContextVar("pause_diagnostic", default=None)


def mark_pause_write(phase: PauseWritePhase) -> None:
    current = pause_diagnostic.get()
    if current is not None:
        current.phase = phase
        current.since = monotonic()


@dataclass(frozen=True)
class ReadProbeDeadline:
    stage: str
    stage_ms: int
    elapsed_ms: int
    independent_proof_step: str | None = None
    terminal_proof_step: str | None = None
    read_phase_ms: tuple[tuple[str, int], ...] = ()
    reader_drain_ms: int | None = None
    cleanup_ms: int | None = None


@dataclass(frozen=True)
class ReadProbeSaturation:
    probe_id: UUID
    stage_ms: int
    elapsed_ms: int


@dataclass
class ProbeTrace:
    stage: str = "manual_requests"
    since: float = field(default_factory=monotonic)
    closed_cancel: asyncio.CancelledError | None = None
    cancelled_pool_idle: bool | None = None
    interrupted: ReadProbeDeadline | None = None
    refused_baseline_read: ObjectIOSlotUnavailable | None = None
    closed_saturation: ReadProbeSaturation | None = None
    owner: asyncio.Task[object] | None = None
    timer: asyncio.Timeout | None = None
    started: float = field(default_factory=monotonic)
    independent_proof_step: str | None = None
    terminal_proof_step: str | None = None
    entered_stage: bool = False
    phase_seconds: dict[str, float] = field(default_factory=dict)

    def accumulate_phase(self, end: float) -> None:
        phase = self.stage if self.entered_stage else BEFORE_MANUAL_REQUESTS
        if phase in READ_PHASES:
            self.phase_seconds[phase] = self.phase_seconds.get(phase, 0.0) + (end - self.since)

    def deadline(self, end: float, *, dispose_started: float | None = None) -> ReadProbeDeadline:
        # Keep persisted stage names compatible. Only diagnostics split out cleanup.
        read_end = end if dispose_started is None else dispose_started
        self.accumulate_phase(read_end)
        if dispose_started is not None:
            self.phase_seconds["engine_dispose"] = end - dispose_started
        return ReadProbeDeadline(
            self.stage,
            int((read_end - self.since) * 1000),
            int((end - self.started) * 1000),
            independent_proof_step=self.independent_proof_step,
            terminal_proof_step=self.terminal_proof_step,
            read_phase_ms=tuple(
                (phase, int(seconds * 1000)) for phase, seconds in self.phase_seconds.items()
            ),
        )


trace: ContextVar[ProbeTrace | None] = ContextVar("pending_probe", default=None)


def probe_stage(stage: str) -> None:
    current = trace.get()
    if current is not None:
        now = monotonic()
        current.accumulate_phase(now)
        current.entered_stage = True
        current.stage = stage
        current.since = now
        current.independent_proof_step = None
        current.terminal_proof_step = None


def probe_independent_proof_step(step: str) -> None:
    current = trace.get()
    if current is not None and current.stage == "independent_proof":
        current.independent_proof_step = step
        current.terminal_proof_step = None


def probe_terminal_proof_step(step: str) -> None:
    current = trace.get()
    if current is not None and current.independent_proof_step == "terminal_proof":
        current.terminal_proof_step = step


def record_baseline_slot_refusal(error: ObjectIOSlotUnavailable) -> bool:
    current = trace.get()
    if (
        current is None
        or current.owner is None
        or current.owner is not asyncio.current_task()
        or current.stage != "independent_proof"
        or current.independent_proof_step != "terminal_proof"
    ):
        return False
    current.refused_baseline_read = error
    return True


# Includes the time spent unwinding since the original timeout. Never extend the
# read itself or let this cleanup borrow a second engine-disposal grace period.
_READER_DRAIN_SECONDS = 0.5


@dataclass(frozen=True)
class ProbeTimeout:
    timer_expired: bool
    cleanup_confirmed: bool
    same_cancel: bool
    interrupted: bool
    active_readers: bool
    pool_idle: bool | None
    drain_ms: int | None
    read_phase_ms: tuple[tuple[str, int], ...]
    cleanup_ms: int | None = None


async def _drain_readers(readers: list[Thread], deadline: float) -> bool:
    """Only observe the original workers. Never join on the event loop or issue more IO."""
    loop = asyncio.get_running_loop()
    existing = tuple(readers)
    cutoff = deadline + _READER_DRAIN_SECONDS
    while (remaining := cutoff - loop.time()) > 0 and len(readers) == len(existing):
        if not any(reader.is_alive() for reader in existing):
            return loop.time() <= cutoff
        await asyncio.sleep(min(0.01, remaining))
    return False


def _mark_timeout(
    error: Exception, current: ProbeTrace, readers: list[Thread], drain_ms: int | None
) -> None:
    """Explain a rejected pause without logging the exception or any read inputs."""
    try:
        closed = current.closed_cancel
        interrupted = current.interrupted
        setattr(
            error,
            "_nexus_probe_timeout",
            ProbeTimeout(
                timer_expired=current.timer is not None and current.timer.expired(),
                cleanup_confirmed=closed is not None,
                same_cancel=closed is not None and closed is error.__cause__,
                interrupted=interrupted is not None,
                active_readers=any(reader.is_alive() for reader in readers),
                pool_idle=current.cancelled_pool_idle,
                drain_ms=drain_ms,
                cleanup_ms=interrupted.cleanup_ms if interrupted else None,
                read_phase_ms=interrupted.read_phase_ms if interrupted else (),
            ),
        )
    except Exception:
        # Metadata must not mask the original failure.
        pass


async def bounded_probe(
    read: Callable[[], Awaitable[bool]], timer: asyncio.Timeout
) -> bool | ReadProbeDeadline | ReadProbeSaturation:
    started = monotonic()
    current = ProbeTrace(owner=asyncio.current_task(), timer=timer, started=started, since=started)
    token = trace.set(current)
    try:
        with track_object_readers() as readers:
            try:
                async with timer:
                    result = await read()
            except ObjectIOSlotUnavailable as error:
                if (
                    not timer.expired()
                    and current.refused_baseline_read is error
                    and current.closed_saturation is not None
                    and not any(thread.is_alive() for thread in readers)
                ):
                    return current.closed_saturation
                raise
            except TimeoutError as error:
                drain_ms = None
                # The interrupted read has already unwound. Report that time
                # separately from any wait for still-active object readers.
                if current.interrupted is not None:
                    elapsed = int((monotonic() - started) * 1000)
                    current.interrupted = replace(
                        current.interrupted,
                        cleanup_ms=max(0, elapsed - current.interrupted.elapsed_ms),
                    )
                if (
                    timer.expired()
                    and current.closed_cancel is not None
                    and error.__cause__ is current.closed_cancel
                    and current.interrupted is not None
                    and current.cancelled_pool_idle is True
                ):
                    if not any(thread.is_alive() for thread in readers):
                        return current.interrupted
                    owner = current.owner
                    deadline = timer.when()
                    if (
                        deadline is not None
                        and owner is not None
                        and owner is asyncio.current_task()
                        and not owner.cancelling()
                    ):
                        start = monotonic()
                        interrupted = current.interrupted
                        drained = await _drain_readers(readers, deadline)
                        drain_ms = int((monotonic() - start) * 1000)
                        if (
                            drained
                            and current.interrupted is interrupted
                            and current.cancelled_pool_idle is True
                            and not owner.cancelling()
                            and error.__cause__ is current.closed_cancel
                            and not any(thread.is_alive() for thread in readers)
                        ):
                            return replace(interrupted, reader_drain_ms=drain_ms)
                _mark_timeout(error, current, readers, drain_ms)
                raise
            except Exception as error:
                if timer.expired():
                    _mark_timeout(error, current, readers, None)
                raise
            if timer.expired() or not isinstance(result, bool):
                raise RuntimeError("MANUAL_RESULT_UNKNOWN")
            return result
    finally:
        trace.reset(token)
