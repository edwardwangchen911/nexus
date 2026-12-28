"""Failure-only timing for a host heartbeat, including cancelled database waits."""

import asyncio
import json
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from time import monotonic_ns, process_time_ns


class HeartbeatPhase(StrEnum):
    ACTIVATION = "activation"
    CONNECTION = "database_connection"
    ACCOUNT_LOCK = "account_lock"
    HOLD_VALIDATION = "hold_validation"
    WRITE = "heartbeat_write"
    TRANSACTION = "database_transaction"
    CLEANUP = "database_cleanup"


class ActivationStep(StrEnum):
    MAINTENANCE = "maintenance"
    SERVICE_STATE = "service_state"
    RECEIPT = "receipt"
    CONFIGURATION = "configuration"
    BOOT = "boot"
    PROCESS_OWNER = "process_owner"
    PROCESS_LINK = "process_link"
    PROCESS_STATUS = "process_status"
    PROCESS_BINDING = "process_binding"
    REVISION = "revision"
    CHECKOUT = "checkout"
    RECHECK = "recheck"


@dataclass(frozen=True)
class _Progress:
    started: int
    step: ActivationStep | None = None
    since: int = 0
    finished: int | None = None


class ActivationTiming:
    """A late or cancelled to_thread await may have no worker exception to inspect."""

    def __init__(self) -> None:
        self._queued = monotonic_ns()
        self.progress: _Progress | None = None

    @contextmanager
    def running(self) -> Iterator[None]:
        self.progress = _Progress(monotonic_ns())
        token = _activation_timing.set(self)
        try:
            yield
        finally:
            _activation_timing.reset(token)
            self.progress = _Progress(self.progress.started, finished=monotonic_ns())

    def fields(self) -> dict[str, str | int]:
        # The worker publishes immutable snapshots. Never join a late thread
        # or accept a result based on this diagnostic sample.
        state = self.progress
        now = monotonic_ns()
        queued = now if state is None else state.started
        fields: dict[str, str | int] = {"activation_queue_ms": (queued - self._queued) // 1_000_000}
        if state is None:
            fields["activation_thread"] = "queued"
            return fields
        fields["activation_worker_ms"] = ((state.finished or now) - state.started) // 1_000_000
        if state.finished is not None:
            fields["activation_thread"] = "finished"
            fields["activation_return_ms"] = (now - state.finished) // 1_000_000
        else:
            fields["activation_thread"] = "running"
            if isinstance(state.step, ActivationStep):
                fields["activation_in_flight"] = state.step.value
                fields["activation_in_flight_ms"] = (now - state.since) // 1_000_000
        return fields


_activation_timing: ContextVar[ActivationTiming | None] = ContextVar(
    "activation_timing", default=None
)


@contextmanager
def activation_step(step: ActivationStep) -> Iterator[None]:
    """Carry the innermost fixed identity check across asyncio.to_thread."""
    timing = _activation_timing.get()
    previous = timing.progress if timing is not None else None
    if timing is not None and previous is not None:
        timing.progress = _Progress(previous.started, step, monotonic_ns())
    try:
        yield
    except Exception as error:
        try:
            vars(error).setdefault("_nexus_activation_step", step)
        except Exception:
            pass
        raise
    finally:
        if timing is not None:
            timing.progress = previous


def _activation_error(error: BaseException) -> str:
    if isinstance(error, subprocess.TimeoutExpired):
        return "dependency_timeout"
    if isinstance(error, subprocess.SubprocessError):
        return "dependency_failed"
    if isinstance(error, FileNotFoundError):
        return "missing"
    if isinstance(error, PermissionError):
        return "permission"
    if isinstance(error, OSError):
        return "io"
    if isinstance(error, json.JSONDecodeError | UnicodeError | KeyError | TypeError):
        return "malformed"
    if isinstance(error, ValueError):
        return "invalid_identity"
    return "unexpected_exception"


class FirstPulsePhase(StrEnum):
    ACTIVATION = "activation"
    CONFIGURATION = "configuration"
    SETUP = "setup"
    TRANSACTION = "database_transaction"
    SCHEMA = "schema"
    ACCOUNT_LOCK = "account_lock"
    WRITE = "heartbeat_write"
    PUBLICATION = "publication"
    ORIGIN = "replacement_origin"
    HISTORY = "account_history"
    SEAL = "history_seal"
    ACCOUNTING = "research_accounting"
    STATE = "state_publication"
    RECHECK = "activation_recheck"
    REFRESH = "heartbeat_refresh"
    FLUSH = "flush"
    COMMIT = "commit"
    READBACK = "readback"
    CLEANUP = "cleanup"


class FirstPulseTrace:
    """One startup only. CPU measures the process, not PostgreSQL or object storage."""

    def __init__(self) -> None:
        self.started = monotonic_ns()
        self.cpu_started = process_time_ns()
        self.mark(FirstPulsePhase.ACTIVATION)

    def mark(self, phase: FirstPulsePhase) -> None:
        self.phase = phase
        self.since = monotonic_ns()
        self.cpu_since = process_time_ns()

    def fields(self) -> dict[str, str | int]:
        now, cpu = monotonic_ns(), process_time_ns()
        return {
            "phase": self.phase.value,
            "phase_elapsed_ms": (now - self.since) // 1_000_000,
            "phase_cpu_ms": (cpu - self.cpu_since) // 1_000_000,
            "elapsed_ms": (now - self.started) // 1_000_000,
            "cpu_ms": (cpu - self.cpu_started) // 1_000_000,
        }


class PulseRefusal(StrEnum):
    CLOCK_INVALID = "clock_invalid"
    BEFORE_START = "before_start"
    ROW_CHANGED = "row_changed"
    NOT_ADVANCING = "not_advancing"
    UPDATE_GUARD = "update_guard"
    RETURNING_MISMATCH = "returning_mismatch"
    COMPLETION_CLOCK_INVALID = "completion_clock_invalid"
    PREVIOUS_EXPIRED = "previous_expired"
    COMPLETED_BEFORE_SEEN = "completed_before_seen"


@dataclass(frozen=True)
class PulseDiagnostic:
    """No absolute times or identities. Bound host-minus-DB skew by the SELECT round trip."""

    refusal: PulseRefusal
    advance: timedelta | None = None
    completion: timedelta | None = None
    host_before: timedelta | None = None
    host_after: timedelta | None = None


@dataclass(frozen=True)
class _HeartbeatFailure:
    phase: HeartbeatPhase
    elapsed_ms: int


@contextmanager
def heartbeat_phase(phase: HeartbeatPhase) -> Iterator[None]:
    started = monotonic_ns()
    try:
        yield
    except (Exception, asyncio.CancelledError) as error:
        try:
            if getattr(error, "_nexus_heartbeat_failure", None) is None:
                setattr(
                    error,
                    "_nexus_heartbeat_failure",
                    _HeartbeatFailure(phase, (monotonic_ns() - started) // 1_000_000),
                )
        except Exception:
            # Preserve the original failure and cancellation semantics.
            pass
        raise


def heartbeat_failure_fields(error: BaseException | None) -> dict[str, str | int]:
    """Read fixed labels only, including from the cause retained by asyncio.timeout."""
    seen: set[int] = set()
    fields: dict[str, str | int] = {}
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        step = vars(error).get("_nexus_activation_step")
        if isinstance(step, ActivationStep) and "heartbeat_activation_step" not in fields:
            fields["heartbeat_activation_step"] = step.value
            fields["heartbeat_activation_error"] = _activation_error(error)
        pulse = vars(error).get("_nexus_pulse_diagnostic")
        if (
            type(pulse) is PulseDiagnostic
            and type(pulse.refusal) is PulseRefusal
            and "heartbeat_refusal" not in fields
        ):
            fields["heartbeat_refusal"] = pulse.refusal.value
            for name, interval in (
                ("heartbeat_advance_us", pulse.advance),
                ("heartbeat_completion_us", pulse.completion),
                ("heartbeat_host_minus_db_before_us", pulse.host_before),
                ("heartbeat_host_minus_db_after_us", pulse.host_after),
            ):
                if type(interval) is timedelta and -timedelta(days=1) < interval < timedelta(
                    days=1
                ):
                    fields[name] = interval // timedelta(microseconds=1)
        failure = vars(error).get("_nexus_heartbeat_failure")
        if (
            "heartbeat_phase" not in fields
            and isinstance(failure, _HeartbeatFailure)
            and isinstance(failure.phase, HeartbeatPhase)
            and type(failure.elapsed_ms) is int
            and failure.elapsed_ms >= 0
        ):
            fields["heartbeat_phase"] = failure.phase.value
            fields["heartbeat_phase_elapsed_ms"] = failure.elapsed_ms
        error = error.__cause__ or error.__context__
    return fields
