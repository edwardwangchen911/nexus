"""Failure-only timing for a host heartbeat, including cancelled database waits."""

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from time import monotonic_ns


class HeartbeatPhase(StrEnum):
    ACTIVATION = "activation"
    ACCOUNT_LOCK = "account_lock"
    HOLD_VALIDATION = "hold_validation"
    WRITE = "heartbeat_write"
    TRANSACTION = "database_transaction"
    CLEANUP = "database_cleanup"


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
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        failure = vars(error).get("_nexus_heartbeat_failure")
        if (
            isinstance(failure, _HeartbeatFailure)
            and isinstance(failure.phase, HeartbeatPhase)
            and type(failure.elapsed_ms) is int
            and failure.elapsed_ms >= 0
        ):
            return {
                "heartbeat_phase": failure.phase.value,
                "heartbeat_phase_elapsed_ms": failure.elapsed_ms,
            }
        error = error.__cause__ or error.__context__
    return {}
