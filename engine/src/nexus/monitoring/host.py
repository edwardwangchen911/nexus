"""One bounded background price scan per observed UTC five-minute bucket."""

from asyncio import (
    CancelledError,
    Task,
    create_task,
    current_task,
    get_running_loop,
    shield,
    timeout_at,
)
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from contextvars import ContextVar
from datetime import datetime
from math import isfinite

from nexus.agents.codex_versions import (
    BOUNDED_RESEARCH_HANDLER_TIMEOUT_SECONDS,
    CAPACITY_PRECLAIM_TIMEOUT_SECONDS,
)
from nexus.domain.time import require_utc

# Preserve an existing scheduled research slot without changing Worker deadlines.
INCREMENT_ACTION_HEADROOM_SECONDS = (
    CAPACITY_PRECLAIM_TIMEOUT_SECONDS + BOUNDED_RESEARCH_HANDLER_TIMEOUT_SECONDS + 90
)


# One exact filing (60s), one bounded market preparation (300s), short
# transactions and durable closeout (60s). Worker/model deadlines stay unchanged.
BATCH_PREPARATION_HEADROOM_SECONDS = 420
# A reused SEC capture may already be 15s old in its 300s freshness window.
MONITOR_WORK_BUDGET_SECONDS = 285.0
_MAX_PREPARATION_SECONDS = 240.0
_MAX_SCAN_SECONDS = 90.0
_OBSERVATION_SOURCES = ("disclosure", "research_bridge", "price")


preparation_deadline: ContextVar[float | None] = ContextVar(
    "monitor_preparation_deadline", default=None
)


_scan_rollback: ContextVar[tuple[Task[object] | None, bool] | None] = ContextVar(
    "monitor_scan_rollback", default=None
)


def confirm_scan_rollback() -> None:
    """Only the scan transaction's owning task can confirm its completed cleanup."""
    value = _scan_rollback.get()
    if value is not None and value[0] is current_task():
        _scan_rollback.set((value[0], True))


class PriceMonitorCoordinator:
    """Coordinate scans on one host event loop, without blocking its heartbeat.

    A new bucket is consumed even when a prior scan is still busy. There is no
    catch-up, same-bucket retry, or wall-clock rollback replay. The callback must
    cooperate with asyncio cancellation, including cleaning up its own resources.
    """

    def __init__(
        self,
        scan: Callable[[], Awaitable[object]],
        *,
        timeout_seconds: float = _MAX_SCAN_SECONDS,
        prepare: Callable[[datetime], Awaitable[object]] | None = None,
        after_scan: Callable[[datetime, object], Awaitable[None]] | None = None,
        preparation_timeout_seconds: float = _MAX_PREPARATION_SECONDS,
        scan_turn: Callable[[], AbstractAsyncContextManager[None]] | None = None,
    ) -> None:
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, int | float)
            or not isfinite(timeout_seconds)
            or timeout_seconds <= 0
        ):
            raise ValueError("MONITOR_SCAN_TIMEOUT_INVALID")
        if (
            isinstance(preparation_timeout_seconds, bool)
            or not isinstance(preparation_timeout_seconds, int | float)
            or not isfinite(preparation_timeout_seconds)
            or preparation_timeout_seconds <= 0
        ):
            raise ValueError("MONITOR_OBSERVATION_TIMEOUT_INVALID")
        self._scan_turn = scan_turn
        self._prepare = prepare
        self._after_scan = after_scan
        self._preparation_timeout_seconds = min(
            float(preparation_timeout_seconds), _MAX_PREPARATION_SECONDS
        )
        self._scan = scan
        self._timeout_seconds = min(float(timeout_seconds), _MAX_SCAN_SECONDS)
        self._task: Task[None] | None = None
        self._closed = False
        self._scan_rollback_confirmed = False
        self._last_bucket: datetime | None = None
        self._scan_bucket: datetime | None = None
        self._last_diagnostic: str | None = None
        self._diagnostic_bucket: datetime | None = None
        self._incomplete_sources: tuple[str, ...] = ()

    @property
    def busy(self) -> bool:
        return self._task is not None and not self._task.done()

    @property
    def pause_confirmed(self) -> bool:
        """Execution is quiet; a failed scan is not a successful business check."""
        return not self.busy and (
            self._last_diagnostic is None
            or (self._last_diagnostic == "MONITOR_SCAN_TIMEOUT" and self._scan_rollback_confirmed)
        )

    @property
    def last_bucket(self) -> datetime | None:
        return self._last_bucket

    @property
    def scan_bucket(self) -> datetime | None:
        """The running task's original bucket, even when a newer kick was skipped."""
        return self._scan_bucket

    @property
    def last_diagnostic(self) -> str | None:
        return self._last_diagnostic

    @property
    def diagnostic_bucket(self) -> datetime | None:
        return self._diagnostic_bucket

    @property
    def diagnostic_sources(self) -> tuple[str, ...]:
        if self._last_diagnostic != "MONITOR_OBSERVATIONS_INCOMPLETE":
            return ()
        return self._incomplete_sources

    def kick(self, now: datetime, *, dispatched_at: datetime | None = None) -> bool:
        """Synchronously start at most one scan, returning whether one started."""
        if self._closed:
            return False
        utc = require_utc(now)
        bucket = utc.replace(minute=(utc.minute // 5) * 5, second=0, microsecond=0)
        if self._last_bucket is not None and bucket <= self._last_bucket:
            return False
        self._last_bucket = bucket
        if self.busy:
            return False
        self._last_diagnostic = None
        self._scan_rollback_confirmed = False
        self._diagnostic_bucket = None
        self._incomplete_sources = ()
        # Anchor both limits before scheduling. Neither queueing nor waiting for
        # the account turn can move the end of the observed UTC bucket.
        started = get_running_loop().time()
        # A heartbeat is timestamped before its database write. Charge that
        # delay to the original bucket, without dispatching the following one.
        sent = utc if dispatched_at is None else max(utc, require_utc(dispatched_at))
        bucket_left = 300.0 - (sent - bucket).total_seconds()
        work_deadline = started + min(MONITOR_WORK_BUDGET_SECONDS, bucket_left)
        deadline_at = min(started + self._preparation_timeout_seconds, work_deadline)
        self._task = create_task(
            self._run_scan(bucket, deadline_at, work_deadline), name="nexus-price-monitor"
        )
        return True

    async def _run_scan(self, bucket: datetime, deadline_at: float, work_deadline: float) -> None:
        clock = get_running_loop().time
        phase = "observations" if self._prepare is not None else "scan"
        prepared: object = None
        # A busy kick still consumes last_bucket but cannot retarget this scan.
        self._scan_bucket = bucket
        try:
            if clock() >= work_deadline:
                self._last_diagnostic = "MONITOR_SCAN_MISSED_BUCKET"
                return
            if self._prepare is not None:
                try:
                    if clock() >= deadline_at:
                        raise TimeoutError
                    async with timeout_at(deadline_at):
                        token = preparation_deadline.set(deadline_at)
                        try:
                            prepared = await self._prepare(bucket)
                        finally:
                            preparation_deadline.reset(token)
                    if isinstance(prepared, dict) and prepared.get("status") in {
                        "partial",
                        "unknown",
                        "blocked",
                        "unavailable",
                    }:
                        self._last_diagnostic = "MONITOR_OBSERVATIONS_INCOMPLETE"
                        sources = prepared.get("incomplete_sources")
                        if isinstance(sources, tuple):
                            self._incomplete_sources = tuple(
                                source for source in _OBSERVATION_SOURCES if source in sources
                            )
                except TimeoutError:
                    self._last_diagnostic = "MONITOR_OBSERVATIONS_TIMEOUT"
                except Exception:
                    self._last_diagnostic = "MONITOR_OBSERVATIONS_FAILED"
            # Keep the account turn through scan transaction cleanup. Optional
            # preparation after a committed scan reacquires its own short turns.
            if clock() >= work_deadline:
                self._last_diagnostic = "MONITOR_SCAN_MISSED_BUCKET"
                return
            async with AsyncExitStack() as stack:
                if self._scan_turn is not None:
                    phase = "observations"
                    try:
                        # Exhausted preparation permits only an immediately free turn.
                        async with timeout_at(deadline_at):
                            await stack.enter_async_context(self._scan_turn())
                    except TimeoutError:
                        self._last_diagnostic = "MONITOR_OBSERVATIONS_TIMEOUT"
                        return
                phase = "scan"
                scan_start = clock()
                # An expired asyncio timeout cancels only at the next suspension.
                # Do not even enter a callback when the budget is exhausted.
                if scan_start >= work_deadline:
                    self._last_diagnostic = "MONITOR_SCAN_MISSED_BUCKET"
                    return
                scan_timeout = timeout_at(min(scan_start + self._timeout_seconds, work_deadline))
                rollback_token = _scan_rollback.set((current_task(), False))
                try:
                    async with scan_timeout:
                        result = await self._scan()
                finally:
                    proof = _scan_rollback.get()
                    self._scan_rollback_confirmed = (
                        scan_timeout.expired()
                        and proof is not None
                        and proof[0] is current_task()
                        and proof[1]
                    )
                    _scan_rollback.reset(rollback_token)
            if isinstance(result, dict) and result.get("status") == "missed_bucket":
                self._last_diagnostic = "MONITOR_SCAN_MISSED_BUCKET"
            if (
                self._after_scan is not None
                and isinstance(result, dict)
                and result.get("status") == "scanned"
                and self._last_diagnostic is None
                and clock() < deadline_at
            ):
                phase = "observations"
                token = preparation_deadline.set(deadline_at)
                try:
                    async with timeout_at(deadline_at):
                        await self._after_scan(bucket, prepared)
                except TimeoutError:
                    self._last_diagnostic = "MONITOR_OBSERVATIONS_TIMEOUT"
                except Exception:
                    self._last_diagnostic = "MONITOR_OBSERVATIONS_FAILED"
                finally:
                    preparation_deadline.reset(token)
        except TimeoutError:
            self._last_diagnostic = "MONITOR_SCAN_TIMEOUT"
        except CancelledError:
            self._last_diagnostic = (
                "MONITOR_OBSERVATIONS_CANCELLED"
                if phase == "observations"
                else "MONITOR_SCAN_CANCELLED"
            )
        except Exception:
            # Never retain or expose provider/DB exception text or callback data.
            self._last_diagnostic = "MONITOR_SCAN_FAILED"
        finally:
            self._scan_bucket = None
            if self._last_diagnostic is not None:
                self._diagnostic_bucket = bucket

    async def close(self) -> None:
        """Stop admissions and collect the owned scan, including on cancellation."""
        self._closed = True
        task = self._task
        if task is None:
            return
        try:
            await shield(task)
        except CancelledError:
            task.cancel()
            try:
                await task
            except CancelledError:
                # A task cancelled before its coroutine starts cannot catch it.
                pass
            raise
