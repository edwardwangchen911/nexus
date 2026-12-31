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
from dataclasses import dataclass
from datetime import datetime, timedelta
from math import isfinite
from uuid import UUID

from nexus.agents.codex_versions import (
    BOUNDED_RESEARCH_HANDLER_TIMEOUT_SECONDS,
    CAPACITY_PRECLAIM_TIMEOUT_SECONDS,
)
from nexus.domain.time import require_utc
from nexus.monitoring.scan_withdrawal import INVALID, WITHDRAWN, LocalScan

# Preserve an existing scheduled research slot without changing Worker deadlines.
INCREMENT_ACTION_HEADROOM_SECONDS = (
    CAPACITY_PRECLAIM_TIMEOUT_SECONDS + BOUNDED_RESEARCH_HANDLER_TIMEOUT_SECONDS + 90
)


# One exact filing (60s), one bounded market preparation (300s), short
# transactions and durable closeout (60s). Worker/model deadlines stay unchanged.
BATCH_PREPARATION_HEADROOM_SECONDS = 420
# Reused captures may be 15s old; all remaining work keeps their 300s window.
MONITOR_WORK_BUDGET_SECONDS = 285.0
_MAX_PREPARATION_SECONDS = 240.0
_MAX_SCAN_SECONDS = 90.0
_OBSERVATION_SOURCES = ("disclosure", "research_bridge", "price")
DISCLOSURE_PRECLAIM_PHASES = ("before_queue", "account_turn", "before_claim", "account_busy")
CLOSED_RECONCILIATION_DEFERRED = "MONITOR_CLOSED_RECONCILIATION_DEFERRED"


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


def _verified_market_close(result: object) -> bool:
    """Exact no-work result from the host's authoritative calendar check."""
    return (
        type(result) is dict
        and len(result) == 5
        and type(result.get("status")) is str
        and result["status"] == "market_closed"
        and result.get("execution_locked") is True
        and result.get("job_created") is False
        and all(
            type(result.get(key)) is int and result[key] == 0
            for key in ("model_requests", "provider_requests")
        )
    )


def _scanned_disclosure_gap(bucket: datetime, prepared: object, result: object) -> bool:
    """A current scan committed after SEC stopped before the next claim."""
    if not isinstance(prepared, dict) or not isinstance(result, dict):
        return False
    sources = prepared.get("sources")
    if not isinstance(sources, dict):
        return False
    disclosure = sources.get("disclosure")
    price = sources.get("price")
    candidates = prepared.get("official_candidates")
    try:
        observed = require_utc(datetime.fromisoformat(result["observed_at"]))
    except (KeyError, ValueError, TypeError):
        return False
    return (
        prepared.get("status") == "partial"
        and prepared.get("scheduled_at") == bucket.isoformat()
        and prepared.get("incomplete_sources") == ("disclosure",)
        and prepared.get("job_created") is False
        and isinstance(candidates, dict)
        and candidates.get("status") in ("observed", "skipped")
        and isinstance(price, dict)
        and price.get("status") in ("prepared", "skipped")
        and isinstance(disclosure, dict)
        and disclosure.get("reason") == "SEC_INDEX_REFRESH_TIMEOUT"
        and disclosure.get("claim_phase") in DISCLOSURE_PRECLAIM_PHASES
        and isinstance(disclosure.get("items"), list)
        and disclosure.get("status") == ("partial" if disclosure["items"] else "unknown")
        and all(
            isinstance(item, dict)
            and item.get("status") == "refreshed"
            and item.get("operation_id")
            and item.get("receipt_id")
            for item in disclosure["items"]
        )
        and result.get("status") == "scanned"
        and bucket <= observed < bucket + timedelta(minutes=5)
        and result.get("provider_requests") == 0
        and all(
            item.get("execution_locked") is True
            and type(item.get("model_requests")) is int
            and item["model_requests"] == 0
            and type(item.get("provider_requests")) is int
            and item["provider_requests"] >= 0
            for item in (prepared, disclosure, result)
        )
    )


@dataclass(frozen=True, slots=True)
class _DeferredBucket:
    bucket: datetime
    last_dispatch: datetime
    preparation_deadline: float
    work_deadline: float


class PriceMonitorCoordinator:
    """Coordinate scans on one host event loop, without blocking its heartbeat.

    Only a newer heartbeat in the same bucket can admit a never-started scan
    after a busy turn. There is no queue, catch-up, retry, or rollback replay.
    Callbacks must cooperate with cancellation and clean up their own resources.
    """

    def __init__(
        self,
        scan: Callable[[], Awaitable[object]],
        *,
        # Full persisted-account reconciliation precedes discovery. The current
        # complete-data path takes 24-59s under observed load. Allow 90s,
        # capped below by the remaining whole-turn budget. No retry or
        # catch-up is introduced.
        timeout_seconds: float = _MAX_SCAN_SECONDS,
        prepare: Callable[[datetime], Awaitable[object]] | None = None,
        after_scan: Callable[[datetime, object], Awaitable[None]] | None = None,
        preparation_timeout_seconds: float = _MAX_PREPARATION_SECONDS,
        begin_scan_priority: Callable[[], Callable[[], None]] | None = None,
        scan_turn: Callable[[], AbstractAsyncContextManager[None]] | None = None,
        on_diagnostic: Callable[[datetime, str, tuple[str, ...]], None] | None = None,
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
        self._on_diagnostic = on_diagnostic
        self._deferred: _DeferredBucket | None = None
        self._begin_scan_priority = begin_scan_priority
        self._scan_turn = scan_turn
        self._prepare = prepare
        self._after_scan = after_scan
        self._preparation_timeout_seconds = min(
            float(preparation_timeout_seconds), _MAX_PREPARATION_SECONDS
        )
        self._scan = scan
        self._timeout_seconds = min(float(timeout_seconds), _MAX_SCAN_SECONDS)
        self._task: Task[bool] | None = None
        self._local_scan: LocalScan | None = None
        self._closed = False
        self._scan_rollback_confirmed = False
        self._preparation_unconfirmed = False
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
            or self._last_diagnostic == CLOSED_RECONCILIATION_DEFERRED  # No scan started.
            or (self._last_diagnostic == "MONITOR_SCAN_TIMEOUT" and self._scan_rollback_confirmed)
        )

    @property
    def can_verify_formal_hold(self) -> bool:
        """Only permits the existing locked audit. Keep normal pause and coverage unchanged."""
        task = self._task
        return (
            self._last_diagnostic == "MONITOR_OBSERVATIONS_INCOMPLETE"
            and self._diagnostic_bucket == self._last_bucket
            and self._deferred is None
            and task is not None
            and task.done()
            and not task.cancelling()
            and not task.cancelled()
            and task.exception() is None
            and task.result() is True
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

    def _report(self, bucket: datetime, code: str, sources: tuple[str, ...] = ()) -> None:
        if self._on_diagnostic is not None:
            self._on_diagnostic(bucket, code, sources)

    async def withdraw_for_loss(self, account: UUID) -> None:
        """Request a rollback, never cancel a task or release its bucket."""
        scope = self._local_scan
        if scope is None or not scope.request(account, self._task, self._scan_bucket):
            return
        await shield(scope.task)
        if (
            self._task is not scope.task
            or scope.task.cancelling()
            or not scope.released
            or self._last_diagnostic != WITHDRAWN
            or self._diagnostic_bucket != scope.bucket
        ):
            raise ValueError(INVALID)

    def kick(
        self,
        now: datetime,
        *,
        dispatched_at: datetime | None = None,
        confirmed_research_loss: bool = False,
    ) -> bool:
        """Synchronously start at most one scan, returning whether one started."""
        if self._closed:
            return False
        utc = require_utc(now)
        bucket = utc.replace(minute=(utc.minute // 5) * 5, second=0, microsecond=0)
        if self._last_bucket is not None and bucket < self._last_bucket:
            return False
        deferred = self._deferred
        if bucket == self._last_bucket and (deferred is None or utc <= deferred.last_dispatch):
            return False
        # Charge heartbeat persistence to the original bucket. A later pulse
        # may shorten either limit, but must never replenish the first budget.
        started = get_running_loop().time()
        sent = utc if dispatched_at is None else max(utc, require_utc(dispatched_at))
        bucket_left = 300.0 - (sent - bucket).total_seconds()
        work_deadline = started + min(MONITOR_WORK_BUDGET_SECONDS, bucket_left)
        deadline_at = min(started + self._preparation_timeout_seconds, work_deadline)
        self._last_bucket = bucket
        self._deferred = None
        if deferred is not None:
            if bucket != deferred.bucket:
                self._report(deferred.bucket, "MONITOR_SCAN_SKIPPED_BUSY")
            else:
                if not self.busy and (not self.pause_confirmed or self._preparation_unconfirmed):
                    # Keep the preceding task's diagnostic and rollback proof intact.
                    self._report(bucket, "MONITOR_SCAN_SKIPPED_UNCONFIRMED")
                    return False
                deadline_at = min(deadline_at, deferred.preparation_deadline)
                work_deadline = min(work_deadline, deferred.work_deadline)
        if self.busy or (deferred is not None and bucket == deferred.bucket):
            if started >= work_deadline:
                self._report(bucket, "MONITOR_SCAN_MISSED_BUCKET")
                return False
            if self._prepare is not None and started >= deadline_at:
                self._report(bucket, "MONITOR_OBSERVATIONS_TIMEOUT")
                return False
            if self.busy:
                self._deferred = _DeferredBucket(bucket, sent, deadline_at, work_deadline)
                return False
        self._last_diagnostic = None
        self._scan_rollback_confirmed = False
        self._preparation_unconfirmed = False
        self._diagnostic_bucket = None
        self._incomplete_sources = ()
        self._task = create_task(
            self._run_scan(
                bucket, deadline_at, work_deadline, started + bucket_left, confirmed_research_loss
            ),
            name="nexus-price-monitor",
        )
        return True

    async def _run_scan(
        self,
        bucket: datetime,
        deadline_at: float,
        work_deadline: float,
        bucket_end: float,
        confirmed_research_loss: bool,
    ) -> bool:
        self._scan_bucket = bucket
        clock = get_running_loop().time
        phase = "observations" if self._prepare is not None else "scan"
        prepared: object = None
        local: LocalScan | None = None
        release_priority: Callable[[], None] | None = None
        try:
            if clock() >= work_deadline:
                self._last_diagnostic = "MONITOR_SCAN_MISSED_BUCKET"
                return False
            if self._prepare is not None:
                # Local preparation verifies activation. A task still queued at
                # that deadline cannot start the scan without that check.
                if clock() >= deadline_at:
                    self._last_diagnostic = "MONITOR_OBSERVATIONS_TIMEOUT"
                    return False
                if self._begin_scan_priority is not None and self._scan_turn is not None:
                    release_priority = self._begin_scan_priority()
                try:
                    async with timeout_at(deadline_at):
                        token = preparation_deadline.set(deadline_at)
                        try:
                            prepared = await self._prepare(bucket)
                        finally:
                            preparation_deadline.reset(token)
                    if isinstance(prepared, dict) and prepared.get("status") == "missed_bucket":
                        self._last_diagnostic = "MONITOR_SCAN_MISSED_BUCKET"
                        return False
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
            ready = clock()
            if ready >= work_deadline:
                self._last_diagnostic = "MONITOR_SCAN_MISSED_BUCKET"
                return False
            # Reconciliation can own the account lock for the entire scan.
            # After losing the research child the parent's next held heartbeat
            # needs that same lock. Leave this no-capture turn for the next
            # ordinary or open bucket. Do not carry a loss flag between kicks.
            closed = (
                self._scan_turn is not None
                and self._last_diagnostic is None
                and _verified_market_close(prepared)
            )
            late_close = closed and bucket_end <= work_deadline
            if (closed and confirmed_research_loss is True) or (
                late_close and ready + self._timeout_seconds > bucket_end
            ):
                self._last_diagnostic = CLOSED_RECONCILIATION_DEFERRED
                return False
            async with AsyncExitStack() as stack:
                if self._scan_turn is not None:
                    phase = "observations"
                    try:
                        # Exhausted preparation permits only an immediately free turn.
                        async with timeout_at(deadline_at):
                            await stack.enter_async_context(self._scan_turn())
                    except TimeoutError:
                        self._last_diagnostic = "MONITOR_OBSERVATIONS_TIMEOUT"
                        return False
                # The account turn now protects the scan through transaction
                # cleanup. No optional post-scan work can hold up the trigger.
                if release_priority is not None:
                    release_priority()
                    release_priority = None
                phase = "scan"
                scan_start = clock()
                # An expired asyncio timeout cancels only at the next suspension.
                # Do not even enter a callback when the budget is exhausted.
                if scan_start >= work_deadline:
                    self._last_diagnostic = "MONITOR_SCAN_MISSED_BUCKET"
                    return False
                if late_close and scan_start + self._timeout_seconds > bucket_end:
                    self._last_diagnostic = CLOSED_RECONCILIATION_DEFERRED
                    return False
                scan_end = min(scan_start + self._timeout_seconds, work_deadline)
                scan_timeout = timeout_at(scan_end)
                task = current_task()
                if task is None:
                    raise ValueError(INVALID)
                self._local_scan = local = LocalScan(task, bucket, scan_end)
                rollback_token = _scan_rollback.set((task, False))
                try:
                    async with scan_timeout:
                        with local.bind():
                            result = await self._scan()
                        if local.requested:
                            raise ValueError(INVALID)
                finally:
                    proof = _scan_rollback.get()
                    cleaned = proof is not None and proof[0] is task and proof[1]
                    self._scan_rollback_confirmed = (
                        not local.requested and scan_timeout.expired() and cleaned
                    )
                    local.rolled_back = local.requested and not scan_timeout.expired() and cleaned
                    _scan_rollback.reset(rollback_token)
                    self._local_scan = None
            if isinstance(result, dict) and result.get("status") == "missed_bucket":
                self._last_diagnostic = "MONITOR_SCAN_MISSED_BUCKET"
            if self._last_diagnostic == "MONITOR_OBSERVATIONS_INCOMPLETE":
                return not scan_timeout.expired() and _scanned_disclosure_gap(
                    bucket, prepared, result
                )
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
            # A scan rollback says nothing about an earlier incomplete capture.
            self._preparation_unconfirmed = self._last_diagnostic is not None
            self._last_diagnostic = "MONITOR_SCAN_TIMEOUT"
        except CancelledError as exc:
            if local is not None and local.requested:
                local.acknowledge(exc)
                if local.released:
                    if self._last_diagnostic is not None:
                        self._preparation_unconfirmed = True
                        self._report(bucket, self._last_diagnostic, self.diagnostic_sources)
                    self._last_diagnostic = WITHDRAWN
                    return False
            self._last_diagnostic = (
                "MONITOR_OBSERVATIONS_CANCELLED"
                if phase == "observations"
                else "MONITOR_SCAN_CANCELLED"
            )
        except Exception:
            # Never retain or expose provider/DB exception text or callback data.
            self._last_diagnostic = "MONITOR_SCAN_FAILED"
        finally:
            if release_priority is not None:
                release_priority()
            self._scan_bucket = None
            if self._last_diagnostic is not None:
                self._diagnostic_bucket = bucket
                self._report(bucket, self._last_diagnostic, self.diagnostic_sources)
        return False

    async def close(self) -> None:
        """Stop admissions and collect the owned scan, including on cancellation."""
        self._closed = True
        if self._deferred is not None:
            self._report(self._deferred.bucket, "MONITOR_SCAN_SKIPPED_SHUTDOWN")
            self._deferred = None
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
