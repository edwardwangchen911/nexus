"""Event-controlled monitor scheduling never blocks unrelated model work."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from nexus.monitoring import host

NOW = datetime(2026, 10, 26, 14, 31, 27, tzinfo=UTC)
BUCKET = NOW.replace(minute=30, second=0)


@pytest.fixture
def clock(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(host, "get_running_loop", lambda: SimpleNamespace(time=lambda: now[0]))
    return now


@pytest.mark.asyncio
@pytest.mark.parametrize("scan_finished", [True, False])
async def test_optional_preparation_uses_original_deadline_after_committed_scan(scan_finished):
    calls = []
    before_deadline = None
    prepared = {"status": "refreshed"}

    @asynccontextmanager
    async def scan_turn():
        calls.append("enter-scan-turn")
        yield
        calls.append("leave-scan-turn")

    async def prepare(bucket):
        nonlocal before_deadline
        calls.append("prepare")
        before_deadline = host.preparation_deadline.get()
        return prepared

    async def scan():
        calls.append("scan")
        if not scan_finished:
            raise RuntimeError("commit status unknown")
        return {"status": "scanned"}

    async def after_scan(bucket, observations):
        calls.append("after")
        assert observations is prepared
        assert host.preparation_deadline.get() == before_deadline
        assert before_deadline is not None

    monitor = host.PriceMonitorCoordinator(
        scan, prepare=prepare, after_scan=after_scan, scan_turn=scan_turn
    )
    assert monitor.kick(NOW)
    await monitor.close()
    expected = ["prepare", "enter-scan-turn", "scan"]
    if scan_finished:
        expected.extend(["leave-scan-turn", "after"])
    assert calls == expected
    assert monitor.last_diagnostic == (None if scan_finished else "MONITOR_SCAN_FAILED")


@pytest.mark.asyncio
async def test_model_and_scan_can_progress_independently_without_overlap_or_catchup():
    model_started, model_release = asyncio.Event(), asyncio.Event()
    scan_started, scan_release, scan_done = asyncio.Event(), asyncio.Event(), asyncio.Event()
    calls = 0

    async def model():
        model_started.set()
        await model_release.wait()

    async def scan():
        nonlocal calls
        calls += 1
        scan_started.set()
        await scan_release.wait()
        scan_done.set()
        return {"checked": 1}

    model_task = asyncio.create_task(model())
    monitor = host.PriceMonitorCoordinator(scan)
    try:
        await model_started.wait()
        assert monitor.kick(NOW) is True
        assert monitor.kick(NOW + timedelta(seconds=30)) is False
        await scan_started.wait()
        assert not model_task.done() and monitor.busy
        assert monitor.kick(NOW + timedelta(minutes=5)) is False
        scan_release.set()
        await scan_done.wait()
        assert not monitor.busy and not model_task.done()
        # Only a newer heartbeat may start the still-current, unattempted bucket.
        assert not monitor.kick(NOW + timedelta(minutes=5))
        assert monitor.kick(NOW + timedelta(minutes=6))
        await asyncio.sleep(0)
        assert not monitor.kick(NOW + timedelta(minutes=7))
        assert monitor.kick(NOW - timedelta(minutes=5)) is False
        assert monitor.kick(NOW + timedelta(minutes=15)) is True
        await monitor.close()
        assert calls == 3 and monitor.last_diagnostic is None
        assert monitor.kick(NOW + timedelta(hours=1)) is False
        assert not monitor.busy
    finally:
        scan_release.set()
        model_release.set()
        await monitor.close()
        await model_task


@pytest.mark.asyncio
async def test_scan_failure_is_safe_and_never_retried_in_same_bucket():
    finished = asyncio.Event()
    calls = 0

    async def scan():
        nonlocal calls
        calls += 1
        finished.set()
        raise RuntimeError("private-provider-secret")

    monitor = host.PriceMonitorCoordinator(scan)
    assert monitor.kick(NOW)
    await finished.wait()
    assert monitor.last_diagnostic == "MONITOR_SCAN_FAILED"
    assert monitor.kick(NOW + timedelta(minutes=1)) is False
    await monitor.close()
    assert calls == 1 and not monitor.busy


@pytest.mark.asyncio
async def test_total_timeout_cancels_and_collects_only_the_scan(monkeypatch, clock):
    started, collected = asyncio.Event(), asyncio.Event()
    deadline = asyncio.timeout(None)
    requested = []

    def controlled_timeout(seconds):
        requested.append(seconds)
        return deadline

    monkeypatch.setattr(host, "timeout_at", controlled_timeout)

    async def scan():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            collected.set()

    monitor = host.PriceMonitorCoordinator(scan)
    assert monitor.kick(NOW)
    await started.wait()
    # Expire explicitly; no tiny real-time sleep defines correctness.
    deadline.reschedule(asyncio.get_running_loop().time())
    await collected.wait()
    await monitor.close()
    assert requested == [90.0]
    assert monitor.last_diagnostic == "MONITOR_SCAN_TIMEOUT"
    assert not monitor.busy


@pytest.mark.asyncio
async def test_close_waits_for_own_scan_and_is_idempotent():
    started, release = asyncio.Event(), asyncio.Event()

    async def scan():
        started.set()
        await release.wait()

    monitor = host.PriceMonitorCoordinator(scan)
    assert monitor.kick(NOW)
    await started.wait()
    closer = asyncio.create_task(monitor.close())
    # A competing model/background task remains independently awaitable.
    await asyncio.sleep(0)
    assert not closer.done()
    assert monitor.kick(NOW + timedelta(minutes=5)) is False
    release.set()
    await closer
    await monitor.close()
    assert not monitor.busy


@pytest.mark.asyncio
async def test_cancelled_close_collects_owned_task_without_orphans():
    started, collected = asyncio.Event(), asyncio.Event()

    async def scan():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            collected.set()

    monitor = host.PriceMonitorCoordinator(scan)
    assert monitor.kick(NOW)
    await started.wait()
    closer = asyncio.create_task(monitor.close())
    await asyncio.sleep(0)
    closer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closer
    assert collected.is_set() and not monitor.busy
    assert monitor.last_diagnostic == "MONITOR_SCAN_CANCELLED"
    assert monitor.scan_bucket is None
    await monitor.close()


@pytest.mark.asyncio
async def test_utc_bucket_normalization_and_invalid_clock():
    async def scan():
        return None

    monitor = host.PriceMonitorCoordinator(scan)
    with pytest.raises(ValueError):
        monitor.kick(NOW.replace(tzinfo=None))
    assert monitor.last_bucket is None
    assert monitor.kick(NOW.astimezone(timezone(timedelta(hours=8))))
    assert monitor.last_bucket == NOW.replace(minute=30, second=0, microsecond=0)
    await monitor.close()


@pytest.mark.parametrize("seconds", [0, -1, float("nan"), float("inf"), True, "8"])
def test_invalid_timeout_is_rejected(seconds):
    async def scan():
        pass

    with pytest.raises(ValueError, match="^MONITOR_SCAN_TIMEOUT_INVALID$"):
        host.PriceMonitorCoordinator(scan, timeout_seconds=seconds)
    with pytest.raises(ValueError, match="^MONITOR_OBSERVATION_TIMEOUT_INVALID$"):
        host.PriceMonitorCoordinator(scan, preparation_timeout_seconds=seconds)


@pytest.mark.asyncio
async def test_deferred_bucket_keeps_first_deadlines_and_prepares_once(monkeypatch, clock):
    calls, deadlines = [], []
    later = BUCKET + timedelta(minutes=5)

    def controlled_timeout(when):
        deadlines.append(when)
        return asyncio.timeout(None)

    monkeypatch.setattr(host, "timeout_at", controlled_timeout)

    async def prepare(bucket):
        calls.append(("prepare", bucket, host.preparation_deadline.get()))
        return {"status": "refreshed"}

    async def scan():
        calls.append(("scan", monitor.scan_bucket))
        return {"status": "scanned"}

    async def after(bucket, observations):
        calls.append(("after", bucket, host.preparation_deadline.get()))

    monitor = host.PriceMonitorCoordinator(scan, prepare=prepare, after_scan=after)
    assert monitor.kick(BUCKET)
    assert not monitor.kick(later)
    assert not monitor.kick(
        later + timedelta(seconds=10), dispatched_at=later + timedelta(seconds=12)
    )
    await asyncio.sleep(0)
    assert not monitor.busy and len(calls) == 3
    assert not monitor.kick(later + timedelta(seconds=11))
    assert not monitor.kick(BUCKET)
    clock[0] = 220
    assert monitor.kick(later + timedelta(seconds=220))
    await asyncio.sleep(0)
    assert not monitor.kick(later + timedelta(seconds=221))
    await monitor.close()
    assert calls == [
        ("prepare", BUCKET, 240),
        ("scan", BUCKET),
        ("after", BUCKET, 240),
        ("prepare", later, 240),
        ("scan", later),
        ("after", later, 240),
    ]
    assert deadlines[-3:] == [240, 285, 240]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case,reason",
    [
        ("expired", "MONITOR_OBSERVATIONS_TIMEOUT"),
        ("stale", "MONITOR_SCAN_MISSED_BUCKET"),
        ("advanced", "MONITOR_SCAN_SKIPPED_BUSY"),
        ("shutdown", "MONITOR_SCAN_SKIPPED_SHUTDOWN"),
    ],
)
async def test_unstarted_bucket_never_runs_outside_original_limits(
    monkeypatch, clock, case, reason
):
    later = BUCKET + timedelta(minutes=5)
    next_bucket = later + timedelta(minutes=5)
    calls, reports = [], []
    monkeypatch.setattr(host, "timeout_at", lambda when: asyncio.timeout(None))

    async def prepare(bucket):
        calls.append(bucket)

    async def scan():
        return {"status": "scanned"}

    monitor = host.PriceMonitorCoordinator(
        scan, prepare=prepare, on_diagnostic=lambda *args: reports.append(args)
    )
    assert monitor.kick(BUCKET)
    assert not monitor.kick(later)
    await asyncio.sleep(0)
    assert calls == [BUCKET]
    if case == "expired":
        clock[0] = 240
        assert not monitor.kick(later + timedelta(seconds=240))
    elif case == "stale":
        assert not monitor.kick(later + timedelta(seconds=15), dispatched_at=next_bucket)
    if case != "shutdown":
        if case != "advanced":
            assert not monitor.kick(later + timedelta(seconds=250))
        assert monitor.kick(next_bucket)
        assert not monitor.kick(later + timedelta(seconds=260))
    await monitor.close()
    await monitor.close()
    assert calls == ([BUCKET] if case == "shutdown" else [BUCKET, next_bucket])
    assert reports == [(later, reason, ())]
    assert monitor.last_diagnostic is None


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["failed", "unknown", "timeout", "rolled_back", "mixed"])
async def test_deferred_admission_requires_previous_outcome_and_never_reuses_rollback(
    monkeypatch, outcome
):
    later = BUCKET + timedelta(minutes=5)
    reports, calls = [], []
    timers = []
    timed_out = outcome in {"timeout", "rolled_back", "mixed"}

    def controlled_timeout(when):
        timers.append(asyncio.timeout(None))
        return timers[-1]

    monkeypatch.setattr(host, "timeout_at", controlled_timeout)

    async def prepare(bucket):
        if outcome in {"unknown", "mixed"} and bucket == BUCKET:
            return {"status": "unknown", "incomplete_sources": ("price", "private")}
        return {"status": "refreshed"}

    async def scan():
        calls.append(monitor.scan_bucket)
        if monitor.scan_bucket != BUCKET:
            return {"status": "scanned"}
        if outcome == "failed":
            raise RuntimeError("private")
        if timed_out:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                if outcome in {"rolled_back", "mixed"}:
                    host.confirm_scan_rollback()
                raise

    monitor = host.PriceMonitorCoordinator(
        scan,
        prepare=prepare,
        on_diagnostic=lambda *args: reports.append(args),
    )
    assert monitor.kick(BUCKET)
    assert not monitor.kick(later)
    await asyncio.sleep(0)
    if timed_out:
        timers[-1].reschedule(asyncio.get_running_loop().time())
        await asyncio.sleep(0)
        await asyncio.sleep(0)
    assert not monitor.busy
    original = monitor.last_diagnostic
    assert (
        original
        == {
            "failed": "MONITOR_SCAN_FAILED",
            "unknown": "MONITOR_OBSERVATIONS_INCOMPLETE",
            "timeout": "MONITOR_SCAN_TIMEOUT",
            "rolled_back": "MONITOR_SCAN_TIMEOUT",
            "mixed": "MONITOR_SCAN_TIMEOUT",
        }[outcome]
    )
    assert reports == [(BUCKET, original, ("price",) if outcome == "unknown" else ())]
    assert monitor.kick(later + timedelta(seconds=15)) is (outcome == "rolled_back")
    # A rollback can confirm a pause while a separate capture remains unknown.
    assert monitor.pause_confirmed is (outcome == "mixed")
    assert not monitor.kick(later + timedelta(seconds=30))
    if outcome != "rolled_back":
        assert monitor.last_diagnostic == original
        assert monitor.diagnostic_bucket == BUCKET
        assert reports[1:] == [(later, "MONITOR_SCAN_SKIPPED_UNCONFIRMED", ())]
        assert monitor.kick(later + timedelta(minutes=5))
    await monitor.close()
    assert monitor.pause_confirmed
    assert calls == [BUCKET, later if outcome == "rolled_back" else later + timedelta(minutes=5)]


@pytest.mark.asyncio
async def test_delayed_failure_keeps_started_bucket_not_a_skipped_busy_bucket():
    started, release = asyncio.Event(), asyncio.Event()

    async def scan():
        started.set()
        await release.wait()
        raise RuntimeError("private-canary")

    monitor = host.PriceMonitorCoordinator(scan)
    assert monitor.kick(NOW)
    await started.wait()
    assert not monitor.kick(NOW + timedelta(minutes=5))
    release.set()
    await monitor.close()
    assert monitor.last_diagnostic == "MONITOR_SCAN_FAILED"
    assert monitor.diagnostic_bucket == NOW.replace(minute=30, second=0, microsecond=0)


@pytest.mark.asyncio
async def test_late_preparation_and_scan_have_distinct_deadlines(
    monkeypatch,
    clock,
):
    prepared, release, scanned = asyncio.Event(), asyncio.Event(), asyncio.Event()
    deadlines = []
    buckets = []

    def deadline(seconds):
        deadlines.append(seconds)
        return asyncio.timeout(None)

    monkeypatch.setattr(host, "timeout_at", deadline)

    async def prepare(bucket):
        buckets.append(bucket)
        prepared.set()
        await release.wait()
        return {
            "status": "partial",
            "incomplete_sources": ("research_bridge", "private-provider-secret"),
        }

    async def scan():
        scanned.set()

    monitor = host.PriceMonitorCoordinator(scan, prepare=prepare)
    assert monitor.kick(NOW)
    await prepared.wait()
    assert deadlines == [213.0] and not scanned.is_set()
    assert not monitor.kick(NOW + timedelta(minutes=1))
    assert not monitor.kick(NOW + timedelta(minutes=5))
    release.set()
    await scanned.wait()
    await monitor.close()
    assert deadlines == [213.0, 90.0]
    assert buckets == [NOW.replace(minute=NOW.minute // 5 * 5, second=0, microsecond=0)]
    assert monitor.last_diagnostic == "MONITOR_OBSERVATIONS_INCOMPLETE"
    assert monitor.diagnostic_sources == ("research_bridge",)


@pytest.mark.asyncio
async def test_preparation_timeout_still_checks_persisted_unknown_without_same_bucket_retry(
    monkeypatch,
    clock,
):
    started, collected, scanned = asyncio.Event(), asyncio.Event(), asyncio.Event()
    preparation_deadline = asyncio.timeout(None)
    deadlines = []

    def deadline(seconds):
        deadlines.append(seconds)
        return preparation_deadline if len(deadlines) == 1 else asyncio.timeout(None)

    monkeypatch.setattr(host, "timeout_at", deadline)

    async def prepare(_bucket):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            collected.set()

    async def scan():
        scanned.set()

    monitor = host.PriceMonitorCoordinator(scan, prepare=prepare)
    assert monitor.kick(NOW)
    await started.wait()
    preparation_deadline.reschedule(asyncio.get_running_loop().time())
    await scanned.wait()
    await monitor.close()
    assert collected.is_set() and deadlines == [213.0, 90.0]
    assert not monitor.kick(NOW + timedelta(minutes=1))
    assert monitor.last_diagnostic == "MONITOR_OBSERVATIONS_TIMEOUT"


@pytest.mark.asyncio
@pytest.mark.parametrize("occupied", [False, True])
async def test_exhausted_preparation_gets_only_immediate_account_turn(monkeypatch, occupied):
    from contextlib import nullcontext
    from uuid import UUID

    from nexus.paper.account_transaction_turn import account_transaction_turn
    from nexus.settings import EngineSettings

    now = [0.0]
    monkeypatch.setattr(host, "get_running_loop", lambda: SimpleNamespace(time=lambda: now[0]))
    monkeypatch.setattr(host, "timeout_at", lambda when: asyncio.timeout(max(0.0, when - now[0])))
    settings = EngineSettings.for_test().model_copy(
        update={
            "database_url": "postgresql+asyncpg://localhost/fixture",
            "agent_paper_account_id": UUID(int=1),
        }
    )
    scans = []

    async def prepare(bucket):
        now[0] = 240.0
        raise TimeoutError

    async def scan():
        scans.append("persisted-unknown-check")

    async with account_transaction_turn(settings) if occupied else nullcontext():
        monitor = host.PriceMonitorCoordinator(
            scan, prepare=prepare, scan_turn=lambda: account_transaction_turn(settings)
        )
        assert monitor.kick(BUCKET)
        await monitor.close()
    assert scans == ([] if occupied else ["persisted-unknown-check"])
    assert monitor.last_diagnostic == "MONITOR_OBSERVATIONS_TIMEOUT"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "late,queued,preparing,locking,prep_limit,scan_limit,prep_end,scan_end",
    [
        (0, 0, 0, 0, 240, 90, 240, 90),
        (0, 0, 200, 0, 240, 90, 240, 285),
        (0, 0, 240, 0, 240, 90, 240, 285),
        (15, 10, 150, 40, 240, 90, 240, 285),
        (30, 10, 150, 40, 240, 90, 240, 270),
        (87, 20, 100, 50, 240, 90, 213, 213),
        (299.5, 0.1, 0.1, 0.1, 240, 90, 0.5, 0.5),
        (0, 2, 5, 3, 20, 7, 20, 17),
        (0, 2, 5, 3, 500, 500, 240, 100),
    ],
)
async def test_queue_preparation_and_account_turn_share_fixed_deadlines(
    monkeypatch, clock, late, queued, preparing, locking, prep_limit, scan_limit, prep_end, scan_end
):
    deadlines, calls = [], []

    def controlled_timeout(when):
        deadlines.append(when)
        return asyncio.timeout(None)

    monkeypatch.setattr(host, "timeout_at", controlled_timeout)

    async def prepare(bucket):
        calls.append(("prepare", host.preparation_deadline.get()))
        clock[0] += preparing

    @asynccontextmanager
    async def turn():
        clock[0] += locking
        yield

    async def scan():
        calls.append(("scan", host.preparation_deadline.get()))

    monitor = host.PriceMonitorCoordinator(
        scan,
        prepare=prepare,
        scan_turn=turn,
        preparation_timeout_seconds=prep_limit,
        timeout_seconds=scan_limit,
    )
    clock[0] = 1000.0
    now = BUCKET + timedelta(seconds=late)
    assert monitor.kick(now)
    clock[0] += queued
    await monitor.close()
    assert calls == [("prepare", 1000 + prep_end), ("scan", None)]
    assert deadlines == [1000 + prep_end, 1000 + prep_end, 1000 + scan_end]
    assert scan_end <= min(300 - late, host.MONITOR_WORK_BUDGET_SECONDS)
    assert monitor.last_diagnostic is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "elapsed,expected",
    [
        ("queue", []),
        ("prepare", ["prepare"]),
        ("turn", ["prepare", "acquire", "release"]),
    ],
)
async def test_exhausted_bucket_never_enters_scan_or_replays(monkeypatch, clock, elapsed, expected):
    calls = []
    monkeypatch.setattr(host, "timeout_at", lambda when: asyncio.timeout(None))

    async def prepare(bucket):
        calls.append("prepare")
        if elapsed == "prepare":
            clock[0] = 10

    @asynccontextmanager
    async def turn():
        calls.append("acquire")
        clock[0] = 10
        try:
            yield
        finally:
            calls.append("release")

    async def scan():
        calls.append("scan")

    monitor = host.PriceMonitorCoordinator(scan, prepare=prepare, scan_turn=turn)
    assert monitor.kick(BUCKET + timedelta(seconds=290))
    if elapsed == "queue":
        clock[0] = 10
    await asyncio.sleep(0)
    assert not monitor.busy
    assert not monitor.kick(BUCKET + timedelta(seconds=299))
    assert not monitor.kick(BUCKET - timedelta(minutes=5))
    await monitor.close()
    assert calls == expected
    assert monitor.last_diagnostic == "MONITOR_SCAN_MISSED_BUCKET"
    assert monitor.diagnostic_bucket == BUCKET


@pytest.mark.asyncio
async def test_queue_cannot_scan_with_previous_bucket_when_preparation_never_started(
    monkeypatch, clock
):
    calls = []
    monkeypatch.setattr(host, "timeout_at", lambda when: asyncio.timeout(None))

    async def prepare(bucket):
        calls.append(("activate", bucket))

    async def scan():
        calls.append(("scan", monitor.scan_bucket))

    monitor = host.PriceMonitorCoordinator(scan, prepare=prepare)
    assert monitor.kick(BUCKET)
    await asyncio.sleep(0)
    assert not monitor.busy
    later = BUCKET + timedelta(minutes=5)
    assert monitor.kick(later)
    clock[0] = 240
    await asyncio.sleep(0)
    assert not monitor.kick(later)
    await monitor.close()
    assert calls == [("activate", BUCKET), ("scan", BUCKET)]
    assert monitor.last_diagnostic == "MONITOR_OBSERVATIONS_TIMEOUT"
    assert monitor.diagnostic_bucket == later
    assert monitor.scan_bucket is None
    assert not monitor.pause_confirmed


@pytest.mark.asyncio
async def test_slow_heartbeat_cannot_refresh_or_move_the_observed_bucket(clock):
    calls = []

    async def scan():
        calls.append("scan")

    async def prepare(bucket):
        calls.append("prepare")

    monitor = host.PriceMonitorCoordinator(scan, prepare=prepare)
    next_bucket = BUCKET + timedelta(minutes=5)
    assert monitor.kick(next_bucket - timedelta(seconds=3), dispatched_at=next_bucket)
    await monitor.close()
    assert calls == []
    assert monitor.last_diagnostic == "MONITOR_SCAN_MISSED_BUCKET"
    assert monitor.diagnostic_bucket == monitor.last_bucket == BUCKET
    assert not monitor.pause_confirmed


@pytest.mark.asyncio
async def test_skipped_busy_bucket_does_not_replace_active_scan_or_replay():
    entered, release = asyncio.Event(), asyncio.Event()
    scans = []

    async def prepare(bucket):
        entered.set()
        await release.wait()

    async def scan():
        scans.append(monitor.scan_bucket)

    monitor = host.PriceMonitorCoordinator(scan, prepare=prepare)
    assert monitor.scan_bucket is None
    assert monitor.kick(BUCKET)
    await entered.wait()
    later = BUCKET + timedelta(minutes=5)
    assert not monitor.kick(later)
    assert monitor.last_bucket == later and monitor.scan_bucket == BUCKET
    release.set()
    await monitor.close()
    assert scans == [BUCKET]
    assert monitor.scan_bucket is None


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["ok", "cancel", "expired", "timeout", "unclaimed"])
async def test_first_granted_disclosure_keeps_root_behind_scan_but_not_optional_work(outcome):
    from uuid import UUID

    from nexus.paper import account_transaction_turn as turns
    from nexus.settings import EngineSettings

    settings = EngineSettings.for_test().model_copy(
        update={
            "database_url": "postgresql+asyncpg://localhost/fixture",
            "agent_paper_account_id": UUID(int=17),
        }
    )
    root_entered = asyncio.Event()
    ready = asyncio.Event()
    unblock = asyncio.Event()
    order = []

    def turn():
        return turns.account_transaction_turn(settings)

    async def prepare(_bucket):
        if outcome != "unclaimed":
            for _ in range(3):
                async with turn():
                    done = turns.begin_disclosure_receipt(settings)
                try:
                    await asyncio.sleep(0)
                finally:
                    done()
            order.append("committed")
        ready.set()
        await unblock.wait()
        if outcome == "expired":
            return {"status": "missed_bucket"}
        if outcome == "timeout":
            raise TimeoutError
        async with turn():
            order.append("bridge")
        return {"status": "refreshed"}

    async def scan():
        order.append("scan")
        await asyncio.sleep(0)
        return {"status": "scanned"}

    async def optional(bucket, observations):
        await root_entered.wait()
        order.append("optional")

    async def trigger():
        async with turns.account_transaction_turn(settings, after_disclosure=True):
            order.append("trigger")
            root_entered.set()

    monitor = host.PriceMonitorCoordinator(
        scan,
        prepare=prepare,
        scan_turn=turn,
        after_scan=optional,
        begin_scan_priority=lambda: turns.begin_disclosure_scan(settings),
    )
    async with asyncio.timeout(3):
        assert monitor.kick(BUCKET)
        await ready.wait()
        task = asyncio.create_task(trigger())
        try:
            await asyncio.sleep(0)
            assert root_entered.is_set() == (outcome == "unclaimed")
            async with turn():
                order.append("heartbeat")
            if outcome == "cancel":
                monitor._task.cancel()
            unblock.set()
            await monitor.close()
            await task
        finally:
            unblock.set()
            await asyncio.gather(monitor._task, task, return_exceptions=True)
    assert order.count("trigger") == 1
    if outcome in ("expired", "cancel"):
        assert "scan" not in order
    elif outcome == "unclaimed":
        assert order[0] == "trigger"
    elif outcome == "timeout":
        assert order[-2:] == ["scan", "trigger"]
    else:
        assert order == ["committed", "heartbeat", "bridge", "scan", "trigger", "optional"]


_CLOSED = {
    "status": "market_closed",
    "model_requests": 0,
    "provider_requests": 0,
    "execution_locked": True,
    "job_created": False,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("late,preparing,waiting", [(295, 0, 0), (209, 2, 0), (209, 0, 2)])
async def test_short_closed_bucket_defers_only_reconciliation_and_never_replays(
    monkeypatch, clock, late, preparing, waiting
):
    monkeypatch.setattr(host, "timeout_at", lambda when: asyncio.timeout(None))
    calls, reports = [], []
    first = datetime(2026, 12, 19, 14, 30, tzinfo=UTC)
    following = first + timedelta(minutes=5)

    def priority():
        calls.append("priority")
        return lambda: calls.append("release")

    async def prepare(bucket):
        calls.append(("prepare", bucket))
        clock[0] += preparing
        return dict(_CLOSED)

    @asynccontextmanager
    async def turn():
        calls.append("enter")
        clock[0] += waiting
        try:
            yield
        finally:
            calls.append("leave")

    async def scan():
        calls.append(("scan", monitor.scan_bucket))

    monitor = host.PriceMonitorCoordinator(
        scan,
        prepare=prepare,
        begin_scan_priority=priority,
        scan_turn=turn,
        on_diagnostic=lambda *args: reports.append(args),
    )
    assert monitor.kick(first, dispatched_at=first + timedelta(seconds=late))
    await asyncio.sleep(0)
    assert calls == ["priority", ("prepare", first)] + (
        ["enter", "release", "leave"] if waiting else ["release"]
    )
    assert reports == [(first, "MONITOR_CLOSED_RECONCILIATION_DEFERRED", ())]
    assert monitor.pause_confirmed and not monitor._scan_rollback_confirmed
    assert not monitor.kick(first + timedelta(seconds=299))
    assert monitor.kick(following)
    await monitor.close()
    assert len(reports) == 1 and monitor.last_diagnostic is None
    assert calls[-6:] == [
        "priority",
        ("prepare", following),
        "enter",
        "release",
        ("scan", following),
        "leave",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "prepared,late,elapsed,limit,ordinary",
    [
        (_CLOSED, 210, 0, 90, True),
        (_CLOSED, 295, 0, 5, True),
        (_CLOSED, 0, 209, 90, True),
        (_CLOSED, 295, 0, 90, False),
        ({"status": "market_closed"}, 295, 0, 90, True),
        (dict(_CLOSED, status="refreshed"), 295, 0, 90, True),
        (dict(_CLOSED, status="unknown"), 295, 0, 90, True),
        (dict(_CLOSED, incomplete_sources=("disclosure",)), 295, 0, 90, True),
        (dict(_CLOSED, model_requests=1), 295, 0, 90, True),
        (dict(_CLOSED, provider_requests=False), 295, 0, 90, True),
        (dict(_CLOSED, job_created=0), 295, 0, 90, True),
        (dict(_CLOSED, execution_locked=1), 295, 0, 90, True),
    ],
)
async def test_closed_deferral_requires_complete_ordinary_result_and_short_bucket(
    monkeypatch, clock, prepared, late, elapsed, limit, ordinary
):
    monkeypatch.setattr(host, "timeout_at", lambda when: asyncio.timeout(None))
    scans = []

    async def prepare(bucket):
        clock[0] += elapsed
        return prepared

    @asynccontextmanager
    async def turn():
        yield

    async def scan():
        scans.append(monitor.scan_bucket)

    monitor = host.PriceMonitorCoordinator(
        scan, prepare=prepare, scan_turn=turn if ordinary else None, timeout_seconds=limit
    )
    assert monitor.kick(BUCKET + timedelta(seconds=late))
    await monitor.close()
    assert scans == [BUCKET]
    expected = "MONITOR_OBSERVATIONS_INCOMPLETE" if prepared["status"] == "unknown" else None
    assert monitor.last_diagnostic == expected


@pytest.mark.asyncio
async def test_busy_kick_cannot_retarget_the_running_scan():
    entered, release = asyncio.Event(), asyncio.Event()
    seen = []

    async def prepare(bucket):
        entered.set()
        await release.wait()

    async def scan():
        seen.append(monitor.scan_bucket)

    monitor = host.PriceMonitorCoordinator(scan, prepare=prepare)
    assert monitor.kick(BUCKET)
    await entered.wait()
    later = BUCKET + timedelta(minutes=5)
    assert not monitor.kick(later)
    assert monitor.last_bucket == later
    assert monitor.scan_bucket == BUCKET
    release.set()
    await monitor.close()
    assert seen == [BUCKET]
    assert monitor.scan_bucket is None
    assert monitor.last_diagnostic is None


@pytest.mark.asyncio
async def test_queue_can_exhaust_preparation_without_extending_scan(monkeypatch, clock):
    deadlines, calls = [], []

    def controlled_timeout(when):
        deadlines.append(when)
        return asyncio.timeout(None)

    monkeypatch.setattr(host, "timeout_at", controlled_timeout)

    async def prepare(bucket):
        calls.append("prepare")

    async def scan():
        calls.append(("scan", monitor.scan_bucket))
        return {"status": "scanned"}

    async def after(bucket, data):
        calls.append("after")

    monitor = host.PriceMonitorCoordinator(scan, prepare=prepare, after_scan=after)
    assert monitor.kick(BUCKET)
    clock[0] = 240
    await monitor.close()
    # No activation was checked before the preparation deadline. Even with
    # scan time left, neither a scan nor its follow-up is authorized.
    assert deadlines == []
    assert calls == []
    assert not monitor.pause_confirmed
    assert monitor.diagnostic_bucket == BUCKET
    assert monitor.scan_bucket is None
    assert monitor.last_diagnostic == "MONITOR_OBSERVATIONS_TIMEOUT"
