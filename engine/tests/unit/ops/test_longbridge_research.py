"""No HTTP, Keychain, live database or system clock changes."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from nexus.ops import longbridge_research as lb
from nexus.paper.account_transaction_turn import account_transaction_turn, owns_account_turn
from nexus.research.longbridge_observation import project

START = datetime(2026, 12, 30, 14, 30, tzinfo=UTC)
END = START + timedelta(hours=6, minutes=30)
DAY = SimpleNamespace(market_open_at=START, market_close_at=END)


def session(*days):
    return SimpleNamespace(scalar=AsyncMock(side_effect=days))


@pytest.mark.asyncio
async def test_holiday_premarket_and_early_close():
    assert await lb.window(session(None), uuid4(), START) is None
    previous = SimpleNamespace(
        market_open_at=START - timedelta(days=1), market_close_at=END - timedelta(days=1)
    )
    historical = await lb.window(session(DAY, previous), uuid4(), START - timedelta(hours=2))
    assert historical.historical and historical.valid_until == START
    assert historical.claim_after is None
    assert historical.cutoff == previous.market_close_at and historical.count == 393
    short = SimpleNamespace(market_open_at=START, market_close_at=START + timedelta(minutes=210))
    following = SimpleNamespace(market_open_at=START + timedelta(days=3))
    closing = await lb.window(
        session(short, following), uuid4(), short.market_close_at + timedelta(seconds=15)
    )
    assert closing.session_close and closing.valid_until == following.market_open_at
    assert closing.claim_after is None
    assert await lb.window(session(short), uuid4(), END) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("seconds", [0, 120, 300, 301, 302, 356, 387, 499])
async def test_never_fetch_an_unclosed_or_missed_slot(seconds):
    assert await lb.window(session(DAY), uuid4(), START + timedelta(seconds=seconds)) is None


@pytest.mark.asyncio
async def test_price_source_and_clock_are_bound():
    cutoff = START + lb.INTERVAL
    now = cutoff + timedelta(seconds=10)
    span = await lb.window(session(DAY), uuid4(), now)
    assert span.cutoff == cutoff and span.count == 12
    assert not span.session_close and not span.historical
    assert span.claim_after is None
    rows = [
        {
            "timestamp": int((START + timedelta(minutes=i)).timestamp()),
            "high": "22",
            "low": "11",
            "open": "12",
            "close": "21",
            "volume": 2,
        }
        for i in range(6)
    ]
    instrument, batch, attempt = uuid4(), uuid4(), uuid4()

    def build(symbol="AAPL", received=now):
        raw = {"symbol": symbol + ".US", "candlesticks": rows}
        result = lb.analyze(
            span, "AAPL", instrument, batch, attempt, lb.Receipt(received, raw), None, now
        )
        result.id = uuid4()
        return result

    row = build()
    obs = project(row, instrument_id=instrument, as_of=now)
    assert obs.close == 21 and obs.change is None
    assert not obs.pricing_eligible and not obs.volume_signal_eligible
    assert project(row, instrument_id=instrument, as_of=cutoff) is None
    assert project(row, instrument_id=instrument, as_of=span.valid_until) is None
    assert project(row, instrument_id=uuid4(), as_of=now) is None
    assert build("NVDA").payload["status"] == "unknown"
    assert build(received=now + timedelta(seconds=1)).payload["status"] == "unknown"
    assert build(received=cutoff - timedelta(seconds=1)).payload["status"] == "unknown"
    rows[4]["close"] = "19"
    assert project(row, instrument_id=instrument, as_of=now) is None
    assert lb.object_key(instrument, batch) != lb.object_key(instrument, uuid4())


@pytest.mark.asyncio
async def test_verified_pulse_does_not_wait_for_data_or_duplicate_on_holds(monkeypatch):
    account, batch, activation, calendar = (uuid4() for _ in range(4))
    settings = SimpleNamespace(
        agent_paper_account_id=account,
        agent_paper_candidate_batch_id=batch,
        agent_paper_cycle_enabled=True,
        agent_paper_formal_model_config_id=uuid4(),
    )
    shutdown = asyncio.Event()
    worker = lb.ResearchClock(settings, account, calendar, activation, shutdown)
    started = asyncio.Event()
    finished = asyncio.Event()

    async def stalled(*args):
        assert args[4] == activation
        started.set()
        await finished.wait()

    execute = AsyncMock(side_effect=stalled)
    monkeypatch.setattr(lb, "run_due", execute)
    at = START + timedelta(minutes=5, seconds=15)
    worker.pulse(at, enabled=False)
    assert worker.task is None
    worker.pulse(at, enabled=True)
    await asyncio.wait_for(started.wait(), timeout=1)
    worker.pulse(at + timedelta(seconds=15), enabled=True)
    finished.set()
    await worker.task
    worker.pulse(at + timedelta(seconds=30), enabled=True)
    execute.assert_awaited_once()
    shutdown.set()
    worker.pulse(at + lb.INTERVAL, enabled=True)
    await worker.close()
    execute.assert_awaited_once()


@pytest.mark.asyncio
async def test_stale_or_wrong_activation_is_rejected(monkeypatch):
    from nexus.paper import host_probe_state as states

    activation = uuid4()
    read = AsyncMock(return_value=None)
    monkeypatch.setattr(states, "require_host_admitting", read)
    with pytest.raises(ValueError):
        await lb._authorize(None, uuid4(), activation)
    read.return_value = Mock(spec=states.ResearchOnlyState, operation_id=str(uuid4()))
    with pytest.raises(ValueError):
        await lb._authorize(None, uuid4(), activation)
    read.return_value.operation_id = str(activation)
    await lb._authorize(None, uuid4(), activation)
    assert read.await_count == 3


@pytest.mark.asyncio
async def test_schema_mismatch_prevents_account_admission(monkeypatch):
    acquire = AsyncMock()
    monkeypatch.setattr("nexus.paper.target_service.try_lock_portfolio_account", acquire)
    tx = SimpleNamespace(execute=AsyncMock(), scalar=AsyncMock(return_value="stale"))
    with pytest.raises(ValueError, match="LONGBRIDGE_SCHEMA_UNAVAILABLE"):
        await lb._try_account(tx, uuid4())
    acquire.assert_not_awaited()


@pytest.fixture
def stage(monkeypatch):
    account, batch, calendar, activation = (uuid4() for _ in range(4))
    settings = SimpleNamespace(
        agent_paper_account_id=account,
        database_url="postgresql+asyncpg://localhost/isolated",
    )
    cutoff = START + lb.INTERVAL
    slot = lb.Window(START, cutoff, cutoff + lb.GRACE, cutoff + lb.INTERVAL, False, False)
    state = SimpleNamespace(
        entered=[],
        committed=[],
        open=False,
        active=True,
        now=cutoff + timedelta(seconds=8),
        timeout=None,
        pause=None,
        fail_commit=None,
        late_commit=False,
        busy=None,
        fetches=0,
        settings=settings,
        cutoff=cutoff,
    )

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return state.now

    @asynccontextmanager
    async def begin():
        assert owns_account_turn(settings, asyncio.current_task())
        assert not state.open
        state.open = True
        phase = ("window", "claim", "save", "publish")[len(state.committed)]
        state.entered.append(phase)

        async def flush():
            if state.timeout == phase:
                state.now = cutoff + timedelta(seconds=56 if phase == "claim" else 91)
            if state.pause == phase:
                state.active = False

        try:
            yield SimpleNamespace(phase=phase, add=Mock(), flush=flush)
            if state.fail_commit == phase:
                raise RuntimeError("private-error")
            if state.busy != phase:
                state.committed.append(phase)
            if state.late_commit and phase == "claim":
                state.now = cutoff + timedelta(seconds=56)
        finally:
            state.open = False

    async def lock(session, target):
        assert target == account
        return session.phase != state.busy

    async def wait(seconds):
        assert not state.open and not owns_account_turn(settings, asyncio.current_task())
        state.now += timedelta(seconds=100)

    async def feed(bindings, span):
        assert not state.open and not owns_account_turn(settings, asyncio.current_task())
        state.fetches += 1
        return {}

    factory = SimpleNamespace(begin=begin, kw={"bind": SimpleNamespace(dispose=AsyncMock())})
    monkeypatch.setattr(lb, "datetime", Clock)
    monkeypatch.setattr(lb, "session_factory", lambda _: factory)
    monkeypatch.setattr(lb, "_limits", AsyncMock())
    monkeypatch.setattr(lb, "_clock", AsyncMock(side_effect=lambda _: state.now))
    monkeypatch.setattr(lb, "window", AsyncMock(return_value=slot))
    monkeypatch.setattr(lb, "_try_account", lock)
    monkeypatch.setattr(lb, "_authorize", AsyncMock())
    monkeypatch.setattr(
        lb, "validate_agent_paper_candidate_batch", AsyncMock(return_value=(None, []))
    )
    monkeypatch.setattr(lb, "claim", AsyncMock(return_value=uuid4()))
    monkeypatch.setattr(lb, "asyncio", SimpleNamespace(sleep=wait, timeout=asyncio.timeout))
    state.run = lambda: lb.run_due(
        settings, account, batch, calendar, activation, lambda: state.active, feed
    )
    return state


@pytest.mark.asyncio
async def test_local_turn_precedes_sql_and_is_released_before_feed(stage):
    async with account_transaction_turn(stage.settings):
        task = asyncio.create_task(stage.run())
        await asyncio.sleep(0)
        assert not stage.entered
    await asyncio.wait_for(task, timeout=2)
    assert stage.committed == stage.entered == ["window", "claim", "save", "publish"]
    assert stage.fetches == 1


@pytest.mark.asyncio
async def test_committed_claim_cannot_start_collection_after_cutoff(stage):
    stage.late_commit = True
    with pytest.raises(lb._FailedPhase, match="^claim$"):
        await stage.run()
    assert stage.committed == ["window", "claim"]
    assert stage.fetches == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["claim", "save", "publish"])
@pytest.mark.parametrize("fault", ["pause", "timeout", "fail_commit", "busy"])
async def test_original_deadlines_stops_and_uncertain_commits_never_replay(stage, phase, fault):
    setattr(stage, fault, phase)
    if fault == "pause":
        await stage.run()
    else:
        with pytest.raises(lb._FailedPhase, match=f"^{phase}$"):
            await stage.run()
    assert stage.fetches == (0 if phase == "claim" else 1)
    assert not stage.open
    assert stage.entered.count(phase) == (2 if fault == "busy" else 1)
    assert phase not in stage.committed
    assert stage.entered[-1] == phase


@pytest.mark.asyncio
async def test_clock_reports_only_the_failed_phase(monkeypatch, caplog):
    async def failed(*args):
        raise lb._FailedPhase("save") from RuntimeError("private-error")

    monkeypatch.setattr(lb, "run_due", failed)
    worker = lb.ResearchClock(None, uuid4(), uuid4(), uuid4(), asyncio.Event())
    await worker._run(uuid4())
    assert caplog.messages == ["LONGBRIDGE_OBSERVATION_UNAVAILABLE phase=save"]
    assert "private-error" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("seconds", [3, 34.51, 40, 54.9, 55])
async def test_intraday_hour_schedules_one_later_claim_without_moving_bounds(seconds):
    cutoff = START + timedelta(minutes=30)
    span = await lb.window(session(DAY), uuid4(), cutoff + timedelta(seconds=seconds))
    assert span.claim_after == cutoff + timedelta(seconds=40)
    assert span.cutoff == cutoff and span.count == 33
    assert span.deadline == cutoff + timedelta(seconds=90)
    assert span.valid_until == cutoff + lb.INTERVAL + lb.GRACE
    assert await lb.window(session(DAY), uuid4(), cutoff + timedelta(seconds=55.1)) is None


@pytest.fixture
def hourly(stage):
    cutoff = START + timedelta(minutes=30)
    stage.cutoff = cutoff
    stage.now = cutoff + timedelta(seconds=8)
    lb.window.return_value = lb.Window(
        START,
        cutoff,
        cutoff + lb.GRACE,
        cutoff + lb.INTERVAL + lb.GRACE,
        False,
        False,
        claim_after=cutoff + timedelta(seconds=40),
    )
    return stage


@pytest.mark.asyncio
@pytest.mark.parametrize("first_pulse", [3, 34.51, 40, 52])
async def test_one_hourly_request_without_holding_account_or_database(hourly, first_pulse):
    hourly.now = hourly.cutoff + timedelta(seconds=first_pulse)

    async def wait(seconds):
        assert not hourly.open and not owns_account_turn(hourly.settings, asyncio.current_task())
        assert 0 < seconds <= 1
        hourly.now += timedelta(seconds=seconds)

    lb.asyncio.sleep = wait
    await hourly.run()
    lb.claim.assert_awaited_once()
    assert lb.claim.await_args.args[-1] == hourly.cutoff + timedelta(seconds=max(40, first_pulse))
    assert hourly.fetches == 1
    assert hourly.committed == ["window", "claim", "save", "publish"]


@pytest.mark.asyncio
async def test_hourly_late_start_and_account_contention_keep_the_original_claim_limit(hourly):
    hourly.now = hourly.cutoff + timedelta(seconds=53)
    hourly.busy = "claim"

    async def release(seconds):
        assert not hourly.open and not owns_account_turn(hourly.settings, asyncio.current_task())
        assert seconds == 1 and hourly.entered == ["window", "claim"]
        hourly.now += timedelta(seconds=seconds)
        hourly.busy = None

    lb.asyncio.sleep = release
    await hourly.run()
    lb.claim.assert_awaited_once()
    assert lb.claim.await_args.args[-1] == hourly.cutoff + timedelta(seconds=54)
    assert hourly.fetches == 1
    assert hourly.entered == ["window", "claim", "claim", "save", "publish"]


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", [False, True])
async def test_hourly_pause_or_missed_claim_does_not_call_feed(hourly, stop):
    async def wait(seconds):
        if stop:
            hourly.active = False
        else:
            hourly.now = hourly.cutoff + timedelta(seconds=56)

    lb.asyncio.sleep = wait
    if stop:
        await asyncio.wait_for(hourly.run(), timeout=1)
    else:
        with pytest.raises(lb._FailedPhase, match="^claim$"):
            await hourly.run()
    lb.claim.assert_not_awaited()
    assert hourly.fetches == 0
    assert hourly.committed == ["window"]
