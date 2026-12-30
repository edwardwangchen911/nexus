"""No HTTP, Keychain, live database or system clock changes."""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from nexus.ops import longbridge_research as lb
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
    assert historical.cutoff == previous.market_close_at and historical.count == 393
    short = SimpleNamespace(market_open_at=START, market_close_at=START + timedelta(minutes=210))
    following = SimpleNamespace(market_open_at=START + timedelta(days=3))
    closing = await lb.window(
        session(short, following), uuid4(), short.market_close_at + timedelta(seconds=15)
    )
    assert closing.session_close and closing.valid_until == following.market_open_at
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
    lock = AsyncMock()
    read = AsyncMock(return_value=None)
    monkeypatch.setattr("nexus.ops.monitor_price_refresh._locks", lock)
    monkeypatch.setattr(states, "require_host_admitting", read)
    with pytest.raises(ValueError):
        await lb._authorize(None, uuid4(), activation)
    read.return_value = Mock(spec=states.ResearchOnlyState, operation_id=str(uuid4()))
    with pytest.raises(ValueError):
        await lb._authorize(None, uuid4(), activation)
    read.return_value.operation_id = str(activation)
    await lb._authorize(None, uuid4(), activation)
    assert lock.await_count == read.await_count == 3
