"""Literal checks for deterministic frozen price feature arithmetic."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from uuid import UUID

from nexus.agents.price_features import compute_price_features, raw_close_history
from nexus.persistence.models.data import PriceBarRecord


def test_current_trends_use_identical_pure_close_arithmetic_without_fake_orm_rows() -> None:
    from nexus.agents import price_features

    compute = getattr(price_features, "compute_close_features", None)
    assert compute is not None, "current trend closes need a pure normal calculation entrypoint"
    closes = tuple(Decimal(index) for index in range(1, 201))
    result = compute(closes, ("close", "sma_20", "sma_200", "rsi_14", "volatility_20"))
    assert result.values == {
        "close": "200.000000000000",
        "sma_20": "190.500000000000",
        "sma_200": "100.500000000000",
        "rsi_14": "100.000000000000",
        "volatility_20": "0.002554228858",
    }
    assert result.missing == ()


def test_price_features_compute_literal_trend_and_nonzero_realized_volatility() -> None:
    bars = tuple(_bar(index, Decimal(index)) for index in range(1, 201))

    result = compute_price_features(bars, ("close", "sma_20", "sma_200", "rsi_14", "volatility_20"))

    assert result.missing == ()
    assert result.values == {
        "close": "200.000000000000",
        "sma_20": "190.500000000000",
        "sma_200": "100.500000000000",
        "rsi_14": "100.000000000000",
        "volatility_20": "0.002554228858",
    }


def test_raw_closes_are_dated_bounded_and_never_span_a_known_action():
    bars = [_bar(i, Decimal(i)) for i in range(1, 22)]
    at = bars[-1].session
    result = raw_close_history(bars, action_dates=[at + timedelta(days=1)], as_of=at)
    assert result["corporate_actions"] == "completeness_unknown"
    assert result["closes"] == [
        {"session": b.session.isoformat(), "close": f"{b.close:.12f}"} for b in bars[-5:]
    ]
    assert result["close_range_20"] == dict(
        first_session=bars[1].session.isoformat(),
        last_session=at.isoformat(),
        min="2.000000000000",
        max="21.000000000000",
    )
    assert "close_range_20" not in raw_close_history(bars[2:], action_dates=[], as_of=at)
    split = raw_close_history(bars, action_dates=[bars[-2].session], as_of=at)
    assert split["closes"] == result["closes"][-2:]
    assert "close_range_20" not in split
    assert raw_close_history(bars, action_dates=[None], as_of=at) == {
        "corporate_actions": "undated_event"
    }


def test_cash_ex_date_is_disclosed_without_adjusting_raw_closes_or_masking_a_split():
    bars = [_bar(i, Decimal(i)) for i in range(1, 21)]
    at = bars[-1].session
    ex = bars[-4].session
    history = raw_close_history(
        bars, action_dates=[], cash_dates=[ex, at + timedelta(days=3)], as_of=at
    )
    assert history["cash_dividend_ex_dates"] == [ex.isoformat()]
    assert (
        history["close_range_20"]
        == raw_close_history(bars, action_dates=[], as_of=at)["close_range_20"]
    )
    assert "close_range_20" not in raw_close_history(
        bars, action_dates=[ex], cash_dates=[ex], as_of=at
    )
    assert "closes" not in raw_close_history(bars, action_dates=[], cash_dates=[None], as_of=at)
    assert "closes" not in raw_close_history(bars, action_dates=[], unbound=True, as_of=at)


def _bar(index: int, close: Decimal) -> PriceBarRecord:
    observed_at = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(days=index)
    return PriceBarRecord(
        id=UUID(f"0198d500-1000-7000-8000-{index:012d}"),
        price_series_manifest_id=UUID("0198d500-1000-7000-8000-000000001707"),
        instrument_id=UUID("0198d500-1000-7000-8000-000000001601"),
        session=date(2026, 1, 1) + timedelta(days=index),
        open=close,
        high=close + Decimal(1),
        low=close,
        close=close,
        volume=Decimal(1000),
        observed_at=observed_at,
        available_at=observed_at + timedelta(minutes=1),
        received_at=observed_at + timedelta(minutes=2),
        revision="fixture-r1",
        quality_flags=[],
    )
