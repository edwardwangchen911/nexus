"""Synthetic, offline Longbridge minute observations. No broker or database calls."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext
from typing import Any

import pytest
from nexus.research.longbridge_trend import TrendResult, analyze_minutes

_OPEN = datetime(2026, 12, 14, 14, 30, tzinfo=UTC)
_MINUTE = timedelta(minutes=1)


def _bars(count: int, start: datetime = _OPEN) -> list[dict[str, Any]]:
    return [
        {
            "timestamp": str(int((start + i * _MINUTE).timestamp())),
            "open": "100",
            "close": "100",
            "high": "105",
            "low": "95",
            "volume": "500",
        }
        for i in range(count)
    ]


def _analyze(
    rows: list[dict[str, Any]],
    minutes: int = 10,
    previous: list[dict[str, Any]] | None = None,
    opened_at: datetime = _OPEN,
    delay: float = 1,
) -> TrendResult:
    cutoff = opened_at + minutes * _MINUTE
    return analyze_minutes(
        rows,
        opened_at=opened_at,
        cutoff=cutoff,
        received_at=cutoff + timedelta(seconds=delay),
        deadline=cutoff + timedelta(seconds=90),
        previous=previous,
    )


def test_only_closed_regular_bars_and_no_synthetic_first_change() -> None:
    prior_day = _bars(1, _OPEN - timedelta(days=3))
    rows = prior_day + _bars(6)
    rows[1].update(trade_session=0, volume=500)
    rows[-2]["close"] = "102.50"
    rows[-1]["close"] = "unfinished"
    result = _analyze(rows, 5, previous=prior_day, delay=0)
    assert result.close == Decimal("102.50") and result.minutes == 5
    assert result.change is None and result.volume_revisions == 0
    assert "长桥" in result.summary and "不复权" in result.summary
    assert "纽约时间2026-12-14 09:35" in result.summary
    assert "较开盘价100美元上涨2.50%" in result.summary
    assert "95–105美元" in result.summary and "75.0%" in result.summary


def test_change_uses_prior_observed_close_and_revisions_are_diagnostic_only() -> None:
    old = _bars(7)
    old[4]["close"] = "102.0"
    old[5]["volume"] = "1"  # outside the previous cutoff
    old[6]["close"] = "forming"  # possible with a 90-second receipt window
    rows = _bars(10)
    rows[4]["close"] = "102"
    rows[-1]["close"] = "99.96"
    original = _analyze(rows, previous=old)
    rows[0]["volume"] = 500
    rows[1]["volume"] = "800"
    rows[4]["volume"] = 20
    changed = _analyze(rows, previous=old)
    assert original.volume_revisions == 0 and changed.volume_revisions == 2
    assert changed.summary == original.summary and changed.change == original.change
    assert changed.change is not None and "09:35–09:40" in changed.change
    assert "102.0和99.96美元" in changed.change
    assert "五分钟下跌2.00%。相对开盘价由涨转跌。" in changed.change
    assert "下跌0.04%" in changed.summary
    assert _analyze(rows).change is None


@pytest.mark.parametrize("issue", ["incomplete", "stale", "malformed", "revised"])
def test_no_change_when_previous_not_comparable(issue: str) -> None:
    rows = _bars(10)
    prior = _bars(5)
    if issue == "incomplete":
        prior.pop(2)
    elif issue == "stale":
        prior = _bars(5, _OPEN - timedelta(days=3))
    elif issue == "malformed":
        prior[-1]["close"] = "NaN"
    elif issue == "revised":
        rows[4]["close"] = "101"
    assert _analyze(rows, previous=prior) == _analyze(rows)


@pytest.mark.parametrize("issue", ["empty", "previous_day", "missing", "duplicate", "reversed"])
def test_never_fill_or_reorder_minutes(issue: str) -> None:
    rows = _bars(10)
    if issue == "empty":
        rows = []
    elif issue == "previous_day":
        rows = _bars(1, _OPEN - timedelta(days=3))
    elif issue == "missing":
        rows.pop(4)
    elif issue == "duplicate":
        rows.insert(3, rows[2])
    else:
        rows.reverse()
    with pytest.raises(ValueError, match="^LONGBRIDGE_TREND_MINUTE_GAP$"):
        _analyze(rows)


@pytest.mark.parametrize(
    "invalid",
    [
        {"open": 100},
        {"low": "101"},
        {"close": "0"},
        {"high": "NaN"},
        {"volume": True},
        {"trade_session": "1"},
        {"timestamp": int(_OPEN.timestamp()) * 1000},
        {"timestamp": int(_OPEN.timestamp()) + 1},
        {"timestamp": int(_OPEN.timestamp()) + 86400},
    ],
)
def test_invalid_minute_rejected_without_source_values(invalid: dict[str, Any]) -> None:
    rows = _bars(10)
    rows[0].update(invalid)
    with pytest.raises(ValueError, match="^LONGBRIDGE_TREND_MINUTE_INVALID$"):
        _analyze(rows)


@pytest.mark.parametrize("minutes", [0, 4, 11, 395])
def test_invalid_bucket(minutes: int) -> None:
    with pytest.raises(ValueError, match="^LONGBRIDGE_TREND_WINDOW_INVALID$"):
        _analyze(_bars(10), minutes)


def test_clock_and_deadline_edges() -> None:
    rows = _bars(10)
    with pytest.raises(ValueError, match="WINDOW_INVALID"):
        _analyze(rows, opened_at=_OPEN.replace(tzinfo=None))
    with pytest.raises(ValueError, match="WINDOW_INVALID"):
        _analyze(rows, opened_at=_OPEN + _MINUTE)
    with pytest.raises(ValueError, match="CUTOFF_PENDING"):
        _analyze(rows, delay=-0.001)
    with pytest.raises(ValueError, match="RECEIPT_LATE"):
        _analyze(rows, delay=90.001)
    assert _analyze(rows, delay=90).minutes == 10


@pytest.mark.parametrize(
    ("opened", "count", "local_close"),
    [
        (datetime(2026, 6, 15, 13, 30, tzinfo=UTC), 390, "16:00"),
        (datetime(2026, 11, 27, 14, 30, tzinfo=UTC), 210, "13:00"),
    ],
)
def test_complete_and_early_close_after_session(
    opened: datetime, count: int, local_close: str
) -> None:
    rows = _bars(count, opened)
    for bar in rows:
        bar.update(low="100", high="100")
    result = _analyze(rows, count, rows[:-5], opened, delay=30)
    assert result.minutes == count and local_close in result.summary
    assert "日内价格未变" in result.summary
    assert result.change is not None and "五分钟持平" in result.change


def test_decimal_precision_does_not_turn_a_small_move_into_flat() -> None:
    rows = _bars(10)
    rows[-1]["close"] = "99.999999999999999999999999"
    with localcontext() as context:
        context.prec = 4
        result = _analyze(rows, previous=_bars(5))
    assert result.close == Decimal(rows[-1]["close"])
    assert result.change is not None and "下跌不足0.01%" in result.change


def test_hour_boundary_requires_the_last_closed_minute_even_with_full_count() -> None:
    # A full 33-bar response can include three older bars and 10:00 but omit 09:59.
    older = _bars(3, _OPEN - timedelta(days=1))
    current = _bars(31)
    current[-1]["close"] = "unfinished"
    without_last_closed = older + current[:29] + current[30:]
    assert len(without_last_closed) == 33
    with pytest.raises(ValueError, match="^LONGBRIDGE_TREND_MINUTE_GAP$"):
        _analyze(without_last_closed, minutes=30, delay=40)
    complete = _analyze(older[1:] + current, minutes=30, delay=40)
    assert complete.minutes == 30 and complete.close == Decimal("100")
