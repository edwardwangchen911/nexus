"""Research-only summaries of completed, unadjusted Longbridge US regular-session bars."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time, timedelta
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from typing import Any
from zoneinfo import ZoneInfo

from nexus.ops.longbridge_snapshot import _minute, _timestamp, _uint

_EASTERN = ZoneInfo("America/New_York")
_MINUTE = timedelta(minutes=1)
_INTERVAL = 5 * _MINUTE


@dataclass(frozen=True)
class TrendResult:
    close: Decimal
    summary: str
    change: str | None
    volume_revisions: int
    minutes: int


def _completed(
    rows: list[dict[str, Any]], opened_at: datetime, cutoff: datetime, received_at: datetime | None
) -> list[dict[str, Any]]:
    """Require every completed bar exactly once in provider order. Never fill a gap."""
    invalid = "LONGBRIDGE_TREND_MINUTE_INVALID"
    if not isinstance(rows, list) or len(rows) > 400:
        raise ValueError(invalid)
    expected = opened_at
    completed = []
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(invalid)
        try:
            stamp = _timestamp(row)
            if received_at is not None and stamp > received_at:
                raise ValueError(invalid)
            if not opened_at <= stamp < cutoff:
                continue
            _minute(row)
        except ValueError:
            raise ValueError(invalid) from None
        if stamp != expected:
            raise ValueError("LONGBRIDGE_TREND_MINUTE_GAP")
        completed.append(row)
        expected += _MINUTE
    if expected != cutoff:
        raise ValueError("LONGBRIDGE_TREND_MINUTE_GAP")
    return completed


def _move(start: Decimal, end: Decimal) -> str:
    if end == start:
        return "持平"
    direction = "上涨" if end > start else "下跌"
    percent = abs(end - start) * 100 / start
    if percent < Decimal("0.01"):
        return f"{direction}不足0.01%"
    return f"{direction}{percent:.2f}%"


def analyze_minutes(
    rows: list[dict[str, Any]],
    *,
    opened_at: datetime,
    cutoff: datetime,
    received_at: datetime,
    deadline: datetime,
    previous: list[dict[str, Any]] | None,
) -> TrendResult:
    """Caller binds symbol, session calendar, request parameters and adjacent receipt."""
    if (
        any(
            not isinstance(at, datetime) or at.utcoffset() != timedelta(0)
            for at in (opened_at, cutoff, received_at, deadline)
        )
        or opened_at.astimezone(_EASTERN).time() != time(9, 30)
        or not _INTERVAL <= cutoff - opened_at <= timedelta(minutes=390)
        or (cutoff - opened_at) % _INTERVAL
    ):
        raise ValueError("LONGBRIDGE_TREND_WINDOW_INVALID")
    if received_at < cutoff:
        raise ValueError("LONGBRIDGE_TREND_CUTOFF_PENDING")
    if received_at > deadline:
        raise ValueError("LONGBRIDGE_TREND_RECEIPT_LATE")

    bars = _completed(rows, opened_at, cutoff, received_at)
    prior_cutoff = cutoff - _INTERVAL
    prior = []
    if previous is not None and prior_cutoff > opened_at:
        try:
            # Only bars closed by the previous cutoff were observations then.
            prior = _completed(previous, opened_at, prior_cutoff, received_at=None)
        except ValueError:
            # An unusable baseline cannot invalidate the independently complete current read.
            prior = []
    revisions = sum(_uint(old["volume"]) != _uint(new["volume"]) for old, new in zip(prior, bars))
    start = Decimal(bars[0]["open"])
    close = Decimal(bars[-1]["close"])
    low = min(Decimal(bar["low"]) for bar in bars)
    high = max(Decimal(bar["high"]) for bar in bars)
    end = cutoff.astimezone(_EASTERN)
    change = None
    with localcontext(Context(prec=100, rounding=ROUND_HALF_EVEN)):
        position = "日内价格未变"
        if low != high:
            level = (close - low) * 100 / (high - low)
            position = f"日内区间{low:f}–{high:f}美元，收在从低到高的{level:.1f}%处"
        summary = (
            f"长桥美股常规时段，不复权。纽约时间{end:%Y-%m-%d %H:%M}，"
            f"最近一分钟收于{close:f}美元，较开盘价{start:f}美元{_move(start, close)}。"
            f"{position}。"
        )
        if prior:
            baseline = Decimal(prior[-1]["close"])
            # A correction to the baseline price must never look like a new move.
            if baseline == Decimal(bars[len(prior) - 1]["close"]):
                begin = prior_cutoff.astimezone(_EASTERN)
                change = (
                    f"纽约时间{end:%Y-%m-%d} {begin:%H:%M}–{end:%H:%M}，"
                    f"两次长桥分钟收盘价分别为{baseline:f}和{close:f}美元，"
                    f"五分钟{_move(baseline, close)}。"
                )
                if start == Decimal(prior[0]["open"]):
                    if baseline < start < close:
                        change += "相对开盘价由跌转涨。"
                    elif baseline > start > close:
                        change += "相对开盘价由涨转跌。"
    return TrendResult(close, summary, change, revisions, len(bars))
