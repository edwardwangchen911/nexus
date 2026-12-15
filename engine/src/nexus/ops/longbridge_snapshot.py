"""Summarize one bounded Longbridge HTTP probe. No storage or market admission."""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import UTC, datetime, time
from decimal import Decimal
from itertools import pairwise
from typing import Any
from zoneinfo import ZoneInfo

_DATA_ERROR = "LONGBRIDGE_SNAPSHOT_RESPONSE_INVALID"
_MINUTES = 10
_EASTERN = ZoneInfo("America/New_York")


def _rows(data: object, key: str, limit: int) -> list[dict[str, Any]]:
    rows = data.get(key) if isinstance(data, dict) else None
    if (
        not isinstance(rows, list)
        or len(rows) > limit
        or not all(isinstance(row, dict) for row in rows)
    ):
        raise ValueError(_DATA_ERROR)
    return rows


def _uint(value: object) -> int:
    if type(value) is int and 0 <= value < 2**63:
        return value
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,19}", value) and int(value) < 2**63:
        return int(value)
    raise ValueError(_DATA_ERROR)


def _price(value: object) -> Decimal:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,24}(?:\.[0-9]{1,24})?", value):
        raise ValueError(_DATA_ERROR)
    return Decimal(value)


def _timestamp(row: dict[str, Any]) -> datetime:
    seconds = _uint(row.get("timestamp"))
    if not 0 < seconds < 10**10:
        raise ValueError(_DATA_ERROR)
    return datetime.fromtimestamp(seconds, UTC)


def _top(data: dict[str, Any], side: str) -> Decimal | None:
    if data.get(side) is None:
        return None
    levels = _rows(data, side, 10)
    if not levels:
        return None
    top = [level for level in levels if _uint(level.get("position")) == 1]
    if len(top) != 1:
        raise ValueError(_DATA_ERROR)
    price = _price(top[0].get("price"))
    return price if price > 0 and _uint(top[0].get("volume")) > 0 else None


def _minute(row: dict[str, Any]) -> datetime:
    stamp = _timestamp(row)
    local = stamp.astimezone(_EASTERN)
    # Protobuf's default intraday session (0) may be omitted in JSON.
    if (
        _uint(row.get("trade_session", 0)) != 0
        or local.second
        or local.weekday() >= 5
        or not time(9, 30) <= local.time() < time(16)
    ):
        raise ValueError(_DATA_ERROR)
    low, start, close, high = (_price(row.get(key)) for key in ("low", "open", "close", "high"))
    if not (0 < low <= start <= high and low <= close <= high):
        raise ValueError(_DATA_ERROR)
    _uint(row.get("volume"))
    return stamp


def _bounds(prefix: str, times: list[datetime]) -> dict[str, str | None]:
    return {
        f"oldest_{prefix}_utc": min(times).isoformat() if times else None,
        f"latest_{prefix}_utc": max(times).isoformat() if times else None,
    }


def snapshot(
    symbols: tuple[str, ...],
    send: Callable[[str, dict[str, object]], dict[str, Any]],
) -> dict[str, object]:
    """Read last trades, untimed depth and recent unadjusted regular-session bars."""
    if (
        len(symbols) != 3
        or not all(isinstance(s, str) and re.fullmatch(r"[A-Z][A-Z0-9.-]*\.US", s) for s in symbols)
        or len(set(symbols)) != 3
    ):
        raise ValueError("LONGBRIDGE_SNAPSHOT_SYMBOLS_INVALID")

    quotes = send("/v1/quote/quotes", {"symbol": list(symbols)})
    seen: set[str] = set()
    trades: list[datetime] = []
    for row in _rows(quotes, "secu_quote", len(symbols)):
        symbol = row.get("symbol")
        if symbol not in symbols or symbol in seen or _price(row.get("last_done")) <= 0:
            raise ValueError(_DATA_ERROR)
        seen.add(symbol)
        trades.append(_timestamp(row))

    depth_count = two_sided = 0
    for symbol in symbols:
        book = send("/v1/quote/depth", {"symbol": symbol})
        if not isinstance(book, dict) or book.get("symbol") != symbol:
            raise ValueError(_DATA_ERROR)
        bid, ask = _top(book, "bid"), _top(book, "ask")
        depth_count += bid is not None or ask is not None
        two_sided += bid is not None and ask is not None and bid <= ask

    minutes: list[datetime] = []
    covered = continuous = 0
    for symbol in symbols:
        data = send(
            "/v1/quote/candlesticks",
            {
                "symbol": symbol,
                "count": _MINUTES,
                "period": 1,
                "adjust_type": 0,
                "trade_session": 0,
            },
        )
        if not isinstance(data, dict) or data.get("symbol") != symbol:
            raise ValueError(_DATA_ERROR)
        stamps = [_minute(row) for row in _rows(data, "candlesticks", _MINUTES)]
        minutes.extend(stamps)
        covered += bool(stamps)
        continuous += len(stamps) == _MINUTES and all(
            (b - a).total_seconds() == 60 for a, b in pairwise(stamps)
        )

    # Neither the last trade nor the HTTP response time dates the order book.
    return {
        "quote_count": len(trades),
        **_bounds("trade", trades),
        "depth_count": depth_count,
        "two_sided_count": two_sided,
        "depth_source_time_available": False,
        "minute_symbol_count": covered,
        "minute_count": len(minutes),
        "continuous_minute_symbol_count": continuous,
        **_bounds("minute", minutes),
    }
