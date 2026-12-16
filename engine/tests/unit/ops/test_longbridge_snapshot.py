"""Offline tests for the bounded, value-free HTTP summary."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from unittest import TestCase

from nexus.ops import longbridge_snapshot

_SYMBOLS = ("ONE.US", "TWO.US", "THREE.US")
_BASE = int(datetime(2026, 12, 14, 14, 30, tzinfo=UTC).timestamp())


def _bar(stamp: int) -> dict[str, Any]:
    return {
        "timestamp": str(stamp),
        "open": "123.2",
        "close": "123.3",
        "high": "123.4",
        "low": "123.1",
        "volume": "500",
    }


class TestSnapshot(TestCase):
    def setUp(self) -> None:
        self.calls: list[tuple[str, dict[str, object]]] = []
        self.quotes: dict[str, Any] = {
            "secu_quote": [
                {"symbol": s, "last_done": "123.2", "timestamp": str(_BASE + i)}
                for i, s in enumerate(reversed(_SYMBOLS))
            ]
        }
        self.books: list[dict[str, Any]] = [
            {
                "symbol": s,
                "ask": [{"position": 1, "price": "123.3", "volume": "100"}],
                "bid": [{"position": 1, "price": "123.1", "volume": "200"}],
            }
            for s in _SYMBOLS
        ]
        self.bars: list[dict[str, Any]] = [
            {"symbol": s, "candlesticks": [_bar(_BASE + i * 60) for i in range(10)]}
            for s in _SYMBOLS
        ]

    def send(self, path: str, body: dict[str, object]) -> dict[str, Any]:
        self.calls.append((path, body))
        return [self.quotes, *self.books, *self.bars][len(self.calls) - 1]

    def test_requests_and_exact_public_fields(self) -> None:
        result = longbridge_snapshot.snapshot(_SYMBOLS, self.send)
        expected = [("/v1/quote/quotes", {"symbol": list(_SYMBOLS)})]
        self.assertEqual(self.calls[:1], expected)
        self.assertEqual(self.calls[1:4], [("/v1/quote/depth", {"symbol": s}) for s in _SYMBOLS])
        self.assertEqual(
            self.calls[4:],
            [
                (
                    "/v1/quote/candlesticks",
                    {"symbol": s, "period": 1, "count": 10, "adjust_type": 0, "trade_session": 0},
                )
                for s in _SYMBOLS
            ],
        )
        self.assertEqual(
            result,
            {
                "quote_count": 3,
                "oldest_trade_utc": "2026-12-14T14:30:00+00:00",
                "latest_trade_utc": "2026-12-14T14:30:02+00:00",
                "depth_count": 3,
                "two_sided_count": 3,
                "depth_source_time_available": False,
                "minute_symbol_count": 3,
                "minute_count": 30,
                "continuous_minute_symbol_count": 3,
                "oldest_minute_utc": "2026-12-14T14:30:00+00:00",
                "latest_minute_utc": "2026-12-14T14:39:00+00:00",
            },
        )

    def test_partial_coverage_does_not_invent_sides_or_fill_gaps(self) -> None:
        self.quotes["secu_quote"].pop()
        self.books[0]["ask"] = []
        self.books[1]["bid"][0]["price"] = "124"
        self.books[2]["bid"][0]["volume"] = "0"
        self.bars[0]["candlesticks"] = []
        self.bars[1]["candlesticks"][9] = _bar(_BASE + 660)
        self.bars[2]["candlesticks"].pop()
        result = longbridge_snapshot.snapshot(_SYMBOLS, self.send)
        self.assertEqual(result["quote_count"], 2)
        self.assertEqual(result["two_sided_count"], 0)
        self.assertEqual(result["minute_count"], 19)
        self.assertEqual(result["minute_symbol_count"], 2)
        self.assertEqual(result["continuous_minute_symbol_count"], 0)
        self.assertEqual(len(self.calls), 7)

    def test_daylight_saving_session_and_duplicate_minutes(self) -> None:
        first = int(datetime(2026, 6, 15, 13, 30, tzinfo=UTC).timestamp())
        self.bars[0]["candlesticks"] = [
            dict(_bar(first + i * 60), trade_session=0) for i in range(10)
        ]
        self.bars[1]["candlesticks"][1] = _bar(_BASE)
        self.bars[2]["candlesticks"].reverse()
        result = longbridge_snapshot.snapshot(_SYMBOLS, self.send)
        self.assertEqual(result["continuous_minute_symbol_count"], 1)

    def test_malformed_data_stops_without_exposing_values(self) -> None:
        rows = self.quotes["secu_quote"]
        for target, key, value in (
            (rows[0], "symbol", rows[1]["symbol"]),
            (rows[0], "timestamp", _BASE * 1000),
            (self.books[0], "symbol", "OTHER.US"),
            (self.books[0]["bid"][0], "volume", True),
            (self.books[0]["ask"][0], "price", "NaN"),
            (self.bars[0], "symbol", _SYMBOLS[2]),
            (self.bars[1], "candlesticks", [dict(_bar(_BASE), trade_session=1)]),
            (self.bars[1], "candlesticks", [_bar(_BASE - 60)]),
            (self.bars[2]["candlesticks"][0], "high", "123"),
        ):
            with self.subTest(key=key):
                self.calls.clear()
                old = target[key]
                target[key] = value
                with self.assertRaisesRegex(ValueError, "^LONGBRIDGE_SNAPSHOT_RESPONSE_INVALID$"):
                    longbridge_snapshot.snapshot(_SYMBOLS, self.send)
                target[key] = old

    def test_invalid_symbols_precede_any_requests(self) -> None:
        for symbols in (_SYMBOLS[:2], (_SYMBOLS[0],) * 3, (*_SYMBOLS[:2], "OTHER.HK")):
            with self.assertRaisesRegex(ValueError, "^LONGBRIDGE_SNAPSHOT_SYMBOLS_INVALID$"):
                longbridge_snapshot.snapshot(symbols, self.send)
        self.assertFalse(self.calls)
