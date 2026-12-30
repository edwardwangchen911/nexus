"""Single-pass Longbridge regular minutes for research and monitoring only."""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from time import monotonic, sleep
from typing import Any
from urllib.parse import urlsplit
from urllib.request import proxy_bypass
from uuid import UUID

import httpx

from nexus.ops import _longbridge_oauth as oauth
from nexus.ops._longbridge_keychain import Keychain, Store
from nexus.ops.longbridge_quote_probe import exclusive

_ROUTE = "/v1/quote/candlesticks"
_FIELDS = {"timestamp", "open", "high", "low", "close", "volume", "turnover", "trade_session"}
_TIMEOUT = 5.0


@dataclass(frozen=True, repr=False)
class MinuteResponse:
    symbol: str
    received_at: datetime
    data: dict[str, Any]


def _identity(bindings: dict[str, UUID]) -> tuple[tuple[str, ...], str]:
    # Same canonical bytes as longbridge_quote_probe.identity, without assuming
    # a batch size. oauth.active requires an exact match with the stored grant.
    if (
        not bindings
        or not all(isinstance(k, str) and re.fullmatch("[A-Z]{1,5}", k) for k in bindings)
        or not all(isinstance(v, UUID) for v in bindings.values())
        or len(set(bindings.values())) != len(bindings)
    ):
        raise oauth.Rejected("invalid_bindings")
    symbols = tuple(sorted(bindings))
    raw = json.dumps([(s, str(bindings[s])) for s in symbols]).encode()
    return symbols, hashlib.sha256(raw).hexdigest()


def _market_data(data: dict[str, Any], symbol: str, count: int) -> dict[str, Any] | None:
    rows = data.get("candlesticks")
    if data.get("symbol") != symbol or not isinstance(rows, list) or not 0 < len(rows) <= count:
        return None
    candles = []
    for row in rows:
        if not isinstance(row, dict):
            return None
        # Preserve wire values, order, and absent fields. Never archive server
        # metadata, nested objects or arbitrary text in numeric market fields.
        bar = {k: v for k, v in row.items() if k in _FIELDS}
        if not bar or any(
            type(v) not in (int, str) or not re.fullmatch(r"[0-9]{1,24}(?:\.[0-9]{1,24})?", str(v))
            for v in bar.values()
        ):
            return None
        candles.append(bar)
    return {"symbol": symbol, "candlesticks": candles}


@dataclass(frozen=True)
class _TimedStore:
    store: Store
    remaining: Callable[[], float]

    def load(self) -> bytes | None:
        raw = self.store.load()
        # Keychain access can block. Check again before active() can mark a
        # refresh in flight. Never interrupt the writeback of a rotated grant.
        if self.remaining() < _TIMEOUT:
            raise oauth.Rejected("insufficient_time")
        return raw

    def put(self, value: bytes, *, create: bool) -> None:
        self.store.put(value, create=create)


def local_gateway(url: str | None) -> str | None:
    """Honor an existing local HTTPS tunnel only. No credentials, PAC or endpoint discovery."""
    if not url:
        return None
    try:
        parsed = urlsplit(url)
        if (
            parsed.scheme == "http"
            and parsed.hostname in {"127.0.0.1", "::1", "localhost"}
            and parsed.port
            and parsed.path in ("", "/")
            and parsed.username is None
            and parsed.password is None
            and not parsed.query
            and not parsed.fragment
            and not any(c.isspace() for c in url)
        ):
            host = "[::1]" if parsed.hostname == "::1" else parsed.hostname
            return f"http://{host}:{parsed.port}"
    except ValueError:
        pass
    raise oauth.Rejected("unsupported_gateway")


def configured_gateway() -> str | None:
    if proxy_bypass("openapi.longbridge.com"):
        return None
    return local_gateway(os.environ.get("https_proxy", os.environ.get("HTTPS_PROXY")))


def fetch_minutes(
    bindings: dict[str, UUID],
    *,
    count: int,
    deadline: datetime,
    gateway: str | None = None,
    failures: dict[str, str] | None = None,
) -> Iterator[MinuteResponse]:
    """Yield only successful symbols. Record the missing set without replaying it.

    Use in a dedicated, time-limited process. HTTP timeouts apply per operation.
    The caller validates closed minutes and their eligibility at its own cutoff.
    """
    if os.getenv("SSLKEYLOGFILE"):
        raise oauth.Rejected("tls_logging_enabled")
    if type(count) is not int or not 12 <= count <= 400 or deadline.utcoffset() is None:
        raise oauth.Rejected("invalid_request")
    symbols, binding = _identity(bindings)
    cutoff = deadline.astimezone(UTC)
    end = monotonic() + (cutoff - datetime.now(UTC)).total_seconds()

    def remaining() -> float:
        return min(end - monotonic(), (cutoff - datetime.now(UTC)).total_seconds())

    if remaining() < _TIMEOUT:
        return
    try:
        with (
            exclusive(),
            httpx.Client(
                timeout=httpx.Timeout(_TIMEOUT, connect=3),
                follow_redirects=False,
                trust_env=False,
                proxy=local_gateway(gateway),
            ) as client,
        ):
            if remaining() < _TIMEOUT:
                return
            grant, renewed = oauth.active(_TimedStore(Keychain(), remaining), client, binding)
            api = oauth.Quotes(client, grant)
            if renewed:
                if remaining() < _TIMEOUT + 1:
                    return
                sleep(1)
            for symbol in symbols:
                if remaining() < _TIMEOUT:
                    return
                code = symbol + ".US"
                try:
                    raw = api.send(
                        _ROUTE,
                        {
                            "symbol": code,
                            "count": count,
                            "period": 1,
                            "adjust_type": 0,
                            "trade_session": 0,
                        },
                    )
                except oauth.MarketFailure as error:
                    stage = error.details.get("http_stage")
                    if (
                        failures is not None
                        and isinstance(stage, str)
                        and stage
                        in {
                            "connect",
                            "proxy_connect",
                            "tls",
                            "send",
                            "headers",
                            "body",
                            "response",
                        }
                    ):
                        failures[symbol] = "market_" + stage
                    continue
                received = datetime.now(UTC)
                if received >= cutoff or monotonic() >= end:
                    return
                data = _market_data(raw, code, count)
                if data is not None:
                    yield MinuteResponse(symbol, received, data)
                elif failures is not None:
                    failures[symbol] = "invalid_response"
    except oauth.Rejected:
        raise
    except BlockingIOError:
        raise oauth.Rejected("lock_busy") from None
    except Exception:
        raise oauth.Rejected("feed_unavailable") from None
