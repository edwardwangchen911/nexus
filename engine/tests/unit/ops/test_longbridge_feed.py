"""Use a fake Keychain, temporary lock and mock transport for the entire batch."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
import pytest
from nexus.ops import _longbridge_oauth as oauth
from nexus.ops import longbridge_feed as feed
from nexus.ops import longbridge_quote_probe as probe
from unit.ops.test_longbridge_oauth import Memory, ticket

_BINDINGS = {s: UUID(int=i) for i, s in enumerate(("BBB", "CCC", "AAA"), 1)}
_BINDING = probe.identity(_BINDINGS)[1]
_BAR = {
    "timestamp": "1797336000",
    "trade_session": 0,
    "open": "1.0100",
    "high": "1.02",
    "low": "1.01",
    "close": "1.02",
    "volume": "45",
    "turnover": "45.7000",
}


def _deadline() -> datetime:
    return datetime.now(UTC) + timedelta(seconds=30)


def _grant(binding: str = _BINDING, *, due: bool = False) -> oauth.Grant:
    return oauth.Grant(binding, "client", ticket(), "old", int(time.time()) + (10 if due else 900))


class _Fake:
    def __init__(self) -> None:
        self.store = Memory(_grant())
        self.calls: list[httpx.Request] = []
        self.replies: dict[str, Any] = {}
        self.now = 0.0

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        if request.url.path == "/oauth2/token":
            key = "refresh"
        else:
            key = json.loads(request.content)["symbol"]
        reply = self.replies.get(key)
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, httpx.Response):
            return reply
        if reply is None:
            reply = {
                "symbol": key,
                "private": "do-not-store",
                "candlesticks": [dict(_BAR, extra="do-not-store"), {"timestamp": 123}],
            }
        return httpx.Response(200, json={"code": 0, "private": "do-not-store", "data": reply})


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Fake:
    fake = _Fake()
    monkeypatch.delenv("SSLKEYLOGFILE", raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    (tmp_path / "Library/Application Support").mkdir(parents=True)
    monkeypatch.setattr(feed, "Keychain", lambda: fake.store)
    monkeypatch.setattr(feed, "monotonic", lambda: fake.now)
    monkeypatch.setattr(feed, "sleep", lambda _: None)
    original = httpx.Client

    def client(**kwargs: Any) -> httpx.Client:
        assert kwargs["follow_redirects"] is False and kwargs["trust_env"] is False
        return original(transport=httpx.MockTransport(fake.handle), **kwargs)

    monkeypatch.setattr(feed.httpx, "Client", client)
    return fake


@pytest.mark.parametrize("count", [12, 400])
def test_exact_requests_wire_values_and_redaction(count: int, fake: _Fake) -> None:
    before = datetime.now(UTC)
    results = list(feed.fetch_minutes(_BINDINGS, count=count, deadline=_deadline()))
    assert [r.symbol for r in results] == ["AAA", "BBB", "CCC"]
    after = datetime.now(UTC)
    for req, result in zip(fake.calls, results, strict=True):
        assert req.method == "POST"
        assert str(req.url) == "https://openapi.longbridge.com/v1/quote/candlesticks"
        assert req.headers["Authorization"].startswith("Bearer synthetic.")
        assert 0 < req.extensions["timeout"]["read"] <= 5
        code = result.symbol + ".US"
        assert json.loads(req.content) == {
            "symbol": code,
            "period": 1,
            "count": count,
            "trade_session": 0,
            "adjust_type": 0,
        }
        assert result.received_at.tzinfo is UTC
        assert before <= result.received_at <= after
        assert result.data == {"symbol": code, "candlesticks": [_BAR, {"timestamp": 123}]}


def test_grant_binds_exact_symbols_and_instrument_ids_not_just_batch_size(fake: _Fake) -> None:
    larger = {**_BINDINGS, "DDD": UUID(int=4)}
    fake.store = Memory(_grant(due=True))
    for changed in (larger, {**_BINDINGS, "CCC": UUID(int=7)}, {"AAA": _BINDINGS["AAA"]}):
        with pytest.raises(oauth.Rejected, match="candidates_changed"):
            list(feed.fetch_minutes(changed, count=12, deadline=_deadline()))
    assert not fake.calls
    # Simulate an independently bound larger batch. The manual probe is unchanged.
    with pytest.raises(ValueError):
        probe.identity(larger)
    fake.store = Memory(_grant(feed._identity(larger)[1]))
    assert [r.symbol for r in feed.fetch_minutes(larger, count=12, deadline=_deadline())] == sorted(
        larger
    )


def test_one_refresh_then_read_with_rotated_grant(fake: _Fake) -> None:
    fake.store = Memory(_grant(due=True))
    fake.replies["refresh"] = httpx.Response(
        200, json={"access_token": ticket(), "refresh_token": "next"}
    )
    assert len(list(feed.fetch_minutes(_BINDINGS, count=12, deadline=_deadline()))) == 3
    assert [r.url.path for r in fake.calls] == ["/oauth2/token"] + [feed._ROUTE] * 3
    assert b"grant_type=refresh_token" in fake.calls[0].content
    active = oauth.load(fake.store, _BINDING)
    assert active is not None and active.refresh == "next"


def test_unknown_refresh_stays_blocked_and_sanitized(fake: _Fake) -> None:
    fake.store = Memory(_grant(due=True))
    fake.replies["refresh"] = httpx.ReadTimeout("private-text")
    with pytest.raises(oauth.Rejected, match="^feed_unavailable$"):
        list(feed.fetch_minutes(_BINDINGS, count=12, deadline=_deadline()))
    with pytest.raises(oauth.Rejected, match="renewal_blocked"):
        list(feed.fetch_minutes(_BINDINGS, count=12, deadline=_deadline()))
    assert [r.url.path for r in fake.calls] == ["/oauth2/token"]


@pytest.mark.parametrize(
    "bad",
    [
        httpx.ReadTimeout("private-text"),
        httpx.Response(307, headers={"location": "https://other.invalid"}),
        httpx.Response(200, json={"code": 99, "message": "private-text"}),
        {"symbol": "CCC.US", "candlesticks": [_BAR]},
        {"symbol": "BBB.US", "candlesticks": []},
        {"symbol": "BBB.US", "candlesticks": [_BAR] * 13},
        {"symbol": "BBB.US", "candlesticks": [dict(_BAR, volume={"private": "text"})]},
        {"symbol": "BBB.US", "candlesticks": [dict(_BAR, open="private-text")]},
    ],
)
def test_isolate_failed_symbol_without_retry(fake: _Fake, bad: object) -> None:
    fake.replies["BBB.US"] = bad
    result = list(feed.fetch_minutes(_BINDINGS, count=12, deadline=_deadline()))
    assert [r.symbol for r in result] == ["AAA", "CCC"]
    assert [json.loads(req.content)["symbol"] for req in fake.calls] == [
        "AAA.US",
        "BBB.US",
        "CCC.US",
    ]


def test_exclusive_until_done_and_deadline_rechecked_between_symbols(fake: _Fake) -> None:
    batch = feed.fetch_minutes(_BINDINGS, count=12, deadline=_deadline())
    assert next(batch).symbol == "AAA"
    with pytest.raises(oauth.Rejected, match="lock_busy"):
        list(feed.fetch_minutes(_BINDINGS, count=12, deadline=_deadline()))
    fake.now = 28
    assert list(batch) == []
    assert len(fake.calls) == 1
    with probe.exclusive():
        pass


def test_late_response_is_not_admitted_or_replayed(
    fake: _Fake, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = fake.handle

    def slow(request: httpx.Request) -> httpx.Response:
        fake.now = 31
        return original(request)

    monkeypatch.setattr(fake, "handle", slow)
    assert not list(feed.fetch_minutes(_BINDINGS, count=12, deadline=_deadline()))
    assert len(fake.calls) == 1


def test_slow_keychain_cannot_start_refresh(fake: _Fake, monkeypatch: pytest.MonkeyPatch) -> None:
    fake.store = Memory(_grant(due=True))
    original = fake.store.load

    def load() -> bytes | None:
        fake.now = 31
        return original()

    monkeypatch.setattr(fake.store, "load", load)
    with pytest.raises(oauth.Rejected, match="insufficient_time"):
        list(feed.fetch_minutes(_BINDINGS, count=12, deadline=_deadline()))
    assert not fake.calls and "blocked" not in json.loads(original() or b"{}")


def test_reject_unsafe_or_insufficient_requests_before_keychain(
    fake: _Fake, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(feed, "Keychain", lambda: pytest.fail("unexpected credential access"))
    for count in (True, 11, 401):
        with pytest.raises(oauth.Rejected):
            list(feed.fetch_minutes(_BINDINGS, count=count, deadline=_deadline()))
    for bindings in ({}, {"AAA.US": UUID(int=1)}, {**_BINDINGS, "AAA": _BINDINGS["BBB"]}):
        with pytest.raises(oauth.Rejected):
            list(feed.fetch_minutes(bindings, count=12, deadline=_deadline()))
    with pytest.raises(oauth.Rejected):
        list(feed.fetch_minutes(_BINDINGS, count=12, deadline=datetime.now()))
    assert not list(feed.fetch_minutes(_BINDINGS, count=12, deadline=datetime.now(UTC)))
    monkeypatch.setenv("SSLKEYLOGFILE", "forbidden")
    with pytest.raises(oauth.Rejected, match="tls_logging_enabled"):
        list(feed.fetch_minutes(_BINDINGS, count=12, deadline=_deadline()))
    assert not fake.calls


@pytest.mark.parametrize(
    "value",
    [
        "http://user:pw@127.0.0.1:8765",
        "http://external.invalid:1234",
        "http://127.0.0.1:8765/token",
        "https://[::1]:1234",
        "http://localhost:0",
        "http://localhost:abc",
        "http://localhost:3128?query",
    ],
)
def test_only_existing_local_tunnel_without_credentials(value):
    with pytest.raises(oauth.Rejected, match="unsupported_gateway"):
        feed.local_gateway(value)


def test_market_diagnostics_only_save_fixed_stages(fake):
    fake.replies["AAA.US"] = httpx.ConnectError("private-text")
    fake.replies["BBB.US"] = {"symbol": "BBB.US", "candlesticks": []}
    errors = {}
    result = list(feed.fetch_minutes(_BINDINGS, count=12, deadline=_deadline(), failures=errors))
    assert errors == {"AAA": "market_connect", "BBB": "invalid_response"}
    assert [r.symbol for r in result] == ["CCC"] and len(fake.calls) == 3


@pytest.mark.asyncio
async def test_isolated_child_uses_only_the_preconfigured_loopback_tunnel(monkeypatch):
    from nexus.ops import longbridge_research as research

    proxy = "http://127.0.0.1:7654"
    for name in ("NO_PROXY", "no_proxy", "https_proxy", "SSLKEYLOGFILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HTTPS_PROXY", proxy)
    monkeypatch.setenv("PRIVATE_DATA", "private-text")

    class Child:
        returncode = 0

        async def communicate(self, raw):
            assert b"private-text" not in raw
            assert json.loads(raw)[-1] == proxy
            return b'[[],{"AAA":"market_tls"}]', b""

    async def spawn(*args, **kwargs):
        assert not {"PRIVATE_DATA", "HTTP_PROXY", "HTTPS_PROXY"} & kwargs["env"].keys()
        return Child()

    monkeypatch.setattr(research.asyncio, "create_subprocess_exec", spawn)
    end = datetime.now(UTC)
    slot = research.Window(end - timedelta(minutes=5), end, _deadline(), _deadline(), False, False)
    results = await research.collect(_BINDINGS, slot)
    assert results["AAA"].failure == "market_tls"
    monkeypatch.setenv("NO_PROXY", "openapi.longbridge.com")
    assert feed.configured_gateway() is None
