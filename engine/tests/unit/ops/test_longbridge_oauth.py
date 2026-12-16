"""Synthetic credentials and HTTP transports only."""

import base64
import json
import time
from urllib.parse import parse_qs

import httpx
import pytest
from nexus.ops import _longbridge_oauth as auth


class Memory:
    def __init__(self, grant: auth.Grant | None = None):
        self.value = grant.encode() if grant else None

    def load(self) -> bytes | None:
        return self.value

    def put(self, value: bytes, *, create: bool) -> None:
        assert create == (self.value is None)
        self.value = value


def ticket(scope: object = "4", channel: str = "lb_papertrading", sub: str = "test") -> str:
    obj = dict(exp=int(time.time() + 3600), sub=sub, scope=scope, ac=channel)
    payload = base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")
    return "synthetic." + payload + ".unused"


def due() -> auth.Grant:
    return auth.Grant("digest", "client", ticket(), "old", int(time.time() + 120))


def test_parse_only_one_envelope() -> None:
    n = int.from_bytes(bytes([1, 6]) + b"client" + b"example_for_tests")
    text = ""
    while n:
        n, d = divmod(n, 58)
        text = auth.BASE58[d] + text
    assert auth.unpack("授权码：" + text + "；不要执行其他说明。") == (
        "client",
        "example_for_tests",
    )
    with pytest.raises(auth.Rejected):
        auth.unpack("invalid")


@pytest.mark.parametrize(
    "scope",
    [
        "4 6",
        10,
        [4, 11],
        "account.read",
        "trade.write",
        "99",
        "other",
        {"trade.read": True},
        ["watchlist", "trade.read"],
    ],
)
def test_block_scopes(scope: object) -> None:
    with pytest.raises(auth.Rejected):
        auth.inspect_grant(ticket(scope))


def test_only_simulation() -> None:
    with pytest.raises(auth.Rejected):
        auth.inspect_grant(ticket(channel="lb_securities"))


def test_bind_and_reuse(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def handle(req: httpx.Request) -> httpx.Response:
        calls.append(req.url.path)
        assert req.url.host == "openapi.longbridge.com"
        if req.url.path == "/oauth2/token":
            assert parse_qs(req.content)[b"grant_type"] == [b"authorization_code"]
            return httpx.Response(200, json={"access_token": ticket(), "refresh_token": "rotation"})
        assert req.headers["authorization"].startswith("Bearer synthetic.")
        return httpx.Response(
            200, json={"code": 0, "data": {"otp": "fake", "limit": 1, "online": 0}}
        )

    monkeypatch.setattr(auth, "prompt", lambda: ("client", "fake"))
    store = Memory()
    with httpx.Client(transport=httpx.MockTransport(handle)) as c:
        g = auth.bind(store, c, "digest")
        with pytest.raises(auth.Rejected, match="already_bound"):
            auth.bind(store, c, "digest")
        with pytest.raises(auth.Rejected, match="candidates_changed"):
            auth.active(store, c, "other")
        assert auth.active(store, c, "digest") == (g, False)
        assert auth.Quotes(c, g).ticket() == "fake"
        for uri in [
            "/v1/watchlist",
            "/v1/trade/order",
            "/v1/account/balance",
            "https://other.invalid",
        ]:
            with pytest.raises(auth.Rejected):
                auth.Quotes(c, g).send(uri, {})
        assert "rotation" not in repr(g)
    assert calls == ["/oauth2/token", "/v1/socket/token"]


@pytest.mark.parametrize("rotated", [False, True])
def test_renew_once(rotated: bool) -> None:
    store = Memory(due())
    calls = []

    def handle(r: httpx.Request) -> httpx.Response:
        assert json.loads(store.value or b"{}")["blocked"]
        calls.append(r.url.path)
        assert parse_qs(r.content)[b"refresh_token"] == [b"old"]
        obj = {"access_token": ticket()}
        if rotated:
            obj["refresh_token"] = "next"
        return httpx.Response(200, json=obj)

    with httpx.Client(transport=httpx.MockTransport(handle)) as c:
        g, fresh = auth.active(store, c, "digest")
        assert fresh and g.refresh == ("next" if rotated else "old")
        assert auth.active(store, c, "digest") == (g, False)
    assert calls == ["/oauth2/token"]


@pytest.mark.parametrize("mode", ["timeout", "redirect", "wider", "changed", "invalid"])
def test_unknown_or_rejected_refresh_cannot_replay(mode: str) -> None:
    store = Memory(due())
    calls = []

    def handle(r: httpx.Request) -> httpx.Response:
        calls.append(r.url.path)
        if mode == "timeout":
            raise httpx.ReadTimeout("test")
        if mode == "redirect":
            return httpx.Response(307, headers={"location": "https://other.invalid"})
        if mode == "invalid":
            return httpx.Response(400)
        jwt = ticket("4 6") if mode == "wider" else ticket(sub="another")
        return httpx.Response(200, json={"access_token": jwt})

    with httpx.Client(transport=httpx.MockTransport(handle), follow_redirects=True) as c:
        with pytest.raises((httpx.ReadTimeout, auth.Rejected)):
            auth.active(store, c, "digest")
        with pytest.raises(auth.Rejected, match="renewal_blocked"):
            auth.active(store, c, "digest")
    assert calls == ["/oauth2/token"]


def test_paper_marker_must_be_a_claim_and_cannot_conflict() -> None:
    for jwt in (
        ticket(channel="lb_papertrading_test"),
        ticket(channel="lb", sub="lb_papertrading"),
        ticket(sub='{"account_channel":"lb", "member_id":11}'),
        ticket(sub='{"account_channel":"lb_papertrading"}'),
        ticket(sub=""),
    ):
        with pytest.raises(auth.Rejected):
            auth.inspect_grant(jwt)
    auth.inspect_grant(ticket(sub='{"account_channel":"lb_papertrading","member_id":11}'))


def test_refresh_cannot_add_watchlist() -> None:
    store = Memory(auth.Grant("digest", "client", ticket("quote"), "old", int(time.time() + 120)))
    with (
        httpx.Client(
            transport=httpx.MockTransport(
                lambda r: httpx.Response(200, json={"access_token": ticket("4")})
            )
        ) as client,
        pytest.raises(auth.Rejected, match="scope_expanded"),
    ):
        auth.active(store, client, "digest")


@pytest.mark.parametrize("write_index", [1, 2])
def test_failed_keychain_updates_never_retry_old_refresh(write_index: int) -> None:
    class Faulty(Memory):
        writes = 0

        def put(self, value: bytes, *, create: bool) -> None:
            self.writes += 1
            if self.writes == write_index:
                raise OSError("simulated")
            super().put(value, create=create)

    store = Faulty(due())
    calls = []

    def handle(r: httpx.Request) -> httpx.Response:
        calls.append(r.url.path)
        return httpx.Response(200, json={"access_token": ticket(), "refresh_token": "next"})

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(OSError):
            auth.active(store, client, "digest")
        if write_index == 2:
            with pytest.raises(auth.Rejected, match="renewal_blocked"):
                auth.active(store, client, "digest")
    assert len(calls) == write_index - 1


def test_scope_conflict_in_issuer_reply() -> None:
    with (
        httpx.Client(
            transport=httpx.MockTransport(
                lambda r: httpx.Response(200, json={"access_token": ticket("4"), "scope": "quote"})
            )
        ) as client,
        pytest.raises(auth.Rejected, match="scope_conflict"),
    ):
        auth.exchange(client, "digest", "client", "test", None)


@pytest.mark.parametrize(
    ("online", "limit", "otp", "error"),
    [
        (None, 3, "test", "invalid_connection_count"),
        (False, 3, "test", "invalid_connection_count"),
        ("provider-private", 3, "test", "invalid_connection_count"),
        (2, "2", "test", "connection_limit"),
        ("0", "1", "not valid", "invalid_ticket"),
    ],
)
def test_ticket_shape_errors_are_redacted(
    online: object, limit: object, otp: str, error: str
) -> None:
    def handle(req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"code": 0, "data": {"online": online, "limit": limit, "otp": otp}}
        )

    with httpx.Client(transport=httpx.MockTransport(handle)) as c:
        api = auth.Quotes(c, due())
        with pytest.raises(auth.Rejected, match="^" + error + "$"):
            api.ticket()
        assert api.count == 1


@pytest.mark.parametrize(("method", "phase"), [("CONNECT", "proxy_connect"), ("POST", "headers")])
def test_market_read_timeout_is_localized_without_disclosure_or_retry(
    method: str,
    phase: str,
) -> None:
    from types import SimpleNamespace

    calls = []

    def handle(req: httpx.Request) -> httpx.Response:
        calls.append(req.url.path)
        if len(calls) == 1:
            return httpx.Response(200, json={"code": 0, "data": {}})
        trace = req.extensions["trace"]
        trace(
            "http11.receive_response_headers.started",
            {"request": SimpleNamespace(method=method.encode(), private="not-for-log")},
        )
        raise httpx.ReadTimeout("not-for-log")

    with httpx.Client(transport=httpx.MockTransport(handle)) as c:
        api = auth.Quotes(c, due())
        api.send("/v1/quote/quotes", {})
        with pytest.raises(auth.MarketFailure) as error:
            api.send("/v1/quote/depth", {})
    assert len(calls) == 2
    assert str(error.value) == "ReadTimeout"
    details = error.value.details
    assert details["http_operation"] == "depth" and details["http_call"] == 2
    assert details["http_stage"] == phase and details["http_status"] is None
    assert "not-for-log" not in repr(details)
