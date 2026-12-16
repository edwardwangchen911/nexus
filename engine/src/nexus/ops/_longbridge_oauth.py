"""Connect OAuth for the paper quote probe. No account, order or watchlist routes."""

from __future__ import annotations

import base64
import json
import re
import subprocess
import time
from dataclasses import asdict, dataclass
from typing import Any

import httpx

from nexus.ops._longbridge_keychain import Store

HOST = "https://openapi.longbridge.com"
CONNECT = "https://open.longbridge.com/connect"
RENEW_BEFORE = 300
ALLOWED = {"4", "watchlist", "quote", "quote.read", "market.read"}
# https://github.com/longbridge/longbridge-terminal/blob/main/src/auth.rs
BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


class Rejected(Exception):
    """Only fixed, non-sensitive reasons can leave the client."""


def _require(ok: object, reason: str) -> None:
    if not ok:
        raise Rejected(reason)


def unpack(text: str) -> tuple[str, str]:
    """Accept one current Connect envelope. Never execute pasted instructions."""
    _require(len(text) <= 24000, "input_format")
    candidates = set(re.findall(rf"(?<!\w)[{BASE58}]{{24,2048}}(?!\w)", text))
    found = set()
    for candidate in candidates:
        n = 0
        for ch in candidate:
            n = n * 58 + BASE58.index(ch)
        data = n.to_bytes((n.bit_length() + 7) // 8)
        if len(data) < 3 or data[0] != 1 or not data[1]:
            continue
        cid, code = data[2 : 2 + data[1]], data[2 + data[1] :]
        if re.fullmatch(rb"[A-Za-z0-9_.-]{3,150}", cid) and re.fullmatch(
            rb"[A-Za-z0-9_~+/=.:-]{6,1600}", code
        ):
            found.add((cid.decode("ascii"), code.decode("ascii")))
    _require(len(found) == 1, "input_format")
    return found.pop()


def prompt() -> tuple[str, str]:
    subprocess.run(["/usr/bin/open", CONNECT], capture_output=True, timeout=10, check=True)
    script = """
    activate
    set msg to "长桥模拟账户 · 持续只读绑定" & return & return & ¬
        "只选模拟账户行情。禁用资产、订单和交易。不会调用自选股。" & return & return & ¬
        "粘贴本次新码或官方复制的整段说明，不要输入密码或短信验证码。" & return & return & ¬
        "凭据存入本机钥匙串，仅在查询这三股时按需续期。"
    set box to display dialog msg default answer "" with hidden answer ¬
        buttons {"取消","绑定行情"} default button 2 cancel button 1 ¬
        with title "NEXUS · 长桥" giving up after 600
    if gave up of box then return ""
    return text returned of box
    """
    time.sleep(1)
    proc = subprocess.run(["/usr/bin/osascript", "-e", script], capture_output=True, timeout=615)
    _require(proc.returncode == 0 and proc.stdout.strip(), "cancelled")
    return unpack(proc.stdout.decode())


def _region(credential: str) -> str:
    return "us" if credential.startswith("us_") else "ap"


def _scopes(value: object) -> set[str]:
    if isinstance(value, list):
        return set().union(*(_scopes(v) for v in value))
    if isinstance(value, dict):
        _require(all(isinstance(v, bool) for v in value.values()), "scope_format")
        return {str(k) for k, v in value.items() if v}
    _require(type(value) in (str, int), "scope_format")
    return set(re.split(r"[\s,;]+", str(value).strip())) - {""}


def _permissions(obj: dict[str, Any], *, required: bool) -> set[str]:
    fields = {"scope", "scopes", "scp", "permissions", "granted_scopes"} & obj.keys()
    _require(fields or not required, "scope_unknown")
    normalized = set()
    for key in fields:
        assigned = _scopes(obj[key])
        _require(assigned <= ALLOWED, "scope_rejected")
        normalized.add(bool(assigned & {"4", "watchlist"}))
    _require(len(normalized) <= 1, "scope_conflict")
    return {"watchlist"} if True in normalized else set()


def _subject(claims: dict[str, Any]) -> object:
    subject = claims.get("sub")
    if isinstance(subject, str) and subject.strip():
        if subject.lstrip().startswith("{"):
            result = json.loads(subject)
            _require(isinstance(result, dict) and result, "identity_unknown")
            ids = [
                v
                for v in (claims.get("mid"), result.get("member_id"), result.get("memberId"))
                if v is not None
            ]
            _require(
                ids
                and all(str(v).isdigit() and int(str(v)) > 0 for v in ids)
                and len({int(str(v)) for v in ids}) == 1,
                "identity_unknown",
            )
            return result
        return subject
    member = claims.get("mid")
    _require(
        type(member) in (str, int) and str(member).isdigit() and int(str(member)) > 0,
        "identity_unknown",
    )
    return ("mid", str(member))


def inspect_grant(access: str) -> dict[str, Any]:
    """Check claims of the token obtained directly from the verified issuer over TLS."""
    _require(
        isinstance(access, str) and len(access) <= 16384 and access.count(".") == 2, "token_format"
    )
    part = access.split(".")[1]
    claims = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
    _require(isinstance(claims, dict) and type(claims.get("exp")) is int, "expiry_unknown")
    _permissions(claims, required=True)
    # The official CLI checks all three locations; a note or client name
    # containing the word "papertrading" is not an account channel.
    sub = _subject(claims)
    channels = [claims.get("ac"), claims.get("account_channel")]
    if isinstance(sub, dict):
        channels.append(sub.get("account_channel"))
    present = [v for v in channels if v is not None]
    _require(
        present
        and all(isinstance(v, str) and v.strip().lower() == "lb_papertrading" for v in present),
        "paper_only",
    )
    return dict(claims)


@dataclass(frozen=True, repr=False)
class Grant:
    binding: str
    client_id: str
    access: str
    refresh: str
    expires: int

    def encode(self) -> bytes:
        return json.dumps(asdict(self), sort_keys=True).encode()


def load(store: Store, binding: str) -> Grant | None:
    raw = store.load()
    if raw is None:
        return None
    record = json.loads(raw)
    if record.get("blocked"):
        raise Rejected("renewal_blocked")
    grant = Grant(**record)
    _require(grant.binding == binding, "candidates_changed")
    claims = inspect_grant(grant.access)
    _require(0 < grant.expires <= claims["exp"], "expiry_unknown")
    return grant


def exchange(
    client: httpx.Client, binding: str, cid: str, secret: str, previous: Grant | None
) -> Grant:
    form = {"client_id": cid}
    if previous is None:
        form.update(grant_type="authorization_code", code=secret, redirect_uri=CONNECT + "/done")
    else:
        form.update(grant_type="refresh_token", refresh_token=secret)
    now = int(time.time())
    r = client.post(
        HOST + "/oauth2/token",
        headers={"x-dc-region": _region(secret)},
        data=form,
        follow_redirects=False,
    )
    _require(r.status_code == 200, "authorization_rejected")
    reply = r.json()
    access = reply["access_token"]
    claims = inspect_grant(access)
    permissions = _permissions(claims, required=True)
    if {"scope", "scopes", "scp", "permissions", "granted_scopes"} & reply.keys():
        _require(_permissions(reply, required=True) == permissions, "scope_conflict")
    if previous:
        old = inspect_grant(previous.access)
        _require(permissions <= _permissions(old, required=True), "scope_expanded")
        _require(
            _region(access) == _region(previous.access)
            and _subject(old) == _subject(claims)
            and old.get("mid") == claims.get("mid"),
            "identity_changed",
        )
    refresh = reply.get("refresh_token")
    if refresh is None:
        refresh = previous.refresh if previous else ""
    _require(isinstance(refresh, str) and len(refresh) <= 16384, "refresh_format")
    expires = int(claims["exp"])
    if reply.get("expires_in") is not None:
        expires = min(expires, now + int(reply["expires_in"]))
    _require(expires > time.time() + RENEW_BEFORE, "expiry_too_close")
    return Grant(binding, cid, access, refresh, expires)


def bind(store: Store, client: httpx.Client, binding: str) -> Grant:
    _require(store.load() is None, "already_bound")
    cid, code = prompt()
    result = exchange(client, binding, cid, code, None)
    store.put(result.encode(), create=True)
    return result


def active(store: Store, client: httpx.Client, binding: str) -> tuple[Grant, bool]:
    old = load(store, binding)
    if old is None:
        raise Rejected("not_bound")
    if old.expires > time.time() + RENEW_BEFORE:
        return old, False
    _require(old.refresh, "no_refresh_grant")
    # Record the attempt before the external call. A lost response must never
    # cause a second exchange of a possibly rotated refresh credential.
    store.put(json.dumps({**asdict(old), "blocked": True}).encode(), create=False)
    new = exchange(client, binding, old.client_id, old.refresh, old)
    store.put(new.encode(), create=False)
    return new, True


class MarketFailure(Rejected):
    def __init__(self, reason: str, details: dict[str, object]):
        super().__init__(reason)
        self.details = details


@dataclass
class _HTTPStage:
    phase: str = "connect"

    def trace(self, event: str, info: dict[str, Any]) -> None:
        # httpcore supplies the request object, which may hold credentials.
        # Keep only the fixed operation name and distinguish proxy CONNECT.
        if not event.endswith(".started"):
            return
        name = event.split(".")[-2]
        if name == "start_tls":
            self.phase = "tls"
        elif name in {
            "send_request_headers",
            "send_request_body",
            "receive_response_headers",
            "receive_response_body",
        }:
            if getattr(info.get("request"), "method", None) == b"CONNECT":
                self.phase = "proxy_connect"
            elif name.startswith("send"):
                self.phase = "send"
            else:
                self.phase = "headers" if name.endswith("headers") else "body"


class Quotes:
    def __init__(self, client: httpx.Client, grant: Grant) -> None:
        self.client = client
        self.grant = grant
        self.region = _region(grant.access)
        self.count = 0

    def _request(self, path: str, body: dict[str, object] | None) -> dict[str, Any]:
        if body is None:
            _require(path == "/v1/socket/token", "route_forbidden")
        else:
            _require(
                path in {"/v1/quote/quotes", "/v1/quote/depth", "/v1/quote/candlesticks"},
                "route_forbidden",
            )
        _require(self.grant.expires > time.time(), "expired")
        headers = {
            "Authorization": "Bearer " + self.grant.access,
            "X-Api-Key": self.grant.client_id,
            "X-Timestamp": str(int(time.time())),
            "x-dc-region": self.region,
            "Accept-Language": "en",
            "Content-Type": "application/json; charset=utf-8",
        }
        self.count += 1
        stage = _HTTPStage()
        started = time.monotonic()
        status = None
        try:
            r = self.client.request(
                "GET" if body is None else "POST",
                HOST + path,
                headers=headers,
                json=body,
                extensions={"trace": stage.trace},
                follow_redirects=False,
            )
            status = r.status_code
            stage.phase = "response"
            _require(status == 200, "market_http_failure")
            obj = r.json()
            _require(
                isinstance(obj, dict)
                and obj.get("code") == 0
                and isinstance(obj.get("data"), dict),
                "market_denied",
            )
            return dict(obj["data"])
        except (httpx.HTTPError, ValueError, Rejected) as exc:
            reason = str(exc) if isinstance(exc, Rejected) else type(exc).__name__
            raise MarketFailure(
                reason,
                {
                    "http_call": self.count,
                    "http_operation": path.rsplit("/", 1)[1],
                    "http_stage": stage.phase,
                    "http_status": status,
                    "http_elapsed_ms": round((time.monotonic() - started) * 1000),
                },
            ) from None

    def send(self, path: str, body: dict[str, object]) -> dict[str, Any]:
        return self._request(path, body)

    def ticket(self) -> str:
        data = self._request("/v1/socket/token", None)

        def count(key: str) -> int:
            value = data.get(key)
            _require(
                type(value) in (int, str) and re.fullmatch("[0-9]{1,10}", str(value)),
                "invalid_connection_count",
            )
            return int(str(value))

        _require(count("online") < count("limit"), "connection_limit")
        result = data.get("otp")
        _require(
            isinstance(result, str) and re.fullmatch(r"[!-~]{1,8192}", result), "invalid_ticket"
        )
        return str(result)
