"""One short-lived loopback connection. Run only with the isolated SDK interpreter."""

from __future__ import annotations

import base64
import hashlib
import json
import math
import re
import select
import socket
import struct
import sys
import time
from importlib import import_module, metadata
from typing import Any
from uuid import uuid4

VERSION = "10.12.7208"
# Official protobuf frames. Load only generated message types, never SDK logging,
# automatic reconnection, trade APIs or callback servers.
FRAMING = struct.Struct("<2sIBBII20s8s")
TYPES = {
    1001: "InitConnect",
    1002: "GetGlobalState",
    1004: "KeepAlive",
    1005: "GetUserInfo",
    3001: "Qot_Sub",
    3003: "Qot_GetSubInfo",
    3006: "Qot_GetKL",
    3007: "Qot_UpdateKL",
    3012: "Qot_GetOrderBook",
    3013: "Qot_UpdateOrderBook",
}
BOOK, MINUTE = 2, 11
MAX_BYTES = 8 * 1024 * 1024


class Failed(Exception):
    """Safe reason only. OpenD message strings may contain private information."""


def load_schema() -> None:
    package = metadata.distribution("futu-api")
    if package.version != VERSION:
        raise Failed("sdk_version")
    sys.path.insert(0, str(package.locate_file("futu/common/pb")))
    for name in TYPES.values():
        import_module(name + "_pb2")


def schema(protocol: int) -> Any:
    return import_module(TYPES[protocol] + "_pb2")


def digest(data: bytes) -> bytes:
    # Wire checksum required by OpenD. Receipt integrity uses a separate SHA-256.
    return hashlib.sha1(data, usedforsecurity=False).digest()


def parse(protocol: int, data: bytes) -> Any:
    response = schema(protocol).Response.FromString(data)
    if not response.IsInitialized() or response.retType:
        raise Failed(f"rejected_{protocol}")
    if protocol != 3001 and not response.HasField("s2c"):
        raise Failed(f"empty_{protocol}")
    return response.s2c


def security(symbol: str) -> dict[str, Any]:
    return {"market": 11, "code": symbol}


class Connection:
    def __init__(self, sock: socket.socket, archive: dict[str, Any]) -> None:
        self.sock = sock
        self.archive = archive
        self.serial = 0
        self.size = 0
        self.deadline = time.monotonic() + 85

    def receive(self, size: int, deadline: float) -> bytes:
        parts = bytearray()
        while len(parts) < size:
            remaining = min(deadline, self.deadline) - time.monotonic()
            if remaining <= 0:
                raise Failed("timeout")
            self.sock.settimeout(remaining)
            chunk = self.sock.recv(size - len(parts))
            if not chunk:
                raise Failed("disconnected")
            parts.extend(chunk)
        return bytes(parts)

    def frame(self, deadline: float, expected: int | None = None, symbol: str = "") -> Any:
        magic, protocol, fmt, ver, serial, length, checksum, _ = FRAMING.unpack(
            self.receive(FRAMING.size, deadline)
        )
        if (magic, fmt, ver) != (b"FT", 0, 0) or not 0 < length <= 512 * 1024:
            raise Failed("frame")
        data = self.receive(length, deadline)
        if checksum != digest(data):
            raise Failed("checksum")
        # Minute lines are pulled explicitly with rehabType=None below.
        if protocol == 3007:
            parse(protocol, data)
            return None
        if protocol != 3013 and (protocol != expected or serial != self.serial):
            raise Failed("unexpected_response")
        result = parse(protocol, data)
        if protocol in (3012, 3013, 3006):
            code = result.security.code
            if (
                result.security.market != 11
                or code not in self.archive["symbols"]
                or (protocol != 3013 and code != symbol)
            ):
                raise Failed("identity")
            self.size += len(data)
            if self.size > MAX_BYTES or len(self.archive["frames"]) >= 4096:
                raise Failed("sample_limit")
            self.archive["frames"].append(
                [protocol, time.time(), base64.b64encode(data).decode("ascii")]
            )
        return None if protocol == 3013 else result

    def request(self, protocol: int, **fields: Any) -> Any:
        module = schema(protocol)
        body = module.Request(c2s=module.C2S(**fields)).SerializeToString()
        self.serial += 1
        header = FRAMING.pack(b"FT", protocol, 0, 0, self.serial, len(body), digest(body), bytes(8))
        self.sock.settimeout(5)
        self.sock.sendall(header + body)
        deadline = time.monotonic() + 6
        while True:
            result = self.frame(deadline, protocol, fields.get("security", {}).get("code", ""))
            if result is not None:
                return result

    def observe(self, seconds: float, interval: float) -> None:
        finish = time.monotonic() + seconds
        if finish > self.deadline:
            raise Failed("timeout")
        beat = time.monotonic() + interval
        while time.monotonic() < finish:
            if time.monotonic() >= beat:
                self.request(1004, time=int(time.time()))
                beat = time.monotonic() + interval
            wait = max(0.0, min(finish, beat) - time.monotonic())
            if select.select([self.sock], [], [], wait)[0]:
                self.frame(time.monotonic() + 5)

    def collect(self) -> None:
        init = self.request(
            1001,
            clientVer=300,
            clientID="nexus-" + uuid4().hex,
            recvNotify=False,
            packetEncAlgo=-1,
            pushProtoFmt=0,
            programmingLanguage="Python",
        )
        interval = min(8.0, init.keepAliveInterval * 0.8)
        if interval < 1:
            raise Failed("heartbeat")

        def check() -> None:
            state = self.request(1002, userID=init.loginUserID)
            if not state.qotLogined:
                raise Failed("quote_login")
            right = self.request(1005, flag=4).usQotRight
            self.archive["checks"].append(
                [state.serverVer, state.serverBuildNo, state.marketUS, right]
            )
            if right not in (2, 3, 6):
                raise Failed("us_right")

        check()
        symbols = self.archive["symbols"]
        subscription = dict(
            securityList=[security(s) for s in symbols],
            subTypeList=[BOOK, MINUTE],
            isFirstPush=False,
            session=1,
            regPushRehabTypeList=[0],
            extendedTime=False,
        )
        self.archive["cleanup"] = "unconfirmed"
        self.request(3001, isSubOrUnSub=True, isRegOrUnRegPush=True, **subscription)
        start = time.monotonic()
        try:
            self.observe(2, interval)
            for symbol in symbols:
                self.request(3012, security=security(symbol), num=1)
                self.request(3006, security=security(symbol), reqNum=12, rehabType=0, klType=1)
        except Failed as exc:
            # A matching denial leaves the connection usable. Do not replay any
            # pulls. Keep just this link alive until its own subscription can end.
            if str(exc) in {"rejected_3012", "rejected_3006", "empty_3012", "empty_3006"}:
                self.observe(max(0, 62 - (time.monotonic() - start)), interval)
            raise
        else:
            self.observe(max(0, 62 - (time.monotonic() - start)), interval)
            check()
        finally:
            # One minute minimum. Never unsubscribe another connection's symbols.
            if time.monotonic() - start >= 60:
                self.request(3001, isSubOrUnSub=False, isRegOrUnRegPush=False, **subscription)
                info = self.request(3003, isReqAllConn=False)
                if any(
                    c.isOwnConnData and (c.usedQuota or c.subInfoList) for c in info.connSubInfoList
                ):
                    raise Failed("subscription_remaining")
                self.archive["cleanup"] = "released"


def analyze(archive: dict[str, Any]) -> dict[str, Any]:
    """Decode archived market payloads without any socket or credentials."""
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    if archive["sdk"] != VERSION:
        raise Failed("sdk_version")
    zone = ZoneInfo("America/New_York")
    symbols = set(archive["symbols"])
    books: set[str] = set()
    minutes: set[str] = set()
    windows: list[list[str]] = []
    updates: dict[str, list[float]] = {s: [] for s in symbols}
    previous: dict[str, tuple[float, float]] = {}
    times = dict(missing=0, zero=0, repeated=0, stale=0, recent=0)
    seen: set[tuple[str, int]] = set()
    invalid_books = 0
    last = 0.0
    for protocol, at, raw in archive["frames"]:
        if protocol not in (3012, 3013, 3006) or not math.isfinite(at) or at < last:
            raise Failed("frame")
        last = at
        result = parse(protocol, base64.b64decode(raw, validate=True))
        symbol = result.security.code
        if symbol not in symbols or result.security.market != 11:
            raise Failed("identity")
        if protocol != 3013 and (symbol, protocol) in seen:
            raise Failed("duplicate")
        seen.add((symbol, protocol))
        if protocol == 3006:
            now = datetime.fromtimestamp(at, zone)
            closed: list[datetime] = []
            for bar in result.klList:
                end = datetime.strptime(bar.time, "%Y-%m-%d %H:%M:%S").replace(tzinfo=zone)
                if closed and end <= closed[-1]:
                    raise Failed("minute_order")
                if end > now:
                    continue
                opening, high, low, close = (
                    bar.openPrice,
                    bar.highPrice,
                    bar.lowPrice,
                    bar.closePrice,
                )
                if (
                    bar.isBlank
                    or not 570 < end.hour * 60 + end.minute <= 960
                    or end.second
                    or end.weekday() >= 5
                    or bar.volume <= 0
                    or not all(math.isfinite(v) and v > 0 for v in (opening, high, low, close))
                    or not low <= min(opening, close) <= max(opening, close) <= high
                    or (bar.HasField("timestamp") and bar.timestamp != end.timestamp())
                ):
                    raise Failed("minute_invalid")
                closed.append(end)
            if len(closed) >= 5 and all(
                b - a == timedelta(minutes=1)
                for a, b in zip(closed[-5:], closed[-4:], strict=False)
            ):
                minutes.add(symbol)
                windows.append([t.isoformat() for t in closed[-5:]])
            continue
        bids, asks = result.orderBookBidList, result.orderBookAskList
        if (
            result.orderBookType != 0
            or not bids
            or not asks
            or not 0 < bids[0].price <= asks[0].price < math.inf
            or min(bids[0].volume, asks[0].volume) <= 0
        ):
            invalid_books += 1
            continue
        if protocol == 3012:
            books.add(symbol)
        else:
            updates[symbol].append(at)
        # Server receipt times are neither execution times nor exchange events.
        pair = result.svrRecvTimeBidTimestamp, result.svrRecvTimeAskTimestamp
        for i, field in enumerate(("svrRecvTimeBidTimestamp", "svrRecvTimeAskTimestamp")):
            if not result.HasField(field):
                times["missing"] += 1
            elif not pair[i]:
                times["zero"] += 1
            elif symbol in previous and previous[symbol][i] == pair[i]:
                times["repeated"] += 1
            elif not 0 <= at - pair[i] <= 60:
                times["stale"] += 1
            else:
                times["recent"] += 1
        previous[symbol] = pair
    checks = archive["checks"]
    rights = len(checks) == 2 and checks[0] == checks[1] and checks[0][-1] in (2, 3, 6)
    aligned = len(windows) == 3 and all(w == windows[0] for w in windows)
    complete = (
        rights
        and aligned
        and books == symbols
        and not invalid_books
        and archive["cleanup"] == "released"
        and archive["status"] == "collected"
    )
    return {
        "sample_complete": complete,
        "source": "futu_opend",
        "sdk": VERSION,
        "status": archive["status"],
        "rights_verified": rights,
        "regular_session": len(checks) == 2 and all(c[2] in (3, 5) for c in checks),
        "two_sided": len(books),
        "invalid_books": invalid_books,
        "five_closed_minutes": len(minutes),
        "same_window": aligned,
        "window_end": windows[0][-1] if windows else None,
        "server_times": times,
        "pushes": sorted(len(v) for v in updates.values()),
        "max_gap_s": max(
            (b - a for v in updates.values() for a, b in zip(v, v[1:], strict=False)), default=None
        ),
        "cleanup": archive["cleanup"],
        "exchange_time_verified": False,
        "production_eligible": False,
    }


def main() -> int:
    try:
        data = json.load(sys.stdin)
        symbols = data["symbols"]
        if (
            len(symbols) != 3
            or len(set(symbols)) != 3
            or any(not re.fullmatch("[A-Z]{1,5}", s) for s in symbols)
        ):
            raise Failed("scope")
        load_schema()
        if sys.argv[1:] == ["read"]:
            print(json.dumps(analyze(data), allow_nan=False))
            return 0
        if len(sys.argv) != 3 or sys.argv[1] != "probe":
            raise Failed("mode")
        archive: dict[str, Any] = {
            "sdk": VERSION,
            "symbols": symbols,
            "frames": [],
            "checks": [],
            "status": "incomplete",
            "cleanup": "not_requested",
        }
        try:
            with socket.socket(fileno=int(sys.argv[2])) as sock:
                if sock.getpeername() != ("127.0.0.1", 11111):
                    raise Failed("peer")
                Connection(sock, archive).collect()
            archive["status"] = "collected"
        except Failed as exc:
            archive["status"] = str(exc)
        except (TimeoutError, OSError):
            archive["status"] = "transport_error"
        except Exception:
            archive["status"] = "protocol_error"
        print(json.dumps(archive, allow_nan=False))
        return 0
    except Exception:
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
