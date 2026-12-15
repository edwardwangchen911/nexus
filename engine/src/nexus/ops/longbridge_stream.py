"""A single 60-second Longbridge market-data subscription. No durable state."""

from __future__ import annotations

import logging
import re
import struct
import time
import zlib
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from websockets.datastructures import HeadersLike
from websockets.exceptions import InvalidStatus
from websockets.sync.client import ClientConnection, connect

if TYPE_CHECKING:
    from nexus.ops.longbridge_compare import Window

_URL = "wss://openapi-quote.longbridge.com/v2?version=1&codec=1&platform=9"
_MAX = 1 << 20
_CHANNELS = {101: "quote", 102: "depth", 104: "trade"}
type _Fields = dict[int, list[int | bytes]]


class _FixedConnection(ClientConnection):
    def handshake(
        self,
        additional_headers: HeadersLike | None = None,
        user_agent_header: str | None = None,
        timeout: float | None = None,
    ) -> None:
        try:
            super().handshake(additional_headers, user_agent_header, timeout)
        except InvalidStatus:
            # connect follows redirects on InvalidStatus, including across origins.
            raise ValueError("UPGRADE_REJECTED") from None


def _uint(value: int) -> bytes:
    out = bytearray()
    while value >= 128:
        out.append(128 | (value & 127))
        value >>= 7
    return bytes(out) + bytes([value])


def _blob(number: int, value: bytes) -> bytes:
    return _uint(number * 8 + 2) + _uint(len(value)) + value


def _varint(raw: bytes, off: int) -> tuple[int, int]:
    value = 0
    for shift in range(0, 64, 7):
        if off == len(raw) or (shift == 63 and raw[off] > 1):
            break
        byte = raw[off]
        off += 1
        value |= (byte & 127) << shift
        if byte < 128:
            return value, off
    raise ValueError("BAD_VARINT")


def _fields(raw: bytes) -> _Fields:
    fields: _Fields = {}
    pos = 0
    while pos < len(raw):
        key, pos = _varint(raw, pos)
        tag, wire = divmod(key, 8)
        if not 0 < tag < 2**29 or wire not in (0, 1, 2, 5):
            raise ValueError("BAD_PROTO")
        item: int | bytes
        if wire == 0:
            item, pos = _varint(raw, pos)
        else:
            size = 8 if wire == 1 else 4
            if wire == 2:
                size, pos = _varint(raw, pos)
            if size > len(raw) - pos:
                raise ValueError("BAD_LENGTH")
            if wire != 2:
                pos += size
                continue
            item = raw[pos : pos + size]
            pos += size
        fields.setdefault(tag, []).append(item)
    return fields


def _one(fields: _Fields, number: int) -> int | bytes | None:
    values = fields.get(number, [])
    if len(values) > 1:
        raise ValueError("DUPLICATE_FIELD")
    return values[0] if values else None


def _top(values: list[int | bytes]) -> Decimal | None:
    result = None
    for value in values:
        if not isinstance(value, bytes):
            raise ValueError("BAD_BOOK")
        level = _fields(value)
        if _one(level, 1) != 1:
            continue
        price, size = _one(level, 2), _one(level, 3)
        if result is not None or not isinstance(price, bytes) or not isinstance(size, int):
            return None
        if not re.fullmatch(rb"[0-9]{1,20}(?:\.[0-9]{1,20})?", price) or not 0 < size < 2**63:
            return None
        result = Decimal(price.decode("ascii"))
    return result if result and result > 0 else None


@dataclass
class _Stats:
    symbols: tuple[bytes, ...]
    counts: dict[str, int] = field(default_factory=lambda: dict.fromkeys(_CHANNELS.values(), 0))
    seen: dict[str, set[bytes]] = field(
        default_factory=lambda: {k: set() for k in _CHANNELS.values()}
    )
    previous: dict[bytes, int] = field(default_factory=dict)
    updates: set[bytes] = field(default_factory=set)
    compared: set[bytes] = field(default_factory=set)
    unknown: set[bytes] = field(default_factory=set)
    valid: set[bytes] = field(default_factory=set)
    initial_unnumbered: int = 0
    non_increasing: int = 0

    def push(
        self, cmd: int, body: bytes, window: Window | None = None, at: datetime | None = None
    ) -> None:
        channel = _CHANNELS[cmd]
        data = _fields(body)
        symbol = _one(data, 1)
        if not isinstance(symbol, bytes) or symbol not in self.symbols:
            raise ValueError("BAD_SYMBOL")
        self.counts[channel] += 1
        if cmd == 102:
            initial = symbol not in self.seen[channel]
            previous = self.previous.get(symbol)
            if symbol in self.seen[channel]:
                self.updates.add(symbol)
            # Sequence is an opaque protobuf int64, never a source clock.
            seq = _one(data, 2)
            if isinstance(seq, int):
                if seq >= 2**63:
                    seq -= 2**64
                if previous is not None:
                    self.compared.add(symbol)
                    self.non_increasing += int(seq <= previous)
                if previous is None or seq > previous:
                    self.previous[symbol] = seq
            elif symbol not in self.seen[channel] and seq is None:
                self.initial_unnumbered += 1
            else:
                self.unknown.add(symbol)
            # Do not manufacture a pair by combining independent updates.
            ask, bid = _top(data.get(3, [])), _top(data.get(4, []))
            self.valid.discard(symbol)
            if bid is not None and ask is not None and bid <= ask:
                self.valid.add(symbol)
            if window is not None and at is not None:
                ordered = isinstance(seq, int) and (previous is None or seq > previous)
                window.add(symbol, at, bid, ask, initial=initial, ordered=ordered)
        self.seen[channel].add(symbol)

    def report(self) -> dict[str, object]:
        covered = len(self.compared - self.unknown)
        return {
            "pushes": self.counts,
            "coverage": {k: len(v) for k, v in self.seen.items()},
            "incremental_depth_symbols": len(self.updates),
            "sequence_covered_symbols": covered,
            "initial_unnumbered": self.initial_unnumbered,
            "sequence_monotonic": False if self.non_increasing else True if covered == 3 else None,
            "sequence_non_increasing": self.non_increasing,
            "two_sided": len(self.valid),
            "depth_source_time_available": False,
            "production_eligible": False,
            "unsubscribed": True,
        }


def _packet(raw: str | bytes) -> tuple[int, int, int, bytes]:
    if not isinstance(raw, bytes) or not 5 <= len(raw) <= _MAX or raw[0] & 0xC0:
        raise ValueError("BAD_FRAME")
    kind, cmd = raw[0] & 15, raw[1]
    header = 10 if kind == 2 else 5
    if kind not in (2, 3) or len(raw) < header:
        raise ValueError("BAD_HEADER")
    end = header + int.from_bytes(raw[header - 3 : header])
    if len(raw) != end + (24 if raw[0] & 16 else 0):
        raise ValueError("BAD_FRAME_LENGTH")
    body = raw[header:end]
    if raw[0] & 32:
        decoder = zlib.decompressobj(31)
        body = decoder.decompress(body, _MAX + 1)
        if len(body) > _MAX or not decoder.eof or decoder.unused_data:
            raise ValueError("BAD_GZIP")
    if kind == 2 and raw[6]:
        raise ValueError("WS_REJECTED")
    return kind, cmd, int.from_bytes(raw[2:6]) if kind == 2 else 0, body


def _receive(
    ws: ClientConnection,
    stats: _Stats,
    cmd: int,
    idx: int,
    seconds: int,
    window: Window | None = None,
) -> None:
    end = time.monotonic() + seconds
    while (left := end - time.monotonic()) > 0:
        try:
            raw = ws.recv(timeout=left)
        except TimeoutError:
            if cmd:
                raise
            return
        at = datetime.now(UTC) if window is not None else None
        kind, code, request_id, body = _packet(raw)
        if kind == 2:
            if code != cmd or request_id != idx or not cmd:
                raise ValueError("WRONG_RESPONSE")
            if cmd == 2:
                session = _one(_fields(body), 1)
                if not isinstance(session, bytes) or not session:
                    raise ValueError("AUTH_FAILED")
            return
        if cmd == 2 or code not in _CHANNELS:
            raise ValueError("WRONG_PUSH")
        if cmd != 7:
            stats.push(code, body, window, at)
    if cmd:
        raise ValueError("TIMEOUT")


def _send(ws: ClientConnection, cmd: int, idx: int, body: bytes) -> None:
    ws.send(struct.pack(">BBIH", 1, cmd, idx, 5000) + len(body).to_bytes(3) + body)


def capture(
    symbols: tuple[str, ...], otp: str, region: str, *, window: Window | None = None
) -> dict[str, object]:
    """Return aggregate diagnostics only. Never retry, reconnect or replay."""
    if (
        region not in ("ap", "us")
        or len(symbols) != 3
        or len(set(symbols)) != 3
        or any(not re.fullmatch(r"[A-Z]{1,5}\.US", s) for s in symbols)
        or not re.fullmatch(r"[!-~]{1,8192}", otp)
    ):
        raise ValueError("INVALID_INPUT")
    stats = _Stats(tuple(s.encode("ascii") for s in symbols))
    auth = _blob(1, otp.encode("ascii"))
    for key, value in [
        (b"accept-language", b"en"),
        (b"need_over_night_quote", b"true"),
    ]:
        auth += _blob(2, _blob(1, key) + _blob(2, value))
    subscriptions = b"".join(_blob(1, s) for s in stats.symbols) + _blob(2, bytes((1, 2, 4)))
    # Default TLS verification and system proxy, no keepalive thread or reconnect iterator.
    try:
        with connect(
            _URL,
            create_connection=_FixedConnection,
            legacy=True,
            additional_headers={"Accept-Language": "en", "x-dc-region": region},
            ping_interval=None,
            compression=None,
            open_timeout=5,
            close_timeout=2,
            max_size=_MAX,
            max_queue=16,
            logger=logging.Logger("private", logging.CRITICAL + 1),
        ) as ws:
            _send(ws, 2, 1, auth)
            _receive(ws, stats, 2, 1, 5)
            _send(ws, 6, 2, subscriptions + b"\x18\x01")
            _receive(ws, stats, 6, 2, 5)
            try:
                if window is not None:
                    window.start()
                _receive(ws, stats, 0, 0, 60, window)
                if window is not None:
                    window.finish()
            finally:
                _send(ws, 7, 3, subscriptions + b"\x18\x00")
                _receive(ws, stats, 7, 3, 5)
        return stats.report()
    except Exception:
        raise ValueError("STREAM_FAILED") from None
