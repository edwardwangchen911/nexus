"""Synthetic transport only. Never open a socket or use saved credentials."""

import gzip
import json
import struct
from collections import deque
from typing import Self

import pytest
from nexus.ops import longbridge_stream as stream
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response
from websockets.sync.client import ClientConnection

SYMBOLS = ("AAA.US", "BBB.US", "CCC.US")
AUTH = b"\x0a\x07session"


def _reply(cmd: int, idx: int, body: bytes = b"", status: int = 0) -> bytes:
    return struct.pack(">BBIB", 2, cmd, idx, status) + len(body).to_bytes(3) + body


def _push(
    symbol: str,
    seq: int | None,
    cmd: int = 102,
    ask: bytes = b"10.50",
    bid: bytes = b"10.40",
    *,
    compressed: bool = False,
) -> bytes:
    body = b"\x0a\x06" + symbol.encode()
    if seq is not None:
        body += b"\x10" + stream._uint(seq)
    if cmd == 102:
        for tag, price in ((26, ask), (34, bid)):
            if price:
                level = b"\x08\x01\x12" + bytes([len(price)]) + price + b"\x18\x64"
                body += bytes([tag, len(level)]) + level
    else:
        body += b"\x1a\x05" + (b"10.45" if cmd == 101 else b"\x0a\x03123")
    if compressed:
        body = gzip.compress(body)
    return bytes([35 if compressed else 3, cmd]) + len(body).to_bytes(3) + body


class _Socket:
    def __init__(self) -> None:
        self.incoming: deque[bytes | Exception] = deque()
        self.sent: list[bytes] = []
        self.calls = 0
        self.closed = False
        self.timeouts: list[float] = []

    def connect(self, url: str, **kwargs: object) -> Self:
        self.calls += 1
        assert url == "wss://openapi-quote.longbridge.com/v2?version=1&codec=1&platform=9"
        assert kwargs["additional_headers"] == {"Accept-Language": "en", "x-dc-region": "ap"}
        assert kwargs["create_connection"] is stream._FixedConnection
        assert "proxy" not in kwargs and "ssl" not in kwargs
        assert kwargs["ping_interval"] is None
        return self

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.closed = True

    def send(self, data: bytes) -> None:
        self.sent.append(data)

    def recv(self, timeout: float) -> bytes:
        self.timeouts.append(timeout)
        incoming = self.incoming.popleft()
        if isinstance(incoming, Exception):
            raise incoming
        return incoming


@pytest.fixture
def ws(monkeypatch: pytest.MonkeyPatch) -> _Socket:
    ws = _Socket()
    monkeypatch.setattr(stream, "connect", ws.connect)
    return ws


def test_one_connection_no_replay_or_disclosure(ws: _Socket) -> None:
    ws.incoming.extend([_reply(2, 1, AUTH), _push(SYMBOLS[0], 7, 101), _reply(6, 2)])
    for s in SYMBOLS:
        ws.incoming.extend(
            [_push(s, 2**50, compressed=True), _push(s, 2**50 + 1), _push(s, 1, 104)]
        )
    ws.incoming.extend([TimeoutError(), _push(SYMBOLS[0], 1), _reply(7, 3)])
    report = stream.capture(SYMBOLS, "fake-secret", "ap")
    assert ws.closed and ws.calls == 1 and len(ws.sent) == 3
    assert any(59 < t <= 60 for t in ws.timeouts)
    for idx, (frame, cmd) in enumerate(zip(ws.sent, (2, 6, 7), strict=True), 1):
        assert frame[:8] == struct.pack(">BBIH", 1, cmd, idx, 5000)
        assert int.from_bytes(frame[8:11]) == len(frame) - 11
    assert ws.sent[0][11:] == (
        b"\x0a\x0bfake-secret\x12\x15\x0a\x0faccept-language\x12\x02en"
        b"\x12\x1d\x0a\x15need_over_night_quote\x12\x04true"
    )
    for frame, flag in zip(ws.sent[1:], (1, 0), strict=True):
        assert frame[11:] == (
            b"\x0a\x06AAA.US\x0a\x06BBB.US\x0a\x06CCC.US\x12\x03\x01\x02\x04\x18" + bytes([flag])
        )
    assert report["pushes"] == {"quote": 1, "depth": 6, "trade": 3}
    assert report["coverage"] == {"quote": 1, "depth": 3, "trade": 3}
    assert report["incremental_depth_symbols"] == report["sequence_covered_symbols"] == 3
    assert report["sequence_monotonic"] is True and report["two_sided"] == 3
    assert report["unsubscribed"] is True
    assert report["depth_source_time_available"] is report["production_eligible"] is False
    assert not any(
        x in json.dumps(report) for x in (*SYMBOLS, "10.50", "session", "fake-secret", str(2**50))
    )


def test_only_post_ack_pre_unsubscribe_depth_is_matched(ws: _Socket) -> None:
    from nexus.ops.longbridge_compare import Window

    a, b, c = SYMBOLS
    ws.incoming.extend(
        [
            _reply(2, 1, AUTH),
            _push(a, None),
            _reply(6, 2),
            _push(a, 2),
            _push(b, 3),
            _push(b, 4, ask=b""),
            _push(c, None),
            _push(c, 9),
            _push(c, 9),
            TimeoutError(),
            _push(b, 5),
            _reply(7, 3),
        ]
    )
    w = Window()
    stream.capture(SYMBOLS, "fake", "ap", window=w)
    report = w.compare(None)
    assert b"need_over_night_quote" not in ws.sent[0]
    assert ws.sent[1].endswith(b"\x12\x01\x02\x18\x01")
    assert ws.sent[2].endswith(b"\x12\x01\x02\x18\x00")
    assert report["window_frames"] == 6
    assert report["window_updates"] == 2 and report["window_update_symbols"] == 2
    assert report["window_one_sided"] == 1
    assert report["state"] == "reference_missing"


def test_regressing_depth_never_lowers_the_high_water_mark(ws: _Socket) -> None:
    from nexus.ops.longbridge_compare import Window

    a = SYMBOLS[0]
    ws.incoming.extend(
        [
            _reply(2, 1, AUTH),
            _push(a, None),
            _reply(6, 2),
            _push(a, 100),
            _push(a, 80),
            _push(a, 90),
            TimeoutError(),
            _reply(7, 3),
        ]
    )
    w = Window()
    report = stream.capture(SYMBOLS, "fake", "ap", window=w)
    assert report["sequence_non_increasing"] == 2
    assert w.compare(None)["window_updates"] == 1


def test_missing_or_crossed_sides_and_repeated_sequence(ws: _Socket) -> None:
    a, b, c = SYMBOLS
    ws.incoming.extend(
        [
            _reply(2, 1, AUTH),
            _reply(6, 2),
            _push(a, 55),
            _push(a, 55, bid=b""),
            _push(b, None, bid=b"12"),
            _push(c, 3, ask=b"NaN"),
            TimeoutError(),
            _reply(7, 3),
        ]
    )
    report = stream.capture(SYMBOLS, "fake", "ap")
    assert report["sequence_monotonic"] is False and report["sequence_non_increasing"] == 1
    assert report["two_sided"] == 0 and report["incremental_depth_symbols"] == 1
    assert report["sequence_covered_symbols"] == 1


def test_quiet_window_is_inconclusive(ws: _Socket) -> None:
    ws.incoming.extend([_reply(2, 1, AUTH), _reply(6, 2), TimeoutError(), _reply(7, 3)])
    report = stream.capture(SYMBOLS, "fake", "ap")
    assert report["sequence_monotonic"] is None and report["two_sided"] == 0
    assert report["pushes"] == {"quote": 0, "depth": 0, "trade": 0}


@pytest.mark.parametrize(
    ("responses", "commands"),
    [
        ([_reply(2, 1, status=1)], [2]),
        ([_reply(2, 2, AUTH)], [2]),
        ([_reply(2, 1, b"\x08\x01")], [2]),
        ([_reply(2, 1, AUTH), _reply(6, 2, status=4)], [2, 6]),
        ([_reply(2, 1, AUTH), TimeoutError("private")], [2, 6]),
        ([_reply(2, 1, AUTH), _reply(6, 2), _push("DDD.US", 4), _reply(7, 3)], [2, 6, 7]),
        ([_reply(2, 1, AUTH), _reply(6, 2), TimeoutError(), _reply(7, 3, status=2)], [2, 6, 7]),
    ],
)
def test_fail_closed(ws: _Socket, responses: list[bytes | Exception], commands: list[int]) -> None:
    ws.incoming.extend(responses)
    with pytest.raises(ValueError, match="^STREAM_FAILED$"):
        stream.capture(SYMBOLS, "fake", "ap")
    assert ws.calls == 1 and ws.closed and [f[1] for f in ws.sent] == commands


@pytest.mark.parametrize(
    ("events", "stage", "reason", "code"),
    [
        ([TimeoutError("provider-private")], "auth_ack", "timeout", None),
        ([_reply(2, 1, AUTH), _reply(6, 2, status=9)], "subscribe_ack", "WS_REJECTED", 9),
        (
            [_reply(2, 1, AUTH), _reply(6, 2), TimeoutError(), TimeoutError()],
            "unsubscribe_ack",
            "timeout",
            None,
        ),
        (
            [_reply(2, 1, AUTH), _reply(6, 2), _push("DDD.US", 5), _reply(7, 3)],
            "sample",
            "BAD_SYMBOL",
            None,
        ),
        (
            [_reply(2, 1, AUTH), _reply(6, 2), ValueError("provider-private"), _reply(7, 3)],
            "sample",
            "other",
            None,
        ),
    ],
)
def test_stream_error_is_localized(
    ws: _Socket, events: list[bytes | Exception], stage: str, reason: str, code: int | None
) -> None:
    ws.incoming.extend(events)
    with pytest.raises(stream.StreamFailure) as exc:
        stream.capture(SYMBOLS, "fake-secret", "ap")
    details = exc.value.details
    assert details["ws_stage"] == stage and details["ws_reason"] == reason
    assert details.get("ws_code") == code and details["production_eligible"] is False
    assert "provider-private" not in json.dumps(details) and "fake-secret" not in json.dumps(
        details
    )
    assert ws.calls == 1 and ws.closed


def test_server_close_and_cleanup_failure_leave_original_reason(ws: _Socket) -> None:
    control = b"\x08\x04" + stream._blob(2, b"provider-private")
    close = b"\x03\x00" + len(control).to_bytes(3) + control
    ws.incoming.extend(
        [
            _reply(2, 1, AUTH),
            _reply(6, 2),
            _push(SYMBOLS[0], 1),
            close,
            TimeoutError("provider-private"),
        ]
    )
    with pytest.raises(stream.StreamFailure) as exc:
        stream.capture(SYMBOLS, "fake-secret", "ap")
    info = exc.value.details
    assert info["ws_stage"] == "sample" and info["ws_reason"] == "SERVER_CLOSE"
    assert info["ws_code"] == 4 and info["ws_cleanup_failed"] is True
    assert info["unsubscribed"] is False and info["ws_cleanup_reason"] == "timeout"
    assert info["pushes"] == {"depth": 1, "quote": 0, "trade": 0}
    assert "provider-private" not in json.dumps(info)


def test_untrusted_inputs_and_redirects(ws: _Socket, monkeypatch: pytest.MonkeyPatch) -> None:
    for scope, region in [(SYMBOLS[:2], "ap"), (SYMBOLS, "other"), ((SYMBOLS[0],) * 3, "us")]:
        with pytest.raises(ValueError, match="^INVALID_INPUT$"):
            stream.capture(scope, "fake", region)
    assert not ws.calls

    def redirect(*args: object) -> None:
        raise InvalidStatus(Response(302, "Found", Headers({"Location": "wss://invalid.example"})))

    monkeypatch.setattr(ClientConnection, "handshake", redirect)
    with pytest.raises(ValueError, match="^UPGRADE_REJECTED$"):
        object.__new__(stream._FixedConnection).handshake()


def test_frame_limits_and_opaque_integer() -> None:
    packed = gzip.compress(b"X" * (stream._MAX + 1))
    packet = b"\x23\x66" + len(packed).to_bytes(3) + packed
    for raw in (packet, b"\x03\x66\x00\x00\x01", b"not a packet", packet[:-1]):
        with pytest.raises(ValueError):
            stream._packet(raw)
    with pytest.raises(ValueError):
        stream._fields(b"\x10" + b"\xff" * 10)
    assert stream._varint(b"\xff" * 8 + b"\x7f", 0) == (2**63 - 1, 9)


def test_initial_unnumbered_is_not_a_gap_in_incremental_sequence(ws: _Socket) -> None:
    ws.incoming.extend([_reply(2, 1, AUTH), _reply(6, 2)])
    for s in SYMBOLS:
        ws.incoming.extend([_push(s, None), _push(s, 10**18), _push(s, 10**18 + 1)])
    ws.incoming.extend([TimeoutError(), _reply(7, 3)])
    result = stream.capture(SYMBOLS, "fake", "ap")
    assert result["initial_unnumbered"] == result["sequence_covered_symbols"] == 3
    assert result["sequence_monotonic"] is True
    assert result["depth_source_time_available"] is False
