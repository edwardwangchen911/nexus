"""Synthetic market evidence. No SDK, service, account or external requests required."""

import base64
import json
import socket
import subprocess
import sys
from contextlib import nullcontext
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest
from nexus.ops import _futu_opend as wire
from nexus.ops import futu_quote_probe as probe

SYMBOLS = ["AAA", "BBB", "CCC"]
BINDINGS = {s: UUID(int=i) for i, s in enumerate(SYMBOLS, start=1)}
NOW = datetime(2026, 1, 5, 15, 36, tzinfo=UTC).timestamp()


def test_scope_no_duplicates_or_replacements() -> None:
    ids = list(BINDINGS.values())
    assert probe.checked_scope(BINDINGS, ids) == SYMBOLS
    for item in (ids[:2], ids[:2] + ids[:1], ids[:2] + [UUID(int=5)]):
        with pytest.raises(ValueError):
            probe.checked_scope(BINDINGS, item)


def test_no_gateway_does_not_reserve_or_call(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    async def scope(root: Path) -> dict[str, UUID]:
        return BINDINGS

    monkeypatch.setattr(probe, "scope", scope)
    monkeypatch.setattr(probe, "listener", lambda: False)
    monkeypatch.setattr(probe, "invoke", lambda *_: pytest.fail("unexpected SDK"))
    monkeypatch.setattr(probe.logging, "disable", lambda *_: None)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "probe",
            "probe",
            "--repo-root",
            str(tmp_path),
            "--sdk-python",
            "unused",
            "--run",
            "example",
        ],
    )
    assert probe.main() == 2
    assert json.loads(capsys.readouterr().out)["submitted"] is False
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "binding", ["0.0.0.0:11111", "*:11111", "127.0.0.1:11111\np456\nn127.0.0.1:11111"]
)
def test_listener_must_be_exclusive_loopback(monkeypatch: pytest.MonkeyPatch, binding: str) -> None:
    monkeypatch.setattr(
        probe.subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(returncode=0, stdout=f"p123\nn{binding}\n"),
    )
    assert not probe.listener()


def test_private_archive_offline_and_no_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = []

    def invoke(python: Path, mode: str, request: dict[str, Any]) -> dict[str, Any]:
        calls.append(mode)
        if mode == "probe":
            assert request == {"symbols": SYMBOLS}
        return request

    monkeypatch.setattr(probe, "invoke", invoke)
    folder = tmp_path / "case"
    probe.record(folder, tmp_path, BINDINGS)
    assert probe.read(folder, tmp_path) == {"symbols": SYMBOLS}
    with pytest.raises(FileExistsError):
        probe.record(folder, tmp_path, BINDINGS)
    with (folder / "market.json").open("ab") as f:
        f.write(b" ")
    with pytest.raises(ValueError, match="checksum"):
        probe.read(folder, tmp_path)
    assert calls == ["probe", "read"]


def test_timeout_cannot_resume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def timeout(*args: Any) -> None:
        raise subprocess.TimeoutExpired("probe", 10)

    monkeypatch.setattr(probe, "invoke", timeout)
    folder = tmp_path / "started"
    with pytest.raises(subprocess.TimeoutExpired):
        probe.record(folder, tmp_path, BINDINGS)
    with pytest.raises(FileExistsError):
        probe.record(folder, tmp_path, BINDINGS)
    assert [p.name for p in folder.iterdir()] == ["scope.json"]


def test_bad_frame_fails_without_reconnecting() -> None:
    a, b = socket.socketpair()
    with a, b:
        conn = wire.Connection(a, {})
        b.sendall(wire.FRAMING.pack(b"FT", 3012, 0, 0, 0, 1, bytes(20), bytes(8)) + b"x")
        with pytest.raises(wire.Failed, match="checksum"):
            conn.frame(conn.deadline, 3012)


def test_sample_is_never_formal(monkeypatch: pytest.MonkeyPatch) -> None:
    stamps = [31, 32, 33, 34, 35]

    def parse(protocol: int, body: bytes) -> SimpleNamespace:
        return SimpleNamespace(
            security=SimpleNamespace(code=body.decode(), market=11),
            orderBookType=0,
            orderBookBidList=[SimpleNamespace(price=10, volume=10)],
            orderBookAskList=[SimpleNamespace(price=11, volume=10)],
            HasField=lambda _: True,
            svrRecvTimeBidTimestamp=NOW - 10,
            svrRecvTimeAskTimestamp=NOW - 75,
            klList=[
                SimpleNamespace(
                    time=f"2026-01-05 10:{m}:00",
                    isBlank=False,
                    openPrice=2,
                    lowPrice=1,
                    highPrice=3,
                    closePrice=3,
                    volume=5,
                    HasField=lambda _: False,
                )
                for m in stamps
            ],
        )

    monkeypatch.setattr(wire, "parse", parse)
    frames = [(p, NOW, base64.b64encode(s.encode())) for s in SYMBOLS for p in (3012, 3006)]
    archive = dict(
        sdk=wire.VERSION,
        symbols=SYMBOLS,
        status="collected",
        frames=frames,
        checks=[[1000, 1, 3, 6]] * 2,
        cleanup="released",
    )
    report = wire.analyze(archive)
    assert report["two_sided"] == report["five_closed_minutes"] == 3
    assert report["sample_complete"] and report["server_times"]["stale"] == 3
    assert not report["production_eligible"] and not report["exchange_time_verified"]
    assert not wire.analyze(dict(archive, frames=frames[:-1]))["sample_complete"]
    assert not wire.analyze(dict(archive, checks=[[1000, 1, 3, 5]] * 2))["sample_complete"]
    assert not wire.analyze(dict(archive, cleanup="unconfirmed"))["sample_complete"]
    assert not wire.analyze(dict(archive, frames=frames[1:]))["sample_complete"]
    with pytest.raises(wire.Failed, match="duplicate"):
        wire.analyze(dict(archive, frames=frames + frames[:1]))
    with pytest.raises(wire.Failed, match="identity"):
        wire.analyze(dict(archive, frames=[(3012, NOW, base64.b64encode(b"DDD"))]))
    stamps[0] = 30
    assert wire.analyze(archive)["five_closed_minutes"] == 0
    stamps[0] = 32
    with pytest.raises(wire.Failed, match="minute_order"):
        wire.analyze(archive)


def test_refused_right_does_not_subscribe(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def request(protocol: int, **fields: Any) -> SimpleNamespace:
        calls.append(protocol)
        if protocol == 1005:
            assert fields == {"flag": 4}
        return SimpleNamespace(
            keepAliveInterval=10,
            loginUserID=0,
            qotLogined=True,
            serverVer=1,
            serverBuildNo=1,
            marketUS=3,
            usQotRight=5,
        )

    with socket.socket() as sock:
        conn = wire.Connection(sock, {"checks": []})
        monkeypatch.setattr(conn, "request", request)
        with pytest.raises(wire.Failed, match="us_right"):
            conn.collect()
    assert calls == [1001, 1002, 1005]


@pytest.mark.parametrize("fd", ["f12\n", ""])
def test_macos_listener_and_signed_process(monkeypatch: pytest.MonkeyPatch, fd: str) -> None:
    def run(args: list[str], **kwargs: Any) -> SimpleNamespace:
        if args[0] == "/usr/sbin/lsof":
            return SimpleNamespace(returncode=0, stdout=f"p123\n{fd}n127.0.0.1:11111\n")
        assert args[0] == "/usr/bin/codesign" and "-R=" + probe.REQUIREMENT in args
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(probe.subprocess, "run", run)
    monkeypatch.setattr(
        probe.subprocess,
        "check_output",
        lambda *a, **kw: str(probe.APP / "Contents/MacOS/Futu_OpenD"),
    )
    assert probe.listener()
    monkeypatch.setattr(probe.subprocess, "check_output", lambda *a, **kw: "other")
    assert not probe.listener()


def test_sdk_runs_isolated_with_no_account_or_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def run(args: list[str], **kw: Any) -> SimpleNamespace:
        assert args[1] == "-IB" and args[-2:] == ["probe", "12"] and kw["pass_fds"] == (12,)
        assert set(kw["env"]) == {"PATH", "TMPDIR", "HOME"}
        assert json.loads(kw["input"]) == {"symbols": SYMBOLS}
        assert kw["timeout"] <= 100 and kw["capture_output"]
        return SimpleNamespace(stdout=b"{}")

    monkeypatch.setattr(probe.subprocess, "run", run)
    sock = SimpleNamespace(fileno=lambda: 12, getsockname=lambda: ("127.0.0.1", 56789))
    monkeypatch.setattr(probe.socket, "create_connection", lambda *a, **kw: nullcontext(sock))
    monkeypatch.setattr(probe, "listener", lambda port: port == 56789)
    assert probe.invoke(tmp_path / "isolated", "probe", {"symbols": SYMBOLS}) == {}
    monkeypatch.setattr(probe, "listener", lambda port: False)
    with pytest.raises(ValueError, match="peer"):
        probe.invoke(tmp_path / "isolated", "probe", {"symbols": SYMBOLS})


def test_early_denial_releases_without_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []
    elapsed = 0.0

    def request(protocol: int, **fields: Any) -> SimpleNamespace:
        calls.append(protocol)
        if protocol == 3012:
            raise wire.Failed("rejected_3012")
        if protocol == 3001 and not fields["isSubOrUnSub"]:
            assert elapsed >= 60 and fields["securityList"] == [wire.security(s) for s in SYMBOLS]
            assert not fields.get("isUnsubAll")
        if protocol == 3003:
            assert not fields["isReqAllConn"]
        return SimpleNamespace(
            keepAliveInterval=10,
            loginUserID=0,
            qotLogined=True,
            serverVer=1,
            serverBuildNo=1,
            marketUS=3,
            usQotRight=3,
            connSubInfoList=[],
        )

    def observe(seconds: float, interval: float) -> None:
        nonlocal elapsed
        elapsed += seconds

    with socket.socket() as sock:
        conn = wire.Connection(sock, {"checks": [], "symbols": SYMBOLS})
        monkeypatch.setattr(conn, "request", request)
        monkeypatch.setattr(conn, "observe", observe)
        monkeypatch.setattr(wire.time, "monotonic", lambda: elapsed)
        with pytest.raises(wire.Failed, match="rejected_3012"):
            conn.collect()
    assert calls == [1001, 1002, 1005, 3001, 3012, 3001, 3003]
    assert conn.archive["cleanup"] == "released"
