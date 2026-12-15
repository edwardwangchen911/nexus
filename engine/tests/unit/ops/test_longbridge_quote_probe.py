"""Lifecycle tests with an isolated fake store. No credential reads or browser."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from uuid import UUID

import pytest
from nexus.ops import longbridge_quote_probe as probe

BINDINGS = {s: UUID(int=i) for i, s in enumerate(("AAA", "BBB", "CCC"), 1)}


def test_frozen_symbol_and_id_binding() -> None:
    symbols, original = probe.identity(BINDINGS)
    assert symbols == ("AAA.US", "BBB.US", "CCC.US")
    assert probe.identity(dict(reversed(list(BINDINGS.items()))))[1] == original
    assert probe.identity({**BINDINGS, "BBB": UUID(int=7)})[1] != original
    with pytest.raises(ValueError):
        probe.identity({**BINDINGS, "DDD": UUID(int=4)})


def test_run_once_and_read_without_services(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def scope(root: Path) -> dict[str, UUID]:
        return BINDINGS

    monkeypatch.setattr(probe, "scope", scope)
    monkeypatch.setattr(probe.logging, "disable", lambda *_: None)
    monkeypatch.setattr(probe.resource, "setrlimit", lambda *_: None)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.delenv("SSLKEYLOGFILE", raising=False)
    (tmp_path / "Library/Application Support").mkdir(parents=True)
    monkeypatch.setattr(probe, "Keychain", object)
    attempts = []

    def execute(*args: object) -> dict[str, object]:
        attempts.append(args[0])
        raise RuntimeError("SYNTHETIC-PRIVATE-DATA")

    monkeypatch.setattr(probe, "execute", execute)
    argv = ["probe", "stream", "--repo-root", str(tmp_path), "--run", "sample"]
    monkeypatch.setattr(sys, "argv", argv)
    assert probe.main() == 2
    assert probe.main() == 2
    assert attempts == ["stream"]
    folder = tmp_path / "outputs/acceptance/longbridge-sample"
    assert b"SYNTHETIC-PRIVATE-DATA" not in (folder / "result.json").read_bytes()
    monkeypatch.setattr(probe, "Keychain", lambda: pytest.fail("unexpected keychain access"))
    monkeypatch.setattr(probe, "scope", lambda *_: pytest.fail("unexpected db"))
    argv[1] = "read"
    assert probe.main() == 2
    lines = capsys.readouterr().out.splitlines()
    assert json.loads(lines[0]) == json.loads(lines[-1])
    assert "SYNTHETIC-PRIVATE-DATA" not in str(lines)
    (folder / "result.json").write_text("{}")
    assert probe.main() == 2
    assert json.loads(capsys.readouterr().out)["error"] == "receipt_invalid"


def test_process_lock(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    (tmp_path / "Library/Application Support").mkdir(parents=True)
    with probe.exclusive(), pytest.raises(BlockingIOError), probe.exclusive():
        pytest.fail("concurrent credential writer")


def test_non_macos_has_no_fallback_store(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "linux")
    with pytest.raises(OSError, match="macos_required"):
        probe.Keychain()
