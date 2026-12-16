"""Synthetic receive-time comparison. No browser, API, database or keychain."""

import json
import sys
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import pytest
from nexus.ops import longbridge_compare as compare
from nexus.ops import longbridge_quote_probe as probe

NOW = datetime(2026, 1, 14, 15, 1, 21, tzinfo=UTC)
BINDINGS = {s: UUID(int=i) for i, s in enumerate(("AAA", "BBB", "CCC"), 1)}
SYMBOLS = [f"{s}.US".encode() for s in BINDINGS]
PRICES = (Decimal("100.00"), Decimal("100.02"))
REFERENCE = compare.Reference(NOW, dict.fromkeys(SYMBOLS, PRICES), 1200)


def window(monkeypatch: pytest.MonkeyPatch) -> compare.Window:
    start = NOW - timedelta(seconds=20)
    w = compare.Window(start_at=start, end_at=NOW + timedelta(seconds=40))
    for symbol, lag in zip(SYMBOLS, (5, 1, 0), strict=True):
        monkeypatch.setattr(compare.time, "monotonic", lambda: 20 - lag)
        w.add(symbol, NOW - timedelta(seconds=lag), *PRICES, initial=False, ordered=True)
    return w


def test_cutoff_is_inclusive_and_never_uses_later_update(monkeypatch: pytest.MonkeyPatch) -> None:
    w = window(monkeypatch)
    w.add(SYMBOLS[0], NOW + timedelta(microseconds=1), None, None, initial=False, ordered=False)
    report = w.compare(REFERENCE)
    assert report["matched_symbols"] == report["identical_books"] == 3
    assert report["within_one_second"] == 2 and report["max_gap_ms"] == 5000
    assert report["max_mid_ppm"] == report["max_bid_ppm"] == report["max_ask_ppm"] == 0
    assert report["state"] == "paired" and report["production_eligible"] is False
    assert not any(v in json.dumps(report) for v in ("AAA", "BBB", "CCC", "100.02"))


@pytest.mark.parametrize(
    ("initial", "ordered", "bid", "ask"),
    [
        (True, True, *PRICES),
        (False, False, *PRICES),
        (False, True, PRICES[1], PRICES[0]),
        (False, True, PRICES[0], None),
        (False, True, None, PRICES[1]),
    ],
)
def test_bad_last_frame_cannot_revive_previous_quote(
    monkeypatch: pytest.MonkeyPatch,
    initial: bool,
    ordered: bool,
    bid: Decimal | None,
    ask: Decimal | None,
) -> None:
    w = window(monkeypatch)
    w.add(SYMBOLS[1], NOW, bid, ask, initial=initial, ordered=ordered)
    report = w.compare(REFERENCE)
    assert report["state"] == "partial" and report["matched_symbols"] == 2
    assert report["unusable_last_frame"] == 1


def test_alignment_limits_and_prices(monkeypatch: pytest.MonkeyPatch) -> None:
    w = window(monkeypatch)
    assert w.compare(None)["state"] == "reference_missing"
    for offset in (-21, 41):
        other = compare.Reference(NOW + timedelta(seconds=offset), REFERENCE.quotes, 0)
        assert w.compare(other)["state"] == "no_overlap"
    later = compare.Reference(NOW + timedelta(microseconds=1), REFERENCE.quotes, 0)
    assert w.compare(later)["matched_symbols"] == 2
    assert w.compare(later)["outside_gap"] == 1
    earlier = compare.Reference(NOW - timedelta(seconds=6), REFERENCE.quotes, 0)
    assert w.compare(earlier)["no_prior_frame"] == 3
    w.add(SYMBOLS[2], NOW, Decimal("99.99"), Decimal("100.02"), initial=False, ordered=True)
    report = w.compare(REFERENCE)
    assert report["identical_books"] == 2 and report["max_mid_ppm"] == 50
    assert report["max_bid_ppm"] == 100 and report["max_ask_ppm"] == 0


def test_clock_shift_or_buffer_overflow_is_inconclusive(monkeypatch: pytest.MonkeyPatch) -> None:
    w = window(monkeypatch)
    w.add(SYMBOLS[0], NOW + timedelta(seconds=1), *PRICES, initial=False, ordered=True)
    assert w.compare(REFERENCE)["state"] == "window_invalid"
    monkeypatch.setattr(compare, "_MAX_FRAMES", 2)
    assert window(monkeypatch).compare(REFERENCE)["state"] == "window_invalid"


def test_slot_and_run_are_bound_including_dst() -> None:
    for month, hour in [(1, 15), (7, 14)]:
        t = compare.Target(compare.original_slot(date(2026, month, 14)), UUID(int=1), UUID(int=2))
        assert t.slot.hour == hour
        name = t.slot.strftime("compare-%Y%m%d")
        t.check(name, t.slot + timedelta(seconds=51))
        for offset in (-1, 39, 76, 86450):
            with pytest.raises(ValueError):
                t.check(name, t.slot + timedelta(seconds=offset))
        with pytest.raises(ValueError):
            t.check(name + "-again", t.slot + timedelta(seconds=51))


@pytest.mark.parametrize(("delay", "count", "code"), [(0, 1, 0), (2, 3, 0), (4, 4, 2)])
def test_compare_once_then_read_back(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    delay: int,
    count: int,
    code: int,
) -> None:
    task = compare.Target(datetime.now(UTC) - timedelta(seconds=50), UUID(int=1), UUID(int=2))
    calls = []

    async def scope(root: Path) -> dict[str, UUID]:
        return BINDINGS

    async def target(root: Path) -> compare.Target:
        return task

    async def reference(
        root: Path, t: compare.Target, b: dict[str, UUID]
    ) -> compare.Reference | None:
        assert t == task and b == BINDINGS
        calls.append("local")
        if delay and calls.count("local") == 1:
            raise TimeoutError()
        if calls.count("local") <= delay:
            return None
        return REFERENCE

    def execute(
        action: str, store: object, client: object, b: dict[str, UUID], w: compare.Window
    ) -> dict:
        calls.append(action)
        simulated = window(monkeypatch)
        w.__dict__.update(vars(simulated))
        return {"production_eligible": False, "unsubscribed": True}

    monkeypatch.setattr(probe, "target", target)
    monkeypatch.setattr(probe, "scope", scope)
    monkeypatch.setattr(probe, "reference", reference)
    monkeypatch.setattr(probe, "execute", execute)
    monkeypatch.setattr(probe, "Keychain", object)
    monkeypatch.setattr(probe.time, "sleep", lambda *_: None)
    monkeypatch.setattr(probe.logging, "disable", lambda *_: None)
    monkeypatch.setattr(probe.resource, "setrlimit", lambda *_: None)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.delenv("SSLKEYLOGFILE", raising=False)
    (tmp_path / "Library/Application Support").mkdir(parents=True)
    argv = ["probe", "compare", "--repo-root", str(tmp_path), "--run", "wrong"]
    monkeypatch.setattr(sys, "argv", argv)
    assert probe.main() == 2 and calls == []
    argv[-1] = task.slot.strftime("compare-%Y%m%d")
    assert probe.main() == code and probe.main() == 2
    argv[1] = "read"
    assert probe.main() == code and calls == ["compare"] + ["local"] * count
    lines = capsys.readouterr().out.splitlines()
    assert lines[1] == lines[-1]
    result = json.loads(lines[-1])
    assert result["state"] == ("paired" if not code else "reference_missing")
    assert result["reference_reads"] == count
    assert result.get("reference_errors", 0) == int(bool(delay))
