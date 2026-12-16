"""Manually read the bound US trio through Longbridge. Never attach to a trading host."""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import hashlib
import json
import logging
import os
import re
import resource
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
from sqlalchemy.exc import OperationalError

from nexus.ops import _longbridge_oauth as oauth
from nexus.ops._longbridge_keychain import Keychain, Store
from nexus.ops.futu_quote_probe import checked_scope, save, scope
from nexus.ops.longbridge_compare import Window, reference, target
from nexus.ops.longbridge_stream import StreamFailure, capture


@contextmanager
def exclusive() -> Iterator[None]:
    # Serialize refresh across worktrees using the same per-user keychain item.
    path = Path.home() / "Library/Application Support/NEXUS-Longbridge"
    path.mkdir(mode=0o700, exist_ok=True)
    if path.is_symlink() or path.stat().st_uid != os.getuid() or path.stat().st_mode & 0o077:
        raise oauth.Rejected("unsafe_lock_directory")
    fd = os.open(path / "quotes.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def identity(bindings: dict[str, UUID]) -> tuple[tuple[str, ...], str]:
    codes = checked_scope(bindings, list(bindings.values()))
    data = json.dumps(sorted((s, str(bindings[s])) for s in codes)).encode()
    return tuple(s + ".US" for s in codes), hashlib.sha256(data).hexdigest()


def status(g: oauth.Grant | None) -> dict[str, object]:
    if g is None:
        return {"state": "not_bound"}
    return {
        "state": "current" if g.expires > time.time() + oauth.RENEW_BEFORE else "renewal_due",
        "expires_utc": datetime.fromtimestamp(g.expires, UTC).isoformat(),
        "refresh_available": bool(g.refresh),
    }


def execute(
    action: str,
    store: Store,
    client: httpx.Client,
    bindings: dict[str, UUID],
    window: Window | None = None,
) -> dict[str, object]:
    symbols, digest = identity(bindings)
    if action == "check":
        return status(oauth.load(store, digest))
    if action == "bind":
        return status(oauth.bind(store, client, digest))
    if action not in ("snapshot", "stream", "compare") or (action == "compare") != (
        window is not None
    ):
        raise oauth.Rejected("action")
    grant, renewed = oauth.active(store, client, digest)
    api = oauth.Quotes(client, grant)
    if renewed:
        time.sleep(1)
    if action == "snapshot":
        from nexus.ops.longbridge_snapshot import snapshot

        result = snapshot(symbols, api.send)
    else:
        result = capture(symbols, api.ticket(), api.region, window=window)
    return {**result, "http_call": api.count, "renewed": renewed, "production_eligible": False}


def read(directory: Path) -> dict[str, Any]:
    files = [directory / name for name in ("result.json", "sha256")]
    if (
        directory.is_symlink()
        or directory.stat().st_mode & 0o077
        or directory.stat().st_uid != os.getuid()
        or any(
            p.is_symlink()
            or not p.is_file()
            or p.stat().st_uid != os.getuid()
            or p.stat().st_nlink != 1
            or p.stat().st_size > 65536
            or p.stat().st_mode & 0o077
            for p in files
        )
    ):
        raise oauth.Rejected("receipt_invalid")
    body = files[0].read_bytes()
    if hashlib.sha256(body).hexdigest().encode() != files[1].read_bytes():
        raise oauth.Rejected("receipt_invalid")
    data = json.loads(body)
    if not isinstance(data, dict) or data.get("production_eligible") is not False:
        raise oauth.Rejected("receipt_invalid")
    for key, value in data.items():
        if key in {
            "oldest_trade_utc",
            "latest_trade_utc",
            "oldest_minute_utc",
            "latest_minute_utc",
            "expires_utc",
            "finished_utc",
            "window_start_utc",
            "window_end_utc",
            "schwab_cutoff_utc",
        }:
            if value is not None and datetime.fromisoformat(value).tzinfo is None:
                raise oauth.Rejected("receipt_invalid")
        elif key == "http_stage":
            if value not in {
                "connect",
                "tls",
                "proxy_connect",
                "send",
                "headers",
                "body",
                "response",
            }:
                raise oauth.Rejected("receipt_invalid")
        elif key == "http_operation":
            if value not in {"token", "quotes", "depth", "candlesticks"}:
                raise oauth.Rejected("receipt_invalid")
        elif key in {
            "action",
            "state",
            "stage",
            "error",
            "ws_stage",
            "ws_reason",
            "ws_cleanup_reason",
        }:
            if not isinstance(value, str) or not re.fullmatch("[A-Za-z_]{1,40}", value):
                raise oauth.Rejected("receipt_invalid")
        elif key in {"coverage", "pushes"}:
            if (
                not isinstance(value, dict)
                or set(value) != {"quote", "depth", "trade"}
                or any(type(n) is not int for n in value.values())
            ):
                raise oauth.Rejected("receipt_invalid")
        elif key not in {
            "http_call",
            "ws_elapsed_ms",
            "ws_code",
            "ws_cleanup_failed",
            "http_elapsed_ms",
            "http_status",
            "window_frames",
            "window_updates",
            "window_update_symbols",
            "window_one_sided",
            "window_overflow",
            "reference_reads",
            "reference_errors",
            "clock_consistent",
            "schwab_age_ms",
            "matched_symbols",
            "no_prior_frame",
            "unusable_last_frame",
            "outside_gap",
            "identical_books",
            "within_one_second",
            "max_gap_ms",
            "max_mid_ppm",
            "max_bid_ppm",
            "max_ask_ppm",
            "quote_count",
            "depth_count",
            "two_sided_count",
            "minute_symbol_count",
            "minute_count",
            "continuous_minute_symbol_count",
            "initial_unnumbered",
            "incremental_depth_symbols",
            "sequence_covered_symbols",
            "sequence_monotonic",
            "sequence_non_increasing",
            "two_sided",
            "depth_source_time_available",
            "production_eligible",
            "unsubscribed",
            "renewed",
            "refresh_available",
            "ok",
        } or type(value) not in (int, bool, type(None)):
            raise oauth.Rejected("receipt_invalid")
    return data


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", choices=("bind", "check", "snapshot", "stream", "compare", "read")
    )
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument("--run")
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    stage = "preflight"
    reserved = None
    result: dict[str, object] = {"action": args.action, "production_eligible": False}
    try:
        root = args.repo_root.resolve()
        if args.action != "check":
            if not re.fullmatch("[a-z0-9-]{1,48}", args.run or ""):
                raise oauth.Rejected("run_required")
            parent = root / "outputs/acceptance"
            if parent.is_symlink() or parent.parent.is_symlink():
                raise oauth.Rejected("receipt_location")
            directory = parent / ("longbridge-" + args.run)
            if args.action == "read":
                archived = read(directory)
                print(json.dumps(archived, sort_keys=True))
                return 0 if archived.get("ok") is True else 2
        if os.getenv("SSLKEYLOGFILE"):
            raise oauth.Rejected("tls_logging_enabled")
        stage = "candidates"
        bindings = asyncio.run(scope(root))
        task = None
        window = None
        if args.action == "compare":
            stage = "compare_slot"
            task = asyncio.run(target(root))
            task.check(args.run, datetime.now(UTC))
            window = Window()
        stage = "keychain"
        with (
            exclusive(),
            httpx.Client(timeout=httpx.Timeout(15, connect=8), follow_redirects=False) as client,
        ):
            store = Keychain()
            if args.action != "check":
                parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                if directory.exists():
                    raise oauth.Rejected("run_already_used")
                directory.mkdir(mode=0o700)
                reserved = directory
                save(directory, "started", args.action.encode())
            stage = args.action
            if task is not None:
                task.check(args.run, datetime.now(UTC))
            result.update(execute(args.action, store, client, bindings, window))
        if task is not None and window is not None:
            # No socket, database transaction or keychain lock held during this wait.
            stage = "reference"
            result.update(window.compare(None))
            result["state"] = "reference_unchecked"
            errors = 0
            for attempt, offset in enumerate((125, 165, 230, 305), 1):
                time.sleep(max(0, min(80, task.slot.timestamp() + offset - time.time())))
                result["reference_reads"] = attempt
                try:
                    ref = asyncio.run(reference(root, task, bindings))
                except (OperationalError, OSError, TimeoutError):
                    errors += 1
                    result["reference_errors"] = errors
                    if offset == 305:
                        raise
                    continue
                result.update(window.compare(ref))
                if ref is not None:
                    break
            result["ok"] = result["state"] == "paired"
        else:
            result["ok"] = True
    except Exception as exc:
        if isinstance(exc, oauth.MarketFailure):
            result.update(exc.details)
        if isinstance(exc, StreamFailure):
            result.update(exc.details, http_call=1, http_operation="token")
        result.update(
            ok=False,
            stage=stage,
            error=str(exc) if isinstance(exc, oauth.Rejected) else type(exc).__name__,
        )
    if reserved:
        result["finished_utc"] = datetime.now(UTC).isoformat()
        try:
            raw = json.dumps(result, sort_keys=True, allow_nan=False).encode()
            save(reserved, "result.json", raw)
            save(reserved, "sha256", hashlib.sha256(raw).hexdigest().encode())
            result = read(reserved)
        except Exception:
            print('{"ok":false,"error":"receipt_incomplete"}')
            return 2
    print(json.dumps(result, sort_keys=True))
    return 0 if result["ok"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
