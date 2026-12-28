"""Read private Astra evidence. Separate witnessed observations from explicit standing consent."""

from __future__ import annotations

import argparse
import asyncio
import ctypes
import fcntl
import getpass
import hmac
import json
import logging
import os
import pwd
import re
import secrets
import stat
import subprocess
import sys
import time
import warnings
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Never

from nexus.agents import astra_sdk_runtime as runtime
from nexus.agents import codex_sdk as sdk
from nexus.agents.astra_sdk_identity import account_fingerprint
from nexus.ops import astra_subscription as gate
from nexus.settings import EngineSettings
from openai_codex.generated.v2_all import ChatgptAccount

_READ = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
_WINDOW = timedelta(hours=12)
_RENAME_SWAP = 0x00000002  # macOS sys/stdio.h


class Refused(Exception):
    pass


def require(ok: bool) -> None:
    if not ok:
        raise Refused


def _home() -> Path:
    return Path(pwd.getpwuid(os.getuid()).pw_dir)


def _check_path(path: Path) -> None:
    home = _home()
    require(os.getuid() == os.geteuid() and Path.home() == home)
    require(path == home / ".local/state/nexus-astra/no-reload-v1.json")
    require(path.parent.resolve(strict=True) == path.parent)
    for parent in (home, home / ".local", home / ".local/state", path.parent):
        info = parent.lstat()
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid())
        require(not info.st_mode & 0o022)
    require(stat.S_IMODE(info.st_mode) == 0o700)


@contextmanager
def _directory(path: Path, *, write: bool) -> Iterator[int]:
    _check_path(path)
    fd = os.open(path.parent, _READ | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, (fcntl.LOCK_EX if write else fcntl.LOCK_SH) | fcntl.LOCK_NB)
        require(os.path.samestat(os.fstat(fd), path.parent.lstat()))
        yield fd
    finally:
        os.close(fd)


@dataclass(frozen=True, repr=False)
class Snapshot:
    raw: bytes
    device: int
    inode: int
    modified: int
    changed: int


def _file(fd: int, name: str) -> Snapshot:
    with os.fdopen(os.open(name, _READ, dir_fd=fd), "rb") as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_uid == os.getuid())
        require(stat.S_IMODE(before.st_mode) == 0o600 and before.st_nlink == 1)
        require(0 < before.st_size <= gate._MAX_BYTES)
        raw = stream.read(gate._MAX_BYTES + 1)
        after = os.stat(name, dir_fd=fd, follow_symlinks=False)
        require(os.path.samestat(before, after) and before.st_ctime_ns == after.st_ctime_ns)
        require(len(raw) == before.st_size)
        return Snapshot(raw, before.st_dev, before.st_ino, before.st_mtime_ns, before.st_ctime_ns)


def _record(snapshot: Snapshot, now: datetime) -> runtime.NoReloadConfirmation:
    record = gate.parse_record(snapshot.raw)
    require((record.revoked_at or record.authorized_at or record.observed_at) <= now)
    if record.covers(now.timestamp()):
        require(gate._confirmation()[0] == record)
    return record


def _host_settings(revision: str) -> EngineSettings:
    """Read the selected host's protected local settings without starting it or opening its DB."""
    from nexus.ops.agent_paper_loop import _FileEngineSettings, load_agent_paper_service_environment

    require(sys.platform == "darwin" and bool(sys.flags.isolated))
    require(re.fullmatch("[0-9a-f]{40}", revision) is not None)
    root = Path.cwd()
    source = Path(gate.__file__).resolve().parents[4]
    require(root == source and Path(__file__).resolve() == root / "scripts/macos/astra_status.py")

    def git(*args: str) -> bytes:
        return subprocess.run(
            ["/usr/bin/git", "--no-optional-locks", *args],
            check=True,
            capture_output=True,
            timeout=5,
            env={"PATH": "/usr/bin:/bin"},
        ).stdout

    require(git("rev-parse", "HEAD").decode().strip() == revision)
    require(not git("status", "--porcelain", "--", "engine/src", "scripts/macos/astra_status.py"))
    environment = load_agent_paper_service_environment(
        root, {"NEXUS_RELEASE_REVISION": revision}, env_file=root / "infra/.env.local"
    )
    settings = _FileEngineSettings.model_validate(environment)
    require(settings.release_revision == revision and gate.sdk_configured(settings))
    return settings


async def _identity() -> ChatgptAccount:
    """Only read the pinned SDK's current login. Never start a thread or a turn."""
    sdk._require_offline_sdk_transport()
    require(Path(os.environ.get("CODEX_HOME") or _home() / ".codex") == _home() / ".codex")
    with TemporaryDirectory(prefix="nexus-astra-account-") as folder:
        root = Path(folder)
        work = root / "work"
        work.mkdir(mode=0o700)
        home = runtime.isolate_home(root)
        client = sdk.AsyncCodex(
            sdk.sdk_config(work, sdk_model=runtime.ASTRA_MODEL, isolated_home=home)
        )
        guard = runtime.TurnProof()
        try:
            guard.attach(client)
            async with asyncio.timeout(gate._READ_TIMEOUT):
                response = await client.account(refresh_token=False)
                if response.account is None or not isinstance(
                    response.account.root, ChatgptAccount
                ):
                    raise Refused
                account = response.account.root
        finally:
            sync = getattr(getattr(client, "_client", None), "_sync", None)
            process = getattr(sync, "_proc", None)
            await sdk._close_portfolio_client(
                client, None, deadline=asyncio.get_running_loop().time() + gate._CLOSE_TIMEOUT
            )
        require(process is not None and process.poll() is not None)
        require(not (guard.refused or guard.started or guard.completed or guard.usage_seen))
        return account


def _terminal() -> None:
    require(sys.platform == "darwin")
    require(all(os.isatty(fd) for fd in (0, 1, 2)))
    require(len({os.ttyname(fd) for fd in (0, 1, 2)}) == 1)
    require(os.tcgetpgrp(0) == os.getpgrp())


def _witness(prior: runtime.NoReloadConfirmation) -> datetime:
    code = secrets.token_hex(3)
    phrase = f"同账号自动充值已关闭 {code}"
    state = "有效" if datetime.now(UTC) < prior.valid_until else "已过期"
    print(
        f"本机关闭证明{state}，截止到 {prior.valid_until.astimezone().isoformat()}。\n"
        "官方开关需本人核对。研究正在运行或本次已覆盖时，直接按回车退出。\n"
        "请在 Codex 用量与账单页亲眼确认当前 SDK 同一账号已关闭自动充值。\n"
        "核实后在 90 秒内输入下行文字（输入不回显）并回车。"
        "仅更新本机 12 小时证明，不要输入账号资料。\n" + phrase,
        file=sys.stderr,
        flush=True,
    )
    started = time.monotonic()
    start = datetime.now(UTC)
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        require(getpass.getpass("") == phrase)
    now = datetime.now(UTC)
    require(time.monotonic() - started <= 90 and 0 <= (now - start).total_seconds() <= 90)
    return now


def _save(fd: int, name: str, data: bytes) -> Snapshot:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    with os.fdopen(os.open(name, flags, 0o600, dir_fd=fd), "wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    saved = _file(fd, name)
    require(saved.raw == data)
    return saved


def _swap(fd: int, left: str, right: str) -> None:
    # An exchange preserves the displaced inode, even if another process raced the last check.
    swap = ctypes.CDLL(None, use_errno=True).renameatx_np
    swap.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    swap.restype = ctypes.c_int
    require(swap(fd, os.fsencode(left), fd, os.fsencode(right), _RENAME_SWAP) == 0)


def _same(fd: int, name: str, expected: Snapshot) -> bool:
    actual = _file(fd, name)
    # A rename can legitimately change ctime.
    return (actual.device, actual.inode, actual.modified) == (
        expected.device,
        expected.inode,
        expected.modified,
    ) and actual.raw == expected.raw


def _retire(record: runtime.NoReloadConfirmation, *, revoke: bool) -> None:
    marker = gate.retirement_path(record, revoke=revoke)
    marker.parent.mkdir(mode=0o700, exist_ok=True)
    fd = os.open(marker.parent, _READ | os.O_DIRECTORY)
    try:
        directory = os.fstat(fd)
        require(os.path.samestat(directory, marker.parent.lstat()))
        require(directory.st_uid == os.getuid() and stat.S_IMODE(directory.st_mode) == 0o700)
        _save(fd, marker.name, b"retired\n")
        os.fsync(fd)
    finally:
        os.close(fd)
    parent = os.open(marker.parent.parent, _READ | os.O_DIRECTORY)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)


def _publish(
    fd: int,
    path: Path,
    original: Snapshot,
    new: bytes,
    *,
    inactive: bool = False,
    retire: runtime.NoReloadConfirmation | None = None,
) -> None:
    _check_path(path)
    require(os.path.samestat(os.fstat(fd), path.parent.lstat()))
    require(_file(fd, path.name) == original)
    suffix = secrets.token_hex(12)
    backup = f"before-{suffix}.json"
    temporary = f".pending-{suffix}"
    saved = _save(fd, backup, original.raw)
    staged = _save(fd, temporary, new)
    os.fsync(fd)
    _check_path(path)
    require(os.path.samestat(os.fstat(fd), path.parent.lstat()))
    require(_file(fd, backup) == saved and _file(fd, temporary) == staged)
    require(_file(fd, path.name) == original)
    if retire is not None:
        # Persist this first. Even a crash or backup restoration must fail closed.
        _retire(retire, revoke=gate.parse_record(new).revoked_at is not None)
    _swap(fd, path.name, temporary)
    try:
        os.fsync(fd)
        require(_same(fd, temporary, original) and _same(fd, path.name, staged))
        _check_path(path)
        require(os.path.samestat(os.fstat(fd), path.parent.lstat()))
        if inactive:
            staged_record = gate.parse_record(new)
            require(not staged_record.covers(datetime.now(UTC).timestamp()))
            try:
                gate._confirmation()
            except ValueError:
                pass
            else:
                raise Refused
        else:
            require(gate._encode(gate._confirmation()[0]) == new)
        require(_file(fd, backup) == saved and _same(fd, temporary, original))
        os.unlink(temporary, dir_fd=fd)
    except BaseException:
        if _same(fd, path.name, staged):
            _swap(fd, path.name, temporary)
            os.fsync(fd)
        raise


def _renew(
    fd: int, path: Path, initial: Snapshot, prior: runtime.NoReloadConfirmation
) -> runtime.NoReloadConfirmation:
    observed = _witness(prior)
    require(observed > prior.observed_at)
    require(_file(fd, path.name) == initial)
    account = asyncio.run(_identity())
    require(hmac.compare_digest(account_fingerprint(account), prior.account_fingerprint))
    _terminal()
    raw = gate.confirmation_bytes(
        account, observed_at=observed, valid_until=observed + _WINDOW, disabled=True
    )
    now = datetime.now(UTC)
    require(observed <= now < observed + timedelta(minutes=1))
    _publish(fd, path, initial, raw)
    return runtime.NoReloadConfirmation(
        observed, observed + _WINDOW, True, account_fingerprint=prior.account_fingerprint
    )


def _bind(
    fd: int,
    path: Path,
    initial: Snapshot,
    prior: runtime.NoReloadConfirmation,
    revision: str,
    *,
    accepted: bool,
) -> runtime.NoReloadConfirmation:
    require(accepted and prior.authorized_at is None)
    prior.validate(datetime.now(UTC).timestamp())
    scope = gate.business_fingerprint(_host_settings(revision))
    account = asyncio.run(_identity())
    settings = _host_settings(revision)
    require(hmac.compare_digest(scope, gate.business_fingerprint(settings)))
    record = gate.authorize_standing(
        prior,
        settings,
        account,
        authorized_at=datetime.now(UTC),
        accept_unobservable_change=accepted,
    )
    gate.require_unretired(record)
    _publish(fd, path, initial, gate._encode(record))
    return record


def _remove(
    fd: int, path: Path, initial: Snapshot, prior: runtime.NoReloadConfirmation, *, revoke: bool
) -> runtime.NoReloadConfirmation:
    require(prior.standing)
    now = datetime.now(UTC)
    if revoke:
        record = replace(prior, revoked_at=now)
    else:
        # Reproduce the exact original canonical v1 bytes without extending their lifetime.
        record = replace(prior, authorized_at=None, business_fingerprint="")
    record.validate_record()
    _publish(
        fd,
        path,
        initial,
        gate._encode(record),
        inactive=not record.covers(now.timestamp()),
        retire=prior,
    )
    return record


def _next_slot() -> datetime | None:
    """Advisory local display only. Never send an account or follow redirects."""
    limit = 1024 * 1024
    try:
        connection = HTTPConnection("127.0.0.1", 5173, timeout=2)
        try:
            connection.request("GET", "/api/v1/workbench/overview")
            response = connection.getresponse()
            require(response.status == 200)
            media = response.getheader("Content-Type") or ""
            require(media.partition(";")[0].strip().lower() == "application/json")
            raw = response.read(limit + 1)
            require(len(raw) <= limit)
        finally:
            connection.close()
        payload = json.loads(raw)
        session = payload["data"]["session"]
        require(session["execution_locked"] is True)
        require(session["status"] in ("closed", "not_started", "completed", "stopped"))
        require(session["next_eligible_reason"] in ("SESSION_OPEN", "NEXT_SESSION"))
        read_at = datetime.fromisoformat(payload["meta"]["as_of"])
        scheduled = datetime.fromisoformat(session["next_eligible_at"])
        now = datetime.now(UTC)
        require(now - timedelta(seconds=30) <= read_at <= now < scheduled)
        return scheduled.astimezone(UTC)
    except Exception:
        # A failed or stale local read is never evidence about the remote switch.
        return None


def _recommendation(
    record: runtime.NoReloadConfirmation, at: datetime | None, now: datetime
) -> str:
    if at is None or at <= now:
        return "unknown"
    if record.covers(at.timestamp()):
        return "covered"
    # The instant of expiration is excluded from the proof.
    if at >= now + _WINDOW:
        return "too_early"
    return "due"


def _choose_update(record: runtime.NoReloadConfirmation, at: datetime | None, reason: str) -> bool:
    print(f"本机证明截止到 {record.valid_until.astimezone().isoformat()}。", file=sys.stderr)
    if at is not None:
        print(f"下次定时研究 {at.astimezone().isoformat()}。", file=sys.stderr)
    if reason == "due":
        print("现有证明无法覆盖该时刻，现在可核对官方开关。", file=sys.stderr)
        return True
    if reason == "covered":
        print("已覆盖下次研究开始时刻，无需更新。发送前仍会检查。", file=sys.stderr)
    elif reason == "too_early" and at is not None:
        earliest = (at - _WINDOW).astimezone().isoformat()
        print(f"现在更新仍无法覆盖，请在 {earliest} 之后、研究前核对。", file=sys.stderr)
    else:
        print("暂无可信的下次研究时间。如有任务正在运行，请勿更新。", file=sys.stderr)
    print(
        "无需确认，可直接关窗或回车退出。如需主动核对，输入 c 再回车（输入不回显）。",
        file=sys.stderr,
    )
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        return getpass.getpass("") == "c"


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> Never:
        raise Refused


def run(argv: list[str]) -> dict[str, object]:
    parser = Parser(allow_abbrev=False, description="核对本机 Astra 自动充值关闭证明")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--at", help="含时区的 ISO 8601 时间")
    mode.add_argument("--confirm", action="store_true", help="亲眼核实同账号开关后更新本地证明")
    mode.add_argument("--next", action="store_true", help="对照本机工作台的下次定时研究")
    mode.add_argument("--assist", action="store_true", help="按下次研究时间提示是否需要确认")
    mode.add_argument(
        "--bind-standing", metavar="REVISION", help="按已授权的同账号和同配置长期信任原核验"
    )
    mode.add_argument(
        "--revoke-standing", action="store_true", help="立即撤销长期授权，暂停 SDK 准入"
    )
    mode.add_argument("--restore-12h", action="store_true", help="将当前长期授权回退到原短期证明")
    parser.add_argument(
        "--accept-unobservable-change",
        action="store_true",
        help="明确接受官方开关变更无法自动发现的风险",
    )
    args = parser.parse_args(argv)
    require((args.bind_standing is not None) == args.accept_unobservable_change)
    manage = args.bind_standing is not None or args.revoke_standing or args.restore_12h
    at = None
    if args.at is not None:
        at = datetime.fromisoformat(args.at)
        require(at.utcoffset() is not None)
    if args.confirm or args.assist:
        _terminal()
    if args.assist or args.next:
        at = _next_slot()
    path = gate.confirmation_path()
    preview = None
    update = args.confirm
    if args.assist:
        # An open shortcut window must not block the next read-only status check.
        with _directory(path, write=False) as fd:
            preview = _file(fd, path.name)
            now = datetime.now(UTC)
            record = _record(preview, now)
        if record.standing:
            print(
                "已启用同账号、同配置长期授权，无需重复确认。官方开关若有变更，须主动撤销。发送前仍核验账号、配置和额度。",
                file=sys.stderr,
            )
        elif record.revoked_at:
            print("长期授权已撤销，研究准入暂停。", file=sys.stderr)
        else:
            update = _choose_update(record, at, _recommendation(record, at, now))
        _terminal()
    with _directory(path, write=update or manage) as fd:
        original = _file(fd, path.name)
        require(preview is None or original == preview)
        now = datetime.now(UTC)
        record = _record(original, now)
        if manage:
            if args.bind_standing is not None:
                record = _bind(
                    fd,
                    path,
                    original,
                    record,
                    args.bind_standing,
                    accepted=args.accept_unobservable_change,
                )
            else:
                record = _remove(fd, path, original, record, revoke=args.revoke_standing)
            now = datetime.now(UTC)
        elif update:
            require(not record.standing)
            record = _renew(fd, path, original, record)
            now = datetime.now(UTC)
        else:
            _check_path(path)
            require(os.path.samestat(os.fstat(fd), path.parent.lstat()))
            require(_file(fd, path.name) == original)
        result: dict[str, object] = {
            "status": "revoked"
            if record.revoked_at
            else "valid"
            if record.covers(now.timestamp())
            else "expired",
            "valid_until": record.valid_until.astimezone().isoformat(),
        }
        if record.authorized_at:
            result.update(
                mode="revoked" if record.revoked_at else "until_revoked",
                observed_at=record.observed_at.astimezone().isoformat(),
                authorized_at=record.authorized_at.astimezone().isoformat(),
                original_valid_until=record.valid_until.astimezone().isoformat(),
                valid_until=None,
                switch_rechecked=False,
            )
        if args.assist or args.next:
            result["recommendation"] = _recommendation(record, at, now)
            result["next_at"] = at.astimezone().isoformat() if at else None
            result["updated"] = update
        if at is not None:
            result["covers_at"] = record.covers(at.timestamp())
        return result


def main(argv: list[str]) -> int:
    attended = argv in (["--confirm"], ["--assist"]) and os.isatty(2)
    try:
        result = run(argv)
    except (Exception, KeyboardInterrupt, asyncio.CancelledError):
        if attended:
            print("已取消或无法确认。请先只读核对本机证明，切勿提供登录资料。", file=sys.stderr)
        print('{"status":"unconfirmed"}')
        return 2
    if attended and (argv == ["--confirm"] or result.get("updated")):
        print(f"本机证明更新完成，截止到 {result['valid_until']}。", file=sys.stderr)
    print(json.dumps(result, separators=(",", ":")))
    if argv in (["--revoke-standing"], ["--restore-12h"]):
        return 0
    if result.get("recommendation") == "unknown":
        return 1
    return 0 if result["status"] == "valid" and result.get("covers_at", True) else 1


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    raise SystemExit(main(sys.argv[1:]))
