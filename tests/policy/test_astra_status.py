"""Only generated operator observations and a fake account transport are used."""

import json
import os
import shutil
import subprocess
import sys
import warnings
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from nexus.agents import astra_sdk_runtime as runtime
from nexus.agents import codex_sdk as sdk
from nexus.ops import astra_subscription as gate
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment
from openai_codex.generated.v2_all import ChatgptAccount

from scripts.macos import astra_status as cli


def account(email: str = "sample@example.invalid", plan: str = "pro") -> ChatgptAccount:
    return ChatgptAccount.model_validate({"email": email, "planType": plan, "type": "chatgpt"})


def evidence(at: datetime) -> bytes:
    return gate.confirmation_bytes(
        account(), observed_at=at, valid_until=at + timedelta(hours=12), disabled=True
    )


@pytest.fixture
def file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path.resolve() / "operator"
    home.mkdir(mode=0o700)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("CODEX_HOME", str(home / ".codex"))
    monkeypatch.setattr(cli, "_home", lambda: home)
    # Stop even accidental entry to a real SDK or a login store.
    monkeypatch.setattr(runtime, "isolate_home", Mock(side_effect=AssertionError))
    monkeypatch.setattr(sdk, "AsyncCodex", Mock(side_effect=AssertionError))
    monkeypatch.setattr(sdk, "sdk_config", Mock(side_effect=AssertionError))
    p = gate.confirmation_path()
    p.parent.mkdir(mode=0o700, parents=True)
    p.write_bytes(evidence(datetime.now(UTC) - timedelta(minutes=5)))
    p.chmod(0o600)
    return p


def test_status_boundaries_and_redaction(
    file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fail = Mock(side_effect=AssertionError)
    monkeypatch.setattr(cli, "_identity", fail)
    prior = file.read_bytes()
    record, _ = gate._confirmation()
    start = record.observed_at.astimezone(timezone(timedelta(hours=8)))
    assert cli.main([]) == 0
    assert cli.main(["--at", start.isoformat()]) == 0
    assert cli.main(["--at", (start - timedelta(seconds=1)).isoformat()]) == 1
    assert cli.main(["--at", record.valid_until.isoformat()]) == 1
    report = capsys.readouterr()
    data = [json.loads(line) for line in report.out.splitlines()]
    assert [d.get("covers_at") for d in data] == [None, True, False, False]
    assert all(d["status"] == "valid" for d in data)
    assert record.account_fingerprint not in report.out and "@example.invalid" not in report.out
    assert not report.err and file.read_bytes() == prior and list(file.parent.iterdir()) == [file]
    fail.assert_not_called()


def test_expired_is_diagnostic_only(file: Path) -> None:
    file.write_bytes(evidence(datetime.now(UTC) - timedelta(hours=13)))
    assert cli.run([])["status"] == "expired"
    assert cli.main([]) == 1
    with pytest.raises(ValueError):
        gate._confirmation()


@pytest.mark.parametrize(
    "args",
    [
        ["--at", "2027-01-02T03:04:05"],
        ["--confirm", "--at", "2027-01-02T03:04:05Z"],
        ["--confirm"],
        ["--conf"],
        ["--automatic"],
    ],
)
def test_refuse_unattended_and_invalid_options(
    file: Path, monkeypatch: pytest.MonkeyPatch, args: list[str]
) -> None:
    prior = file.read_bytes()
    denied = Mock(side_effect=AssertionError)
    monkeypatch.setattr(os, "isatty", lambda fd: False)
    monkeypatch.setattr(cli, "_witness", denied)
    monkeypatch.setattr(cli, "_identity", denied)
    assert cli.main(args) == 2
    assert file.read_bytes() == prior
    denied.assert_not_called()


@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "symlink",
        "folder_alias",
        "hard_link",
        "wrong_mode",
        "unsafe_parent",
        "unsafe_ancestor",
        "fifo",
        "size",
        "invalid",
        "future",
        "off",
        "oversize_window",
        "changed_profile",
        "noncanonical",
    ],
)
def test_bad_binding_rejected_before_reading_sdk(
    file: Path, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    denied = Mock(side_effect=AssertionError)
    monkeypatch.setattr(cli, "_terminal", lambda: None)
    monkeypatch.setattr(cli, "_witness", denied)
    monkeypatch.setattr(cli, "_identity", denied)
    if change == "missing":
        file.unlink()
    elif change == "symlink":
        file.symlink_to(file.rename(file.with_name("elsewhere")))
    elif change == "folder_alias":
        file.parent.symlink_to(file.parent.rename(file.parent.with_name("other")))
    elif change == "hard_link":
        os.link(file, file.with_name("additional"))
    elif change == "wrong_mode":
        file.chmod(0o644)
    elif change == "unsafe_parent":
        file.parent.chmod(0o750)
    elif change == "unsafe_ancestor":
        file.parent.parent.chmod(0o777)
    elif change == "fifo":
        file.unlink()
        os.mkfifo(file, 0o600)
    elif change == "size":
        file.write_bytes(b"x" * (gate._MAX_BYTES + 1))
    elif change == "invalid":
        file.write_bytes(b"{}")
    elif change == "future":
        file.write_bytes(evidence(datetime.now(UTC) + timedelta(hours=1)))
    elif change in {"off", "oversize_window"}:
        old, _ = gate._confirmation()
        raw = runtime.NoReloadConfirmation(
            old.observed_at,
            old.valid_until + timedelta(seconds=int(change == "oversize_window")),
            change != "off",
            account_fingerprint=old.account_fingerprint,
        )
        file.write_bytes(gate._encode(raw))
    elif change == "changed_profile":
        file.write_bytes(file.read_bytes().replace(b"astra", b"other"))
    else:
        file.write_bytes(file.read_bytes() + b"\n")
    assert cli.main([]) == cli.main(["--confirm"]) == 2
    denied.assert_not_called()


def test_deny_cancelled_or_delayed_witness(
    file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    prior = file.read_bytes()
    record, _ = gate._confirmation()
    monkeypatch.setattr(cli, "_terminal", lambda: None)
    monkeypatch.setattr(cli.secrets, "token_hex", lambda n: "demo")
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt: "")
    assert cli.main(["--confirm"]) == 2
    prompt = capsys.readouterr().err
    assert record.valid_until.astimezone().isoformat() in prompt
    assert record.account_fingerprint not in prompt
    assert "90 秒" in prompt and "回车退出" in prompt and "输入不回显" in prompt

    def unsafe(prompt: str) -> str:
        warnings.warn("unsafe echo", cli.getpass.GetPassWarning)
        return "同账号自动充值已关闭 demo"

    monkeypatch.setattr(cli.getpass, "getpass", unsafe)
    assert cli.main(["--confirm"]) == 2
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt: "同账号自动充值已关闭 demo")
    ticks = iter([3, 94])
    monkeypatch.setattr(cli.time, "monotonic", lambda: next(ticks))
    assert cli.main(["--confirm"]) == 2
    assert file.read_bytes() == prior


def witnessed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "_terminal", lambda: None)
    monkeypatch.setattr(cli, "_witness", lambda prior: datetime.now(UTC))


@pytest.mark.parametrize("issue", ["other", "plan", "transport", "race"])
def test_login_or_binding_changed(
    file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], issue: str
) -> None:
    witnessed(monkeypatch)
    prior = file.read_bytes()

    async def identity() -> ChatgptAccount:
        if issue == "transport":
            raise ValueError("private@example.invalid")
        if issue == "race":
            tmp = file.with_name("replacement")
            tmp.write_bytes(prior)
            tmp.chmod(0o600)
            tmp.replace(file)
            return account()
        if issue == "plan":
            return account(plan="plus")
        return account(email="different@example.invalid")

    monkeypatch.setattr(cli, "_identity", identity)
    assert cli.main(["--confirm"]) == 2
    assert file.read_bytes() == prior
    output = capsys.readouterr()
    assert output.out == '{"status":"unconfirmed"}\n' and not output.err


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS inode exchange")
@pytest.mark.parametrize("mode", ["valid", "expired", "backup", "verify", "swap_race"])
def test_atomic_refresh_or_restore(file: Path, monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    witnessed(monkeypatch)
    if mode == "expired":
        file.write_bytes(evidence(datetime.now(UTC) - timedelta(days=1)))
    prior = file.read_bytes()
    replacement = evidence(datetime.now(UTC) - timedelta(hours=4))

    async def identity() -> ChatgptAccount:
        return account()

    monkeypatch.setattr(cli, "_identity", identity)
    if mode == "backup":
        monkeypatch.setattr(cli, "_save", Mock(side_effect=OSError))
    if mode == "verify":
        reader = gate._confirmation
        checks = [reader(), ValueError()]
        monkeypatch.setattr(gate, "_confirmation", Mock(side_effect=checks))
    if mode == "swap_race":
        swap = cli._swap

        def race(fd: int, left: str, right: str) -> None:
            if file.read_bytes() == prior:
                tmp = file.with_name("swap-in")
                tmp.write_bytes(replacement)
                tmp.chmod(0o600)
                tmp.replace(file)
            swap(fd, left, right)

        monkeypatch.setattr(cli, "_swap", race)
    status = cli.main(["--confirm"])
    if mode in {"verify", "backup", "swap_race"}:
        assert status == 2 and file.read_bytes() == (replacement if mode == "swap_race" else prior)
    else:
        assert status == 0
        current, _ = gate._confirmation()
        assert current.valid_until - current.observed_at == timedelta(hours=12)
        assert current.account_fingerprint == cli.account_fingerprint(account())
        assert file.read_bytes() != prior
    if mode != "backup":
        (backup,) = file.parent.glob("before-*.json")
        assert backup.read_bytes() == prior and (backup.stat().st_mode & 0o777) == 0o600


def test_fake_sdk_reads_account_only(file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    events: list[str] = []

    class FakeClient:
        def __init__(self, config: object) -> None:
            self._client = SimpleNamespace(
                _sync=SimpleNamespace(
                    _proc=SimpleNamespace(poll=lambda: 0), _coerce_notification=lambda n: n
                )
            )

        async def account(self, *, refresh_token: bool) -> SimpleNamespace:
            assert refresh_token is False
            events.append("account")
            return SimpleNamespace(account=SimpleNamespace(root=account()))

        async def close(self) -> None:
            events.append("close")

    monkeypatch.setattr(sdk, "AsyncCodex", FakeClient)
    monkeypatch.setattr(sdk, "sdk_config", lambda *args, **kw: object())
    monkeypatch.setattr(runtime, "isolate_home", lambda root: file.parent)
    assert asyncio.run(cli._identity()) == account()
    assert events == ["account", "close"]


def test_read_only_refuses_other_process_lock(file: Path) -> None:
    with cli._directory(file, write=True):
        assert cli.main([]) == 2


def test_shortcut_pins_reviewed_tool() -> None:
    import hashlib

    source = Path(cli.__file__)
    command = source.with_name("核验自动充值.command")
    assert os.access(command, os.X_OK)
    assert hashlib.sha256(source.read_bytes()).hexdigest() in command.read_text()
    assert ".codex/worktrees" not in command.read_text()


@pytest.mark.skipif(not Path("/bin/zsh").exists(), reason="Mac shortcut requires zsh")
def test_shortcut_independent_of_worktree(file: Path, tmp_path: Path) -> None:
    root = tmp_path / "独立 目录"
    interpreter = root / ".venv/bin/python"
    interpreter.parent.mkdir(parents=True)
    # Supply a synthetic system home only inside this test process. No actual login is loaded.
    interpreter.write_text(
        """#!/bin/sh
[ "$1" = -I ] && [ "$2" = -B ] && [ "$3" = -c ] || exit 3
shift 3
exec "$TEST_PYTHON" -I -B -c '
import os, pwd, sys
from types import SimpleNamespace
sys.path.insert(0, os.environ["TEST_ENGINE"])
pwd.getpwuid = lambda uid: SimpleNamespace(pw_dir=os.environ["HOME"])
exec(sys.argv.pop(1))
' "$@"
"""
    )
    interpreter.chmod(0o700)
    prior = file.read_bytes()
    record, _ = gate._confirmation()
    source = Path(cli.__file__)

    def launch(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(command), *args],
            cwd=tmp_path,
            env={
                "HOME": os.environ["HOME"],
                "TEST_PYTHON": sys.executable,
                "TEST_ENGINE": str(Path(gate.__file__).resolve().parents[2]),
            },
            stdin=subprocess.DEVNULL,
            text=True,
            capture_output=True,
            timeout=25,
        )

    for destination in ("scripts/macos", "outputs/acceptance/独立 验收"):
        folder = root / destination
        folder.mkdir(parents=True)
        tool = folder / source.name
        command = folder / "核验自动充值.command"
        shutil.copy2(source, tool)
        shutil.copy2(source.with_name(command.name), command)
        if destination == "scripts/macos":
            result = launch("--status")
            assert result.returncode == 0
            assert json.loads(result.stdout)["status"] == "valid"
        else:
            result = launch("--at", record.valid_until.isoformat())
            assert result.returncode == 1
            assert json.loads(result.stdout)["covers_at"] is False
        assert not result.stderr and record.account_fingerprint not in result.stdout
        for denied in (
            (),
            ("--confirm",),
            ("--status", "--confirm"),
            ("--at",),
            ("--revoke-standing",),
            ("--restore-12h",),
            ("--bind-standing", "0" * 40, "--accept-unobservable-change"),
        ):
            rejected = launch(*denied)
            assert rejected.returncode == 2 and not rejected.stdout
        tool.unlink()
        tool.symlink_to(source)
        assert launch("--status").returncode == 2
        tool.unlink()
        tool.write_text('print("do not execute")')
        rejected = launch("--status")
        assert rejected.returncode == 2 and not rejected.stdout
        assert "do not execute" not in rejected.stderr and "Traceback" not in rejected.stderr
    assert file.read_bytes() == prior


def _schedule(monkeypatch: pytest.MonkeyPatch, at: datetime, **changes: object) -> Mock:
    body = {
        "meta": {"as_of": datetime.now(UTC).isoformat()},
        "data": {
            "session": {
                "next_eligible_at": at.isoformat(),
                "next_eligible_reason": "NEXT_SESSION",
                "status": "closed",
                "execution_locked": True,
                **changes,
            },
            "private": "never-echo-this",
        },
    }
    connection = Mock()
    response = connection.getresponse.return_value
    response.status = 200
    response.getheader.return_value = "application/json; charset=utf-8"
    response.read.return_value = json.dumps(body).encode()
    monkeypatch.setattr(cli, "HTTPConnection", Mock(return_value=connection), raising=False)
    return connection


@pytest.mark.parametrize("offset,plan", [(1, "covered"), (36, "too_early"), (11.98, "due")])
def test_next_read_is_bounded_and_advisory(
    file: Path, monkeypatch: pytest.MonkeyPatch, offset: float, plan: str
) -> None:
    prior = file.read_bytes()
    next_time = datetime.now(UTC) + timedelta(hours=offset)
    connection = _schedule(monkeypatch, next_time)
    denied = Mock(side_effect=AssertionError)
    monkeypatch.setattr(cli, "_terminal", denied)
    monkeypatch.setattr(cli, "_witness", denied)
    monkeypatch.setattr(cli, "_identity", denied)
    result = cli.run(["--next"])
    assert result["recommendation"] == plan
    assert result["covers_at"] is (plan == "covered")
    assert result["next_at"] == next_time.astimezone().isoformat()
    assert "never-echo" not in str(result)
    assert isinstance(cli.HTTPConnection, Mock)
    cli.HTTPConnection.assert_called_once_with("127.0.0.1", 5173, timeout=2)
    connection.request.assert_called_once_with("GET", "/api/v1/workbench/overview")
    connection.close.assert_called_once()
    assert file.read_bytes() == prior and len(list(file.parent.iterdir())) == 1
    denied.assert_not_called()


@pytest.mark.parametrize("kind", ["covered", "too_early", "unknown", "expired_too_early"])
def test_default_avoids_unnecessary_renewal(
    file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], kind: str
) -> None:
    if kind == "expired_too_early":
        file.write_bytes(evidence(datetime.now(UTC) - timedelta(days=1)))
    prior = file.read_bytes()
    hours = 1 if kind == "covered" else 36
    connection = _schedule(monkeypatch, datetime.now(UTC) + timedelta(hours=hours))
    if kind == "unknown":
        connection.request.side_effect = TimeoutError("never-echo-this")
    monkeypatch.setattr(cli, "_terminal", lambda: None)
    denied = Mock(side_effect=AssertionError)
    monkeypatch.setattr(cli, "_identity", denied)
    monkeypatch.setattr(cli, "_witness", denied)
    monkeypatch.setattr(cli.getpass, "getpass", lambda p: "")
    result = cli.run(["--assist"])
    assert result["recommendation"] == kind.removeprefix("expired_")
    assert not result["updated"]
    assert file.read_bytes() == prior and len(list(file.parent.iterdir())) == 1
    denied.assert_not_called()
    log = capsys.readouterr().err
    assert "never-echo" not in log and "更新完成" not in log


@pytest.mark.parametrize(
    "problem",
    ["redirect", "media", "naive", "stale", "missing", "active", "future", "size", "unlocked"],
)
def test_untrusted_schedule_never_approves_a_renewal(
    file: Path, monkeypatch: pytest.MonkeyPatch, problem: str
) -> None:
    prior = file.read_bytes()
    at = datetime.now(UTC)
    connection = _schedule(monkeypatch, at + timedelta(hours=1))
    response = connection.getresponse.return_value
    body = json.loads(response.read.return_value)
    session = body["data"]["session"]
    if problem == "redirect":
        response.status = 302
    elif problem == "media":
        response.getheader.return_value = "text/html"
    elif problem == "naive":
        session["next_eligible_at"] = "2026-12-21T23:00:00"
    elif problem == "stale":
        body["meta"]["as_of"] = (at - timedelta(seconds=60)).isoformat()
    elif problem == "missing":
        del session["next_eligible_at"]
    elif problem == "active":
        session["status"] = "in_progress"
    elif problem == "future":
        body["meta"]["as_of"] = (at + timedelta(minutes=1)).isoformat()
    elif problem == "size":
        body["data"]["private"] = "a" * 1100000
    elif problem == "unlocked":
        session["execution_locked"] = False
    response.read.return_value = json.dumps(body).encode()
    assert cli.main(["--next"]) == 1
    connection.close.assert_called_once()
    connection.request.assert_called_once()
    assert file.read_bytes() == prior


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS inode exchange")
@pytest.mark.parametrize("case", ["due", "manual_closed", "manual_unknown"])
def test_assist_still_requires_full_manual_identity_and_witness(
    file: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    file.write_bytes(evidence(datetime.now(UTC) - timedelta(days=1)))
    prior = file.read_bytes()
    hours = 36 if case == "manual_closed" else 1
    connection = _schedule(monkeypatch, datetime.now(UTC) + timedelta(hours=hours))
    if case == "manual_unknown":
        connection.request.side_effect = OSError()
    monkeypatch.setattr(cli, "_terminal", lambda: None)
    prompt = Mock(return_value="c")
    monkeypatch.setattr(cli.getpass, "getpass", prompt)
    witness = Mock(side_effect=lambda prior: datetime.now(UTC))
    monkeypatch.setattr(cli, "_witness", witness)

    async def identity() -> ChatgptAccount:
        return account()

    monkeypatch.setattr(cli, "_identity", identity)
    result = cli.run(["--assist"])
    assert result["updated"] is True
    assert prompt.call_count == int(case != "due")
    witness.assert_called_once()
    assert gate._confirmation()[0].account_fingerprint == cli.account_fingerprint(account())
    assert file.read_bytes() != prior


def test_advisory_does_not_lock_out_status_or_accept_a_concurrent_replacement(
    file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _schedule(monkeypatch, datetime.now(UTC) + timedelta(hours=36))
    monkeypatch.setattr(cli, "_terminal", lambda: None)
    denied = Mock(side_effect=AssertionError)
    monkeypatch.setattr(cli, "_witness", denied)
    prior = file.read_bytes()
    changed = evidence(datetime.now(UTC) - timedelta(hours=1))

    def choose(prompt: str) -> str:
        assert cli.run([])["status"] == "valid"
        assert file.read_bytes() == prior
        file.write_bytes(changed)
        return "c"

    monkeypatch.setattr(cli.getpass, "getpass", choose)
    assert cli.main(["--assist"]) == 2
    assert file.read_bytes() == changed
    denied.assert_not_called()


def test_coverage_boundary_and_noninteractive_safety(
    file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    record, _ = gate._confirmation()
    now = datetime.now(UTC)
    assert cli._recommendation(record, record.valid_until, now) == "due"
    assert cli._recommendation(record, now + timedelta(hours=12), now) == "too_early"
    denied = Mock(side_effect=AssertionError)
    monkeypatch.setattr(cli, "HTTPConnection", denied)
    monkeypatch.setattr(os, "isatty", lambda fd: False)
    assert cli.main(["--assist"]) == 2
    assert cli.main(["--next", "--confirm"]) == 2
    assert cli.main([]) == 0
    assert cli.main(["--at", record.valid_until.isoformat()]) == 1
    denied.assert_not_called()


_GRANT = ["--bind-standing", "a" * 40, "--accept-unobservable-change"]


@pytest.fixture
def host(file: Path, monkeypatch: pytest.MonkeyPatch) -> EngineSettings:
    settings = EngineSettings.model_construct(
        environment=Environment.DEVELOPMENT,
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        openai_extraction_model=runtime.ASTRA_MODEL,
        openai_reasoning_model=runtime.ASTRA_MODEL,
        agent_paper_formal_model_config_id=uuid4(),
        agent_paper_account_id=uuid4(),
        agent_paper_candidate_batch_id=uuid4(),
        agent_daily_budget_usd=Decimal("43"),
        agent_paper_manual_enabled=True,
        agent_paper_cycle_enabled=True,
        database_url=None,
    )
    monkeypatch.setattr(cli, "_host_settings", lambda revision: settings)
    monkeypatch.setattr(cli, "_identity", AsyncMock(return_value=account()))
    monkeypatch.setattr(cli, "_witness", Mock(side_effect=AssertionError))
    return settings


@pytest.mark.skipif(sys.platform != "darwin", reason="Atomic rename swap requires macOS")
def test_standing_opt_in_preserves_observation_and_never_prompts(
    file: Path,
    host: EngineSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = file.read_bytes()
    prior = gate.parse_record(original)
    assert cli.main(_GRANT) == 0
    current, _ = gate._confirmation()
    assert current.standing and current.authorized_at is not None
    assert current.observed_at == prior.observed_at and current.valid_until == prior.valid_until
    assert current.business_fingerprint == gate.business_fingerprint(host)
    assert current.account_fingerprint == prior.account_fingerprint
    (backup,) = file.parent.glob("before-*.json")
    assert backup.read_bytes() == original and backup.stat().st_mode & 0o777 == 0o600
    assert b"example.invalid" not in file.read_bytes()
    future = datetime.now(UTC) + timedelta(days=60)
    monkeypatch.setattr(cli, "_terminal", lambda: None)
    monkeypatch.setattr(cli, "_next_slot", lambda: future)
    monkeypatch.setattr(cli, "_choose_update", Mock(side_effect=AssertionError))
    monkeypatch.setattr(cli, "_identity", Mock(side_effect=AssertionError))
    assert cli.main(["--confirm"]) == 2
    assert cli.main(_GRANT) == 2
    for args in (["--assist"], ["--next"], ["--at", future.isoformat()]):
        report = cli.run(args)
        assert report["mode"] == "until_revoked" and report["valid_until"] is None
        assert report["covers_at"] and not report["switch_rechecked"]
        assert prior.account_fingerprint not in str(report)
    assert cli.main(["--at", prior.observed_at.isoformat()]) == 1
    assert current == gate._confirmation()[0]


@pytest.mark.parametrize(
    "change",
    [
        "no_consent",
        "consent_only",
        "expired",
        "plan",
        "account",
        "drift",
        "broken_identity",
        "backup",
    ],
)
def test_standing_refuses_unsafe_conversion(
    file: Path, host: EngineSettings, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    args = _GRANT
    if change == "no_consent":
        args = args[:2]
    elif change == "consent_only":
        args = args[2:]
    elif change == "expired":
        file.write_bytes(evidence(datetime.now(UTC) - timedelta(days=1)))
        monkeypatch.setattr(cli, "_identity", Mock(side_effect=AssertionError))
    elif change == "plan":
        monkeypatch.setattr(cli, "_identity", AsyncMock(return_value=account(plan="plus")))
    elif change == "account":
        monkeypatch.setattr(
            cli, "_identity", AsyncMock(return_value=account("other@example.invalid"))
        )
    elif change == "drift":
        monkeypatch.setattr(
            cli,
            "_host_settings",
            Mock(side_effect=[host, host.model_copy(update={"agent_paper_account_id": uuid4()})]),
        )
    elif change == "broken_identity":
        monkeypatch.setattr(cli, "_identity", AsyncMock(side_effect=RuntimeError))
    elif change == "backup":
        monkeypatch.setattr(cli, "_save", Mock(side_effect=OSError))
    before = file.read_bytes()
    assert cli.main(args) == 2
    assert file.read_bytes() == before and list(file.parent.iterdir()) == [file]


@pytest.mark.skipif(sys.platform != "darwin", reason="Atomic rename swap requires macOS")
@pytest.mark.parametrize("mode", ["revoke", "restore", "restore_expired", "interrupted"])
def test_retired_authority_cannot_be_restored_by_replaying_backups(
    file: Path, host: EngineSettings, mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if mode == "restore_expired":
        observed = datetime.now(UTC) - timedelta(days=8)
        original = evidence(observed)
        standing = gate.authorize_standing(
            gate.parse_record(original),
            host,
            account(),
            authorized_at=observed + timedelta(minutes=5),
            accept_unobservable_change=True,
        )
        file.write_bytes(gate._encode(standing))
    else:
        original = file.read_bytes()
        assert cli.main(_GRANT) == 0
    bound = file.read_bytes()
    grant = gate._confirmation()[0]
    monkeypatch.setattr(cli, "_identity", Mock(side_effect=AssertionError))
    if mode == "interrupted":
        monkeypatch.setattr(cli, "_swap", Mock(side_effect=OSError))
        assert cli.main(["--revoke-standing"]) == 2
    elif mode == "revoke":
        assert cli.main(["--revoke-standing"]) == 0
        assert cli.run([])["status"] == "revoked"
        assert cli.main(["--restore-12h"]) == 2
    else:
        assert cli.main(["--restore-12h"]) == 0
        assert file.read_bytes() == original
        assert cli.main([]) == (1 if mode == "restore_expired" else 0)
    marker = gate.retirement_path(grant, revoke=not mode.startswith("restore"))
    assert marker.read_bytes() == b"retired\n"
    with pytest.raises(FileExistsError):
        cli._retire(grant, revoke=not mode.startswith("restore"))
    for backup in (bound, original):
        file.write_bytes(backup)
        if mode == "restore" and backup == original:
            assert not gate._confirmation()[0].standing
            continue
        with pytest.raises(ValueError, match="NO_RELOAD"):
            gate._confirmation()


@pytest.mark.skipif(sys.platform != "darwin", reason="Atomic rename swap requires macOS")
def test_revoke_and_submit_are_mutually_exclusive(file: Path, host: EngineSettings) -> None:
    assert cli.main(_GRANT) == 0
    prior = gate._confirmation()
    with gate.sending():
        assert cli.main(["--revoke-standing"]) == 2
        assert gate._confirmation() == prior
    with (
        cli._directory(file, write=True),
        pytest.raises(ValueError, match="NO_RELOAD"),
        gate.sending(),
    ):
        pytest.fail("read lock admitted during an exclusive update")
    assert cli.main(["--revoke-standing"]) == 0
    with gate.sending(), pytest.raises(ValueError, match="NO_RELOAD"):
        gate._confirmation()
