"""Subscription proof is a short-lived read, never a research or renewal request."""

import asyncio
import json
import os
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any
from uuid import UUID, uuid4

import pytest
from nexus.agents import astra_sdk_runtime as runtime
from nexus.agents import codex_sdk as sdk
from nexus.agents.astra_sdk_identity import account_fingerprint
from nexus.ops import astra_subscription as gate
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment
from openai_codex.generated.v2_all import ChatgptAccount


def _settings() -> EngineSettings:
    return EngineSettings.model_construct(
        environment=Environment.DEVELOPMENT,
        database_url="postgresql+asyncpg://127.0.0.1/demo",
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        provider_jobs_enabled=False,
        openai_api_key=None,
        openai_extraction_model=runtime.ASTRA_MODEL,
        openai_reasoning_model=runtime.ASTRA_MODEL,
        agent_paper_formal_model_config_id=uuid4(),
        agent_daily_budget_usd=Decimal("43"),
    )


def _account(address: str = "pilot@example.invalid", plan: str = "pro") -> ChatgptAccount:
    return ChatgptAccount.model_validate({"email": address, "planType": plan, "type": "chatgpt"})


def _confirmation(offset: int = -5) -> bytes:
    at = datetime.now(UTC) + timedelta(seconds=offset)
    return gate.confirmation_bytes(
        _account(), observed_at=at, valid_until=at + timedelta(hours=12), disabled=True
    )


@pytest.fixture
def record(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    runtime.invalidate_allowance()
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "empty"))
    monkeypatch.setattr(runtime, "verified_runtime", lambda: tmp_path / "fake")
    monkeypatch.setattr(sdk, "runtime_environment", lambda: {})
    path = tmp_path.resolve() / "private" / "check.json"
    path.parent.mkdir(mode=0o700)
    monkeypatch.setattr(gate, "confirmation_path", lambda: path)
    path.write_bytes(_confirmation())
    path.chmod(0o600)
    return path


@pytest.mark.parametrize(
    "change",
    [
        {"environment": Environment.PRODUCTION},
        {"environment": Environment.TEST},
        {"database_url": "postgresql+asyncpg://localhost/demo?host=elsewhere"},
        {"database_url": "postgresql+asyncpg://remote/demo"},
        {"database_url": "malformed"},
        {"agent_runtime_mode": AgentRuntimeMode.RESPONSES},
        {"provider_jobs_enabled": True},
        {"openai_api_key": object()},
        {"openai_extraction_model": "other"},
        {"openai_reasoning_model": "other"},
        {"agent_paper_formal_model_config_id": UUID(int=0)},
        {"agent_paper_formal_model_config_id": None},
        {"agent_daily_budget_usd": Decimal("43.01")},
    ],
)
def test_local_profile_only(change: dict[str, object]) -> None:
    assert gate.sdk_configured(_settings())
    assert not gate.sdk_configured(_settings().model_copy(update=change))


def test_confirmation_is_private_bounded_and_manual() -> None:
    account = _account()
    assert account_fingerprint(account) != account_fingerprint(_account(plan="plus"))
    assert account_fingerprint(account) != account_fingerprint(_account("other@example.invalid"))
    for invalid in (_account(""), _account(plan="free")):
        with pytest.raises(ValueError, match="NO_RELOAD"):
            account_fingerprint(invalid)
    assert b"pilot@example.invalid" not in _confirmation()
    now = datetime.now(UTC)
    for disabled, at, end in (
        (False, now, now + timedelta(hours=1)),
        (True, now, now),
        (True, now, now + timedelta(hours=12, microseconds=1)),
        (True, now.replace(tzinfo=None), now + timedelta(hours=1)),
    ):
        with pytest.raises(ValueError, match="NO_RELOAD"):
            gate.confirmation_bytes(account, observed_at=at, valid_until=end, disabled=disabled)


class _Client:
    """A narrow offline transport with no turn, message or token-refresh implementation."""

    def __init__(self) -> None:
        self.events: list[str] = []
        self.login = _account()
        self.used = 10
        self.reset = int(time.time()) + 600
        self.fail = ""
        self.busy = asyncio.Event()
        sync = NS(_proc=NS(poll=lambda: 0), _coerce_notification=lambda *a: None)
        self._client = NS(_sync=sync, request=self.request, thread_start=self.thread_start)

    async def account(self, *, refresh_token: bool) -> NS:
        assert refresh_token is False
        self.events.append("account")
        if self.fail == "hang":
            self.busy.set()
            await asyncio.Event().wait()
        return NS(account=NS(root=self.login))

    async def request(self, method: str, params: Any, *, response_model: Any) -> Any:
        self.events.append(method)
        if method == "config/read":
            assert params == {"includeLayers": False}
            profile = {
                "wire_api": "responses",
                "requires_openai_auth": True,
                "supports_websockets": False,
                "request_max_retries": 0,
                "stream_max_retries": 0,
            }
            return NS(
                config=NS(
                    model_provider="nexus_openai",
                    model_reasoning_effort="medium",
                    model_extra={
                        "model_providers": {"nexus_openai": profile},
                        "mcp_servers": {"external": {}},
                    },
                    forced_login_method=NS(value="chatgpt"),
                    service_tier="standard",
                )
            )
        assert method == "account/rateLimits/read" and params is None
        bucket = {
            "limitId": "codex",
            "planType": "pro",
            "primary": {
                "usedPercent": self.used,
                "resetsAt": self.reset,
                "windowDurationMins": 300,
            },
        }
        return response_model.model_validate(
            {"rateLimits": bucket, "rateLimitsByLimitId": {"codex": bucket}}
        )

    async def thread_start(self, params: dict[str, Any]) -> NS:
        self.events.append("thread/start")
        assert params["allowProviderModelFallback"] is False
        assert params["ephemeral"] is True
        assert params["config"]["mcp_servers"]["external"]["enabled"] is False
        assert params["sandbox"] == "read-only"
        self.work = Path(params["cwd"])
        assert self.work.is_dir() and list(self.work.iterdir()) == []
        return NS(
            model="other" if self.fail == "model" else params["model"],
            model_provider=params["modelProvider"],
            reasoning_effort="medium",
            approval_policy=NS(root=runtime.AskForApprovalValue.never),
            service_tier=None,
            sandbox=NS(root=NS(type="readOnly")),
            instruction_sources=[],
            thread=NS(turns=[], id="dummy"),
        )

    async def close(self) -> None:
        self.events.append("close")
        if self.fail == "close":
            raise RuntimeError(self.login.email)
        if self.fail == "unexpected":
            self._client._sync._coerce_notification("turn/started", {"turn": {"id": "bad"}})
        if self.fail == "replaced":
            path = gate.confirmation_path()
            newer = path.with_suffix(".new")
            newer.write_bytes(path.read_bytes())
            newer.chmod(0o600)
            newer.replace(path)


@pytest.fixture
def client(record: Path, monkeypatch: pytest.MonkeyPatch) -> _Client:
    fake = _Client()
    monkeypatch.setattr(sdk, "AsyncCodex", lambda config: fake)
    return fake


@pytest.mark.asyncio
async def test_offline_guard_precedes_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gate, "confirmation_path", lambda: pytest.fail("read private state"))
    monkeypatch.setattr(runtime, "isolate_home", lambda path: pytest.fail("read login"))
    with pytest.raises(ValueError, match="SUBSCRIPTION"):
        await gate.refresh_subscription(_settings())


@pytest.mark.parametrize("short", [True, False])
@pytest.mark.asyncio
async def test_checked_metadata_only_in_current_task(
    client: _Client, record: Path, short: bool
) -> None:
    if short:
        client.reset = int(time.time()) + 60
    initial = record.read_bytes()
    settings = _settings()
    await gate.refresh_subscription(settings)
    assert client.events == [
        "account",
        "config/read",
        "thread/start",
        "account/rateLimits/read",
        "close",
    ]
    assert not client.work.parent.exists()
    assert record.read_bytes() == initial
    assert "pilot@example.invalid" not in repr(runtime.require_no_reload())
    proof = runtime._ALLOWANCE.get()
    assert proof and proof.expires_at == min(client.reset, proof.checked_at + 300)
    assert len(runtime.require_included_subscription(settings, datetime.now(UTC))) == 64
    client.used = 90
    with pytest.raises(ValueError, match="SUBSCRIPTION"):
        await gate.refresh_subscription(settings)
    assert runtime._ALLOWANCE.get() is None
    with pytest.raises(ValueError, match="NO_RELOAD"):
        runtime.require_no_reload()


@pytest.mark.asyncio
@pytest.mark.parametrize("fail", ["close", "unexpected", "model", "replaced", "account", "hang"])
async def test_fail_closed_and_cleaned_up(
    client: _Client, monkeypatch: pytest.MonkeyPatch, fail: str
) -> None:
    client.fail = fail
    if fail == "account":
        client.login = _account("changed@example.invalid")
    if fail == "hang":
        monkeypatch.setattr(gate, "_READ_TIMEOUT", 0.01)
    with pytest.raises(ValueError, match="UNCONFIRMED") as exc:
        await gate.refresh_subscription(_settings())
    assert "@example.invalid" not in str(exc.value)
    assert exc.value.__context__ is None
    assert client.events[-1] == "close"
    if fail in {"hang", "account"}:
        assert client.events == ["account", "close"]
    assert runtime._ALLOWANCE.get() is None


@pytest.mark.asyncio
async def test_cancellation_waits_for_client_close(client: _Client) -> None:
    client.fail = "hang"
    task = asyncio.create_task(gate.refresh_subscription(_settings()))
    await asyncio.wait_for(client.busy.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert client.events == ["account", "close"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "dir_mode",
        "mode",
        "symlink",
        "hardlink",
        "size",
        "checksum",
        "future",
        "expired",
        "runtime",
        "profile",
        "model",
    ],
)
async def test_invalid_record_never_starts_sdk(
    client: _Client, record: Path, fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if fault == "missing":
        record.unlink()
    elif fault == "dir_mode":
        record.parent.chmod(0o750)
    elif fault == "mode":
        record.chmod(0o640)
    elif fault == "symlink":
        record.symlink_to(record.rename(record.with_suffix(".other")))
    elif fault == "hardlink":
        os.link(record, record.with_suffix(".other"))
    elif fault == "size":
        record.write_bytes(b"x" * 2049)
    elif fault == "checksum":
        data = json.loads(record.read_bytes())
        data["check"] = "0" * 64
        record.write_text(json.dumps(data))
    elif fault in {"future", "expired"}:
        record.write_bytes(_confirmation(3600 if fault == "future" else -86400))
    elif fault == "runtime":
        monkeypatch.setattr(runtime, "RUNTIME_SHA256", "0" * 64)
    elif fault == "profile":
        monkeypatch.setattr(gate, "sdk_astra_config_hash", lambda: "0" * 64)
    elif fault == "model":
        monkeypatch.setattr(gate, "SDK_ASTRA_MODEL", "other")
    with pytest.raises(ValueError, match="UNCONFIRMED"):
        await gate.refresh_subscription(_settings())
    assert not client.events


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change", ["unchanged", "missing", "permission", "invalid", "replaced", "renewed"]
)
async def test_send_rechecks_local_record_after_fence(
    client: _Client, record: Path, change: str
) -> None:
    await gate.refresh_subscription(_settings())
    proof = runtime._ALLOWANCE.get()
    assert proof is not None
    before = record.stat().st_ctime_ns
    events = client.events.copy()

    @asynccontextmanager
    async def fence() -> AsyncIterator[None]:
        # Simulate a change while waiting for the last send lock.
        if change == "missing":
            record.unlink()
        elif change == "permission":
            record.chmod(0o640)
        elif change == "invalid":
            record.write_bytes(b"pilot@example.invalid")
        elif change == "replaced":
            replacement = record.with_suffix(".new")
            replacement.write_bytes(record.read_bytes())
            replacement.chmod(0o600)
            replacement.replace(record)
        elif change == "renewed":
            record.write_bytes(_confirmation(-1))
        yield

    with runtime.send_fence(fence):
        if change == "unchanged":
            async with runtime.authorized_turn(proof):
                assert record.stat().st_ctime_ns == before
        else:
            with pytest.raises(ValueError, match="^ASTRA_NO_RELOAD_UNCONFIRMED$") as failure:
                async with runtime.authorized_turn(proof):
                    pytest.fail("revoked confirmation admitted")
            assert failure.value.__context__ is None
    assert client.events == events


@pytest.mark.asyncio
async def test_stage_refresh_only_near_expiry_and_never_after_revocation(
    client: _Client, record: Path
) -> None:
    settings = _settings()
    await gate.refresh_subscription(settings)
    initial = runtime._ALLOWANCE.get()
    assert initial
    await runtime.refresh_if_due(settings)
    assert runtime._ALLOWANCE.get() is initial
    assert client.events.count("account") == 1
    almost = runtime._Allowance(initial.checked_at, initial.checked_at + 10, initial.deadline)
    runtime._ALLOWANCE.set(almost)
    await runtime.refresh_if_due(settings)
    assert runtime._ALLOWANCE.get() is not almost
    assert client.events.count("account") == 2
    record.unlink()
    with pytest.raises(ValueError, match="NO_RELOAD"):
        await runtime.refresh_if_due(settings)
    assert client.events.count("account") == 2


def _standing(path: Path) -> EngineSettings:
    settings = _settings().model_copy(
        update={
            "agent_paper_account_id": uuid4(),
            "agent_paper_candidate_batch_id": uuid4(),
            "agent_paper_manual_enabled": True,
            "agent_paper_cycle_enabled": True,
        }
    )
    original = gate.parse_record(_confirmation(-86400 * 21))
    authorized = original.observed_at + timedelta(hours=1)
    bound = gate.authorize_standing(
        original, settings, _account(), authorized_at=authorized, accept_unobservable_change=True
    )
    path.write_bytes(gate._encode(bound))
    return settings


@pytest.mark.asyncio
async def test_standing_still_requires_live_login_and_fresh_limits(
    client: _Client, record: Path
) -> None:
    settings = _standing(record)
    grant = gate._confirmation()[0]
    assert grant.valid_until < datetime.now(UTC)
    await gate.refresh_subscription(
        settings.model_copy(update={"release_revision": "2" * 40, "database_url": None})
    )
    assert runtime.require_no_reload() == grant
    assert runtime.require_included_subscription(settings, datetime.now(UTC))
    client.used = 90
    with pytest.raises(ValueError, match="SUBSCRIPTION"):
        await gate.refresh_subscription(settings)
    client.login = _account("another@example.invalid")
    client.used = 10
    with pytest.raises(ValueError, match="NO_RELOAD"):
        await gate.refresh_subscription(settings)
    assert runtime._ALLOWANCE.get() is None


@pytest.mark.parametrize(
    "change",
    [
        {"agent_paper_account_id": uuid4()},
        {"agent_paper_candidate_batch_id": uuid4()},
        {"agent_paper_formal_model_config_id": uuid4()},
        {"agent_runtime_mode": AgentRuntimeMode.RESPONSES},
        {"portfolio_decision_runtime_mode": AgentRuntimeMode.RESPONSES},
        {"openai_reasoning_model": "other"},
        {"openai_extraction_model": "other"},
        {"agent_daily_budget_usd": Decimal("43.01")},
        {"agent_monitor_daily_sdk_call_limit": 12},
        {"market_provider": "alpaca"},
        {"agent_paper_cycle_enabled": False},
        {"agent_paper_manual_enabled": False},
        {"formal_budget_protection_enabled": True},
        {"provider_jobs_enabled": True},
    ],
)
@pytest.mark.asyncio
async def test_standing_is_bound_to_business_settings(
    client: _Client, record: Path, change: dict[str, object]
) -> None:
    settings = _standing(record)
    changed = settings.model_copy(update=change)
    await gate.refresh_subscription(settings)
    with pytest.raises(ValueError, match="NO_RELOAD"):
        runtime.require_included_subscription(changed, datetime.now(UTC))
    client.events.clear()
    with pytest.raises(ValueError, match="UNCONFIRMED"):
        await gate.refresh_subscription(changed)
    assert not client.events and runtime._ALLOWANCE.get() is None


@pytest.mark.parametrize("action", ["retire", "scope", "busy", "unchanged"])
@pytest.mark.asyncio
async def test_standing_before_send_rechecks_retirement_and_scope(
    client: _Client, record: Path, action: str
) -> None:
    import fcntl

    settings = _standing(record)
    await gate.refresh_subscription(settings)
    grant = gate._confirmation()[0]
    proof = runtime._ALLOWANCE.get()
    assert proof is not None
    events = client.events.copy()

    @asynccontextmanager
    async def fence() -> AsyncIterator[None]:
        fd = os.open(record.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            if action == "retire":
                marker = gate.retirement_path(grant, revoke=True)
                marker.parent.mkdir(mode=0o700)
                marker.touch(mode=0o600)
            if action == "scope":
                settings.agent_monitor_daily_sdk_call_limit += 1
            if action == "busy":
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield
            if action == "unchanged":
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(fd)

    with runtime.send_fence(fence):
        if action == "unchanged":
            async with runtime.authorized_turn(proof):
                other = os.open(record.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    with pytest.raises(BlockingIOError):
                        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
                finally:
                    os.close(other)
        else:
            with pytest.raises(ValueError, match="NO_RELOAD"):
                async with runtime.authorized_turn(proof):
                    pytest.fail("stale standing consent admitted")
    assert client.events == events


@pytest.mark.parametrize(
    "change", ["expired", "future", "risk", "missing", "retired", "profile", "version", "source"]
)
def test_invalid_standing_record_never_grants_access(
    record: Path, change: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib

    from nexus.persistence.models import paper

    settings = _standing(record)
    grant = gate._confirmation()[0]
    if change == "source":
        monkeypatch.setattr(paper, "PAPER_SCHWAB_DECISION_SOURCE_POLICY_ID", uuid4())
        with pytest.raises(ValueError, match="NO_RELOAD"):
            gate.verify_business(settings, grant)
        return
    body = json.loads(record.read_bytes())["record"]
    if change == "expired":
        body["authorized_at"] = body["valid_until"]
    if change == "future":
        body["observed_at"] = (datetime.now(UTC) + timedelta(days=1)).isoformat()
    if change == "risk":
        body["accepted_unobservable_change"] = False
    if change == "missing":
        del body["business"]
    if change == "retired":
        body["revoked_at"] = body["authorized_at"]
    if change == "profile":
        body["profile"] = "1" * 64
    if change == "version":
        body["schema"] = "nexus-astra-no-reload-v1"
    check = hashlib.sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    record.write_text(
        json.dumps({"check": check, "record": body}, sort_keys=True, separators=(",", ":")) + "\n"
    )
    with pytest.raises(ValueError, match="NO_RELOAD"):
        gate._confirmation()
