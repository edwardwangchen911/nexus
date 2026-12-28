"""The SDK is not an alternate retry path for a failed Responses request."""

import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from nexus.agents import astra_sdk_runtime as runtime
from nexus.agents import codex_sdk as sdk
from nexus.settings import AgentRuntimeMode
from openai_codex.generated.v2_all import GetAccountRateLimitsResponse


def _entitled(**updates):
    bucket = {
        "limitId": "codex",
        "primary": {
            "usedPercent": 25,
            "resetsAt": int(time.time()) + 120,
            "windowDurationMins": 300,
        },
        "planType": "pro",
    } | updates
    return GetAccountRateLimitsResponse.model_validate(
        {"rateLimits": bucket, "rateLimitsByLimitId": {"codex": bucket}}
    )


@pytest.mark.parametrize(
    "changed",
    [
        {"primary": None},
        {"planType": "free"},
        {"spendControlReached": True},
        {"limitId": "elsewhere"},
        {"primary": {"usedPercent": 100, "resetsAt": 2**32, "windowDurationMins": 300}},
        {"secondary": {"usedPercent": 91, "resetsAt": 2**32, "windowDurationMins": 10080}},
        {"secondary": {"usedPercent": 1, "resetsAt": 100, "windowDurationMins": 300}},
    ],
)
def test_read_allowance_cannot_borrow_a_different_window(changed):
    with pytest.raises(ValueError, match="ASTRA_SUBSCRIPTION_UNCONFIRMED"):
        runtime._validate_limits(_entitled(**changed), plan="pro", now=time.time())


def test_missing_or_inconsistent_bucket_is_not_a_grant():
    for buckets in ({}, {"codex": {"limitId": "codex"}}):
        with pytest.raises(ValueError):
            runtime._validate_limits(
                _entitled().model_copy(update={"rate_limits_by_limit_id": buckets}),
                plan="pro",
                now=time.time(),
            )


def _confirmation():
    at = datetime.now(UTC)
    return runtime.NoReloadConfirmation(at - timedelta(seconds=1), at + timedelta(hours=1), True)


def _settings():
    return SimpleNamespace(
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        openai_reasoning_model=runtime.ASTRA_MODEL,
        openai_extraction_model=runtime.ASTRA_MODEL,
        agent_paper_formal_model_config_id=uuid4(),
    )


def test_readback_and_budget_do_not_grant_access_or_construct_usd_cost():
    settings = _settings()
    proof = runtime._validate_limits(_entitled(), plan="pro", now=time.time())
    with pytest.raises(ValueError, match="NO_RELOAD"):
        runtime.require_included_subscription(settings, datetime.now(UTC))
    with runtime.no_reload_scope(_confirmation()):
        with pytest.raises(ValueError, match="SUBSCRIPTION"):
            runtime.require_included_subscription(settings, datetime.now(UTC))
        with runtime.subscription_scope(proof):
            assert len(runtime.require_included_subscription(settings, datetime.now(UTC))) == 64
            settings.agent_runtime_mode = AgentRuntimeMode.FIXTURE
            with pytest.raises(ValueError):
                runtime.require_included_subscription(settings, datetime.now(UTC))
    with pytest.raises(ValueError):
        runtime.require_no_reload()


@pytest.mark.parametrize(
    ("start", "end", "disabled"),
    [(1, 60, True), (-60, -1, True), (-10, 60, False), (-5, 12 * 3600, True)],
)
def test_expired_future_enabled_or_unbounded_reload(start, end, disabled):
    now = datetime.now(UTC)
    check = runtime.NoReloadConfirmation(
        now + timedelta(seconds=start), now + timedelta(seconds=end), disabled
    )
    with pytest.raises(ValueError, match="NO_RELOAD"):
        check.validate(now.timestamp())


@pytest.mark.asyncio
async def test_one_grant_per_fence_and_recheck_after_lock():
    events = []

    @asynccontextmanager
    async def gate():
        events.append("locked")
        try:
            yield
        finally:
            events.append("released")

    proof = runtime._validate_limits(_entitled(), plan="pro", now=time.time())
    with runtime.no_reload_scope(_confirmation()):
        with pytest.raises(ValueError, match="SEND_UNCONFIRMED"):
            async with runtime.authorized_turn(proof):
                pytest.fail()
        with runtime.send_fence(gate):
            async with runtime.authorized_turn(proof):
                events.append("one")
            with pytest.raises(ValueError, match="ALREADY_GRANTED"):
                async with runtime.authorized_turn(proof):
                    pytest.fail()
        with runtime.send_fence(gate), pytest.raises(ValueError, match="SUBSCRIPTION"):
            async with runtime.authorized_turn(
                runtime._Allowance(time.time() - 10, time.time() - 1, time.monotonic() - 1)
            ):
                pytest.fail()
    assert events == ["locked", "one", "released", "locked", "released"]


@pytest.mark.parametrize(
    "bad",
    [
        ("error", {}),
        ("model/rerouted", {}),
        ("turn/started", {"turn": {"id": "second"}}),
        ("thread/tokenUsage/updated", {"turnId": "alternate"}),
        ("item/started", {"item": {"type": "commandExecution"}}),
        ("thread/compacted", {}),
        ("turn/completed", {"turn": {"id": "first", "status": "failed"}}),
        ("turn/started", None),
    ],
)
def test_no_retry_no_tools_one_matching_terminal(bad):
    proof = runtime.TurnProof()
    proof.record("turn/started", {"turn": {"id": "first"}})
    proof.record("thread/tokenUsage/updated", {"turnId": "first"})
    proof.record("turn/completed", {"turn": {"id": "first", "status": "completed"}})
    proof.require_terminal()
    proof.record(*bad)
    with pytest.raises(ValueError, match="TURN_UNCONFIRMED"):
        proof.require_terminal()


def test_missing_usage_or_terminal_is_unknown():
    for proof in (
        runtime.TurnProof(started=1, completed=1),
        runtime.TurnProof(started=1, usage_seen=True),
    ):
        with pytest.raises(ValueError, match="TURN_UNCONFIRMED"):
            proof.require_terminal()


def test_no_user_settings_or_project_instructions_loaded(tmp_path, monkeypatch):
    original = tmp_path / "original"
    original.mkdir()
    monkeypatch.setenv("CODEX_HOME", str(original))
    (original / "AGENTS.md").write_text("unrelated instructions")
    isolated = tmp_path / "private"
    isolated.mkdir(mode=0o700)
    home = runtime.isolate_home(isolated)
    assert list(home.iterdir()) == []
    monkeypatch.setattr(runtime, "verified_runtime", lambda: tmp_path / "simulated")
    args = sdk.sdk_config(
        tmp_path, sdk_model=runtime.ASTRA_MODEL, isolated_home=home
    ).launch_args_override
    assert f"CODEX_HOME={home}" in args
    assert f"CODEX_HOME={original}" not in args
    assert "features.view_image=false" in args and "tools.view_image=false" not in args
    assert 'model_reasoning_effort="medium"' in args
    assert all(
        f"model_providers.nexus_openai.{key}_max_retries=0" in args for key in ("stream", "request")
    )


@pytest.mark.asyncio
async def test_no_unbounded_standalone_invocation():
    with pytest.raises(ValueError, match="ASTRA_SDK_BOUNDS_REQUIRED"):
        await sdk.invoke_codex({}, sdk_model=runtime.ASTRA_MODEL)
    with pytest.raises(ValueError, match="ASTRA_SDK_BOUNDS_REQUIRED"):
        await sdk.invoke_codex_portfolio({}, sdk_model=runtime.ASTRA_MODEL)
    with pytest.raises(ValueError, match="ASTRA_SDK_BOUNDS_INVALID"):
        await sdk.invoke_codex({}, sdk_output_remaining=3)
    with pytest.raises(ValueError):
        sdk.codex_input_allowance("{}", {}, sdk_model="other")


@pytest.mark.parametrize(
    "fault",
    [
        "valid",
        "changed",
        "not_executable",
        "symlink",
        "hardlink",
        "writable",
        "stale",
        "unsafe_directory",
        "absent",
    ],
)
def test_desktop_update_cannot_replace_the_frozen_astra_cli(tmp_path, monkeypatch, fault):
    import hashlib
    import os

    trusted = b"original pinned cli"
    expected = hashlib.sha256(trusted).hexdigest()
    base = tmp_path.resolve()
    current = base / "codex"
    current.write_bytes(b"upgraded cli" if fault == "valid" else trusted)
    current.chmod(0o500)
    root = base / "astra-runtime" / expected
    monkeypatch.setattr(runtime, "_ARCHIVE", root)
    monkeypatch.setattr(runtime, "_RUNTIME", current)
    monkeypatch.setattr(runtime, "RUNTIME_SHA256", expected)
    monkeypatch.setattr(runtime, "sdk_astra_config", lambda: {"runtime_sha256": expected})
    monkeypatch.setattr(runtime, "version", lambda _: "0.147.0")
    if fault == "absent":
        assert runtime.verified_runtime() == current
        return
    root.parent.mkdir(mode=0o700)
    path = root / "CodexCLI.app/Contents/MacOS/codex"
    path.parent.mkdir(parents=True)
    if fault == "symlink":
        path.symlink_to(current)
    elif fault == "hardlink":
        os.link(current, path)
    elif fault != "stale":
        path.write_bytes(b"other" if fault == "changed" else trusted)
        path.chmod({"not_executable": 0o400, "writable": 0o700}.get(fault, 0o500))
    if fault == "unsafe_directory":
        root.parent.chmod(0o777)
    if fault == "valid":
        assert runtime.verified_runtime() == path
    else:
        with pytest.raises(ValueError, match="ASTRA_SDK_RUNTIME_UNCONFIRMED"):
            runtime.verified_runtime()
