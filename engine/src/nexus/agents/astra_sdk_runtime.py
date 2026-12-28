"""Pinned Astra SDK transport. No login data or model prose is retained here."""

from __future__ import annotations

import hashlib
import os
import re
import stat
import time
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from importlib.metadata import version
from pathlib import Path
from typing import TYPE_CHECKING, Any

from openai_codex import AsyncCodex, AsyncThread
from openai_codex.generated.v2_all import (
    AskForApproval,
    AskForApprovalValue,
    ChatgptAccount,
    Config,
    GetAccountRateLimitsResponse,
    RateLimitSnapshot,
    SandboxMode,
    ThreadStartParams,
)

from nexus.agents.astra_sdk_profile import SDK_ASTRA_MODEL as ASTRA_MODEL
from nexus.agents.astra_sdk_profile import sdk_astra_config, sdk_astra_config_hash

if TYPE_CHECKING:
    from nexus.settings import EngineSettings

RUNTIME_SHA256 = "226621cc5defa64283db7e38f9dca4ce3a83fc0502101b30a6f17a95eef19991"
_RUNTIME = Path(
    "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex"
)
_ARCHIVE = Path.home() / "Library/Application Support/NEXUS/astra-runtime" / RUNTIME_SHA256
_PROVIDER = "nexus_openai"
_STANDARD = ("standard", "default", "auto", None)
_REJECTED = "ASTRA_SDK_RUNTIME_UNCONFIRMED"
_LIMIT = "ASTRA_SUBSCRIPTION_UNCONFIRMED"


def verified_runtime() -> Path:
    """Do not fall back to a different SDK binary on desktop updates."""
    if (
        version("openai-codex") != "0.147.0"
        or sdk_astra_config()["runtime_sha256"] != RUNTIME_SHA256
    ):
        raise ValueError(_REJECTED)
    try:
        # An app upgrade must neither change the model contract nor silently
        # select another CLI. The private copy has exactly the original digest.
        # Once provisioned, a malformed copy is a hard failure.
        path = _RUNTIME
        private = _ARCHIVE.parent
        try:
            private.lstat()
        except FileNotFoundError:
            pass
        else:
            path = _ARCHIVE / "CodexCLI.app/Contents/MacOS/codex"
            if path.resolve(strict=True) != path:
                raise ValueError(_REJECTED)
            for parent in (*path.parents[:4], private):
                meta = parent.lstat()
                if (
                    not stat.S_ISDIR(meta.st_mode)
                    or meta.st_uid != os.getuid()
                    or meta.st_mode & (0o077 if parent == private else 0o022)
                ):
                    raise ValueError(_REJECTED)
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
            before = os.fstat(f.fileno())
            if (
                not stat.S_ISREG(before.st_mode)
                or before.st_mode & 0o022
                or (
                    path != _RUNTIME
                    and (
                        before.st_uid != os.getuid()
                        or before.st_nlink != 1
                        or before.st_mode & 0o222
                    )
                )
                or not os.access(path, os.X_OK)
                or before.st_size > 512 * 1024**2
                or hashlib.file_digest(f, "sha256").hexdigest() != RUNTIME_SHA256
            ):
                raise ValueError(_REJECTED)
            after = path.lstat()
            if (
                not os.path.samestat(before, after)
                or before.st_mtime_ns != after.st_mtime_ns
                or before.st_ctime_ns != after.st_ctime_ns
            ):
                raise ValueError(_REJECTED)
    except (OSError, RuntimeError):
        raise ValueError(_REJECTED) from None
    return path


def isolate_home(root: Path) -> Path:
    """An empty private home outside the working directory, with the same login.

    The CLI, not the application, owns authentication. Link the existing login
    for this invocation only. Do not load global instructions, hooks or history.
    """
    origin = Path(os.environ.get("CODEX_HOME") or (Path.home() / ".codex"))
    source = origin / "auth.json"
    if root.stat().st_mode & 0o077 or root.stat().st_uid != os.getuid():
        raise ValueError(_REJECTED)
    home = root / "login"
    home.mkdir(mode=0o700)
    if source.is_file() and not source.is_symlink() and source.is_absolute():
        (home / "auth.json").symlink_to(source)
    return home


def validate_config(config: Config) -> None:
    provider = (config.model_extra or {}).get("model_providers", {}).get(_PROVIDER, {})
    if (
        config.model_provider != _PROVIDER
        or config.model_reasoning_effort != "medium"
        or getattr(config.forced_login_method, "value", None) != "chatgpt"
        or config.service_tier not in _STANDARD
        or provider.get("requires_openai_auth") is not True
        or provider.get("base_url") is not None
        or provider.get("supports_websockets") is not False
        or provider.get("request_max_retries") != 0
        or provider.get("stream_max_retries") != 0
        or provider.get("wire_api") != "responses"
    ):
        raise ValueError(_REJECTED)


@dataclass(frozen=True)
class _Allowance:
    checked_at: float
    expires_at: float
    deadline: float


_ALLOWANCE: ContextVar[_Allowance | None] = ContextVar("astra_subscription", default=None)


def _validate_limits(
    response: GetAccountRateLimitsResponse, *, plan: object, now: float
) -> _Allowance:
    """Use the included window only. Never request a reset, top-up or paid continuation."""
    bucket = response.rate_limits
    if response.rate_limits_by_limit_id is not None:
        raw = response.rate_limits_by_limit_id.get("codex")
        if raw is None or RateLimitSnapshot.model_validate(raw) != bucket:
            raise ValueError(_LIMIT)
    if (
        bucket.limit_id != "codex"
        or bucket.plan_type != plan
        or plan not in ("plus", "pro")
        or bucket.spend_control_reached is True
        or bucket.rate_limit_reached_type is not None
        or bucket.primary is None
    ):
        raise ValueError(_LIMIT)
    # The service may return just one window. Require headroom on every
    # advertised window, independent of any extra credits on the account.
    expires = now + 300
    for window in (bucket.primary, bucket.secondary):
        if window is None:
            continue
        if (
            not 0 <= window.used_percent < 90
            or window.resets_at is None
            or window.resets_at <= now
            or not window.window_duration_mins
            or window.window_duration_mins < 0
        ):
            raise ValueError(_LIMIT)
        expires = min(expires, window.resets_at)
    return _Allowance(now, expires, time.monotonic() + expires - now)


async def read_allowance(
    client: AsyncCodex, plan: object, *, account: ChatgptAccount | None = None
) -> _Allowance:
    if account is not None:
        from nexus.agents.astra_sdk_identity import account_fingerprint

        if account_fingerprint(account) != require_no_reload().account_fingerprint:
            raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")
    response = await client._client.request(
        "account/rateLimits/read", None, response_model=GetAccountRateLimitsResponse
    )
    return _validate_limits(response, plan=plan, now=time.time())


@contextmanager
def subscription_scope(proof: _Allowance) -> Iterator[None]:
    token = _ALLOWANCE.set(proof)
    try:
        yield
    finally:
        _ALLOWANCE.reset(token)


@dataclass(frozen=True)
class NoReloadConfirmation:
    """Original operator observation plus optional consent to trust it until revoked."""

    observed_at: datetime
    valid_until: datetime  # Original observation expiry, even after a standing grant.
    disabled: bool
    account_fingerprint: str = field(default="", repr=False)
    authorized_at: datetime | None = None
    business_fingerprint: str = field(default="", repr=False)
    revoked_at: datetime | None = None

    @property
    def standing(self) -> bool:
        return self.authorized_at is not None and self.revoked_at is None

    def validate_record(self) -> None:
        if (
            self.disabled is not True
            or self.observed_at.utcoffset() is None
            or self.valid_until.utcoffset() is None
            or not 0 < self.valid_until.timestamp() - self.observed_at.timestamp() <= 12 * 3600
        ):
            raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")
        if self.authorized_at is None:
            if self.business_fingerprint != "" or self.revoked_at is not None:
                raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")
        elif (
            self.authorized_at.utcoffset() is None
            or not self.observed_at <= self.authorized_at < self.valid_until
            or not re.fullmatch("[0-9a-f]{64}", self.business_fingerprint)
            or not re.fullmatch("[0-9a-f]{64}", self.account_fingerprint)
            or (
                self.revoked_at is not None
                and (self.revoked_at.utcoffset() is None or self.revoked_at < self.authorized_at)
            )
        ):
            raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")

    def covers(self, instant: float) -> bool:
        if self.authorized_at is not None:
            return self.standing and self.authorized_at.timestamp() <= instant
        return self.observed_at.timestamp() <= instant < self.valid_until.timestamp()

    def validate(self, now: float) -> None:
        self.validate_record()
        if not self.covers(now):
            raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")


_NO_RELOAD: ContextVar[NoReloadConfirmation | None] = ContextVar("astra_no_reload", default=None)
_VERIFY_SOURCE: ContextVar[Callable[[], None] | None] = ContextVar(
    "astra_verify_no_reload", default=None
)
type _Fence = Callable[[], AbstractAsyncContextManager[None]]
_FENCE: ContextVar[_Fence | None] = ContextVar("astra_send_fence", default=None)


@contextmanager
def no_reload_scope(confirmation: NoReloadConfirmation) -> Iterator[None]:
    confirmation.validate(time.time())
    token = _NO_RELOAD.set(confirmation)
    try:
        yield
    finally:
        _NO_RELOAD.reset(token)


def invalidate_allowance() -> None:
    _ALLOWANCE.set(None)
    _NO_RELOAD.set(None)
    _VERIFY_SOURCE.set(None)


def activate_allowance(
    proof: _Allowance, confirmation: NoReloadConfirmation, *, verify: Callable[[], None]
) -> None:
    invalidate_allowance()
    now = time.time()
    confirmation.validate(now)
    if (
        not confirmation.account_fingerprint
        or not proof.checked_at <= now < proof.expires_at
        or time.monotonic() >= proof.deadline
    ):
        raise ValueError(_LIMIT)
    _ALLOWANCE.set(proof)
    _NO_RELOAD.set(confirmation)
    _VERIFY_SOURCE.set(verify)


def require_no_reload() -> NoReloadConfirmation:
    confirmation = _NO_RELOAD.get()
    if confirmation is None:
        raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")
    confirmation.validate(time.time())
    return confirmation


@contextmanager
def send_fence(factory: _Fence) -> Iterator[None]:
    if _FENCE.get() is not None:
        raise ValueError("ASTRA_SEND_ALREADY_SCOPED")
    claimed = False

    def once() -> AbstractAsyncContextManager[None]:
        nonlocal claimed
        if claimed:
            raise ValueError("ASTRA_SEND_ALREADY_GRANTED")
        claimed = True
        return factory()

    token = _FENCE.set(once)
    try:
        yield
    finally:
        _FENCE.reset(token)


@asynccontextmanager
async def authorized_turn(proof: _Allowance) -> AsyncIterator[None]:
    fence = _FENCE.get()
    if fence is None:
        raise ValueError("ASTRA_SEND_UNCONFIRMED")
    from nexus.ops.astra_subscription import sending

    initial = require_no_reload()
    with subscription_scope(proof):
        async with fence():
            verify = _VERIFY_SOURCE.get()
            if verify is None and initial.standing:
                raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")
            # A revocation completed before this lock denies the turn. Keep
            # the shared file lock through submission and cancellation cleanup.
            with sending() if verify is not None else nullcontext():
                if verify is not None:
                    verify()
                if require_no_reload() != initial:
                    raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")
                if (
                    not proof.checked_at <= time.time() < proof.expires_at
                    or time.monotonic() >= proof.deadline
                ):
                    raise ValueError(_LIMIT)
                yield


async def refresh_if_due(settings: EngineSettings) -> None:
    """Renew only a previously verified local binding between stages, outside locks."""
    verify = _VERIFY_SOURCE.get()
    proof = _ALLOWANCE.get()
    if verify is None or proof is None:
        # No local grant. Admission itself still rejects missing proof.
        return
    confirmation = require_no_reload()
    verify()
    if proof.expires_at - time.time() > 20 and proof.deadline - time.monotonic() > 20:
        return
    from nexus.ops.astra_subscription import refresh_subscription

    try:
        await refresh_subscription(settings)
        verify()
        if require_no_reload() != confirmation:
            raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")
    except BaseException:
        invalidate_allowance()
        raise


def require_included_subscription(settings: EngineSettings, now: datetime) -> str:
    """No I/O in a budget transaction. Never use historical time as a fresh check."""
    from nexus.settings import AgentRuntimeMode

    confirmation = require_no_reload()
    if confirmation.standing:
        from nexus.ops.astra_subscription import verify_business

        verify_business(settings, confirmation)
        if (
            _VERIFY_SOURCE.get() is None
            or now.tzinfo is None
            or not confirmation.covers(now.timestamp())
        ):
            raise ValueError("ASTRA_NO_RELOAD_UNCONFIRMED")
    proof = _ALLOWANCE.get()
    if (
        proof is None
        or settings.agent_runtime_mode is not AgentRuntimeMode.CODEX_SDK
        or settings.openai_reasoning_model != ASTRA_MODEL
        or settings.openai_extraction_model != ASTRA_MODEL
        or not settings.agent_paper_formal_model_config_id
        or now.tzinfo is None
        or not proof.checked_at - 2 <= now.timestamp() < proof.expires_at
        or not proof.checked_at <= time.time() < proof.expires_at
        or time.monotonic() >= proof.deadline
    ):
        raise ValueError(_LIMIT)
    public_scope = (
        f"{sdk_astra_config_hash()}:{confirmation.observed_at.timestamp().hex()}:included:"
        f"{float(proof.checked_at).hex()}:{float(proof.expires_at).hex()}"
    )
    return hashlib.sha256(public_scope.encode()).hexdigest()


async def start_thread(
    client: AsyncCodex,
    directory: Path,
    servers: Mapping[str, Any],
    base: str,
    developer: str,
) -> AsyncThread:
    # The convenience method discards the resolved model and provider. Use
    # the same typed RPC on the already initialized, per-invocation client.
    params = ThreadStartParams(
        approval_policy=AskForApproval(root=AskForApprovalValue.never),
        base_instructions=base,
        developer_instructions=developer,
        config={"mcp_servers": {name: {"enabled": False} for name in servers}},
        ephemeral=True,
        cwd=str(directory),
        model=ASTRA_MODEL,
        model_provider=_PROVIDER,
        sandbox=SandboxMode.read_only,
    ).model_dump(mode="json", by_alias=True, exclude_none=True)
    # Supported by the pinned desktop app-server, newer than the Python
    # client's generated params. Check the response independently as well.
    params["allowProviderModelFallback"] = False
    started = await client._client.thread_start(params)
    if (
        started.model != ASTRA_MODEL
        or started.model_provider != _PROVIDER
        or started.reasoning_effort != "medium"
        or started.approval_policy.root != AskForApprovalValue.never
        or started.service_tier not in _STANDARD
        or started.sandbox.root.type != "readOnly"
        or started.instruction_sources
        or started.thread.turns
        or not started.thread.id
    ):
        raise ValueError(_REJECTED)
    return AsyncThread(client, started.thread.id)


@dataclass
class TurnProof:
    """Observe the single SDK reader, including notifications outside turn.stream()."""

    started: int = 0
    completed: int = 0
    usage_seen: bool = False
    refused: bool = False
    turn: str | None = None

    def record(self, method: str, params: object) -> None:
        if method in ("error", "model/rerouted", "thread/compacted"):
            self.refused = True
        if method not in (
            "turn/started",
            "turn/completed",
            "item/started",
            "thread/tokenUsage/updated",
        ):
            return
        if not isinstance(params, dict):
            self.refused = True
            return
        if method == "item/started":
            item = params.get("item")
            if not isinstance(item, dict) or item.get("type") not in (
                "userMessage",
                "agentMessage",
                "reasoning",
            ):
                self.refused = True
            return
        if method == "thread/tokenUsage/updated":
            if self.turn is None or params.get("turnId") != self.turn:
                self.refused = True
            self.usage_seen = True
            return
        turn = params.get("turn")
        if not isinstance(turn, dict) or not isinstance(turn.get("id"), str) or not turn["id"]:
            self.refused = True
        elif method == "turn/started":
            self.started += 1
            self.turn = turn["id"]
        else:
            self.completed += 1
            if self.turn != turn["id"] or turn.get("status") != "completed":
                self.refused = True

    def attach(self, client: AsyncCodex) -> None:
        sync: Any = client._client._sync
        original = sync._coerce_notification

        def observe(method: str, params: object) -> Any:
            self.record(method, params)
            return original(method, params)

        sync._coerce_notification = observe

    def require_terminal(self) -> None:
        if self.refused or self.started != 1 or self.completed != 1 or not self.usage_seen:
            raise ValueError("ASTRA_SDK_TURN_UNCONFIRMED")
