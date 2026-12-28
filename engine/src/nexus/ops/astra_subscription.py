"""Local SDK eligibility check. Never send a turn, refresh login or buy credits."""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import hmac
import json
import os
import re
import stat
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from openai_codex.generated.v2_all import ChatgptAccount, ConfigReadResponse
from sqlalchemy.engine import make_url

from nexus.agents import astra_sdk_runtime as runtime
from nexus.agents import codex_sdk as sdk
from nexus.agents.astra_sdk_identity import account_fingerprint
from nexus.agents.astra_sdk_profile import SDK_ASTRA_MODEL, sdk_astra_config_hash
from nexus.agents.model_io_guard import model_io_scope
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment

_NO_RELOAD = "ASTRA_NO_RELOAD_UNCONFIRMED"
_UNCONFIRMED = "ASTRA_SUBSCRIPTION_UNCONFIRMED"
_MAX_BYTES = 2048
_READ_TIMEOUT = 15
_CLOSE_TIMEOUT = 7


def sdk_configured(settings: EngineSettings) -> bool:
    """Identify local Astra subscription mode without touching a credential or account."""
    if not isinstance(settings, EngineSettings):
        return False
    if settings.database_url:
        try:
            target = make_url(settings.database_url)
        except Exception:
            return False
        if (
            target.drivername != "postgresql+asyncpg"
            or target.host not in {"localhost", "127.0.0.1", "::1"}
            or set(target.query) & {"host", "hostaddr", "port", "dsn", "database", "dbname"}
        ):
            return False
    identity = settings.agent_paper_formal_model_config_id
    return (
        settings.environment is Environment.DEVELOPMENT
        and settings.agent_runtime_mode is AgentRuntimeMode.CODEX_SDK
        and settings.provider_jobs_enabled is False
        and settings.openai_api_key is None
        and settings.openai_extraction_model == settings.openai_reasoning_model == SDK_ASTRA_MODEL
        and isinstance(identity, UUID)
        and identity.int != 0
        and settings.agent_daily_budget_usd == Decimal("43")
    )


def business_fingerprint(settings: EngineSettings) -> str:
    """Bind business authority, independent of release, credentials and database location."""
    from nexus.persistence.models.paper import (
        PAPER_DECISION_SOURCE_POLICY_ID,
        PAPER_EXECUTION_SOURCE_POLICY_ID,
        PAPER_SCHWAB_DECISION_SOURCE_POLICY_ID,
        PAPER_SCHWAB_EXECUTION_SOURCE_POLICY_ID,
    )

    account = settings.agent_paper_account_id
    batch = settings.agent_paper_candidate_batch_id
    if (
        not sdk_configured(settings)
        or not isinstance(account, UUID)
        or not account.int
        or not isinstance(batch, UUID)
        or not batch.int
    ):
        raise ValueError(_NO_RELOAD)
    scope = {
        "policy": "astra-sdk-standing-v1",
        "runtime": runtime.RUNTIME_SHA256,
        "profile": sdk_astra_config_hash(),
        "mode": settings.agent_runtime_mode,
        "portfolio": settings.portfolio_decision_runtime_mode,
        "reasoning": settings.openai_reasoning_model,
        "extraction": settings.openai_extraction_model,
        "model_id": str(settings.agent_paper_formal_model_config_id),
        "account": str(account),
        "batch": str(batch),
        "daily_usd": str(settings.agent_daily_budget_usd.normalize()),
        "monitor_calls": settings.agent_monitor_daily_sdk_call_limit,
        "manual": settings.agent_paper_manual_enabled,
        "scheduled": settings.agent_paper_cycle_enabled,
        "protected": settings.formal_budget_protection_enabled,
        "provider_jobs": settings.provider_jobs_enabled,
        "market": settings.market_provider,
        "sources": [
            str(PAPER_DECISION_SOURCE_POLICY_ID),
            str(PAPER_EXECUTION_SOURCE_POLICY_ID),
            str(PAPER_SCHWAB_DECISION_SOURCE_POLICY_ID),
            str(PAPER_SCHWAB_EXECUTION_SOURCE_POLICY_ID),
        ],
    }
    return hashlib.sha256(
        json.dumps(scope, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def verify_business(settings: EngineSettings, record: runtime.NoReloadConfirmation) -> None:
    if record.standing and not hmac.compare_digest(
        record.business_fingerprint, business_fingerprint(settings)
    ):
        raise ValueError(_NO_RELOAD)


def authorize_standing(
    original: runtime.NoReloadConfirmation,
    settings: EngineSettings,
    account: ChatgptAccount,
    *,
    authorized_at: datetime,
    accept_unobservable_change: bool,
) -> runtime.NoReloadConfirmation:
    """Explicit consent while the same login's original short observation is still valid."""
    original.validate(authorized_at.timestamp())
    if (
        accept_unobservable_change is not True
        or original.authorized_at is not None
        or not hmac.compare_digest(original.account_fingerprint, account_fingerprint(account))
    ):
        raise ValueError(_NO_RELOAD)
    record = replace(
        original, authorized_at=authorized_at, business_fingerprint=business_fingerprint(settings)
    )
    record.validate(authorized_at.timestamp())
    return record


def confirmation_path() -> Path:
    return Path.home() / ".local" / "state" / "nexus-astra" / "no-reload-v1.json"


def _encode(confirmation: runtime.NoReloadConfirmation) -> bytes:
    body: dict[str, object] = {
        "schema": "nexus-astra-no-reload-v1",
        "model": SDK_ASTRA_MODEL,
        "profile": sdk_astra_config_hash(),
        "runtime": runtime.RUNTIME_SHA256,
        "account": confirmation.account_fingerprint,
        "disabled": confirmation.disabled,
        "observed_at": confirmation.observed_at.astimezone(UTC).isoformat(),
        "valid_until": confirmation.valid_until.astimezone(UTC).isoformat(),
    }
    if confirmation.authorized_at is not None:
        body.update(
            schema="nexus-astra-no-reload-standing-v2",
            accepted_unobservable_change=True,
            authorized_at=confirmation.authorized_at.astimezone(UTC).isoformat(),
            business=confirmation.business_fingerprint,
            revoked_at=confirmation.revoked_at.astimezone(UTC).isoformat()
            if confirmation.revoked_at
            else None,
        )
    # Private file ownership is the trust boundary. The checksum catches damage.
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
    envelope = {"record": body, "check": hashlib.sha256(canonical).hexdigest()}
    return json.dumps(envelope, sort_keys=True, separators=(",", ":")).encode() + b"\n"


def confirmation_bytes(
    account: ChatgptAccount, *, observed_at: datetime, valid_until: datetime, disabled: bool
) -> bytes:
    """Serialize an explicit operator observation. No clock, file, or renewal side effects."""
    confirmation = runtime.NoReloadConfirmation(
        observed_at, valid_until, disabled, account_fingerprint=account_fingerprint(account)
    )
    if observed_at.utcoffset() is None or valid_until.utcoffset() is None:
        raise ValueError(_NO_RELOAD)
    confirmation.validate(observed_at.timestamp())
    return _encode(confirmation)


def retirement_path(record: runtime.NoReloadConfirmation, *, revoke: bool) -> Path:
    """Separate from the backed-up observation. A marker retires all grants on that observation."""
    original = replace(record, authorized_at=None, business_fingerprint="", revoked_at=None)
    digest = hashlib.sha256(_encode(original)).hexdigest()
    folder = confirmation_path().parent.parent / "nexus-astra-retirements"
    return folder / (("revoked-" if revoke else "standing-only-") + digest)


def require_unretired(record: runtime.NoReloadConfirmation) -> None:
    for revoke in (True, False) if record.standing else (True,):
        path = retirement_path(record, revoke=revoke)
        try:
            directory = path.parent.lstat()
        except FileNotFoundError:
            continue
        if (
            not stat.S_ISDIR(directory.st_mode)
            or directory.st_uid != os.getuid()
            or stat.S_IMODE(directory.st_mode) != 0o700
        ):
            raise ValueError(_NO_RELOAD)
        try:
            path.lstat()
        except FileNotFoundError:
            continue
        raise ValueError(_NO_RELOAD)


@contextmanager
def sending() -> Iterator[None]:
    """Serialize dispatch with the operator's exclusive lock, without blocking the event loop."""
    folder = confirmation_path().parent
    fd = None
    try:
        try:
            fd = os.open(folder, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY)
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            if not os.path.samestat(os.fstat(fd), folder.lstat()):
                raise ValueError(_NO_RELOAD)
        except OSError:
            raise ValueError(_NO_RELOAD) from None
        yield
    finally:
        if fd is not None:
            os.close(fd)


def _read() -> tuple[runtime.NoReloadConfirmation, tuple[int, ...]]:
    """Read a bounded single-link operator file and revalidate its immutable envelope."""
    path = confirmation_path()
    if path.parent.resolve(strict=True) != path.parent:
        raise ValueError(_NO_RELOAD)
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    directory = os.open(path.parent, flags | os.O_DIRECTORY)
    try:
        folder = os.fstat(directory)
        if folder.st_uid != os.getuid() or stat.S_IMODE(folder.st_mode) != 0o700:
            raise ValueError(_NO_RELOAD)
        with os.fdopen(os.open(path.name, flags, dir_fd=directory), "rb") as stream:
            info = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_nlink != 1
                or not 0 < info.st_size <= _MAX_BYTES
            ):
                raise ValueError(_NO_RELOAD)
            raw = stream.read(_MAX_BYTES + 1)
            if (
                len(raw) != info.st_size
                or os.fstat(stream.fileno()).st_ctime_ns != info.st_ctime_ns
                or not os.path.samestat(info, path.lstat())
                or not os.path.samestat(folder, path.parent.lstat())
            ):
                raise ValueError(_NO_RELOAD)
    finally:
        os.close(directory)
    record = parse_record(raw)
    require_unretired(record)
    record.validate(time.time())
    return record, (folder.st_dev, folder.st_ino, info.st_ino, info.st_ctime_ns)


def parse_record(raw: bytes) -> runtime.NoReloadConfirmation:
    """Check canonical storage for diagnostics. Admission separately checks current validity."""
    data = json.loads(raw)["record"]
    authorized = data.get("authorized_at")
    revoked = data.get("revoked_at")
    record = runtime.NoReloadConfirmation(
        observed_at=datetime.fromisoformat(data["observed_at"]),
        valid_until=datetime.fromisoformat(data["valid_until"]),
        disabled=data["disabled"],
        account_fingerprint=data["account"],
        authorized_at=datetime.fromisoformat(authorized) if authorized is not None else None,
        business_fingerprint=data.get("business", ""),
        revoked_at=datetime.fromisoformat(revoked) if revoked is not None else None,
    )
    record.validate_record()
    if not re.fullmatch(r"[0-9a-f]{64}", record.account_fingerprint) or not hmac.compare_digest(
        raw, _encode(record)
    ):
        raise ValueError(_NO_RELOAD)
    return record


def _confirmation() -> tuple[runtime.NoReloadConfirmation, tuple[int, ...]]:
    try:
        return _read()
    except Exception:
        pass
    raise ValueError(_NO_RELOAD)


async def _inspect(confirmation: runtime.NoReloadConfirmation) -> runtime._Allowance:
    with TemporaryDirectory(prefix="nexus-astra-read-") as temporary:
        root = Path(temporary)
        home = runtime.isolate_home(root)
        work = root / "work"
        work.mkdir(mode=0o700)
        client = sdk.AsyncCodex(sdk.sdk_config(work, sdk_model=SDK_ASTRA_MODEL, isolated_home=home))
        witness = runtime.TurnProof()
        attempted = False
        try:
            witness.attach(client)
            async with asyncio.timeout(_READ_TIMEOUT):
                attempted = True
                response = await client.account(refresh_token=False)
                if response.account is None or not isinstance(
                    response.account.root, ChatgptAccount
                ):
                    raise ValueError(_UNCONFIRMED)
                account = response.account.root
                if not hmac.compare_digest(
                    confirmation.account_fingerprint, account_fingerprint(account)
                ):
                    raise ValueError(_NO_RELOAD)
                result = await client._client.request(
                    "config/read", {"includeLayers": False}, response_model=ConfigReadResponse
                )
                runtime.validate_config(result.config)
                servers = (result.config.model_extra or {}).get("mcp_servers", {})
                await runtime.start_thread(
                    client, work, servers, sdk.BASE_INSTRUCTIONS, sdk.DEVELOPER_INSTRUCTIONS
                )
                with runtime.no_reload_scope(confirmation):
                    proof = await runtime.read_allowance(client, account.plan_type, account=account)
        finally:
            # The pinned SDK starts its subprocess from a thread. A cancelled
            # initialization without a process handle is not an exit receipt.
            sync = getattr(getattr(client, "_client", None), "_sync", None)
            missing = attempted and getattr(sync, "_proc", None) is None
            from nexus.paper.manual_host_exit import mark_host_drain_unconfirmed

            try:
                await sdk._close_portfolio_client(
                    client, None, deadline=asyncio.get_running_loop().time() + _CLOSE_TIMEOUT
                )
            except BaseException:
                mark_host_drain_unconfirmed()
                raise
            finally:
                # The final transport callback can arrive during close, even
                # if an earlier eligibility check already raised.
                unsafe = (
                    missing
                    or witness.refused
                    or witness.started
                    or witness.completed
                    or witness.usage_seen
                )
                if unsafe:
                    mark_host_drain_unconfirmed()
        if unsafe:
            raise ValueError(_UNCONFIRMED)
        return proof


async def refresh_subscription(settings: EngineSettings) -> None:
    """Replace this task's proof only after current account, limits and cleanup agree."""
    runtime.invalidate_allowance()
    if not sdk_configured(settings):
        raise ValueError(_UNCONFIRMED)
    reason = _UNCONFIRMED
    try:
        with model_io_scope(settings.database_url):
            sdk._require_offline_sdk_transport()
            initial, stamp = _confirmation()
            verify_business(settings, initial)
            proof = await _inspect(initial)
        latest, current = _confirmation()
        verify_business(settings, latest)
        if initial != latest or stamp != current:
            raise ValueError(_NO_RELOAD)
        if (
            not sdk_configured(settings)
            or not proof.checked_at <= time.time() < proof.expires_at <= proof.checked_at + 300
            or not time.monotonic() < proof.deadline
        ):
            raise ValueError(_UNCONFIRMED)

        def verify() -> None:
            # A later operator check, even for the same login, cannot extend
            # this task's authority. Re-open the exact private source locally.
            verify_business(settings, latest)
            if _confirmation() != (latest, current):
                raise ValueError(_NO_RELOAD)

        runtime.activate_allowance(proof, latest, verify=verify)
        return
    except Exception as error:
        if isinstance(error, ValueError) and error.args == (_NO_RELOAD,):
            reason = _NO_RELOAD
    runtime.invalidate_allowance()
    raise ValueError(reason)
