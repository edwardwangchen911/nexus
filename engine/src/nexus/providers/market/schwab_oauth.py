"""Protected local configuration and OAuth primitives for Schwab market streaming."""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import secrets
import stat
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from time import monotonic
from urllib.parse import parse_qsl, urlencode, urlsplit

import httpx
from dotenv import dotenv_values

from nexus.providers.market.schwab_stream import (
    SchwabStreamCredentials,
    SchwabStreamError,
    validate_streamer_url,
)

_TOKEN_URL = "https://api.schwabapi.com/v1/oauth/token"
_USER_PREFERENCE_URL = "https://api.schwabapi.com/trader/v1/userPreference"
_MAX_TOKEN_RESPONSE_BYTES = 256 * 1024
_TOKEN_SCHEMA = "nexus_schwab_oauth_token_v1"
_MAX_TOKEN_FILE_BYTES = 32 * 1024
_TOKEN_REFRESH_LOCK = ".refresh.lock"
# RFC 6749 section 5.2 token error categories only; never retain provider prose.
_TOKEN_ERROR_CODES = frozenset(
    {
        "invalid_request",
        "invalid_client",
        "invalid_grant",
        "unauthorized_client",
        "unsupported_grant_type",
        "invalid_scope",
    }
)


def schwab_http_client(*, timeout: float = 10) -> httpx.AsyncClient:
    """Route only the fixed Schwab HTTP origin directly, retaining other source routes."""
    return httpx.AsyncClient(
        mounts={"https://api.schwabapi.com": httpx.AsyncHTTPTransport(retries=0)},
        follow_redirects=False,
        timeout=timeout,
    )


class SchwabOAuthError(ValueError):
    """Stable error code with an optional value-free OAuth category."""

    def __init__(self, message: str, *, oauth_error_code: str | None = None) -> None:
        super().__init__(message)
        self.oauth_error_code = oauth_error_code if oauth_error_code in _TOKEN_ERROR_CODES else None


def safe_schwab_oauth_error_code(error: BaseException) -> str | None:
    value = getattr(error, "oauth_error_code", None)
    return value if isinstance(value, str) and value in _TOKEN_ERROR_CODES else None


def _token_response_error(response: httpx.Response, code: str) -> SchwabOAuthError:
    category = None
    if len(response.content) <= _MAX_TOKEN_RESPONSE_BYTES:
        try:
            payload = json.loads(response.content, object_pairs_hook=_unique_json)
        except (TypeError, ValueError, RecursionError):
            payload = None
        if isinstance(payload, dict):
            value = payload.get("error")
            if isinstance(value, str) and value in _TOKEN_ERROR_CODES:
                category = value
    return SchwabOAuthError(code, oauth_error_code=category)


@dataclass(frozen=True)
class SchwabAppConfig:
    app_key: str = field(repr=False)
    app_secret: str = field(repr=False)
    callback_url: str

    def __post_init__(self) -> None:
        if (
            not _printable(self.app_key, 512)
            or not _printable(self.app_secret, 512)
            or self.callback_url != "https://127.0.0.1"
        ):
            raise SchwabOAuthError("SCHWAB_APP_CONFIG_INVALID")


@dataclass(frozen=True)
class SchwabOAuthToken:
    access_token: str = field(repr=False)
    refresh_token: str = field(repr=False)
    obtained_at: datetime
    expires_at: datetime


def load_schwab_app_config(
    repo_root: Path, process_environment: Mapping[str, str]
) -> SchwabAppConfig:
    """Load static app credentials from the ignored project configuration."""
    values = {
        name: value
        for name, value in dotenv_values(repo_root.resolve() / "infra" / ".env.local").items()
        if isinstance(value, str) and value
    }
    values.update({name: value for name, value in process_environment.items() if value})
    try:
        return SchwabAppConfig(
            app_key=values["NEXUS_SCHWAB_APP_KEY"],
            app_secret=values["NEXUS_SCHWAB_APP_SECRET"],
            callback_url=values["NEXUS_SCHWAB_CALLBACK_URL"],
        )
    except KeyError:
        raise SchwabOAuthError("SCHWAB_APP_CONFIG_REQUIRED") from None


def build_schwab_authorization_url(config: SchwabAppConfig) -> str:
    query = urlencode({"client_id": config.app_key, "redirect_uri": config.callback_url})
    return f"https://api.schwabapi.com/v1/oauth/authorize?{query}"


def parse_schwab_callback(config: SchwabAppConfig, callback: str) -> str:
    try:
        parsed = urlsplit(callback)
        pairs = parse_qsl(parsed.query, keep_blank_values=True, strict_parsing=True)
    except (TypeError, ValueError):
        raise SchwabOAuthError("SCHWAB_OAUTH_CALLBACK_INVALID") from None
    if (
        parsed.scheme != "https"
        or parsed.hostname != "127.0.0.1"
        or parsed.port not in {None, 443}
        or parsed.path not in {"", "/"}
        or parsed.fragment
        or parsed.username
        or parsed.password
        or config.callback_url != "https://127.0.0.1"
        or len([value for name, value in pairs if name == "code" and value]) != 1
        or any(name not in {"code", "session"} for name, _value in pairs)
    ):
        raise SchwabOAuthError("SCHWAB_OAUTH_CALLBACK_INVALID")
    return next(value for name, value in pairs if name == "code")


async def exchange_schwab_authorization_code(
    config: SchwabAppConfig,
    code: str,
    client: httpx.AsyncClient,
    *,
    now: datetime | None = None,
) -> SchwabOAuthToken:
    """Exchange one authorization code once; never expose provider error bodies."""
    if not _printable(code, 8192):
        raise SchwabOAuthError("SCHWAB_OAUTH_CODE_INVALID")
    obtained_at = now or datetime.now(UTC)
    if obtained_at.tzinfo is None or obtained_at.utcoffset() is None:
        raise SchwabOAuthError("SCHWAB_OAUTH_TIME_INVALID")
    try:
        response = await client.post(
            _TOKEN_URL,
            auth=httpx.BasicAuth(config.app_key, config.app_secret),
            headers={"Accept": "application/json"},
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": config.callback_url,
            },
            follow_redirects=False,
            timeout=10,
        )
    except httpx.HTTPError:
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_REQUEST_FAILED") from None
    if response.status_code != 200:
        raise _token_response_error(response, f"SCHWAB_OAUTH_TOKEN_HTTP_{response.status_code}")
    if len(response.content) > _MAX_TOKEN_RESPONSE_BYTES:
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_RESPONSE_INVALID")
    try:
        payload = json.loads(response.content, object_pairs_hook=_unique_json)
    except (TypeError, ValueError, UnicodeDecodeError):
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_RESPONSE_INVALID") from None
    if not isinstance(payload, dict):
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_RESPONSE_INVALID")
    access_token = payload.get("access_token")
    refresh_token = payload.get("refresh_token")
    expires_in = payload.get("expires_in")
    if (
        not isinstance(access_token, str)
        or not _printable(access_token, 8192)
        or not isinstance(refresh_token, str)
        or not _printable(refresh_token, 8192)
        or type(expires_in) is not int
        or not 1 <= expires_in <= 86_400
        or payload.get("token_type") != "Bearer"
    ):
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_RESPONSE_INVALID")
    return SchwabOAuthToken(
        access_token=access_token,
        refresh_token=refresh_token,
        obtained_at=obtained_at,
        expires_at=obtained_at + timedelta(seconds=expires_in),
    )


async def refresh_schwab_access_token(
    config: SchwabAppConfig,
    token: SchwabOAuthToken,
    client: httpx.AsyncClient,
    *,
    now: datetime | None = None,
) -> SchwabOAuthToken:
    """Refresh an access token once and retain an unrotated refresh token."""
    obtained_at = now or datetime.now(UTC)
    if obtained_at.tzinfo is None or obtained_at.utcoffset() is None:
        raise SchwabOAuthError("SCHWAB_OAUTH_TIME_INVALID")
    try:
        response = await client.post(
            _TOKEN_URL,
            auth=httpx.BasicAuth(config.app_key, config.app_secret),
            headers={"Accept": "application/json"},
            data={
                "grant_type": "refresh_token",
                "refresh_token": token.refresh_token,
            },
            follow_redirects=False,
            timeout=10,
        )
    except httpx.HTTPError:
        raise SchwabOAuthError("SCHWAB_OAUTH_REFRESH_REQUEST_FAILED") from None
    if response.status_code != 200:
        raise _token_response_error(response, f"SCHWAB_OAUTH_REFRESH_HTTP_{response.status_code}")
    if len(response.content) > _MAX_TOKEN_RESPONSE_BYTES:
        raise SchwabOAuthError("SCHWAB_OAUTH_REFRESH_RESPONSE_INVALID")
    try:
        payload = json.loads(response.content, object_pairs_hook=_unique_json)
    except (TypeError, ValueError, UnicodeDecodeError):
        raise SchwabOAuthError("SCHWAB_OAUTH_REFRESH_RESPONSE_INVALID") from None
    if not isinstance(payload, dict):
        raise SchwabOAuthError("SCHWAB_OAUTH_REFRESH_RESPONSE_INVALID")
    access_token = payload.get("access_token")
    refresh_token = payload.get("refresh_token", token.refresh_token)
    expires_in = payload.get("expires_in")
    if (
        not isinstance(access_token, str)
        or not _printable(access_token, 8192)
        or not isinstance(refresh_token, str)
        or not _printable(refresh_token, 8192)
        or type(expires_in) is not int
        or not 1 <= expires_in <= 86_400
        or payload.get("token_type") != "Bearer"
    ):
        raise SchwabOAuthError("SCHWAB_OAUTH_REFRESH_RESPONSE_INVALID")
    return SchwabOAuthToken(
        access_token=access_token,
        refresh_token=refresh_token,
        obtained_at=obtained_at,
        expires_at=obtained_at + timedelta(seconds=expires_in),
    )


def _prepare_schwab_token_directory(repo_root: Path) -> Path:
    directory = repo_root.resolve() / ".secrets" / "nexus-schwab-local"
    directory.mkdir(parents=True, mode=0o700, exist_ok=True)
    if (
        directory.is_symlink()
        or not directory.is_dir()
        or stat.S_IMODE(directory.stat().st_mode) != 0o700
    ):
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_STORE_INVALID")
    return directory


def _sync_oauth_directory(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def save_schwab_token(repo_root: Path, token: SchwabOAuthToken) -> Path:
    directory = _prepare_schwab_token_directory(repo_root)
    path = directory / "tokens.json"
    payload = json.dumps(
        {
            "schema": _TOKEN_SCHEMA,
            "access_token": token.access_token,
            "refresh_token": token.refresh_token,
            "obtained_at": token.obtained_at.isoformat(),
            "expires_at": token.expires_at.isoformat(),
        },
        sort_keys=True,
    ).encode()
    _write_private_oauth_file(path, payload, "SCHWAB_OAUTH_TOKEN_STORE_INVALID")
    return path


def _write_private_oauth_file(path: Path, payload: bytes, error_code: str) -> None:
    temporary = path.parent / f".{path.name}-{os.getpid()}-{secrets.token_hex(8)}.tmp"
    descriptor: int | None = None
    try:
        descriptor = os.open(
            temporary,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
        )
        with os.fdopen(descriptor, "wb") as output:
            descriptor = None
            output.write(payload)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
        _sync_oauth_directory(path.parent)
    except OSError:
        raise SchwabOAuthError(error_code) from None
    finally:
        if descriptor is not None:
            os.close(descriptor)
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def load_schwab_token(repo_root: Path) -> SchwabOAuthToken:
    directory = repo_root.resolve() / ".secrets" / "nexus-schwab-local"
    path = directory / "tokens.json"
    if (
        directory.is_symlink()
        or not directory.is_dir()
        or stat.S_IMODE(directory.stat().st_mode) != 0o700
        or path.is_symlink()
        or not path.is_file()
        or stat.S_IMODE(path.stat().st_mode) != 0o600
        or path.stat().st_size > _MAX_TOKEN_FILE_BYTES
    ):
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_STORE_INVALID")
    try:
        payload = json.loads(path.read_bytes(), object_pairs_hook=_unique_json)
        if not isinstance(payload, dict) or set(payload) != {
            "schema",
            "access_token",
            "refresh_token",
            "obtained_at",
            "expires_at",
        }:
            raise ValueError
        token = SchwabOAuthToken(
            access_token=payload["access_token"],
            refresh_token=payload["refresh_token"],
            obtained_at=datetime.fromisoformat(payload["obtained_at"]),
            expires_at=datetime.fromisoformat(payload["expires_at"]),
        )
    except (KeyError, TypeError, ValueError, UnicodeDecodeError):
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_STORE_INVALID") from None
    if (
        payload["schema"] != _TOKEN_SCHEMA
        or not _printable(token.access_token, 8192)
        or not _printable(token.refresh_token, 8192)
        or token.obtained_at.tzinfo is None
        or token.obtained_at.utcoffset() is None
        or token.expires_at.tzinfo is None
        or token.expires_at.utcoffset() is None
        or token.expires_at <= token.obtained_at
    ):
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_STORE_INVALID")
    return token


def require_live_schwab_access_token(
    token: SchwabOAuthToken,
    *,
    now: datetime | None = None,
) -> str:
    """Return one stored bearer token only while its validity is provable."""
    checked_at = now or datetime.now(UTC)
    if checked_at.tzinfo is None or checked_at.utcoffset() is None:
        raise SchwabOAuthError("SCHWAB_OAUTH_TIME_INVALID")
    if token.expires_at.tzinfo is None or token.expires_at.utcoffset() is None:
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_STORE_INVALID")
    if checked_at >= token.expires_at:
        raise SchwabOAuthError("SCHWAB_OAUTH_ACCESS_TOKEN_EXPIRED")
    return token.access_token


_REFRESH_REJECTION_STORE_INVALID = "SCHWAB_OAUTH_REFRESH_REJECTION_STORE_INVALID"
_REFRESH_PREVIOUSLY_REJECTED = "SCHWAB_OAUTH_REFRESH_PREVIOUSLY_REJECTED"
REFRESH_OUTCOME_UNKNOWN = "SCHWAB_OAUTH_REFRESH_OUTCOME_UNKNOWN"
REFRESH_ATTEMPT_STORE_INVALID = "SCHWAB_OAUTH_REFRESH_ATTEMPT_STORE_INVALID"
_REFRESH_ATTEMPT_FILE = ".refresh-attempt.json"
_REFRESH_ATTEMPT_SCHEMA = "nexus_schwab_refresh_attempt_v1"


def _credential_version(token: SchwabOAuthToken, config: SchwabAppConfig) -> str:
    identity = json.dumps(
        [
            "nexus-schwab-refresh-rejection-v1",
            token.access_token,
            token.refresh_token,
            token.obtained_at.isoformat(),
            token.expires_at.isoformat(),
            config.app_key,
            config.app_secret,
            config.callback_url,
        ],
        separators=(",", ":"),
    ).encode()
    return sha256(identity).hexdigest()


@dataclass(frozen=True)
class _RefreshAttempt:
    operation: str
    source_version: str
    successor_version: str | None = None
    resolution: str | None = None


def _refresh_attempt_path(repo_root: Path) -> Path:
    return repo_root.resolve() / ".secrets" / "nexus-schwab-local" / _REFRESH_ATTEMPT_FILE


def _valid_hex(raw: object, length: int) -> bool:
    return isinstance(raw, str) and len(raw) == length and all(c in "0123456789abcdef" for c in raw)


def _read_refresh_attempt(path: Path) -> _RefreshAttempt | None:
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    except OSError:
        raise SchwabOAuthError(REFRESH_ATTEMPT_STORE_INVALID) from None
    try:
        with os.fdopen(descriptor, "rb") as source:
            info = os.fstat(source.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_uid != os.geteuid()
                or info.st_size > 4096
            ):
                raise ValueError
            payload = json.loads(source.read(4097), object_pairs_hook=_unique_json)
        if not isinstance(payload, dict) or set(payload) != {
            "schema",
            "operation",
            "source_version",
            "successor_version",
            "resolution",
        }:
            raise ValueError
        operation = payload["operation"]
        origin = payload["source_version"]
        successor = payload["successor_version"]
        resolution = payload["resolution"]
        if (
            payload["schema"] != _REFRESH_ATTEMPT_SCHEMA
            or not _valid_hex(operation, 32)
            or not _valid_hex(origin, 64)
            or (successor is None and resolution is not None)
            or (
                successor is not None
                and (
                    not _valid_hex(successor, 64)
                    or successor == origin
                    or resolution not in ("refreshed", "authorized")
                )
            )
        ):
            raise ValueError
        return _RefreshAttempt(operation, origin, successor, resolution)
    except (OSError, TypeError, ValueError, UnicodeDecodeError, RecursionError):
        raise SchwabOAuthError(REFRESH_ATTEMPT_STORE_INVALID) from None


def _write_refresh_attempt(path: Path, attempt: _RefreshAttempt) -> None:
    payload = json.dumps(
        {
            "schema": _REFRESH_ATTEMPT_SCHEMA,
            "operation": attempt.operation,
            "source_version": attempt.source_version,
            "successor_version": attempt.successor_version,
            "resolution": attempt.resolution,
        },
        sort_keys=True,
    ).encode()
    _write_private_oauth_file(path, payload, REFRESH_ATTEMPT_STORE_INVALID)


def _refresh_rejection_path(
    repo_root: Path, token: SchwabOAuthToken, config: SchwabAppConfig, *, create: bool = False
) -> tuple[Path, str] | None:
    """Credential identities remain private; no token or fingerprint enters diagnostics."""
    directory = repo_root.resolve() / ".secrets" / "nexus-schwab-local" / ".refresh-rejections"
    try:
        if create:
            directory.mkdir(mode=0o700, exist_ok=True)
        try:
            info = directory.lstat()
        except FileNotFoundError:
            return None
        if (
            not stat.S_ISDIR(info.st_mode)
            or stat.S_IMODE(info.st_mode) != 0o700
            or info.st_uid != os.geteuid()
        ):
            raise ValueError
        version = _credential_version(token, config)
        return directory / f"{version}.json", version
    except (OSError, ValueError):
        raise SchwabOAuthError(_REFRESH_REJECTION_STORE_INVALID) from None


def _read_refresh_rejection(
    repo_root: Path, token: SchwabOAuthToken, config: SchwabAppConfig
) -> dict[str, str | None] | None:
    selected = _refresh_rejection_path(repo_root, token, config)
    if selected is None:
        return None
    path, version = selected
    matched = None
    try:
        for candidate in path.parent.iterdir():
            identity = candidate.stem
            if (
                candidate.suffix != ".json"
                or len(identity) != 64
                or any(ch not in "0123456789abcdef" for ch in identity)
            ):
                raise SchwabOAuthError(_REFRESH_REJECTION_STORE_INVALID)
            evidence = _read_refresh_rejection_record(candidate, identity)
            if identity == version:
                matched = evidence
    except OSError:
        raise SchwabOAuthError(_REFRESH_REJECTION_STORE_INVALID) from None
    return matched


def _read_refresh_rejection_record(path: Path, version: str) -> dict[str, str | None]:
    descriptor = None
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_uid != os.geteuid()
            or info.st_size > 4096
        ):
            raise ValueError
        with os.fdopen(descriptor, "rb") as source:
            descriptor = None
            payload = json.loads(source.read(4097), object_pairs_hook=_unique_json)
        if not isinstance(payload, dict) or set(payload) != {
            "schema",
            "credential_version",
            "error_code",
            "oauth_error_code",
            "observed_at",
        }:
            raise ValueError
        observed = datetime.fromisoformat(payload["observed_at"])
        if (
            payload["schema"] != "nexus_schwab_refresh_rejection_v1"
            or payload["credential_version"] != version
            or payload["error_code"] != "SCHWAB_OAUTH_REFRESH_HTTP_400"
            or payload["oauth_error_code"] is not None
            and payload["oauth_error_code"] not in _TOKEN_ERROR_CODES
            or observed.tzinfo is None
            or observed.utcoffset() is None
        ):
            raise ValueError
        return payload
    except (OSError, TypeError, ValueError, UnicodeDecodeError, RecursionError):
        raise SchwabOAuthError(_REFRESH_REJECTION_STORE_INVALID) from None
    finally:
        if descriptor is not None:
            os.close(descriptor)


def _require_refresh_not_rejected(
    repo_root: Path, token: SchwabOAuthToken, config: SchwabAppConfig
) -> None:
    previous = _read_refresh_rejection(repo_root, token, config)
    if previous is not None:
        raise SchwabOAuthError(
            _REFRESH_PREVIOUSLY_REJECTED, oauth_error_code=previous["oauth_error_code"]
        )


def _save_refresh_rejection(
    repo_root: Path,
    token: SchwabOAuthToken,
    config: SchwabAppConfig,
    error: SchwabOAuthError,
    *,
    now: datetime,
) -> None:
    selected = _refresh_rejection_path(repo_root, token, config, create=True)
    if selected is None:
        raise SchwabOAuthError(_REFRESH_REJECTION_STORE_INVALID)
    path, version = selected
    payload = json.dumps(
        {
            "schema": "nexus_schwab_refresh_rejection_v1",
            "credential_version": version,
            "error_code": "SCHWAB_OAUTH_REFRESH_HTTP_400",
            "oauth_error_code": safe_schwab_oauth_error_code(error),
            "observed_at": now.isoformat(),
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    descriptor = None
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, "wb") as output:
            descriptor = None
            output.write(payload)
            output.flush()
            os.fsync(output.fileno())
        directory_descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_descriptor)
        finally:
            os.close(directory_descriptor)
    except OSError:
        raise SchwabOAuthError(_REFRESH_REJECTION_STORE_INVALID) from None
    finally:
        if descriptor is not None:
            os.close(descriptor)


def inspect_schwab_token_readiness(
    repo_root: Path, *, now: datetime, process_environment: Mapping[str, str] | None = None
) -> dict[str, str | None]:
    """Inspect stored validity only; current tokens do not prove remote authorization."""
    state, reason = "current", None
    token = None
    try:
        token = load_schwab_token(repo_root)
        require_live_schwab_access_token(token, now=now)
    except SchwabOAuthError as error:
        state = (
            "refresh_required" if str(error) == "SCHWAB_OAUTH_ACCESS_TOKEN_EXPIRED" else "invalid"
        )
        reason = str(error)
    except OSError:
        state, reason = "invalid", "SCHWAB_OAUTH_TOKEN_STORE_INVALID"
    result: dict[str, str | None] = {
        "local_access_token": state,
        "local_access_expires_at": token.expires_at.isoformat() if token is not None else None,
        "reason_code": reason,
        "remote_authentication": "not_checked",
        "market_window_evidence": "not_evaluated",
    }
    directory = repo_root.resolve() / ".secrets" / "nexus-schwab-local" / ".refresh-rejections"
    attempt_path = _refresh_attempt_path(repo_root)
    if (
        directory.exists()
        or directory.is_symlink()
        or attempt_path.exists()
        or attempt_path.is_symlink()
    ):
        try:
            if token is None:
                raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_STORE_INVALID")
            config = load_schwab_app_config(repo_root, process_environment or {})
            previous = _read_refresh_rejection(repo_root, token, config)
            if previous is not None:
                result.update(
                    remote_authentication="known_rejected",
                    reason_code=_REFRESH_PREVIOUSLY_REJECTED,
                    oauth_error_code=previous["oauth_error_code"] or "unknown",
                )
            elif (
                attempt := _read_refresh_attempt(attempt_path)
            ) is not None and attempt.successor_version != _credential_version(token, config):
                result.update(remote_authentication="unknown", reason_code=REFRESH_OUTCOME_UNKNOWN)
        except (OSError, SchwabOAuthError) as error:
            result.update(
                remote_authentication="unknown",
                reason_code=(
                    REFRESH_ATTEMPT_STORE_INVALID
                    if str(error) == REFRESH_ATTEMPT_STORE_INVALID
                    else _REFRESH_REJECTION_STORE_INVALID
                ),
            )
    return result


@asynccontextmanager
async def _exclusive_schwab_token_refresh(repo_root: Path) -> AsyncIterator[None]:
    directory = repo_root.resolve() / ".secrets" / "nexus-schwab-local"
    path = directory / _TOKEN_REFRESH_LOCK
    descriptor: int | None = None
    try:
        descriptor = os.open(
            path,
            os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW,
            0o600,
        )
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_uid != os.geteuid()
        ):
            raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_STORE_INVALID")
        await asyncio.to_thread(fcntl.flock, descriptor, fcntl.LOCK_EX)
        yield
    except OSError:
        raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_STORE_INVALID") from None
    finally:
        if descriptor is not None:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            finally:
                os.close(descriptor)


def _confirm_token_persistence(repo_root: Path, token: SchwabOAuthToken) -> None:
    try:
        if load_schwab_token(repo_root) != token:
            raise ValueError
        _sync_oauth_directory(_refresh_attempt_path(repo_root).parent)
    except (OSError, ValueError):
        raise SchwabOAuthError(REFRESH_OUTCOME_UNKNOWN) from None


async def exchange_and_install_schwab_authorization(
    repo_root: Path,
    config: SchwabAppConfig,
    code: str,
    client: httpx.AsyncClient,
    *,
    process_environment: Mapping[str, str],
    now: datetime | None = None,
) -> tuple[SchwabOAuthToken, Path]:
    _prepare_schwab_token_directory(repo_root)
    async with _exclusive_schwab_token_refresh(repo_root):
        if load_schwab_app_config(repo_root, process_environment) != config:
            raise SchwabOAuthError("SCHWAB_APP_CONFIG_INVALID")
        path = _refresh_attempt_path(repo_root)
        attempt = _read_refresh_attempt(path)
        token = await exchange_schwab_authorization_code(config, code, client, now=now)
        if attempt is not None:
            successor = _credential_version(token, config)
            if successor == attempt.source_version:
                raise SchwabOAuthError(REFRESH_OUTCOME_UNKNOWN)
            archive = path.with_name(f".refresh-history-{attempt.operation}.json")
            old = _read_refresh_attempt(archive)
            if old is None:
                _write_refresh_attempt(archive, attempt)
            elif (old.operation, old.source_version) != (attempt.operation, attempt.source_version):
                raise SchwabOAuthError(REFRESH_ATTEMPT_STORE_INVALID)
            _write_refresh_attempt(
                path,
                _RefreshAttempt(attempt.operation, attempt.source_version, successor, "authorized"),
            )
        saved = save_schwab_token(repo_root, token)
        _confirm_token_persistence(repo_root, token)
        return token, saved


async def load_or_refresh_schwab_token(
    repo_root: Path,
    client: httpx.AsyncClient,
    *,
    process_environment: Mapping[str, str],
    now: datetime,
    refresh_window: timedelta,
    force: bool = False,
) -> SchwabOAuthToken:
    """Refresh at most once under a cross-process lock and return the current token."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise SchwabOAuthError("SCHWAB_OAUTH_TIME_INVALID")
    started = monotonic()
    token = load_schwab_token(repo_root)
    attempt_path = _refresh_attempt_path(repo_root)
    rejection_directory = (
        repo_root.resolve() / ".secrets" / "nexus-schwab-local" / ".refresh-rejections"
    )
    if (
        not force
        and token.expires_at - now > refresh_window
        and not (rejection_directory.exists() or rejection_directory.is_symlink())
        and not (attempt_path.exists() or attempt_path.is_symlink())
    ):
        return token
    async with _exclusive_schwab_token_refresh(repo_root):
        token = load_schwab_token(repo_root)
        config = load_schwab_app_config(repo_root, process_environment)
        _require_refresh_not_rejected(repo_root, token, config)
        version = _credential_version(token, config)
        prior = _read_refresh_attempt(attempt_path)
        checked_at = now + timedelta(seconds=monotonic() - started)
        if prior is not None:
            if prior.successor_version != version:
                if not force and prior.source_version == version and checked_at < token.expires_at:
                    return token
                raise SchwabOAuthError(REFRESH_OUTCOME_UNKNOWN)
            _confirm_token_persistence(repo_root, token)
        if not force and token.expires_at - checked_at > refresh_window:
            return token
        _refresh_rejection_path(repo_root, token, config, create=True)
        attempt = _RefreshAttempt(secrets.token_hex(16), version)
        _write_refresh_attempt(attempt_path, attempt)

        async def refresh_and_commit() -> SchwabOAuthToken:
            try:
                refreshed = await refresh_schwab_access_token(config, token, client, now=now)
            except SchwabOAuthError as error:
                if str(error) == "SCHWAB_OAUTH_REFRESH_HTTP_400":
                    _save_refresh_rejection(repo_root, token, config, error, now=now)
                    attempt_path.unlink()
                    _sync_oauth_directory(attempt_path.parent)
                raise
            successor = _credential_version(refreshed, config)
            if successor == version:
                raise SchwabOAuthError(REFRESH_OUTCOME_UNKNOWN)
            _write_refresh_attempt(
                attempt_path, _RefreshAttempt(attempt.operation, version, successor, "refreshed")
            )
            try:
                save_schwab_token(repo_root, refreshed)
            except SchwabOAuthError:
                # Atomic replacement can have succeeded before its acknowledgement failed.
                _confirm_token_persistence(repo_root, refreshed)
            return refreshed

        commit = asyncio.create_task(refresh_and_commit())
        try:
            return await asyncio.shield(commit)
        except asyncio.CancelledError:
            try:
                await commit
            except Exception:
                pass
            raise


async def fetch_schwab_stream_preferences(
    token: SchwabOAuthToken,
    client: httpx.AsyncClient,
    *,
    now: datetime | None = None,
) -> tuple[str, SchwabStreamCredentials]:
    """Fetch only the short-lived fields needed for a market-data stream login."""
    checked_at = now or datetime.now(UTC)
    if (
        checked_at.tzinfo is None
        or checked_at.utcoffset() is None
        or checked_at >= token.expires_at
    ):
        raise SchwabOAuthError("SCHWAB_OAUTH_ACCESS_TOKEN_EXPIRED")
    try:
        response = await client.get(
            _USER_PREFERENCE_URL,
            headers={
                "Accept": "application/json",
                "Authorization": f"Bearer {token.access_token}",
            },
            follow_redirects=False,
            timeout=10,
        )
    except httpx.HTTPError:
        raise SchwabOAuthError("SCHWAB_USER_PREFERENCE_REQUEST_FAILED") from None
    if response.status_code != 200:
        raise SchwabOAuthError(f"SCHWAB_USER_PREFERENCE_HTTP_{response.status_code}")
    if len(response.content) > _MAX_TOKEN_RESPONSE_BYTES:
        raise SchwabOAuthError("SCHWAB_USER_PREFERENCE_RESPONSE_INVALID")
    try:
        payload = json.loads(response.content, object_pairs_hook=_unique_json)
        streamer_info = payload["streamerInfo"]
        if not isinstance(streamer_info, list) or len(streamer_info) != 1:
            raise ValueError
        entry = streamer_info[0]
        if not isinstance(entry, dict):
            raise ValueError
        streamer_url = validate_streamer_url(entry["streamerSocketUrl"])
        credentials = SchwabStreamCredentials(
            access_token=token.access_token,
            customer_id=entry["schwabClientCustomerId"],
            correlation_id=entry["schwabClientCorrelId"],
            channel=entry["schwabClientChannel"],
            function_id=entry["schwabClientFunctionId"],
        )
    except (KeyError, TypeError, ValueError, SchwabStreamError):
        raise SchwabOAuthError("SCHWAB_USER_PREFERENCE_RESPONSE_INVALID") from None
    return streamer_url, credentials


def _unique_json(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise SchwabOAuthError("SCHWAB_OAUTH_TOKEN_RESPONSE_INVALID")
        result[key] = value
    return result


def _printable(value: object, maximum: int) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value.encode()) <= maximum
        and value.isascii()
        and all(33 <= ord(character) <= 126 for character in value)
    )
