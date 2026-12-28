"""Read current Agent Paper candidate prerequisites without business writes."""

import argparse
import asyncio
import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

from sqlalchemy import func, select, text

from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.fosun_local import load_local_environment, local_read_settings
from nexus.ops.local_stack import LocalStackConfigurationError, _validate_local_env
from nexus.ops.schwab_market_stream import TOKEN_REFRESH_WINDOW
from nexus.paper.candidate_batch import inspect_agent_paper_candidate_static_readiness
from nexus.persistence.session import session_factory
from nexus.providers.market import schwab_oauth
from nexus.providers.market.schwab_oauth import inspect_schwab_token_readiness
from nexus.settings import EngineSettings


async def _inspect(
    settings: EngineSettings, *, account_id: UUID, batch_id: UUID
) -> dict[str, object]:
    _validate_local_database(settings.database_url)
    factory = session_factory(settings)
    try:
        async with factory() as session, session.begin():
            await session.execute(text("SET TRANSACTION READ ONLY"))
            now = await session.scalar(select(func.clock_timestamp()))
            if now is None:
                raise ValueError("AGENT_PAPER_READINESS_UNAVAILABLE")
            return await inspect_agent_paper_candidate_static_readiness(
                session, account_id=account_id, batch_id=batch_id, as_of=now
            )
    finally:
        await factory.kw["bind"].dispose()


def _schwab_authentication(
    root: Path,
    environment: Mapping[str, str],
    *,
    now: datetime,
    market_open_at: datetime,
    scheduled_decision_at: datetime,
    next_market_open_at: datetime | None = None,
    next_scheduled_decision_at: datetime | None = None,
) -> dict[str, str | None]:
    result = inspect_schwab_token_readiness(root, now=now, process_environment=environment)
    decision_window_end = scheduled_decision_at + timedelta(minutes=5)
    decision_window_open = scheduled_decision_at <= now < decision_window_end
    if (
        now >= decision_window_end
        and next_market_open_at is not None
        and next_scheduled_decision_at is not None
    ):
        market_open_at = next_market_open_at
        scheduled_decision_at = next_scheduled_decision_at
    result["target_market_open_at"] = market_open_at.isoformat()
    result["target_scheduled_decision_at"] = scheduled_decision_at.isoformat()
    expires_at = result["local_access_expires_at"]
    expiry = datetime.fromisoformat(expires_at) if expires_at is not None else None
    for field, target, window_open in (
        ("opening_access_token", market_open_at, False),
        ("scheduled_decision_access_token", scheduled_decision_at, decision_window_open),
    ):
        if not window_open and now >= target:
            result[field] = "not_upcoming"
        elif expiry is None:
            result[field] = "unknown"
        elif expiry - max(now, target) <= TOKEN_REFRESH_WINDOW:
            result[field] = "refresh_required"
        else:
            result[field] = "current"
    return result


async def _ensure_access(root: Path, environment: Mapping[str, str]) -> str:
    """Never force renewal, replay an unresolved attempt or claim market coverage."""
    from nexus.agents.model_io_guard import model_io_scope, require_offline_http_transport
    from nexus.ops.agent_paper_loop import (
        _require_explicit_schwab_config,
        _schwab_token_store_writable,
    )

    try:
        _require_explicit_schwab_config(environment)
        schwab_oauth.load_schwab_app_config(root, environment)
        now = datetime.now(UTC)
        auth = inspect_schwab_token_readiness(root, now=now, process_environment=environment)
        if (
            auth["remote_authentication"] != "not_checked"
            or auth["local_access_token"] not in {"current", "refresh_required"}
            or not _schwab_token_store_writable(root)
        ):
            return "blocked"
        expiry = datetime.fromisoformat(str(auth["local_access_expires_at"]))
        if expiry - now > TOKEN_REFRESH_WINDOW:
            return "not_due"
        with model_io_scope(environment["DATABASE_URL"]):
            async with schwab_oauth.schwab_http_client() as client:
                require_offline_http_transport(client)
                token = await schwab_oauth.load_or_refresh_schwab_token(
                    root,
                    client,
                    process_environment=environment,
                    now=now,
                    refresh_window=TOKEN_REFRESH_WINDOW,
                    force=False,
                )
        # Another owner can have renewed under the same lock. Only report what
        # we can read back. A refresh cannot prove login, quotes or future access.
        if (
            token != schwab_oauth.load_schwab_token(root)
            or token.expires_at - datetime.now(UTC) <= TOKEN_REFRESH_WINDOW
        ):
            return "blocked"
        return "current_after_check"
    except Exception:
        return "blocked"


async def _check_quota(environment: Mapping[str, str], target: datetime) -> dict[str, object]:
    """Use the host's read-only intake guard once. Never transfer send authority."""
    from nexus.agents import astra_sdk_runtime as runtime
    from nexus.ops import astra_intake, astra_subscription
    from nexus.ops.agent_paper_loop import _FileEngineSettings

    result: dict[str, object] = {
        "status": "blocked",
        "target_scheduled_decision_at": target.isoformat(),
        "quota_now": "unconfirmed",
        "no_reload_window": "unconfirmed",
        "switch_rechecked": False,
        "recheck_before_dispatch": True,
    }
    try:
        settings = _FileEngineSettings.model_validate(environment)
        if not astra_subscription.sdk_configured(settings):
            result["reason"] = "ASTRA_SDK_CONFIGURATION_INVALID"
            return result
        await astra_intake.check_admission(settings)
        now = datetime.now(UTC)
        runtime.require_included_subscription(settings, now)
        confirmation = runtime.require_no_reload()
        result["quota_now"] = "headroom"
        end = target + timedelta(minutes=5)
        if end <= now:
            result["reason"] = "DECISION_WINDOW_ENDED"
        elif not confirmation.covers((end - timedelta(microseconds=1)).timestamp()):
            result["no_reload_window"] = "expires_early"
            result["reason"] = "ASTRA_NO_RELOAD_EXPIRING"
        else:
            result["status"] = "checked"
            result["no_reload_window"] = "covered"
    except Exception as error:
        # Preserve the exact, allowlisted guard failure. No provider text,
        # plan, account identity, percentages or private allowance can escape.
        result["reason"] = next(
            (
                code
                for code in (astra_intake.NO_RELOAD, "ASTRA_PROBE_EXIT_UNCONFIRMED")
                if error.args == (code,)
            ),
            astra_intake.SUBSCRIPTION,
        )
    finally:
        runtime.invalidate_allowance()
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="nexus-engine-agent-paper-readiness", allow_abbrev=False)
    parser.add_argument(
        "--check-sdk-quota", action="store_true", help="核对当前 Astra SDK 余量及下个窗口的本地授权"
    )
    parser.add_argument(
        "--refresh-schwab-if-needed",
        action="store_true",
        help="仅在原刷新窗口内尝试一次 Schwab 续期，成功会更新本地令牌",
    )
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    args = parser.parse_args(argv)
    try:
        root = args.repo_root.resolve()
        if not (root / "infra/compose.yaml").is_file():
            raise LocalStackConfigurationError("REPOSITORY_ROOT_INVALID")
        _validate_local_env(root, root / "infra/.env.local")
        settings: EngineSettings
        probe = args.check_sdk_quota or args.refresh_schwab_if_needed
        if probe:
            from nexus.ops.agent_paper_loop import _FileEngineSettings, load_local_host_environment
            from nexus.ops.fosun_local import local_read_environment

            environment = load_local_host_environment(root, {}, env_file=root / "infra/.env.local")
            settings = _FileEngineSettings.model_validate(local_read_environment(environment))
        else:
            environment = load_local_environment(root, {})
            settings = local_read_settings(environment)
        account_id = UUID(environment.get("NEXUS_AGENT_PAPER_ACCOUNT_ID", ""))
        batch_id = UUID(environment.get("NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID", ""))
        result = asyncio.run(_inspect(settings, account_id=account_id, batch_id=batch_id))
        next_open = result.get("next_market_open_at")
        next_decision = result.get("next_scheduled_decision_at")

        def authentication_now() -> dict[str, str | None]:
            return _schwab_authentication(
                root,
                environment,
                now=datetime.now(UTC),
                market_open_at=datetime.fromisoformat(str(result["market_open_at"])),
                scheduled_decision_at=datetime.fromisoformat(str(result["scheduled_decision_at"])),
                next_market_open_at=datetime.fromisoformat(next_open)
                if isinstance(next_open, str)
                else None,
                next_scheduled_decision_at=(
                    datetime.fromisoformat(next_decision)
                    if isinstance(next_decision, str)
                    else None
                ),
            )

        authentication = authentication_now()
        checked = True
        if probe:
            # Static inspection still has zero external requests. The SDK and a
            # concurrent refresh owner make total request counts indeterminate.
            result["static_external_requests"] = result.pop("external_requests")
            result["external_requests"] = None
            result["model_requests_submitted"] = 0
            if args.refresh_schwab_if_needed:
                outcome = asyncio.run(_ensure_access(root, environment))
                result["schwab_refresh"] = outcome
                checked = outcome != "blocked"
            if args.check_sdk_quota:
                target = authentication["target_scheduled_decision_at"]
                quota = asyncio.run(_check_quota(environment, datetime.fromisoformat(str(target))))
                result["astra_sdk"] = quota
                checked = checked and quota["status"] == "checked"
            authentication = authentication_now()
        result["authentication"] = authentication
    except (KeyError, TypeError, ValueError, LocalStackConfigurationError):
        print(json.dumps({"status": "blocked", "error_code": "AGENT_PAPER_READINESS_INVALID"}))
        return 1
    except Exception:
        print(json.dumps({"status": "blocked", "error_code": "AGENT_PAPER_READINESS_UNAVAILABLE"}))
        return 1
    print(json.dumps(result, sort_keys=True))
    # Routine expiry can be handled at capture. A broken store or unresolved
    # refresh must remain visible even when the static research inputs are ready.
    return (
        0
        if (
            checked
            and result["status"] == "ready_static"
            and authentication["local_access_token"] in {"current", "refresh_required"}
            and authentication["remote_authentication"] == "not_checked"
        )
        else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
