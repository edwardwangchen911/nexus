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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="nexus-engine-agent-paper-readiness")
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    args = parser.parse_args(argv)
    try:
        root = args.repo_root.resolve()
        if not (root / "infra/compose.yaml").is_file():
            raise LocalStackConfigurationError("REPOSITORY_ROOT_INVALID")
        _validate_local_env(root, root / "infra/.env.local")
        environment = load_local_environment(root, {})
        settings = local_read_settings(environment)
        account_id = UUID(environment.get("NEXUS_AGENT_PAPER_ACCOUNT_ID", ""))
        batch_id = UUID(environment.get("NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID", ""))
        result = asyncio.run(_inspect(settings, account_id=account_id, batch_id=batch_id))
        next_open = result.get("next_market_open_at")
        next_decision = result.get("next_scheduled_decision_at")
        authentication = _schwab_authentication(
            root,
            environment,
            now=datetime.now(UTC),
            market_open_at=datetime.fromisoformat(str(result["market_open_at"])),
            scheduled_decision_at=datetime.fromisoformat(str(result["scheduled_decision_at"])),
            next_market_open_at=datetime.fromisoformat(next_open)
            if isinstance(next_open, str)
            else None,
            next_scheduled_decision_at=(
                datetime.fromisoformat(next_decision) if isinstance(next_decision, str) else None
            ),
        )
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
            result["status"] == "ready_static"
            and authentication["local_access_token"] in {"current", "refresh_required"}
            and authentication["remote_authentication"] == "not_checked"
        )
        else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
