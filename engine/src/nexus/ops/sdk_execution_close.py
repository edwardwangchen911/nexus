"""Bind one stopped SDK execution to its original local supervisor. Never dispatch."""

import argparse
import asyncio
import hashlib
import json
import re
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from uuid import UUID

from sqlalchemy import text

from nexus.ops import agent_paper_recovery as recovery
from nexus.ops.agent_paper_loop import (
    _FileEngineSettings,
    acquire_agent_paper_lock,
    load_agent_paper_service_environment,
)
from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.astra_subscription import sdk_configured
from nexus.ops.local_stack import _checkout_revision, _validate_local_env
from nexus.ops.managed_exit_reconciliation import _load_service
from nexus.ops.manual_paper import _require_maintenance_code
from nexus.paper.host_probe_state import ResearchOnlyState, latest_probe_state
from nexus.paper.sdk_execution_loss import BLOCKED, SourceExit, read_execution_loss
from nexus.paper.sdk_execution_maintenance import close_expired
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings

UNKNOWN = "SDK_EXECUTION_CLOSE_COMMIT_UNKNOWN"
PROJECT = "nexus-fosun-live"


def _verify_sources(root: Path, revision: str) -> None:
    _require_maintenance_code(root, revision)
    for path in (
        Path(__file__).resolve(),
        *(
            root / "scripts/macos" / name
            for name in (
                "agent-paper-loop-service.py",
                "agent-paper-reconciliation.py",
                "agent-paper-recovery.py",
            )
        ),
    ):
        if (
            path.resolve() != path
            or subprocess.check_output(
                ["git", "-C", str(root), "show", f"{revision}:{path.relative_to(root).as_posix()}"],
                stderr=subprocess.DEVNULL,
                timeout=5,
            )
            != path.read_bytes()
        ):
            raise ValueError(BLOCKED)


def _capture(
    service: ModuleType, root: Path, env_file: Path, settings: EngineSettings, attempt: UUID
) -> tuple[SourceExit, dict[str, object], str]:
    manager = service._recovery_module()
    helper = service._reconciliation_module()
    state = manager.read(root)
    if not sdk_configured(settings) or not settings.agent_paper_cycle_enabled or not state:
        raise ValueError(BLOCKED)
    active = state.get("active_attempt")
    if (
        not isinstance(active, dict)
        or active.get("id") != str(attempt)
        or active.get("runtime_mode") != "research_only"
        or state.get("desired") != "maintenance"
        or state.get("attempt") is not None
        or state.get("attempts", [])[-1:] != [active]
        or state.get("exit_reconciliation") is not None
        or state.get("research_profile_transition") is not None
        or "profile_transition" in active
        or state.get("revision") != active.get("revision")
        or state.get("schema") != CURRENT_MIGRATION_HEAD
        or state.get("sdk_astra_config_hash") != state.get("config_hash")
        or hashlib.sha256(env_file.read_bytes()).hexdigest() != state.get("config_hash")
    ):
        raise ValueError(BLOCKED)
    capture = helper.capture_exit(service, manager, root, env_file, PROJECT)
    producer = capture["producer"]
    if (
        producer["active_attempt"] != active
        or capture["reconciliation_revision"] != settings.release_revision
        or manager.activation_receipt(root, state, active).get("exit_code")
        != "AGENT_PAPER_LOOP_RESULT_UNKNOWN"
        or manager.read(root) != state
    ):
        raise ValueError(BLOCKED)
    exited = helper.monitor_replacement_exited_at(root, capture, research_exit=True)
    source = SourceExit(
        attempt,
        str(active["revision"]),
        producer["receipt_sha256"],
        datetime.fromtimestamp(exited, UTC),
    )
    source.fields()
    return source, active, str(state["generation"])


async def _quiet(settings: EngineSettings, source: SourceExit, active: dict[str, object]) -> None:
    replacement = await recovery.inspect_monitor_replacement(
        settings,
        active,
        source_schema=CURRENT_MIGRATION_HEAD,
        exited_at=source.exited_at,
        research_exit=True,
        source_exit_hash=source.receipt,
    )
    if (
        not replacement.allows_proven_natural_monitor_holds
        or replacement.attempt != source.host
        or replacement.sealed_history != active.get("clean_monitor_seal")
        or replacement.source_exit_hash != source.receipt
        or not replacement.source_is_research
        or replacement.unpublished_monitor is not None
        or replacement.sealed_monitor_exit
    ):
        raise ValueError(BLOCKED)


async def _run(
    settings: EngineSettings,
    cycle: UUID,
    expected: str | None,
    capture: Callable[[], tuple[SourceExit, dict[str, object], str]],
) -> dict[str, object]:
    account = settings.agent_paper_account_id
    if account is None or (expected is not None and not re.fullmatch("[a-f0-9]{64}", expected)):
        raise ValueError(BLOCKED)
    original = capture()
    source, active, _ = original
    await _quiet(settings, source, active)
    factory = session_factory(settings)
    committing = False
    try:
        try:
            async with factory.begin() as db:
                await db.execute(text("SET LOCAL statement_timeout='6s'"))
                prior = await latest_probe_state(db, account)
                if type(prior) is not ResearchOnlyState or prior.operation_id != str(source.host):
                    raise ValueError(BLOCKED)
                status, digest = await close_expired(
                    db, account=account, cycle_id=cycle, source=source, expected_proof=expected
                )
                if capture() != original or await latest_probe_state(db, account) != prior:
                    raise ValueError(BLOCKED)
                if status == "eligible":
                    return {"status": status, "precondition": digest}
                committing = status == "closed_usage_unknown"
        except Exception:
            if not committing:
                raise
        # Never replay a lost commit. Read the exact proof on a new connection.
        await factory.kw["bind"].dispose()
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION READ ONLY"))
            now = await db.scalar(text("SELECT clock_timestamp()"))
            if (
                not isinstance(now, datetime)
                or not await read_execution_loss(
                    db,
                    account=account,
                    cycle_id=cycle,
                    expected_source=source,
                    expected_proof=digest,
                    now=now,
                )
                or capture() != original
            ):
                raise ValueError(BLOCKED)
            return {"status": "confirmed" if committing else "already_closed", "usage": "unknown"}
    except Exception as err:
        if committing:
            raise RuntimeError(UNKNOWN) from err
        raise
    finally:
        await factory.kw["bind"].dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument("--cycle", type=UUID, required=True)
    parser.add_argument("--attempt", type=UUID, required=True)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--check-only", action="store_true")
    modes.add_argument("--record-proof")
    args = parser.parse_args()
    try:
        root = args.repo_root.resolve()
        env_file = _validate_local_env(root, root / "infra/.env.local")
        revision = _checkout_revision(root)
        if revision is None:
            raise ValueError(BLOCKED)
        _verify_sources(root, revision)
        environment = load_agent_paper_service_environment(root, {}, env_file=env_file)
        environment["NEXUS_RELEASE_REVISION"] = revision
        settings = _FileEngineSettings.model_validate(environment)
        _validate_local_database(settings.database_url)
        service = _load_service(root)

        def capture() -> tuple[SourceExit, dict[str, object], str]:
            _verify_sources(root, revision)
            recovery.require_research_bark_disabled(env_file)
            recovery.require_monitor_replacement_process_quiescence()
            return _capture(service, root, env_file, settings, args.attempt)

        with service._service_control_lock(), acquire_agent_paper_lock():
            result = asyncio.run(_run(settings, args.cycle, args.record_proof, capture))
    except Exception as error:
        print(
            json.dumps(
                {
                    "status": "unknown" if str(error) == UNKNOWN else "blocked",
                    "external_requests": 0,
                }
            )
        )
        return 2
    print(json.dumps({**result, "external_requests": 0, "execution_locked": True}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
