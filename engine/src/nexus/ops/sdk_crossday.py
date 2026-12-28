"""Verify one stopped, direct SDK monitor successor before releasing a prior-day hold."""

import argparse
import asyncio
import hashlib
import json
import re
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.jobs.models import job_input_hash
from nexus.ops import agent_paper_recovery as recovery
from nexus.ops.agent_paper_loop import (
    _FileEngineSettings,
    acquire_agent_paper_lock,
    agent_paper_host_identity,
    load_agent_paper_service_environment,
)
from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.astra_subscription import sdk_configured
from nexus.ops.local_stack import _checkout_revision, _validate_local_env
from nexus.ops.managed_exit_reconciliation import _load_service, read_clean_monitor_stop
from nexus.ops.sdk_execution_close import PROJECT, _verify_sources
from nexus.paper.history_seal import require_research_intake_processes_quiescent
from nexus.paper.host_probe_state import MonitorOnlyState, latest_probe_state
from nexus.paper.manual_entry import manual_host_scope
from nexus.paper.sdk_crossday import Handoff, read_release, release
from nexus.paper.sdk_execution_loss import BLOCKED, SourceExit
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings

UNKNOWN = "SDK_CROSSDAY_COMMIT_UNKNOWN"
_SCHEMA = "0162_sdk_astra_budget"


@dataclass(frozen=True)
class _Lineage:
    source: SourceExit
    monitor: UUID
    parent: UUID
    seal: str
    lineage: str
    v6: str
    v8: str
    revision: str
    generation: str
    parent_exited_at: datetime


def _chain(
    service: ModuleType, root: Path, env_file: Path, settings: EngineSettings, attempt: UUID
) -> _Lineage:
    """Reconstruct the immutable chain only. This gives no stop or release authority."""
    manager = service._recovery_module()
    helper = service._reconciliation_module()
    state = manager.read(root)
    boot = manager.boot_id()
    if (
        not state
        or not sdk_configured(settings)
        or not settings.agent_paper_cycle_enabled
        or settings.agent_paper_account_id is None
        or state.get("root") != str(root)
        or state.get("env_file") != str(env_file)
        or state.get("project") != PROJECT
        or state.get("boot") != boot
        or state.get("schema") != CURRENT_MIGRATION_HEAD
        or CURRENT_MIGRATION_HEAD != _SCHEMA
        or state.get("attempt") is not None
        or state.get("unconfirmed_exit") is not None
        or state.get("exit_reconciliation") is not None
        or state.get("research_profile_transition") is not None
        or state.get("sdk_astra_config_hash") != state.get("config_hash")
        or hashlib.sha256(env_file.read_bytes()).hexdigest() != state.get("config_hash")
        or len(state["attempts"]) < 3
    ):
        raise ValueError(BLOCKED)
    research, parent, monitor = state["attempts"][-3:]
    if (
        state.get("active_attempt") != monitor
        or monitor.get("id") != str(attempt)
        or state.get("revision") != monitor.get("revision")
        or monitor.get("runtime_mode") != "monitor_only"
        or any(
            k in monitor
            for k in (
                "clean_monitor_seal",
                "clean_monitor_stop",
                "clean_synthesis_parent",
                "profile_transition",
                "verified_sdk_parent",
            )
        )
    ):
        raise ValueError(BLOCKED)
    seal = helper.archived_sealed_exit_monitor_seal(root, state, monitor, boot)
    if seal is None:
        raise ValueError(BLOCKED)
    # The v8 producer must itself be the one successful, immediate v6 consumer.
    proof, v8 = helper._archived_monitor_proof(root, state, monitor, boot)
    producer = proof["capture"]["producer"]
    if (
        proof["version"] != 8
        or producer["active_attempt"] != parent
        or producer["schema"] != _SCHEMA
        or proof["observed_readiness"].get("subscription_dispatch_ready") is not False
        or proof["observed_readiness"].get("scope_hash") != manual_host_scope(settings)
        or proof["monitor_sealed_exit"].get("seal") != seal
    ):
        raise ValueError(BLOCKED)
    previous = {**state, "active_attempt": parent, "instance": producer["instance"]}
    verified = helper.sdk_monitor_source(root, previous, parent)
    original = verified["verified_sdk_parent"]
    v6 = original["digest"]
    if (
        original["attempt"] != research
        or original["scope"] != manual_host_scope(settings)
        or proof["monitor_sealed_exit"].get("sdk_parent") != v6
        or verified.get("clean_monitor_seal") != seal
    ):
        raise ValueError(BLOCKED)
    receipt, receipt_hash = helper._terminal_receipt(root, research)
    if (
        receipt_hash != original["exit_hash"]
        or receipt["exit_code"] != "AGENT_PAPER_LOOP_RESULT_UNKNOWN"
        or receipt["pid"] != parent["old_instance"]["pid"]
        or receipt["process_started"] != parent["old_instance"]["started"]
        or not original["exited"] < proof["monitor_sealed_exit"]["exit_at"]
        or manager.read(root) != state
    ):
        raise ValueError(BLOCKED)
    source = SourceExit(
        UUID(research["id"]),
        research["revision"],
        receipt_hash,
        datetime.fromtimestamp(original["exited"], UTC),
    )
    source.fields()
    lineage = job_input_hash(
        {"purpose": "sdk_crossday_v1", "v6": v6, "v8": v8, "monitor": str(attempt)}
    )
    return _Lineage(
        source,
        attempt,
        UUID(parent["id"]),
        seal,
        lineage,
        v6,
        v8,
        monitor["revision"],
        state["generation"],
        datetime.fromtimestamp(proof["monitor_sealed_exit"]["exit_at"], UTC),
    )


def _capture(
    service: ModuleType, root: Path, env_file: Path, settings: EngineSettings, attempt: UUID
) -> tuple[Handoff, _Lineage]:
    manager = service._recovery_module()
    state = manager.read(root)
    if (
        not state
        or state.get("desired") not in {"disabled", "maintenance"}
        or state.get("stopped_confirmed") is not True
    ):
        raise ValueError(BLOCKED)
    chain = _chain(service, root, env_file, settings, attempt)
    clean = read_clean_monitor_stop(
        root, env_file, same_boot=True, checked_config_hash=state["config_hash"]
    )
    if clean is None:
        raise ValueError(BLOCKED)
    digest, current, schema, stopped_at = clean
    if (
        schema != _SCHEMA
        or current != {**state["active_attempt"], "clean_monitor_seal": chain.seal}
        or not re.fullmatch("[0-9a-f]{64}", digest)
        or stopped_at <= chain.parent_exited_at
        or manager.read(root) != state
    ):
        raise ValueError(BLOCKED)
    return Handoff(
        source=chain.source,
        monitor=attempt,
        parent=chain.parent,
        seal=chain.seal,
        stop=digest,
        stopped_at=stopped_at,
        lineage=chain.lineage,
    ), chain


async def _probe(
    db: AsyncSession, settings: EngineSettings, account: UUID, chain: _Lineage
) -> MonitorOnlyState:
    state = await latest_probe_state(db, account)
    worker, version = agent_paper_host_identity(
        settings.model_copy(update={"release_revision": chain.revision}),
        worker_id=f"agent-paper-loop-{chain.monitor}",
        account_id=account,
    )
    if (
        type(state) is not MonitorOnlyState
        or state.admitting
        or state.operation_id != str(chain.monitor)
        or (state.worker, state.version) != (worker, version)
    ):
        raise ValueError(BLOCKED)
    return state


async def _run(
    settings: EngineSettings,
    cycle: UUID,
    expected: str | None,
    capture: Callable[[], tuple[Handoff, _Lineage]],
    *,
    read_only: bool = False,
) -> dict[str, object]:
    account = settings.agent_paper_account_id
    if (
        account is None
        or (read_only and expected is None)
        or (expected is not None and not re.fullmatch("[a-f0-9]{64}", expected))
    ):
        raise ValueError(BLOCKED)
    snapshot = capture()
    handoff, chain = snapshot
    factory = session_factory(settings)
    committing = False
    digest = expected
    try:
        if not read_only:
            try:
                async with factory.begin() as db:
                    await db.execute(text("SET LOCAL statement_timeout='6s'"))
                    await db.execute(text("SET LOCAL lock_timeout='1s'"))
                    prior = await _probe(db, settings, account, chain)
                    status, digest = await release(
                        db, account=account, cycle=cycle, handoff=handoff, expected=expected
                    )
                    if (
                        not re.fullmatch("[a-f0-9]{64}", digest)
                        or (expected is not None and digest != expected)
                        or status not in {"eligible", "released", "already_released"}
                        or status == "released"
                        and expected is None
                        or status == "eligible"
                        and expected is not None
                        or await _probe(db, settings, account, chain) != prior
                        or capture() != snapshot
                    ):
                        raise ValueError(BLOCKED)
                    if status != "released":
                        await db.rollback()
                        if status == "eligible":
                            return {"status": status, "precondition": digest}
                    committing = status == "released"
            except (Exception, asyncio.CancelledError):
                if not committing:
                    raise
            # A lost COMMIT response has exactly one recovery path: independent readback.
            await factory.kw["bind"].dispose()
        if digest is None:
            raise ValueError(BLOCKED)
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION READ ONLY"))
            await db.execute(text("SET LOCAL TIME ZONE 'UTC'"))
            await db.execute(text("SET LOCAL statement_timeout='6s'"))
            await _probe(db, settings, account, chain)
            if (
                not await read_release(
                    db, account=account, cycle=cycle, handoff=handoff, expected=digest
                )
                or capture() != snapshot
            ):
                raise ValueError(BLOCKED)
        return {
            "status": "confirmed" if committing or read_only else "already_released",
            "usage": "unknown",
        }
    except (Exception, asyncio.CancelledError) as err:
        if committing or read_only:
            raise RuntimeError(UNKNOWN) from err
        raise
    finally:
        try:
            await factory.kw["bind"].dispose()
        except (Exception, asyncio.CancelledError) as err:
            if committing or read_only:
                raise RuntimeError(UNKNOWN) from err
            raise


def _verify_code(root: Path, revision: str) -> None:
    _verify_sources(root, revision)
    # Under python -m this file is __main__, outside the nexus.* module inventory.
    source = Path(__file__).resolve()
    if (
        subprocess.check_output(
            ["git", "-C", str(root), "show", f"{revision}:{source.relative_to(root).as_posix()}"],
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
        != source.read_bytes()
    ):
        raise ValueError(BLOCKED)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument("--cycle", type=UUID, required=True)
    parser.add_argument("--attempt", type=UUID, required=True)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--check-only", action="store_true")
    modes.add_argument("--record-proof")
    modes.add_argument("--read-proof")
    args = parser.parse_args()
    try:
        root = args.repo_root.resolve()
        env_file = _validate_local_env(root, root / "infra/.env.local")
        revision = _checkout_revision(root)
        if revision is None:
            raise ValueError(BLOCKED)
        _verify_code(root, revision)
        environment = load_agent_paper_service_environment(root, {}, env_file=env_file)
        environment["NEXUS_RELEASE_REVISION"] = revision
        settings = _FileEngineSettings.model_validate(environment)
        _validate_local_database(settings.database_url)
        service = _load_service(root)

        def capture() -> tuple[Handoff, _Lineage]:
            _verify_code(root, revision)
            recovery.require_research_bark_disabled(env_file)
            recovery.require_monitor_replacement_process_quiescence()
            require_research_intake_processes_quiescent(settings)
            return _capture(service, root, env_file, settings, args.attempt)

        with service._service_control_lock(), acquire_agent_paper_lock():
            result = asyncio.run(
                _run(
                    settings,
                    args.cycle,
                    args.record_proof if args.read_proof is None else args.read_proof,
                    capture,
                    read_only=args.read_proof is not None,
                )
            )
    except Exception as error:
        print(
            json.dumps(
                {
                    "status": "unknown" if str(error) == UNKNOWN else "blocked",
                    "external_requests": 0,
                    "execution_locked": True,
                }
            )
        )
        return 2
    print(json.dumps({**result, "external_requests": 0, "execution_locked": True}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
