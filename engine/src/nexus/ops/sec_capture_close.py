"""Close the reviewed AAPL SEC collection after a verified clean host stop."""

import argparse
import asyncio
import hashlib
import json
import os
import stat
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.ops.agent_paper_loop import (
    _FileEngineSettings,
    acquire_agent_paper_lock,
    agent_paper_host_identity,
    load_agent_paper_service_environment,
)
from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.agent_paper_recovery import (
    require_monitor_replacement_process_quiescence,
    require_research_bark_disabled,
)
from nexus.ops.local_stack import _checkout_revision, _validate_local_env
from nexus.ops.managed_exit_reconciliation import _load_service, read_clean_monitor_stop
from nexus.ops.manual_paper import _require_maintenance_code
from nexus.paper.history_seal import require_research_intake_processes_quiescent
from nexus.paper.host_probe_state import MonitorOnlyState, latest_probe_state
from nexus.paper.manual_preparation_close import preparation_service_control_lock
from nexus.paper.sec_capture_close import (
    BLOCKED,
    ISSUER,
    ORIGINALS,
    SLOT,
    SOURCE_SCHEMA,
    append_capture_close,
    exact_claim,
    maintenance_operation,
    read_capture_close,
)
from nexus.paper.target_service import try_lock_portfolio_account
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.persistence.models.runtime import AuditEvent, WorkerHeartbeat
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings

SOURCE_REVISION = "7ab6d634060c26df3dd11eb5a9fc230c7a5acb8e"
ARCHIVE_RESULT = "99435936841e59447b1dff5ef736426ac96d5c1e688c5899ebf1a470cf68fa98"


def _verify_code(root: Path, revision: str | None) -> None:
    _require_maintenance_code(root, revision)
    source = Path(__file__).resolve()
    relative = source.relative_to(root).as_posix()
    if (
        subprocess.check_output(
            ("git", "-C", str(root), "show", f"{revision}:{relative}"),
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
        != source.read_bytes()
    ):
        raise ValueError(BLOCKED)


def _verify_originals(root: Path, claim: AuditEvent) -> None:
    operation = UUID(str(claim.payload["operation_id"]))
    collection = root / ".secrets/research-monitor-collections" / f"index-{ISSUER}-{operation}"
    if claim.payload.get("archive_dir") != str(collection) or collection.resolve() != collection:
        raise ValueError(BLOCKED)
    directory_fd = os.open(collection, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        directory = os.fstat(directory_fd)
        if directory.st_uid != os.getuid() or stat.S_IMODE(directory.st_mode) != 0o700:
            raise ValueError(BLOCKED)
        for name, expected in {**ORIGINALS, "result.json": ARCHIVE_RESULT}.items():
            size_limit = 8 * 1024 * 1024
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
            with os.fdopen(fd, "rb") as stream:
                info = os.fstat(stream.fileno())
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_uid != os.getuid()
                    or stat.S_IMODE(info.st_mode) != 0o600
                    or info.st_nlink != 1
                    or info.st_size > size_limit
                ):
                    raise ValueError(BLOCKED)
                content = stream.read(size_limit + 1)
                if len(content) != info.st_size or hashlib.sha256(content).hexdigest() != expected:
                    raise ValueError(BLOCKED)
    finally:
        os.close(directory_fd)

    log = Path.home() / "Library/Logs/nexus-agent-paper/service.stderr.log"
    with log.open("rb") as stream:
        match = 0
        for line in stream:
            if line.startswith(b"{") and SLOT.encode() in line:
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if isinstance(event, dict) and (
                    event.get("event"),
                    event.get("failure_code"),
                    event.get("failure_point"),
                    event.get("scheduled_at"),
                ) == ("research.monitor.disclosure_refresh_failed", "TIMEOUT", "collect", SLOT):
                    match += 1
    if match != 1:
        raise ValueError(BLOCKED)


def _clean_stop(
    root: Path, env_file: Path, config_hash: str
) -> tuple[str, dict[str, object], datetime, str]:
    clean = read_clean_monitor_stop(root, env_file, same_boot=True, checked_config_hash=config_hash)
    if clean is None:
        raise ValueError(BLOCKED)
    digest, attempt, schema, exited_at = clean
    manager = _load_service(root)._recovery_module()
    state = manager.read(root)
    if (
        schema != SOURCE_SCHEMA
        or attempt.get("runtime_mode") != "monitor_only"
        or attempt.get("revision") != SOURCE_REVISION
        or state is None
        or state.get("desired") != "disabled"
        or state.get("attempt") is not None
    ):
        raise ValueError(BLOCKED)
    exit_proof = manager.activation_receipt(root, state, attempt, include_file_identity=True)
    if exit_proof is None:
        raise ValueError(BLOCKED)
    receipt, file_identity = exit_proof
    seconds, nanoseconds = divmod(file_identity[2], 1_000_000_000)
    receipt_exited_at = datetime.fromtimestamp(seconds, tz=UTC).replace(
        microsecond=nanoseconds // 1000
    )
    if (
        receipt.get("phase") != "exited"
        or receipt.get("reason") != "stop_requested"
        or exited_at != receipt_exited_at
        or read_clean_monitor_stop(root, env_file, same_boot=True, checked_config_hash=config_hash)
        != clean
    ):
        raise ValueError(BLOCKED)
    # Match the existing clean-stop encoding and retain nanosecond file identity.
    activation_bytes = json.dumps(exit_proof, sort_keys=True).encode("utf-8")
    return digest, attempt, exited_at, hashlib.sha256(activation_bytes).hexdigest()


async def _source(
    session: AsyncSession, settings: EngineSettings, attempt: UUID
) -> tuple[AuditEvent, WorkerHeartbeat]:
    account = settings.agent_paper_account_id
    if account is None:
        raise ValueError(BLOCKED)
    worker, version = agent_paper_host_identity(
        settings.model_copy(update={"release_revision": SOURCE_REVISION}),
        worker_id=f"agent-paper-loop-{attempt}",
        account_id=account,
    )
    state = await latest_probe_state(session, account)
    heartbeat = await session.scalar(
        select(WorkerHeartbeat).where(
            WorkerHeartbeat.queue == "agent_paper", WorkerHeartbeat.worker_id == worker
        )
    )
    if (
        not isinstance(state, MonitorOnlyState)
        or (state.operation_id, state.worker, state.version) != (str(attempt), worker, version)
        or heartbeat is None
        or heartbeat.process_version != version
        or heartbeat.started_at != datetime.fromisoformat(state.started)
    ):
        raise ValueError(BLOCKED)
    claim = await exact_claim(session, account, heartbeat)
    if claim is None:
        raise ValueError(BLOCKED)
    return claim, heartbeat


async def _run(
    settings: EngineSettings, root: Path, env_file: Path, *, check_only: bool
) -> dict[str, object]:
    config_hash = hashlib.sha256(env_file.read_bytes()).hexdigest()
    clean = _clean_stop(root, env_file, config_hash)
    stop_hash, active, exited_at, activation_exit = clean
    attempt = UUID(str(active["id"]))
    account = settings.agent_paper_account_id
    if account is None or not settings.agent_paper_cycle_enabled:
        raise ValueError(BLOCKED)
    _validate_local_database(settings.database_url)
    require_research_intake_processes_quiescent(settings)
    require_monitor_replacement_process_quiescence()
    require_research_bark_disabled(env_file)
    factory = session_factory(settings)
    commit_started = False
    try:
        try:
            async with factory.begin() as session:
                await session.execute(text("SET LOCAL statement_timeout='5s'"))
                await session.execute(text("SET LOCAL lock_timeout='1s'"))
                if (
                    await session.scalar(
                        text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:key,0))"),
                        {"key": SCHEMA_ADMISSION_LOCK_KEY},
                    )
                    is not True
                ):
                    raise ValueError(BLOCKED)
                await session.execute(text("LOCK TABLE public.alembic_version IN SHARE MODE"))
                if (
                    await session.scalar(text("SELECT version_num FROM alembic_version"))
                    != CURRENT_MIGRATION_HEAD
                    or CURRENT_MIGRATION_HEAD != SOURCE_SCHEMA
                    or not await try_lock_portfolio_account(session, account)
                ):
                    raise ValueError(BLOCKED)
                claim, heartbeat = await _source(session, settings, attempt)
                _verify_originals(root, claim)
                await append_capture_close(
                    session,
                    claim,
                    heartbeat,
                    attempt,
                    exited_at,
                    stop_hash,
                    activation_exit,
                    check_only=check_only,
                )
                _verify_code(root, settings.release_revision)
                require_research_intake_processes_quiescent(settings)
                require_research_bark_disabled(env_file)
                if _clean_stop(root, env_file, config_hash) != clean:
                    raise ValueError(BLOCKED)
                commit_started = not check_only
        except Exception:
            if not commit_started:
                raise
        # Use a fresh physical connection even after an apparently successful commit.
        await factory.kw["bind"].dispose()
        async with factory.begin() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            await session.execute(text("SET LOCAL statement_timeout='5s'"))
            claim, heartbeat = await _source(session, settings, attempt)
            now = await session.scalar(text("SELECT clock_timestamp()"))
            if not isinstance(now, datetime) or _clean_stop(root, env_file, config_hash) != clean:
                raise ValueError(BLOCKED)
            result = await read_capture_close(
                session, claim, heartbeat, attempt, exited_at, stop_hash, now=now
            )
            if result is None and not check_only:
                raise RuntimeError("SEC_CAPTURE_CLOSE_RESULT_UNKNOWN")
            return {
                "status": "already_recorded"
                if check_only and result
                else ("ready" if check_only else "recorded"),
                "operation": maintenance_operation(claim, stop_hash),
                "event_id": None if result is None else str(result.id),
                "event_hash": None if result is None else result.event_hash,
                "claim_id": str(claim.id),
                "outcome": "unknown",
                "external_requests": 0,
            }
    except Exception as error:
        if commit_started:
            raise RuntimeError("SEC_CAPTURE_CLOSE_RESULT_UNKNOWN") from error
        raise
    finally:
        await factory.kw["bind"].dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument("--check-only", action="store_true")
    args = parser.parse_args()
    try:
        root = args.repo_root.resolve()
        env_file = _validate_local_env(root, root / "infra/.env.local")
        revision = _checkout_revision(root)
        _verify_code(root, revision)
        environment = load_agent_paper_service_environment(root, {}, env_file=env_file)
        if revision is None:
            raise ValueError(BLOCKED)
        environment["NEXUS_RELEASE_REVISION"] = revision
        settings = _FileEngineSettings.model_validate(environment)
        with preparation_service_control_lock(root, revision), acquire_agent_paper_lock():
            result = asyncio.run(_run(settings, root, env_file, check_only=args.check_only))
    except Exception as error:
        unknown = str(error) == "SEC_CAPTURE_CLOSE_RESULT_UNKNOWN"
        print(
            json.dumps(
                {
                    "status": "unknown" if unknown else "blocked",
                    "error_code": "SEC_CAPTURE_CLOSE_RESULT_UNKNOWN" if unknown else BLOCKED,
                    "external_requests": 0,
                }
            )
        )
        return 2
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
