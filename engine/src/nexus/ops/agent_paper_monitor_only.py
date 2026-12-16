"""Managed SEC source capture under a durable denial of paid work."""

import asyncio
import json
import subprocess
import sys
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from time import monotonic_ns
from typing import TYPE_CHECKING, Literal
from uuid import UUID

from sqlalchemy import select, text

from nexus.jobs.models import QueueName
from nexus.jobs.repository import upsert_worker_heartbeat
from nexus.monitoring.host import PriceMonitorCoordinator
from nexus.ops.heartbeat_diagnostics import (
    FirstPulsePhase,
    FirstPulseTrace,
    heartbeat_failure_fields,
)
from nexus.ops.monitor_disclosure_refresh import refresh_disclosure_observations
from nexus.ops.preparation_diagnostics import exception_code
from nexus.paper.host_probe_state import (
    MonitorReplacement,
    confirm_monitor_synthesis_activation,
    latest_probe_state,
    publish_monitor_only_start,
)
from nexus.paper.manual_entry import manual_host_scope
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.runtime import WorkerHeartbeat
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings

if TYPE_CHECKING:
    from nexus.ops.agent_paper_loop import AgentPaperLoopAction


def report_monitor_diagnostic(
    bucket: datetime, code: str, sources: tuple[str, ...], *, sec_only: bool = False
) -> None:
    """Report fixed codes at completion, even if the next heartbeat never arrives."""
    try:
        print(
            json.dumps(
                {
                    "event": "research.monitor.scan_failed",
                    "error_code": code,
                    "scheduled_at": bucket.isoformat(),
                    **({"incomplete_sources": sources} if sources else {}),
                    **({"scope": "sec_only"} if sec_only else {}),
                },
                sort_keys=True,
            ),
            file=sys.stderr,
            flush=True,
        )
    except Exception:
        # A broken diagnostic sink must never change the outcome of a scan.
        return


def sec_only_coordinator(
    capture: Callable[[datetime], Awaitable[object]],
) -> PriceMonitorCoordinator:
    async def no_scan() -> object:
        return {"status": "disabled", "model_requests": 0, "provider_requests": 0}

    return PriceMonitorCoordinator(
        no_scan, prepare=capture, on_diagnostic=partial(report_monitor_diagnostic, sec_only=True)
    )


def _pulse_code(error: BaseException) -> str:
    if isinstance(error, asyncio.CancelledError):
        return "CANCELLED"
    if isinstance(error, subprocess.TimeoutExpired):
        return "DEPENDENCY_TIMEOUT"
    if (
        type(error) is ValueError
        and len(error.args) == 1
        and type(error.args[0]) is str
        and error.args[0]
        in {
            "AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED",
            "AGENT_PAPER_RECOVERY_SCHEMA_MISMATCH",
            "MONITOR_HOST_SCOPE_CHANGED",
            "MANUAL_HOST_NOT_READY",
            "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN",
            "HOST_READ_PROBE_STATE_INVALID",
            "FORMAL_BUDGET_APPLY_REQUIRED",
            "FORMAL_BUDGET_BINDING_INVALID",
        }
    ):
        return error.args[0]
    return exception_code(error)


_CommitStatus = Literal["not_attempted", "unknown", "acknowledged", "verified_by_readback"]


def _report_first_pulse(
    trace: FirstPulseTrace,
    commit: _CommitStatus,
    error: BaseException | None,
    *,
    checking_commit: bool = False,
) -> None:
    """Never infer rollback from a failed transaction exit or failed readback."""
    try:
        event = (
            "agent_paper.monitor_only.first_pulse_commit_unconfirmed"
            if checking_commit
            else "agent_paper.monitor_only.first_pulse_commit_verified"
            if error is None
            else "agent_paper.monitor_only.first_pulse_failed"
        )
        print(
            json.dumps(
                {
                    "event": event,
                    "observed_at": datetime.now(UTC).isoformat(),
                    "commit_status": commit,
                    "code": _pulse_code(error) if error is not None else "READBACK_MATCHED",
                    **trace.fields(),
                },
                sort_keys=True,
            ),
            file=sys.stderr,
            flush=True,
        )
    except Exception:
        # A full disk or a broken diagnostic sink cannot change the recovery path.
        return


def _report_pulse_failure(phase: str, started: int, error: Exception) -> None:
    try:
        print(
            json.dumps(
                {
                    "event": "agent_paper.monitor_only.pulse_failed",
                    "observed_at": datetime.now(UTC).isoformat(),
                    "phase": phase,
                    "phase_elapsed_ms": (monotonic_ns() - started) // 1_000_000,
                    "code": _pulse_code(error),
                    **(heartbeat_failure_fields(error) if phase == "heartbeat" else {}),
                },
                sort_keys=True,
            ),
            file=sys.stderr,
            flush=True,
        )
    except Exception:
        # Diagnostics cannot replace the original failure or authorize a pulse.
        return


async def run_monitor_only(
    settings: EngineSettings,
    *,
    account_id: UUID,
    calendar_authority_id: UUID,
    repo_root: Path,
    env_file: Path | None,
    operation_id: UUID | None,
    verify_activation: Callable[[], None] | None,
    started_at: datetime,
    clock: Callable[[], datetime],
    shutdown: asyncio.Event,
    wait_sleep: Callable[[float], Awaitable[None]],
    replacement: MonitorReplacement | None = None,
    verify_synthesis_ancestry: Callable[[], None] | None = None,
) -> "AgentPaperLoopAction":
    from nexus.ops.agent_paper_loop import (
        AgentPaperLoopAction,
        agent_paper_host_identity,
        heartbeat_agent_paper_loop,
    )
    from nexus.ops.research_monitor import load_host_settings

    if operation_id is None or verify_activation is None or env_file is None:
        raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")

    async def runtime_settings() -> tuple[EngineSettings, dict[str, str]]:
        environment: dict[str, str] = {}
        current = await load_host_settings(
            settings,
            account_id=account_id,
            calendar_authority_id=calendar_authority_id,
            repo_root=repo_root,
            env_file=env_file,
            private_context=environment,
        )
        if (
            not current.agent_paper_cycle_enabled
            or manual_host_scope(current) != manual_host_scope(settings)
            or current.agent_daily_budget_usd != settings.agent_daily_budget_usd
        ):
            raise ValueError("MONITOR_HOST_SCOPE_CHANGED")
        return current, environment

    trace = FirstPulseTrace()
    commit: _CommitStatus = "not_attempted"
    try:
        async with asyncio.timeout(15):
            await asyncio.to_thread(verify_activation)
            trace.mark(FirstPulsePhase.CONFIGURATION)
            await runtime_settings()
        trace.mark(FirstPulsePhase.SETUP)
        worker_id = f"agent-paper-loop-{operation_id}"
        worker, version = agent_paper_host_identity(
            settings, worker_id=worker_id, account_id=account_id
        )
        factory = session_factory(settings)
    except (Exception, asyncio.CancelledError) as error:
        _report_first_pulse(trace, commit, error)
        raise
    expected = None
    completed = False

    async def verify_ancestry() -> None:
        if verify_synthesis_ancestry is None:
            raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
        await asyncio.to_thread(verify_synthesis_ancestry)

    try:
        first_seen_at = clock()
        try:
            trace.mark(FirstPulsePhase.TRANSACTION)
            async with asyncio.timeout(15), factory.begin() as db:
                trace.mark(FirstPulsePhase.SCHEMA)
                head = await db.scalar(text("SELECT version_num FROM alembic_version"))
                if head != CURRENT_MIGRATION_HEAD:
                    raise ValueError("AGENT_PAPER_RECOVERY_SCHEMA_MISMATCH")
                trace.mark(FirstPulsePhase.ACCOUNT_LOCK)
                await lock_portfolio_account(db, account_id)
                trace.mark(FirstPulsePhase.WRITE)
                await upsert_worker_heartbeat(
                    db,
                    queue=QueueName.AGENT_PAPER,
                    worker_id=worker,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    started_at=started_at,
                    seen_at=first_seen_at,
                )
                trace.mark(FirstPulsePhase.PUBLICATION)
                expected = await publish_monitor_only_start(
                    db,
                    trace=trace,
                    account_id=account_id,
                    worker=worker,
                    started=started_at,
                    version=version,
                    operation_id=operation_id,
                    replacement=replacement,
                    **(
                        {"verify_synthesis_ancestry": verify_ancestry}
                        if replacement is not None
                        and (
                            replacement.synthesis_ancestry is not None
                            or replacement.sealed_monitor_exit
                        )
                        else {}
                    ),
                )
                trace.mark(FirstPulsePhase.COMMIT)
                commit = "unknown"
        except Exception as error:
            if expected is None:
                raise
            _report_first_pulse(trace, commit, error, checking_commit=True)
        else:
            commit = "acknowledged"
        trace.mark(FirstPulsePhase.READBACK)
        async with asyncio.timeout(15), factory.begin() as db:
            await db.execute(text("SET TRANSACTION READ ONLY"))
            heartbeat = await db.scalar(
                select(WorkerHeartbeat).where(
                    WorkerHeartbeat.queue == QueueName.AGENT_PAPER.value,
                    WorkerHeartbeat.worker_id == worker,
                )
            )
            if (
                expected is None
                or await latest_probe_state(db, account_id) != expected
                or heartbeat is None
                or heartbeat.started_at != started_at
                or heartbeat.seen_at != first_seen_at
                or heartbeat.process_version != version
                or heartbeat.migration_head != CURRENT_MIGRATION_HEAD
            ):
                raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
            if replacement is not None and replacement.synthesis_hold is not None:
                await confirm_monitor_synthesis_activation(db, account_id, expected, replacement)
        if commit == "unknown":
            commit = "verified_by_readback"
            _report_first_pulse(trace, commit, None)
        completed = True
    except (Exception, asyncio.CancelledError) as error:
        _report_first_pulse(trace, commit, error)
        raise
    finally:
        trace.mark(FirstPulsePhase.CLEANUP)
        try:
            await factory.kw["bind"].dispose()
        except (Exception, asyncio.CancelledError) as error:
            _report_first_pulse(trace, commit, error)
            # Do not replace the original refusal with a secondary disposal error.
            if completed or isinstance(error, asyncio.CancelledError):
                raise

    async def capture(bucket: datetime) -> object:
        await asyncio.to_thread(verify_activation)
        current, environment = await runtime_settings()
        return await refresh_disclosure_observations(
            current,
            account_id=account_id,
            calendar_authority_id=calendar_authority_id,
            scheduled_at=bucket,
            environment=environment,
            repo_root=repo_root,
            restricted_worker=worker,
        )

    monitor = sec_only_coordinator(capture)
    try:
        while not shutdown.is_set():
            phase, phase_started = "activation", monotonic_ns()
            try:
                async with asyncio.timeout(15):
                    await asyncio.to_thread(verify_activation)
                    phase, phase_started = "configuration", monotonic_ns()
                    await runtime_settings()
                    phase, phase_started = "heartbeat", monotonic_ns()
                    await heartbeat_agent_paper_loop(
                        settings,
                        worker_id=worker_id,
                        account_id=account_id,
                        started_at=started_at,
                        seen_at=clock(),
                        expected_hold=expected,
                    )
                phase, phase_started = "monitor_schedule", monotonic_ns()
                monitor.kick(clock())
                phase, phase_started = "wait", monotonic_ns()
                await wait_sleep(15)
            except Exception as error:
                _report_pulse_failure(phase, phase_started, error)
                raise
        return AgentPaperLoopAction.STOP_REQUESTED
    finally:
        await monitor.close()
