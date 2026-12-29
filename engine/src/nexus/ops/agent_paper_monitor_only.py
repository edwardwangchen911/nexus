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
from nexus.monitoring.host import CLOSED_RECONCILIATION_DEFERRED, PriceMonitorCoordinator
from nexus.ops.heartbeat_diagnostics import (
    FirstPulsePhase,
    FirstPulseTrace,
    heartbeat_failure_fields,
)
from nexus.ops.monitor_disclosure_refresh import refresh_disclosure_observations
from nexus.ops.preparation_diagnostics import exception_code
from nexus.paper.host_probe_state import (
    MonitorReplacement,
    bark_hold_exists,
    confirm_monitor_synthesis_activation,
    latest_probe_state,
    monitor_activation_bark_hold,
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
                    **(
                        {"event": "research.monitor.reconciliation_deferred", "reason": code}
                        if code == CLOSED_RECONCILIATION_DEFERRED and not sec_only and not sources
                        else {"event": "research.monitor.scan_failed", "error_code": code}
                    ),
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
    verify_witnessed_readback: Callable[[], None] | None = None,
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
        expected = None
        first_seen_at = clock()
        from nexus.ops.split_exit_evidence import HELD_OBSERVED, INTERRUPTED, OBSERVED
        from nexus.paper.split_idle import (
            refresh_observed_pulse,
            require_fresh_publication,
            stage_observed_pulse,
        )

        evidence = getattr(replacement, "idle_split", None)
        observed = isinstance(evidence, dict) and evidence.get("contract") in (
            OBSERVED,
            HELD_OBSERVED,
            INTERRUPTED,
        )
        witnessed = isinstance(evidence, dict) and evidence.get("contract") in (
            HELD_OBSERVED,
            INTERRUPTED,
        )
        binding: tuple[str, UUID] | None = None
        idle_successor = getattr(replacement, "idle_successor", None) is not None
        if idle_successor:
            if (
                replacement is None
                or verify_witnessed_readback is None
                or verify_synthesis_ancestry is None
                or replacement.attempt == operation_id
                or replacement.sdk_loss_source(settings) is not replacement
            ):
                raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
            binding = (replacement.digest, operation_id)
        elif witnessed:
            if (
                replacement is None
                or verify_witnessed_readback is None
                or replacement.attempt == operation_id
                or not replacement.sdk_research_exit(settings)
            ):
                raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
            binding = (replacement.digest, operation_id)
        factory = session_factory(settings)
    except (Exception, asyncio.CancelledError) as error:
        _report_first_pulse(trace, commit, error)
        raise
    completed = False

    async def verify_ancestry() -> None:
        if verify_synthesis_ancestry is None:
            raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
        await asyncio.to_thread(verify_synthesis_ancestry)

    try:
        try:
            first_heartbeat_limit = (
                90
                if replacement is not None and replacement.allows_proven_natural_monitor_holds
                else 29
            )
            trace.mark(FirstPulsePhase.TRANSACTION)
            async with asyncio.timeout(first_heartbeat_limit), factory.begin() as db:
                trace.mark(FirstPulsePhase.SCHEMA)
                head = await db.scalar(text("SELECT version_num FROM alembic_version"))
                if head != CURRENT_MIGRATION_HEAD:
                    raise ValueError("AGENT_PAPER_RECOVERY_SCHEMA_MISMATCH")
                trace.mark(FirstPulsePhase.ACCOUNT_LOCK)
                await lock_portfolio_account(db, account_id)
                if replacement is not None and replacement.unpublished_monitor is not None:
                    from nexus.ops.monitor_unpublished import require_unpublished_monitor

                    pending_id, pending_start = replacement.unpublished_monitor
                    if (
                        operation_id in (pending_id, replacement.attempt)
                        or not replacement.source_is_research
                        or replacement.sealed_history is None
                        or replacement.source_exit_hash is None
                        or replacement.clean_stop is not None
                        or pending_start.date() != clock().astimezone(UTC).date()
                    ):
                        raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
                    await verify_ancestry()
                    await require_unpublished_monitor(
                        db, attempt_id=pending_id, started_at=pending_start
                    )
                if replacement is not None and replacement.sdk_research_exit(settings):
                    await verify_ancestry()
                trace.mark(FirstPulsePhase.WRITE)
                if observed:
                    first_seen_at = clock()
                    await stage_observed_pulse(
                        db,
                        worker=worker,
                        version=version,
                        started=started_at,
                        seen=first_seen_at,
                        v4_binding=binding,
                    )
                else:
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
                candidate = await publish_monitor_only_start(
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
                            or replacement.clean_synthesis is not None
                            or replacement.sealed_monitor_exit
                        )
                        else {}
                    ),
                )
                # The heartbeat reports completion of the actual locked proof,
                # not the earlier instant when that proof started.
                trace.mark(FirstPulsePhase.RECHECK)
                if replacement is not None and (
                    replacement.unpublished_monitor is not None
                    or replacement.sdk_research_exit(settings)
                ):
                    await verify_ancestry()
                await asyncio.to_thread(verify_activation)
                first_seen_at = clock()
                trace.mark(FirstPulsePhase.REFRESH)
                if observed:
                    await refresh_observed_pulse(
                        db, worker=worker, seen=first_seen_at, v4_binding=binding
                    )
                else:
                    await upsert_worker_heartbeat(
                        db,
                        queue=QueueName.AGENT_PAPER,
                        worker_id=worker,
                        process_version=version,
                        migration_head=CURRENT_MIGRATION_HEAD,
                        started_at=started_at,
                        seen_at=first_seen_at,
                    )
                trace.mark(FirstPulsePhase.FLUSH)
                await db.flush()
                if observed:
                    await require_fresh_publication(
                        db, worker=worker, seen=first_seen_at, committed=False
                    )
                trace.mark(FirstPulsePhase.COMMIT)
                commit = "unknown"
                expected = candidate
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
            if observed:
                await require_fresh_publication(
                    db, worker=worker, seen=first_seen_at, committed=True
                )
            if replacement is not None and replacement.synthesis_hold is not None:
                await confirm_monitor_synthesis_activation(db, account_id, expected, replacement)
            if replacement is not None and replacement.sdk_loss_source(settings) is not None:
                hold = await monitor_activation_bark_hold(db, account_id, expected)
                if replacement.idle_split is not None or idle_successor:
                    if (
                        hold is not None
                        or not replacement.sealed_history
                        or not await db.scalar(
                            select(bark_hold_exists(sealed_history=replacement.sealed_history))
                        )
                    ):
                        raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
                elif (
                    hold is None or hold.response_payload.get("seal") != replacement.sealed_history
                ):
                    raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
            if binding is not None:
                if (
                    replacement is None
                    or verify_witnessed_readback is None
                    or binding != (replacement.digest, operation_id)
                    or expected.operation_id != str(operation_id)
                    or expected.worker != worker
                ):
                    raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")
                # Read back the exact source and successor, independent of the
                # publishing transaction. A match cannot authorize research.
                await asyncio.to_thread(verify_witnessed_readback)
                await asyncio.to_thread(verify_activation)
                await require_fresh_publication(
                    db, worker=worker, seen=first_seen_at, committed=True
                )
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
                        # Only this recurring monitor pulse uses the same database
                        # clock as its admission, freshness and completion checks.
                        seen_at=None,
                        expected_hold=expected,
                        verify_held_activation=verify_activation,
                    )
                if shutdown.is_set():
                    break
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
