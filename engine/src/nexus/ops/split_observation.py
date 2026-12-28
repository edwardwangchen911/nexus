"""Observation owner for managed research. Never re-create a lost worker."""

from __future__ import annotations

import asyncio
import json
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from nexus.monitoring.host import PriceMonitorCoordinator
from nexus.ops.astra_intake import Intake
from nexus.ops.heartbeat_diagnostics import (
    ActivationTiming,
    HeartbeatPhase,
    heartbeat_failure_fields,
    heartbeat_phase,
)
from nexus.ops.split_process import FAILED, Supervisor
from nexus.paper.account_transaction_turn import set_disclosure_publisher
from nexus.paper.host_probe_state import (
    _SEND_SCOPE,
    INVALID,
    AstraIntakeHold,
    ResearchOnlyState,
    split_admission_paused,
)
from nexus.persistence.session import session_factory


async def _current(intake: Intake, identity: str) -> ResearchOnlyState:
    factory = session_factory(intake.settings)
    try:
        # Keep the marker, schema and heartbeat binding on one projection.
        with heartbeat_phase(HeartbeatPhase.TRANSACTION):
            async with factory.begin() as db:
                await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                with heartbeat_phase(HeartbeatPhase.HOLD_VALIDATION):
                    state = await intake._current(db)
                    if not identity or state.split_identity != identity:
                        raise ValueError(FAILED)
                    return state
    finally:
        with heartbeat_phase(HeartbeatPhase.CLEANUP):
            await factory.kw["bind"].dispose()


def _report_failure(
    stage: str,
    started: float,
    error: Exception,
    *,
    monitor_busy: bool | None = None,
    timing: ActivationTiming | None = None,
) -> None:
    """Only fixed diagnostic labels and timing. Preserve the original failure."""
    try:
        kind = (
            "timeout"
            if isinstance(error, TimeoutError)
            else "database"
            if isinstance(error, SQLAlchemyError)
            else "invalid_binding"
            if isinstance(error, ValueError) and error.args == (INVALID,)
            else "process_unavailable"
            if isinstance(error, ValueError) and error.args == (FAILED,)
            else "unexpected_exception"
        )
        payload = {
            "event": "agent_paper_split_observation_failure",
            "occurred_at": datetime.now(UTC).isoformat(),
            "failure_stage": stage,
            "failure_kind": kind,
            "stage_elapsed_ms": int(1000 * (time.monotonic() - started)),
            **heartbeat_failure_fields(error),
        }
        if stage in ("held_activation", "loss_activation") and timing is not None:
            payload.update(timing.fields())
        if stage == "held_heartbeat" and type(monitor_busy) is bool:
            # Overlap is observable. It does not identify a database lock owner.
            payload["monitor_busy_at_heartbeat_start"] = monitor_busy
        print(json.dumps(payload, sort_keys=True), file=sys.stderr, flush=True)
    except Exception:
        pass


async def seal_loss(intake: Intake, identity: str) -> AstraIntakeHold:
    """Hold the original account and write fence, then confirm from a new transaction."""
    state = await _current(intake, identity)
    if not state.consecutive:
        await intake.change(reason=FAILED)
        state = await _current(intake, identity)
        if state != intake.held:
            raise ValueError(FAILED)
    if not isinstance(state, AstraIntakeHold) or not state.consecutive:
        # Do not replace an unrelated or stricter pause, or revive research.
        raise ValueError(FAILED)
    if split_admission_paused(state):
        # The marker already exists. Drain earlier child pulses and marker
        # publishers after revoke(), then take a *new* snapshot before held.
        factory = session_factory(intake.settings)
        try:
            async with factory.begin() as db:
                await db.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY"))
                await db.execute(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:scope, 0))"),
                    {"scope": _SEND_SCOPE + str(intake.account)},
                )
                if await intake._current(db) != state:
                    raise ValueError(FAILED)
        finally:
            await factory.kw["bind"].dispose()
    return state


def _check_recovery_window(window: asyncio.Timeout) -> None:
    # Synchronous work may finish after expiry but before the timer callback.
    deadline = window.when()
    if window.expired() or deadline is None or asyncio.get_running_loop().time() >= deadline:
        raise TimeoutError
    task = asyncio.current_task()
    if task is None or task.cancelling():
        raise asyncio.CancelledError


def _bucket(value: datetime) -> datetime:
    return value.replace(second=0, microsecond=0, minute=value.minute // 5 * 5)


async def _observe_activation(verify: Callable[[], None], timing: ActivationTiming) -> None:
    def run() -> None:
        with timing.running():
            verify()

    await asyncio.to_thread(run)


async def observe_independently(
    owner: Supervisor,
    intake: Intake,
    monitor: PriceMonitorCoordinator,
    limited: PriceMonitorCoordinator,
    restricted: Callable[[ResearchOnlyState, datetime, datetime], None],
    shutdown: asyncio.Event,
    worker_id: str,
) -> bool:
    from nexus.ops.agent_paper_loop import heartbeat_agent_paper_loop

    verify = owner.spec.activation.verify_research_runtime
    timing: ActivationTiming | None = None
    loss: AstraIntakeHold | None = None
    previous: ResearchOnlyState | None = None
    first: datetime | None = None
    pulse = 0.0
    monitor_busy: bool | None = None
    # The first verified ordinary request establishes readiness. Thereafter
    # the owner checks each new bucket from its own clock even while a model
    # action is active. A hint never permits replaying the prior bucket.
    armed = False
    witnessed: datetime | None = None
    stage, started = "supervisor_status", time.monotonic()
    set_disclosure_publisher(owner.priority)
    try:
        while not shutdown.is_set():
            stage, started = "supervisor_status", time.monotonic()
            if loss is None and not owner.healthy:
                async with asyncio.timeout(6) as recovery:
                    stage, started = "loss_revoke", time.monotonic()
                    owner.revoke()
                    _check_recovery_window(recovery)
                    stage, started = "loss_withdrawal", time.monotonic()
                    await monitor.withdraw_for_loss(intake.account)
                    _check_recovery_window(recovery)
                    stage, started = "loss_activation", time.monotonic()
                    timing = ActivationTiming()
                    await _observe_activation(verify, timing)
                    _check_recovery_window(recovery)
                    stage, started = "loss_seal", time.monotonic()
                    loss = await seal_loss(intake, owner.identity)
                _check_recovery_window(recovery)
                stage, started = "supervisor_status", time.monotonic()
                owner.report("held")
                owner.progress.clear()
            if time.monotonic() - owner.last_report >= 5:
                owner.report("running" if loss is None else "held")

            if loss is not None:
                if time.monotonic() >= pulse:
                    async with asyncio.timeout(15) as held_window:
                        stage, started = "held_activation", time.monotonic()
                        timing = ActivationTiming()
                        await _observe_activation(verify, timing)
                        _check_recovery_window(held_window)
                        stage, started = "held_heartbeat", time.monotonic()
                        monitor_busy = monitor.busy
                        at = datetime.now(UTC)
                        await heartbeat_agent_paper_loop(
                            intake.settings,
                            worker_id=worker_id,
                            account_id=intake.account,
                            started_at=intake.started,
                            seen_at=at,
                            expected_hold=loss,
                            verify_held_activation=verify,
                            held_supervisor=owner,
                        )
                        _check_recovery_window(held_window)
                        stage, started = "monitor_dispatch", time.monotonic()
                        pulse = time.monotonic() + 10
                        if not limited.busy and not shutdown.is_set():
                            # Only after loss, durable hold and this pulse's
                            # activation and persisted binding were all verified.
                            monitor.kick(
                                at, dispatched_at=datetime.now(UTC), confirmed_research_loss=True
                            )
            elif owner.progress.is_set() or (armed and _bucket(datetime.now(UTC)) != witnessed):
                prompted = owner.progress.is_set()
                owner.progress.clear()
                at = (
                    datetime.fromtimestamp(owner.requested_at / 1_000_000, UTC)
                    if prompted
                    else datetime.now(UTC)
                )
                restricted_request = prompted and owner.restricted
                floor_only = prompted and owner.floor_only
                stage, started = "observation_read", time.monotonic()
                async with asyncio.timeout(5) as window:
                    state = await _current(intake, owner.identity)
                # A stalled loop can finish the read before it delivers the
                # timeout callback. Never dispatch from a late projection.
                deadline = window.when()
                if (
                    window.expired()
                    or deadline is None
                    or asyncio.get_running_loop().time() >= deadline
                ):
                    raise TimeoutError
                stage, started = "monitor_dispatch", time.monotonic()
                now = datetime.now(UTC)
                if not owner.healthy or shutdown.is_set():
                    continue
                if state != previous:
                    first = _bucket(now) + timedelta(minutes=5) if state.consecutive else None
                    previous = state
                if _bucket(at) == _bucket(now) and at <= now:
                    witnessed = _bucket(at)
                    if floor_only:
                        pass
                    elif not state.consecutive or isinstance(state, AstraIntakeHold):
                        if not restricted_request and not limited.busy:
                            armed = True
                            monitor.kick(at, dispatched_at=now)
                    elif (
                        restricted_request
                        and not monitor.busy
                        and state.pause_outcome != "commit_unknown"
                    ):
                        # The child only requests this after its confirmed floor.
                        # Recompute a floor from the host's own observation, never
                        # grant a new bucket merely on the strength of an IPC hint.
                        if first is not None and at >= first:
                            restricted(state, first, at)
            stage, started = "supervisor_status", time.monotonic()
            owner.state(
                busy=monitor.busy or limited.busy,
                quiet=monitor.pause_confirmed and limited.pause_confirmed,
                bucket=monitor.last_bucket,
            )
            try:
                await asyncio.wait_for(shutdown.wait(), timeout=0.15)
            except TimeoutError:
                continue
        return loss is None
    except Exception as error:
        _report_failure(stage, started, error, monitor_busy=monitor_busy, timing=timing)
        raise
    finally:
        owner.request_stop()
        set_disclosure_publisher(None)
