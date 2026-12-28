"""Best-effort, fixed-vocabulary diagnostics for the private research link."""

from __future__ import annotations

import asyncio
import json
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING

from nexus.ops.heartbeat_diagnostics import heartbeat_failure_fields

if TYPE_CHECKING:
    from nexus.ops.split_process import Link, ResearchLink, Supervisor


class LinkFailure(StrEnum):
    EOF = "peer_closed"
    TRUNCATED = "truncated_frame"
    READ = "receive_error"
    WRITE = "send_error"
    SHORT_WRITE = "partial_send"
    SEQUENCE = "frame_sequence"
    CLOCK = "frame_clock"
    EXPIRED = "frame_expired"
    REJECTED = "event_rejected"
    STALE = "link_expired"
    PARENT = "parent_changed"


class ChildStage(StrEnum):
    START = "await_start"
    ACTIVATION = "activation"
    LOOP = "research_loop"
    DRAIN = "drain"


def _link_fields(link: Link, now: float) -> dict[str, object]:
    fields: dict[str, object] = {}
    if isinstance(link.failure, LinkFailure):
        fields["link_failure"] = link.failure.value
    for label, stamp in (
        ("last_receive_ms", link.last_seen),
        ("last_send_ms", link.last_sent),
        ("last_pulse_sent_ms", link.last_pulse),
    ):
        if stamp is not None:
            fields[label] = int((now - stamp) * 1000)
    return fields


def _emit(payload: dict[str, object]) -> None:
    print(json.dumps(payload, sort_keys=True), file=sys.stderr, flush=True)


def report_loss(
    owner: Supervisor,
    *,
    at: float,
    last_report: float,
    exit_code: int | None,
    max_age: float,
    pulse_limit: float,
) -> None:
    """Log the parent's first observation separately from later cleanup and exit."""
    try:
        link = owner.link
        link_age = at - link.last_seen
        progress_age = at - owner.last_progress
        kind = (
            "process_exit"
            if exit_code is not None
            else "link_failure"
            if link.failure is not None
            else "link_expired"
            if not 0 <= link_age < max_age
            else "pulse_expired"
            if progress_age >= pulse_limit
            else "unavailable"
        )
        _emit(
            {
                "event": "agent_paper_split_research_loss",
                "occurred_at": datetime.now(UTC).isoformat(),
                "failure_kind": kind,
                "child_exit_code": exit_code,
                "pulse_received": owner.pulse_received,
                "progress_elapsed_ms": int(progress_age * 1000),
                "report_elapsed_ms": int((at - last_report) * 1000),
                **_link_fields(link, at),
            }
        )
    except Exception:
        pass


def report_child_failure(child: ResearchLink | None, error: BaseException | None) -> None:
    try:
        kind = (
            "cancelled"
            if isinstance(error, asyncio.CancelledError)
            else "timeout"
            if isinstance(error, TimeoutError)
            else "io"
            if isinstance(error, OSError)
            else "validation"
            if isinstance(error, ValueError)
            else "unexpected_exception"
            if error is not None
            else "not_drained"
        )
        fields: dict[str, object] = {
            "event": "agent_paper_split_child_failure",
            "occurred_at": datetime.now(UTC).isoformat(),
            "failure_kind": kind,
            "failure_stage": "bootstrap",
            **heartbeat_failure_fields(error),
        }
        if child is not None:
            from nexus.ops.agent_paper_loop import AgentPaperLoopAction

            fields.update(_link_fields(child.link, time.monotonic()))
            fields["failure_stage"] = child.stage.value
            fields["stop_received"] = child.stop_received
            if isinstance(child.result, AgentPaperLoopAction):
                fields["loop_result"] = child.result.value
        _emit(fields)
    except Exception:
        pass


class ProgressStage(StrEnum):
    HEARTBEAT = "heartbeat"
    PENDING = "pending_probe"
    EVALUATIONS = "evaluation_queue"
    SNAPSHOT = "scheduler_snapshot"
    CLOSE = "manual_close"
    MANUAL = "manual_queue"
    MONITOR = "monitor_queue"


@contextmanager
def progress_interval(stage: ProgressStage, *, supervised: bool) -> Iterator[None]:
    """Time through successful return (including cleanup), never renew liveness."""
    if not supervised:
        yield
        return
    started = time.monotonic_ns()
    completed = False
    try:
        yield
        completed = True
    finally:
        try:
            elapsed = (time.monotonic_ns() - started) // 1_000_000
            if not completed or elapsed >= 3000:
                _emit(
                    {
                        "event": "agent_paper_split_step",
                        "occurred_at": datetime.now(UTC).isoformat(),
                        "stage": stage.value,
                        "elapsed_ms": elapsed,
                        "completed": completed,
                    }
                )
        except Exception:
            pass
