"""Validate the current writer of a paused split host. Never acquire research rights."""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

from nexus.ops import split_process as split
from nexus.ops.agent_paper_recovery_activation import _read

if TYPE_CHECKING:
    from nexus.paper.host_probe_state import ResearchOnlyState


def verify_pause_writer(
    state: ResearchOnlyState,
    account: UUID,
    started: datetime,
    verify_activation: Callable[[], None],
    owner: split.Supervisor | None,
) -> None:
    """Called under the shared send fence. Revocation drains it before handoff."""
    child = split._child
    if owner is None:
        if child is None or child.shutdown.is_set() or child.identity != state.split_identity:
            raise ValueError(split.FAILED)
        spec = child.spec
    else:
        if (
            child is not None
            or not owner.poisoned
            or not owner.active
            or owner.closed
            or owner.stop_requested
            or not owner.published
            or owner.identity != state.split_identity
            or owner.spec.parent != os.getpid()
            or owner.pid <= 1
            or owner.pid == os.getpid()
            or not owner.link.failed.is_set()
            or owner.link.peer.fileno() != -1
        ):
            raise ValueError(split.FAILED)
        spec = owner.spec
        status = _read(spec.path, rolling=True)
        if (
            status.get("version") != 1
            or status.get("state") != "held"
            or status.get("parent_pid") != spec.parent
            or status.get("child_pid") != owner.pid
            or status.get("attempt_id") != spec.activation.attempt_id
            or status.get("revision") != spec.settings.release_revision
            or not 0 <= time.time() - datetime.fromisoformat(status["updated_at"]).timestamp() < 20
            or split.digest(_read(spec.path.with_suffix(".binding"))) != owner.identity
        ):
            raise ValueError(split.FAILED)
    if (
        not state.split_identity
        or spec.account != account
        or spec.started != started
        or spec.activation.attempt_id != state.operation_id
        or verify_activation != spec.activation.verify_research_runtime
    ):
        raise ValueError(split.FAILED)
    # On the child, the existing activation verifier also checks the live
    # link, parent PID, running status and binding, including a rolling write.
    verify_activation()
