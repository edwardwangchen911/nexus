"""Cooperative handoff of one local scan transaction to its loss-seal writer.

Never interrupt a provider request, pending SQL or a transaction exit. A request
is observed only by the owning task, before new SQL or at the end of the body.
The caller must still prove rollback, cleanup, and the original account seal.
"""

from __future__ import annotations

from asyncio import CancelledError, Task, current_task, get_running_loop
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import SessionTransaction

from nexus.paper.account_transaction_turn import owns_account_turn

if TYPE_CHECKING:
    from nexus.settings import EngineSettings

INVALID = "MONITOR_SCAN_WITHDRAWAL_UNCONFIRMED"
WITHDRAWN = "MONITOR_SCAN_WITHDRAWN_RESEARCH_LOSS"


class _Withdraw(CancelledError):
    """A unique exception instance ties acknowledgement to the original body."""


class LocalScan:
    def __init__(self, task: Task[object], bucket: datetime, deadline: float) -> None:
        self.task = task
        self.bucket = bucket
        self.deadline = deadline
        self.session: AsyncSession | None = None
        self.transaction: SessionTransaction | None = None
        self.settings: EngineSettings | None = None
        self.requested = False
        self.signal: _Withdraw | None = None
        self.rolled_back = False
        self.released = False

    @contextmanager
    def bind(self) -> Iterator[None]:
        token = _active.set(self)
        try:
            yield
        finally:
            _active.reset(token)

    def _owned(self) -> bool:
        return (
            get_running_loop().time() < self.deadline
            and self.session is not None
            and self.transaction is not None
            and self.session.sync_session.get_transaction() is self.transaction
            and self.transaction.is_active
            and self.settings is not None
            and owns_account_turn(self.settings, self.task)
            and not self.task.cancelling()
            and not self.task.done()
        )

    def request(self, account: UUID, task: Task[object] | None, bucket: datetime | None) -> bool:
        if self.session is None:
            return False  # Not in the locked body, including commit and cleanup.
        if (
            self.requested
            or task is not self.task
            or bucket != self.bucket
            or self.settings is None
            or self.settings.agent_paper_account_id != account
            or not self._owned()
        ):
            raise ValueError(INVALID)
        self.requested = True
        return True

    def checkpoint(self, *_: object) -> None:
        if self.requested:
            if current_task() is not self.task or _active.get() is not self or not self._owned():
                raise ValueError(INVALID)
            if self.signal is not None:
                raise ValueError(INVALID)
            self.signal = _Withdraw()
            raise self.signal

    def acknowledge(self, error: CancelledError) -> None:
        # Called outside the outer account turn, after the inner transaction,
        # session, engine and reentrant turn have all propagated this signal.
        if (
            self.requested
            and get_running_loop().time() < self.deadline
            and error is self.signal
            and getattr(error, "_nexus_scan_rolled_back", False) is True
            and self.rolled_back
            and self.session is None
            and self.transaction is not None
            and not self.transaction.is_active
            and self.settings is not None
            and not owns_account_turn(self.settings, self.task)
            and self.task is current_task()
            and not self.task.cancelling()
        ):
            self.released = True


_active: ContextVar[LocalScan | None] = ContextVar("monitor_local_scan", default=None)


def locked_scan(session: AsyncSession, settings: EngineSettings, bucket: datetime | None) -> None:
    """Mark only the ordinary scanner after require_observation_host took its lock."""
    scope = _active.get()
    if scope is None:
        return
    if (
        scope.task is not current_task()
        or scope.bucket != bucket
        or scope.transaction is not None
        or not owns_account_turn(settings, scope.task)
    ):
        raise ValueError(INVALID)
    scope.session = session
    scope.transaction = session.sync_session.get_transaction()
    scope.settings = settings
    if not scope._owned():
        raise ValueError(INVALID)
    event.listen(session.sync_session, "do_orm_execute", scope.checkpoint)
    event.listen(session.sync_session, "before_flush", scope.checkpoint)


@contextmanager
def scan_body(session: AsyncSession, *, scan: bool) -> Iterator[None]:
    scope = _active.get() if scan else None
    if scope is None or scope.task is not current_task():
        yield
        return
    try:
        yield
        if scope.session is session:
            scope.checkpoint()
    finally:
        if scope.session is session:
            # No await between the final check and disabling new requests.
            scope.session = None
            event.remove(session.sync_session, "do_orm_execute", scope.checkpoint)
            event.remove(session.sync_session, "before_flush", scope.checkpoint)
