"""Order same-host account work before opening any database transaction.

This is scheduling only. Every caller still performs its original persisted
pause, history, lease and budget checks under the existing database locks.
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from uuid import UUID
from weakref import WeakKeyDictionary, WeakValueDictionary

from sqlalchemy.engine import make_url

from nexus.settings import EngineSettings

_Key = tuple[str | None, int, str | None, UUID]


@dataclass
class _Turn:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    owner: asyncio.Task[object] | None = None
    disclosure_receipts: set[asyncio.Event] = field(default_factory=set)


_TURNS: WeakKeyDictionary[asyncio.AbstractEventLoop, WeakValueDictionary[_Key, _Turn]] = (
    WeakKeyDictionary()
)


def _turn(settings: EngineSettings | None, account_id: UUID | None = None) -> _Turn | None:
    owner = (
        account_id
        if account_id is not None
        else (settings.agent_paper_account_id if settings else None)
    )
    if settings is None or not settings.database_url or owner is None:
        return None
    url = make_url(settings.database_url)
    key = (url.host, url.port or 5432, url.database, owner)
    loop = asyncio.get_running_loop()
    turns = _TURNS.setdefault(loop, WeakValueDictionary())
    # No await separates lookup and registration. A holder/waiter keeps this
    # exact lock alive; idle entries and completed event loops are not retained.
    lock = turns.get(key)
    if lock is None:
        lock = _Turn()
        turns[key] = lock
    return lock


def begin_disclosure_receipt(settings: EngineSettings) -> Callable[[], None]:
    """Defer only a long trigger. No account or DB lock spans SEC collection."""
    turn = _turn(settings)
    if turn is None:
        return lambda: None
    done = asyncio.Event()
    turn.disclosure_receipts.add(done)

    def finish() -> None:
        # This signals local cleanup, never a successful receipt or permission to retry.
        turn.disclosure_receipts.discard(done)
        done.set()

    return finish


@asynccontextmanager
async def account_transaction_turn(
    settings: EngineSettings | None,
    *,
    account_id: UUID | None = None,
    after_disclosure: bool = False,
) -> AsyncIterator[None]:
    """Wait without DB resources; release only after the caller's owned cleanup."""
    lock = _turn(settings, account_id)
    if lock is None:
        yield
        return
    task = asyncio.current_task()
    if task is not None and lock.owner is task:
        # Only this exact task may reuse its scheduling turn. Child tasks
        # inherit no ownership and must queue normally.
        yield
        return
    while True:
        async with lock.lock:
            if not after_disclosure or not lock.disclosure_receipts:
                lock.owner = task
                try:
                    yield
                finally:
                    lock.owner = None
                return
            pending = next(iter(lock.disclosure_receipts))
        # The receipt needs this turn to finish. Recheck after each wake-up,
        # including claims committed while this trigger was queued.
        await pending.wait()
