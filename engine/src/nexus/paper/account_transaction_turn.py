"""Order same-host account work before opening any database transaction.

This is scheduling only. Every caller still performs its original persisted
pause, history, lease and budget checks under the existing database locks.
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from uuid import UUID
from weakref import WeakKeyDictionary, WeakSet, WeakValueDictionary

from sqlalchemy.engine import make_url

from nexus.settings import EngineSettings

_Key = tuple[str | None, int, str | None, UUID]


@dataclass
class _Turn:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    owner: asyncio.Task[object] | None = None
    disclosure_receipts: set[asyncio.Event] = field(default_factory=set)
    scans: dict[asyncio.Task[object], asyncio.Event] = field(default_factory=dict)


_TURNS: WeakKeyDictionary[asyncio.AbstractEventLoop, WeakValueDictionary[_Key, _Turn]] = (
    WeakKeyDictionary()
)


# The split host dedicates each process to one account and one event loop.
# These hints order local turns only. They never replace a persisted claim or
# establish process liveness. The IPC owner fences new work on disconnect.
_publisher: Callable[[bool], None] | None = None
_published = False
_remote_disclosure: asyncio.Event | None = None
_revoked: WeakSet[asyncio.AbstractEventLoop] = WeakSet()


def _publish_disclosure() -> None:
    global _published
    if _publisher is None:
        return
    active = any(turn.disclosure_receipts for turns in _TURNS.values() for turn in turns.values())
    if active != _published:
        _published = active
        _publisher(active)


def set_disclosure_publisher(callback: Callable[[bool], None] | None) -> None:
    """Install a nonblocking publisher. Unregistering is not a release message."""
    global _publisher, _published
    if _publisher is callback:
        return
    _publisher = callback
    _published = False
    _publish_disclosure()


def set_remote_disclosure(active: bool) -> None:
    """Mirror a single peer's claimed interval on the research event loop."""
    global _remote_disclosure
    if type(active) is not bool:
        raise ValueError("INVALID_DISCLOSURE_SIGNAL")
    if active:
        if asyncio.get_running_loop() in _revoked:
            return
        if _remote_disclosure is None:
            _remote_disclosure = asyncio.Event()
    elif _remote_disclosure is not None:
        waiting = _remote_disclosure
        _remote_disclosure = None
        waiting.set()


def revoke_remote_disclosure() -> None:
    """Permanently reject long triggers on this child loop, including queued ones."""
    loop = asyncio.get_running_loop()
    if loop in _revoked:
        return
    _revoked.add(loop)
    # Mark terminal before waking anyone. These are wake-ups, not successful
    # receipts. Keep local claims registered until their owners actually finish.
    set_remote_disclosure(False)
    turns = _TURNS.get(loop)
    if turns is not None:
        for turn in turns.values():
            for pending in turn.disclosure_receipts:
                pending.set()


def _check_remote_turn() -> None:
    if asyncio.get_running_loop() in _revoked:
        raise ValueError("RESEARCH_PROCESS_UNAVAILABLE")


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


def owns_account_turn(settings: EngineSettings, task: asyncio.Task[object]) -> bool:
    """Check scheduling ownership only, never PostgreSQL authority."""
    turn = _turn(settings)
    return turn is not None and turn.owner is task


def begin_disclosure_scan(
    settings: EngineSettings, *, account_id: UUID | None = None
) -> Callable[[], None]:
    """A scan only takes priority once its own task commits a disclosure claim.

    Keep a separate signal across receipts, the research bridge and price read.
    No account lock or transaction spans those steps. Only the long trigger
    observes this signal, and all dispatch checks still run when it wakes.
    """
    turn = _turn(settings, account_id)
    owner = asyncio.current_task()
    if turn is None or owner is None:
        return lambda: None
    if owner in turn.scans:
        raise RuntimeError("DISCLOSURE_SCAN_ALREADY_REGISTERED")
    pending = asyncio.Event()
    turn.scans[owner] = pending

    def finish() -> None:
        if turn.scans.get(owner) is pending:
            del turn.scans[owner]
        turn.disclosure_receipts.discard(pending)
        pending.set()
        _publish_disclosure()

    return finish


def begin_disclosure_receipt(settings: EngineSettings) -> Callable[[], None]:
    """Defer only a long trigger. No account or DB lock spans SEC collection."""
    turn = _turn(settings)
    if turn is None:
        return lambda: None
    owner = asyncio.current_task()
    if owner is not None and owner in turn.scans:
        turn.disclosure_receipts.add(turn.scans[owner])
    done = asyncio.Event()
    turn.disclosure_receipts.add(done)
    _publish_disclosure()

    def finish() -> None:
        # This signals local cleanup, never a successful receipt or permission to retry.
        turn.disclosure_receipts.discard(done)
        done.set()
        _publish_disclosure()

    return finish


@asynccontextmanager
async def account_transaction_turn(
    settings: EngineSettings | None,
    *,
    account_id: UUID | None = None,
    after_disclosure: bool = False,
) -> AsyncIterator[None]:
    """Wait without DB resources; release only after the caller's owned cleanup."""
    if after_disclosure:
        _check_remote_turn()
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
            pending = None
            if after_disclosure:
                _check_remote_turn()
                pending = next(iter(lock.disclosure_receipts), _remote_disclosure)
            if pending is None:
                lock.owner = task
                try:
                    yield
                finally:
                    lock.owner = None
                return
        # The receipt needs this turn to finish. Recheck after each wake-up,
        # including claims committed while this trigger was queued.
        await pending.wait()
