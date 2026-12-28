"""Transaction-local read mode of an authenticated workbench projection."""

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from sqlalchemy import event, inspect, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.persistence.models.runtime import AuditEvent
from nexus.workbench.history_versions import inputs_supported

_MODE = "workbench_frozen_mode"


@dataclass(eq=False, repr=False)
class ReadMode:
    current: Callable[[AsyncSession], bool]
    predecessors: dict[tuple[UUID, int], str] = field(default_factory=dict)
    independent: tuple[object, tuple[AuditEvent, ...], bytes] | None = None


def display_mode(session: AsyncSession) -> ReadMode | None:
    """Only the same task, reader, database transaction and active display."""
    from nexus.paper.history_seal import terminal_proof_read_session

    mode = getattr(session, "info", {}).get(_MODE)
    if (
        isinstance(mode, ReadMode)
        and terminal_proof_read_session.get() is session
        and mode.current(session)
    ):
        return mode
    return None


@asynccontextmanager
async def snapshot_mode(session: AsyncSession) -> AsyncIterator[bool]:
    if (
        (bind := getattr(session, "bind", None)) is None
        or bind.dialect.name != "postgresql"
        or not inputs_supported(session)
        or session.in_nested_transaction()
        or _MODE in session.info
    ):
        yield (
            await session.scalar(text("SHOW transaction_isolation")) == "repeatable read"
            and await session.scalar(text("SHOW transaction_read_only")) == "on"
        )
        return

    # SHOW alone does not acquire a PostgreSQL snapshot. A SELECT does. Once
    # acquired, the server rejects a switch to READ WRITE or another isolation.
    conn = (await session.connection()).sync_connection
    if conn is None:
        yield False
        return
    transaction = conn.get_transaction()
    task = asyncio.current_task()
    owner = session.sync_session.get_transaction()
    ready = await session.scalar(
        text("""
            SELECT current_setting('transaction_read_only')='on'
               AND current_setting('transaction_isolation')='repeatable read'
        """)
    )
    if ready is not True:
        yield False
        return
    active = True

    def observe(_c: Any, _cur: Any, sql: str, *_args: Any) -> None:
        nonlocal active
        # The SDK execution-loss verifier explicitly sets UTC. It cannot
        # change the pinned read mode. Discard any pre-timezone audit rows.
        if sql.strip() == "SET LOCAL TIME ZONE 'UTC'":
            mode.independent = None
            mode.predecessors.clear()
        elif not sql.lstrip()[:6].upper().startswith(("SELECT", "SHOW", "WITH")):
            # Transaction-control SQL through the driver can bypass Session events.
            active = False

    def current(db: AsyncSession) -> bool:
        return (
            active
            and db is session
            and task is not None
            and asyncio.current_task() is task
            and owner is not None
            and owner is db.sync_session.get_transaction()
            and owner.is_active
            and transaction is not None
            and transaction is conn.get_transaction()
            and transaction.is_active
            and not conn.closed
            and not conn.invalidated
            and not conn.in_nested_transaction()
            and not db.in_nested_transaction()
            and inputs_supported(db)
            and not (db.new or db.dirty or db.deleted)
        )

    mode = ReadMode(current)
    event.listen(conn, "before_cursor_execute", observe)
    session.info[_MODE] = mode
    try:
        yield True
    finally:
        active = False
        session.info.pop(_MODE, None)
        event.remove(conn, "before_cursor_execute", observe)


def audit_columns(session: AsyncSession, rows: tuple[AuditEvent, ...]) -> bytes | None:
    """All database columns, including untracked JSON. Never a disposition."""
    from nexus.agents.paper_context import _semantic_input_value

    if not 1 <= len(rows) <= 128:
        return None
    values = []
    for row in rows:
        state = inspect(row)
        if (
            state.session is not session.sync_session
            or not state.persistent
            or state.unloaded
            or state.expired_attributes
            or state.identity != (row.id,)
        ):
            return None
        try:
            # JSON is mutable even when the session reports no dirty rows.
            # Do not collapse tuple/list, non-string keys or bool/int.
            values.append(
                [
                    _semantic_input_value(state.dict[col.key], json_only=col.key == "payload")
                    for col in state.mapper.column_attrs
                ]
            )
        except (ValueError, TypeError, RecursionError):
            return None
    stamp = json.dumps(values, separators=(",", ":")).encode()
    return stamp if len(stamp) <= 1024 * 1024 else None
