"""Short-lived evidence pins for the managed SDK research startup.

The transaction already owns the account lock. Only exact original inputs
are shared. Misses, policy decisions and proof results always stay live.
"""

import asyncio
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import Row, Select, event, inspect, select
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import ORMExecuteState
from sqlalchemy.sql import visitors
from sqlalchemy.sql.functions import FunctionElement

from nexus.persistence.models.agents import AgentModelConfigRecord, AgentPromptVersionRecord
from nexus.persistence.models.data import DataArtifact, DataSnapshot
from nexus.persistence.models.diagnostics import DiagnosticPolicy
from nexus.persistence.models.market import Instrument, InstrumentAlias
from nexus.persistence.models.paper import AgentPaperCandidateBatchRecord, AgentPaperCycleRecord
from nexus.persistence.models.paper import AgentPaperCycleEventRecord as CycleEvent
from nexus.persistence.models.research import FinancialFactRecord, ResearchEvidenceRef
from nexus.workbench.snapshot_rows import _refresh_id

if TYPE_CHECKING:
    from nexus.monitoring.durable_sec_daily import DailySecParses


# Only rows protected against UPDATE and DELETE by the original migrations.
# The 0001 created_at guard alone does not protect DataSnapshot.payload.
_IMMUTABLE = (
    DataArtifact,
    Instrument,
    InstrumentAlias,
    DiagnosticPolicy,  # 0008
    FinancialFactRecord,
    ResearchEvidenceRef,  # 0010
    AgentModelConfigRecord,
    AgentPromptVersionRecord,  # 0011
    AgentPaperCycleRecord,  # 0056
    AgentPaperCandidateBatchRecord,  # 0065
)
_MAX_ROWS = 1024
_MAX_BYTES = 32 * 1024 * 1024


@dataclass
class _Reader:
    usable: Callable[[AsyncSession], bool]
    closed: set[UUID]
    syntax: "DailySecParses"
    bindings: dict[Any, tuple[Row[tuple[DataSnapshot, ResearchEvidenceRef]], bytes]]
    snapshots: dict[UUID, tuple[DataSnapshot, bytes]] = field(default_factory=dict)
    binding_bytes: int = 0
    listing_floor: datetime | None = None


_active: ContextVar[_Reader | None] = ContextVar("recovery_inputs", default=None)


def pinned_inputs_active(session: AsyncSession) -> bool:
    scope = _active.get()
    return scope is not None and scope.usable(session)


def remember_closed_cycles(session: AsyncSession, closed: list[UUID]) -> None:
    """Only IDs from the locked account's database terminal-status projection."""
    scope = _active.get()
    if scope and scope.usable(session) and len(scope.closed) + len(closed) <= _MAX_ROWS:
        scope.closed.update(closed)


def recovery_syntax(session: AsyncSession) -> "DailySecParses | None":
    """Exact bytes only. Never enter the workbench's read-only proof scope."""
    scope = _active.get()
    return scope.syntax if scope and scope.usable(session) else None


async def listing_floor(session: AsyncSession, cutoff: datetime) -> datetime | None:
    """Lower bound for a frozen as-of only. Read the live clock in the master query."""
    from sqlalchemy import func

    scope = _active.get()
    if not scope or not scope.usable(session):
        return None
    if scope.listing_floor is None or cutoff > scope.listing_floor:
        clock = await session.scalar(select(func.clock_timestamp()))
        if not isinstance(clock, datetime) or cutoff > clock:
            raise ValueError("CURRENT_LISTING_READBACK_INVALID")
        scope.listing_floor = clock
    return scope.listing_floor


async def identity_snapshot(session: AsyncSession, identifier: UUID) -> DataSnapshot | None:
    """Do not let an identity-map hit made before the lock bypass the first refresh."""
    scope = _active.get()
    if scope is None or not scope.usable(session):
        return await session.get(DataSnapshot, identifier)
    entry = scope.snapshots.get(identifier)
    if entry is not None:
        row, original = entry
        state = inspect(row)
        if (
            state.session is session.sync_session
            and state.persistent
            and not state.unloaded
            and _original_bytes((row,)) == original
        ):
            return row
        del scope.snapshots[identifier]
        scope.binding_bytes -= len(original)
    fresh = await session.get(
        DataSnapshot,
        identifier,
        populate_existing=True,
        with_for_update={"read": True, "nowait": True, "of": DataSnapshot},
    )
    if fresh is not None and len(scope.snapshots) < 256 and scope.usable(session):
        original = _original_bytes((fresh,))
        if scope.binding_bytes + len(original) <= _MAX_BYTES:
            scope.snapshots[identifier] = (fresh, original)
            scope.binding_bytes += len(original)
    return fresh


def _original_bytes(
    pair: Row[tuple[DataSnapshot, ResearchEvidenceRef]] | tuple[DataSnapshot],
) -> bytes:
    # Include untracked in-place JSON edits. Nothing in this key is logged.
    return repr(
        tuple(
            tuple(getattr(obj, col.key) for col in inspect(obj).mapper.column_attrs) for obj in pair
        )
    ).encode()


async def _read_bound_pair(
    session: AsyncSession,
    query: Select[tuple[DataSnapshot, ResearchEvidenceRef]],
    evidence_ids: tuple[UUID, ...] | None,
) -> list[Row[tuple[DataSnapshot, ResearchEvidenceRef]]]:
    """Only the identity and trend readers' exact, positive one-to-one joins.

    ResearchEvidenceRef.id uniquely fixes an immutable source/object/revision.
    The matching snapshot has the same unique constraint but mutable payload.
    Refresh under FOR SHARE, even when an earlier query populated the session.
    """
    scope = _active.get()
    if (
        scope is None
        or not scope.usable(session)
        or not evidence_ids
        or len(evidence_ids) != 1
        or not isinstance(evidence_ids[0], UUID)
    ):
        return list(await session.execute(query))
    if (
        query._for_update_arg is not None
        or query._with_options
        or query.get_execution_options()
        or any(isinstance(node, FunctionElement) for node in visitors.iterate(query))
    ):
        return list(await session.execute(query))
    locked = query.with_for_update(read=True, nowait=True, of=DataSnapshot).execution_options(
        populate_existing=True
    )
    shape = query._generate_cache_key()
    if shape is None or any(b.callable is not None for b in shape.bindparams):
        return list(await session.execute(locked))
    # Both call sites bind a single IN parameter. Include all cutoffs,
    # instrument filters, schema versions and JSON keys in the lookup.
    args = tuple(b.value for b in shape.bindparams)
    if sum(isinstance(value, list) for value in args) != 1 or any(
        value != list(evidence_ids)
        if isinstance(value, list)
        else type(value) not in (str, datetime, int)
        for value in args
    ):
        return list(await session.execute(locked))
    key = (shape.key, repr(args))
    hit = scope.bindings.get(key)
    if hit is not None:
        row, original = hit
        if (
            all(
                state.session is session.sync_session and state.persistent and not state.unloaded
                for obj in row
                for state in (inspect(obj),)
            )
            and _original_bytes(row) == original
        ):
            return [row]
        del scope.bindings[key]
        scope.binding_bytes -= len(original)
    rows = list(await session.execute(locked))
    if (
        len(rows) == 1
        and rows[0][1].id == evidence_ids[0]
        and scope.usable(session)
        and len(scope.bindings) < 256
    ):
        original = _original_bytes(rows[0])
        if scope.binding_bytes + len(original) <= _MAX_BYTES:
            scope.bindings[key] = (rows[0], original)
            scope.binding_bytes += len(original)
    return rows


def _exact_lookup(
    state: ORMExecuteState, model: type[Any], closed: set[UUID]
) -> tuple[Any, int] | None:
    # READ COMMITTED must see concurrent inserts. Only a complete set of
    # unique immutable identities can be retained; no prefix or range scans.
    if (
        not isinstance(state.statement, Select)
        or state.parameters is not None
        or model
        not in (
            DiagnosticPolicy,
            AgentPromptVersionRecord,
            ResearchEvidenceRef,
            CycleEvent,
        )
    ):
        return None
    shape = state.statement._generate_cache_key()
    if shape is None or any(b.callable is not None for b in shape.bindparams):
        return None
    args = tuple(b.value for b in shape.bindparams)
    count = 1
    if model is CycleEvent and len(args) == 1 and isinstance(args[0], UUID) and args[0] in closed:
        # 0056/0065 forbid event edits and successors of terminal statuses.
        query = select(model).where(model.cycle_id == args[0])
        if state.statement._order_by_clauses:
            query = query.order_by(model.sequence)
        count = 0
    elif model is DiagnosticPolicy and len(args) == 2 and all(isinstance(v, str) for v in args):
        query = select(model).where(model.key == args[0], model.version == args[1])
    elif (
        model in (ResearchEvidenceRef, AgentPromptVersionRecord)
        and len(args) == 1
        and isinstance(args[0], list)
    ):
        ids = args[0]
        if (
            not 1 <= len(ids) <= 100
            or not all(isinstance(i, UUID) for i in ids)
            or len(set(ids)) != len(ids)
        ):
            return None
        query = select(model).where(model.id.in_(ids))
        count = len(ids)
    elif (
        model is ResearchEvidenceRef
        and len(args) == 7
        and all(type(args[i]) is str for i in (0, 1, 2, 3, 5))
        and type(args[6]) is int
        and type(args[4]) is datetime
        and args[4].utcoffset() is not None
    ):
        query = select(model).where(
            model.source == args[0],
            model.provider_object_id == args[1],
            model.revision == args[2],
            model.content_hash == args[3],
            model.available_at == args[4],
            model.location == args[5],
            model.byte_length == args[6],
        )
    else:
        return None
    expected = query._generate_cache_key()
    if expected is None or expected.key != shape.key:
        return None
    return (shape.key, repr(args)), count


@contextmanager
def locked_research_inputs(session: AsyncSession) -> Iterator[None]:
    """Keep positive, exact identities alive for the original ORM readers."""
    owner = session.sync_session
    transaction = owner.get_transaction()
    task = asyncio.current_task()
    # A preparation savepoint can own a fresh scope. Never inherit pins
    # across a change of transaction, savepoint or task.
    point = owner.get_nested_transaction()
    if transaction is None or task is None:
        yield
        return
    keep: dict[int, object] = {}
    closed: set[UUID] = set()
    frozen: dict[Any, Any] = {}
    size = 0
    active = True

    def usable(candidate: AsyncSession) -> bool:
        return candidate is session and not (
            not active
            or owner.get_transaction() is not transaction
            or not transaction.is_active
            or owner.get_nested_transaction() is not point
            or (point is not None and not point.is_active)
            or not owner.is_active
            or owner.new
            or owner.dirty
            or owner.deleted
            or asyncio.current_task() is not task
        )

    def invalidate(*_: object) -> None:
        nonlocal active
        active = False
        frozen.clear()
        keep.clear()
        reader.bindings.clear()
        reader.snapshots.clear()

    connection: Connection | None = None

    def before_statement(conn: Connection, cursor: Any, sql: str, *_: Any) -> None:
        if not active:
            return
        keyword = sql.lstrip().split(None, 1)[0].upper() if sql.strip() else ""
        # The loss reader sets the same UTC clock before inspecting each
        # historic receipt. This command changes neither data nor row locks.
        if sql.strip() == "SET LOCAL TIME ZONE 'UTC'":
            return
        if keyword in ("SELECT", "SHOW", "LOCK"):
            return
        if keyword == "WITH" and not re.search(
            r"\b(INSERT|UPDATE|DELETE|MERGE)\b", sql, re.IGNORECASE
        ):
            return
        expire_snapshots()

    def expire_snapshots() -> None:
        # Textual writes, non-synchronizing ORM writes and raw savepoints
        # can bypass the ORM flush hooks. Expire only our retained snapshots.
        retained = [
            *keep.values(),
            *(row[0] for row, _ in reader.bindings.values()),
            *(obj for obj, _ in reader.snapshots.values()),
        ]
        for obj in retained:
            if (
                isinstance(obj, DataSnapshot)
                and inspect(obj).session is owner
                and inspect(obj).persistent
                and obj not in owner.dirty
                and obj not in owner.deleted
            ):
                owner.expire(obj)
        invalidate()

    def execute(state: ORMExecuteState) -> Any:
        nonlocal size, connection
        if active and (state.is_insert or state.is_update or state.is_delete):
            expire_snapshots()
            return None
        if not usable(session):
            invalidate()
            return None
        if connection is None and owner.bind is not None:
            connection = owner.connection()
            event.listen(connection, "before_cursor_execute", before_statement)
        if (
            state.is_column_load
            or state.execution_options.get("populate_existing")
            or state.is_select
            and getattr(state.load_options, "_populate_existing", False)
        ):
            for key in tuple(frozen):
                if not state.all_mappers or key[0] in state.all_mappers:
                    del frozen[key]
        if (
            not state.is_select
            or not state.is_orm_statement
            or state.is_column_load
            or state.is_relationship_load
            or getattr(state.load_options, "_populate_existing", False)
            or any(
                state.execution_options.get(k)
                for k in ("populate_existing", "yield_per", "stream_results")
            )
        ):
            return None
        mapper, statement = state.bind_mapper, state.statement
        if (
            mapper is None
            or mapper.class_ not in (*_IMMUTABLE, DataSnapshot, CycleEvent)
            or not isinstance(statement, Select)
            or statement._with_options
            or getattr(statement, "_for_update_arg", None) is not None
        ):
            return None
        if _refresh_id(state, mapper) is None:
            lookup = _exact_lookup(state, mapper.class_, closed)
            if lookup is None:
                return None
            shape, count = lookup
            key = mapper, shape
            hit = frozen.get(key)
            if hit is not None:
                if all(
                    entity.session is owner
                    and entity.persistent
                    and not entity.expired
                    and not entity.unloaded
                    for row in hit.data
                    for entity in (inspect(row),)
                ):
                    return hit()
                del frozen[key]
            if len(frozen) >= _MAX_ROWS or len(keep) >= _MAX_ROWS or size >= _MAX_BYTES:
                return None
            result = state.invoke_statement().freeze()
            model_is_closed_series = mapper.class_ is CycleEvent and any(
                r.to_status in {"completed", "failed", "unavailable"} for r in result.data
            )
            if (
                result.data
                and (len(result.data) == count or model_is_closed_series)
                and len(result.data) + len(keep) <= _MAX_ROWS
                and usable(session)
                and all(
                    inspect(r).session is owner and not inspect(r).unloaded for r in result.data
                )
            ):
                size += sum(
                    len(repr(tuple(getattr(r, c.key) for c in mapper.column_attrs)).encode())
                    for r in result.data
                )
                if size <= _MAX_BYTES:
                    keep.update((id(row), row) for row in result.data)
                    frozen[key] = result
            return result()
        if mapper.class_ is CycleEvent or len(keep) >= _MAX_ROWS or size >= _MAX_BYTES:
            return None
        if mapper.class_ is DataSnapshot:
            # A competing writer wins immediately. No lock waits, skipped
            # rows, stale copies or retry: a conflict aborts this activation.
            statement = statement.with_for_update(read=True, nowait=True, of=mapper.local_table)
        result = state.invoke_statement(statement=statement).freeze()
        if len(result.data) == 1:
            row = result.data[0]
            entity = inspect(row)
            if entity.persistent and not entity.unloaded and entity.session is owner:
                size += len(repr(tuple(getattr(row, c.key) for c in mapper.column_attrs)).encode())
                if size <= _MAX_BYTES:
                    keep[id(row)] = row
        return result()

    from nexus.monitoring.durable_sec_daily import DailySecParses

    syntax = DailySecParses(session, lambda: usable(session))
    event.listen(owner, "do_orm_execute", execute, retval=True)
    reader = _Reader(usable, closed, syntax, {})
    event.listen(owner, "after_transaction_create", invalidate)
    event.listen(owner, "before_flush", invalidate)
    token = _active.set(reader)
    try:
        yield
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) == "55P03":
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN") from None
        raise
    finally:
        invalidate()
        if connection is not None:
            event.remove(connection, "before_cursor_execute", before_statement)
        event.remove(owner, "after_transaction_create", invalidate)
        event.remove(owner, "before_flush", invalidate)
        event.remove(owner, "do_orm_execute", execute)
        _active.reset(token)
        syntax.clear()
        closed.clear()
        frozen.clear()
        keep.clear()
