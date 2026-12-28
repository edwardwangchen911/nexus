"""Bounded row reuse inside one verified read-only repeatable-read transaction.

Reuse complete ORM entities, selected raw columns and the fixed listing query.
Callers still run every binding, time, hash, policy and qualification check.
"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import Row, event, inspect
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapper, ORMExecuteState
from sqlalchemy.sql import Select, operators, visitors
from sqlalchemy.sql.elements import BinaryExpression, BindParameter, ColumnClause, TextClause
from sqlalchemy.sql.functions import FunctionElement

from nexus.domain.time import require_utc
from nexus.market.current_identity import SOURCE as IDENTITY_SOURCE
from nexus.market.current_listing_revision import _BASE_IDENTITY_ROWS
from nexus.market.current_listing_revision import SOURCE as LISTING_SOURCE
from nexus.persistence.base import UTCDateTime
from nexus.persistence.models.agents import (
    AgentModelConfigRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
from nexus.persistence.models.data import DataArtifact, DataSnapshot
from nexus.persistence.models.economic import EconomicEvaluationRecord
from nexus.persistence.models.market import Instrument, InstrumentAlias, LatestQuote
from nexus.persistence.models.paper import PaperFillRecord, PaperPositionSnapshotRecord
from nexus.persistence.models.research import Filing, ResearchEvidenceRef
from nexus.persistence.models.runtime import AuditEvent, JobAttempt
from nexus.workbench.history_versions import inputs_supported

# Direct, immutable columns only. Neither ORM objects nor evaluated expressions
# (even a count or an existence check) are valid scalar projections here.
_COLUMNS = (
    (InstrumentAlias.symbol,),
    (Filing.evidence_ref_id,),
    (AuditEvent.event_hash,),
    (LatestQuote.id,),
    (EconomicEvaluationRecord.id,),
    (ExchangeCalendarSessionRecord.session,),
    (PaperPositionSnapshotRecord.as_of,),
    (PaperFillRecord.payload_hash,),
    (AgentResearchRunRecord.id,),
    (
        ResearchEvidenceRef.id,
        ResearchEvidenceRef.source,
        ResearchEvidenceRef.provider_object_id,
        ResearchEvidenceRef.revision,
        ResearchEvidenceRef.available_at,
        ResearchEvidenceRef.location,
        ResearchEvidenceRef.content_hash,
    ),
    (
        AgentResearchRunRecord.id,
        AgentResearchRunRecord.data_snapshot_id,
        AgentResearchRunRecord.instrument_id,
        AgentResearchRunRecord.decision_time,
    ),
    (
        DataArtifact.id,
        DataArtifact.uri,
        DataArtifact.sha256,
        DataArtifact.byte_size,
        DataArtifact.source,
        DataArtifact.created_at,
        DataArtifact.observed_at,
        DataArtifact.available_at,
        DataArtifact.received_at,
    ),
)

# Primary-key loads that the history reader later repeats via Session.get.
# A forced read still reaches the database. Hold its complete positive row
# under the same size and invalidation limits as other snapshot reads.
_RELOADS = frozenset({AgentModelConfigRecord, AgentResearchOutputRecord, Instrument, DataSnapshot})


def _raw_columns(descriptions: Any) -> bool:
    return any(
        len(descriptions) == len(columns)
        and all(item["expr"] is column for item, column in zip(descriptions, columns, strict=True))
        for columns in _COLUMNS
    )


@dataclass(frozen=True)
class _Rows:
    result: Any
    models: frozenset[Mapper[Any]]
    width: int
    count: int
    size: int
    issuer: tuple[UUID, UUID] | None = None


def _objects(value: Any, width: int) -> tuple[Any, ...]:
    # Projected SQLAlchemy rows and partitioned tuples both wrap one entity.
    if width == 1 and isinstance(value, tuple | Row):
        return tuple(value)
    return tuple(item for item in ((value,) if width == 1 else value[:width]) if item is not None)


def _refresh_id(state: ORMExecuteState, mapper: Mapper[Any]) -> UUID | None:
    """Recognize only a single mapped UUID primary-key equality (Session.get)."""
    query = state.statement
    if not isinstance(query, Select) or len(mapper.primary_key) != 1:
        return None
    col = mapper.primary_key[0]
    clause = query.whereclause
    params = state.parameters
    if (
        len(query.column_descriptions) != 1
        or query.column_descriptions[0]["expr"] is not mapper.class_
        or not isinstance(clause, BinaryExpression)
        or clause.operator is not operators.eq
        or not isinstance(clause.left, ColumnClause)
        or clause.left.table is not mapper.local_table
        or not clause.left.shares_lineage(col)
        or not isinstance(clause.right, BindParameter)
        or clause.right.callable is not None
        or not isinstance(params, dict)
        or params.keys() != {clause.right.key}
    ):
        return None
    value = params[clause.right.key]
    return value if isinstance(value, UUID) else None


def _other_entities(entry: _Rows, mapper: Mapper[Any], key: UUID) -> bool:
    # A column or aggregate can depend on an entity outside its projection.
    # Keep only positive, fully identified entities unrelated to the refresh.
    if (
        entry.width == 2
        and entry.result.data
        and entry.models == {inspect(DataSnapshot), inspect(ResearchEvidenceRef)}
    ):
        # A complete snapshot/reference pair has two exact positive keys.
        # Keep it only when neither side is the refreshed primary key.
        for pair in entry.result.data:
            if len(pair) != 2 or any(item is None for item in pair):
                return False
            relevant = [inspect(item) for item in pair if inspect(item).mapper is mapper]
            if len(relevant) != 1 or not relevant[0].identity or relevant[0].identity == (key,):
                return False
        return True
    if entry.width != 1 or not entry.result.data:
        return False
    for row in entry.result.data:
        entity = inspect(_objects(row, entry.width)[0])
        if entity.mapper is not mapper or not entity.identity or entity.identity == (key,):
            return False
    return True


def _listing_issuer(params: Any, result: Any) -> tuple[UUID, UUID] | None:
    # The outer join also checks existence of the *expected* instrument.
    # Reject empty, missing or conflicting instruments, even historical ones.
    expected = params.get("expected_instrument_id") if type(params) is dict else None
    if not isinstance(expected, UUID) or not result.data:
        return None
    identities = {inspect(row[1]).identity if row[1] is not None else None for row in result.data}
    if len(identities) != 1:
        return None
    actual = identities.pop()
    if not actual or len(actual) != 1 or not isinstance(actual[0], UUID):
        return None
    return expected, actual[0]


def _non_identity_snapshot(value: Any, identifier: UUID) -> bool:
    snapshot = _objects(value, 1)[0]
    if not isinstance(snapshot, DataSnapshot):
        return False
    state = inspect(snapshot)
    source = state.dict.get("source")
    return (
        state.identity == (identifier,)
        and isinstance(source, str)
        and source not in (IDENTITY_SOURCE, LISTING_SOURCE)
    )


def _read_rows(result: Any, listing: bool) -> Any:
    if not listing:
        return result()
    # Never hand the shared JSON arrays or nested proof payloads to a caller.
    return result.with_new_rows([(*row[:2], *deepcopy(row[2:])) for row in result.data])()


def _stage_bindings(params: Any) -> tuple[Any, ...] | None:
    # Only exact stage rows from the frozen reader. Never retain route validity,
    # pricing, lease decisions, clocks or even a terminal qualification.
    if type(params) is not dict or not isinstance(params.get("run"), UUID):
        return None
    if params.keys() == {"run"}:
        return (params["run"],)
    if params.keys() == {"run", "now"} and type(params["now"]) is datetime:
        return params["run"], params["now"].isoformat()
    if params.keys() != {"run", "o", "v", "c"} or any(
        type(params[k]) is not list
        or len(params[k]) > 3
        or any(type(i) is not int or i not in (1, 2, 3) for i in params[k])
        for k in ("o", "v", "c")
    ):
        return None
    return params["run"], *(tuple(params[k]) for k in ("o", "v", "c"))


def _copy_stage_rows(result: Any) -> Any:
    # Raw mappings may contain mutable JSON. The original never leaves this scope.
    return result.with_new_rows([deepcopy(tuple(row)) for row in result.data])()


def _simple(mapper: Mapper[Any]) -> bool:
    return all(
        child.local_table is mapper.base_mapper.local_table
        and not child.relationships
        and not any(prop.deferred for prop in child.column_attrs)
        for child in mapper.base_mapper.self_and_descendants
    )


@asynccontextmanager
async def snapshot_rows(
    session: AsyncSession,
    *,
    max_entries: int = 2048,
    max_rows: int = 4096,
    max_bytes: int = 32 * 1024 * 1024,
) -> AsyncIterator[None]:
    if any(type(n) is not int or n < 1 for n in (max_entries, max_rows, max_bytes)):
        raise ValueError("WORKBENCH_SNAPSHOT_LIMIT_INVALID")
    from nexus.workbench.snapshot_mode import snapshot_mode

    async with snapshot_mode(session) as verified:
        if not verified:
            yield
            return
        async with _snapshot_rows(session, max_entries, max_rows, max_bytes):
            yield


@asynccontextmanager
async def _snapshot_rows(
    session: AsyncSession, max_entries: int, max_rows: int, max_bytes: int
) -> AsyncIterator[None]:
    from nexus.agents.paper_context import current_daily_sec_parses
    from nexus.agents.research_stages.proof import _AUTHORIZATIONS, _CLEANUP, _TERMINAL_MEMBER
    from nexus.agents.research_stages.protocol import _FROZEN_EVIDENCE
    from nexus.agents.sol_price_authority import _FROZEN_MODEL_READ
    from nexus.workbench.history_selectors import evidence_rows, grouped_rows, unrelated_groups

    stage_queries = (_TERMINAL_MEMBER, _AUTHORIZATIONS, _CLEANUP, _FROZEN_EVIDENCE)
    reader = asyncio.current_task()
    owner = session.sync_session
    transaction = owner.get_transaction()
    nested = owner.get_nested_transaction()
    cache: dict[Any, _Rows] = {}
    # A refresh invalidates every dependent result, including both sides of
    # joins. Index dependencies so it need not scan unrelated cached evidence.
    dependents: dict[Mapper[Any], set[Any]] = {}
    rows = size = 0
    active = True

    def discard(keys: list[Any]) -> None:
        nonlocal rows, size
        for key in keys:
            entry = cache.pop(key)
            for model in entry.models:
                keys_for_model = dependents[model]
                keys_for_model.remove(key)
                if not keys_for_model:
                    del dependents[model]
            rows -= entry.count
            size -= entry.size

    def remember(
        key: Any,
        result: Any,
        models: frozenset[Mapper[Any]],
        width: int,
        columns: bool,
        listing: bool,
        values: str,
        issuer: tuple[UUID, UUID] | None = None,
    ) -> None:
        nonlocal rows, size
        retained = (
            sum(
                len(
                    repr(
                        tuple(getattr(row, col.key) for col in inspect(row).mapper.column_attrs)
                    ).encode()
                )
                for value in result.data
                for row in _objects(value, width)
            )
            + len(values)
            + 32 * len(result.data)
        )
        if columns:
            retained += sum(len(repr(tuple(row)).encode()) for row in result.data)
        if listing:
            retained += sum(len(repr(row[2:]).encode()) for row in result.data)
        count = sum(max(1, len(_objects(value, width))) for value in result.data)
        if len(cache) < max_entries and rows + count <= max_rows and size + retained <= max_bytes:
            cache[key] = _Rows(result, models, width, count, retained, issuer)
            for model in models:
                dependents.setdefault(model, set()).add(key)
            rows += count
            size += retained

    def refresh_rows(state: ORMExecuteState) -> tuple[Any, bool]:
        nonlocal active
        if (
            state.is_column_load
            or state.is_relationship_load
            or getattr(state.statement, "_for_update_arg", None) is not None
            or any(state.execution_options.get(k) for k in ("yield_per", "stream_results"))
            or not inputs_supported(session)
            or (context := current_daily_sec_parses(session)) is None
        ):
            return None, False
        try:
            fresh = state.invoke_statement().freeze()
        except BaseException:
            active = False
            cache.clear()
            dependents.clear()
            raise
        return fresh, (
            len(fresh.data) == 1
            and current_daily_sec_parses(session) is context
            and inputs_supported(session)
        )

    def complete_identity(entity: Any, mapper: Mapper[Any]) -> UUID | None:
        if (
            entity is not None
            and entity.session is owner
            and entity.persistent
            and entity.mapper is mapper
            and entity.identity
            and len(entity.identity) == 1
            and isinstance(entity.identity[0], UUID)
            and not entity.unloaded
            and not entity.expired_attributes
        ):
            return entity.identity[0]
        return None

    def primary_refresh(
        state: ORMExecuteState, mapper: Mapper[Any], identifier: UUID
    ) -> tuple[set[Any], Any, bool]:
        """Always execute the refresh, then keep only a full positive identity."""
        fresh, valid = refresh_rows(state)
        if not valid:
            return set(), fresh, False
        entity = inspect(_objects(fresh.data[0], 1)[0])
        if complete_identity(entity, mapper) != identifier:
            return set(), fresh, False
        listings = {k for k in dependents.get(mapper, ()) if cache[k].issuer}
        if mapper.class_ is Instrument:
            listings = {k for k in listings if identifier not in (cache[k].issuer or ())}
        elif mapper.class_ is DataSnapshot and not _non_identity_snapshot(
            fresh.data[0], identifier
        ):
            listings.clear()
        return listings, fresh, True

    def execute(state: ORMExecuteState) -> Any:
        nonlocal rows, size, active
        if (
            not active
            or owner.get_transaction() is not transaction
            or owner.get_nested_transaction() is not nested
            or not session.is_active
        ):
            active = False
            cache.clear()
            dependents.clear()
            return None
        if session.new or session.dirty or session.deleted:
            cache.clear()
            dependents.clear()
            rows = size = 0
            return None
        statement = state.statement
        # Session.get(populate_existing=True) puts this flag on the ORM load
        # options rather than on the statement's execution options.
        refresh = state.execution_options.get("populate_existing") or (
            state.is_select and getattr(state.load_options, "_populate_existing", False)
        )
        same_reader = (
            nested is None
            and transaction is not None
            and transaction.is_active
            and reader is not None
            and asyncio.current_task() is reader
        )
        if (
            same_reader
            and isinstance(statement, TextClause)
            and any(statement is query for query in stage_queries)
            and not refresh
            and not any(state.execution_options.get(k) for k in ("yield_per", "stream_results"))
        ):
            bindings = _stage_bindings(state.parameters)
            if bindings is None:
                return None
            stage_key = (statement, bindings)
            hit = cache.get(stage_key)
            if hit is not None:
                return _copy_stage_rows(hit.result)
            raw = state.invoke_statement().freeze()
            n = len(raw.data)
            if n and n <= 3 and len(cache) < max_entries and rows + n <= max_rows:
                cost = len(repr((bindings, [tuple(row) for row in raw.data])).encode()) + 32 * n
                if size + cost <= max_bytes:
                    cache[stage_key] = _Rows(raw, frozenset(), 0, n, cost)
                    size += cost
                    rows += n
                    return _copy_stage_rows(raw)
            return raw()
        if (
            not same_reader
            or not isinstance(statement, Select)
            or not state.is_select
            or not state.is_orm_statement
            or refresh
            or state.is_column_load
            or state.is_relationship_load
            or getattr(statement, "_for_update_arg", None) is not None
            or any(state.execution_options.get(k) for k in ("yield_per", "stream_results"))
        ):
            # Explicit refresh must invalidate previously retained objects.
            if refresh or state.is_column_load:
                refreshed = frozenset(mapper.base_mapper for mapper in state.all_mappers)
                if (
                    not refreshed
                    or not isinstance(statement, Select)
                    or statement._with_options
                    or any(not _simple(mapper) for mapper in refreshed)
                ):
                    cache.clear()
                    dependents.clear()
                    rows = size = 0
                else:
                    fresh = None
                    for mapper in refreshed:
                        if mapper not in dependents and mapper.class_ not in _RELOADS:
                            continue
                        identifier = _refresh_id(state, mapper) if same_reader else None
                        retained = (
                            unrelated_groups(session, state, mapper.class_)
                            if identifier is None and same_reader
                            else set()
                        )
                        pin = False
                        if identifier is not None and mapper.class_ in _RELOADS:
                            retained, fresh, pin = primary_refresh(state, mapper, identifier)
                        if (
                            mapper.class_ in (AgentResearchRunRecord, DataArtifact, AuditEvent)
                            and same_reader
                            and not state.is_column_load
                            and all(
                                isinstance(d["expr"], type) for d in statement.column_descriptions
                            )
                            and inputs_supported(session)
                            and current_daily_sec_parses(session) is not None
                        ):
                            # Frozen scalar columns contain no ORM state. Refreshing
                            # the entity cannot change its persisted columns in
                            # this snapshot. A projection refresh still evicts it.
                            retained.update(
                                k
                                for k in dependents[mapper]
                                if cache[k].width == 0 and cache[k].result.data
                            )
                        discard(
                            [
                                k
                                for k in dependents.get(mapper, ())
                                if k not in retained
                                and (
                                    identifier is None
                                    or not _other_entities(cache[k], mapper, identifier)
                                )
                            ]
                        )
                        if pin:
                            # Identity-map lifetime only. A SELECT or a later
                            # forced refresh can never hit this private key.
                            remember((mapper, identifier), fresh, refreshed, 1, False, False, "")
                    if same_reader and (len(refreshed) == 2 or statement is _FROZEN_MODEL_READ):
                        # Always run the fresh query. Keep only its model alive for
                        # Session.get, never the price or route/attempt validation.
                        pair = tuple(d["expr"] for d in statement.column_descriptions)
                        if len(pair) == 2 and (
                            pair[0] is AgentModelConfigRecord
                            and (pair[1] is JobAttempt or statement is _FROZEN_MODEL_READ)
                            or pair[0] is AgentResearchRunRecord
                            and pair[1] is AgentModelConfigRecord
                        ):
                            fresh, valid = refresh_rows(state)
                            if valid:
                                index = 0 if pair[0] is AgentModelConfigRecord else 1
                                model = inspect(AgentModelConfigRecord)
                                member = inspect(fresh.data[0][index], raiseerr=False)
                                key_id = complete_identity(member, model)
                                if key_id is not None:
                                    only_model = fresh().columns(index).freeze()
                                    remember(
                                        (model, key_id),
                                        only_model,
                                        frozenset({model}),
                                        1,
                                        False,
                                        False,
                                        "",
                                    )
                    return fresh() if fresh is not None else None
            return None
        # Only this exact, fixed query joins two entities with two existence
        # flags and two JSON aggregates. Its day and issuer are bound parameters.
        listing = statement is _BASE_IDENTITY_ROWS
        descriptions = statement.column_descriptions
        if listing:
            descriptions = descriptions[:2]
        if statement._with_options or not descriptions:
            return None
        columns = not isinstance(descriptions[0]["expr"], type)
        if columns:
            if not _raw_columns(descriptions):
                return None
        elif len(descriptions) > 2 or any(
            not isinstance(item["expr"], type) for item in descriptions
        ):
            return None
        models = frozenset(
            inspect(item["entity"] if columns else item["expr"]).base_mapper
            for item in descriptions
        )
        if listing:
            models |= {inspect(DataSnapshot)}
        if any(not _simple(mapper) for mapper in models):
            return None
        width = 0 if columns else len(descriptions)
        # Database clocks and other evaluated expressions are never memoized,
        # even when they occur inside a predicate of an entity SELECT.
        if any(
            isinstance(node, TextClause)
            or (not listing and isinstance(node, ColumnClause) and node.is_literal)
            or (
                isinstance(node, FunctionElement)
                and not (listing and node.name in ("jsonb_agg", "jsonb_build_array"))
            )
            for node in visitors.iterate(statement)
        ):
            return None
        compiled = statement._generate_cache_key()
        if compiled is None or any(bind.callable is not None for bind in compiled.bindparams):
            return None
        bindings_for_key = [bind.value for bind in compiled.bindparams]
        if width == 1 and descriptions[0]["expr"] is ResearchEvidenceRef:
            # Match UTCDateTime's persisted and bound representation, including
            # a context cutoff parsed by Pydantic with its own UTC tzinfo.
            for i, bind in enumerate(compiled.bindparams):
                if type(bind.type) is UTCDateTime and type(bind.value) is datetime:
                    if bind.value.utcoffset() is None:
                        return None
                    bindings_for_key[i] = require_utc(bind.value)
        values = repr((bindings_for_key, state.parameters))
        if len(values) > 16 * 1024:
            return None
        key = (compiled.key, values)
        cached = cache.get(key)
        if cached is not None:
            if all(
                entity.session is owner
                and entity.persistent
                and not entity.expired
                and not entity.expired_attributes
                and not entity.unloaded
                for row in cached.result.data
                for item in _objects(row, cached.width)
                for entity in (inspect(item),)
            ):
                return _read_rows(cached.result, listing)
            discard([key])
        # Freeze database rows, not the result of any domain validator.
        if width == 1 or (
            width == 2
            and descriptions[0]["expr"] is DataSnapshot
            and descriptions[1]["expr"] is ResearchEvidenceRef
        ):
            if width == 2 or descriptions[0]["expr"] is InstrumentAlias:
                grouped = evidence_rows(session, state, key, compiled, width == 1)
            else:
                grouped = grouped_rows(session, state, descriptions[0]["expr"], compiled)
            if grouped is not None and key in grouped:
                for other, frozen in grouped.items():
                    if other not in cache:
                        remember(other, frozen, models, width, columns, listing, other[1])
                return grouped[key]()
        result = state.invoke_statement().freeze()
        issuer = _listing_issuer(state.parameters, result) if listing else None
        remember(key, result, models, width, columns, listing, values, issuer)
        return _read_rows(result, listing)

    event.listen(owner, "do_orm_execute", execute, retval=True)
    try:
        yield
    finally:
        active = False
        event.remove(owner, "do_orm_execute", execute)
        cache.clear()
        dependents.clear()
