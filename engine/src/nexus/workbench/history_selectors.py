"""Load identical, single-entity historical equality reads together.

Keys only suggest a larger IN list. The original frozen-result cache governs
identity, ownership, refresh invalidation and capacity. No raw execution,
pricing, lifecycle function, or computed decision is retained here.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import Table, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import ORMExecuteState
from sqlalchemy.sql import Select, operators
from sqlalchemy.sql.elements import BinaryExpression, BindParameter, ColumnClause

from nexus.agents.paper_context import SOURCE, current_daily_sec_parses
from nexus.persistence.models import agents
from nexus.persistence.models.economic import EconomicLaneCycleRecord
from nexus.persistence.models.monitoring import MonitorIncrement
from nexus.persistence.models.paper import AgentPaperCycleEventRecord as CycleEvent
from nexus.persistence.models.research import ResearchEvidenceRef as Ref
from nexus.persistence.models.runtime import JobAttempt, JobLease
from nexus.workbench.history_evidence_rows import Hints, grouped_evidence_rows
from nexus.workbench.history_inputs import prefetch_history
from nexus.workbench.history_versions import inputs_supported

if TYPE_CHECKING:
    from nexus.paper.manual_request import _TerminalCycleRuns


@dataclass
class _Batch:
    owner: object
    cycles: set[UUID]
    runs: set[UUID]
    output_runs: set[UUID]
    synthesis: set[UUID]
    jobs: set[UUID]
    pairs: set[tuple[UUID, UUID]]
    manifests: set[tuple[UUID, ...]]
    lookups: Hints
    tried: set[type[Any]] = field(default_factory=set)
    positive: dict[type[Any], dict[tuple[Any, str], UUID]] = field(default_factory=dict)


_current: ContextVar[_Batch | None] = ContextVar("history_selectors", default=None)


@asynccontextmanager
async def history_selectors(
    session: AsyncSession,
    groups: dict[UUID, "_TerminalCycleRuns"],
    *,
    output_runs: set[UUID] | None = None,
) -> AsyncIterator[None]:
    owner = current_daily_sec_parses(session)
    if (
        owner is None
        or not 2 <= len(groups) <= 41
        or any(group.stage_jobs is None for group in groups.values())
    ):
        yield
        return
    runs = [run for group in groups.values() for run in group.research]
    jobs = [job for group in groups.values() for job in group.jobs]
    synthesis = {run.id for group in groups.values() for run in group.synthesis}
    if max(len(runs), len(jobs), len(synthesis)) > 200:
        yield
        return
    lookups = Hints()
    manifests = await prefetch_history(session, runs, lookups=lookups)
    by_run = {str(run.id): run.id for run in runs}
    pairs = set()
    for job in jobs:
        key = job.payload.get("run_id") if isinstance(job.payload, dict) else None
        if isinstance(key, str) and key in by_run:
            pairs.add((by_run[key], job.id))
    run_ids = set(by_run.values())
    # Unknown research and synthesis usage can need the same output rows.
    # A request outside this hint still performs its original run-specific read.
    batch = _Batch(
        owner,
        set(groups),
        run_ids,
        run_ids.intersection(output_runs or ()),
        synthesis,
        {job.id for job in jobs},
        pairs,
        manifests or set(),
        lookups if manifests else Hints(),
    )
    token = _current.set(batch)
    try:
        yield
    finally:
        _current.reset(token)


_SELECTORS: dict[type[Any], tuple[str, str, bool]] = {
    agents.AgentDailyBudgetReservationRecord: ("runs", "run_id", False),
    agents.AgentResearchOutputRecord: ("output_runs", "run_id", True),
    agents.AgentResearchEventRecord: ("runs", "run_id", True),
    EconomicLaneCycleRecord: ("cycles", "cycle_id", False),
    # Only unfiltered attempt sets. Multiple attempts fall back to the original
    # reader, and the separate latest-attempt refresh always goes to the DB.
    JobAttempt: ("jobs", "job_id", False),
    JobLease: ("jobs", "job_id", False),
    agents.AgentPortfolioSynthesisRunRecord: ("cycles", "cycle_id", False),
    agents.AgentPortfolioSynthesisOutputRecord: ("synthesis", "run_id", False),
    agents.AgentPortfolioSynthesisBudgetReservationRecord: ("synthesis", "run_id", False),
    CycleEvent: ("cycles", "cycle_id", True),
}


def unrelated_groups(
    session: AsyncSession, state: ORMExecuteState, model: type[Any]
) -> set[tuple[Any, str]]:
    """An explicit refresh still runs; evict its group, not every other job.

    Only known positive partitions from this exact reader qualify. Never
    infer partition keys from an ORM instance's mutable local attributes.
    """
    batch = _current.get()
    query = state.statement
    if (
        batch is None
        or model not in batch.positive
        or not inputs_supported(session)
        or current_daily_sec_parses(session) is not batch.owner
        or state.parameters is not None
        or not state.execution_options.get("populate_existing")
        or state.is_column_load
        or state.is_relationship_load
        or any(state.execution_options.get(k) for k in ("yield_per", "stream_results"))
        or not isinstance(query, Select)
        or query._with_options
        or getattr(query, "_for_update_arg", None) is not None
    ):
        return set()
    columns = tuple(item["expr"] for item in query.column_descriptions)
    clause: object
    if len(columns) == 1 and columns[0] is model and not query._setup_joins:
        # Top-level WHERE criteria are ANDed. Never look through an OR.
        if not query._where_criteria:
            return set()
        clause = query._where_criteria[0]
    elif (
        model is JobAttempt
        and len(columns) == 2
        and columns[0] is agents.AgentModelConfigRecord
        and columns[1] is JobAttempt
        and len(query._setup_joins) == 1
    ):
        # _read_model_attempts joins exactly one job. Its route predicate,
        # model and attempts must be read from the database on every call.
        target, clause, _, flags = query._setup_joins[0]
        if (
            not isinstance(target, Table)
            or not target.compare(JobAttempt.__table__)
            or any(flags.values())
        ):
            return set()
    else:
        return set()
    col = getattr(model, _SELECTORS[model][1])
    if (
        not isinstance(clause, BinaryExpression)
        or clause.operator is not operators.eq
        or not isinstance(clause.left, ColumnClause)
        or clause.left.table is not model.__table__
        or not clause.left.shares_lineage(col)
        or not isinstance(clause.right, BindParameter)
        or clause.right.type is not col.type
        or not clause.right.unique
        or clause.right.callable is not None
        or not isinstance(clause.right.value, UUID)
    ):
        return set()
    target_id = clause.right.value
    return {key for key, group in batch.positive[model].items() if group != target_id}


def _references(
    session: AsyncSession, state: ORMExecuteState, batch: _Batch, compiled: Any
) -> dict[tuple[Any, str], Any] | None:
    """Serve complete manifests and positive, unique context keys only."""
    if len(batch.manifests) < 2 or len(compiled.bindparams) != 1:
        return None
    target = compiled.bindparams[0].value
    if (
        not isinstance(target, list)
        or not all(isinstance(v, UUID) for v in target)
        or tuple(target) not in batch.manifests
    ):
        return None
    tested = select(Ref).where(Ref.id.in_(target))._generate_cache_key()
    if tested is None or tested.key != compiled.key:
        return None
    batch.tried.add(Ref)
    ids = {key for manifest in batch.manifests for key in manifest}
    # Read the persisted keys independently from the identity map, so local
    # ORM values can never cause a different context predicate to match.
    fields = (
        Ref.source,
        Ref.provider_object_id,
        Ref.revision,
        Ref.content_hash,
        Ref.available_at,
        Ref.location,
        Ref.byte_length,
    )
    query = select(Ref, Ref.id, *fields).where(Ref.id.in_(ids))
    raw = state.invoke_statement(statement=query).freeze()
    if len(raw.data) != len(ids) or current_daily_sec_parses(session) is not batch.owner:
        return None
    entities = raw().columns(0).freeze()
    results = {}
    by_id: dict[UUID, Ref] = {}

    def subset(keys: tuple[UUID, ...]) -> Any:
        rows: list[Any] = [(by_id[key],) for key in keys]
        return entities.with_new_rows(rows)

    for row, key, *values in raw.data:
        if key not in ids or key in by_id or row.id != key:
            return None
        by_id[key] = row
        if values[0] == SOURCE:
            # (source, provider_object_id, revision) is unique. Every other
            # predicate must also match before serving this positive row.
            context = select(Ref).where(*(f == v for f, v in zip(fields, values, strict=True)))
            shape = context._generate_cache_key()
            if shape is not None:
                results[shape.key, repr((values, None))] = subset((key,))
    for manifest in batch.manifests:
        results[compiled.key, repr(([list(manifest)], None))] = subset(manifest)
    return results


def evidence_rows(
    session: AsyncSession,
    state: ORMExecuteState,
    key: tuple[Any, str],
    compiled: Any,
    aliases: bool,
) -> dict[tuple[Any, str], Any] | None:
    batch = _current.get()
    if (
        batch is None
        or state.parameters is not None
        or current_daily_sec_parses(session) is not batch.owner
    ):
        return None
    result = grouped_evidence_rows(state, batch.lookups, key, compiled, aliases)
    return result if current_daily_sec_parses(session) is batch.owner else None


def grouped_rows(
    session: AsyncSession, state: ORMExecuteState, model: type[Any], compiled: Any
) -> dict[tuple[Any, str], Any] | None:
    batch = _current.get()
    if (
        batch is None
        or (model not in _SELECTORS and model not in (MonitorIncrement, Ref))
        or model in batch.tried
        or state.parameters is not None
        or current_daily_sec_parses(session) is not batch.owner
    ):
        return None
    if model is Ref:
        return _references(session, state, batch, compiled)
    values = tuple(b.value for b in compiled.bindparams)
    if not values or not all(isinstance(value, UUID) for value in values):
        return None
    single = select(model)
    many = select(model)
    keys: set[tuple[UUID, ...]]
    attrs: tuple[str, ...]
    if model is MonitorIncrement:
        if values not in batch.pairs:
            return None
        keys = set(batch.pairs)
        attrs = ("run_id", "job_id")
        single = single.where(model.run_id == values[0], model.job_id == values[1])
        many = many.where(model.run_id.in_(batch.runs))
        ordered = False
    else:
        field_name, attr, ordered = _SELECTORS[model]
        ids: set[UUID] = getattr(batch, field_name)
        if len(values) != 1 or values[0] not in ids:
            return None
        keys = {(k,) for k in ids}
        attrs = (attr,)
        col = getattr(model, attr)
        single = single.where(col == values[0])
        many = many.where(col.in_(ids))
        if ordered:
            single = single.order_by(model.sequence)
            many = many.order_by(model.sequence)
    tested = single._generate_cache_key()
    if tested is None or tested.key != compiled.key or len(keys) < 2:
        return None
    batch.tried.add(model)
    limit = min(512, len(keys) * (16 if ordered else 1))
    # Partition by the persisted keys. A previously loaded identity might
    # still carry a caller-local value even in a read-only transaction.
    keyed = many.add_columns(*(getattr(model, name) for name in attrs))
    frozen = state.invoke_statement(statement=keyed.limit(limit + 1)).freeze()
    if len(frozen.data) > limit or current_daily_sec_parses(session) is not batch.owner:
        return None
    result: dict[tuple[UUID, ...], list[Any]] = {k: [] for k in keys}
    for row, *persisted in frozen.data:
        value = tuple(persisted)
        if value != tuple(getattr(row, name) for name in attrs):
            return None
        if value not in result or (result[value] and not ordered):
            return None
        result[value].append((row,))
    entities = frozen().columns(0).freeze()
    if model in (JobAttempt, agents.AgentResearchOutputRecord) and inputs_supported(session):
        batch.positive[model] = {
            (compiled.key, repr((list(k), None))): k[0] for k, v in result.items() if v
        }
    return {
        (compiled.key, repr((list(k), None))): entities.with_new_rows(v) for k, v in result.items()
    }
