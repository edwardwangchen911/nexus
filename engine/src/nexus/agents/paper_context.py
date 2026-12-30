"""Frozen, redacted market and portfolio context for one Agent paper decision."""

import asyncio
import hashlib
import json
import math
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, localcontext
from enum import StrEnum
from typing import Literal, cast
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    ValidationError,
    field_validator,
    model_serializer,
    model_validator,
)
from sqlalchemy import inspect, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstanceState, SessionTransaction

from nexus.agents.execution_authority import MAX_FROZEN_EVIDENCE
from nexus.backtest.universe import universe_definition_parse_scope
from nexus.monitoring.contracts import PRICE_REVIEW_BASIS, PRICE_REVIEW_VERSION
from nexus.monitoring.daily_context import DailyMonitorContext, DailyMonitorGap
from nexus.monitoring.daily_v2_context import DailyEventContext, DailyEventGap
from nexus.monitoring.disclosure_context import (
    DISCLOSURE_REVIEW_TARGET,
    DisclosureMonitoringContext,
    DisclosureReviewTarget,
    freeze_disclosure_baseline,
    validate_disclosure_baseline,
)
from nexus.monitoring.durable_sec_daily import (
    DailySecParses,
    DurableSecPendingContext,
    DurableSecPendingGap,
)
from nexus.monitoring.evaluation import frozen_quote_midpoint
from nexus.monitoring.observations import read_latest_price
from nexus.paper.agent_cycle_models import CandidateManifestEntry
from nexus.persistence.models.agents import (
    AgentDataSnapshotEvidenceRecord,
    AgentModelConfigRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.data import (
    DataArtifact,
    DataSnapshot,
    PriceBarRecord,
    PriceBarSetAuthority,
    PriceSeriesManifest,
)
from nexus.persistence.models.market import LatestQuote
from nexus.persistence.models.paper import AgentPaperCycleEventRecord, AgentPaperCycleRecord
from nexus.persistence.models.research import ResearchEvidenceRef
from nexus.research.longbridge_observation import (
    LongbridgeObservation,
    latest_observation,
    verify_observation,
)
from nexus.risk.canonical import canonical_paper_projection_hash
from nexus.risk.models import PaperPortfolioProjection

SOURCE = "nexus_agent_paper_context"
SNAPSHOT_SOURCE = "nexus_agent_paper"
SNAPSHOT_SCHEMA = "agent_paper_research_v1"
_LEGACY_SNAPSHOT_AUTHORITY = ("nexus_research", "research_filings_v1")


class FrozenAgentPaperContextStatus(StrEnum):
    MISSING = "missing"
    VALID = "valid"
    INVALID = "invalid"


class AgentPaperDecisionQuote(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source: Literal["schwab"] = "schwab"
    feed: Literal["l1"] = "l1"
    delivery_mode: Literal["real_time"] = "real_time"
    delayed: Literal[False] = False
    bid: str
    ask: str
    observed_at: datetime
    available_at: datetime
    received_at: datetime


class AgentPaperPriorDaily(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source: Literal["alpaca"] = "alpaca"
    feed: Literal["sip"] = "sip"
    delivery_mode: Literal["delayed"] = "delayed"
    adjustment: Literal["all"] = "all"
    session: str
    close: str


class AgentPaperPortfolioContext(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    candidate_position_weight: str
    cash_weight: str
    projection_hash: str = Field(pattern=r"^[0-9a-f]{64}$")


class AgentPaperResearchContext(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    cycle_id: UUID
    instrument_id: UUID
    decision_time: datetime
    decision_quote: AgentPaperDecisionQuote
    longbridge_observation: LongbridgeObservation | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    prior_daily: AgentPaperPriorDaily
    paper_portfolio: AgentPaperPortfolioContext
    execution_locked: Literal[True] = True
    pending_monitoring: DailyMonitorContext | None = None
    pending_monitoring_gap: DailyMonitorGap | None = None
    pending_monitoring_v2: DailyEventContext | None = None
    pending_monitoring_v2_gap: DailyEventGap | None = None
    pending_durable_sec: DurableSecPendingContext | None = None
    pending_durable_sec_gap: DurableSecPendingGap | None = None
    disclosure_monitoring: DisclosureMonitoringContext | None = None

    @field_validator("disclosure_monitoring", mode="before")
    @classmethod
    def _disclosure_json(cls, value: object) -> object:
        if isinstance(value, dict):
            return DisclosureMonitoringContext.model_validate_json(json.dumps(value))
        return value

    @model_validator(mode="after")
    def _validate_frozen_context(self) -> "AgentPaperResearchContext":
        observation = self.longbridge_observation
        if observation is not None and (
            observation.instrument_id != self.instrument_id
            or not observation.cutoff <= observation.received_at <= self.decision_time
        ):
            raise ValueError("AGENT_PAPER_RESEARCH_CONTEXT_INVALID")
        if sum(
            value is not None
            for value in (
                self.pending_monitoring,
                self.pending_monitoring_gap,
                self.pending_monitoring_v2,
                self.pending_monitoring_v2_gap,
            )
        ) > 1 or any(
            gap is not None and gap.observed_at != self.decision_time
            for gap in (
                self.pending_monitoring_gap,
                self.pending_monitoring_v2_gap,
            )
        ):
            raise ValueError("DAILY_MONITOR_GAP_INVALID")
        if self.pending_durable_sec is not None and self.pending_durable_sec_gap is not None:
            raise ValueError("DURABLE_SEC_PENDING_CONTEXT_INVALID")
        if (
            self.pending_durable_sec_gap is not None
            and self.pending_durable_sec_gap.observed_at != self.decision_time
        ):
            raise ValueError("DURABLE_SEC_PENDING_CONTEXT_INVALID")
        return self

    @model_serializer(mode="wrap")
    # Retain the closed serialization schema as well as historical payload bytes.
    def preserve_legacy_shape(self, handler: SerializerFunctionWrapHandler):  # type: ignore[no-untyped-def]
        value = cast(dict[str, object], handler(self))
        if self.pending_durable_sec is None:
            value.pop("pending_durable_sec", None)
        if self.pending_durable_sec_gap is None:
            value.pop("pending_durable_sec_gap", None)
        if self.disclosure_monitoring is None:
            value.pop("disclosure_monitoring", None)
        if self.pending_monitoring is None:
            value.pop("pending_monitoring", None)
        if self.pending_monitoring_gap is None:
            value.pop("pending_monitoring_gap", None)
        if self.pending_monitoring_v2 is None:
            value.pop("pending_monitoring_v2", None)
        if self.pending_monitoring_v2_gap is None:
            value.pop("pending_monitoring_v2_gap", None)
        return value


def _decimal(value: Decimal) -> str:
    return format(value.quantize(Decimal("0.000000000001")), "f")


def _content(context: AgentPaperResearchContext) -> bytes:
    return json.dumps(
        context.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
    ).encode()


def _price_review_view(context: AgentPaperResearchContext) -> dict[str, str] | None:
    """Express the frozen decision quote on the existing review basis, without a threshold."""
    midpoint = frozen_quote_midpoint(
        context.decision_quote, context.decision_time, max_age_seconds=60
    )
    if midpoint is None:
        return None
    return {
        "version": PRICE_REVIEW_VERSION,
        "currency": "USD",
        "price_basis": "unadjusted_bid_ask_midpoint",
        "midpoint": format(midpoint, "f"),
    }


def frozen_price_review_basis(
    context: AgentPaperResearchContext, context_hash: str, stored: object
) -> dict[str, str] | None:
    """Never enrich historical snapshots from today's instrument or quote records."""
    if not isinstance(stored, dict) or stored.get("context_hash") != context_hash:
        return None
    view = _price_review_view(context)
    if view is None or stored != {**view, "context_hash": context_hash}:
        return None
    return view


async def _verified_price_review_basis(
    session: AsyncSession, context: AgentPaperResearchContext, candidate: CandidateManifestEntry
) -> dict[str, str] | None:
    view = _price_review_view(context)
    if view is None:
        return None
    try:
        observation = await read_latest_price(
            session, instrument_id=candidate.instrument_id, now=context.decision_time
        )
    except ValidationError:
        return None
    quote = context.decision_quote
    if (
        observation is None
        or observation.instrument_id != context.instrument_id
        or observation.quote_id != candidate.decision_quote_id
        or observation.artifact_id != candidate.decision_artifact_id
        or observation.currency != view["currency"]
        or observation.price_basis != view["price_basis"]
        or observation.source != quote.source
        or observation.feed != quote.feed
        or observation.delivery_mode != quote.delivery_mode
        or observation.evidence_status != "verified"
        or observation.observed_at != quote.observed_at
        or observation.available_at != quote.available_at
        or observation.received_at != quote.received_at
        or observation.bid != Decimal(quote.bid)
        or observation.ask != Decimal(quote.ask)
    ):
        return None
    return view


async def prepare_agent_paper_research_snapshot(
    session: AsyncSession,
    *,
    cycle_id: UUID,
    decision_time: datetime,
    candidate: CandidateManifestEntry,
    projection: PaperPortfolioProjection,
    price_review_scope: bool = False,
    disclosure_scope: bool = False,
    disclosure_review_target: DisclosureReviewTarget | None = None,
    omit_monitor_event_bundle: bool = False,
) -> DataSnapshot:
    """Add exact cycle facts to an existing slow research snapshot without mutating it."""
    if type(omit_monitor_event_bundle) is not bool:
        raise ValueError("AGENT_PAPER_RESEARCH_CONTEXT_INVALID")
    base = await session.get(DataSnapshot, candidate.research_snapshot_id)
    quote = await session.get(LatestQuote, candidate.decision_quote_id)
    artifact = await session.get(DataArtifact, candidate.decision_artifact_id)
    prior_authority = await session.get(
        PriceBarSetAuthority, candidate.prior_daily_price_authority_id
    )
    if base is None or quote is None or artifact is None or prior_authority is None:
        raise ValueError("AGENT_PAPER_RESEARCH_CONTEXT_INVALID")
    prior_manifest = await session.get(
        PriceSeriesManifest, prior_authority.price_series_manifest_id
    )
    prior_bars = tuple(
        await session.scalars(
            select(PriceBarRecord).where(
                PriceBarRecord.price_series_manifest_id == prior_authority.price_series_manifest_id,
                PriceBarRecord.instrument_id == candidate.instrument_id,
            )
        )
    )
    base_evidence = tuple(
        await session.scalars(
            select(AgentDataSnapshotEvidenceRecord)
            .where(
                AgentDataSnapshotEvidenceRecord.data_snapshot_id == base.id,
                AgentDataSnapshotEvidenceRecord.instrument_id == candidate.instrument_id,
                AgentDataSnapshotEvidenceRecord.authority_kind == "research",
                AgentDataSnapshotEvidenceRecord.available_at <= decision_time,
            )
            .order_by(
                AgentDataSnapshotEvidenceRecord.available_at,
                AgentDataSnapshotEvidenceRecord.evidence_ref_id,
            )
        )
    )
    position = next(
        (item for item in projection.positions if item.instrument_id == candidate.instrument_id),
        None,
    )
    if (
        base.source != "nexus_research"
        or base.schema_version != "research_filings_v1"
        or base.provider_object_id != str(candidate.instrument_id)
        or base.available_at > decision_time
        or base.received_at > decision_time
        or not base_evidence
        or len(base_evidence) > MAX_FROZEN_EVIDENCE - 2
        or projection.as_of != decision_time
        or projection.nav <= 0
        # Research may observe occupied resources; activation/execution still owns
        # that guard. Freeze the full projection digest, including open orders.
        or canonical_paper_projection_hash(projection) != projection.projection_hash
        or quote.instrument_id != candidate.instrument_id
        or quote.source != "schwab"
        or quote.feed != "l1"
        or quote.delivery_mode != "real_time"
        or quote.event_kind != "quote"
        or quote.evidence_status != "verified"
        or quote.data_artifact_id != artifact.id
        or quote.bid is None
        or quote.ask is None
        or quote.bid <= 0
        or quote.ask < quote.bid
        or quote.available_at > decision_time
        or quote.received_at > decision_time
        or artifact.source != "schwab"
        or artifact.schema_version != "schwab_level_one_stream_v1"
        or artifact.sha256 != candidate.decision_evidence_hash
        or prior_manifest is None
        or prior_manifest.source != "alpaca"
        or prior_manifest.feed != "sip"
        or prior_manifest.delivery_mode != "delayed"
        or prior_manifest.adjustment != "all"
        or prior_manifest.interval != "1Day"
        or len(prior_bars) != 1
        or prior_bars[0].session != prior_authority.last_session
        or prior_bars[0].close <= 0
    ):
        raise ValueError("AGENT_PAPER_RESEARCH_CONTEXT_INVALID")
    prior = prior_bars[0]
    with localcontext() as decimal_context:
        decimal_context.prec = 28
        candidate_weight = (
            Decimal(0)
            if position is None
            else position.quantity * position.reference_close / projection.nav
        )
        cash_weight = (projection.available_cash + projection.reserved_cash) / projection.nav
    from nexus.monitoring.daily_context import freeze_daily_pending
    from nexus.monitoring.daily_v2_context import DailyEventGap, freeze_daily_events
    from nexus.monitoring.pending import PendingOverflow

    pending_v2, pending_v2_gap = await freeze_daily_events(
        session, cycle_id=cycle_id, instrument_id=candidate.instrument_id, as_of=decision_time
    )
    if omit_monitor_event_bundle and pending_v2 is not None:
        pending_v2_gap = DailyEventGap(
            observed_at=decision_time,
            pending_count=pending_v2.pending_count,
            reason="MONITOR_CONTENT_CAPACITY",
        )
        pending_v2 = None
    pending, pending_gap = None, None
    if pending_v2 is None and pending_v2_gap is None:
        try:
            pending = await freeze_daily_pending(
                session,
                cycle_id=cycle_id,
                instrument_id=candidate.instrument_id,
                as_of=decision_time,
            )
        except PendingOverflow as overflow:
            pending_gap = DailyMonitorGap(observed_at=decision_time, pending_count=overflow.count)
    disclosure = (
        await freeze_disclosure_baseline(
            session, instrument_id=candidate.instrument_id, as_of=decision_time
        )
        if disclosure_scope
        else None
    )
    from nexus.monitoring.durable_sec_daily import freeze_durable_sec_pending

    pending_sec, pending_sec_gap = await freeze_durable_sec_pending(
        session,
        cycle_id=cycle_id,
        instrument_id=candidate.instrument_id,
        as_of=decision_time,
        omit_bundle=omit_monitor_event_bundle,
    )
    context = AgentPaperResearchContext(
        pending_durable_sec=pending_sec,
        pending_durable_sec_gap=pending_sec_gap,
        disclosure_monitoring=disclosure,
        pending_monitoring=pending,
        pending_monitoring_gap=pending_gap,
        pending_monitoring_v2=pending_v2,
        pending_monitoring_v2_gap=pending_v2_gap,
        cycle_id=cycle_id,
        instrument_id=candidate.instrument_id,
        decision_time=decision_time,
        longbridge_observation=await latest_observation(
            session, instrument_id=candidate.instrument_id, as_of=decision_time
        ),
        decision_quote=AgentPaperDecisionQuote(
            bid=_decimal(quote.bid),
            ask=_decimal(quote.ask),
            observed_at=quote.observed_at,
            available_at=quote.available_at,
            received_at=quote.received_at,
        ),
        prior_daily=AgentPaperPriorDaily(
            session=prior.session.isoformat(),
            close=_decimal(prior.close),
        ),
        paper_portfolio=AgentPaperPortfolioContext(
            candidate_position_weight=_decimal(candidate_weight),
            cash_weight=_decimal(cash_weight),
            projection_hash=projection.projection_hash,
        ),
    )
    content = _content(context)
    digest = hashlib.sha256(content).hexdigest()
    object_id = f"{cycle_id}:{candidate.instrument_id}"
    await session.execute(
        insert(ResearchEvidenceRef)
        .values(
            source=SOURCE,
            provider_object_id=object_id,
            revision=digest,
            available_at=decision_time,
            content_hash=digest,
            byte_length=len(content),
            location=f"memory://sha256/{digest}",
        )
        .on_conflict_do_nothing(index_elements=["source", "provider_object_id", "revision"])
    )
    evidence = await session.scalar(
        select(ResearchEvidenceRef).where(
            ResearchEvidenceRef.source == SOURCE,
            ResearchEvidenceRef.provider_object_id == object_id,
            ResearchEvidenceRef.revision == digest,
        )
    )
    if evidence is None:
        raise ValueError("AGENT_PAPER_RESEARCH_CONTEXT_INVALID")
    payload = {
        **{
            key: value
            for key, value in base.payload.items()
            if key
            not in {
                "portfolio_context",
                "agent_paper_context",
                DISCLOSURE_REVIEW_TARGET,
                PRICE_REVIEW_BASIS,
            }
        },
        "evidence_ids": [str(item.evidence_ref_id) for item in base_evidence],
        "agent_paper_context": context.model_dump(mode="json"),
    }
    if price_review_scope:
        basis = await _verified_price_review_basis(session, context, candidate)
        if basis is not None:
            payload[PRICE_REVIEW_BASIS] = {**basis, "context_hash": digest}
    if (
        disclosure is not None
        and disclosure.ready
        and disclosure_review_target is not None
        and disclosure_review_target.next_market_open_at > decision_time
    ):
        # Bind the hint to this snapshot's revision without changing the legacy context bytes.
        payload[DISCLOSURE_REVIEW_TARGET] = disclosure_review_target.model_dump(
            mode="json", exclude_none=True
        )
    snapshot_revision = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    snapshot_id = await session.scalar(
        insert(DataSnapshot)
        .values(
            source=SNAPSHOT_SOURCE,
            provider_object_id=str(candidate.instrument_id),
            revision=snapshot_revision,
            observed_at=decision_time,
            available_at=decision_time,
            received_at=decision_time,
            schema_version=SNAPSHOT_SCHEMA,
            payload=payload,
        )
        .on_conflict_do_nothing(index_elements=["source", "provider_object_id", "revision"])
        .returning(DataSnapshot.id)
    )
    snapshot = (
        await session.get(DataSnapshot, snapshot_id)
        if snapshot_id is not None
        else await session.scalar(
            select(DataSnapshot).where(
                DataSnapshot.source == SNAPSHOT_SOURCE,
                DataSnapshot.provider_object_id == str(candidate.instrument_id),
                DataSnapshot.revision == snapshot_revision,
            )
        )
    )
    if snapshot is None:
        raise ValueError("AGENT_PAPER_RESEARCH_CONTEXT_INVALID")
    rows = [
        {
            "data_snapshot_id": snapshot.id,
            "instrument_id": candidate.instrument_id,
            "evidence_ref_id": item.evidence_ref_id,
            "authority_kind": "research",
            "selected_at": None,
            "source": item.source,
            "provider_object_id": item.provider_object_id,
            "revision": item.revision,
            "available_at": item.available_at,
            "location": item.location,
            "content_hash": item.content_hash,
        }
        for item in base_evidence
    ]
    await session.execute(
        insert(AgentDataSnapshotEvidenceRecord).values(rows).on_conflict_do_nothing()
    )
    await session.flush()
    return snapshot


@dataclass
class _VerifiedContextRead:
    session: AsyncSession
    transaction: SessionTransaction
    store: object
    contexts: dict[tuple[UUID, UUID, str], tuple[AgentPaperResearchContext, UUID]]
    reuse_native_semantics: bool = False
    batch_cycle_members: bool = False
    active: bool = True
    daily_sec_parses: DailySecParses | None = None
    native_semantics: dict[tuple[AgentResearchRunRecord, AgentModelConfigRecord], str] = field(
        default_factory=dict
    )


_verified_context_read: ContextVar[_VerifiedContextRead | None] = ContextVar(
    "verified_agent_paper_context_read", default=None
)


@asynccontextmanager
async def verified_paper_context_scope(
    session: AsyncSession,
    *,
    reuse_native_semantics: bool = False,
    reuse_active: bool = False,
    batch_cycle_members: bool = False,
    reuse_daily_sec_parses: bool | None = None,
) -> AsyncIterator[None]:
    """Keep proofs in one read-only snapshot. Reusing a scope inherits its batching mode."""
    from nexus.workbench.snapshot_mode import display_mode

    transaction = session.sync_session.get_transaction()
    if (
        transaction is None
        or session.in_nested_transaction()
        or display_mode(session) is None
        and (
            await session.scalar(text("SHOW transaction_isolation")) != "repeatable read"
            or await session.scalar(text("SHOW transaction_read_only")) != "on"
        )
    ):
        yield
        return
    current = _verified_context_read.get()
    # An explicitly nested historical proof can inherit the enclosing
    # workbench's syntax scope. A copied task or a different store cannot.
    if reuse_daily_sec_parses is None:
        reuse_daily_sec_parses = (
            reuse_active
            and current is not None
            and current.reuse_native_semantics is reuse_native_semantics
            and can_reuse_batch_registrations(session)
        )
    if (
        reuse_active
        and current is not None
        and current.active
        and current.session is session
        and current.transaction is transaction
        and transaction.is_active
        and session.is_active
        and current.store is session.info.get("sec_exhibit_store")
        and current.reuse_native_semantics is reuse_native_semantics
        and (current.daily_sec_parses is not None) is reuse_daily_sec_parses
        and not (session.new or session.dirty or session.deleted)
    ):
        yield
        return
    scope = _VerifiedContextRead(
        session,
        transaction,
        session.info.get("sec_exhibit_store"),
        {},
        reuse_native_semantics,
        batch_cycle_members,
    )
    if reuse_daily_sec_parses and (task := asyncio.current_task()) is not None:
        # A copied ContextVar alone must never grant another task this read's syntax.
        def usable() -> bool:
            try:
                return asyncio.current_task() is task and _active_context_read(session) is scope
            except RuntimeError:  # No loop in a thread with a copied context.
                return False

        scope.daily_sec_parses = DailySecParses(session, usable)
    token = _verified_context_read.set(scope)
    try:
        yield
    finally:
        scope.active = False
        _verified_context_read.reset(token)
        scope.contexts.clear()
        if scope.daily_sec_parses is not None:
            scope.daily_sec_parses.clear()
            scope.daily_sec_parses = None
        scope.reuse_native_semantics = False
        scope.native_semantics.clear()


def _semantic_input_value(value: object, *, json_only: bool = False) -> object:
    """Type-preserving projection; unsupported in-memory values never reuse proof."""
    if value is None:
        return ["null"]
    if type(value) in (str, bool, int):
        return [type(value).__name__, value]
    if type(value) is float and math.isfinite(value):
        return ["float", value.hex()]
    if type(value) is dict and all(type(key) is str for key in value):
        return [
            "dict",
            [
                [key, _semantic_input_value(item, json_only=True)]
                for key, item in sorted(value.items())
            ],
        ]
    if type(value) is list:
        return ["list", [_semantic_input_value(item, json_only=True) for item in value]]
    if not json_only:
        if isinstance(value, UUID):
            return ["uuid", type(value).__module__, type(value).__qualname__, value.hex]
        if type(value) is datetime:
            return ["datetime", value.isoformat()]
        if type(value) is Decimal and value.is_finite():
            return ["decimal", str(value)]
    raise TypeError("NATIVE_SEMANTICS_INPUT_NOT_REUSABLE")


def _active_context_read(session: AsyncSession) -> _VerifiedContextRead | None:
    scope = _verified_context_read.get()
    if (
        scope is None
        or not scope.active
        or scope.session is not session
        or scope.transaction is not session.sync_session.get_transaction()
        or not scope.transaction.is_active
        or not session.is_active
        or session.in_nested_transaction()
        or scope.store is not session.info.get("sec_exhibit_store")
        or session.new
        or session.dirty
        or session.deleted
    ):
        return None
    return scope


def can_batch_cycle_members(session: AsyncSession) -> bool:
    scope = _active_context_read(session)
    return scope is not None and scope.batch_cycle_members


def current_daily_sec_parses(session: AsyncSession) -> DailySecParses | None:
    """Identify the exact owner, including the task and evidence store."""
    scope = _active_context_read(session)
    parses = scope.daily_sec_parses if scope is not None else None
    return parses if parses is not None and parses.usable() else None


def can_reuse_batch_registrations(session: AsyncSession) -> bool:
    return current_daily_sec_parses(session) is not None


def _native_semantics_read_slot(
    session: AsyncSession, run: AgentResearchRunRecord, model: AgentModelConfigRecord
) -> tuple[_VerifiedContextRead, str] | None:
    """One original natural member, never a terminal, balance or send permission."""
    scope = _active_context_read(session)
    if scope is None or not scope.reuse_native_semantics:
        return None
    projections = []
    for row in (run, model):
        state = inspect(row)
        if (
            not isinstance(state, InstanceState)
            or not state.persistent
            or state.session is not session.sync_session
            or state.expired_attributes
            or state.unloaded
        ):
            return None
        # Preserve actual value types, including untracked nested JSON changes.
        try:
            projections.append(
                {
                    column.key: _semantic_input_value(state.dict[column.key])
                    for column in state.mapper.column_attrs
                }
            )
        except (ValueError, TypeError):
            return None
    if run.actor_id != "local-agent-paper-cycle":
        return None
    # Native ownership can expand the same historical monitoring dependencies.
    # Only a material proof eligible for snapshot reuse can support this cache.
    material_key = (run.data_snapshot_id, run.instrument_id, run.decision_time.isoformat())
    material = scope.contexts.get(material_key)
    if material is None or _has_dynamic_source_dependencies(material[0]):
        return None
    fingerprint = hashlib.sha256(
        json.dumps(projections, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()
    return scope, fingerprint


async def read_agent_paper_research_context(
    session: AsyncSession,
    *,
    snapshot_id: UUID,
    instrument_id: UUID,
    as_of: datetime,
) -> tuple[AgentPaperResearchContext, ResearchEvidenceRef] | None:
    scope = _active_context_read(session)
    key = (snapshot_id, instrument_id, as_of.isoformat())
    if scope is not None and (verified := scope.contexts.get(key)) is not None:
        context, evidence_id = verified
        if _has_dynamic_source_dependencies(context):
            scope.contexts.pop(key)
            return await _read_agent_paper_research_context(
                session, snapshot_id=snapshot_id, instrument_id=instrument_id, as_of=as_of
            )
        evidence = await session.get(ResearchEvidenceRef, evidence_id)
        if evidence is not None:
            if scope.active and scope.contexts.get(key) is verified:
                # Retain the same 32-entry bound, but do not permanently pin
                # the first historical members of a long account read.
                scope.contexts.pop(key)
                scope.contexts[key] = verified
            return context.model_copy(deep=True), evidence
    with universe_definition_parse_scope():
        result = await _read_agent_paper_research_context(
            session, snapshot_id=snapshot_id, instrument_id=instrument_id, as_of=as_of
        )
    if scope is not None and scope.active and result is not None:
        context, evidence = result
        if _has_dynamic_source_dependencies(context):
            return result
        if key not in scope.contexts and len(scope.contexts) >= 32:
            scope.contexts.pop(next(iter(scope.contexts)))
        scope.contexts[key] = (context.model_copy(deep=True), evidence.id)
    return result


def _has_dynamic_source_dependencies(context: AgentPaperResearchContext) -> bool:
    # These readers recheck ancestor pricing against clock_timestamp(), which
    # is not frozen by REPEATABLE READ. Cache syntax, never that live decision.
    return context.pending_monitoring is not None or context.pending_monitoring_v2 is not None


def _parse_frozen_snapshot_context(
    snapshot: DataSnapshot | None,
    *,
    instrument_id: UUID,
    as_of: datetime,
) -> AgentPaperResearchContext | None:
    if (
        snapshot is None
        or not isinstance(snapshot.payload, dict)
        or (snapshot.source, snapshot.schema_version)
        not in {
            (SNAPSHOT_SOURCE, SNAPSHOT_SCHEMA),
            _LEGACY_SNAPSHOT_AUTHORITY,
        }
        or (
            (snapshot.source, snapshot.schema_version) == _LEGACY_SNAPSHOT_AUTHORITY
            and "portfolio_context" in snapshot.payload
        )
        or snapshot.provider_object_id != str(instrument_id)
        or snapshot.available_at > as_of
        or snapshot.received_at > as_of
        or hashlib.sha256(json.dumps(snapshot.payload, sort_keys=True).encode()).hexdigest()
        != snapshot.revision
    ):
        return None
    try:
        context = AgentPaperResearchContext.model_validate(snapshot.payload["agent_paper_context"])
    except (KeyError, TypeError, ValidationError):
        return None
    if context.instrument_id != instrument_id or context.decision_time != as_of:
        return None
    return context


async def read_frozen_daily_monitoring_context(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    *,
    include_sec_reviews: bool = False,
    include_bound_sec_reviews: bool = False,
) -> AgentPaperResearchContext | None:
    """Read saved monitoring inputs without re-evaluating today's queue."""
    bindings = [
        item
        for item in run.evidence_manifest
        if isinstance(item, dict) and item.get("source") == SOURCE
    ]
    if len(bindings) != 1:
        return None
    snapshot = await session.get(DataSnapshot, run.data_snapshot_id)
    if snapshot is None or not isinstance(snapshot.payload, dict):
        return None
    raw = snapshot.payload.get("agent_paper_context")
    if not isinstance(raw, dict):
        return None
    pending_sec = raw.get("pending_durable_sec")
    pending_typed = raw.get("pending_monitoring_v2")
    if (
        not (
            isinstance(pending_typed, dict)
            and (include_bound_sec_reviews or pending_typed.get("partition"))
        )
        and raw.get("pending_monitoring_v2_gap") is None
        and raw.get("pending_durable_sec_gap") is None
        and not (
            isinstance(pending_sec, dict) and (include_sec_reviews or pending_sec.get("issues"))
        )
    ):
        return None
    context = _parse_frozen_snapshot_context(
        snapshot, instrument_id=run.instrument_id, as_of=run.decision_time
    )
    if context is None:
        return None
    digest = hashlib.sha256(_content(context)).hexdigest()
    binding = bindings[0]
    if (
        binding.get("provider_object_id") != f"{context.cycle_id}:{run.instrument_id}"
        or binding.get("available_at") != run.decision_time.isoformat().replace("+00:00", "Z")
        or binding.get("revision") != digest
        or binding.get("content_hash") != digest
        or binding.get("location") != f"memory://sha256/{digest}"
    ):
        return None
    return context


async def _read_agent_paper_research_context(
    session: AsyncSession,
    *,
    snapshot_id: UUID,
    instrument_id: UUID,
    as_of: datetime,
) -> tuple[AgentPaperResearchContext, ResearchEvidenceRef] | None:
    snapshot = await session.get(DataSnapshot, snapshot_id)
    context = _parse_frozen_snapshot_context(snapshot, instrument_id=instrument_id, as_of=as_of)
    if context is None:
        return None
    if context.longbridge_observation is not None:
        try:
            await verify_observation(
                session,
                observation=context.longbridge_observation,
                instrument_id=instrument_id,
                as_of=as_of,
            )
        except ValueError:
            return None
    if context.pending_durable_sec is not None:
        from nexus.monitoring.durable_sec_daily import validate_durable_sec_pending

        pending_sec = context.pending_durable_sec
        read = _active_context_read(session)
        if (
            pending_sec.cycle_id != context.cycle_id
            or pending_sec.instrument_id != instrument_id
            or pending_sec.decision_time != as_of
            or not await validate_durable_sec_pending(
                session, pending_sec, parses=read.daily_sec_parses if read else None
            )
        ):
            return None
    if context.disclosure_monitoring is not None:
        disclosure = context.disclosure_monitoring
        if (
            disclosure.instrument_id != instrument_id
            or disclosure.research_as_of != as_of
            or not await validate_disclosure_baseline(session, disclosure)
        ):
            return None
    if context.pending_monitoring_v2 is not None:
        from nexus.monitoring.daily_v2_context import validate_daily_events

        pending_v2 = context.pending_monitoring_v2
        if (
            pending_v2.cycle_id != context.cycle_id
            or pending_v2.instrument_id != instrument_id
            or pending_v2.decision_time != as_of
            or not await validate_daily_events(session, pending_v2)
        ):
            return None
    if context.pending_monitoring is not None:
        from nexus.monitoring.daily_context import validate_daily_pending

        pending = context.pending_monitoring
        if (
            pending.cycle_id != context.cycle_id
            or pending.instrument_id != instrument_id
            or pending.decision_time != as_of
            or not await validate_daily_pending(session, pending)
        ):
            return None
    content = _content(context)
    digest = hashlib.sha256(content).hexdigest()
    evidence = await session.scalar(
        select(ResearchEvidenceRef).where(
            ResearchEvidenceRef.source == SOURCE,
            ResearchEvidenceRef.provider_object_id == f"{context.cycle_id}:{instrument_id}",
            ResearchEvidenceRef.revision == digest,
            ResearchEvidenceRef.content_hash == digest,
            ResearchEvidenceRef.available_at == context.decision_time,
            ResearchEvidenceRef.location == f"memory://sha256/{digest}",
            ResearchEvidenceRef.byte_length == len(content),
        )
    )
    return (context, cast(ResearchEvidenceRef, evidence)) if evidence is not None else None


async def revalidate_frozen_agent_paper_context(
    session: AsyncSession,
    *,
    run: AgentResearchRunRecord,
    evidence_records: tuple[ResearchEvidenceRef, ...],
) -> FrozenAgentPaperContextStatus:
    """Require the exact context evidence frozen into this run, if present."""
    context = await read_agent_paper_research_context(
        session,
        snapshot_id=run.data_snapshot_id,
        instrument_id=run.instrument_id,
        as_of=run.decision_time,
    )
    return await _validate_frozen_paper_binding(
        session, run=run, context=context, evidence_records=evidence_records
    )


async def _validate_frozen_paper_binding(
    session: AsyncSession,
    *,
    run: AgentResearchRunRecord,
    context: tuple[AgentPaperResearchContext, ResearchEvidenceRef] | None,
    evidence_records: tuple[ResearchEvidenceRef, ...],
) -> FrozenAgentPaperContextStatus:
    """Bind this call's fully verified context to the exact run and cycle evidence."""
    context_records = tuple(record for record in evidence_records if record.source == SOURCE)
    if not context_records and context is None:
        return FrozenAgentPaperContextStatus.MISSING
    if context is None:
        return FrozenAgentPaperContextStatus.INVALID
    cycle = await session.get(AgentPaperCycleRecord, context[0].cycle_id)
    events = tuple(
        await session.scalars(
            select(AgentPaperCycleEventRecord).where(
                AgentPaperCycleEventRecord.cycle_id == context[0].cycle_id
            )
        )
    )
    run_bound = any(
        isinstance((run_ids := event.fact_ids.get("research_run_ids")), list)
        and str(run.id) in run_ids
        for event in events
        if isinstance(event.fact_ids, dict)
    )
    if (
        len(context_records) != 1
        or context_records[0].id != context[1].id
        or cycle is None
        or cycle.decision_time != run.decision_time
        or context[0].decision_time != run.decision_time
        or not run_bound
    ):
        return FrozenAgentPaperContextStatus.INVALID
    return FrozenAgentPaperContextStatus.VALID


def paper_contexts_match_projection(
    contexts: Sequence[AgentPaperResearchContext], projection: PaperPortfolioProjection
) -> bool:
    """Bind deterministic sizing to the exact portfolio shown to every paper run."""
    return bool(contexts) and all(
        context.paper_portfolio.projection_hash == projection.projection_hash
        for context in contexts
    )
