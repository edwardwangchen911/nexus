"""Exact workbench predicates for pinned identity and price-trend inputs.

Hints drive only bound VALUES columns. PostgreSQL applies the persisted join,
timestamp and identity predicates separately for each input. Qualification and
original-file checks remain in the regular readers.
"""

import json
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import Date, Integer, String, Uuid, column, select, values
from sqlalchemy.orm import ORMExecuteState

from nexus.domain.time import require_utc
from nexus.persistence.base import UTCDateTime
from nexus.persistence.models.data import DataSnapshot as Snapshot
from nexus.persistence.models.market import InstrumentAlias as Alias
from nexus.persistence.models.research import ResearchEvidenceRef as Ref
from nexus.research.current_identity_storage import SCHEMA as IDENTITY_SCHEMA
from nexus.research.current_identity_storage import SOURCE as IDENTITY
from nexus.research.current_price_trends_storage import SCHEMA as TRENDS_SCHEMA
from nexus.research.current_price_trends_storage import SOURCE as TRENDS

_ALIASES = "trend_aliases"
_Key = tuple[Any, str]


@dataclass
class Hints:
    pairs: dict[str, set[tuple[UUID, str, datetime, str]]] = field(default_factory=dict)
    aliases: set[tuple[UUID, str, date, datetime]] = field(default_factory=set)

    def pair(self, source: object, key: UUID, instrument: UUID, at: datetime) -> None:
        if not isinstance(source, str) or source not in (IDENTITY, TRENDS):
            return
        if not isinstance(instrument, UUID) or type(at) is not datetime or at.tzinfo is None:
            return
        try:
            cutoff = require_utc(at)
            day = cutoff.astimezone(ZoneInfo("America/New_York")).date().isoformat()
        except (ValueError, OverflowError):
            return
        group = self.pairs.setdefault(source, set())
        if len(group) <= 200:
            group.add((key, str(instrument), cutoff, day))

    def alias(self, payload: Any) -> None:
        # Only the exact, bounded manifest is a useful hint. _identity still
        # resolves the authoritative timestamp from the validated original.
        if not isinstance(payload, dict) or len(self.aliases) > 200:
            return
        try:
            symbol = payload["symbol"]
            raw = payload["originals"][-1]["raw_text"]
            if (
                not isinstance(raw, str)
                or len(raw) > 64 * 1024
                or not isinstance(symbol, str)
                or not symbol.isascii()
                or not symbol.isprintable()
                or not 1 <= len(symbol) <= 32
            ):
                return
            at = require_utc(datetime.fromisoformat(json.loads(raw)["identity_resolved_at"]))
            instrument = UUID(str(payload["instrument_id"]))
            day = date.fromisoformat(payload["identity_asof"])
        except (KeyError, TypeError, IndexError, ValueError, OverflowError, RecursionError):
            return
        self.aliases.add((instrument, symbol, day, at))


def _pair(source: str, instrument: Any, cutoff: Any, day: Any) -> Any:
    query = select(Snapshot, Ref).join(
        Ref,
        (Ref.source == Snapshot.source)
        & (Ref.provider_object_id == Snapshot.provider_object_id)
        & (Ref.revision == Snapshot.revision),
    )
    if source == IDENTITY:
        return query.where(
            Snapshot.source == IDENTITY,
            Snapshot.schema_version == IDENTITY_SCHEMA,
            Snapshot.provider_object_id == instrument,
            Snapshot.payload["decision_session"].astext == day,
            Snapshot.created_at <= cutoff,
            Ref.created_at <= cutoff,
        )
    return query.where(
        Snapshot.source == TRENDS,
        Snapshot.schema_version == TRENDS_SCHEMA,
        Snapshot.payload["instrument_id"].astext == instrument,
        Snapshot.created_at <= cutoff,
        Snapshot.received_at <= cutoff,
        Snapshot.available_at <= cutoff,
        Ref.created_at <= cutoff,
        Ref.available_at <= cutoff,
    )


def _aliases(instrument: Any, symbol: Any, day: Any, cutoff: Any) -> Any:
    return select(Alias).where(
        Alias.alias_type == "ticker",
        Alias.valid_from <= day,
        Alias.valid_to.is_(None) | (Alias.valid_to >= day),
        Alias.created_at <= cutoff,
        (Alias.instrument_id == instrument) | (Alias.symbol == symbol),
    )


def _shape(source: str, item: tuple[Any, ...]) -> _Key | None:
    if source == _ALIASES:
        query = _aliases(*item)
    else:
        key, instrument, cutoff, day = item
        query = _pair(source, instrument, cutoff, day)
        if source == TRENDS:
            query = query.order_by(Snapshot.available_at.desc(), Snapshot.id).limit(1)
        query = query.where(Ref.id.in_((key,)))
    compiled = query._generate_cache_key()
    return (
        (compiled.key, repr(([b.value for b in compiled.bindparams], None))) if compiled else None
    )


def grouped_evidence_rows(
    state: ORMExecuteState, hints: Hints, key: _Key, compiled: Any, aliases: bool
) -> dict[_Key, Any] | None:
    source = (
        _ALIASES
        if aliases
        else next(
            (
                b.value
                for b in compiled.bindparams
                if type(b.value) is str and b.value in (IDENTITY, TRENDS)
            ),
            None,
        )
    )
    if source is None:
        return None
    items = list(hints.aliases if aliases else hints.pairs.get(source, set()))
    if not 2 <= len(items) <= 200:
        return None
    shapes = [_shape(source, item) for item in items]
    if key not in shapes:
        return None
    if aliases:
        hints.aliases.clear()
        keys = values(
            column("n", Integer()),
            column("instrument", Uuid()),
            column("symbol", String()),
            column("day", Date()),
            column("cutoff", UTCDateTime()),
            name="lookups",
        )
        keys = keys.data([(n, *item) for n, item in enumerate(items)])
        k = keys.c
        query = _aliases(k.instrument, k.symbol, k.day, k.cutoff)
    else:
        hints.pairs.pop(source, None)
        keys = values(
            column("n", Integer()),
            column("ref", Uuid()),
            column("instrument", String()),
            column("cutoff", UTCDateTime()),
            column("day", String()),
            name="lookups",
        )
        keys = keys.data([(n, *item) for n, item in enumerate(items)])
        k = keys.c
        # Ref.id is a PK. The corresponding snapshot triple is unique, so
        # the trend lookup's ORDER BY/LIMIT cannot discard another row.
        query = _pair(source, k.instrument, k.cutoff, k.day).where(Ref.id == k.ref)
    raw = state.invoke_statement(statement=query.add_columns(k.n).limit(len(items) + 1)).freeze()
    if len(raw.data) > len(items):
        return None
    rows = raw().columns(0) if aliases else raw().columns(0, 1)
    entities = rows.freeze()
    result = {}
    for row, projected in zip(raw.data, entities(), strict=True):
        shape = shapes[row[-1]]
        if shape is None or shape in result:
            # Ambiguity is significant, including two identical ticker aliases.
            return None
        result[shape] = entities.with_new_rows([projected])
    return result
