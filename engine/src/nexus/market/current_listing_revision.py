"""Append-only current listing correction; legacy identity readers remain unchanged."""

import json
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import UUID

from pydantic import AwareDatetime
from sqlalchemy import Select, bindparam, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql.elements import BindParameter

from nexus.domain.time import require_utc
from nexus.market.current_identity import (
    SOURCE as IDENTITY_SOURCE,
)
from nexus.market.current_identity import (
    CurrentCommonStockIdentity,
    IdentityInputs,
    cik,
    load_identity_archives,
    member_for,
    validate_identity_originals,
)
from nexus.market.current_identity_storage import (
    CurrentIdentityImportResult,
    CurrentIdentityProof,
    IdentityStore,
    _archive,
    _binding,
    _read_artifact,
)
from nexus.market.scope import US_EQUITY_EXCHANGES
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.market import Instrument, InstrumentAlias
from nexus.research.artifact_read_scope import read_artifact

SOURCE = "current_listing_revision"
SCHEMA = "current_listing_revision_v1"


class CurrentListingRevision(CurrentIdentityProof):
    original_exchange: str
    instrument_fingerprint: str
    alias_fingerprint: str
    effective_at: AwareDatetime


def _fingerprint(row: Instrument | InstrumentAlias) -> str:
    values = {c.name: str(getattr(row, c.name)) for c in row.__table__.columns}
    return sha256(json.dumps(values, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _revision(inputs: IdentityInputs, instrument_fingerprint: str, alias_fingerprint: str) -> str:
    value = f"{SCHEMA}:{inputs.revision}:{instrument_fingerprint}:{alias_fingerprint}"
    return sha256(value.encode()).hexdigest()


def _base_identity_statement() -> Select[tuple[InstrumentAlias, Instrument, bool, bool, Any, Any]]:
    expected: BindParameter[UUID] = bindparam("expected_instrument_id")
    symbol: BindParameter[str] = bindparam("ticker")
    day: BindParameter[date] = bindparam("listing_day")
    other_ticker = aliased(InstrumentAlias)
    expected_instrument_exists = (
        select(Instrument.id).where(Instrument.id == expected).correlate(None).exists()
    )
    conflicting_current_ticker = (
        select(other_ticker.id)
        .where(
            other_ticker.id != InstrumentAlias.id,
            other_ticker.alias_type == "ticker",
            or_(
                other_ticker.symbol == symbol,
                other_ticker.instrument_id == InstrumentAlias.instrument_id,
            ),
            other_ticker.valid_from <= day,
            or_(other_ticker.valid_to.is_(None), other_ticker.valid_to >= day),
        )
        .correlate(InstrumentAlias)
        .exists()
    )
    identifier = aliased(InstrumentAlias)
    identifiers = (
        select(func.jsonb_agg(func.jsonb_build_array(identifier.alias_type, identifier.symbol)))
        .where(
            identifier.instrument_id == InstrumentAlias.instrument_id,
            identifier.alias_type.in_(("cik", "isin", "cusip")),
        )
        .correlate(InstrumentAlias)
        .scalar_subquery()
    )
    previous_proofs = (
        select(func.jsonb_agg(func.jsonb_build_array(DataSnapshot.source, DataSnapshot.payload)))
        .where(
            DataSnapshot.source.in_((IDENTITY_SOURCE, SOURCE)),
            DataSnapshot.provider_object_id == bindparam("identity_object_id"),
        )
        .correlate(None)
        .scalar_subquery()
    )
    return (
        select(
            InstrumentAlias,
            Instrument,
            expected_instrument_exists,
            conflicting_current_ticker,
            identifiers,
            previous_proofs,
        )
        .outerjoin(Instrument, Instrument.id == InstrumentAlias.instrument_id)
        .where(
            InstrumentAlias.alias_type == "ticker",
            or_(InstrumentAlias.symbol == symbol, InstrumentAlias.instrument_id == expected),
        )
    )


_BASE_IDENTITY_ROWS = _base_identity_statement()
_TIMED_IDENTITY_ROWS = _BASE_IDENTITY_ROWS.add_columns(func.clock_timestamp())


async def _base_identity(
    session: AsyncSession,
    identity: CurrentCommonStockIdentity,
    cutoff: datetime,
    *,
    live_clock: bool = False,
) -> tuple[Instrument, InstrumentAlias]:
    member = member_for(identity.symbol)
    day = cutoff.date()
    # The workbench may reuse these rows within one verified read-only snapshot
    # for this day and issuer. Recheck the exact cutoff and proof on every call.
    params = {
        "expected_instrument_id": member.instrument_id,
        "ticker": member.symbol,
        "listing_day": day,
        "identity_object_id": f"identity:{identity.symbol}",
    }
    bindings: list[Any]
    if live_clock:
        # READ COMMITTED: a conflicting ticker, identifier or previous proof
        # may have appeared since the last call. Always rerun the entire query.
        timed = (await session.execute(_TIMED_IDENTITY_ROWS, params)).all()
        if not timed:
            raise ValueError("CURRENT_LISTING_MASTER_CONFLICT")
        current_clock = require_utc(timed[0][-1])
        if current_clock < cutoff:
            raise ValueError("CURRENT_LISTING_READBACK_INVALID")
        if current_clock.date() != day:
            # The day parameter was chosen before midnight. Discard the
            # intermediate set and evaluate every date predicate on the new day.
            return await _base_identity(session, identity, current_clock)
        cutoff = current_clock
        bindings = [row[:-1] for row in timed]
    else:
        bindings = list(await session.execute(_BASE_IDENTITY_ROWS, params))
    current = [
        row
        for row in bindings
        if row[0].valid_from <= day and (row[0].valid_to is None or row[0].valid_to >= day)
    ]
    if len(current) != 1:
        raise ValueError("CURRENT_LISTING_MASTER_CONFLICT")
    alias, instrument, expected_exists, conflicting_ticker, registered_ids, earlier_proofs = (
        current[0]
    )
    if (
        conflicting_ticker
        or instrument is None
        or instrument.created_at > cutoff
        or alias.created_at > cutoff
        or any(
            prior.symbol != member.symbol or prior.instrument_id != alias.instrument_id
            for prior, *_ in bindings
        )
        or (expected_exists and member.instrument_id != alias.instrument_id)
        or instrument.exchange not in US_EQUITY_EXCHANGES
        or instrument.asset_type != "common_stock"
        or instrument.currency != "USD"
        or instrument.risk_bucket != member.risk_bucket
    ):
        raise ValueError("CURRENT_LISTING_MASTER_CONFLICT")
    listing = {"XNYS": {"XNYS", "NYSE"}, "XNAS": {"XNAS", "NASDAQ"}}
    if instrument.exchange in listing[identity.exchange]:
        raise ValueError("CURRENT_LISTING_REVISION_NOT_REQUIRED")
    for alias_type, symbol in registered_ids or ():
        value = getattr(identity, alias_type)
        if (alias_type == "cik" and cik(symbol) != value) or (
            alias_type != "cik" and value is not None and symbol != value
        ):
            raise ValueError("CURRENT_LISTING_SOURCE_CONFLICT")
    for source, payload in earlier_proofs or ():
        model = CurrentListingRevision if source == SOURCE else CurrentIdentityProof
        proof = model.model_validate(payload)
        if (
            proof.instrument_id != instrument.id
            or proof.identity.cik != identity.cik
            or any(
                getattr(proof.identity, key) is not None
                and getattr(identity, key) is not None
                and getattr(proof.identity, key) != getattr(identity, key)
                for key in ("isin", "cusip")
            )
        ):
            raise ValueError("CURRENT_LISTING_SOURCE_CONFLICT")
    return instrument, alias


async def import_listing_revision(
    session: AsyncSession,
    store: IdentityStore,
    *,
    symbol: str,
    fmp_archive: Path,
    sec_archive: Path,
) -> CurrentIdentityImportResult:
    async with session.begin_nested():
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:symbol, 0))"),
            {"symbol": f"current_identity:{symbol}"},
        )
        cutoff = await session.scalar(select(func.clock_timestamp()))
        assert isinstance(cutoff, datetime)
        inputs = load_identity_archives(
            symbol=symbol, fmp_archive=fmp_archive, sec_archive=sec_archive, now=cutoff
        )
        instrument, alias = await _base_identity(session, inputs.identity, cutoff)
        revision = _revision(inputs, _fingerprint(instrument), _fingerprint(alias))
        previous = await session.scalar(
            select(DataSnapshot).where(
                DataSnapshot.source == SOURCE,
                DataSnapshot.provider_object_id == f"identity:{symbol}",
                DataSnapshot.revision == revision,
            )
        )
        if previous is not None:
            await read_listing_revision(session, store, snapshot_id=previous.id)
            return CurrentIdentityImportResult("existing", instrument.id, previous.id)
        artifacts = await _archive(session, store, inputs)
        checked = await session.scalar(select(func.clock_timestamp()))
        assert isinstance(checked, datetime)
        proof = CurrentListingRevision(
            identity=inputs.identity,
            instrument_id=instrument.id,
            alias_id=alias.id,
            alias_valid_from=alias.valid_from,
            checked_at=checked,
            effective_at=checked,
            definition_instrument_id=member_for(symbol).instrument_id,
            sec_url=inputs.sec_url,
            artifacts=artifacts,
            original_exchange=instrument.exchange,
            instrument_fingerprint=_fingerprint(instrument),
            alias_fingerprint=_fingerprint(alias),
        )
        snapshot = DataSnapshot(
            source=SOURCE,
            schema_version=SCHEMA,
            provider_object_id=f"identity:{symbol}",
            revision=revision,
            observed_at=checked,
            received_at=checked,
            available_at=checked,
            payload=proof.model_dump(mode="json"),
        )
        session.add(snapshot)
        await session.flush()
        await read_listing_revision(session, store, snapshot_id=snapshot.id)
        return CurrentIdentityImportResult("created", instrument.id, snapshot.id)


async def read_listing_revision(
    session: AsyncSession,
    store: IdentityStore,
    *,
    snapshot_id: UUID,
    as_of: datetime | None = None,
) -> CurrentListingRevision:
    from nexus.workbench.history_delta import historical_display

    try:
        # The historical cutoff is explicit. The only other use of the clock
        # is the current UTC day and created_at lower bounds in _base_identity.
        # The workbench brackets all such reads with two database clocks and
        # discards the entire affected display on a date change or regression.
        history = historical_display(session, as_of) if as_of is not None else None
        from nexus.paper.recovery_history_inputs import identity_snapshot, listing_floor

        now: datetime | None
        floor = None
        if history is not None and history.delta is not None:
            now = history.delta.versions.clock
        else:
            if as_of is not None:
                floor = await listing_floor(session, require_utc(as_of))
            now = floor or await session.scalar(select(func.clock_timestamp()))
        assert isinstance(now, datetime)
        cutoff = require_utc(as_of or now)
        snapshot = await identity_snapshot(session, snapshot_id)
        if (
            snapshot is None
            or snapshot.source != SOURCE
            or snapshot.schema_version != SCHEMA
            or cutoff > now
            or snapshot.available_at > cutoff
            or snapshot.created_at > cutoff
            or snapshot.received_at > cutoff
            or snapshot.observed_at > cutoff
        ):
            raise ValueError
        proof = CurrentListingRevision.model_validate(snapshot.payload)
        if (
            proof.effective_at != proof.checked_at
            or (snapshot.observed_at, snapshot.received_at, snapshot.available_at)
            != (proof.checked_at,) * 3
        ):
            raise ValueError
        from nexus.research.artifact_read_scope import prefetch_registrations

        await prefetch_registrations(session, (item.sha256 for item in proof.artifacts))
        contents = []
        for binding in proof.artifacts:
            artifact = await read_artifact(session, binding.sha256)
            if artifact is None or _binding(artifact) != binding:
                raise ValueError
            contents.append(await _read_artifact(store, binding))
        inputs = validate_identity_originals(
            symbol=proof.identity.symbol,
            contents=(contents[0], contents[1], contents[2], contents[3]),
            now=proof.checked_at,
        )
        instrument, alias = await _base_identity(
            session, inputs.identity, now, live_clock=floor is not None
        )
        if (
            inputs.identity != proof.identity
            or inputs.sec_url != proof.sec_url
            or snapshot.provider_object_id != f"identity:{proof.identity.symbol}"
        ):
            raise ValueError
        # Compare both bindings against the same two rows, only within this read.
        instrument_fingerprint = _fingerprint(instrument)
        alias_fingerprint = _fingerprint(alias)
        if (
            snapshot.revision != _revision(inputs, instrument_fingerprint, alias_fingerprint)
            or proof.instrument_id != instrument.id
            or proof.alias_id != alias.id
            or proof.alias_valid_from != alias.valid_from
            or proof.definition_instrument_id != member_for(proof.identity.symbol).instrument_id
            or proof.original_exchange != instrument.exchange
            or proof.instrument_fingerprint != instrument_fingerprint
            or proof.alias_fingerprint != alias_fingerprint
        ):
            raise ValueError
        return proof
    except (ValueError, TypeError, KeyError) as error:
        raise ValueError("CURRENT_LISTING_READBACK_INVALID") from error
