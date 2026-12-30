"""Immutable, point-in-time regular-session evidence. Never a decision quote."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Literal
from uuid import UUID
from zoneinfo import ZoneInfo

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.domain.time import require_utc
from nexus.persistence.models.data import DataSnapshot

if TYPE_CHECKING:
    from nexus.api.schemas.workbench import LongbridgeCard

CLAIM = "longbridge.research.attempt"
SOURCE = "longbridge.regular.minute.research"
PUBLICATION = "longbridge.research.publication"
VERSION = "lb-regular-minute-v1"
INTERVAL = timedelta(minutes=5)
GRACE = timedelta(seconds=90)
EASTERN = ZoneInfo("America/New_York")


class LongbridgeObservation(BaseModel):
    """One bounded LLM input, with a reference to the original bars, never a book."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    snapshot_id: UUID
    instrument_id: UUID
    symbol: str = Field(pattern=r"^[A-Z][A-Z0-9.-]{0,19}$")
    cutoff: AwareDatetime
    received_at: AwareDatetime
    close: Decimal = Field(gt=0, allow_inf_nan=False)
    summary: str = Field(min_length=1, max_length=600)
    change: str | None = Field(max_length=400)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    basis: Literal["longbridge.regular.minute.close.unadjusted"] = (
        "longbridge.regular.minute.close.unadjusted"
    )
    currency: Literal["USD"] = "USD"
    pricing_eligible: Literal[False] = False
    volume_signal_eligible: Literal[False] = False


def digest(payload: dict[str, object]) -> str:
    encoded = json.dumps(payload, sort_keys=True, allow_nan=False, separators=(",", ":"))
    return hashlib.sha256(encoded.encode()).hexdigest()


def object_key(instrument_id: UUID, batch: UUID) -> str:
    return f"{VERSION}/{batch}/{instrument_id}"


def project(
    row: DataSnapshot, *, instrument_id: UUID, as_of: datetime
) -> LongbridgeObservation | None:
    """Never silently pick a prior success across a missing, late or failed observation."""
    require_utc(as_of)
    payload = row.payload
    cutoff = row.observed_at
    if (
        row.source != SOURCE
        or row.schema_version != VERSION
        or row.provider_object_id != object_key(instrument_id, UUID(str(payload["batch_id"])))
        or row.revision != cutoff.isoformat()
        or not cutoff <= row.received_at <= row.available_at <= as_of
        or payload.get("status") != "observed"
        or payload.get("instrument_id") != str(instrument_id)
        or payload.get("cutoff") != cutoff.isoformat()
        or payload.get("received_at") != row.received_at.isoformat()
        or payload.get("pricing_eligible") is not False
        or payload.get("volume_signal_eligible") is not False
    ):
        return None
    # A completed session may inform the next pre-open read only as dated history.
    if type(payload.get("session_close")) is not bool:
        return None
    if (
        payload.get("period") != 1
        or payload.get("adjust_type") != 0
        or payload.get("trade_session") != 0
    ):
        return None
    valid_until = datetime.fromisoformat(str(payload["valid_until"]))
    if as_of >= valid_until or valid_until > cutoff + timedelta(days=7):
        return None
    if not payload.get("session_close") and (
        row.received_at > cutoff + GRACE or valid_until > cutoff + INTERVAL + GRACE
    ):
        return None
    data = payload.get("raw")
    if not isinstance(data, dict) or data.get("symbol") != f"{payload.get('symbol')}.US":
        return None
    from nexus.ops.longbridge_snapshot import _minute, _price

    rows = data.get("candlesticks")
    if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
        return None
    end_minute = cutoff - timedelta(minutes=1)
    last = [r for r in rows if str(r.get("timestamp")) == str(int(end_minute.timestamp()))]
    if (
        len(last) != 1
        or _minute(last[0]) != end_minute
        or _price(last[0]["close"]) != Decimal(str(payload["close"]))
    ):
        return None
    return LongbridgeObservation.model_validate(
        {
            "snapshot_id": row.id,
            "instrument_id": instrument_id,
            "symbol": payload["symbol"],
            "cutoff": cutoff,
            "received_at": row.received_at,
            "close": payload["close"],
            "summary": payload["summary"],
            "change": payload["change"],
            "sha256": digest(payload),
        }
    )


async def latest_row(
    session: AsyncSession, *, instrument_id: UUID, as_of: datetime, batch: UUID
) -> DataSnapshot | None:
    row: DataSnapshot | None = await session.scalar(
        select(DataSnapshot)
        .where(
            DataSnapshot.source == SOURCE,
            DataSnapshot.provider_object_id == object_key(instrument_id, batch),
            DataSnapshot.observed_at <= as_of,
            DataSnapshot.available_at <= as_of,
            DataSnapshot.created_at <= as_of,
        )
        .order_by(DataSnapshot.observed_at.desc())
        .limit(1)
    )
    return row


async def _latest_attempt(session: AsyncSession, batch: UUID, now: datetime) -> DataSnapshot | None:
    attempt: DataSnapshot | None = await session.scalar(
        select(DataSnapshot)
        .where(
            DataSnapshot.source == CLAIM,
            DataSnapshot.provider_object_id == str(batch),
            DataSnapshot.available_at <= now,
            DataSnapshot.created_at <= now,
        )
        .order_by(DataSnapshot.observed_at.desc())
        .limit(1)
    )
    return attempt


async def _published(session: AsyncSession, row: DataSnapshot, as_of: datetime) -> bool:
    # created_at on a raw snapshot is a transaction-start timestamp. Only a
    # separate transaction can witness its actual commit before the freeze.
    witness = await session.scalar(
        select(DataSnapshot.id).where(
            DataSnapshot.source == PUBLICATION,
            DataSnapshot.provider_object_id == str(row.payload["attempt"]),
            DataSnapshot.revision == row.revision,
            DataSnapshot.available_at <= as_of,
            DataSnapshot.created_at <= as_of,
        )
    )
    return witness is not None


async def latest_observation(
    session: AsyncSession, *, instrument_id: UUID, as_of: datetime
) -> LongbridgeObservation | None:
    batch = getattr(session.info.get("engine_settings"), "agent_paper_candidate_batch_id", None)
    if not isinstance(batch, UUID):
        return None
    row = await latest_row(session, instrument_id=instrument_id, as_of=as_of, batch=batch)
    if row is None:
        return None
    try:
        attempt = await _latest_attempt(session, batch, as_of)
        if (
            attempt is None
            or row.payload.get("attempt") != str(attempt.id)
            or not await _published(session, row, as_of)
        ):
            return None
        return project(row, instrument_id=instrument_id, as_of=as_of)
    except (ValueError, TypeError, KeyError, ArithmeticError):
        return None


async def verify_observation(
    session: AsyncSession,
    *,
    observation: LongbridgeObservation,
    instrument_id: UUID,
    as_of: datetime,
) -> None:
    row = await session.get(DataSnapshot, observation.snapshot_id)
    valid = False
    if row is not None and row.created_at <= as_of:
        try:
            valid = project(
                row, instrument_id=instrument_id, as_of=as_of
            ) == observation and await _published(session, row, as_of)
        except (ValueError, TypeError, KeyError, ArithmeticError):
            pass
    if not valid:
        raise ValueError("LONGBRIDGE_RESEARCH_EVIDENCE_INVALID")


async def workbench_observations(
    session: AsyncSession, account_id: UUID, now: datetime
) -> tuple[LongbridgeCard, ...] | None:
    """Show this batch only. An old success must not mask an interrupted attempt."""
    from nexus.api.schemas.workbench import LongbridgeCard
    from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch
    from nexus.settings import EngineSettings

    settings = session.info.get("engine_settings")
    if (
        not isinstance(settings, EngineSettings)
        or settings.agent_paper_account_id != account_id
        or not settings.agent_paper_candidate_batch_id
    ):
        return None
    batch = settings.agent_paper_candidate_batch_id
    attempt = await _latest_attempt(session, batch, now)
    if attempt is None:
        return None
    try:
        _, members = await validate_agent_paper_candidate_batch(
            session, batch_id=batch, account_id=account_id, as_of=now, independent_research=True
        )
    except ValueError:
        return None
    rows = await session.scalars(
        select(DataSnapshot).where(
            DataSnapshot.source == SOURCE,
            DataSnapshot.provider_object_id.in_(
                [object_key(i.instrument_id, batch) for i in members]
            ),
            DataSnapshot.revision == attempt.revision,
            DataSnapshot.available_at <= now,
            DataSnapshot.created_at <= now,
        )
    )
    index = {r.provider_object_id: r for r in rows}
    cards = []
    for item in members:
        key = item.instrument_id
        row = index.get(object_key(key, batch))
        value = None
        expired = False
        revisions = None
        if (
            row
            and row.payload.get("attempt") == str(attempt.id)
            and row.payload.get("symbol") == item.symbol
            and row.payload.get("batch_id") == str(batch)
        ):
            try:
                value = project(row, instrument_id=key, as_of=now)
                expired = row.payload.get("status") == "observed" and now >= datetime.fromisoformat(
                    str(row.payload["valid_until"])
                )
                count = row.payload.get("volume_revisions")
                if value and type(count) is int and 0 <= count <= 390:
                    revisions = count
            except (ValueError, KeyError, TypeError, ArithmeticError):
                value = None
        cards.append(
            LongbridgeCard(
                symbol=item.symbol,
                cutoff=attempt.observed_at,
                status=(
                    "previous_close" if row and row.payload.get("session_close") else "observed"
                )
                if value
                else ("expired" if expired else "unknown"),
                received_at=value.received_at if value else None,
                summary=value.summary if value else None,
                change=value.change if value else None,
                volume_revisions=revisions,
            )
        )
    return tuple(cards)
