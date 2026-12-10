"""One durable outbound collection owner for an official SEC filing."""

from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.domain.ids import new_uuid7
from nexus.jobs.models import job_input_hash
from nexus.monitoring.filing_archive import SOURCE, read_filing_content
from nexus.monitoring.filing_originals import SOURCE as ORIGINALS_SOURCE
from nexus.monitoring.filing_originals import read_originals
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.runtime import IdempotencyRecord
from nexus.research.sec_disclosure_index import SecIndexEntry

ACTOR = "research-monitor"
CLAIM = "research-monitor-sec-filing-collection"
RESULT = "research-monitor-sec-filing-result"
SCHEMA = "sec_filing_collection_once_v1"


class FilingCollectionHeld(ValueError):
    """An original collection exists. This invocation did not begin transport."""


@dataclass(frozen=True)
class FilingCollectionClaim:
    id: UUID
    provider_key: str


@dataclass(frozen=True)
class AutomaticFilingOrigin:
    account_id: UUID
    event_id: UUID
    session: date
    bucket: datetime


async def _read_record(session: AsyncSession, route: str, key: str) -> IdempotencyRecord | None:
    record = await session.scalar(
        select(IdempotencyRecord).where(
            IdempotencyRecord.actor_id == ACTOR,
            IdempotencyRecord.route == route,
            IdempotencyRecord.idempotency_key == key,
        )
    )
    if record is not None and (
        record.schema_version != SCHEMA
        or record.formal_budget_binding_id is not None
        or record.request_hash != job_input_hash(record.response_payload)
    ):
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_CLAIM_INVALID")
    return record


def _record_values(route: str, key: str, payload: dict[str, object]) -> dict[str, object]:
    return {
        "id": new_uuid7(),
        "actor_id": ACTOR,
        "route": route,
        "idempotency_key": key,
        "request_hash": job_input_hash(payload),
        "schema_version": SCHEMA,
        "response_payload": payload,
    }


async def _read_archive(
    session: AsyncSession,
    snapshot: DataSnapshot,
    *,
    instrument_id: UUID,
    issuer_cik: str,
    entry: SecIndexEntry,
    now: datetime,
) -> dict[str, object]:
    fixed = {
        "provider_requests": 0,
        "model_requests": 0,
        "job_created": False,
        "execution_locked": True,
    }
    if snapshot.source == ORIGINALS_SOURCE:
        original = await read_originals(session, snapshot_id=snapshot.id, as_of=now)
        if (
            original.instrument_id != instrument_id
            or original.issuer_cik != issuer_cik
            or original.entry != entry
        ):
            raise FilingCollectionHeld("SEC_MONITOR_CONTENT_IDENTITY_CONFLICT")
        return {
            **fixed,
            "status": "archived_unqualified",
            "snapshot_id": str(snapshot.id),
            "canonical_hash": snapshot.revision,
            "declarations": original.declarations,
            "research_qualified": False,
            "nontext_content_status": "uninterpreted",
        }
    filing = await read_filing_content(session, snapshot_id=snapshot.id, as_of=now)
    if filing is None or (
        filing.archive.instrument_id != instrument_id
        or filing.archive.issuer_cik != issuer_cik
        or filing.archive.entry != entry
    ):
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_IDENTITY_CONFLICT")
    return {
        **fixed,
        "status": "existing",
        "snapshot_id": str(filing.snapshot_id),
        "evidence_ref_id": str(filing.evidence_ref_id),
        "canonical_hash": filing.canonical_hash,
        "impact_review": "not_performed",
    }


async def claim_filing_collection(
    session: AsyncSession,
    *,
    instrument_id: UUID,
    issuer_cik: str,
    entry: SecIndexEntry,
    index_snapshot_id: UUID,
    archive_dir: Path,
    now: datetime,
    automatic: AutomaticFilingOrigin | None = None,
) -> FilingCollectionClaim | dict[str, object]:
    key = f"{issuer_cik}:{entry.accession_number}"
    identity = {
        "instrument": str(instrument_id),
        "entry": job_input_hash(entry.model_dump(mode="json")),
    }
    previous = await _read_record(session, CLAIM, key)
    if previous is None:
        archived = tuple(
            await session.scalars(
                select(DataSnapshot)
                .where(
                    DataSnapshot.source.in_((SOURCE, ORIGINALS_SOURCE)),
                    DataSnapshot.provider_object_id == key,
                )
                .limit(2)
            )
        )
        if len(archived) > 1:
            raise FilingCollectionHeld("SEC_MONITOR_CONTENT_EXISTING_ARCHIVES")
        if archived:
            return await _read_archive(
                session,
                archived[0],
                instrument_id=instrument_id,
                issuer_cik=issuer_cik,
                entry=entry,
                now=now,
            )
        values = _record_values(
            CLAIM,
            key,
            {
                **identity,
                "index_snapshot_id": str(index_snapshot_id),
                "archive_dir": str(archive_dir.absolute()),
                **(
                    {
                        "automatic": {
                            "account_id": str(automatic.account_id),
                            "event_id": str(automatic.event_id),
                            "session": automatic.session.isoformat(),
                            "bucket": automatic.bucket.isoformat(),
                        }
                    }
                    if automatic is not None
                    else {}
                ),
            },
        )
        owner = await session.scalar(
            insert(IdempotencyRecord)
            .values(**values)
            .on_conflict_do_nothing(constraint="uq_idempotency_records_actor_route_key")
            .returning(IdempotencyRecord.id)
        )
        if owner is not None:
            return FilingCollectionClaim(owner, key)
        previous = await _read_record(session, CLAIM, key)
    if previous is None:
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_IDENTITY_CONFLICT")
    return await _read_original_claim(
        session,
        previous,
        key=key,
        identity=identity,
        instrument_id=instrument_id,
        issuer_cik=issuer_cik,
        entry=entry,
    )


async def _read_original_claim(
    session: AsyncSession,
    previous: IdempotencyRecord,
    *,
    key: str,
    identity: dict[str, str],
    instrument_id: UUID,
    issuer_cik: str,
    entry: SecIndexEntry,
) -> dict[str, object]:
    if any(previous.response_payload.get(name) != value for name, value in identity.items()):
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_IDENTITY_CONFLICT")
    result = await _read_record(session, RESULT, str(previous.id))
    if result is None:
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_REQUEST_UNCONFIRMED")
    if result.response_payload.get("provider_key") != key:
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_CLAIM_INVALID")
    if result.response_payload.get("status") == "unavailable":
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_REQUEST_FAILED")
    try:
        snapshot_id = UUID(str(result.response_payload.get("snapshot_id")))
    except ValueError:
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_CLAIM_INVALID") from None
    snapshot = await session.get(DataSnapshot, snapshot_id)
    if (
        snapshot is None
        or snapshot.revision != result.response_payload.get("canonical_hash")
        or snapshot.provider_object_id != key
        or snapshot.source not in {SOURCE, ORIGINALS_SOURCE}
    ):
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_CLAIM_INVALID")
    confirmed_at = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(confirmed_at, datetime) or snapshot.created_at > confirmed_at:
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_REQUEST_UNCONFIRMED")
    return await _read_archive(
        session,
        snapshot,
        instrument_id=instrument_id,
        issuer_cik=issuer_cik,
        entry=entry,
        now=confirmed_at,
    )


async def automatic_filing_blocks_binding(
    session: AsyncSession,
    *,
    account_id: UUID,
    event_id: UUID,
    instrument_id: UUID,
    issuer_cik: str,
    entry: SecIndexEntry,
) -> bool:
    """The rule lock orders new binding against the original automatic owner."""
    key = f"{issuer_cik}:{entry.accession_number}"
    try:
        claim = await _read_record(session, CLAIM, key)
        if claim is None or "automatic" not in claim.response_payload:
            return False
        origin = claim.response_payload["automatic"]
        if not isinstance(origin, dict) or (origin.get("account_id"), origin.get("event_id")) != (
            str(account_id),
            str(event_id),
        ):
            return True
        await _read_original_claim(
            session,
            claim,
            key=key,
            identity={
                "instrument": str(instrument_id),
                "entry": job_input_hash(entry.model_dump(mode="json")),
            },
            instrument_id=instrument_id,
            issuer_cik=issuer_cik,
            entry=entry,
        )
    except ValueError:
        # An unfinished, failed, or conflicting original stays on its exact key.
        return True
    return False


async def record_filing_collection(
    session: AsyncSession, claim: FilingCollectionClaim, *, snapshot_id: str, canonical_hash: str
) -> None:
    await _record_result(
        session, claim, {"snapshot_id": snapshot_id, "canonical_hash": canonical_hash}
    )


async def record_filing_collection_failure(
    session: AsyncSession, claim: FilingCollectionClaim, *, stage: str, requests: int
) -> None:
    await _record_result(
        session,
        claim,
        {"status": "unavailable", "stage": stage, "provider_requests": requests},
    )


async def _record_result(
    session: AsyncSession, claim: FilingCollectionClaim, facts: dict[str, object]
) -> None:
    original = await _read_record(session, CLAIM, claim.provider_key)
    if original is None or original.id != claim.id:
        raise FilingCollectionHeld("SEC_MONITOR_CONTENT_CLAIM_INVALID")
    session.add(
        IdempotencyRecord(
            **_record_values(
                RESULT,
                str(claim.id),
                {"provider_key": claim.provider_key, **facts},
            )
        )
    )
