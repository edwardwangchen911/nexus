"""Archive and revalidate durable SEC metadata without discarding independent rows."""

import json
from collections.abc import Callable
from datetime import datetime
from hashlib import sha256
from typing import Literal
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.service import append_audit_event
from nexus.domain.time import require_utc
from nexus.persistence.models.data import DataArtifact, DataSnapshot
from nexus.research.artifact_read_scope import ArtifactRegistration, read_archive_registrations
from nexus.research.durable_sec_index import (
    DurableIndexEvidence,
    build_durable_index,
    coverage_details,
)
from nexus.research.identity_sources import (
    directory_binding,
    directory_binding_from_raw,
    parse_identity_source,
    require_submissions_binding,
    require_submissions_from_raw,
)
from nexus.research.sec_exhibit_storage import ExhibitStore, _read_identity
from nexus.research.sec_index_storage import (
    IndexArchiveBinding,
    _archive,
    _original,
    _prefetch_index_originals,
    _receipt,
)

SOURCE = "sec_durable_disclosure_index"
SCHEMA: Literal["sec_durable_index_v1"] = "sec_durable_index_v1"
DIRECTORY_URL = "https://www.sec.gov/files/company_tickers_exchange.json"

_MAX_CAPTURE_BYTES = 512 * 1024
_MAX_CAPTURE_COUNT = 24

SecIndexPhase = Literal[
    "client_open",
    "source_identity",
    "archive_sources",
    "import_identity",
    "read_archive",
    "validate_index",
    "issuer_lock",
    "capture_lock",
    "archive_objects",
    "save_snapshot",
    "import_commit",
    "import_cleanup",
    "collector_cleanup",
    "client_close",
]


def ignore_sec_index_phase(_phase: SecIndexPhase) -> None:
    pass


class DurableIndexCapture(DurableIndexEvidence):
    schema_version: Literal["sec_durable_index_v1"] = SCHEMA
    originals: tuple[
        IndexArchiveBinding, IndexArchiveBinding, IndexArchiveBinding, IndexArchiveBinding
    ]

    def canonical(self) -> bytes:
        return json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        ).encode()


async def persist_durable_index_archive(
    session: AsyncSession,
    store: ExhibitStore,
    *,
    identity_snapshot_id: UUID,
    directory: tuple[bytes, bytes],
    submissions: tuple[bytes, bytes],
    now: datetime,
    on_phase: Callable[[SecIndexPhase], None] = ignore_sec_index_phase,
) -> tuple[DataSnapshot, bool]:
    on_phase("validate_index")
    now = require_utc(now)
    identity = await _read_identity(session, store, snapshot_id=identity_snapshot_id, as_of=now)
    received = _receipt(*directory, source_url=DIRECTORY_URL, now=now)
    mapping = parse_identity_source(directory[0])
    cik, exchange = directory_binding(mapping, identity.identity.symbol)
    if cik != identity.identity.cik or exchange != identity.identity.exchange:
        raise ValueError("SEC_INDEX_IDENTITY_INVALID")
    require_submissions_binding(
        parse_identity_source(submissions[0]), identity.identity.symbol, cik, exchange
    )
    document = build_durable_index(
        *submissions,
        instrument_id=identity.instrument_id,
        identity_snapshot_id=identity_snapshot_id,
        issuer_cik=cik,
        now=now,
    )
    if document.index.received_at > now:
        raise ValueError("SEC_INDEX_ARCHIVE_INVALID")
    capture_key = f"{identity.instrument_id}:{sha256(submissions[1]).hexdigest()}"
    on_phase("issuer_lock")
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),
        {"key": f"sec-index-current:{identity.instrument_id}"},
    )
    on_phase("capture_lock")
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),
        {"key": f"sec-durable-index:{capture_key}"},
    )
    on_phase("archive_objects")
    originals = []
    for pair, captured in ((directory, received), (submissions, document.index.received_at)):
        for position, raw in enumerate(pair):
            originals.append(
                await _archive(
                    session, store, raw, now=now, received=captured, receipt=position == 1
                )
            )
    on_phase("save_snapshot")
    published_at = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
    if not isinstance(published_at, datetime) or published_at < now:
        raise ValueError("SEC_INDEX_CLOCK_UNAVAILABLE")
    now = published_at
    capture = DurableIndexCapture(
        **document.model_dump(), originals=(originals[0], originals[1], originals[2], originals[3])
    )
    digest = sha256(capture.canonical()).hexdigest()
    existing = await session.scalar(
        select(DataSnapshot).where(
            DataSnapshot.source == SOURCE,
            DataSnapshot.provider_object_id == capture_key,
            DataSnapshot.revision == digest,
        )
    )
    if existing is not None:
        await read_durable_index_capture(session, store, snapshot_id=existing.id, as_of=now)
        return existing, False
    row = DataSnapshot(
        source=SOURCE,
        provider_object_id=capture_key,
        revision=digest,
        schema_version=SCHEMA,
        observed_at=document.index.received_at,
        available_at=now,
        received_at=now,
        payload=capture.model_dump(mode="json"),
    )
    session.add(row)
    await session.flush()
    await append_audit_event(
        session,
        actor_id="sec-durable-index",
        action="research.monitor.sec_durable_index_received",
        schema_version=SCHEMA,
        occurred_at=now,
        payload={
            "snapshot_id": str(row.id),
            "instrument_id": str(identity.instrument_id),
            "raw_hash": document.raw_content_hash,
        },
    )
    return row, True


def _capture_syntax(session: AsyncSession, row: DataSnapshot) -> DurableIndexCapture:
    """Reuse only a frozen parse of the exact canonical JSON in this reader."""
    from nexus.agents.paper_context import current_daily_sec_parses
    from nexus.paper.recovery_history_inputs import recovery_syntax

    scope = current_daily_sec_parses(session) or recovery_syntax(session)
    body = None
    if scope is not None and type(row.payload) is dict:
        try:
            body = json.dumps(
                row.payload, sort_keys=True, separators=(",", ":"), allow_nan=False
            ).encode()
        except (RecursionError, TypeError, ValueError):
            # The original validation decides how to handle non-JSON input.
            pass
        if body is not None and (parsed := scope.captures.get(body)) is not None:
            # The index has an after-validator comparing received_at with
            # the wall clock. Re-run it even when the original bytes match.
            type(parsed.index).model_validate(parsed.index)
            if sha256(body).hexdigest() != row.revision:
                raise ValueError("SEC_INDEX_CAPTURE_INVALID")
            return parsed
    capture = None
    # A new receipt can attest the very same submissions body. The digest
    # is only a lookup hint. The complete canonical candidate (including the
    # metadata) must reproduce these exact bytes, or validate the row afresh.
    if (
        scope is not None
        and body is not None
        and len(body) <= _MAX_CAPTURE_BYTES
        and len(scope.captures) < _MAX_CAPTURE_COUNT
    ):
        for other in scope.captures.values():
            if other.raw_content_hash != row.payload.get("raw_content_hash"):
                continue
            candidate = DurableIndexCapture.model_validate(
                {**row.payload, "metadata_entries": other.metadata_entries}
            )
            if body == candidate.canonical() and scope.usable():
                capture = candidate
            break
    if capture is None or body is None:
        capture = DurableIndexCapture.model_validate(row.payload)
        canonical = capture.canonical()
    else:
        canonical = body
    if sha256(canonical).hexdigest() != row.revision:
        raise ValueError("SEC_INDEX_CAPTURE_INVALID")
    # Frozen models, tuples and scalar values throughout. Never retain any
    # registrations, evidence receipts, original comparisons or eligibility.
    if (
        scope is not None
        and body == canonical
        and len(canonical) <= _MAX_CAPTURE_BYTES
        and len(scope.captures) < _MAX_CAPTURE_COUNT
        and scope.usable()
    ):
        scope.captures[canonical] = capture
    return capture


async def read_durable_index_capture(
    session: AsyncSession,
    store: ExhibitStore,
    *,
    snapshot_id: UUID,
    as_of: datetime,
    require_originals_observed_by_as_of: bool = False,
    coverage_details_out: dict[str, object] | None = None,
) -> tuple[DataSnapshot, DurableIndexCapture]:
    as_of = require_utc(as_of)
    row = await session.get(DataSnapshot, snapshot_id)
    if (
        row is None
        or row.source != SOURCE
        or row.schema_version != SCHEMA
        or max(row.created_at, row.observed_at, row.available_at, row.received_at) > as_of
    ):
        raise ValueError("SEC_INDEX_CAPTURE_UNAVAILABLE")
    capture = _capture_syntax(session, row)
    originals = []
    baseline_observed_too_late = False
    artifact_values = await read_archive_registrations(
        session, ((binding.artifact_id, binding.sha256) for binding in capture.originals)
    )
    await _prefetch_index_originals(
        session, store, capture.originals, artifact_values, row.available_at
    )
    for binding in capture.originals:
        artifact: DataArtifact | ArtifactRegistration | None
        # A store read awaits caller code; re-check state on every iteration.
        if (
            session.new
            or session.dirty
            or session.deleted
            or session.identity_key(DataArtifact, binding.artifact_id) in session.identity_map
            or binding.artifact_id not in artifact_values
        ):
            artifact = await session.get(DataArtifact, binding.artifact_id)
        else:
            artifact = artifact_values[binding.artifact_id]
        if (
            artifact is None
            or artifact.source != "sec"
            or (artifact.uri, artifact.sha256, artifact.byte_size)
            != (binding.uri, binding.sha256, binding.byte_size)
            or max(artifact.created_at, artifact.available_at, artifact.received_at)
            > row.available_at
        ):
            raise ValueError("SEC_INDEX_ARTIFACT_INVALID")
        if require_originals_observed_by_as_of and artifact.observed_at > as_of:
            baseline_observed_too_late = True
        originals.append(await _original(store, binding))
    identity = await _read_identity(
        session, store, snapshot_id=capture.index.identity_snapshot_id, as_of=row.available_at
    )
    _receipt(originals[0], originals[1], source_url=DIRECTORY_URL, now=row.available_at)
    cik, exchange = directory_binding_from_raw(originals[0], identity.identity.symbol)
    if (cik, exchange) != (identity.identity.cik, identity.identity.exchange):
        raise ValueError("SEC_INDEX_IDENTITY_INVALID")
    require_submissions_from_raw(originals[2], identity.identity.symbol, cik, exchange)
    rebuilt = build_durable_index(
        originals[2],
        originals[3],
        instrument_id=identity.instrument_id,
        identity_snapshot_id=capture.index.identity_snapshot_id,
        issuer_cik=cik,
        now=row.available_at,
    )
    # The stored capture and rebuilt originals have both validated their row models.
    if (
        rebuilt.index != capture.index
        or rebuilt.metadata_entries != capture.metadata_entries
        or rebuilt.issues != capture.issues
        or rebuilt.raw_content_hash != capture.raw_content_hash
        or row.observed_at != rebuilt.index.received_at
        or (
            row.provider_object_id != f"{identity.instrument_id}:{sha256(originals[3]).hexdigest()}"
        )
    ):
        raise ValueError("SEC_INDEX_CAPTURE_INVALID")
    if baseline_observed_too_late:
        raise ValueError("SEC_BASELINE_INVALID")
    if coverage_details_out is not None:
        # Publish diagnostics only after the exact originals and stored capture
        # have passed every existing check. No additional storage reads.
        coverage_details_out.update(coverage_details(originals[2], rebuilt))
    return row, capture
