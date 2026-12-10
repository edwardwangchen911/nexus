"""Collect one exact archived SEC entry, preserving originals without research dispatch."""

import asyncio
import json
import os
import re
import stat
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from uuid import UUID

import httpx
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.domain.time import require_utc
from nexus.monitoring.filing_archive import import_filing_content
from nexus.monitoring.filing_content import (
    MAX_ARCHIVE_BYTES,
    MAX_DOCUMENTS,
    archival_document_inventory,
    filing_root,
    require_html_entry,
)
from nexus.monitoring.sec_index_reader import read_monitor_index
from nexus.ops.filing_collection_once import (
    AutomaticFilingOrigin,
    claim_filing_collection,
    record_filing_collection,
    record_filing_collection_failure,
)
from nexus.ops.local_recovery import write_private
from nexus.ops.sec_index_local import _store
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.persistence.session import session_factory
from nexus.providers.http import (
    AllowedOrigin,
    FixedOriginHttpClient,
    HttpPolicyError,
    HttpRequestPolicy,
)
from nexus.research.sec_disclosure_index import SecIndexEntry
from nexus.research.sec_exhibit_storage import ExhibitStore
from nexus.settings import EngineSettings

_SAFE_CODES = frozenset(
    {
        "SEC_MONITOR_INVENTORY_INVALID",
        "SEC_MONITOR_ATTACHMENT_UNSUPPORTED",
        "SEC_MONITOR_DOCUMENT_FORMAT_UNSUPPORTED",
        "SEC_MONITOR_INVENTORY_IDENTITY_INVALID",
        "SEC_MONITOR_DOCUMENT_SIZE_INVALID",
        "SEC_MONITOR_DOCUMENT_TIME_INVALID",
        "SEC_MONITOR_DOCUMENT_SET_INVALID",
        "SEC_MONITOR_CONTENT_CAPACITY",
        "SEC_MONITOR_ARCHIVE_INVALID",
        "SEC_MONITOR_ARCHIVE_UNAVAILABLE",
        "SEC_MONITOR_ORIGINAL_INVALID",
        "SEC_MONITOR_CLOCK_UNAVAILABLE",
    }
)


class _Exact200Client(FixedOriginHttpClient):
    async def _read_bounded(self, response: httpx.Response) -> bytes:
        # The common transport allows all 2xx. A receipt for a complete original
        # must never relabel a partial 206 (or an empty 204) as HTTP 200.
        if response.status_code != 200:
            raise HttpPolicyError("STATUS_REJECTED", http_status=response.status_code)
        return await super()._read_bounded(response)


class _DocumentCollectionFailed(ValueError):
    def __init__(self, code: str, *, stage: str, requests: int) -> None:
        super().__init__(code)
        self.stage = stage
        self.requests = requests


def _contact(contact: str) -> None:
    if (
        not contact
        or contact != contact.strip()
        or "@" not in contact
        or len(contact.encode()) > 254
        or any(ord(char) < 32 for char in contact)
    ):
        raise ValueError("SEC_MONITOR_CONTACT_REQUIRED")


def _require_private_destination(path: Path) -> None:
    parent = path.parent
    if (
        parent.is_symlink()
        or not parent.is_dir()
        or parent.stat().st_uid != os.getuid()
        or stat.S_IMODE(parent.stat().st_mode) != 0o700
        or path.exists()
        or path.is_symlink()
    ):
        raise ValueError("SEC_MONITOR_COLLECTION_DIRECTORY_INVALID")


def _private_directory(path: Path) -> None:
    _require_private_destination(path)
    path.mkdir(mode=0o700)


def _failure(path: Path, *, error: BaseException, requests: int, stage: str) -> str:
    code = (
        str(error)
        if isinstance(error, ValueError) and str(error) in _SAFE_CODES
        else ("SEC_MONITOR_COLLECTION_FAILED")
    )
    write_private(
        path / "result.json",
        json.dumps(
            {
                "status": "unavailable",
                "error_code": code,
                "stage": stage,
                "provider_requests": requests,
                "model_requests": 0,
                "job_created": False,
                "execution_locked": True,
            },
            sort_keys=True,
        ).encode(),
    )
    return code


async def _collect_documents(
    *,
    entry: SecIndexEntry,
    issuer_cik: str,
    archive_dir: Path,
    contact: str,
    http_client: httpx.AsyncClient | None = None,
    received_clock: Callable[[], Awaitable[datetime]] | None = None,
    before_request: Callable[[], Awaitable[None]] | None = None,
) -> int:
    _contact(contact)
    root = filing_root(issuer_cik, entry.accession_number)
    # Reuse the fixed SEC origin/path and receipt bounds, never an href as a URL.
    parts = tuple(root.removeprefix("https://www.sec.gov/").strip("/").split("/"))
    owned = http_client is None
    client = http_client or httpx.AsyncClient(follow_redirects=False, timeout=30)
    requests = 0
    total_bytes = 0
    stage = "inventory"
    try:
        fixed = _Exact200Client(
            provider_name="sec",
            origin=AllowedOrigin("https", "www.sec.gov"),
            policy=HttpRequestPolicy(max_attempts=1),
            client=client,
        )
        _private_directory(archive_dir)

        async def get(name: str) -> bytes:
            nonlocal requests, total_bytes
            if requests >= MAX_DOCUMENTS + 1:
                raise ValueError("SEC_MONITOR_CONTENT_CAPACITY")
            if before_request is not None:
                await before_request()
            requests += 1
            raw = await fixed.get_bytes(parts + (name,), (), (("User-Agent", f"NEXUS {contact}"),))
            total_bytes += len(raw)
            if total_bytes > MAX_ARCHIVE_BYTES:
                raise ValueError("SEC_MONITOR_CONTENT_CAPACITY")
            if contact.encode() in raw:
                raise ValueError("SEC_MONITOR_COLLECTION_CONTACT_REFLECTION")
            write_private(archive_dir / name, raw)
            received = datetime.now(UTC) if received_clock is None else await received_clock()
            write_private(
                archive_dir / (name + ".receipt.json"),
                json.dumps(
                    {
                        "source_url": root + name,
                        "http_status": 200,
                        "received_at": received.isoformat(),
                        "sha256": sha256(raw).hexdigest(),
                        "byte_length": len(raw),
                    },
                    sort_keys=True,
                ).encode(),
            )
            return raw

        try:
            async with asyncio.timeout(60):
                require_html_entry(entry)
                inventory = await get(entry.accession_number + "-index.html")
                rows = archival_document_inventory(inventory, entry=entry, issuer_cik=issuer_cik)
                stage = "documents"
                needs_submission = any(kind == "GRAPHIC" for _, kind, _ in rows)
                for name, kind, size in rows:
                    raw = await get(name)
                    if kind == "GRAPHIC" and (
                        len(raw) != size or not 0 < size <= MAX_ARCHIVE_BYTES
                    ):
                        raise ValueError("SEC_MONITOR_DOCUMENT_SIZE_INVALID")
                    if len(raw) != size:
                        needs_submission = True
                if needs_submission:
                    stage = "submission"
                    await get(entry.accession_number + ".txt")
            return requests
        except asyncio.CancelledError as error:
            _failure(archive_dir, error=error, requests=requests, stage=stage)
            raise
        except Exception as error:
            code = _failure(archive_dir, error=error, requests=requests, stage=stage)
            raise _DocumentCollectionFailed(code, stage=stage, requests=requests) from None
    finally:
        if owned:
            await client.aclose()


async def collect_filing_content(
    settings: EngineSettings,
    *,
    index_snapshot_id: UUID,
    accession: str,
    archive_dir: Path,
    contact: str,
    http_client: httpx.AsyncClient | None = None,
    store: ExhibitStore | None = None,
    authorize_automatic: Callable[[AsyncSession], Awaitable[AutomaticFilingOrigin]] | None = None,
    before_request: Callable[[], Awaitable[None]] | None = None,
    before_import: Callable[[AsyncSession], Awaitable[None]] | None = None,
) -> dict[str, object]:
    """Collect only the specified immutable index entry, then use the normal importer."""
    _contact(contact)
    automatic_guards = (authorize_automatic, before_request, before_import)
    if any(automatic_guards) and not all(automatic_guards):
        raise ValueError("SEC_UNBOUND_CONTENT_NOT_ELIGIBLE")
    if re.fullmatch(r"[0-9]{10}-[0-9]{2}-[0-9]{6}", accession) is None:
        raise ValueError("SEC_MONITOR_ENTRY_INVALID")
    archive_store = _store(settings, store)
    factory = session_factory(settings)
    try:
        _require_private_destination(archive_dir)
        async with factory() as session, session.begin():
            await session.execute(
                text("SELECT pg_advisory_xact_lock_shared(hashtextextended(:key,0))"),
                {"key": SCHEMA_ADMISSION_LOCK_KEY},
            )
            if (
                await session.scalar(text("SELECT version_num FROM alembic_version"))
                != CURRENT_MIGRATION_HEAD
            ):
                raise ValueError("MONITOR_SCHEMA_UNAVAILABLE")
            now = await session.scalar(select(func.clock_timestamp()))
            if not isinstance(now, datetime):
                raise ValueError("SEC_MONITOR_CLOCK_UNAVAILABLE")
            _, index = await read_monitor_index(
                session, archive_store, snapshot_id=index_snapshot_id, as_of=now
            )
            matches = [entry for entry in index.entries if entry.accession_number == accession]
            if len(matches) != 1:
                raise ValueError("SEC_MONITOR_ENTRY_INVALID")
            require_html_entry(matches[0])
            session.info["sec_exhibit_store"] = archive_store
            automatic = (
                await authorize_automatic(session) if authorize_automatic is not None else None
            )
            claim = await claim_filing_collection(
                session,
                instrument_id=index.instrument_id,
                issuer_cik=index.issuer_cik,
                entry=matches[0],
                index_snapshot_id=index_snapshot_id,
                archive_dir=archive_dir,
                now=now,
                automatic=automatic,
            )
        if isinstance(claim, dict):
            return claim

        async def received_clock() -> datetime:
            # Record only after bytes have arrived, on the same authority used by
            # immutable import/as-of checks. A faster client clock must not make
            # a newly captured original appear to come from the future.
            async with factory.begin() as db:
                recorded = await db.scalar(select(func.clock_timestamp()))
            if not isinstance(recorded, datetime):
                raise ValueError("SEC_MONITOR_CLOCK_UNAVAILABLE")
            return require_utc(recorded)

        try:
            requests = await _collect_documents(
                entry=matches[0],
                issuer_cik=index.issuer_cik,
                archive_dir=archive_dir,
                contact=contact,
                http_client=http_client,
                received_clock=received_clock,
                before_request=before_request,
            )
        except _DocumentCollectionFailed as error:
            async with factory.begin() as session:
                await record_filing_collection_failure(
                    session, claim, stage=error.stage, requests=error.requests
                )
            raise
        try:
            async with factory() as session, session.begin():
                session.info["sec_exhibit_store"] = archive_store
                if before_import is not None:
                    await before_import(session)
                now = await session.scalar(select(func.clock_timestamp()))
                if not isinstance(now, datetime):
                    raise ValueError("SEC_MONITOR_CLOCK_UNAVAILABLE")
                inventory = (archive_dir / (accession + "-index.html")).read_bytes()
                rows = archival_document_inventory(
                    inventory, entry=matches[0], issuer_cik=index.issuer_cik
                )
                if any(kind == "GRAPHIC" for _, kind, _ in rows):
                    from nexus.monitoring.filing_originals import import_originals, read_originals

                    snapshot = await import_originals(
                        session,
                        index_snapshot_id=index_snapshot_id,
                        accession=accession,
                        archive_dir=archive_dir,
                        now=now,
                    )
                    document = await read_originals(
                        session, snapshot_id=snapshot.id, as_of=snapshot.available_at
                    )
                    result = {
                        "status": "archived_unqualified",
                        "snapshot_id": str(snapshot.id),
                        "canonical_hash": snapshot.revision,
                        "declarations": document.declarations,
                        "research_qualified": False,
                        "nontext_content_status": "uninterpreted",
                        "provider_requests": requests,
                        "model_requests": 0,
                        "job_created": False,
                        "execution_locked": True,
                    }
                    # Return only after the context manager commits original custody.
                    verified = None
                    created = False
                else:
                    verified, created = await import_filing_content(
                        session,
                        index_snapshot_id=index_snapshot_id,
                        accession=accession,
                        archive_dir=archive_dir,
                        now=now,
                    )
                if verified is not None:
                    result = {
                        "status": "created" if created else "existing",
                        "snapshot_id": str(verified.snapshot_id),
                        "evidence_ref_id": str(verified.evidence_ref_id),
                        "canonical_hash": verified.canonical_hash,
                        "provider_requests": requests,
                        "model_requests": 0,
                        "job_created": False,
                        "execution_locked": True,
                        "impact_review": "not_performed",
                    }
                await record_filing_collection(
                    session,
                    claim,
                    snapshot_id=str(result["snapshot_id"]),
                    canonical_hash=str(result["canonical_hash"]),
                )
        except asyncio.CancelledError as error:
            _failure(archive_dir, error=error, requests=requests, stage="import")
            raise
        except Exception as error:
            code = _failure(archive_dir, error=error, requests=requests, stage="import")
            raise ValueError(code) from None
        write_private(archive_dir / "result.json", json.dumps(result, sort_keys=True).encode())
        return result
    finally:
        await factory.kw["bind"].dispose()
