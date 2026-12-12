"""Exact SEC filing inventory and declared text originals for future mixed research.

This does not infer amendment relationships, replace accounting facts, or admit a job.
"""

import re
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from hashlib import sha256
from html.parser import HTMLParser
from typing import Literal
from urllib.parse import urljoin

from pydantic import BaseModel, ConfigDict, Field

from nexus.domain.time import require_utc
from nexus.research.sec_disclosure_index import SecIndexEntry
from nexus.research.sec_disclosures import _VisibleText
from nexus.research.sec_index_storage import _receipt

MAX_DOCUMENTS = 17
MAX_ARCHIVE_BYTES = 8 * 1024 * 1024


class _TextParseScope:
    def __init__(self) -> None:
        self.active = True
        self.bodies: dict[tuple[bytes, bytes, str, str, str, str, str, int], str] = {}


_TEXT_SCOPE: ContextVar[_TextParseScope | None] = ContextVar("filing_text_parse", default=None)


@contextmanager
def filing_text_parse_scope() -> Iterator[None]:
    """Keep only the text of exact submission members within a single source check."""
    scope = _TextParseScope()
    token = _TEXT_SCOPE.set(scope)
    try:
        yield
    finally:
        scope.active = False
        scope.bodies.clear()
        _TEXT_SCOPE.reset(token)


def require_html_entry(entry: SecIndexEntry) -> None:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*\.html?", entry.primary_document):
        raise ValueError("SEC_MONITOR_DOCUMENT_FORMAT_UNSUPPORTED")


class FilingDocument(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    filename: str
    document_type: str
    source_url: str
    raw_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    text: str = Field(min_length=20, max_length=32000)
    truncated: Literal[False] = False


class _Inventory(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.depth = 0
        self.tables = 0
        self.rows: list[list[tuple[str, tuple[str, ...], tuple[str, ...]]]] = []
        self.row: list[tuple[str, tuple[str, ...], tuple[str, ...]]] | None = None
        self.parts: list[str] | None = None
        self.links: list[str] = []
        self.labels: list[str] = []
        self.anchor_parts: list[str] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "table":
            if self.depth:
                raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
            if dict(attrs).get("summary") == "Document Format Files":
                self.tables += 1
                self.depth = 1
        elif self.depth and tag == "tr":
            if self.row is not None:
                raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
            self.row = []
        elif self.depth and tag == "td":
            if self.row is None or self.parts is not None:
                raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
            self.parts, self.links, self.labels = [], [], []
        elif self.parts is not None and tag == "a":
            if (
                self.anchor_parts is not None
                or len([key for key, _ in attrs if key == "href"]) != 1
            ):
                raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
            self.links.append(dict(attrs).get("href") or "")
            self.anchor_parts = []

    def handle_data(self, data: str) -> None:
        if self.parts is not None:
            self.parts.append(data)
        if self.anchor_parts is not None:
            self.anchor_parts.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "a" and self.anchor_parts is not None:
            self.labels.append(" ".join("".join(self.anchor_parts).split()))
            self.anchor_parts = None
        elif self.depth and tag == "td":
            if self.row is None or self.parts is None or self.anchor_parts is not None:
                raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
            self.row.append(
                (" ".join("".join(self.parts).split()), tuple(self.links), tuple(self.labels))
            )
            self.parts = None
        elif self.depth and tag == "tr":
            if self.row:
                self.rows.append(self.row)
            self.row = None
        elif self.depth and tag == "table":
            if self.row is not None or self.parts is not None:
                raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
            self.depth = 0


def document_inventory(
    raw: bytes, *, entry: SecIndexEntry, issuer_cik: str
) -> tuple[tuple[str, str, int], ...]:
    return _document_inventory(raw, entry=entry, issuer_cik=issuer_cik, archive_graphics=False)


def archival_document_inventory(
    raw: bytes, *, entry: SecIndexEntry, issuer_cik: str
) -> tuple[tuple[str, str, int], ...]:
    """Original custody only. This never relaxes the research-content reader."""
    return _document_inventory(raw, entry=entry, issuer_cik=issuer_cik, archive_graphics=True)


def _document_inventory(
    raw: bytes, *, entry: SecIndexEntry, issuer_cik: str, archive_graphics: bool
) -> tuple[tuple[str, str, int], ...]:
    require_html_entry(entry)
    if not re.fullmatch(r"[0-9]{10}", issuer_cik) or not int(issuer_cik):
        raise ValueError("SEC_MONITOR_IDENTITY_INVALID")
    root = filing_root(issuer_cik, entry.accession_number)
    if not 0 < len(raw) <= MAX_ARCHIVE_BYTES:
        raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
    parser = _Inventory()
    try:
        parser.feed(raw.decode("utf-8-sig"))
        parser.close()
    except UnicodeError:
        raise ValueError("SEC_MONITOR_INVENTORY_INVALID") from None
    if (
        parser.tables != 1
        or parser.depth
        or parser.parts is not None
        or not 1 <= len(parser.rows) <= MAX_DOCUMENTS + 2
    ):
        raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
    result, sequences = [], []
    summaries = (
        ("Complete submission text file", ".txt"),
        ("Complete submission files archive", ".zip"),
    )
    summary_count = 0
    for row in parser.rows:
        if len(row) != 5 or not row[4][0].isdigit() or len(row[2][1]) != 1 or len(row[2][2]) != 1:
            raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
        filename, links, kind = row[2][2][0], row[2][1], row[3][0]
        if not row[0][0]:
            # SEC can list the full submission and then its ZIP after the exhibits.
            # Keep both links in the original inventory; neither is an exhibit.
            if summary_count >= len(summaries):
                raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
            description, suffix = summaries[summary_count]
            summary = entry.accession_number + suffix
            if (
                row[1][0] != description
                or kind
                or filename != summary
                or row[2][0] != summary
                or any(row[i][1] for i in (0, 1, 3, 4))
                or any(token in links[0] for token in ("%", "\\", "..", "#", "?"))
                or urljoin(root, links[0]) != root + summary
                or int(row[4][0]) <= 0
            ):
                raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
            summary_count += 1
            continue
        if summary_count or not row[0][0].isdigit():
            raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
        inline = links[0].startswith("/ix?doc=")
        if row[2][0] != filename and not (inline and row[2][0] == filename + " iXBRL"):
            raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
        graphic = archive_graphics and kind == "GRAPHIC"
        suffix = r"(?:jpe?g|png|gif|webp)" if graphic else r"(?:html?|txt)"
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*\." + suffix, filename):
            raise ValueError("SEC_MONITOR_ATTACHMENT_UNSUPPORTED")
        href = links[0]
        if href.startswith("/ix?doc="):
            href = href.removeprefix("/ix?doc=")
        if (
            any(token in href for token in ("%", "\\", "..", "#", "?"))
            or urljoin(root, href) != root + filename
        ):
            raise ValueError("SEC_MONITOR_INVENTORY_IDENTITY_INVALID")
        if (filename == entry.primary_document and kind != entry.form) or (
            filename != entry.primary_document
            and not graphic
            and not re.fullmatch(r"EX-[0-9]+(?:\.[0-9]+)?", kind)
        ):
            raise ValueError("SEC_MONITOR_INVENTORY_IDENTITY_INVALID")
        sequences.append(int(row[0][0]))
        result.append((filename, kind, int(row[4][0])))
    if (
        not 1 <= len(result) <= MAX_DOCUMENTS
        or sequences != sorted(set(sequences))
        or len({row[0] for row in result}) != len(result)
        or sum(row[0] == entry.primary_document for row in result) != 1
    ):
        raise ValueError("SEC_MONITOR_INVENTORY_INVALID")
    return tuple(result)


def filing_root(issuer_cik: str, accession: str) -> str:
    return (
        f"https://www.sec.gov/Archives/edgar/data/{int(issuer_cik)}/{accession.replace('-', '')}/"
    )


def verify_filing_documents(
    *,
    entry: SecIndexEntry,
    issuer_cik: str,
    inventory: tuple[bytes, bytes],
    documents: dict[str, tuple[bytes, bytes]],
    now: datetime,
    submission: tuple[bytes, bytes] | None = None,
) -> tuple[FilingDocument, ...]:
    require_html_entry(entry)
    now = require_utc(now)
    try:
        root = filing_root(issuer_cik, entry.accession_number)
        inventory_received = _receipt(
            *inventory, source_url=root + entry.accession_number + "-index.html", now=now
        )
        if inventory_received < max(entry.accepted_at, entry.filed_at):
            raise ValueError("SEC_MONITOR_DOCUMENT_TIME_INVALID")
        if submission is not None:
            submitted = _receipt(
                *submission, source_url=root + entry.accession_number + ".txt", now=now
            )
            if submitted < max(entry.accepted_at, entry.filed_at):
                raise ValueError("SEC_MONITOR_DOCUMENT_TIME_INVALID")
        rows = document_inventory(inventory[0], entry=entry, issuer_cik=issuer_cik)
        if (
            set(documents) != {row[0] for row in rows}
            or max(entry.accepted_at, entry.filed_at) > now
        ):
            raise ValueError("SEC_MONITOR_DOCUMENT_SET_INVALID")
        result = []
        for filename, kind, size in rows:
            raw, receipt = documents[filename]
            result.append(
                verify_text_document(
                    entry=entry,
                    issuer_cik=issuer_cik,
                    filename=filename,
                    kind=kind,
                    size=size,
                    raw=raw,
                    receipt=receipt,
                    now=now,
                    submission=submission,
                )
            )
        return tuple(result)
    except (KeyError, UnicodeError, TypeError, ValueError) as error:
        if str(error).startswith("SEC_MONITOR_"):
            raise
        raise ValueError("SEC_MONITOR_ORIGINAL_INVALID") from None


def verify_text_document(
    *,
    entry: SecIndexEntry,
    issuer_cik: str,
    filename: str,
    kind: str,
    size: int,
    raw: bytes,
    receipt: bytes,
    now: datetime,
    submission: tuple[bytes, bytes] | None,
) -> FilingDocument:
    """The existing exact body proof, shared by complete inventory consumers."""
    if not 0 < size <= MAX_ARCHIVE_BYTES or not 0 < len(raw) <= MAX_ARCHIVE_BYTES:
        raise ValueError("SEC_MONITOR_DOCUMENT_SIZE_INVALID")
    scope = _TEXT_SCOPE.get()
    key = None
    body = None
    # Bound retained originals to 8 pairs of at most 2 MiB each. The key
    # includes every input to prove_document. Receipts and time are never reused.
    if (
        scope is not None
        and scope.active
        and submission is not None
        and type(submission[0]) is bytes
        and type(raw) is bytes
        and type(size) is int
        and len(submission[0]) + len(raw) <= 2 * 1024 * 1024
    ):
        key = (
            submission[0],
            raw,
            entry.accession_number,
            issuer_cik,
            entry.form,
            filename,
            kind,
            size,
        )
        body = scope.bodies.get(key)
    content = raw
    if submission is None:
        if size != len(raw):
            raise ValueError("SEC_MONITOR_DOCUMENT_SIZE_INVALID")
    elif body is None:
        from nexus.monitoring.filing_transport import prove_document

        content = prove_document(
            submission[0],
            raw,
            accession=entry.accession_number,
            issuer_cik=issuer_cik,
            form=entry.form,
            filename=filename,
            kind=kind,
            declared_size=size,
        )
    received = _receipt(
        raw, receipt, source_url=filing_root(issuer_cik, entry.accession_number) + filename, now=now
    )
    if (
        received < max(entry.accepted_at, entry.filed_at)
        or max(entry.accepted_at, entry.filed_at) > now
    ):
        raise ValueError("SEC_MONITOR_DOCUMENT_TIME_INVALID")
    if body is None:
        parser = _VisibleText()
        parser.feed(content.decode("utf-8-sig"))
        parser.close()
        body = " ".join(" ".join(parser.parts).split())
        if not 20 <= len(body) <= 32000:
            raise ValueError("SEC_MONITOR_CONTENT_CAPACITY")
        if key is not None and scope is not None and len(scope.bodies) < 8:
            scope.bodies[key] = body
    return FilingDocument(
        filename=filename,
        document_type=kind,
        source_url=filing_root(issuer_cik, entry.accession_number) + filename,
        raw_hash=sha256(raw).hexdigest(),
        text=body,
    )
