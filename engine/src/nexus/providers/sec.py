"""Offline SEC evidence retrieval and acceptance-time-safe fact normalization."""

import asyncio
import inspect
import json
import re
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from decimal import Decimal
from hashlib import sha256
from threading import Lock
from typing import Protocol
from uuid import UUID

from nexus.domain.evidence import EvidenceRef
from nexus.domain.time import require_utc
from nexus.market.scope import US_EQUITY_EXCHANGES
from nexus.research.financial_facts import FinancialFact


class SecTransport(Protocol):
    """Narrow, credential-free SEC HTTP seam."""

    async def get(self, path: str, headers: dict[str, str]) -> bytes: ...


class SecProviderError(RuntimeError):
    """A bounded SEC request could not yield a valid raw document."""


class SecNormalizationError(ValueError):
    """A raw SEC payload cannot safely form a point-in-time financial fact."""


_SEC_TAG_TO_CANONICAL_FACT = {
    ("us-gaap", "Revenues"): "revenue",
    # ASC 606 contract revenue excludes assessed tax; preserve raw_tag as its basis.
    ("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax"): "revenue",
    ("us-gaap", "GrossProfit"): "gross_profit",
    ("us-gaap", "OperatingIncomeLoss"): "operating_income",
    ("us-gaap", "NetIncomeLoss"): "net_income",
    ("us-gaap", "NetCashProvidedByUsedInOperatingActivities"): "operating_cash_flow",
    # Raw reported components: values retain their SEC sign and period.
    ("us-gaap", "DepreciationDepletionAndAmortization"): "depreciation_depletion_amortization",
    ("us-gaap", "ShareBasedCompensation"): "share_based_compensation",
    ("us-gaap", "DeferredIncomeTaxExpenseBenefit"): "deferred_income_tax_expense_benefit",
    ("us-gaap", "GainLossOnInvestments"): "investment_gain_loss",
    ("us-gaap", "OtherNoncashIncomeExpense"): "other_noncash_income_expense",
    ("us-gaap", "IncreaseDecreaseInAccountsReceivable"): "cash_flow_change_accounts_receivable",
    ("us-gaap", "IncreaseDecreaseInInventories"): "cash_flow_change_inventories",
    ("us-gaap", "IncreaseDecreaseInAccountsPayable"): "cash_flow_change_accounts_payable",
    ("us-gaap", "IncreaseDecreaseInOtherReceivables"): "cash_flow_change_other_receivables",
    (
        "us-gaap",
        "IncreaseDecreaseInOtherOperatingAssets",
    ): "cash_flow_change_other_operating_assets",
    (
        "us-gaap",
        "IncreaseDecreaseInOtherOperatingLiabilities",
    ): "cash_flow_change_other_operating_liabilities",
    (
        "us-gaap",
        "IncreaseDecreaseInAccruedLiabilitiesAndOtherOperatingLiabilities",
    ): "cash_flow_change_accrued_operating_liabilities",
    (
        "us-gaap",
        "IncreaseDecreaseInPrepaidDeferredExpenseAndOtherAssets",
    ): "cash_flow_change_prepaid_other_assets",
    (
        "us-gaap",
        "IncreaseDecreaseInOtherNoncurrentLiabilities",
    ): "cash_flow_change_other_noncurrent_liabilities",
    ("us-gaap", "PaymentsToAcquirePropertyPlantAndEquipment"): "capital_expenditure",
    ("us-gaap", "Assets"): "total_assets",
    ("us-gaap", "Liabilities"): "total_liabilities",
    ("us-gaap", "StockholdersEquity"): "stockholders_equity",
    ("us-gaap", "EarningsPerShareDiluted"): "diluted_eps",
    ("us-gaap", "WeightedAverageNumberOfDilutedSharesOutstanding"): "diluted_shares",
}
_MAX_BOOTSTRAP_CIKS = 100
_SEC_ACCESSION_NUMBER = re.compile(r"^[0-9]{10}-[0-9]{2}-[0-9]{6}$")


def is_canonical_sec_accession_number(value: object) -> bool:
    """Return whether one untrusted SEC accession is safe and canonical."""
    return isinstance(value, str) and _SEC_ACCESSION_NUMBER.fullmatch(value) is not None


def canonical_fact_for_raw_tag(taxonomy: str, tag: str) -> str:
    """Map only a known unique SEC tag; callers retain the raw taxonomy and tag."""
    try:
        return _SEC_TAG_TO_CANONICAL_FACT[(taxonomy, tag)]
    except KeyError as error:
        raise SecNormalizationError("AMBIGUOUS_OR_UNKNOWN_TAG") from error


@dataclass(frozen=True)
class SecInstrumentIdentity:
    """The Task-7 identity attributes required to admit a CIK to SEC ingestion."""

    instrument_id: UUID
    cik: str
    symbol: str
    exchange: str
    currency: str

    def assert_us_sec_eligible(self) -> None:
        if (
            not self.cik.isdigit()
            or len(self.cik) > 10
            or self.symbol.upper() == "00656.HK"
            or self.symbol.upper().endswith(".HK")
            or self.exchange.upper() not in US_EQUITY_EXCHANGES
            or self.currency.upper() != "USD"
        ):
            raise SecNormalizationError("US_INSTRUMENT_REQUIRED")


@dataclass(frozen=True)
class SecRawDocument:
    """Exact source bytes plus a canonical UTC receipt time for archival code."""

    raw_payload: bytes
    received_at: datetime

    def __post_init__(self) -> None:
        if not isinstance(self.raw_payload, bytes):
            raise SecProviderError("SEC raw payload must be bytes")
        try:
            object.__setattr__(self, "received_at", require_utc(self.received_at))
        except ValueError as error:
            raise ValueError("SEC received_at must be canonical UTC") from error


class SecRateLimiter:
    """A lock-protected rolling-window reservation limiter.

    Reservations are made while holding a short thread lock, then any wait happens
    after releasing it.  This lets one module-global limiter safely cover clients
    created from different event loops in the same process.
    """

    def __init__(
        self,
        *,
        monotonic_clock: Callable[[], float],
        sleeper: Callable[[float], Awaitable[None] | None],
    ) -> None:
        self._clock = monotonic_clock
        self._sleeper = sleeper
        self._reservations: deque[float] = deque()
        self._lock = Lock()

    def _reserve(self, deadline: float | None) -> float:
        with self._lock:
            now = self._clock()
            while self._reservations and now - self._reservations[0] >= 1:
                self._reservations.popleft()
            reserved_at = now
            if len(self._reservations) >= 5:
                reserved_at = max(now, self._reservations[-5] + 1)
            if deadline is not None and reserved_at >= deadline:
                raise SecProviderError("SEC request deadline exceeded")
            self._reservations.append(reserved_at)
            return max(0.0, reserved_at - now)

    async def acquire(self, *, deadline: float | None = None) -> None:
        """Reserve an SEC slot, refusing waits that extend past ``deadline``."""
        wait_for = self._reserve(deadline)
        if wait_for == 0:
            return
        result = self._sleeper(wait_for)
        if inspect.isawaitable(result):
            await result
        if deadline is not None and self._clock() >= deadline:
            raise SecProviderError("SEC request deadline exceeded")


def _system_monotonic() -> float:
    from time import monotonic

    return monotonic()


async def _system_sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


_PROCESS_LIMITER = SecRateLimiter(monotonic_clock=_system_monotonic, sleeper=_system_sleep)


class SecCompanyFactsClient:
    """Retrieve raw company-facts/submissions evidence through an injected seam only."""

    def __init__(
        self,
        transport: SecTransport,
        *,
        contact: str,
        limiter: SecRateLimiter | None = None,
        now: Callable[[], datetime] | None = None,
        max_attempts: int = 3,
        deadline_seconds: float = 30,
        monotonic_clock: Callable[[], float] = _system_monotonic,
    ) -> None:
        if "@" not in contact or max_attempts < 1 or max_attempts > 3 or deadline_seconds <= 0:
            raise ValueError("SEC contact and retry budget must be configured")
        self._transport = transport
        self._contact = contact
        self._limiter = limiter or _PROCESS_LIMITER
        self._now = now or (lambda: datetime.now(UTC))
        self._max_attempts = max_attempts
        self._deadline_seconds = deadline_seconds
        self._monotonic = monotonic_clock

    @staticmethod
    def _validate_cik(cik: str) -> str:
        if not cik.isdigit() or len(cik) > 10:
            raise SecProviderError("SEC CIK must contain at most ten digits")
        return cik.zfill(10)

    async def _await_before_deadline(
        self,
        awaitable_factory: Callable[[], Awaitable[bytes] | Awaitable[None]],
        deadline: float,
    ) -> bytes | None:
        remaining = deadline - self._monotonic()
        if remaining <= 0:
            raise SecProviderError("SEC request deadline exceeded")
        try:
            return await asyncio.wait_for(awaitable_factory(), timeout=remaining)
        except TimeoutError as error:
            raise SecProviderError("SEC request deadline exceeded") from error

    async def _fetch_path(self, path: str, deadline: float) -> SecRawDocument:
        headers = {"User-Agent": f"NEXUS {self._contact}", "Accept-Encoding": "gzip, deflate"}
        last_error: Exception | None = None
        for _ in range(self._max_attempts):
            try:
                await self._await_before_deadline(
                    lambda: self._limiter.acquire(deadline=deadline), deadline
                )
                payload = await self._await_before_deadline(
                    lambda: self._transport.get(path, headers), deadline
                )
                if not payload:
                    raise SecProviderError("SEC response payload is empty")
                return SecRawDocument(raw_payload=payload, received_at=require_utc(self._now()))
            except SecProviderError as error:
                if "deadline exceeded" in str(error):
                    raise
                last_error = error
            except Exception as error:
                last_error = error
        raise SecProviderError("SEC request retry budget exhausted") from last_error

    async def fetch_company_facts(self, cik: str) -> SecRawDocument:
        padded_cik = self._validate_cik(cik)
        deadline = self._monotonic() + self._deadline_seconds
        return await self._fetch_path(f"/api/xbrl/companyfacts/CIK{padded_cik}.json", deadline)

    async def fetch_submissions(self, cik: str) -> SecRawDocument:
        padded_cik = self._validate_cik(cik)
        deadline = self._monotonic() + self._deadline_seconds
        return await self._fetch_path(f"/submissions/CIK{padded_cik}.json", deadline)

    async def fetch_company_facts_and_submissions(
        self, cik: str
    ) -> tuple[SecRawDocument, SecRawDocument]:
        """Fetch only the current Company Facts/submissions pair under one deadline."""
        padded_cik = self._validate_cik(cik)
        deadline = self._monotonic() + self._deadline_seconds
        company_facts = await self._fetch_path(
            f"/api/xbrl/companyfacts/CIK{padded_cik}.json", deadline
        )
        submissions = await self._fetch_path(f"/submissions/CIK{padded_cik}.json", deadline)
        return company_facts, submissions

    async def fetch_company_facts_and_submission_history(
        self, cik: str
    ) -> tuple[SecRawDocument, tuple[SecRawDocument, ...]]:
        """Fetch Company Facts plus current and archived submissions under one deadline."""
        padded_cik = self._validate_cik(cik)
        deadline = self._monotonic() + self._deadline_seconds
        company_facts = await self._fetch_path(
            f"/api/xbrl/companyfacts/CIK{padded_cik}.json", deadline
        )
        submissions = await self._fetch_path(f"/submissions/CIK{padded_cik}.json", deadline)
        archived = tuple(
            [
                await self._fetch_path(f"/submissions/{name}", deadline)
                for name in _submission_archive_names(submissions.raw_payload)
            ]
        )
        return company_facts, (submissions, *archived)

    async def bootstrap_company_facts(
        self, ciks: Iterable[str]
    ) -> tuple[tuple[SecRawDocument, tuple[SecRawDocument, ...]], ...]:
        """Explicit bounded bootstrap seam that keeps every submissions artifact."""
        batch = tuple(ciks)
        if len(batch) > _MAX_BOOTSTRAP_CIKS:
            raise SecProviderError("SEC bootstrap batch exceeds limit")
        return tuple([await self.fetch_company_facts_and_submission_history(cik) for cik in batch])


def normalize_company_facts(
    company_facts_payload: bytes,
    submissions_payload: bytes | Iterable[bytes],
    *,
    instrument: SecInstrumentIdentity,
    evidence_by_accession: Mapping[str, EvidenceRef],
    included_accessions: frozenset[str] | None = None,
) -> tuple[FinancialFact, ...]:
    """Join Company Facts with submissions ``acceptanceDateTime`` by accession.

    SEC Company Facts records have a filed date but no authoritative acceptance
    timestamp.  The submissions payload is therefore mandatory; this function never
    derives acceptance from filed or economic period dates.
    """
    instrument.assert_us_sec_eligible()
    company_facts = _load_object(company_facts_payload, "INVALID_COMPANY_FACTS_PAYLOAD")
    raw_cik = company_facts.get("cik")
    if isinstance(raw_cik, bool) or not isinstance(raw_cik, str | int):
        raise SecNormalizationError("CIK_MISMATCH")
    source_cik = str(raw_cik)
    if not source_cik.isascii() or not source_cik.isdigit() or len(source_cik) > 10:
        raise SecNormalizationError("CIK_MISMATCH")
    if source_cik.zfill(10) != instrument.cik.zfill(10):
        raise SecNormalizationError("CIK_MISMATCH")
    accepted_by_accession = _accepted_submission_metadata(submissions_payload)
    facts_root = company_facts.get("facts")
    if not isinstance(facts_root, Mapping):
        raise SecNormalizationError("MISSING_COMPANY_FACTS")

    normalized: list[FinancialFact] = []
    for taxonomy, tags in facts_root.items():
        if not isinstance(taxonomy, str) or not isinstance(tags, Mapping):
            raise SecNormalizationError("INVALID_TAXONOMY")
        for raw_tag, tagged_fact in tags.items():
            if not isinstance(raw_tag, str):
                raise SecNormalizationError("INVALID_TAG")
            try:
                canonical_fact = canonical_fact_for_raw_tag(taxonomy, raw_tag)
            except SecNormalizationError:
                continue
            if not isinstance(tagged_fact, Mapping):
                raise SecNormalizationError("INVALID_TAGGED_FACT")
            units = tagged_fact.get("units")
            if included_accessions is not None and isinstance(units, Mapping):
                selected_units = {}
                for unit, entries in units.items():
                    if not isinstance(entries, list):
                        raise SecNormalizationError("AMBIGUOUS_UNIT")
                    selected = [
                        entry
                        for entry in entries
                        if isinstance(entry, Mapping) and entry.get("accn") in included_accessions
                    ]
                    if selected:
                        selected_units[unit] = selected
                units = selected_units
                if not units:
                    continue
            if not isinstance(units, Mapping) or len(units) != 1:
                raise SecNormalizationError("AMBIGUOUS_UNIT")
            unit, entries = next(iter(units.items()))
            if not isinstance(unit, str) or not isinstance(entries, list):
                raise SecNormalizationError("AMBIGUOUS_UNIT")
            for entry in entries:
                if not isinstance(entry, Mapping):
                    raise SecNormalizationError("INVALID_FACT_ENTRY")
                normalized.append(
                    _normalize_company_fact_entry(
                        entry,
                        canonical_fact=canonical_fact,
                        taxonomy=taxonomy,
                        raw_tag=raw_tag,
                        unit=unit,
                        instrument_id=instrument.instrument_id,
                        accepted_by_accession=accepted_by_accession,
                        evidence_by_accession=evidence_by_accession,
                    )
                )
    if not normalized:
        raise SecNormalizationError("NO_CANONICAL_FACTS")
    _validate_revenue_bases(normalized)
    return tuple(normalized)


def _validate_revenue_bases(normalized: Iterable[FinancialFact]) -> None:
    revenue_bases: dict[tuple[object, ...], str] = {}
    for fact in normalized:
        if fact.canonical_fact != "revenue":
            continue
        key = (
            fact.period_kind,
            fact.period_start,
            fact.period_end,
            fact.unit,
            fact.accession_number,
            fact.revision,
        )
        previous = revenue_bases.setdefault(key, fact.raw_tag)
        if previous != fact.raw_tag:
            # Equal amounts do not prove equal accounting scopes. Never pick one
            # tag to satisfy the storage key, which deliberately has no raw_tag.
            raise SecNormalizationError("AMBIGUOUS_REVENUE_BASIS")


def saved_accession_rows(
    payload: bytes,
    *,
    accession: str,
    accepted_at: datetime,
    form: str,
    evidence_ref: EvidenceRef,
) -> list[tuple[str, str, str, dict[str, object]]]:
    """Verify the exact stored filing before selecting tags for any projection."""
    if (
        evidence_ref.source != "sec"
        or evidence_ref.object_id != accession
        or sha256(payload).hexdigest() != evidence_ref.content_hash
    ):
        raise SecNormalizationError("SEC_EVIDENCE_CONFLICT")

    def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise SecNormalizationError("SEC_ACCESSION_ARCHIVE_INVALID")
            result[key] = value
        return result

    try:
        body = json.loads(payload, parse_float=Decimal, object_pairs_hook=unique_object)
        if not isinstance(body, dict) or set(body) != {"accession", "accepted_at", "form", "facts"}:
            raise ValueError("shape")
        archived_at = require_utc(datetime.fromisoformat(body["accepted_at"]))
        if (
            not is_canonical_sec_accession_number(accession)
            or body["accession"] != accession
            or archived_at != require_utc(accepted_at)
            or body["form"] != form
            or form not in {"10-K", "10-Q"}
            or not isinstance(body["facts"], list)
        ):
            raise ValueError("binding")
    except (TypeError, ValueError, KeyError) as error:
        raise SecNormalizationError("SEC_ACCESSION_ARCHIVE_INVALID") from error
    rows = []
    for tagged in body["facts"]:
        if (
            not isinstance(tagged, dict)
            or set(tagged) != {"taxonomy", "tag", "unit", "fact"}
            or not all(isinstance(tagged[key], str) for key in ("taxonomy", "tag", "unit"))
            or not isinstance(tagged["fact"], dict)
            or tagged["fact"].get("accn") != accession
        ):
            raise SecNormalizationError("SEC_ACCESSION_ARCHIVE_INVALID")
        rows.append((tagged["taxonomy"], tagged["tag"], tagged["unit"], tagged["fact"]))
    return rows


def normalize_saved_accession_facts(
    payload: bytes,
    *,
    instrument_id: UUID,
    accession: str,
    accepted_at: datetime,
    form: str,
    evidence_ref: EvidenceRef,
) -> tuple[FinancialFact, ...]:
    """Read the stored accession projection, not a fabricated Company Facts document.

    The caller binds instrument and filing metadata to the existing immutable
    Filing/ref pair. This format has no issuer CIK; none is inferred from accession.
    """
    normalized = []
    for taxonomy, tag, unit, entry in saved_accession_rows(
        payload, accession=accession, accepted_at=accepted_at, form=form, evidence_ref=evidence_ref
    ):
        try:
            canonical = canonical_fact_for_raw_tag(taxonomy, tag)
        except SecNormalizationError:
            continue
        normalized.append(
            _normalize_company_fact_entry(
                entry,
                canonical_fact=canonical,
                taxonomy=taxonomy,
                raw_tag=tag,
                unit=unit,
                instrument_id=instrument_id,
                accepted_by_accession={accession: (accepted_at, form)},
                evidence_by_accession={accession: evidence_ref},
            )
        )
    if not normalized:
        raise SecNormalizationError("NO_CANONICAL_FACTS")
    _validate_revenue_bases(normalized)
    return tuple(normalized)


def _normalize_company_fact_entry(
    entry: Mapping[str, object],
    *,
    canonical_fact: str,
    taxonomy: str,
    raw_tag: str,
    unit: str,
    instrument_id: UUID,
    accepted_by_accession: Mapping[str, tuple[datetime, str]],
    evidence_by_accession: Mapping[str, EvidenceRef],
) -> FinancialFact:
    accession = _required_string(entry, "accn", "MISSING_ACCESSION")
    if not is_canonical_sec_accession_number(accession):
        raise SecNormalizationError("INVALID_ACCESSION_NUMBER")
    metadata = accepted_by_accession.get(accession)
    if metadata is None:
        raise SecNormalizationError("MISSING_ACCEPTANCE_TIME")
    accepted_at, submission_form = metadata
    evidence_ref = evidence_by_accession.get(accession)
    if evidence_ref is None or evidence_ref.source != "sec" or evidence_ref.object_id != accession:
        raise SecNormalizationError("EVIDENCE_OWNER_MISMATCH")
    form = _required_string(entry, "form", "MISSING_FORM")
    if form != submission_form:
        raise SecNormalizationError("SUBMISSION_FORM_MISMATCH")
    filed_at = _filing_date_to_utc(_required_string(entry, "filed", "MISSING_FILED_DATE"))
    period_end = _parse_date(_required_string(entry, "end", "MISSING_PERIOD_END"))
    raw_start = entry.get("start")
    if "start" in entry and not isinstance(raw_start, str):
        raise SecNormalizationError("INVALID_PERIOD_START")
    period_start = _parse_date(raw_start) if isinstance(raw_start, str) else None
    revision = f"{accession}@{accepted_at.isoformat()}"
    value = entry.get("val")
    if isinstance(value, float) or not isinstance(value, Decimal | int | str):
        raise SecNormalizationError("VALUE_MUST_BE_DECIMAL")
    try:
        decimal_value = Decimal(str(value))
    except Exception as error:
        raise SecNormalizationError("VALUE_MUST_BE_DECIMAL") from error
    if not decimal_value.is_finite():
        raise SecNormalizationError("VALUE_MUST_BE_FINITE")
    fiscal_year = entry.get("fy")
    if fiscal_year is not None and (
        not isinstance(fiscal_year, int) or isinstance(fiscal_year, bool)
    ):
        raise SecNormalizationError("INVALID_FISCAL_YEAR")
    fiscal_period = entry.get("fp")
    if fiscal_period is not None and not isinstance(fiscal_period, str):
        raise SecNormalizationError("INVALID_FISCAL_PERIOD")
    frame = entry.get("frame")
    if frame is not None and not isinstance(frame, str):
        raise SecNormalizationError("INVALID_FRAME")
    return FinancialFact(
        instrument_id=instrument_id,
        canonical_fact=canonical_fact,
        value=decimal_value,
        unit=unit,
        period_kind="duration" if period_start is not None else "instant",
        period_start=period_start,
        period_end=period_end,
        fiscal_year=fiscal_year,
        fiscal_period=fiscal_period,
        form=form,
        filed_at=filed_at,
        accepted_at=accepted_at,
        accession_number=accession,
        raw_taxonomy=taxonomy,
        raw_tag=raw_tag,
        frame=frame,
        revision=revision,
        evidence_ref=evidence_ref,
    )


def _accepted_submission_metadata(
    payloads: bytes | Iterable[bytes],
) -> dict[str, tuple[datetime, str]]:
    documents = (payloads,) if isinstance(payloads, bytes) else tuple(payloads)
    if not documents:
        raise SecNormalizationError("MISSING_ACCEPTANCE_TIME")
    metadata: dict[str, tuple[datetime, str]] = {}
    for payload in documents:
        submissions = _load_object(payload, "INVALID_SUBMISSIONS_PAYLOAD")
        filings = submissions.get("filings")
        records = filings.get("recent") if isinstance(filings, Mapping) else submissions
        if not isinstance(records, Mapping):
            raise SecNormalizationError("MISSING_ACCEPTANCE_TIME")
        for accession, accepted_at, form in _submission_records(records):
            existing = metadata.get(accession)
            if existing is not None and existing != (accepted_at, form):
                raise SecNormalizationError("AMBIGUOUS_ACCEPTANCE_TIME")
            metadata[accession] = (accepted_at, form)
    return metadata


def _submission_records(records: Mapping[str, object]) -> Iterable[tuple[str, datetime, str]]:
    accessions = records.get("accessionNumber")
    accepted_times = records.get("acceptanceDateTime")
    forms = records.get("form")
    if (
        not isinstance(accessions, list)
        or not isinstance(accepted_times, list)
        or not isinstance(forms, list)
        or len(accessions) != len(accepted_times)
        or len(accessions) != len(forms)
    ):
        raise SecNormalizationError("MISSING_ACCEPTANCE_TIME")
    for accession, accepted, form in zip(accessions, accepted_times, forms, strict=True):
        if (
            not isinstance(accession, str)
            or not isinstance(accepted, str)
            or not isinstance(form, str)
        ):
            raise SecNormalizationError("MISSING_ACCEPTANCE_TIME")
        if not is_canonical_sec_accession_number(accession):
            raise SecNormalizationError("INVALID_ACCESSION_NUMBER")
        try:
            accepted_at = require_utc(datetime.fromisoformat(accepted.replace("Z", "+00:00")))
        except ValueError as error:
            raise SecNormalizationError("MISSING_ACCEPTANCE_TIME") from error
        yield accession, accepted_at, form


def _submission_archive_names(payload: bytes) -> tuple[str, ...]:
    submissions = _load_object(payload, "INVALID_SUBMISSIONS_PAYLOAD")
    filings = submissions.get("filings")
    files = filings.get("files") if isinstance(filings, Mapping) else None
    if files is None:
        return ()
    if not isinstance(files, list):
        raise SecProviderError("SEC submissions archive metadata is invalid")
    names: list[str] = []
    for item in files:
        name = item.get("name") if isinstance(item, Mapping) else None
        if (
            not isinstance(name, str)
            or not name.endswith(".json")
            or "/" in name
            or "\\" in name
            or len(name) > 255
        ):
            raise SecProviderError("SEC submissions archive metadata is invalid")
        if name in names:
            raise SecProviderError("SEC submissions archive metadata is invalid")
        names.append(name)
    return tuple(names)


def _load_object(payload: bytes, error_code: str) -> Mapping[str, object]:
    if not isinstance(payload, bytes):
        raise SecNormalizationError(error_code)
    try:
        decoded = json.loads(payload, parse_float=Decimal)
    except (TypeError, ValueError, json.JSONDecodeError) as error:
        raise SecNormalizationError(error_code) from error
    if not isinstance(decoded, Mapping):
        raise SecNormalizationError(error_code)
    return decoded


def _required_string(payload: Mapping[str, object], key: str, error_code: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise SecNormalizationError(error_code)
    return value


def _parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        raise SecNormalizationError("INVALID_PERIOD_DATE") from error


def _filing_date_to_utc(value: str) -> datetime:
    return datetime.combine(_parse_date(value), time.min, UTC)
