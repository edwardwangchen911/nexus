"""Project disclosed facts and cash adjustments from existing SEC evidence."""

from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, localcontext
from typing import Protocol
from uuid import UUID

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.domain.evidence import EvidenceRef
from nexus.persistence.base import DECIMAL_NUMERIC
from nexus.persistence.models.market import Instrument
from nexus.persistence.models.research import Filing, FinancialFactRecord, ResearchEvidenceRef
from nexus.providers.sec import is_canonical_sec_accession_number, normalize_saved_accession_facts
from nexus.research.financial_facts import FinancialFact

_KEY_FIELDS = (
    "instrument_id",
    "canonical_fact",
    "period_kind",
    "period_start",
    "period_end",
    "unit",
    "accession_number",
    "revision",
)


def sec_fact_values_fit_storage(values: Iterable[Decimal]) -> bool:
    """Check exact storage without rounding away digits from archived evidence."""
    precision, scale = DECIMAL_NUMERIC.precision, DECIMAL_NUMERIC.scale
    assert precision is not None and scale is not None
    try:
        with localcontext() as context:
            context.prec = precision
            quantum = Decimal(1).scaleb(-scale)
            return all(value.quantize(quantum) == value for value in values)
    except InvalidOperation:
        return False


def missing_fact_projections(
    facts: Sequence[FinancialFact],
    existing: Sequence[FinancialFactRecord],
) -> list[dict[str, object]]:
    """Validate every row before returning additions; never supply a historic clock."""

    def key(data: Mapping[str, object]) -> tuple[object, ...]:
        return tuple(data[field] for field in _KEY_FIELDS)

    incoming: dict[tuple[object, ...], dict[str, object]] = {}
    for fact in facts:
        data = fact.model_dump(exclude={"evidence_ref"})
        row_key = key(data)
        prior = incoming.setdefault(row_key, data)
        if prior != data:
            raise ValueError("SEC_FACT_PROJECTION_CONFLICT")
    present = set()
    for record in existing:
        row_key = tuple(getattr(record, field) for field in _KEY_FIELDS)
        expected = incoming.get(row_key)
        if expected is None or any(
            getattr(record, field) != value for field, value in expected.items()
        ):
            raise ValueError("SEC_FACT_PROJECTION_CONFLICT")
        present.add(row_key)
    return [data for row_key, data in incoming.items() if row_key not in present]


class SavedSecEvidenceReader(Protocol):
    async def read_evidence(self, key: str, *, uri: str) -> bytes: ...


async def append_saved_sec_facts(
    session: AsyncSession,
    filing_id: UUID,
    store: SavedSecEvidenceReader,
) -> int:
    """Append missing projections atomically under the existing filing's row lock."""
    filing = await session.scalar(select(Filing).where(Filing.id == filing_id).with_for_update())
    if filing is None or filing.source != "sec" or filing.form not in {"10-K", "10-Q"}:
        raise ValueError("SEC_FACT_PROJECTION_OWNER_INVALID")
    ref = await session.get(ResearchEvidenceRef, filing.evidence_ref_id)
    instrument = await session.get(Instrument, filing.instrument_id)
    now = await session.scalar(select(func.clock_timestamp()))
    if (
        ref is None
        or instrument is None
        or not isinstance(now, datetime)
        or not is_canonical_sec_accession_number(filing.accession_number)
        or filing.provider_object_id != filing.accession_number
        or ref.source != "sec"
        or ref.provider_object_id != filing.accession_number
        or ref.revision != filing.revision
        or filing.revision != f"{filing.accession_number}@{filing.accepted_at.isoformat()}"
        or max(
            filing.created_at,
            ref.created_at,
            instrument.created_at,
            filing.accepted_at,
            filing.filed_at,
            ref.available_at,
        )
        > now
        or ref.available_at < filing.accepted_at
    ):
        raise ValueError("SEC_FACT_PROJECTION_OWNER_INVALID")
    key = f"evidence/sec/{filing.accession_number}/{ref.content_hash}.json"
    raw = await store.read_evidence(key, uri=ref.location)
    if len(raw) != ref.byte_length:
        raise ValueError("SEC_EVIDENCE_CONFLICT")
    facts = normalize_saved_accession_facts(
        raw,
        instrument_id=filing.instrument_id,
        accession=filing.accession_number,
        accepted_at=filing.accepted_at,
        form=filing.form,
        evidence_ref=EvidenceRef(
            source=ref.source,
            object_id=ref.provider_object_id,
            available_at=ref.available_at,
            location=ref.location,
            content_hash=ref.content_hash,
        ),
    )
    if any(fact.filed_at != filing.filed_at or fact.revision != filing.revision for fact in facts):
        raise ValueError("SEC_FACT_PROJECTION_OWNER_INVALID")
    existing = tuple(
        await session.scalars(
            select(FinancialFactRecord).where(
                or_(
                    FinancialFactRecord.filing_id == filing.id,
                    FinancialFactRecord.evidence_ref_id == ref.id,
                )
            )
        )
    )
    if any(
        row.filing_id != filing.id
        or row.evidence_ref_id != ref.id
        or row.instrument_id != filing.instrument_id
        or row.accession_number != filing.accession_number
        or row.revision != filing.revision
        for row in existing
    ):
        raise ValueError("SEC_FACT_PROJECTION_OWNER_INVALID")
    pending = missing_fact_projections(facts, existing)
    if pending and not sec_fact_values_fit_storage(fact.value for fact in facts):
        raise ValueError("SEC_FACT_PROJECTION_PRECISION_INVALID")
    session.add_all(
        FinancialFactRecord(
            **data,
            filing_id=filing.id,
            evidence_ref_id=ref.id,
            created_at=func.clock_timestamp(),
        )
        for data in pending
    )
    await session.flush()
    return len(pending)


# Indirect method: a gain or an increase in an operating asset reduces CFO
# relative to earnings. Keep the disclosed sign separately from the adjustment.
_CASH_DIRECTIONS = {
    "ShareBasedCompensation": 1,
    "DepreciationDepletionAndAmortization": 1,
    "DeferredIncomeTaxExpenseBenefit": 1,
    "UnrealizedGainLossOnDerivatives": -1,
    "GainLossOnInvestments": -1,
    "OtherNoncashIncomeExpense": -1,
    "IncreaseDecreaseInAccountsReceivable": -1,
    "IncreaseDecreaseInInventories": -1,
    "IncreaseDecreaseInPrepaidDeferredExpenseAndOtherAssets": -1,
    "IncreaseDecreaseInAccountsPayable": 1,
    "IncreaseDecreaseInAccruedLiabilitiesAndOtherOperatingLiabilities": 1,
    "IncreaseDecreaseInOtherNoncurrentLiabilities": 1,
}


_COMPARATIVE_DIRECTIONS = {
    **_CASH_DIRECTIONS,
    "IncreaseDecreaseInOtherReceivables": -1,
    "IncreaseDecreaseInOtherOperatingAssets": -1,
    "IncreaseDecreaseInOtherOperatingLiabilities": 1,
}


def cash_flow_adjustments(
    raw: bytes,
    ref: ResearchEvidenceRef,
    flow: FinancialFactRecord,
    income: FinancialFactRecord,
    *,
    comparative_records: tuple[FinancialFactRecord, ...] | None = None,
) -> dict[str, object] | None:
    """Project from the full accession, independent of the 50-row display limit."""
    from nexus.providers.sec import saved_accession_rows

    if (
        flow.period_start is None
        or flow.unit != "USD"
        or income.unit != "USD"
        or flow.instrument_id != income.instrument_id
        or flow.filing_id != income.filing_id
        or flow.period_start != income.period_start
        or flow.period_end != income.period_end
        or flow.revision != ref.revision
        or income.revision != ref.revision
        or flow.evidence_ref_id != ref.id
        or income.evidence_ref_id != ref.id
        or ref.byte_length != len(raw)
    ):
        return None
    rows = saved_accession_rows(
        raw,
        accession=flow.accession_number,
        accepted_at=flow.accepted_at,
        form=flow.form,
        evidence_ref=EvidenceRef(
            source=ref.source,
            object_id=ref.provider_object_id,
            location=ref.location,
            available_at=ref.available_at,
            content_hash=ref.content_hash,
        ),
    )
    # Existing frozen inputs keep the original tag set and single period.
    if comparative_records is None:
        return _period_adjustments(rows, flow, income, _CASH_DIRECTIONS)
    current = _period_adjustments(rows, flow, income, _COMPARATIVE_DIRECTIONS)
    if not current or flow.form != "10-K" or flow.fiscal_period != "FY":
        return current
    if not 330 <= (flow.period_end - flow.period_start).days <= 380:
        return current

    # Both years must be printed in the same accession. Never look up an
    # earlier filing or infer the comparative period from the fiscal-year label.
    prior = [
        r
        for r in comparative_records
        if r.filing_id == flow.filing_id
        and r.instrument_id == flow.instrument_id
        and r.canonical_fact in ("net_income", "operating_cash_flow")
        and r.period_end == flow.period_start - timedelta(days=1)
    ]
    pair = {r.canonical_fact: r for r in prior}
    if (
        len(prior) != 2
        or len(pair) != 2
        or any(
            r.evidence_ref_id != ref.id
            or r.revision != ref.revision
            or r.accession_number != flow.accession_number
            or r.form != flow.form
            or r.accepted_at != flow.accepted_at
            or r.filed_at != flow.filed_at
            or r.fiscal_period != "FY"
            or r.unit != "USD"
            or r.period_start is None
            or not 330 <= (r.period_end - r.period_start).days <= 380
            for r in prior
        )
    ):
        return current
    previous_flow, previous_income = pair["operating_cash_flow"], pair["net_income"]
    if previous_flow.period_start != previous_income.period_start:
        return current
    previous = _period_adjustments(rows, previous_flow, previous_income, _COMPARATIVE_DIRECTIONS)
    if previous:
        current["prior_year"] = previous
        with localcontext() as ctx:
            ctx.prec = 50
            current["year_over_year_usd"] = {
                label: format(Decimal(str(current[key])) - Decimal(str(previous[key])), "f")
                for label, key in (
                    ("net_income", "net_income_usd"),
                    ("adjustments", "total_adjustments_usd"),
                    ("unexplained", "unexplained_usd"),
                    ("operating_cash_flow", "operating_cash_flow_usd"),
                )
            }
    return current


def _period_adjustments(
    rows: list[tuple[str, str, str, dict[str, object]]],
    flow: FinancialFactRecord,
    income: FinancialFactRecord,
    directions: dict[str, int],
) -> dict[str, object] | None:
    if flow.period_start is None:
        return None
    totals = {
        "NetIncomeLoss": income.value,
        "NetCashProvidedByUsedInOperatingActivities": flow.value,
    }
    values: dict[str, Decimal] = {}
    for taxonomy, tag, unit, entry in rows:
        if taxonomy != "us-gaap" or tag not in totals and tag not in directions:
            continue
        if (entry.get("start"), entry.get("end")) != (
            flow.period_start.isoformat(),
            flow.period_end.isoformat(),
        ):
            continue
        if (
            unit != "USD"
            or tag in values
            or entry.get("form") != flow.form
            or entry.get("filed") != flow.filed_at.date().isoformat()
        ):
            return None
        try:
            values[tag] = Decimal(str(entry.get("val")))
        except InvalidOperation:
            return None
    if any(
        values.get(tag) != value for tag, value in totals.items()
    ) or not sec_fact_values_fit_storage(values.values()):
        return None
    if directions is _COMPARATIVE_DIRECTIONS:
        # An aggregate and a potentially overlapping subtotal cannot be added.
        if (
            "IncreaseDecreaseInOtherOperatingAssets" in values
            and "IncreaseDecreaseInPrepaidDeferredExpenseAndOtherAssets" in values
        ) or (
            "IncreaseDecreaseInOtherOperatingLiabilities" in values
            and (
                "IncreaseDecreaseInAccruedLiabilitiesAndOtherOperatingLiabilities" in values
                or "IncreaseDecreaseInOtherNoncurrentLiabilities" in values
            )
        ):
            return None
    with localcontext() as ctx:
        ctx.prec = 50
        adjustments = {
            tag: {
                "reported_usd": format(values[tag], "f"),
                "adjustment_usd": format(values[tag] * direction, "f"),
            }
            for tag, direction in directions.items()
            if tag in values
        }
        if not adjustments:
            return None
        total = sum(Decimal(item["adjustment_usd"]) for item in adjustments.values())
        remaining = flow.value - income.value - total
    result: dict[str, object] = {
        "basis": "Indirect method, same SEC filing and period. Positive adds to net income. "
        "Zero residual establishes arithmetic agreement only, not completeness or cause.",
        "adjustments": adjustments,
        "total_adjustments_usd": format(total, "f"),
        "unexplained_usd": format(remaining, "f"),
    }
    if directions is _COMPARATIVE_DIRECTIONS:
        result.update(
            period_start=flow.period_start.isoformat(),
            period_end=flow.period_end.isoformat(),
            net_income_usd=format(income.value, "f"),
            operating_cash_flow_usd=format(flow.value, "f"),
        )
    return result
