"""Cash-flow components remain as disclosed, never a guessed signed bridge."""

import json
from copy import deepcopy
from decimal import Decimal

import pytest
from nexus.providers.sec import normalize_company_facts
from unit.providers.test_sec import ACCESSION, ARCHIVED_ACCESSION, FIXTURES, _evidence, _identity

FIELDS = [
    ("DepreciationDepletionAndAmortization", "depreciation_depletion_amortization"),
    ("ShareBasedCompensation", "share_based_compensation"),
    ("DeferredIncomeTaxExpenseBenefit", "deferred_income_tax_expense_benefit"),
    ("GainLossOnInvestments", "investment_gain_loss"),
    ("OtherNoncashIncomeExpense", "other_noncash_income_expense"),
    ("IncreaseDecreaseInAccountsReceivable", "cash_flow_change_accounts_receivable"),
    ("IncreaseDecreaseInInventories", "cash_flow_change_inventories"),
    ("IncreaseDecreaseInAccountsPayable", "cash_flow_change_accounts_payable"),
    (
        "IncreaseDecreaseInAccruedLiabilitiesAndOtherOperatingLiabilities",
        "cash_flow_change_accrued_operating_liabilities",
    ),
    (
        "IncreaseDecreaseInPrepaidDeferredExpenseAndOtherAssets",
        "cash_flow_change_prepaid_other_assets",
    ),
    (
        "IncreaseDecreaseInOtherNoncurrentLiabilities",
        "cash_flow_change_other_noncurrent_liabilities",
    ),
]


@pytest.mark.parametrize("tag,canonical", FIELDS)
def test_cash_flow_component_preserves_raw_basis_and_signed_value(tag, canonical):
    body = json.loads((FIXTURES / "companyfacts.json").read_bytes())
    original = deepcopy(body["facts"]["us-gaap"]["Revenues"])
    for row in original["units"]["USD"]:
        row["val"] = -123
    body["facts"]["us-gaap"][tag] = original
    facts = normalize_company_facts(
        json.dumps(body).encode(),
        (
            (FIXTURES / "submissions.json").read_bytes(),
            (FIXTURES / "submissions-001.json").read_bytes(),
        ),
        instrument=_identity(),
        evidence_by_accession={
            ACCESSION: _evidence(),
            ARCHIVED_ACCESSION: _evidence(ARCHIVED_ACCESSION),
        },
    )
    found = [f for f in facts if f.canonical_fact == canonical]
    assert len(found) == 2
    assert all(
        f.raw_taxonomy == "us-gaap"
        and f.raw_tag == tag
        and f.value == Decimal("-123")
        and f.unit == "USD"
        and f.period_kind == "duration"
        and f.period_start is not None
        for f in found
    )
    assert len([f for f in facts if f.canonical_fact == "revenue"]) == 2


def test_indirect_adjustments_only_from_same_unambiguous_filing_and_period():
    from datetime import UTC, date, datetime
    from hashlib import sha256
    from types import SimpleNamespace

    from nexus.providers.sec import SecNormalizationError
    from nexus.research.sec_fact_projection import cash_flow_adjustments

    stamp = datetime(2026, 8, 26, tzinfo=UTC)
    both = dict(
        accession_number=ACCESSION,
        form="10-Q",
        accepted_at=stamp,
        filed_at=stamp,
        revision="same",
        filing_id=1,
        instrument_id=2,
        evidence_ref_id=3,
        period_start=date(2026, 1, 26),
        period_end=date(2026, 7, 26),
        unit="USD",
    )
    income = SimpleNamespace(**both, value=Decimal("100"))
    flow = SimpleNamespace(**both, value=Decimal("84"))

    def row(tag, value, start="2026-01-26", unit="USD"):
        return dict(
            taxonomy="us-gaap",
            tag=tag,
            unit=unit,
            fact=dict(
                accn=ACCESSION,
                start=start,
                end="2026-07-26",
                form="10-Q",
                filed="2026-08-26",
                val=value,
            ),
        )

    gain = "UnrealizedGainLossOnDerivatives"
    facts = [
        row("NetIncomeLoss", 100),
        row("NetCashProvidedByUsedInOperatingActivities", 84),
        row("IncreaseDecreaseInAccountsReceivable", 23),
        row("OtherNoncashIncomeExpense", -2),
        row(gain, 120, start="2026-04-01"),
    ]

    def project(*extra, tamper=False):
        raw = json.dumps(
            dict(
                accession=ACCESSION,
                form="10-Q",
                accepted_at=stamp.isoformat(),
                facts=facts + list(extra),
            )
        ).encode()
        ref = SimpleNamespace(
            source="sec",
            provider_object_id=ACCESSION,
            location="archive",
            available_at=stamp,
            content_hash=sha256(raw).hexdigest(),
            byte_length=len(raw),
            id=3,
            revision="same",
        )
        return cash_flow_adjustments(raw[::-1] if tamper else raw, ref, flow, income)

    assert project()["unexplained_usd"] == "5"
    result = project(row(gain, -5))
    assert result["adjustments"][gain] == dict(reported_usd="-5", adjustment_usd="5")
    assert result["unexplained_usd"] == "0" and result["total_adjustments_usd"] == "-16"
    assert project(row(gain, -5, unit="EUR")) is None
    assert project(row(gain, -5), row(gain, -4)) is None
    with pytest.raises(SecNormalizationError):
        project(tamper=True)
    income.revision = "different"
    assert project(row(gain, -5)) is None


def test_annual_reconciliation_uses_only_adjacent_same_filing_and_preserves_legacy():
    from datetime import UTC, date, datetime
    from hashlib import sha256
    from types import SimpleNamespace

    from nexus.research.sec_fact_projection import cash_flow_adjustments

    stamp = datetime(2026, 11, 3, tzinfo=UTC)
    common = dict(
        accession_number=ACCESSION,
        form="10-K",
        fiscal_period="FY",
        accepted_at=stamp,
        filed_at=stamp,
        revision="original",
        filing_id=1,
        instrument_id=2,
        evidence_ref_id=3,
        unit="USD",
    )
    records, facts = [], []
    for year, profit, cash, change in [(2026, 100, 111, 4), (2025, 80, 85, -2)]:
        start, end = date(year - 1, 10, 1), date(year, 9, 30)
        for name, tag, value in [
            ("operating_cash_flow", "NetCashProvidedByUsedInOperatingActivities", cash),
            ("net_income", "NetIncomeLoss", profit),
            ("", "DepreciationDepletionAndAmortization", 10),
            ("", "IncreaseDecreaseInOtherOperatingAssets", 3),
            ("", "IncreaseDecreaseInOtherReceivables", 1),
            ("", "IncreaseDecreaseInOtherOperatingLiabilities", change),
        ]:
            if name:
                records.append(
                    SimpleNamespace(
                        **common,
                        canonical_fact=name,
                        raw_tag=tag,
                        period_start=start,
                        period_end=end,
                        value=Decimal(value),
                    )
                )
            facts.append(
                dict(
                    taxonomy="us-gaap",
                    tag=tag,
                    unit="USD",
                    fact=dict(
                        accn=ACCESSION,
                        start=str(start),
                        end=str(end),
                        form="10-K",
                        filed="2026-11-03",
                        val=value,
                    ),
                )
            )

    def project(*annual):
        raw = json.dumps(
            dict(accession=ACCESSION, form="10-K", accepted_at=stamp.isoformat(), facts=facts)
        ).encode()
        ref = SimpleNamespace(
            source="sec",
            provider_object_id=ACCESSION,
            location="archive",
            available_at=stamp,
            content_hash=sha256(raw).hexdigest(),
            byte_length=len(raw),
            id=3,
            revision="original",
        )
        return cash_flow_adjustments(
            raw, ref, records[0], records[1], comparative_records=annual or None
        )

    assert project()["unexplained_usd"] == "1"
    result = project(*records)
    assert result["unexplained_usd"] == "1"  # A missing adjustment cannot be forced to zero.
    assert result["prior_year"]["unexplained_usd"] == "1"
    assert result["year_over_year_usd"]["operating_cash_flow"] == "26"
    assert result["year_over_year_usd"]["net_income"] == "20"
    assert result["year_over_year_usd"]["adjustments"] == "6"
    assert "prior_year" not in project(*records, records[2])
    records[2].filing_id = 2
    assert "prior_year" not in project(*records)
    records[2].filing_id = 1
    records[2].period_end = date(2025, 9, 29)
    assert "prior_year" not in project(*records)
    records[2].period_end = date(2025, 9, 30)
    facts.append(facts[-1])
    assert "prior_year" not in project(*records)
    facts.append(facts[3])
    assert project(*records) is None
