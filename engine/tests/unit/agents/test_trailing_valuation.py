"""Deterministic trailing valuation from frozen Agent paper inputs."""

from copy import deepcopy

import pytest
from nexus.agents import codex_sdk


def _security_snapshot() -> dict[str, object]:
    return {
        "status": "ok",
        "items": [
            {
                "evidence_ref_id": "00000000-0000-4000-8000-000000000008",
                "source": "nexus_agent_paper_context",
                "agent_paper_context": {
                    "decision_time": "2026-09-15T17:05:34.420570Z",
                    "decision_quote": {
                        "source": "schwab",
                        "feed": "l1",
                        "delivery_mode": "real_time",
                        "delayed": False,
                        "bid": "329.560000000000",
                        "ask": "329.590000000000",
                        "observed_at": "2026-09-15T17:05:33.351000Z",
                        "available_at": "2026-09-15T17:05:34.300722Z",
                    },
                },
            }
        ],
    }


def _eps_fact(
    value: str,
    start: str,
    end: str,
    *,
    evidence_ref_id: str,
) -> dict[str, object]:
    return {
        "evidence_ref_id": evidence_ref_id,
        "fact": "diluted_eps",
        "raw_taxonomy": "us-gaap",
        "raw_tag": "EarningsPerShareDiluted",
        "value": value,
        "unit": "USD/shares",
        "period_start": start,
        "period_end": end,
        "period_kind": "duration",
        "accepted_at": "2026-07-31T10:01:02Z",
        "revision": "0000320193-26-000020@2026-07-31T10:01:02+00:00",
    }


def _financial_facts() -> dict[str, object]:
    annual_ref = "00000000-0000-4000-8000-000000000001"
    quarter_ref = "00000000-0000-4000-8000-000000000002"
    return {
        "status": "ok",
        "items": [
            _eps_fact("7.46", "2024-09-29", "2025-09-27", evidence_ref_id=annual_ref),
            _eps_fact("5.62", "2024-09-29", "2025-06-28", evidence_ref_id=quarter_ref),
            _eps_fact("6.88", "2025-09-28", "2026-06-27", evidence_ref_id=quarter_ref),
            _eps_fact("2.02", "2026-03-29", "2026-06-27", evidence_ref_id=quarter_ref),
        ],
    }


def test_trailing_valuation_uses_frozen_schwab_midpoint_and_aligned_eps() -> None:
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), _financial_facts())

    assert result == {
        "schema_version": "agent_trailing_valuation_v1",
        "status": "available",
        "reason": None,
        "price": {
            "basis": "schwab_l1_bid_ask_midpoint",
            "bid": "329.560000000000",
            "ask": "329.590000000000",
            "midpoint": "329.575000000000",
            "observed_at": "2026-09-15T17:05:33.351000Z",
            "evidence_ref_id": "00000000-0000-4000-8000-000000000008",
        },
        "ttm_eps": {
            "formula": "annual_fy_minus_prior_ytd_plus_current_ytd",
            "value": "8.720000000000",
            "unit": "USD/shares",
            "components": [
                {
                    "kind": "annual_fy",
                    "value": "7.46",
                    "period_start": "2024-09-29",
                    "period_end": "2025-09-27",
                    "evidence_ref_id": "00000000-0000-4000-8000-000000000001",
                },
                {
                    "kind": "prior_ytd",
                    "value": "5.62",
                    "period_start": "2024-09-29",
                    "period_end": "2025-06-28",
                    "evidence_ref_id": "00000000-0000-4000-8000-000000000002",
                },
                {
                    "kind": "current_ytd",
                    "value": "6.88",
                    "period_start": "2025-09-28",
                    "period_end": "2026-06-27",
                    "evidence_ref_id": "00000000-0000-4000-8000-000000000002",
                },
            ],
        },
        "metrics": {"trailing_pe": "37.795298165138"},
    }


def test_trailing_valuation_allows_negative_period_component_when_ttm_is_positive() -> None:
    facts = _financial_facts()
    facts["items"][2]["value"] = "-1.00"  # type: ignore[index]

    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)

    assert result["status"] == "available"
    assert result["ttm_eps"]["value"] == "0.840000000000"  # type: ignore[index]


@pytest.mark.parametrize(
    ("prior_end", "current_end"),
    [("2025-04-27", "2026-04-26"), ("2025-07-27", "2026-07-26")],
)
def test_trailing_valuation_accepts_aligned_first_quarter_and_half_year(
    prior_end: str, current_end: str
) -> None:
    facts = {
        "status": "ok",
        "items": [
            _eps_fact("7.46", "2025-01-27", "2026-01-25", evidence_ref_id="annual"),
            _eps_fact("5.62", "2025-01-27", prior_end, evidence_ref_id="interim"),
            _eps_fact("6.88", "2026-01-26", current_end, evidence_ref_id="interim"),
            # A standalone quarter must not substitute for fiscal-year-to-date EPS.
            _eps_fact("2.02", "2025-04-28", "2025-07-27", evidence_ref_id="interim"),
        ],
    }

    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)

    assert result["status"] == "available"
    assert result["ttm_eps"]["value"] == "8.720000000000"  # type: ignore[index]


def test_trailing_valuation_rejects_unequal_ytd_lengths_despite_annual_end_spacing() -> None:
    facts = _financial_facts()
    # Both fit the old nine-month range and end dates are one year apart,
    # but one begins 14 days late and is not a comparable cumulative period.
    facts["items"][2]["period_start"] = "2025-10-12"  # type: ignore[index]
    facts["items"][0]["period_end"] = "2025-10-11"  # type: ignore[index]

    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)

    assert result["status"] == "unavailable"
    assert result["reason"] == "aligned_diluted_eps_unavailable"


@pytest.mark.parametrize("mutation", ["annual_missing", "quarter_only", "duplicate", "unit"])
def test_half_year_valuation_preserves_component_authority(mutation: str) -> None:
    items = [
        _eps_fact("7.46", "2025-01-27", "2026-01-25", evidence_ref_id="annual"),
        _eps_fact("5.62", "2025-01-27", "2025-07-27", evidence_ref_id="interim"),
        _eps_fact("6.88", "2026-01-26", "2026-07-26", evidence_ref_id="interim"),
    ]
    if mutation == "annual_missing":
        items.pop(0)
    elif mutation == "quarter_only":
        items[1]["period_start"] = "2025-04-28"
        items[2]["period_start"] = "2026-04-27"
    elif mutation == "duplicate":
        items.append(deepcopy(items[2]))
    else:
        items[2]["unit"] = "shares"

    result = codex_sdk.derive_trailing_valuation(
        _security_snapshot(), {"status": "ok", "items": items}
    )

    assert result["status"] == "unavailable"
    assert result["reason"] == "aligned_diluted_eps_unavailable"


def _multiple_interim_facts() -> dict[str, object]:
    return {
        "status": "ok",
        "items": [
            _eps_fact("7.46", "2024-11-04", "2025-11-02", evidence_ref_id="annual"),
            _eps_fact("3.00", "2024-11-04", "2025-05-04", evidence_ref_id="half"),
            _eps_fact("4.00", "2025-11-03", "2026-05-03", evidence_ref_id="half"),
            _eps_fact("5.62", "2024-11-04", "2025-08-03", evidence_ref_id="nine"),
            _eps_fact("6.88", "2025-11-03", "2026-08-02", evidence_ref_id="nine"),
        ],
    }


def test_trailing_valuation_selects_latest_period_independent_of_item_order() -> None:
    facts = _multiple_interim_facts()
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    facts["items"].reverse()  # type: ignore[attr-defined]
    assert codex_sdk.derive_trailing_valuation(_security_snapshot(), facts) == result
    assert result["status"] == "available"
    assert result["ttm_eps"]["value"] == "8.720000000000"  # type: ignore[index]
    assert result["ttm_eps"]["components"][2]["period_end"] == "2026-08-02"  # type: ignore[index]


@pytest.mark.parametrize("mutation", ["prior_missing", "latest_conflict"])
def test_trailing_valuation_does_not_fall_back_from_incomplete_or_conflicting_latest(
    mutation: str,
) -> None:
    facts = _multiple_interim_facts()
    if mutation == "prior_missing":
        facts["items"].pop(3)  # type: ignore[attr-defined]
    else:
        duplicate = deepcopy(facts["items"][4])  # type: ignore[index]
        duplicate["value"] = "7.00"
        facts["items"].append(duplicate)  # type: ignore[attr-defined]
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    assert result["status"] == "unavailable"
    assert result["reason"] == "aligned_diluted_eps_unavailable"


@pytest.mark.parametrize(
    ("mutation", "reason"),
    [
        ("delayed_quote", "decision_quote_unavailable"),
        ("cross_source_ytd", "aligned_diluted_eps_unavailable"),
        ("unit_mismatch", "aligned_diluted_eps_unavailable"),
    ],
)
def test_trailing_valuation_fails_closed_for_unqualified_components(
    mutation: str, reason: str
) -> None:
    security = _security_snapshot()
    facts = _financial_facts()
    if mutation == "delayed_quote":
        security["items"][0]["agent_paper_context"]["decision_quote"]["delayed"] = True  # type: ignore[index]
    elif mutation == "cross_source_ytd":
        facts["items"][2]["evidence_ref_id"] = (  # type: ignore[index]
            "00000000-0000-4000-8000-000000000003"
        )
    else:
        facts["items"][2]["unit"] = "shares"  # type: ignore[index]

    original_security = deepcopy(security)
    original_facts = deepcopy(facts)
    result = codex_sdk.derive_trailing_valuation(security, facts)

    assert result == {
        "schema_version": "agent_trailing_valuation_v1",
        "status": "unavailable",
        "reason": reason,
    }
    assert security == original_security
    assert facts == original_facts


def test_trailing_valuation_does_not_qualify_eps_pending_amendment_review():
    facts = _financial_facts()
    facts["items"][0]["amendment_review_status"] = "unverified"
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    assert result["status"] == "unavailable"
    assert result["reason"] == "sec_amendment_accounting_review_unverified"


def _reviewed_facts() -> dict:
    facts = _financial_facts()
    facts["accounting_review_contract"] = "as_disclosed_eps_v1"
    for row in facts["items"]:
        row["amendment_review_status"] = "as_disclosed_not_replaced"
        row["accounting_review_evidence_ref_ids"] = ["00000000-0000-4000-8000-000000000009"]
        row["amendment_evidence_ref_ids"] = ["00000000-0000-4000-8000-000000000010"]
    return facts


@pytest.mark.parametrize("currency", ["EUR", "", None])
def test_valuation_rejects_non_usd_or_unknown_paper_quote_currency(currency):
    security = _security_snapshot()
    security["items"][0]["agent_paper_context"]["decision_quote"]["currency"] = currency
    result = codex_sdk.derive_trailing_valuation(security, _financial_facts())
    assert result["reason"] == "decision_quote_unavailable"


def test_monitor_valuation_still_requires_explicit_usd_quote():
    security = _security_snapshot()
    item = security["items"][0]
    security["purpose"] = "monitor_increment_v2"
    item["source"] = "nexus_monitor_increment_v2"
    item["monitor_context"] = item.pop("agent_paper_context")
    quote = item["monitor_context"]["decision_quote"]
    quote.update(evidence_status="verified", price_basis="unadjusted_bid_ask_midpoint")
    facts = _financial_facts()
    assert (
        codex_sdk.derive_trailing_valuation(security, facts)["reason"]
        == "decision_quote_unavailable"
    )
    quote["currency"] = "USD"
    assert codex_sdk.derive_trailing_valuation(security, facts)["status"] == "available"


@pytest.mark.parametrize("unit", ["EUR/shares", "USD", "shares", "unknown"])
def test_matching_units_alone_do_not_establish_usd_per_share(unit):
    facts = _reviewed_facts()
    for row in facts["items"]:
        row["unit"] = unit
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    assert result["reason"] == "aligned_diluted_eps_unavailable"


@pytest.mark.parametrize("unit", [None, "", "EUR/shares"])
def test_latest_eps_with_unknown_or_wrong_unit_cannot_fall_back_to_older_period(unit):
    facts = _multiple_interim_facts()
    latest = facts["items"][-1]
    if unit is None:
        latest.pop("unit")
    else:
        latest["unit"] = unit
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    assert result["reason"] == "aligned_diluted_eps_unavailable"


@pytest.mark.parametrize("component", [0, 1, 2], ids=["annual", "prior_ytd", "current_ytd"])
def test_conflicting_eps_from_another_filing_blocks_even_without_its_own_pair(component):
    facts = _reviewed_facts()
    other = {
        **facts["items"][component],
        "value": "9.00",
        "evidence_ref_id": "another-filing",
        "revision": "another-revision",
        "amendment_review_status": "conflict",
    }
    facts["items"].append(other)
    for _ in range(2):
        result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
        assert result["reason"] == "aligned_diluted_eps_unavailable"
        facts["items"].reverse()


def test_other_metrics_and_equal_eps_in_another_filing_preserve_selected_components():
    facts = _reviewed_facts()
    expected = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    assert expected["status"] == "available"
    other = {
        **facts["items"][2],
        "evidence_ref_id": "another-filing",
        "revision": "another-revision",
        "amendment_review_status": "unverified",
    }
    facts["items"].extend(
        [
            {**other, "value": "6.8800"},
            {
                **other,
                "fact": "net_income",
                "raw_tag": "NetIncomeLoss",
                "unit": "USD",
                "value": "9",
            },
        ]
    )
    assert codex_sdk.derive_trailing_valuation(_security_snapshot(), facts) == expected


def test_scoped_review_consumes_only_selected_eps_and_labels_narrow_basis():
    facts = _reviewed_facts()
    # The standalone quarter is not one of the three cumulative components.
    facts["items"][3]["amendment_review_status"] = "unverified"
    old = _eps_fact("6.00", "2023-10-01", "2024-09-28", evidence_ref_id="older-annual")
    old["amendment_review_status"] = "unverified"
    facts["items"].append(old)
    original = deepcopy(facts)
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    assert result["status"] == "available"
    assert result["ttm_eps"]["value"] == "8.720000000000"
    assert result["metrics"]["trailing_pe"] == "37.795298165138"
    assert result["accounting_basis"] == "historical_as_disclosed"
    assert result["accounting_limitations"]
    assert facts == original


@pytest.mark.parametrize("component", [0, 1, 2])
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("amendment_review_status", "unverified"),
        ("amendment_review_status", "conflict"),
        ("amendment_review_status", "unknown"),
        ("amendment_review_status", None),
        ("accounting_review_evidence_ref_ids", []),
        ("accounting_review_evidence_ref_ids", [""]),
        ("accounting_review_evidence_ref_ids", "not-a-reference-list"),
        ("amendment_evidence_ref_ids", []),
        ("amendment_evidence_ref_ids", [None]),
        ("amendment_evidence_ref_ids", None),
    ],
)
def test_scoped_review_requires_each_selected_component_status_and_references(
    component, field, value
):
    facts = _reviewed_facts()
    if value is None:
        facts["items"][component].pop(field)
    else:
        facts["items"][component][field] = value
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    assert result == {
        "schema_version": "agent_trailing_valuation_v1",
        "status": "unavailable",
        "reason": "sec_amendment_accounting_review_unverified",
    }


def test_scoped_review_never_falls_back_to_reviewed_older_reporting_period():
    facts = _multiple_interim_facts()
    facts["accounting_review_contract"] = "as_disclosed_eps_v1"
    for row in facts["items"]:
        row.update(
            amendment_review_status="as_disclosed_not_replaced",
            accounting_review_evidence_ref_ids=["review"],
            amendment_evidence_ref_ids=["amendment"],
        )
    facts["items"][4]["amendment_review_status"] = "unverified"
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    assert result["status"] == "unavailable"
    assert result["reason"] == "sec_amendment_accounting_review_unverified"


def test_scoped_review_keeps_conflicting_latest_fact_in_period_selection():
    facts = _reviewed_facts()
    conflicting = deepcopy(facts["items"][2])
    conflicting["value"] = "9.00"
    conflicting["amendment_review_status"] = "conflict"
    facts["items"].append(conflicting)
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    assert result["status"] == "unavailable"
    assert result["reason"] == "aligned_diluted_eps_unavailable"


def test_scoped_review_without_opt_in_preserves_legacy_all_eps_gate():
    facts = _reviewed_facts()
    facts.pop("accounting_review_contract")
    facts["items"][3]["amendment_review_status"] = "unverified"
    result = codex_sdk.derive_trailing_valuation(_security_snapshot(), facts)
    assert result == {
        "schema_version": "agent_trailing_valuation_v1",
        "status": "unavailable",
        "reason": "sec_amendment_accounting_review_unverified",
    }


@pytest.mark.parametrize("mutation", ["missing", "delayed", "crossed"])
def test_scoped_review_preserves_decision_quote_gate(mutation):
    security = _security_snapshot()
    quote = security["items"][0]["agent_paper_context"]["decision_quote"]
    if mutation == "missing":
        security["items"] = []
    elif mutation == "delayed":
        quote["delayed"] = True
    else:
        quote["bid"] = "400"
    result = codex_sdk.derive_trailing_valuation(security, _reviewed_facts())
    assert result == {
        "schema_version": "agent_trailing_valuation_v1",
        "status": "unavailable",
        "reason": "decision_quote_unavailable",
    }
