"""Distinct model identity must survive compact selection and terminal accounting."""

import json
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from nexus.agents.platform_portfolio import compile_request
from nexus.agents.platform_pricing import (
    ASTRA_MODEL,
    OFFICIAL_PRICE_URL,
    SOL_MODEL,
    sol_price_record,
)
from nexus.agents.platform_profile import sol_business_model_fields, sol_business_model_matches
from nexus.agents.platform_schema import COMPACT_PLATFORM_UNITS_VERSION
from nexus.agents.platform_usage import platform_reservation_usd
from nexus.agents.portfolio_responses import _observe_terminal
from nexus.agents.responses_stream import ResponsesStreamFacts
from unit.agents.test_http_stage_lifecycle import terminal
from unit.agents.test_platform_usage import usage
from unit.agents.test_sol_pricing import sol_price
from unit.agents.test_sol_pricing import sol_price_record as old_price


def astra():
    return old_price() | dict(
        model_id=ASTRA_MODEL,
        schema_version="platform-astra-pricing-v1",
        source_url=OFFICIAL_PRICE_URL,
        ordinary_input_usd_per_million="8",
        cache_read_usd_per_million="0.4",
        cache_write_30m_usd_per_million="10",
        output_usd_per_million="40",
    )


@pytest.mark.parametrize(
    "key",
    [
        "model_id",
        "schema_version",
        "source_url",
        "ordinary_input_usd_per_million",
        "cache_read_usd_per_million",
        "cache_write_30m_usd_per_million",
        "output_usd_per_million",
    ],
)
def test_astra_rejects_sol_fields_and_tampered_copies(key):
    record = sol_price_record(astra())
    with pytest.raises(ValueError, match="PLATFORM_PRICE_RECORD_INVALID"):
        sol_price_record(record.model_copy(update={key: old_price()[key]}))


def test_astra_requires_compact_output_and_its_own_wire_and_cost():
    price = sol_price_record(astra())
    assert price.version.startswith("platform-astra-price-v1-")
    with pytest.raises(ValueError):
        sol_business_model_fields(price)
    model = SimpleNamespace(
        **sol_business_model_fields(price, units_version=COMPACT_PLATFORM_UNITS_VERSION)
    )
    assert sol_business_model_matches(model)
    wire = compile_request(
        model, dict(instructions="test", input_hash="a" * 64, frozen_input={"a": 1})
    )
    assert json.loads(wire)["model"] == ASTRA_MODEL
    model.model_id = SOL_MODEL
    assert not sol_business_model_matches(model)
    single = platform_reservation_usd((272000,) * 3, 8192, price_record=price)
    assert single * 5 == Decimal("42.43840") < Decimal("43") < single * 6
    assert sol_price(record=price, model=ASTRA_MODEL).exact_cost_usd == Decimal("0.1196")
    assert sol_price(record=price).exact_cost_usd is None
    assert sol_price(model=ASTRA_MODEL).exact_cost_usd is None


@pytest.mark.parametrize("model", [SOL_MODEL, ASTRA_MODEL])
def test_portfolio_terminal_uses_only_the_frozen_price(model):
    event = terminal()
    value = event["response"]
    value.update(model=model, service_tier="default", usage=usage())
    facts = ResponsesStreamFacts()
    facts.observe(event)
    result = _observe_terminal(value, facts, sol_price_record(astra()), run_id=uuid4())
    assert result.evidence["model"] == (model if model == ASTRA_MODEL else None)
    assert (result.usage is not None) == (model == ASTRA_MODEL)
