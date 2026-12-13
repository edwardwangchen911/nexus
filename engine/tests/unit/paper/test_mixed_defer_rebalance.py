"""Offline proposal-to-risk probe. Stop before any Paper batch is written."""

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.paper import service, target_service
from nexus.paper.agent_decision_store import PersistedPortfolioProposal, _target_priority
from nexus.paper.portfolio_proposal import canonical_portfolio_target_content_hash
from nexus.risk.models import RiskMarketSnapshot
from nexus.risk.policy import RiskPolicy
from unit.paper.test_portfolio_proposal import baseline, build, intent
from unit.risk.test_evaluate import HEALTH_ID as B
from unit.risk.test_evaluate import TECH_ID as A
from unit.risk.test_evaluate import _market, _position, _projection


def _bound_market(required):
    market = _market(
        tuple((key, Decimal(100), "technology" if key == A else "health") for key in required)
    )
    data = market.model_dump()
    data["query_proofs"] = [
        dict(
            proof.model_dump(),
            required_instrument_ids=(key,),
            authority_id=UUID(int=100 * key.int + index),
        )
        for key in required
        for index, proof in enumerate(market.query_proofs)
    ]
    return RiskMarketSnapshot.model_validate(data)


async def _evaluations(monkeypatch, proposal, quantity, *, prior_exit_ids=frozenset()):
    """Supply in-memory readbacks and capture the actual pre-persistence risk results."""
    positions = (_position(A, quantity=Decimal(quantity), close=Decimal(100)),) if quantity else ()
    projection = _projection(available_cash=Decimal(10000 - quantity * 100), positions=positions)
    market = _bound_market(sorted(set(proposal.weights) | {row.instrument_id for row in positions}))
    decision = SimpleNamespace(
        id=UUID(int=71),
        strategy_version=proposal.schema_version,
        agent_paper_cycle_id=UUID(int=72),
        account_id=projection.account_id,
        portfolio_id=projection.portfolio_id,
        decision_session=market.decision_session,
        decision_time=market.decision_time,
        execution_session=market.execution_session,
        source_policy_id=market.source_policy_id,
        execution_source_policy_id=UUID(int=73),
        calendar_authority_id=market.calendar_authority_id,
        universe_snapshot_id=market.universe_snapshot_id,
        quality_report_id=market.quality_report_id,
        portfolio_projection_hash=projection.projection_hash,
        authority_hash=proposal.synthesis.input_hash,
        decision_hash=proposal.decision_hash,
        cash_weight=proposal.cash_weight,
    )
    stored = PersistedPortfolioProposal(
        decision.id, decision.account_id, decision.agent_paper_cycle_id, proposal, prior_exit_ids
    )
    target = SimpleNamespace(
        id=UUID(int=74),
        previous_target_version_id=proposal.baseline.target_version_id,
        target_content_hash=canonical_portfolio_target_content_hash(proposal),
    )
    rows = [
        SimpleNamespace(
            instrument_id=key,
            target_weight=weight,
            exit=weight == 0,
            strategy_priority=_target_priority(proposal, key),
            reason=proposal.reasons[key],
        )
        for key, weight in proposal.weights.items()
    ]
    session = SimpleNamespace(
        get=AsyncMock(return_value=decision),
        scalar=AsyncMock(side_effect=[None, target, target.id]),
        scalars=AsyncMock(return_value=rows),
    )
    for name, result in (
        ("_lock_account_graph", (SimpleNamespace(portfolio_id=projection.portfolio_id), {})),
        ("load_paper_order_batch_result", None),
        ("load_portfolio_proposal", stored),
        ("require_agent_source_policies", None),
        ("_claim_idempotency", (object(), True)),
        ("load_paper_projection", projection),
        ("load_risk_market_snapshot", market),
        ("_load_policy", (UUID(int=75), RiskPolicy.v1())),
    ):
        monkeypatch.setattr(service, name, AsyncMock(return_value=result))
    monkeypatch.setattr(target_service, "load_risk_remainder_coverage", AsyncMock(return_value={}))
    capture = AsyncMock(return_value=None)
    monkeypatch.setattr(service, "_persist_new_batch", capture)
    await service._create_target_aware_paper_order_batch(
        session,
        account_id=decision.account_id,
        strategy_decision_id=decision.id,
        target_version_id=target.id,
        idempotency_key="offline-mixed-defer",
        request_time=market.decision_time,
    )
    # The complete evidence scope includes every researched candidate, even if
    # it is not an executable target, and every position used for exposure.
    assert set(service.load_risk_market_snapshot.await_args.kwargs["required_instrument_ids"]) == (
        set(proposal.weights) | {row.instrument_id for row in positions}
    )
    capture.assert_awaited_once()
    return [
        (item.instrument_id, item.side, item.desired_quantity, item.approved_quantity)
        for item in capture.await_args.kwargs["evaluations"]
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("quantity", [0, 3])
async def test_defer_without_prior_target_cannot_introduce_an_exit(monkeypatch, quantity):
    # The active portfolio has never assigned A a target. A holding alone is not an exit.
    base = baseline({}, "1")
    include = (B, "include", "tactical", 1)
    independent = build(base, intent(include))
    mixed = build(base, intent((A, "defer", "none", None), include))
    assert canonical_portfolio_target_content_hash(
        mixed
    ) == canonical_portfolio_target_content_hash(independent)
    expected = await _evaluations(monkeypatch, independent, quantity)
    assert expected == [(B, "buy", Decimal(5), Decimal(5))]
    assert await _evaluations(monkeypatch, mixed, quantity) == expected


@pytest.mark.asyncio
async def test_blocked_include_without_prior_target_cannot_introduce_an_exit(monkeypatch):
    # B consumes the entire turnover allowance. Declining to add A cannot authorize selling A.
    base = baseline({}, "1")
    include = (B, "include", "core", 1)
    independent = build(base, intent(include))
    mixed = build(base, intent((A, "include", "tactical", 2), include))
    assert mixed.reasons[A] == "TURNOVER_LIMIT"
    expected = await _evaluations(monkeypatch, independent, 3)
    assert expected == [(B, "buy", Decimal(10), Decimal(10))]
    assert await _evaluations(monkeypatch, mixed, 3) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(("action", "role"), [("exit", "none"), ("reduce", "core")])
async def test_explicit_zero_target_keeps_the_sale_of_remaining_shares(monkeypatch, action, role):
    base = baseline({A: Decimal("0.05")}, "0.95")
    mixed = build(base, intent((A, action, role, None), (B, "include", "tactical", 1)))
    assert mixed.weights[A] == 0
    assert mixed.reasons[A] == action.upper()
    assert await _evaluations(monkeypatch, mixed, 3) == [
        (A, "sell", Decimal(3), Decimal(3)),
        (B, "buy", Decimal(5), Decimal(5)),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(("quantity", "side"), [(7, "buy"), (10, None), (13, "sell")])
async def test_positive_target_rebalances_only_to_its_prior_weight(monkeypatch, quantity, side):
    base = baseline({A: Decimal("0.10")}, "0.90")
    include = (B, "include", "tactical", 1)
    independent = build(base, intent(include))
    mixed = build(base, intent((A, "defer", "none", None), include))
    assert independent.reasons[A] == "INHERITED_TARGET"
    assert mixed.reasons[A] == "DEFER"
    expected = [(B, "buy", Decimal(5), Decimal(5))]
    if side:
        expected.insert(0, (A, side, Decimal(3), Decimal(3)))
    assert await _evaluations(monkeypatch, independent, quantity) == expected
    assert await _evaluations(monkeypatch, mixed, quantity) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("origin", ["defer", "exit", "reduce"])
async def test_same_zero_row_keeps_only_proven_exit_authority_across_versions(monkeypatch, origin):
    prior = baseline({}, "1") if origin == "defer" else baseline({A: Decimal("0.05")}, "0.95")
    first = build(prior, intent((A, origin, "core" if origin == "reduce" else "none", None)))
    assert first.weights[A] == 0
    stored = PersistedPortfolioProposal(UUID(int=1), UUID(int=2), UUID(int=3), first)
    # The next two versions respectively omit A and defer it. Neither can turn
    # a display-only zero into a liquidation, or erase a verified exit.
    second = build(baseline(first.weights, "1"), intent((B, "include", "tactical", 1)))
    assert second.reasons[A] == "INHERITED_TARGET"
    inherited = PersistedPortfolioProposal(
        UUID(int=4), stored.account_id, UUID(int=5), second, stored.exit_ids
    )
    third = build(baseline(second.weights, "0.95"), intent((A, "defer", "none", None)))
    assert third.reasons[A] == "DEFER"
    expected = [(B, "buy", Decimal(5), Decimal(5))]
    if origin != "defer":
        expected.insert(0, (A, "sell", Decimal(3), Decimal(3)))
    assert await _evaluations(monkeypatch, third, 3, prior_exit_ids=inherited.exit_ids) == expected
