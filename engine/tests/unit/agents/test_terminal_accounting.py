"""A terminal proof prices its own frozen rows once, including on repeat reads."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID, uuid4

import pytest
from nexus.agents import platform_stage_accounting as fees
from nexus.agents.platform_profile import platform_model_fields, sol_business_model_fields
from nexus.agents.research_stages import proof
from nexus.agents.research_stages.protocol import ProtocolRejected, evidence_digest
from nexus.jobs.models import job_input_hash
from unit.agents.test_platform_stage_accounting import row
from unit.agents.test_sol_pricing import sol_price_record
from unit.agents.test_sol_stage_accounting import sol_row


async def read(
    monkeypatch, model, rows, cost, *, reserve=Decimal("1"), tokens=(36000, 3000), locked=None
):
    now = datetime(2026, 11, 4, tzinfo=UTC)
    expires = now + timedelta(minutes=1)
    run_id, scope, instrument = UUID(int=1), uuid4(), uuid4()
    budget = SimpleNamespace(
        id=uuid4(),
        pricing_version=model.version,
        reserved_usd=reserve,
        state="reserved" if cost is None else "settled",
        settled_usd=cost,
    )
    run = SimpleNamespace(
        id=run_id,
        model_config_id=uuid4(),
        model_hash=model.config_hash,
        pricing_version=model.version,
        reserved_cost_usd=reserve,
        settled_cost_usd=cost,
        input_tokens=tokens[0],
        output_tokens=tokens[1],
        retry_count=0,
        status="completed",
        instrument_id=instrument,
        decision_time=now,
        schema_hash="schema",
        idempotency_key="key",
    )
    payload = {"run_id": str(run_id)}
    job = SimpleNamespace(
        id=uuid4(),
        job_type="agent.research.comparison",
        queue="strategy_rnd",
        schema_version="comparison-v1",
        scope_kind="instrument",
        scope_id=str(instrument),
        effective_at=now,
        priority=0,
        payload=payload,
        input_hash=job_input_hash(payload),
        max_attempts=1,
        manual_retry_count=0,
        attempt_count=1,
        retry_policy="never",
        started_at=now,
        finished_at=now,
        job_key=run.idempotency_key,
        status="succeeded",
        last_error_code=None,
    )
    binding = dict(job_id=job.id, worker_id="worker", lease_token=uuid4(), fence_token=1)
    lease = SimpleNamespace(**binding, acquired_at=now, heartbeat_at=now, expires_at=expires)
    attempt = SimpleNamespace(
        **binding,
        started_at=now,
        finished_at=now,
        attempt_no=1,
        outcome="succeeded",
        error_code=None,
    )
    terminal, auths, cleanup = MagicMock(), MagicMock(), MagicMock()
    terminal.mappings.return_value.one_or_none.return_value = {
        "job_id": job.id,
        "scope_id": scope,
        "closed_at": now,
        "work_deadline": expires,
        "evidence": rows,
        "chain_hash": evidence_digest(rows),
        "known": cost is not None,
        "observed_stages": [r["stage"] for r in rows if r["response_hash"] is not None],
    }
    auths.mappings.return_value.all.return_value = [
        dict(
            **binding,
            stage=i,
            authorized_at=now,
            attempt_no=1,
            reserved_id=budget.id,
            schema_hash=run.schema_hash,
        )
        for i in (1, 2, 3)
    ]
    cleanup.mappings.return_value = []
    session = SimpleNamespace(
        get=AsyncMock(side_effect=[run, model]),
        scalar=AsyncMock(return_value=budget),
        scalars=AsyncMock(side_effect=[[job], [lease], [attempt]]),
        execute=AsyncMock(side_effect=[terminal, auths, cleanup]),
    )
    monkeypatch.setattr(proof, "uses_current_stage_schema", AsyncMock(return_value=True))
    monkeypatch.setattr(proof, "owner", AsyncMock(return_value=(scope, "comparison")))
    monkeypatch.setattr(proof, "_selected_route_for_owner", AsyncMock(return_value={}))
    monkeypatch.setattr(proof, "stage_evidence", AsyncMock(return_value=rows))
    if locked is not None:
        from nexus.paper import recovery_history_inputs

        monkeypatch.setattr(recovery_history_inputs, "pinned_inputs_active", lambda s: True)
        monkeypatch.setattr(
            proof, "_read_model_attempts", AsyncMock(return_value=[(model, attempt)])
        )
        pairs = MagicMock()
        pairs.all.return_value = [(budget, lease)]
        stages = [
            {
                **auth,
                **evidence,
                "run_id": run_id,
                "observed_at": now,
                "frozen_binding": evidence["platform_binding"],
                "frozen_response": evidence["platform_response"],
            }
            for auth, evidence in zip(
                auths.mappings.return_value.all.return_value, rows, strict=True
            )
        ]
        cleanup.mappings.return_value = [dict(s, confirmed=True) for s in stages]
        locked(stages, now)
        auths.mappings.return_value = stages
        session.execute.side_effect = [terminal, pairs, auths, cleanup]
    result = await proof.read_terminal_proof(session, run_id=run_id, now=now)
    if locked is not None:
        calls = session.execute.await_args_list
        assert calls[2].args == (proof._STAGE_FACTS, {"runs": [run_id], "cap": 4})
        proof.stage_evidence.assert_not_awaited()
        if any(s["observed_at"] is None for s in stages):
            assert calls[-1].args[0] is proof._CLEANUP
        else:
            assert len(calls) == 3
    return result


@pytest.mark.asyncio
@pytest.mark.parametrize("sol", [False, True])
async def test_terminal_prices_each_stage_once_and_revalidates_next_read(monkeypatch, sol):
    fields = sol_business_model_fields(sol_price_record()) if sol else platform_model_fields()
    model = SimpleNamespace(**fields)
    rows = [(sol_row if sol else row)(i) for i in (1, 2, 3)]
    cost = Decimal("0.0897" if sol else "0.0969")
    price = Mock(wraps=fees.price_platform_usage)
    monkeypatch.setattr(fees, "price_platform_usage", price)
    result = await read(monkeypatch, model, rows, cost)
    assert result.known and result.budget_settled and result.evidence_hash == evidence_digest(rows)
    assert price.call_count == 3
    rows[2]["platform_binding"]["price_version"] = "wrong"
    with pytest.raises(ProtocolRejected, match="STAGED_TERMINAL_PROOF_INVALID"):
        await read(monkeypatch, model, rows, cost)
    assert price.call_count == 5


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_totals", [False, True])
async def test_unknown_fee_keeps_the_verified_prefix_and_rechecks_reserve(
    monkeypatch, missing_totals
):
    model = SimpleNamespace(**platform_model_fields())
    rows = [row(i) for i in (1, 2, 3)]
    if missing_totals:
        rows[2].update(
            verified=None,
            eligible=None,
            response_hash=None,
            platform_response=None,
            input_tokens=None,
            output_tokens=None,
        )
    else:
        rows[2]["response_hash"] = "b" * 64
    tokens = (24000, 2000) if missing_totals else (36000, 3000)
    price = Mock(wraps=fees.price_platform_usage)
    monkeypatch.setattr(fees, "price_platform_usage", price)
    result = await read(monkeypatch, model, rows, None, reserve=Decimal("0.0646"), tokens=tokens)
    assert not result.known and not result.budget_settled
    assert price.call_count == 2
    with pytest.raises(ProtocolRejected, match="STAGED_TERMINAL_PROOF_INVALID"):
        await read(monkeypatch, model, rows, None, reserve=Decimal("0.0645"), tokens=tokens)
    assert price.call_count == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["cost", "tokens", "limit", "unknown_limit", "model"])
async def test_terminal_preserves_rejection_for_bad_accounting(monkeypatch, fault):
    model = SimpleNamespace(**platform_model_fields())
    rows = [row(i) for i in (1, 2, 3)]
    if fault in {"limit", "unknown_limit"}:
        rows[0]["platform_binding"]["input_upper_bound"] = 11999
    if fault == "unknown_limit":
        rows[2]["response_hash"] = "b" * 64
    if fault == "model":
        model.max_output_tokens = 2999
    cost = None if fault == "unknown_limit" else Decimal("0.097" if fault == "cost" else "0.0969")
    tokens = (35999, 3000) if fault == "tokens" else (36000, 3000)
    with pytest.raises(ProtocolRejected, match="STAGED_TERMINAL_PROOF_INVALID"):
        await read(monkeypatch, model, rows, cost, tokens=tokens)


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["normal", "late", "future", "tampered", "extra"])
async def test_locked_settled_facts_preserve_terminal_and_live_cleanup(monkeypatch, case):
    model = SimpleNamespace(**platform_model_fields())
    rows = [dict(row(i), valid=True, schema_hash="schema", confirmed=True) for i in (1, 2, 3)]
    if case in {"late", "future"}:
        rows[-1]["confirmed"] = None

    def mutate(stages, now):
        if case == "late":
            stages[-1].update(confirmed=None, observed_at=None)
        elif case == "future":
            stages[-1].update(confirmed=True, observed_at=now + timedelta(seconds=1))
        elif case == "tampered":
            stages[-1]["response_hash"] = "b" * 64
        elif case == "extra":
            stages.append(stages[-1])

    operation = read(monkeypatch, model, rows, Decimal("0.0969"), locked=mutate)
    if case in {"tampered", "extra"}:
        with pytest.raises(ProtocolRejected, match="STAGED_TERMINAL_PROOF_INVALID"):
            await operation
    else:
        result = await operation
        assert result.evidence_hash == evidence_digest(rows)
        assert result.cleanup_confirmed is (case != "future")
