"""Every formal qualification gets a fresh clock and a strict frozen-price result."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents import capacity_cycle, platform_profile
from nexus.agents import codex_formal_stage as formal
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.agents.research_stages import proof
from sqlalchemy.ext.asyncio import AsyncSession

AT = datetime(2026, 12, 14, 17, tzinfo=UTC)


@pytest.fixture
def case(monkeypatch):
    model = SimpleNamespace(
        id=uuid4(),
        created_at=AT - timedelta(days=3),
        pricing_available_at=AT - timedelta(days=2),
        platform_profile={},
        config_hash="configured",
        version="frozen",
    )
    run = SimpleNamespace(
        id=uuid4(),
        model_config_id=model.id,
        status="completed",
        retry_count=0,
        pricing_version=model.version,
        model_hash=model.config_hash,
        decision_time=AT - timedelta(minutes=2),
        created_at=AT - timedelta(minutes=1),
        instrument_id=uuid4(),
    )
    job = SimpleNamespace(
        id=uuid4(),
        job_type=formal.JobType.AGENT_PAPER_RESEARCH.value,
        queue=formal.QueueName.GENERAL.value,
        schema_version="agent_research_job_v1",
        retry_policy=formal.RetryPolicy.AUTOMATIC_SAFE.value,
        status="succeeded",
        finished_at=AT,
        max_attempts=1,
        attempt_count=1,
        manual_retry_count=0,
        payload={"run_id": str(run.id)},
        scope_kind="instrument",
        scope_id=str(run.instrument_id),
        effective_at=run.decision_time,
        input_hash="bound",
    )
    attempt = SimpleNamespace(attempt_no=1, outcome="succeeded", finished_at=AT, error_code=None)
    terminal = AsyncMock(return_value=SimpleNamespace(known=True, cleanup_confirmed=True))
    monkeypatch.setattr(platform_profile, "sol_business_model_matches", lambda _: True)
    monkeypatch.setattr(formal, "_formal_stage_job_hash", lambda _: job.input_hash)
    monkeypatch.setattr(
        capacity_cycle, "capacity_output_mode_qualified", AsyncMock(return_value=True)
    )
    monkeypatch.setattr(proof, "read_terminal_proof", terminal)
    return SimpleNamespace(model=model, run=run, terminal=terminal, job=job, attempt=attempt)


@pytest.mark.asyncio
async def test_only_refresh_then_fresh_clock_and_strict_price_per_call(case):
    results = iter(
        [
            (AT, True),
            (AT + timedelta(minutes=1), True),
            (AT + timedelta(minutes=2), False),
            (AT, None),
            (AT, 1),
            (AT - timedelta(seconds=1), True),
            (None, True),
        ]
    )
    calls = []

    async def execute(statement, params=None):
        if params is None:
            assert statement.get_execution_options()["populate_existing"] is True
            calls.append("refresh")
            return SimpleNamespace(one_or_none=lambda: (case.run, case.model))
        calls.append("clock_price")
        assert str(statement).count("clock_timestamp()") == 1
        assert "CASE WHEN checked_at >= :cutoff" in str(statement)
        assert "public.nexus_sol_frozen_price_valid(:model,:decision,:owner)" in str(statement)
        assert params == {
            "model": case.model.id,
            "decision": case.run.decision_time,
            "owner": case.run.created_at,
            "cutoff": AT,
        }
        return SimpleNamespace(one=lambda: next(results))

    async with AsyncSession() as session, session.begin():
        session.scalar = AsyncMock(side_effect=["repeatable read", "on"])
        session.execute = execute
        session.scalars = AsyncMock(side_effect=[[case.job], [case.attempt]] * 2)
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
            for i in range(7):
                result = await formal.formal_stage_output_qualified(
                    session, case.run.id, decision_time=AT, terminal_proof_at_decision=i == 0
                )
                assert result is (i < 2)
        assert calls == ["refresh", "clock_price"] * 7
        assert [call.kwargs["now"] for call in case.terminal.await_args_list] == [
            AT,
            AT + timedelta(minutes=1),
        ]
        for call in session.scalars.await_args_list:
            assert call.args[0].get_execution_options()["populate_existing"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["ordinary", "owner_changed", "mismatch"])
async def test_ordinary_ineligible_and_changed_scans_keep_separate_clock(case, mode):
    async with AsyncSession() as session, session.begin():

        async def refresh(statement):
            if mode == "owner_changed":
                session.info["sec_exhibit_store"] = object()
            return SimpleNamespace(one_or_none=lambda: (case.run, case.model))

        if mode == "mismatch":
            case.run.model_hash = "unbound"
        session.get = AsyncMock(side_effect=[case.run, case.model])
        session.execute = refresh
        session.scalar = AsyncMock(side_effect=["repeatable read", "on", AT, False])
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=mode != "ordinary"):
            assert not await formal.formal_stage_output_qualified(
                session, case.run.id, decision_time=AT
            )
        assert session.get.await_count == (2 if mode == "ordinary" else 0)
        assert all(call.kwargs["populate_existing"] for call in session.get.await_args_list)
        queries = [str(call.args[0]) for call in session.scalar.await_args_list[2:]]
        assert "clock_timestamp()" in queries[0]
        if mode == "mismatch":
            assert len(queries) == 1
        else:
            assert "nexus_sol_frozen_price_valid" in queries[1]
        case.terminal.assert_not_awaited()
