"""Batch raw inputs only inside the workbench's verified snapshot."""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.workbench import activity_read as read
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 12, 10, 17, tzinfo=UTC)


@pytest.fixture
def projection(monkeypatch):
    rows = [
        SimpleNamespace(
            id=uuid4(), decision_time=NOW - timedelta(minutes=n), decision_session=NOW.date()
        )
        for n in range(3)
    ]
    state = SimpleNamespace(
        rows=rows,
        statuses={row.id: "completed" for row in rows},
        busy=set(),
        future=set(),
        facts={row.id: [{}, {"research_run_ids": [str(uuid4())]}] for row in rows},
        inputs={row.id: object() for row in rows},
        requests=[],
        single_future=[],
        batch_future=[],
        checked=[],
    )

    async def detail(key):
        return SimpleNamespace(
            cycle=SimpleNamespace(status=state.statuses[key], result_code=None, decision=object())
        )

    async def load(session, keys, facts, now):
        assert now == NOW
        assert all(facts[key] == state.facts[key] for key in keys)
        return {key: state.inputs[key] for key in keys}

    async def check(session, *, cycle_id, now, allow_accepted_synthesis, read_only, **kwargs):
        assert now == NOW and allow_accepted_synthesis and read_only
        state.checked.append((cycle_id, kwargs.get("_terminal_runs")))
        if cycle_id in state.busy:
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")

    async def scalar(query):
        if str(query) == "SHOW transaction_isolation":
            return "repeatable read"
        if str(query) == "SHOW transaction_read_only":
            return "on"
        expr = query.column_descriptions[0]["expr"]
        if expr is read.AgentPaperCycleRecord:
            return rows[0] if rows else None
        if expr is read.ManualPaperRequest:
            return state.requests[-1] if state.requests else None
        if str(query).startswith("SELECT EXISTS"):
            state.single_future.append(query)
            return bool(state.future.intersection(query.compile().params.values()))
        return 0

    async def scalars(query):
        expr = query.column_descriptions[0]["expr"]
        if expr is read.ManualPaperRequest:
            return state.requests[:-1]
        if expr is read.AgentPaperCycleRecord:
            return rows
        assert expr is read.ManualPaperRequestEvent.request_id
        state.batch_future.append(query)
        return state.future

    async def execute(query):
        assert query.column_descriptions[1]["expr"] is read.AgentPaperCycleEventRecord.fact_ids
        keys = next(iter(query.compile().params.values()))
        assert set(keys) == {key for key, status in state.statuses.items() if status != "active"}
        return [(key, fact) for key in keys for fact in state.facts[key]]

    async def run(*, enabled=True, child=False):
        async with AsyncSession() as session, session.begin():
            monkeypatch.setattr(session, "scalar", scalar)
            monkeypatch.setattr(session, "scalars", scalars)
            monkeypatch.setattr(session, "execute", execute)
            async with read.verified_paper_context_scope(session, reuse_daily_sec_parses=enabled):
                work = read._scope(
                    session, state.paper, uuid4(), "research_and_paper", NOW, NOW.date()
                )
                return await asyncio.create_task(work) if child else await work

    state.paper = SimpleNamespace(agent_cycle_detail=AsyncMock(side_effect=detail))
    state.load = AsyncMock(side_effect=load)
    state.run = run
    monkeypatch.setattr(read, "_load_terminal_cycle_runs", state.load)
    monkeypatch.setattr(read, "_require_cycle_jobs_settled", check)
    monkeypatch.setattr(read, "cycle_candidates", AsyncMock(return_value=()))
    return state


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled,child", [(True, False), (False, False), (True, True)])
async def test_only_current_task_batches_and_reuses_scheduled_display(projection, enabled, child):
    p = projection
    first, busy, last = p.rows
    p.statuses.update({busy.id: "failed", last.id: "unavailable"})
    p.busy.add(busy.id)
    result = await p.run(enabled=enabled, child=child)
    assert (result.cycle_id, result.status, result.occupancy) == (busy.id, "failed", "unresolved")
    assert result.portfolio_status == "recorded"
    batched = enabled and not child
    assert p.load.await_count == int(batched)
    assert p.checked == [(row.id, p.inputs[row.id] if batched else None) for row in p.rows]
    assert p.paper.agent_cycle_detail.await_count == (3 if batched else 4)
    if batched:
        p.busy.clear()
        assert (await p.run()).cycle_id == first.id
        assert p.load.await_count == 2 and len(p.checked) == 6


@pytest.mark.asyncio
async def test_bad_fact_falls_back_only_for_its_cycle_and_active_is_never_closed(projection):
    p = projection
    active, bad, valid = p.rows
    p.statuses[active.id] = "active"
    p.facts[bad.id] = [{"research_run_ids": ["bad"]}]
    p.busy.add(bad.id)
    result = await p.run()
    assert result.selection == "ambiguous" and result.occupancy == "unverified"
    assert p.load.await_args.args[1] == [valid.id]
    assert p.checked == [(bad.id, None), (valid.id, p.inputs[valid.id])]


@pytest.mark.asyncio
async def test_scope_loss_discards_remaining_inputs_and_selected_display(projection, monkeypatch):
    p = projection
    first, second, third = p.rows
    check = read._require_cycle_jobs_settled

    async def change_store(session, **kwargs):
        await check(session, **kwargs)
        session.info["sec_exhibit_store"] = object()

    monkeypatch.setattr(read, "_require_cycle_jobs_settled", change_store)
    assert (await p.run()).cycle_id == first.id
    assert p.checked == [(first.id, p.inputs[first.id]), (second.id, None), (third.id, None)]
    assert p.paper.agent_cycle_detail.await_count == 6


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [asyncio.CancelledError(), ValueError("INVALID_BINDING")])
async def test_unexpected_validation_failures_never_become_busy(projection, monkeypatch, error):
    monkeypatch.setattr(read, "_require_cycle_jobs_settled", AsyncMock(side_effect=error))
    with pytest.raises(type(error)) as raised:
        await projection.run()
    assert raised.value is error


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [True, False])
async def test_future_event_in_latest_manual_request_still_blocks(projection, monkeypatch, enabled):
    p = projection
    p.requests = [
        SimpleNamespace(id=uuid4(), contract_version=2, requested_at=NOW) for _ in range(2)
    ]
    p.future.add(p.requests[-1].id)
    view = SimpleNamespace(status="completed", cycle_id=None, research=None)
    manual = AsyncMock(return_value=view)
    monkeypatch.setattr(read, "read_manual_request", manual)
    with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
        await p.run(enabled=enabled)
    assert manual.await_count == 2
    assert len(p.single_future) == (0 if enabled else 2)
    assert len(p.batch_future) == int(enabled)
    if enabled:
        query = p.batch_future[0]
        assert [row.id for row in p.requests] in query.compile().params.values()
        assert "occurred_at >" in str(query) and "created_at >" in str(query)


@pytest.mark.asyncio
async def test_single_scheduled_cycle_does_not_preload_or_hide_missing_detail(projection):
    p = projection
    del p.rows[1:]
    assert (await p.run()).cycle_id == p.rows[0].id
    p.load.assert_not_awaited()
    assert p.checked == [(p.rows[0].id, None)]
    p.paper.agent_cycle_detail.side_effect = None
    p.paper.agent_cycle_detail.return_value = None
    with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
        await p.run()
