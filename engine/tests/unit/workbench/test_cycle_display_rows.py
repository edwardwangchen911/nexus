"""Display batching preserves paper's verifier and its independent read cutoff."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.api.errors import NexusError
from nexus.paper.read_service import PaperReadService
from nexus.persistence.models.paper import AgentPaperCycleEventRecord as Event
from nexus.persistence.models.paper import AgentPaperCycleRecord as Cycle
from nexus.persistence.models.paper import StrategyDecisionRecord as Decision
from nexus.workbench.cycle_display_rows import cycle_display_rows, display_rows
from sqlalchemy import inspect
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import make_transient_to_detached

NOW = datetime(2026, 12, 14, 17, tzinfo=UTC)


def _persist(session, model, **values):
    record = model(**{**dict.fromkeys(inspect(model).column_attrs.keys()), **values})
    make_transient_to_detached(record)
    session.add(record)
    return record


@asynccontextmanager
async def _scan(monkeypatch, *, enabled=True):
    async with AsyncSession() as session, session.begin():
        account = uuid4()
        rows = []
        for _ in range(2):
            cycle = _persist(
                session,
                Cycle,
                id=uuid4(),
                account_id=account,
                decision_time=NOW,
                decision_session=NOW.date(),
                decision_slot_at=NOW,
                execution_session=NOW.date(),
                candidate_manifest=[],
            )
            event = _persist(
                session,
                Event,
                cycle_id=cycle.id,
                sequence=1,
                result_code="NO_ORDER_REQUIRED",
                to_status="completed",
                fact_ids={},
            )
            rows.append((cycle, event, None, None, False))

        paper = PaperReadService(session, NOW)
        monkeypatch.setattr(
            paper, "account", AsyncMock(return_value=(SimpleNamespace(id=account), None))
        )
        monkeypatch.setattr(session, "scalar", AsyncMock(side_effect=["repeatable read", "on"]))
        monkeypatch.setattr(
            session, "execute", AsyncMock(return_value=SimpleNamespace(all=lambda: rows))
        )
        ids = {row[0].id for row in rows}
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=enabled):
            yield session, paper, account, ids, rows


@pytest.mark.asyncio
async def test_one_display_fetch_matches_individual_detail_and_rechecks_after_scope(monkeypatch):
    async with _scan(monkeypatch) as (session, paper, account, ids, rows):
        async with cycle_display_rows(session, account, ids, NOW):
            batched = [await paper.agent_cycle_detail(c.id) for c, *_ in rows]
            assert session.execute.await_count == 1
            statement = session.execute.await_args.args[0]
            sql = str(statement.compile(dialect=postgresql.dialect()))
            assert sql.count("agent_paper_cycle_events.occurred_at <=") == 2
            assert sql.count("agent_paper_cycle_events.created_at <=") == 2
            assert sql.count("ORDER BY agent_paper_cycle_events.sequence DESC") == 2
            assert "agent_paper_cycles.account_id =" in sql
            assert "strategy_decisions.created_at <=" in sql
            assert "RESEARCH_JOBS_PREPARED" in statement.compile().params.values()
        for expected, (cycle, event, *_) in zip(batched, rows, strict=True):
            assert display_rows(session, account, cycle.id, NOW) is None
            session.scalar = AsyncMock(side_effect=[cycle, event, None, None])
            session.scalars = AsyncMock(return_value=())
            session.execute = AsyncMock(return_value=SimpleNamespace(all=lambda: []))
            assert await paper.agent_cycle_detail(cycle.id) == expected
            assert (
                session.scalar.await_count
                + session.scalars.await_count
                + session.execute.await_count
                == 6
            )


@pytest.mark.asyncio
async def test_scope_cannot_cross_task_account_cutoff_or_expiration(monkeypatch):
    async with _scan(monkeypatch) as (session, _, account, ids, rows):
        cycle, event, *_ = rows[0]
        async with cycle_display_rows(session, account, ids, NOW):

            async def child():
                return display_rows(session, account, cycle.id, NOW)

            assert await asyncio.create_task(child()) is None
            assert display_rows(session, uuid4(), cycle.id, NOW) is None
            assert display_rows(session, account, cycle.id, NOW + timedelta(seconds=1)) is None
            assert display_rows(session, account, cycle.id, NOW).event is event
            session.expire(event)
            assert display_rows(session, account, cycle.id, NOW) is None


@pytest.mark.asyncio
async def test_unverified_or_duplicate_input_is_never_used(monkeypatch):
    async with _scan(monkeypatch, enabled=False) as (session, _, account, ids, _rows):
        async with cycle_display_rows(session, account, ids, NOW):
            session.execute.assert_not_awaited()
    async with _scan(monkeypatch) as (session, _, account, ids, rows):
        rows[1] = rows[0]
        async with cycle_display_rows(session, account, ids, NOW):
            assert display_rows(session, account, rows[0][0].id, NOW) is None


@pytest.mark.asyncio
async def test_verifier_still_rejects_missing_latest_and_invalid_manifest(monkeypatch):
    async with _scan(monkeypatch) as (session, paper, account, ids, rows):
        rows[0] = (rows[0][0], None, None, None, False)
        rows[1][0].candidate_manifest.append({})
        async with cycle_display_rows(session, account, ids, NOW):
            for cycle, *_ in rows:
                with pytest.raises(NexusError):
                    await paper.agent_cycle_detail(cycle.id)


@pytest.mark.asyncio
async def test_visible_decision_still_validates_orders_and_latest_events(monkeypatch):
    async with _scan(monkeypatch) as (session, paper, account, ids, rows):
        cycle, event, *_ = rows[0]
        decision = _persist(session, Decision, id=uuid4(), agent_paper_cycle_id=cycle.id)
        rows[0] = (cycle, event, None, decision, False)
        async with cycle_display_rows(session, account, ids, NOW):
            session.execute = AsyncMock(
                return_value=SimpleNamespace(all=lambda: [(object(), None)])
            )
            with pytest.raises(NexusError):
                await paper._orders_for_cycle(cycle.id)
            session.execute.assert_awaited_once()


@pytest.mark.asyncio
async def test_prepared_members_and_visible_market_windows_are_still_checked(monkeypatch):
    async with _scan(monkeypatch) as (session, paper, account, ids, rows):
        first, event, *_ = rows[0]
        second, latest, *_ = rows[1]
        rows[0] = (first, event, event, None, False)
        rows[1] = (second, latest, None, None, True)
        session.scalars = AsyncMock(return_value=[object()] * 51)
        async with cycle_display_rows(session, account, ids, NOW):
            with pytest.raises(NexusError):
                await paper.agent_cycle_detail(first.id)
            session.scalars.assert_not_awaited()
            with pytest.raises(NexusError):
                await paper.agent_cycle_detail(second.id)
            session.scalars.assert_awaited_once()


@pytest.mark.asyncio
async def test_display_batches_visible_job_inputs_and_invalidates_expired_rows(monkeypatch):
    from nexus.persistence.models.agents import AgentResearchRunRecord as Run
    from nexus.persistence.models.runtime import Job
    from nexus.workbench.cycle_display_rows import display_members

    async with _scan(monkeypatch) as (session, paper, account, ids, rows):
        runs = [_persist(session, Run, id=uuid4()) for _ in rows]
        job = _persist(session, Job, id=uuid4(), payload={"run_id": str(runs[0].id)})
        for n, (cycle, event, *_) in enumerate(rows):
            event.fact_ids["research_run_ids"] = [str(runs[n].id)]
            rows[n] = cycle, event, event, None, False
        session.scalars = AsyncMock(side_effect=[runs, [job]])
        async with cycle_display_rows(session, account, ids, NOW):
            assert session.scalars.await_count == 2
            for call in session.scalars.await_args_list:
                assert "created_at <=" in str(call.args[0])
            rid = (runs[0].id,)
            assert display_members(session, rows[0][0], NOW, rid) == ((runs[0],), (job,))
            assert display_members(session, rows[1][0], NOW, (runs[1].id,)) == ((runs[1],), ())
            assert display_members(session, rows[0][0], NOW, (uuid4(),)) is None
            session.expire(job)
            assert display_members(session, rows[0][0], NOW, rid) is None
