"""Batch only raw history rows inside a verified workbench snapshot."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.paper import history_seal as seal
from sqlalchemy import inspect
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import make_transient_to_detached


def _loaded(session, model, **fields):
    # Real ORM lifecycle without a database or speculative relationship loads.
    values = {attr.key: None for attr in inspect(model).column_attrs}
    for pk in inspect(model).primary_key:
        values[pk.key] = uuid4()
    row = model(**(values | fields))
    make_transient_to_detached(row)
    session.add(row)
    return row


def _receipt(session, cid, rid):
    payload = {"run_id": str(rid), "cycle_id": str(cid)}
    job = _loaded(session, seal.Job, payload={"run_id": str(rid)})
    return (
        str(rid),
        _loaded(session, seal.AuditEvent, payload=payload),
        None,
        _loaded(session, seal.AgentDailyBudgetReservationRecord, run_id=rid),
        job,
        _loaded(session, seal.JobAttempt, job_id=job.id),
        _loaded(session, seal.JobLease, job_id=job.id),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("invalidate", ["expire", "dirty", "detach", "store", "payload"])
async def test_raw_seal_rows_keep_order_presence_and_snapshot_owner(invalidate):
    async with AsyncSession() as session, session.begin():
        cid, rid, other, other_cycle = uuid4(), uuid4(), uuid4(), uuid4()
        receipts = [_receipt(session, cid, rid), _receipt(session, other_cycle, other)]
        events = [
            _loaded(session, seal.AgentPaperCycleEventRecord, cycle_id=cid, sequence=i)
            for i in (1, 2)
        ]
        research = [
            _loaded(session, seal.AgentResearchEventRecord, run_id=rid, sequence=i)
            for i in (1, 2, 3)
        ]
        session.scalar = AsyncMock(side_effect=["repeatable read", "on"])
        session.execute = AsyncMock(return_value=SimpleNamespace(all=lambda: receipts))
        session.scalars = AsyncMock(side_effect=[events, research, [other_cycle], [other]])
        async with (
            verified_paper_context_scope(session, reuse_daily_sec_parses=True),
            seal.history_seal_rows(session, {rid, other}),
        ):

            def read():
                return seal._prefetched_history(session, cid, rid, True)

            batch = read()
            assert batch.events == tuple(events) and batch.research_events == tuple(research)
            assert not batch.has_outputs and not batch.has_synthesis
            another = seal._prefetched_history(session, other_cycle, other, True)
            assert another.has_outputs and another.has_synthesis
            assert seal._prefetched_history(session, other_cycle, rid, True) is None
            assert seal._prefetched_history(session, cid, rid, False) is None
            assert seal._prefetched_history(object(), cid, rid, True) is None

            async def child():
                return read()

            assert await asyncio.create_task(child()) is None
            assert read() is batch
            if invalidate == "expire":
                session.expire(events[0])
            elif invalidate == "detach":
                session.expunge(research[-1])
            elif invalidate == "dirty":
                research[-1].state = "failed"
            elif invalidate == "payload":
                receipts[0][1].payload["cycle_id"] = str(other_cycle)
            else:
                session.info["sec_exhibit_store"] = object()
            assert read() is None
            await session.rollback()
        assert read() is None
        assert session.scalars.await_count == 4
        queries = [str(call.args[0]) for call in session.scalars.await_args_list]
        assert all("LIMIT " in sql for sql in queries)
        assert all("ORDER BY" in sql and "sequence" in sql for sql in queries[:2])
        assert all("DISTINCT" in sql for sql in queries[2:])
        assert "agent_research_outputs.run_id" in queries[-1]
        assert "agent_research_outputs.intent" not in queries[-1]


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["cycle", "research", "synthesis", "outputs", "receipt"])
async def test_overflow_or_mismatched_keys_never_offer_partial_evidence(bad):
    cid, rid, other = uuid4(), uuid4(), uuid4()
    rows = {
        key: SimpleNamespace(
            audit=SimpleNamespace(
                payload={
                    "run_id": str(key),
                    "cycle_id": str(cid),
                }
            )
        )
        for key in (rid, other)
    }
    if bad == "receipt":
        rows[other].audit.payload["cycle_id"] = "malformed"
    results = [
        [SimpleNamespace(cycle_id=cid)] * 9 if bad == "cycle" else [],
        [SimpleNamespace(run_id=rid)] * 17 if bad == "research" else [],
        [uuid4()] if bad == "synthesis" else [],
        [uuid4()] if bad == "outputs" else [],
    ]
    session = SimpleNamespace(scalars=AsyncMock(side_effect=results))
    assert await seal._load_seal_history(session, rows) == {}
    if bad == "receipt":
        session.scalars.assert_not_awaited()
