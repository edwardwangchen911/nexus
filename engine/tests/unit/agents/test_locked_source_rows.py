"""The account lock permits a join, never reuse of mutable execution rows."""

from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.research_stages import proof_rows as rows
from nexus.paper.recovery_history_inputs import locked_research_inputs
from sqlalchemy.dialects.postgresql import asyncpg
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
async def test_locked_source_reads_refresh_each_time_and_do_not_fill_terminal_batch():
    run = uuid4()
    key = str(run)
    job, budget = object(), object()
    leases = [object(), object()]
    async with AsyncSession() as db, db.begin():
        db.execute = AsyncMock(
            side_effect=[
                SimpleNamespace(all=lambda lease=lease: [(key, job, budget, lease)])
                for lease in leases
            ]
        )
        assert await rows.source_execution_rows(db, run) is None
        with locked_research_inputs(db):
            for lease in leases:
                assert await rows.source_execution_rows(db, run) == rows.ExecutionRows(
                    job, budget, lease
                )
                assert await rows.execution_rows(db, run) is None
        assert await rows.source_execution_rows(db, run) is None
        assert db.execute.await_count == 2
        for call in db.execute.await_args_list:
            query = call.args[0]
            assert query.get_execution_options()["populate_existing"] is True
            compiled = query.compile(dialect=asyncpg.dialect())
            sql = str(compiled)
            assert sql.count("LEFT OUTER JOIN") == 2
            assert "LIMIT" in sql and 2 in compiled.params.values()
            assert [run] in compiled.params.values() and [key] in compiled.params.values()
            where = sql.split("WHERE")[-1]
            assert "job_type" not in where and "expires_at" not in where


@pytest.mark.asyncio
async def test_missing_or_ambiguous_source_execution_rows_use_independent_reads():
    run = uuid4()
    key = str(run)
    job, budget, lease = object(), object(), object()
    full = (key, job, budget, lease)
    async with AsyncSession() as db, db.begin():
        with locked_research_inputs(db):
            for result in (
                [],
                [(key, job, budget, None)],
                [(key, job, None, lease)],
                [(str(uuid4()), job, budget, lease)],
                [full, (key, object(), budget, None)],
                [full, (key, job, budget, object())],
            ):
                db.execute = AsyncMock(return_value=SimpleNamespace(all=lambda: result))
                assert await rows.source_execution_rows(db, run) is None
                db.execute.assert_awaited_once()

            def invalidate(query):
                db.add(rows.Job())
                return SimpleNamespace(all=lambda: [full])

            db.execute = AsyncMock(side_effect=invalidate)
            assert await rows.source_execution_rows(db, run) is None
            await db.rollback()
