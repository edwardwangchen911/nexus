"""Keep the live native route check ahead of the two explicit reloads."""

from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.agents.research_stages import proof, routes
from sqlalchemy.dialects.postgresql import asyncpg
from sqlalchemy.ext.asyncio import AsyncSession


def _case():
    run = SimpleNamespace(id=uuid4(), model_config_id=uuid4())
    job = SimpleNamespace(id=uuid4(), payload={"run_id": str(run.id)})
    return dict(run=run, job=job, scope=uuid4(), kind="formal", current=True)


@pytest.mark.asyncio
async def test_live_route_is_required_in_each_refresh_and_no_attempt_is_hidden(monkeypatch):
    args = _case()
    independent = AsyncMock()
    monkeypatch.setattr(proof, "_selected_route_for_owner", independent)
    pairs = [(object(), object()), (object(), object())]
    async with AsyncSession() as session, session.begin():
        session.scalar = AsyncMock(side_effect=["repeatable read", "on"])
        session.execute = AsyncMock(return_value=pairs)
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
            for _ in range(2):
                assert await proof._read_model_attempts(session, **args) == tuple(pairs)
        independent.assert_not_awaited()
        assert session.execute.await_count == 2
        for call in session.execute.await_args_list:
            statement = call.args[0]
            assert statement.get_execution_options()["populate_existing"] is True
            assert [item["expr"] for item in statement.column_descriptions] == [
                proof.AgentModelConfigRecord,
                proof.JobAttempt,
            ]
            query = statement.compile(dialect=asyncpg.dialect())
            sql = str(query)
            assert "EXISTS (SELECT" in sql and "LIMIT" not in sql
            assert "public.nexus_sol_native_route_valid(r)" in sql
            assert "binding_valid IS true" in sql and "r.job_id =" in sql
            assert all(f".{key} =" in sql for key in ("run_id", "scope_id", "kind", "version"))
            assert query.params["job"] == args["job"].id
            assert set(query.params.values()) == {
                args["run"].model_config_id,
                args["job"].id,
                args["run"].id,
                args["scope"],
                args["kind"],
                routes.VERSION,
            }


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["ordinary", "legacy", "increment", "noncanonical", "missing"])
async def test_unmatched_routes_do_not_authorize_any_reload(monkeypatch, mode):
    args = _case()
    independent = AsyncMock(return_value=None)
    monkeypatch.setattr(proof, "_selected_route_for_owner", independent)
    if mode == "legacy":
        args["current"] = False
    if mode == "increment":
        args["kind"] = "increment"
    if mode == "noncanonical":
        args["job"].payload = {"run_id": str(uuid4())}
    async with AsyncSession() as session, session.begin():
        session.scalar = AsyncMock(side_effect=["repeatable read", "on"])
        session.execute = AsyncMock(return_value=[])
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=mode != "ordinary"):
            if mode == "increment":
                assert await proof._read_model_attempts(session, **args) == ()
                independent.assert_not_awaited()
                assert "research_stage_route" not in str(session.execute.await_args.args[0])
                return
            with pytest.raises(proof.ProtocolRejected, match="STAGED_TERMINAL_PROOF_INVALID"):
                await proof._read_model_attempts(session, **args)
            independent.assert_awaited_once()
            assert session.execute.await_count == int(mode == "missing")


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["native", "scope", "absent_attempt"])
async def test_empty_join_preserves_exact_route_failures_and_missing_attempt(monkeypatch, mode):
    args = _case()
    row = dict(
        job_id=args["job"].id,
        run_id=args["run"].id,
        kind="formal",
        version=routes.VERSION,
        scope_id=uuid4() if mode == "scope" else args["scope"],
        platform_binding={},
        binding_valid=mode != "native",
    )
    result = SimpleNamespace(mappings=lambda: SimpleNamespace(one_or_none=lambda: row))
    monkeypatch.setattr(routes, "uses_current_stage_schema", AsyncMock(return_value=True))
    async with AsyncSession() as session, session.begin():
        session.scalar = AsyncMock(side_effect=["repeatable read", "on"])
        session.execute = AsyncMock(side_effect=[[], result, []])
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
            if mode == "absent_attempt":
                assert await proof._read_model_attempts(session, **args) == ()
                assert session.execute.await_count == 3
            else:
                error = (
                    "PLATFORM_NATIVE_ROUTE_INVALID"
                    if mode == "native"
                    else "STAGED_ROUTE_BINDING_INVALID"
                )
                with pytest.raises(proof.ProtocolRejected, match=error):
                    await proof._read_model_attempts(session, **args)
                assert session.execute.await_count == 2
