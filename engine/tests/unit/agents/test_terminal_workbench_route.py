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


@pytest.mark.asyncio
async def test_locked_writer_joins_each_fresh_model_attempt_and_validates_route(monkeypatch):
    from nexus.paper.recovery_history_inputs import locked_research_inputs

    args = _case()
    independent = AsyncMock(return_value={})
    monkeypatch.setattr(proof, "_selected_route_for_owner", independent)
    pairs = [(object(), object()), (object(), object())]
    async with AsyncSession() as session, session.begin():
        session.execute = AsyncMock(side_effect=[pairs, pairs, [], []])
        with locked_research_inputs(session):
            for _ in range(2):
                assert await proof._read_model_attempts(session, **args) == tuple(pairs)
            independent.assert_not_awaited()
            assert not await proof._read_model_attempts(session, **args)
            independent.assert_awaited_once()
        assert session.execute.await_count == 4
        for call in session.execute.await_args_list[:3]:
            statement = call.args[0]
            assert statement.get_execution_options()["populate_existing"] is True
            assert "public.nexus_sol_native_route_valid" in str(
                statement.compile(dialect=asyncpg.dialect())
            )


@pytest.mark.asyncio
async def test_by_run_never_uses_prior_native_route_result(monkeypatch):
    args = _case()
    run, job = args["run"], args["job"]
    fields = dict(
        run_id=run.id,
        job_id=job.id,
        kind="formal",
        version=routes.VERSION,
        scope_id=args["scope"],
        platform_binding={},
    )
    monkeypatch.setattr(routes, "uses_current_stage_schema", AsyncMock(return_value=True))
    monkeypatch.setattr(routes, "owner", AsyncMock(return_value=(args["scope"], "formal")))
    row = SimpleNamespace(one_or_none=lambda: {**fields, "binding_valid": True})
    async with AsyncSession() as session, session.begin():
        session.execute = AsyncMock(return_value=SimpleNamespace(mappings=lambda: row))
        session.get = AsyncMock(side_effect=[job, run])
        assert await routes.selected_run_route(session, run.id) == fields
        row.one_or_none = lambda: {**fields, "binding_valid": False}
        with pytest.raises(routes.ProtocolRejected, match="PLATFORM_NATIVE_ROUTE_INVALID"):
            await routes.selected_run_route(session, run.id)
        assert session.execute.await_count == 2 and session.get.await_count == 2
        for call in session.execute.await_args_list:
            assert "public.nexus_sol_native_route_valid" in str(call.args[0])
            assert call.args[1] == {"run": run.id}


@pytest.mark.asyncio
@pytest.mark.parametrize("exists,changed", [(False, False), (True, False), (False, True)])
async def test_display_route_only_reuses_increment_absence_for_exact_reader(
    monkeypatch, exists, changed
):
    from nexus.agents.research_stages import proof_rows

    args = _case()
    run, job = args["run"], args["job"]
    fields = dict(
        run_id=run.id,
        job_id=job.id,
        scope_id=args["scope"],
        kind="formal",
        version=routes.VERSION,
        platform_binding={},
        binding_valid=True,
    )

    class Found:
        @property
        def _mapping(self):
            return {c: fields[c.key] for c in routes._ADMISSION_ROUTE.c}

        def __getitem__(self, key):
            assert key == -1
            return exists

    reader = object()
    resolution = AsyncMock(return_value=(args["scope"], "formal"))
    monkeypatch.setattr(routes, "_resolve_owner", resolution)
    monkeypatch.setattr(proof_rows, "display_owner", lambda _: object() if changed else reader)
    async with AsyncSession() as session, session.begin():
        session.get = AsyncMock(side_effect=[job, run])
        session.execute = AsyncMock(return_value=SimpleNamespace(one_or_none=Found))
        row = await routes._display_route(session, run.id, reader)
        assert row["run_id"] == run.id
        assert resolution.await_args.kwargs["increment_absent"] is (not exists and not changed)
        assert session.execute.await_count == 1
        statement = session.execute.await_args.args[0]
        assert "public.nexus_sol_native_route_valid" in str(statement)
        assert "EXISTS" in str(statement)
        assert not statement.get_execution_options().get("populate_existing")


@pytest.mark.asyncio
async def test_pending_probe_reloads_every_attempt_and_rejects_changed_native_route(monkeypatch):
    from nexus.paper.research_request import pending_manifest_reads

    args = _case()
    args["kind"] = "independent"
    independent = AsyncMock(return_value=None)
    monkeypatch.setattr(proof, "_selected_route_for_owner", independent)
    pairs = [(object(), object()), (object(), object())]
    async with AsyncSession() as session, session.begin():
        session.execute = AsyncMock(side_effect=[pairs, []])
        with pending_manifest_reads(session):
            assert await proof._read_model_attempts(session, **args) == tuple(pairs)
            with pytest.raises(proof.ProtocolRejected, match="STAGED_TERMINAL_PROOF_INVALID"):
                await proof._read_model_attempts(session, **args)
        assert session.execute.await_count == 2
        independent.assert_awaited_once()
        for call in session.execute.await_args_list:
            stmt = call.args[0]
            sql = str(stmt.compile(dialect=asyncpg.dialect()))
            assert stmt.get_execution_options()["populate_existing"] is True
            assert "nexus_sol_native_route_valid" in sql and "LIMIT" not in sql
            assert "binding_valid IS true" in sql


@pytest.mark.asyncio
async def test_pending_route_observes_the_member_in_the_same_live_statement(monkeypatch):
    from unittest.mock import Mock

    monkeypatch.setattr(routes, "uses_current_stage_schema", AsyncMock(return_value=True))
    args = _case()
    job = args["job"].id
    results = []
    for valid, present in ((True, False), (True, True), (False, True)):
        result = Mock()
        result.mappings.return_value.one_or_none.return_value = {
            "job_id": job,
            "member_present": present,
            "binding_valid": valid,
        }
        results.append(result)
    session = SimpleNamespace(execute=AsyncMock(side_effect=results))
    for present in (False, True):
        row = await routes._selected_route_row(session, job, with_member=True)
        assert row == {"job_id": job, "member_present": present}
    with pytest.raises(proof.ProtocolRejected, match="PLATFORM_NATIVE_ROUTE_INVALID"):
        await routes._selected_route_row(session, job, with_member=True)
    assert session.execute.await_count == 3
    for call in session.execute.await_args_list:
        stmt, params = call.args
        sql = str(stmt.compile(dialect=asyncpg.dialect()))
        assert "public.nexus_sol_native_route_valid(r)" in sql
        assert "m.run_id = route.run_id" in sql
        assert params == {"job": job}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "invalid",
        "unbound",
        "unstaged",
        "open_scope",
        "cleanup",
        "legacy",
        "outside",
        "scope_lost",
        "locked",
    ],
)
async def test_stopped_member_keeps_live_route_and_terminal_guards(monkeypatch, change):
    from contextlib import nullcontext
    from datetime import UTC, datetime
    from unittest.mock import Mock

    from nexus.agents.research_stages import public
    from nexus.paper import research_request

    member = SimpleNamespace(run_id=uuid4(), job_id=uuid4(), usage_known=False)
    scope = uuid4()
    current = AsyncMock(return_value=change != "legacy")
    monkeypatch.setattr(routes, "uses_current_stage_schema", current)
    row = dict(
        kind="independent",
        scope_id=scope,
        job_id=member.job_id,
        run_id=member.run_id,
        version=routes.VERSION,
        binding_valid=True,
        platform_binding={"present": True},
    )
    combined = change not in {"legacy", "outside"}
    if combined:
        row["member_present"] = True
    terminal = SimpleNamespace(
        known=False,
        budget_settled=False,
        cleanup_confirmed=True,
        empty_authorizations=False,
        orphan=False,
    )
    read = AsyncMock(return_value=terminal)
    monkeypatch.setattr(public, "read_terminal_proof", read)
    async with AsyncSession() as session, session.begin():
        result = Mock()
        result.mappings.return_value.one_or_none.return_value = row
        session.execute = AsyncMock(return_value=result)
        session.scalar = AsyncMock(return_value=True)

        async def settled():
            return await public._selected_member_settled(
                session,
                owner_id=scope,
                kind="independent",
                member=member,
                now=datetime(2026, 12, 22, tzinfo=UTC),
                allow_unknown_usage=True,
                require_stopped_platform=True,
            )

        from nexus.paper.recovery_history_inputs import locked_research_inputs

        context = (
            locked_research_inputs(session)
            if change == "locked"
            else research_request.pending_manifest_reads(session)
        )
        with context if change != "outside" else nullcontext():
            assert await settled() is True
            assert session.execute.await_count == (1 if combined else 2)
            assert ("member_present" in str(session.execute.await_args.args[0])) is combined
            read.assert_awaited_once()
            assert read.await_args.kwargs["expected_owner"] == (scope, "independent")
            assert read.await_args.kwargs["expected_job_id"] == member.job_id
            assert "SELECT stopped" in str(session.scalar.await_args.args[0])
            if change == "invalid":
                row["binding_valid"] = False
            elif change == "unstaged":
                row["member_present"] = False
            elif change == "open_scope":
                session.scalar.return_value = False
            elif change == "cleanup":
                terminal.cleanup_confirmed = False
            elif not combined or change == "scope_lost":
                if change == "scope_lost":
                    monkeypatch.setattr(
                        research_request, "pending_manifest_active", Mock(side_effect=[True, False])
                    )
                result.mappings.return_value.one_or_none.side_effect = [row, None]
            else:
                row["platform_binding"] = None
            expected = (
                "PLATFORM_NATIVE_ROUTE_INVALID"
                if change == "invalid"
                else "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"
            )
            with pytest.raises(ValueError, match=expected):
                await settled()
            assert session.execute.await_count == (2 if combined else 4) + (change == "scope_lost")
            assert read.await_count == (2 if change in {"open_scope", "cleanup"} else 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("admission", [False, True])
async def test_pending_manifest_cannot_hide_missing_members_or_batches(admission):
    from nexus.paper.recovery_history_inputs import locked_research_inputs
    from nexus.paper.research_request import pending_manifest_reads, read_research_manifest

    request = SimpleNamespace(
        id=uuid4(),
        candidate_batch_id=uuid4(),
        contract_version=3,
        mode="research_and_monitor",
        research_profile={},
    )
    async with AsyncSession() as session, session.begin():
        empty = []
        manifest = SimpleNamespace(request_id=request.id, id=uuid4())
        broken = [(manifest, None, None, None, None, None, None)]
        session.execute = AsyncMock(side_effect=[empty, broken])
        with locked_research_inputs(session) if admission else pending_manifest_reads(session):
            assert await read_research_manifest(session, request) is None
            with pytest.raises(ValueError, match="MANUAL_RESULT_UNKNOWN"):
                await read_research_manifest(session, request)
        assert session.execute.await_count == 2
        for call in session.execute.await_args_list:
            stmt = call.args[0]
            sql = str(stmt.compile(dialect=asyncpg.dialect()))
            assert (
                "FROM research_request_manifests JOIN manual_paper_requests "
                "ON manual_paper_requests.id = research_request_manifests.request_id "
                "LEFT OUTER JOIN agent_paper_candidate_batches "
                "ON agent_paper_candidate_batches.id = manual_paper_requests.candidate_batch_id"
                in sql
            )
            assert "LEFT OUTER JOIN research_request_members" in sql
            assert stmt.get_execution_options()["populate_existing"] is True
