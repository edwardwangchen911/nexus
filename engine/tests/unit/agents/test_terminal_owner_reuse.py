"""The terminal reader validates one owner without repeating frozen context reads."""

from contextlib import nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents import platform_stage_accounting
from nexus.agents.research_stages import proof, routes
from nexus.agents.research_stages.protocol import ProtocolRejected
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.runtime import Job


class ReachedAccounting(Exception):
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize("read_only", [True, False])
@pytest.mark.parametrize("scope_owner", [None, "current", "different"])
async def test_history_seal_uses_current_terminal_proof_for_its_audit(
    monkeypatch, read_only, scope_owner
):
    from nexus.agents.research_stages import public
    from nexus.jobs.models import job_input_hash
    from nexus.paper import history_seal

    run_id = uuid4()
    now = datetime(2026, 11, 16, tzinfo=UTC)
    session = object()
    original = {"fact_hash": "native", "usage": "unknown"}
    terminal = proof.TerminalProof(run_id, False, False, True, False, "evidence", "cleanup")
    refreshed = proof.TerminalProof(run_id, False, False, True, False, "new evidence", "cleanup")
    verify = AsyncMock(return_value=(original, terminal))
    verify_again = AsyncMock(return_value=refreshed)
    monkeypatch.setattr(history_seal, "_legacy_proof", verify)
    monkeypatch.setattr(public, "read_terminal_proof", verify_again)
    args = {"cycle_id": uuid4(), "run_id": run_id, "now": now, "read_only": read_only}

    scope = (
        nullcontext()
        if scope_owner is None
        else history_seal.terminal_proof_read_scope(
            session if scope_owner == "current" else object()
        )
    )
    with scope:
        observed = await public._history_proof(session, **args)

    verify.assert_awaited_once_with(session, **args)
    reuse = scope_owner == "current" and read_only
    if reuse:
        verify_again.assert_not_awaited()
    else:
        verify_again.assert_awaited_once_with(session, run_id=run_id, now=now)
    assert history_seal.terminal_proof_read_session.get() is None
    expected = terminal if reuse else refreshed
    assert observed == {
        "usage": "unknown",
        "staged_protocol": "research-stages-v1",
        "stage_chain_hash": expected.evidence_hash,
        "cleanup_hash": expected.cleanup_hash,
        "fact_hash": job_input_hash(
            {
                "native_fact_hash": original["fact_hash"],
                "stage_chain_hash": expected.evidence_hash,
                "cleanup_hash": expected.cleanup_hash,
                "protocol": "research-stages-v1",
                "run_id": str(run_id),
            }
        ),
    }


class Rows:
    def __init__(self, value):
        self.value = value

    def mappings(self):
        return self

    def one_or_none(self):
        return self.value

    def __iter__(self):
        return iter(self.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["formal", "independent", "comparison", "increment"])
@pytest.mark.parametrize("wrong_expected_job", [False, True])
async def test_terminal_reader_resolves_owner_once(monkeypatch, kind, wrong_expected_job):
    run_id, job_id, scope_id = uuid4(), uuid4(), uuid4()
    now = datetime(2026, 11, 16, tzinfo=UTC)
    run = SimpleNamespace(id=run_id, model_config_id=uuid4())
    job = SimpleNamespace(id=job_id, payload={"run_id": str(run_id)})
    row = {
        "run_id": run_id,
        "job_id": job_id,
        "scope_id": scope_id,
        "kind": kind,
        "version": routes.VERSION,
        "platform_binding": None,
    }

    class Session:
        scalar = AsyncMock(return_value=True)

        async def execute(self, statement, *args):
            sql = str(statement)
            if "JOIN research_stage_scope" in sql:
                return Rows({"job_id": job_id, "scope_id": scope_id, "closed_at": now})
            if "FROM research_stage_terminal" in sql:
                return Rows({"closed_at": now})
            if "FROM research_stage_route" in sql:
                assert kind != "increment", "increment retains its original no-route branch"
                return Rows(row)
            raise AssertionError(sql)

        async def get(self, model, identity):
            assert model in (AgentResearchRunRecord, Job)
            return run if model is AgentResearchRunRecord else job

        async def scalars(self, statement):
            return Rows([job])

    owner = AsyncMock(return_value=(scope_id, kind))
    monkeypatch.setattr(proof, "owner", owner)
    monkeypatch.setattr(routes, "owner", owner)
    monkeypatch.setattr(
        platform_stage_accounting,
        "read_stage_accounting_model",
        AsyncMock(side_effect=ReachedAccounting),
    )
    with pytest.raises(ProtocolRejected if wrong_expected_job else ReachedAccounting):
        await proof.read_terminal_proof(
            Session(),
            run_id=run_id,
            now=now,
            expected_job_id=uuid4() if wrong_expected_job else None,
        )
    assert owner.await_count == (0 if wrong_expected_job else 1)


@pytest.mark.asyncio
async def test_unselected_legacy_route_does_not_resolve_owner(monkeypatch):
    session = SimpleNamespace(
        scalar=AsyncMock(return_value=True), execute=AsyncMock(return_value=Rows(None))
    )
    owner = AsyncMock(side_effect=AssertionError("legacy route has no staged owner"))
    monkeypatch.setattr(routes, "owner", owner)
    assert await routes.selected_route(session, uuid4()) is None
    owner.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["run_id", "job_id", "scope_id", "kind", "version"])
async def test_public_route_still_rejects_each_owner_binding_mismatch(monkeypatch, field):
    from nexus.agents.research_stages.protocol import ProtocolRejected

    run_id, job_id, scope_id = uuid4(), uuid4(), uuid4()
    run = SimpleNamespace(id=run_id)
    job = SimpleNamespace(id=job_id, payload={"run_id": str(run_id)})
    row = {
        "run_id": run_id,
        "job_id": job_id,
        "scope_id": scope_id,
        "kind": "formal",
        "version": routes.VERSION,
        "platform_binding": None,
    }
    row[field] = uuid4() if field.endswith("_id") else "invalid"

    async def get(model, identity):
        return run if model is AgentResearchRunRecord else job

    session = SimpleNamespace(
        scalar=AsyncMock(return_value=True), execute=AsyncMock(return_value=Rows(row)), get=get
    )
    monkeypatch.setattr(routes, "owner", AsyncMock(return_value=(scope_id, "formal")))
    with pytest.raises(ProtocolRejected, match="STAGED_ROUTE_BINDING_INVALID"):
        await routes.selected_route(session, job_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["formal", "independent"])
@pytest.mark.parametrize(
    "owner_fault", [None, "scope", "kind", "run", "job", "version", "native", "missing_lease"]
)
async def test_public_member_runs_canonical_owner_validation_once(monkeypatch, kind, owner_fault):
    from nexus.agents.research_stages import public
    from nexus.ops.pending_probe import ProbeTrace, trace

    run_id, job_id, scope_id = uuid4(), uuid4(), uuid4()
    now = datetime(2026, 11, 16, tzinfo=UTC)
    run = SimpleNamespace(id=run_id, model_config_id=uuid4())
    job = SimpleNamespace(id=job_id, payload={"run_id": str(run_id)})
    row = {
        "run_id": run_id,
        "job_id": job_id,
        "scope_id": scope_id,
        "kind": kind,
        "version": routes.VERSION,
        "platform_binding": None,
    }

    if owner_fault in {"run", "job"}:
        row[owner_fault + "_id"] = uuid4()
    if owner_fault == "version":
        row["version"] = "invalid"
    if owner_fault == "native":
        row["platform_binding"] = {}

    class Session:
        async def scalar(self, statement, *args):
            return (
                False
                if owner_fault == "native" and "nexus_sol_native_route_valid" in str(statement)
                else True
            )

        async def execute(self, statement, *args):
            sql = str(statement)
            if "JOIN research_stage_scope" in sql:
                return Rows({"job_id": job_id, "scope_id": scope_id, "closed_at": now})
            if "FROM research_stage_terminal" in sql:
                return Rows({"closed_at": now})
            if "FROM research_stage_route" in sql:
                return Rows(row)
            raise AssertionError(sql)

        async def get(self, model, identity):
            return run if model is AgentResearchRunRecord else job

        async def scalars(self, statement):
            if owner_fault == "missing_lease" and "FROM job_leases" in str(statement):
                return Rows([])
            return Rows([job])

    owner = AsyncMock(
        return_value=(
            uuid4() if owner_fault == "scope" else scope_id,
            "increment" if owner_fault == "kind" else kind,
        )
    )
    monkeypatch.setattr(proof, "owner", owner)
    monkeypatch.setattr(routes, "owner", owner)
    monkeypatch.setattr(
        platform_stage_accounting,
        "read_stage_accounting_model",
        AsyncMock(return_value=object())
        if owner_fault == "missing_lease"
        else AsyncMock(side_effect=ReachedAccounting),
    )
    member = SimpleNamespace(run_id=run_id, job_id=job_id)
    probe = ProbeTrace(stage="independent_proof", independent_proof_step="terminal_proof")
    token = trace.set(probe)
    try:
        with pytest.raises(
            ReachedAccounting if owner_fault is None else (ValueError, ProtocolRejected)
        ):
            if kind == "independent":
                await public._research_settled(
                    Session(),
                    row=SimpleNamespace(id=scope_id),
                    view=SimpleNamespace(members=(member,)),
                    now=now,
                )
            else:
                await public._selected_member_settled(
                    Session(),
                    owner_id=scope_id,
                    kind=kind,
                    member=member,
                    now=now,
                    allow_unknown_usage=False,
                )
        if owner_fault == "missing_lease":
            assert probe.terminal_proof_step == "lease_attempt"
    finally:
        trace.reset(token)
    assert owner.await_count == (0 if owner_fault in {"run", "job", "version", "native"} else 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("prefetched", [True, False])
async def test_unstaged_public_member_keeps_full_owner_and_unused_guard(monkeypatch, prefetched):
    from nexus.agents.research_stages import public
    from nexus.paper import research_failure

    run_id, job_id, scope_id = uuid4(), uuid4(), uuid4()
    now = datetime(2026, 11, 16, tzinfo=UTC)
    run = SimpleNamespace(id=run_id)
    job = SimpleNamespace(
        id=job_id, payload={"run_id": str(run_id)}, result_code="MANUAL_UNUSED_RESEARCH_CANCELLED"
    )
    row = {
        "run_id": run_id,
        "job_id": job_id,
        "scope_id": scope_id,
        "kind": "formal",
        "version": routes.VERSION,
        "platform_binding": None,
    }

    calls = []
    if prefetched:
        monkeypatch.setattr(public, "unstaged_route", lambda *_: True)

    class Session:
        async def scalar(self, statement, *args):
            return None if "SELECT 1 FROM research_stage_member" in str(statement) else True

        async def execute(self, *args):
            calls.append(args)
            return Rows(row)

        async def get(self, model, identity):
            return run if model is AgentResearchRunRecord else job

    owner = AsyncMock(return_value=(scope_id, "formal"))
    unused = AsyncMock()
    monkeypatch.setattr(routes, "owner", owner)
    monkeypatch.setattr(research_failure, "require_unused_research_member_closed", unused)
    member = SimpleNamespace(run_id=run_id, job_id=job_id)
    await public._selected_member_settled(
        Session(),
        owner_id=scope_id,
        kind="formal",
        member=member,
        now=now,
        allow_unknown_usage=False,
    )
    assert len(calls) == (1 if prefetched else 2)
    owner.assert_awaited_once()
    unused.assert_awaited_once()
    assert unused.await_args.kwargs == {"owner_id": scope_id, "member": member, "now": now}


@pytest.mark.asyncio
@pytest.mark.parametrize("current_schema", [True, False])
async def test_cycle_reuses_only_absence_for_already_terminal_jobs(monkeypatch, current_schema):
    from nexus.agents.research_stages import public

    run_ids = [uuid4(), uuid4()]
    jobs = [
        SimpleNamespace(id=uuid4(), status="succeeded", payload={"run_id": str(run_id)})
        for run_id in run_ids
    ]
    now = datetime(2026, 11, 16, tzinfo=UTC)
    cycle_id = uuid4()
    session = SimpleNamespace(
        scalar=AsyncMock(return_value="research_stage_route"),
        scalars=AsyncMock(return_value=jobs),
        execute=AsyncMock(return_value=[(jobs[0], True), (jobs[1], False)]),
    )
    original = AsyncMock(return_value=set(run_ids))
    selected = AsyncMock()
    monkeypatch.setattr(public.manual_request, "_legacy_require_cycle_jobs_settled", original)
    monkeypatch.setattr(public, "uses_current_stage_schema", AsyncMock(return_value=current_schema))
    monkeypatch.setattr(public, "_selected_member_settled", selected)

    await public._cycle_settled(session, cycle_id=cycle_id, now=now)

    original.assert_awaited_once_with(session, cycle_id=cycle_id, now=now, _sealed_runs=set())
    checked_jobs = {call.kwargs["member"].job_id for call in selected.await_args_list}
    assert checked_jobs == ({jobs[1].id} if current_schema else {job.id for job in jobs})
    assert all(call.kwargs["owner_id"] == cycle_id for call in selected.await_args_list)
    if current_schema:
        statement = str(session.execute.await_args.args[0])
        assert "jobs.status IN" in statement and "EXISTS" in statement
        assert "public.research_stage_route.job_id = jobs.id" in statement


@pytest.mark.asyncio
@pytest.mark.parametrize("duplicate", [False, True])
async def test_prefetched_cycle_still_requires_exact_job_and_selected_closeout(
    monkeypatch, duplicate
):
    from nexus.agents.research_stages import public

    cycle_id, run_id = uuid4(), uuid4()
    job = SimpleNamespace(id=uuid4(), status="succeeded", payload={"run_id": str(run_id)})
    stage_jobs = [(job, False)]
    if duplicate:
        stage_jobs.append((SimpleNamespace(payload=job.payload, job_type="unrelated"), True))
    prefetched = SimpleNamespace(stage_jobs=stage_jobs)
    session = SimpleNamespace(execute=AsyncMock())
    monkeypatch.setattr(
        public.manual_request,
        "_legacy_require_cycle_jobs_settled",
        AsyncMock(return_value={run_id}),
    )
    monkeypatch.setattr(public, "uses_current_stage_schema", AsyncMock(return_value=True))
    selected = AsyncMock()
    monkeypatch.setattr(public, "_selected_member_settled", selected)
    kwargs = {"cycle_id": cycle_id, "now": datetime(2026, 11, 16, tzinfo=UTC)}
    if duplicate:
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            await public._cycle_settled(session, _terminal_runs=prefetched, **kwargs)
        selected.assert_not_awaited()
    else:
        await public._cycle_settled(session, _terminal_runs=prefetched, **kwargs)
        selected.assert_awaited_once()
        assert selected.await_args.kwargs["member"].job_id == job.id
    session.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("companion_selected", [False, True])
async def test_zero_stage_requires_the_original_route_for_all_three_members(
    monkeypatch, companion_selected
):
    from nexus.paper import zero_stage_disposition as disposition

    now = datetime(2026, 11, 16, tzinfo=UTC)
    row = SimpleNamespace(id=uuid4(), contract_version=3, mode="research_and_monitor")
    members = [
        SimpleNamespace(run_id=uuid4(), job_id=uuid4(), usage_known=known)
        for known in (False, True, True)
    ]
    view = SimpleNamespace(status="unknown", research=SimpleNamespace(members=members))
    terminal = AsyncMock(
        return_value=SimpleNamespace(
            empty_authorizations=True,
            known=False,
            budget_settled=False,
            cleanup_confirmed=False,
            orphan=False,
        )
    )
    companion = AsyncMock(return_value=companion_selected)
    monkeypatch.setattr(disposition, "read_terminal_proof", terminal)
    monkeypatch.setattr(disposition, "_selected_member_settled", companion)
    session = object()

    if companion_selected:
        result = await disposition.proof(session, row=row, view=view, now=now)
        assert result["run_id"] == str(members[0].run_id)
        assert [c.kwargs["member"] for c in companion.await_args_list] == members[1:]
    else:
        with pytest.raises(ValueError, match=disposition.BLOCKED):
            await disposition.proof(session, row=row, view=view, now=now)
        companion.assert_awaited_once()
    terminal.assert_awaited_once_with(
        session,
        run_id=members[0].run_id,
        now=now,
        close_empty_unknown=True,
        expected_owner=(row.id, "independent"),
        expected_job_id=members[0].job_id,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid_shape", [False, True])
async def test_zero_stage_disposition_has_its_own_probe_step(monkeypatch, invalid_shape):
    from nexus.ops.pending_probe import ProbeTrace, probe_terminal_proof_step, trace
    from nexus.paper import zero_stage_disposition as disposition

    row = SimpleNamespace(id=uuid4(), contract_version=3, mode="research_and_monitor")
    members = [
        SimpleNamespace(run_id=uuid4(), job_id=uuid4(), usage_known=known)
        for known in (False, True, True)
    ]
    view = SimpleNamespace(
        status="unknown",
        research=SimpleNamespace(members=members if not invalid_shape else []),
    )

    async def terminal(*args, **kwargs):
        probe_terminal_proof_step("cleanup")
        return None

    monkeypatch.setattr(disposition, "read_terminal_proof", terminal)
    probe = ProbeTrace(stage="independent_proof", independent_proof_step="terminal_proof")
    token = trace.set(probe)
    try:
        with pytest.raises(ValueError, match=disposition.BLOCKED):
            await disposition.proof(object(), row=row, view=view, now=datetime.now(UTC))
        assert probe.terminal_proof_step == "member_disposition"
    finally:
        trace.reset(token)


@pytest.fixture
def historical_request(monkeypatch):
    from nexus.agents.research_stages import public
    from nexus.paper import independent_unknown_proof as historical

    row = SimpleNamespace(
        id=uuid4(), account_id=uuid4(), contract_version=3, mode="research_and_monitor"
    )
    member = SimpleNamespace(run_id=uuid4(), job_id=uuid4(), usage_known=False)
    view = SimpleNamespace(
        cycle_id=None,
        status="unknown",
        code="MANUAL_RESULT_UNKNOWN",
        research=SimpleNamespace(members=[member]),
    )
    statuses = ["queued", "preparing", "active", "unknown"]
    session = SimpleNamespace(
        scalars=AsyncMock(return_value=statuses), execute=AsyncMock(return_value=[])
    )
    close = AsyncMock(return_value=True)
    monkeypatch.setattr(historical, "read_manual_request", AsyncMock(return_value=view))
    monkeypatch.setattr(public, "_selected_member_settled", close)
    return session, row, member, close


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["corrupt", "late"])
async def test_historical_digests_preserve_original_rows_and_recheck_changes(
    historical_request, change
):
    from nexus.jobs.models import job_input_hash
    from nexus.paper import independent_unknown_acceptance as acceptance

    session, row, _, _ = historical_request
    now = datetime(2026, 11, 16, tzinfo=UTC)
    original = [
        ("jobs", '{"a": 2}'),
        ("research_stage_observation", '{"verified": null}'),
        ("jobs", '{"a": 1}'),
        ("jobs", '{"a": 2}'),
    ]
    changed = list(original)
    if change == "late":
        changed.append(("research_stage_cleanup", '{"confirmed": true}'))
    else:
        changed[1] = ("research_stage_observation", '{"verified": false}')
    session.execute.side_effect = [original, list(reversed(original)), changed]
    first = await acceptance.independent_unknown_proof(session, row=row, now=now)
    assert first["facts"] == {
        table: job_input_hash(
            {"rows": sorted(value for source, value in original if source == table)}
        )
        for table in acceptance.FACT_FILTERS
    }
    payload = {**first, "proof_hash": job_input_hash(first)}
    event = acceptance.AuditChainInput(
        event_seq=1,
        occurred_at=now,
        actor_id=acceptance.ACTOR,
        action=acceptance.ACTION,
        schema_version=acceptance.SCHEMA,
        payload=payload,
    )
    canonical = acceptance.canonical_audit_event(event)
    audit = SimpleNamespace(
        **event.model_dump(),
        canonical_event=canonical,
        chain_version="audit_jcs_sha256_v1",
        previous_hash="0" * 64,
        event_hash=acceptance.audit_event_hash("0" * 64, canonical),
    )
    session.scalar = AsyncMock(return_value=None)
    args = dict(row=row, audit=audit, now=now, admission=False)
    assert await acceptance._validate(session, **args) == payload["proof_hash"]
    with pytest.raises(ValueError, match=acceptance.BLOCKED):
        await acceptance._validate(session, **args)
    assert session.execute.await_count == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("selected", [False, True])
async def test_historical_proof_uses_native_closure_with_no_legacy_fallback(
    monkeypatch, historical_request, selected
):
    from nexus.jobs.models import job_input_hash
    from nexus.paper import independent_unknown_proof as historical

    now = datetime(2026, 11, 16, tzinfo=UTC)
    session, row, member, close = historical_request
    close.return_value = selected
    duplicate = AsyncMock(side_effect=AssertionError("duplicate preliminary owner resolution"))
    monkeypatch.setattr(historical, "selected_route", duplicate, raising=False)

    if selected:
        result = await historical.independent_unknown_proof(session, row=row, now=now)
        assert result["unknown_run_ids"] == [str(member.run_id)]
        session.scalars.assert_awaited_once()
        session.execute.assert_awaited_once()
        assert result["facts"] == {
            table: job_input_hash({"rows": []}) for table in historical.FACT_FILTERS
        }
        statement, params = session.execute.await_args.args
        assert params == {
            "request": row.id,
            "runs": [member.run_id],
            "run_strings": [str(member.run_id)],
            "jobs": [member.job_id],
        }
        assert str(statement).count("UNION ALL") == len(historical.FACT_FILTERS) - 1
        for table, predicate in historical.FACT_FILTERS.items():
            assert f"FROM {table} t WHERE {predicate}" in str(statement)
    else:
        with pytest.raises(ValueError, match=historical.BLOCKED):
            await historical.independent_unknown_proof(session, row=row, now=now)
        session.execute.assert_not_awaited()
    close.assert_awaited_once_with(
        session,
        owner_id=row.id,
        kind="independent",
        member=member,
        now=now,
        allow_unknown_usage=True,
    )
    duplicate.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["default", "selected", "invalid"])
async def test_account_history_selects_closed_proof_without_changing_other_members(
    monkeypatch, mode
):
    from nexus.agents.research_stages import closed_formal, public
    from nexus.agents.research_stages.protocol import ProtocolRejected

    cycle_id, account_id = uuid4(), uuid4()
    run_ids = [uuid4(), uuid4()]
    jobs = [
        SimpleNamespace(id=uuid4(), status="succeeded", payload={"run_id": str(run)})
        for run in run_ids
    ]
    now = datetime(2026, 12, 11, tzinfo=UTC)
    session = SimpleNamespace(execute=AsyncMock(return_value=[(job, False) for job in jobs]))
    legacy = AsyncMock(return_value=run_ids)
    full = AsyncMock()
    classify = AsyncMock(side_effect=lambda *a, **kw: kw["run_id"] == run_ids[0])
    closed = AsyncMock(
        side_effect=ProtocolRejected("CLOSED_FORMAL_EXECUTION_INVALID")
        if mode == "invalid"
        else None
    )
    monkeypatch.setattr(public.manual_request, "_legacy_require_cycle_jobs_settled", legacy)
    monkeypatch.setattr(public, "uses_current_stage_schema", AsyncMock(return_value=True))
    monkeypatch.setattr(public, "_selected_member_settled", full)
    monkeypatch.setattr(closed_formal, "closed_formal_execution_applicable", classify)
    monkeypatch.setattr(closed_formal, "read_closed_formal_execution", closed)
    kwargs = dict(cycle_id=cycle_id, now=now)
    if mode != "default":
        kwargs["_closed_execution_account"] = account_id
    if mode == "invalid":
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            await public._cycle_settled(session, **kwargs)
        full.assert_not_awaited()
    else:
        await public._cycle_settled(session, **kwargs)
        assert [call.kwargs["member"].run_id for call in full.await_args_list] == (
            run_ids if mode == "default" else run_ids[1:]
        )
    legacy.assert_awaited_once_with(session, cycle_id=cycle_id, now=now, _sealed_runs=set())
    if mode == "default":
        classify.assert_not_awaited()
        closed.assert_not_awaited()
    else:
        closed.assert_awaited_once_with(
            session,
            account_id=account_id,
            cycle_id=cycle_id,
            run_id=run_ids[0],
            job_id=jobs[0].id,
            now=now,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    ["closed", "unknown", "failed", "used", "manual", "unbound", "other_skip", "active", "late"],
)
async def test_unused_formal_closure_requires_the_original_receipt_and_no_stage(monkeypatch, case):
    from nexus.agents.research_stages import closed_formal as reader
    from nexus.paper import research_failure

    run = SimpleNamespace(
        id=uuid4(),
        actor_id="local-agent-paper-cycle",
        status="failed" if case == "failed" else "abstained",
        settled_cost_usd=None if case == "unknown" else 0,
        input_tokens=int(case == "used"),
        output_tokens=0,
    )
    job = SimpleNamespace(
        id=uuid4(),
        status="skipped",
        result_code="OTHER" if case == "other_skip" else "MANUAL_UNUSED_RESEARCH_CANCELLED",
    )
    session = SimpleNamespace(
        get=AsyncMock(side_effect=lambda model, _: job if model is Job else run),
        scalar=AsyncMock(side_effect=[case != "active", case != "late"]),
    )
    route = {"version": routes.VERSION, "platform_binding": None if case == "unbound" else "native"}
    monkeypatch.setattr(reader, "_selected_route_row", AsyncMock(return_value=route))
    monkeypatch.setattr(
        reader, "_events", AsyncMock(return_value=[SimpleNamespace(to_status="failed")])
    )
    monkeypatch.setattr(
        reader,
        "manual_request_for_cycle",
        AsyncMock(return_value=job if case == "manual" else None),
    )
    ids = dict(cycle_id=uuid4(), run_id=run.id, job_id=job.id)
    eligible = case in {"closed", "late"}
    assert await reader.closed_formal_execution_applicable(session, **ids) is eligible
    if not eligible:
        return
    owner, close = AsyncMock(), AsyncMock()
    member, account, now = object(), uuid4(), datetime(2026, 12, 22, tzinfo=UTC)
    receipt = AsyncMock(return_value=(job, member))
    monkeypatch.setattr(research_failure, "unused_cancellation_facts", receipt)
    monkeypatch.setattr(research_failure, "require_unused_research_member_closed", close)
    monkeypatch.setattr(reader, "_closed_formal_owner", owner)
    with pytest.raises(ProtocolRejected) if case == "late" else nullcontext():
        await reader.read_closed_formal_execution(session, account_id=account, now=now, **ids)
    receipt.assert_awaited_once_with(session, run, now)
    owner.assert_awaited_once_with(
        session, run=run, job=job, account_id=account, cycle_id=ids["cycle_id"], unused=True
    )
    close.assert_awaited_once_with(session, owner_id=ids["cycle_id"], member=member, now=now)
    sql, params = session.scalar.await_args.args
    assert params == {"run": run.id, "job": job.id, "cycle": ids["cycle_id"]}
    for table in ("member", "authorization", "observation", "verification", "cleanup", "terminal"):
        assert "NOT EXISTS (SELECT FROM research_stage_" + table in str(sql)


@pytest.mark.asyncio
async def test_history_catalog_does_not_reuse_schema_across_transactions():
    from nexus.agents.research_stages.catalog import stage_catalog_scope, uses_current_stage_schema

    transaction = SimpleNamespace(is_active=True)
    session = SimpleNamespace(
        sync_session=SimpleNamespace(get_transaction=lambda: transaction),
        in_nested_transaction=lambda: False,
        is_active=True,
        scalar=AsyncMock(side_effect=[True, False]),
    )

    with stage_catalog_scope(session):
        assert await uses_current_stage_schema(session)
        assert await uses_current_stage_schema(session)
        transaction = SimpleNamespace(is_active=True)
        assert not await uses_current_stage_schema(session)

    assert not await uses_current_stage_schema(session)
    assert session.scalar.await_count == 2


@pytest.mark.asyncio
async def test_history_route_read_reuses_catalog_but_rechecks_native_binding():
    from nexus.agents.research_stages.catalog import stage_catalog_scope

    job_id = uuid4()
    route = {
        "job_id": job_id,
        "run_id": uuid4(),
        "scope_id": uuid4(),
        "kind": "formal",
        "version": routes.VERSION,
        "platform_binding": {"version": 1},
    }
    transaction = SimpleNamespace(is_active=True)
    observed = [dict(route, binding_valid=True), dict(route, binding_valid=False)]
    session = SimpleNamespace(
        sync_session=SimpleNamespace(get_transaction=lambda: transaction),
        in_nested_transaction=lambda: False,
        is_active=True,
        scalar=AsyncMock(return_value=True),
        execute=AsyncMock(side_effect=[Rows(row) for row in observed]),
    )

    with stage_catalog_scope(session):
        assert await routes._selected_route_row(session, job_id) == route
        with pytest.raises(ProtocolRejected, match="PLATFORM_NATIVE_ROUTE_INVALID"):
            await routes._selected_route_row(session, job_id)

    assert session.scalar.await_count == 1
    assert session.execute.await_count == 2
    for call in session.execute.await_args_list:
        assert "nexus_sol_native_route_valid" in str(call.args[0])


@pytest.mark.asyncio
async def test_empty_formal_member_needs_this_checks_own_seal(monkeypatch):
    from nexus.agents.research_stages import public

    cycle_id, run_id = uuid4(), uuid4()
    job = SimpleNamespace(id=uuid4(), status="failed", payload={"run_id": str(run_id)})
    session = SimpleNamespace(execute=AsyncMock(return_value=[(job, False)]))
    receipts = [run_id, uuid4(), run_id]

    async def jobs(db, *, _sealed_runs, **kwargs):
        assert db is session and not _sealed_runs
        _sealed_runs.add(receipts.pop(0))
        return {run_id}

    monkeypatch.setattr(public.manual_request, "_legacy_require_cycle_jobs_settled", jobs)
    monkeypatch.setattr(public, "uses_current_stage_schema", AsyncMock(return_value=True))
    monkeypatch.setattr(
        public.history_seal, "_empty_stopped_terminal", AsyncMock(return_value=True)
    )
    args = dict(cycle_id=cycle_id, now=datetime(2026, 11, 16, tzinfo=UTC))
    reread = AsyncMock(return_value=False)
    monkeypatch.setattr(public.history_seal, "legacy_research_sealed", reread)
    await public._cycle_settled(session, **args)
    with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
        await public._cycle_settled(session, **args)
    reread.assert_not_awaited()
    with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
        await public._cycle_settled(session, read_only=True, **args)
    reread.assert_awaited_once_with(session, run_id=run_id, read_only=True, **args)
