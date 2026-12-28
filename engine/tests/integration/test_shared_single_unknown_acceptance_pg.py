"""V5 normal acceptance retains money and blocks original execution permanently."""

from contextlib import nullcontext
from datetime import timedelta
from decimal import Decimal
from uuid import UUID

import httpx
import pytest
from integration.test_budgeted_single_sol_lifecycle_pg import hold, prepared_owner
from integration.test_single_sol_request_pg import install_sol_http
from nexus import worker
from nexus.agents import platform_native
from nexus.ops import manual_paper
from nexus.ops.manual_paper_host import claim_configured_manual_request, peek_manual_request
from nexus.paper import manual_preparation_close
from nexus.paper.independent_unknown_acceptance import (
    independent_unknown_accepted,
    require_independent_execution_open,
    require_shared_single_sol_send_history,
)
from nexus.paper.manual_request import (
    require_manual_request_history,
    require_no_running_manual_request,
)
from nexus.paper.research_request import (
    finish_research_request,
    prepare_research_request,
    require_research_jobs_settled,
)
from nexus.persistence.models.manual_paper import ManualPaperRequest
from sqlalchemy import text


@pytest.mark.asyncio
@pytest.mark.parametrize(("routine", "symbols"), [(False, 3), (True, 3), (False, 2)])
async def test_shared_single_unknown_normal_acceptance_keeps_reserve_and_new_queue(
    migrated_database_url, tmp_path, monkeypatch, routine, symbols
):
    if symbols == 2:
        from integration import test_sol_native_preparation_pg as base

        prepare_scope = base.prepare_scope

        async def smaller_fixture(*args, **kwargs):
            kwargs["symbols"] = ("AAPL", "NVDA")
            return await prepare_scope(*args, **kwargs)

        monkeypatch.setattr(base, "prepare_scope", smaller_fixture)
    factory, settings, store, request_id, member, call, _ = await prepared_owner(
        migrated_database_url, tmp_path, monkeypatch, routine=routine
    )
    install_sol_http(monkeypatch, store)
    sends = []
    from nexus.agents.research_stages import executor
    from nexus.agents.research_stages.protocol import StagedProtocol

    # Only the diagnostic stopwatch advances; real deadlines and DB clocks do not.
    diagnostic_clock = [1000.0]
    monkeypatch.setattr(executor, "perf_counter", lambda: diagnostic_clock[0], raising=False)
    original_authorize = StagedProtocol.authorize

    async def measured_authorize(*args, **kwargs):
        ticket = await original_authorize(*args, **kwargs)
        diagnostic_clock[0] += 7
        return ticket

    monkeypatch.setattr(StagedProtocol, "authorize", measured_authorize)

    def handle(request):
        sends.append(request.url.path)
        diagnostic_clock[0] += 11
        raise httpx.ReadTimeout("isolated native response unavailable")

    monkeypatch.setattr(
        platform_native,
        "native_http_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(handle)),
    )
    # OS maintenance is an isolated test substitute. All DB proof/locks and the
    # normal command parser/transaction/acceptance implementation remain real.
    monkeypatch.setattr(manual_paper, "_require_maintenance_code", lambda *_: None)
    monkeypatch.setattr(manual_paper, "preparation_service_control_lock", lambda *_: nullcontext())
    monkeypatch.setattr(
        manual_preparation_close, "require_preparation_host_stopped", lambda *_a, **_kw: None
    )
    identity_checks = []
    reject_identity_at = [None]

    def check_identity(actual):
        identity_checks.append(actual)
        if len(identity_checks) == reject_identity_at[0]:
            from nexus.paper.history_seal import ResearchProcessDiagnosticError

            raise ResearchProcessDiagnosticError("HOST_IDENTITY_UNCONFIRMED")

    monkeypatch.setattr(
        manual_preparation_close,
        "require_research_intake_processes_quiescent",
        check_identity,
    )
    monkeypatch.setattr(
        manual_preparation_close,
        "require_research_processes_quiescent",
        lambda: pytest.fail("v5 must use the existing native identity guard"),
    )
    try:
        assert await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        assert len(sends) == 1
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, request_id)
            view = await finish_research_request(db, row=row)
            assert view.status == "unknown"
            original = await hold(db, member.run_id)
            assert original == ("reserved", Decimal("2.12192"), None)
            diagnostic = await db.scalar(
                text(
                    "SELECT payload->'diagnostic' FROM agent_research_outputs "
                    "WHERE run_id=:run AND status='failed'"
                ),
                {"run": member.run_id},
            )
            assert diagnostic["timing"]["phase_elapsed_ms"] == {
                "preflight": 7000,
                "turn_run": 11000,
            }
        async with factory.begin() as db:
            with pytest.raises(ValueError):
                await require_manual_request_history(
                    db,
                    account_id=settings.agent_paper_account_id,
                    now=await db.scalar(text("SELECT clock_timestamp()")),
                )
        checked = await call("check-independent-acceptance", "--request-id", str(request_id))
        args = (
            "accept-independent-unknown",
            "--request-id",
            str(request_id),
            "--accept-unknown-effects",
            "--expected-proof-hash",
            checked.proof_hash,
        )
        # The second pre-commit identity check must roll back the whole acceptance.
        reject_identity_at[0] = 4
        with pytest.raises(ValueError, match="MANUAL_PREPARATION_CLOSE_BLOCKED"):
            await call(*args)
        from nexus.paper.independent_unknown_acceptance import _audits

        async with factory.begin() as db:
            assert not await _audits(db, request_id)
            assert await hold(db, member.run_id) == original
        reject_identity_at[0] = None
        receipt = await call(*args)
        assert not receipt.replayed
        assert (await call(*args)).replayed
        assert identity_checks == [settings] * 6
        from nexus.monitoring.durable_sec_permission import SecRequestFence

        fence = SecRequestFence(factory, member.run_id, native_research=True)
        # The header fence rejects the stopped scope first. Check the permanent
        # acceptance tombstone separately below, even for a stopped scope.
        async with factory.begin() as db:
            assert (
                await db.scalar(
                    text("SELECT stopped FROM research_stage_scope WHERE id=:id"),
                    {"id": request_id},
                )
                is True
            )
        with pytest.raises(ValueError, match="PLATFORM_NATIVE_ROUTE_INVALID"):
            await fence.acquire(httpx.Request("POST", "http://127.0.0.1/responses"))
        assert fence.session is None
        async with factory.begin() as db:
            now = await db.scalar(text("SELECT clock_timestamp()"))
            row = await db.get(ManualPaperRequest, request_id)
            assert await independent_unknown_accepted(db, row, now=now)
            assert await independent_unknown_accepted(db, row, now=now + timedelta(days=1))
            await require_manual_request_history(db, account_id=row.account_id, now=now)
            await require_research_jobs_settled(db, row=row, view=view.research, now=now)
            assert await peek_manual_request(db, account_id=row.account_id) is None
            await require_shared_single_sol_send_history(db, account_id=row.account_id, now=now)
            assert await hold(db, member.run_id) == original
            with pytest.raises(ValueError, match="INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"):
                await require_independent_execution_open(db, request_id=request_id)

        if routine:
            from sqlalchemy.exc import DBAPIError

            with pytest.raises(DBAPIError, match="ROUTINE_BUDGET_IMMUTABLE"):
                async with factory.begin() as db:
                    await db.execute(text("DELETE FROM routine_budget_scopes"))
            # A writer retaining the original execution scope prevents acceptance
            # readback; the command must not wait or certify a stale snapshot.
            async with factory.begin() as writer:
                await writer.execute(
                    text("SELECT id FROM research_stage_scope WHERE id=:id FOR UPDATE"),
                    {"id": request_id},
                )
                with pytest.raises(ValueError, match="INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"):
                    await call("check-independent-acceptance", "--request-id", str(request_id))
            # A conflicting v5 receipt may be visible only through escaped JSON.
            async with factory() as db:
                await db.begin()
                await db.execute(text("SET LOCAL session_replication_role=replica"))
                await db.execute(
                    text(
                        "UPDATE audit_events SET actor_id='other', action='other', "
                        "schema_version='other', payload='{}'::jsonb, canonical_event=replace("
                        "canonical_event,'budgeted_sol_unknown_accept_v1',"
                        "chr(92)||'u0062udgeted_sol_unknown_accept_v1') "
                        "WHERE schema_version='budgeted_sol_unknown_accept_v1' "
                        "AND payload->>'request_id' = :key"
                    ),
                    {"key": str(request_id)},
                )
                with pytest.raises(ValueError, match="INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"):
                    await require_shared_single_sol_send_history(
                        db, account_id=settings.agent_paper_account_id, now=now
                    )
                await db.rollback()
            for mutation in (
                "UPDATE manual_paper_requests SET research_profile=jsonb_set("
                "research_profile,'{single_sol,budget_day}','\"2000-01-01\"') WHERE id=:id",
                "UPDATE research_stage_route SET platform_binding='{}'::jsonb WHERE scope_id=:id",
                "UPDATE research_stage_scope SET stopped=false WHERE id=:id",
                "UPDATE jobs SET status='running',finished_at=NULL WHERE id IN "
                "(SELECT job_id FROM research_stage_route WHERE scope_id=:id)",
                "UPDATE agent_daily_budget_reservations SET reserved_usd=reserved_usd-0.01 "
                "WHERE run_id IN (SELECT run_id FROM research_stage_route WHERE scope_id=:id)",
                "DELETE FROM research_stage_cleanup WHERE run_id IN "
                "(SELECT run_id FROM research_stage_route WHERE scope_id=:id)",
                "DELETE FROM manual_paper_requests WHERE id=:id",
                "UPDATE manual_paper_requests SET "
                "account_id='00000000-0000-0000-0000-000000000099' WHERE id=:id",
                "UPDATE manual_paper_requests SET contract_version=4 WHERE id=:id",
            ):
                async with factory() as db:
                    await db.begin()
                    await db.execute(text("SET LOCAL session_replication_role=replica"))
                    await db.execute(text(mutation), {"id": request_id})
                    row = await db.get(ManualPaperRequest, request_id)
                    now = await db.scalar(text("SELECT clock_timestamp()"))
                    if row is not None:
                        with pytest.raises(ValueError):
                            await independent_unknown_accepted(db, row, now=now)
                    with pytest.raises(ValueError):
                        await require_shared_single_sol_send_history(
                            db, account_id=settings.agent_paper_account_id, now=now
                        )
                    await require_shared_single_sol_send_history(
                        db, account_id=UUID(int=100), now=now
                    )
                    with pytest.raises(ValueError):
                        await require_independent_execution_open(db, request_id=request_id)
                    await db.rollback()

        policy = ("--admission-policy", "shared-budget")
        if symbols == 3:
            # Old unknown + another full reserve + five natural obligations > 13.
            # Acceptance must not erase the old cost to make this fit.
            with pytest.raises(ValueError, match="SINGLE_SOL_NATURAL_BUDGET_PROTECTED"):
                await call(
                    "inspect-single-sol-intent",
                    "--instrument-id",
                    str(member.instrument_id),
                    *policy,
                )
            assert len(sends) == 1
            return
        offer = await call(
            "inspect-single-sol-intent", "--instrument-id", str(member.instrument_id), *policy
        )
        new = await call(
            "start-single-sol",
            "--instrument-id",
            str(member.instrument_id),
            "--idempotency-key",
            "after-v5-unknown",
            "--expected-intent-hash",
            offer.intent_hash,
            *policy,
        )
        assert new.request_id != request_id and new.status == "queued"
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, request_id)
            now = await db.scalar(text("SELECT clock_timestamp()"))
            assert await independent_unknown_accepted(db, row, now=now)
            pending = await peek_manual_request(db, account_id=row.account_id)
            assert pending.request_id == new.request_id
            await require_no_running_manual_request(db, account_id=row.account_id)
            assert await hold(db, member.run_id) == original
        assert len(sends) == 1  # New queue is not dispatched by this test.
        from nexus.paper.single_sol_owner import binding_for

        async with factory.begin() as db:
            new_row = await db.get(ManualPaperRequest, new.request_id)
            _, claimed = await claim_configured_manual_request(
                db,
                settings,
                request_id=new.request_id,
                calendar_authority_id=binding_for(new_row).calendar_id,
            )
            assert claimed
        async with factory.begin() as db:
            db.info["sec_exhibit_store"] = store
            prepared = await prepare_research_request(db, settings, request_id=new.request_id)
            next_member = prepared.research.members[0]
            assert await hold(db, next_member.run_id) == original
            row = await db.get(ManualPaperRequest, request_id)
            assert await independent_unknown_accepted(
                db, row, now=await db.scalar(text("SELECT clock_timestamp()"))
            )

        # A late/corrupt original native binding invalidates new execution, but
        # never removes the old request's permanent no-send tombstone.
        async with factory.begin() as db:
            await db.execute(text("SET LOCAL session_replication_role=replica"))
            await db.execute(
                text(
                    "UPDATE research_stage_route SET platform_binding='{}'::jsonb WHERE run_id=:run"
                ),
                {"run": member.run_id},
            )
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, request_id)
            now = await db.scalar(text("SELECT clock_timestamp()"))
            with pytest.raises(ValueError):
                await independent_unknown_accepted(db, row, now=now)
            with pytest.raises(ValueError):
                await SecRequestFence(
                    factory, None, account_id=row.account_id, native_research=True
                ).acquire(httpx.Request("POST", "http://127.0.0.1/responses"))
            with pytest.raises(ValueError, match="INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"):
                await require_independent_execution_open(db, request_id=request_id)
            assert await hold(db, member.run_id) == original
        with pytest.raises(ValueError):
            await worker.run_agent_worker_once(
                settings, job_ids=(next_member.job_id,), formal_stage_capacity=True
            )
        async with factory() as db:
            assert (
                await db.scalar(
                    text("SELECT count(*) FROM research_stage_authorization WHERE run_id=:run"),
                    {"run": next_member.run_id},
                )
                == 0
            )
        assert len(sends) == 1
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_portfolio_authorization_checks_v5_history_before_durable_ticket(
    migrated_database_url, monkeypatch, tmp_path
):
    from integration.test_sol_native_stage_pg import (
        test_normal_sol_formal_research_reconciles_monitor_plans_once as normal_research,
    )
    from nexus.agents.platform_portfolio import read_receipt
    from nexus.agents.portfolio_responses import NativePortfolioTransport
    from nexus.paper import independent_unknown_acceptance

    async def check(factory, host, portfolio, job, at, patch, case, root, env_file):
        original = NativePortfolioTransport._write_evidence
        history = independent_unknown_acceptance.require_shared_single_sol_send_history
        authorizing = False
        checks, sends = [], []

        async def before_authorization(self, claim, identity, phase, value):
            nonlocal authorizing
            authorizing = phase == "authorized"
            try:
                return await original(self, claim, identity, phase, value)
            finally:
                authorizing = False

        async def conflicted(db, *, account_id, now):
            if authorizing:
                checks.append(account_id)
                raise ValueError("INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED")
            return await history(db, account_id=account_id, now=now)

        def transport(request):
            sends.append(request.url.path)
            raise AssertionError("invalid history reached portfolio HTTP")

        patch.setattr(NativePortfolioTransport, "_write_evidence", before_authorization)
        patch.setattr(
            independent_unknown_acceptance, "require_shared_single_sol_send_history", conflicted
        )
        patch.setattr(
            platform_native,
            "native_http_client",
            lambda: httpx.AsyncClient(transport=httpx.MockTransport(transport)),
        )
        await worker.run_portfolio_synthesis_worker_once(
            host, job_ids=(job.id,), formal_stage_capacity=True
        )
        assert checks == [host.agent_paper_account_id] and not sends
        async with factory() as db:
            assert await read_receipt(db, job.id, "authorized") is None

    await normal_research(migrated_database_url, monkeypatch, tmp_path, "complete", check)


@pytest.mark.asyncio
async def test_single_authorization_checks_v5_history_before_durable_ticket(
    migrated_database_url, monkeypatch, tmp_path
):
    from nexus.agents.research_stages.protocol import StagedProtocol
    from nexus.paper import independent_unknown_acceptance

    factory, settings, store, _, member, _, _ = await prepared_owner(
        migrated_database_url, tmp_path, monkeypatch, routine=True
    )
    sends, _ = install_sol_http(monkeypatch, store)
    original = StagedProtocol._authorize
    history = independent_unknown_acceptance.require_shared_single_sol_send_history
    authorizing, checked = False, []

    async def before_authorization(self, *args, **kwargs):
        nonlocal authorizing
        authorizing = True
        try:
            return await original(self, *args, **kwargs)
        finally:
            authorizing = False

    async def conflicted(db, *, account_id, now):
        if authorizing:
            checked.append(account_id)
            raise ValueError("INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED")
        return await history(db, account_id=account_id, now=now)

    monkeypatch.setattr(StagedProtocol, "_authorize", before_authorization)
    monkeypatch.setattr(
        independent_unknown_acceptance, "require_shared_single_sol_send_history", conflicted
    )
    try:
        await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        assert checked == [settings.agent_paper_account_id] and not sends
        async with factory() as db:
            assert await db.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 0
    finally:
        await factory.kw["bind"].dispose()
