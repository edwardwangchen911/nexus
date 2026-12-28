"""Recognize existing budgeted v5 receipts without replay or cost inference."""

from contextlib import asynccontextmanager
from decimal import Decimal

import httpx
import pytest
from integration.test_budgeted_single_sol_lifecycle_pg import hold, prepared_owner
from integration.test_single_sol_request_pg import install_sol_http
from nexus import worker
from nexus.agents import platform_native
from nexus.api.routes.workbench import workbench_read_session
from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.monitoring.durable_sec_permission import SecRequestFence
from nexus.ops.manual_paper_host import peek_manual_request
from nexus.paper.independent_unknown_acceptance import (
    independent_unknown_accepted,
    read_independent_disposition,
    require_independent_execution_open,
    require_shared_single_sol_send_history,
)
from nexus.paper.independent_unknown_proof import (
    _FACT_ROWS,
    FACT_FILTERS,
    independent_unknown_proof,
)
from nexus.paper.manual_entry import read_configured_manual_request
from nexus.paper.manual_request import (
    require_manual_request_history,
    require_no_running_manual_request,
)
from nexus.paper.research_request import finish_research_request
from nexus.paper.single_sol_owner import binding_for
from nexus.persistence.models.manual_paper import ManualPaperRequest
from nexus.workbench.read_service import WorkbenchReadService
from sqlalchemy import text


async def _append_frozen_receipt(db, row, member):
    """Reproduce the old wire format, without using the application proof builder."""
    params = {
        "request": row.id,
        "runs": [member.run_id],
        "run_strings": [str(member.run_id)],
        "jobs": [member.job_id],
    }
    values = {key: [] for key in FACT_FILTERS}
    for table, value in await db.execute(_FACT_ROWS, params):
        values[table].append(value)
    binding = binding_for(row)
    proof = {
        "account_id": str(row.account_id),
        "request_id": str(row.id),
        "contract_version": 5,
        "unknown_run_ids": [str(member.run_id)],
        "facts": {k: job_input_hash({"rows": sorted(v)}) for k, v in values.items()},
        "disposition": "historical_occupancy_only_usage_and_budget_preserved",
        "shared_single_sol": {
            "intent_hash": binding.intent_hash,
            "protection_context_hash": binding.protection_context_hash,
        },
    }
    return await append_audit_event(
        db,
        actor_id="local-user:independent-unknown-acceptance",
        action="paper.independent_unknown.accepted",
        schema_version="budgeted_sol_unknown_accept_v1",
        payload={**proof, "proof_hash": job_input_hash(proof)},
        occurred_at=await db.scalar(text("SELECT clock_timestamp()")),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("routine", [True, False])
async def test_v5_observes_only_original_execution_disposition(
    migrated_database_url, tmp_path, monkeypatch, routine
):
    factory, settings, store, request_id, member, call, _ = await prepared_owner(
        migrated_database_url, tmp_path, monkeypatch, routine=routine
    )
    install_sol_http(monkeypatch, store)
    sends = []

    def fail_response(request):
        sends.append(request.url.path)
        raise httpx.ReadTimeout("isolated fixture")

    monkeypatch.setattr(
        platform_native,
        "native_http_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(fail_response)),
    )

    async def read():
        async with asynccontextmanager(workbench_read_session)(factory) as session:
            session.info["engine_settings"] = settings
            session.info["sec_exhibit_store"] = store
            now = await session.scalar(text("SELECT clock_timestamp()"))
            response = await WorkbenchReadService(session, now).read()
            assert response.execution_locked
            scope = next(s for s in response.activity.scopes if s.mode == "research_only")
            view = await read_configured_manual_request(session, settings, request_id=request_id)
            assert scope.request_id == request_id
            assert view.status == scope.status == "unknown"
            assert not view.research.members[0].usage_known
            assert await hold(session, member.run_id) == ("reserved", Decimal("2.12192"), None)
            return scope.occupancy, view.independent_disposition

    try:
        assert await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, request_id)
            view = await finish_research_request(db, row=row)
            assert view.status == "unknown"
        assert await read() == ("unresolved", None)
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, request_id)
            now = await db.scalar(text("SELECT clock_timestamp()"))
            with pytest.raises(ValueError, match="INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"):
                await independent_unknown_proof(db, row=row, now=now)
            await _append_frozen_receipt(db, row, member)
        assert await read() == ("released", "unknown_acknowledged")
        fence = SecRequestFence(factory, member.run_id, native_research=True)
        async with factory.begin() as db:
            assert (
                await db.scalar(
                    text("SELECT stopped FROM research_stage_scope WHERE id=:id"),
                    {"id": request_id},
                )
                is True
            )
            with pytest.raises(ValueError, match="INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"):
                await require_independent_execution_open(db, request_id=request_id)
        with pytest.raises(ValueError, match="PLATFORM_NATIVE_ROUTE_INVALID"):
            await fence.acquire(httpx.Request("POST", "http://127.0.0.1/responses"))
        assert fence.session is None
        # Admission cannot rely on the earlier presentation snapshot or wait on a writer.
        async with factory.begin() as writer:
            await writer.execute(
                text("SELECT id FROM research_stage_scope WHERE id=:id FOR UPDATE"),
                {"id": request_id},
            )
            async with factory() as reader:
                row = await reader.get(ManualPaperRequest, request_id)
                now = await reader.scalar(text("SELECT clock_timestamp()"))
                with pytest.raises(ValueError, match="INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"):
                    await independent_unknown_accepted(reader, row, now=now)

        # Corruption in the isolated copy must override an otherwise authentic receipt.
        for mutation in (
            "UPDATE research_stage_scope SET stopped=false WHERE id=:request",
            "DELETE FROM research_stage_cleanup WHERE run_id=:run",
            "UPDATE agent_daily_budget_reservations SET reserved_usd=reserved_usd-0.01 "
            "WHERE run_id=:run",
            "DELETE FROM routine_budget_scopes"
            if routine
            else "DELETE FROM single_sol_budget_scopes",
            "UPDATE audit_events SET schema_version='single_sol_unknown_accept_v1' "
            "WHERE schema_version='budgeted_sol_unknown_accept_v1'",
        ):
            async with factory() as db:
                await db.execute(text("SET LOCAL session_replication_role=replica"))
                await db.execute(text(mutation), {"request": request_id, "run": member.run_id})
                row = await db.get(ManualPaperRequest, request_id)
                now = await db.scalar(text("SELECT clock_timestamp()"))
                assert await read_independent_disposition(db, row, now=now) == "recheck_required"
                with pytest.raises(ValueError, match="INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"):
                    await require_independent_execution_open(db, request_id=request_id)
                with pytest.raises(ValueError):
                    await require_shared_single_sol_send_history(
                        db, account_id=row.account_id, now=now
                    )
                await db.rollback()
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, request_id)
            now = await db.scalar(text("SELECT clock_timestamp()"))
            assert await independent_unknown_accepted(db, row, now=now)
            await require_manual_request_history(db, account_id=row.account_id, now=now)
            await require_no_running_manual_request(db, account_id=row.account_id)
            await require_shared_single_sol_send_history(db, account_id=row.account_id, now=now)
            assert await peek_manual_request(db, account_id=row.account_id) is None
            with pytest.raises(ValueError, match="INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"):
                await require_independent_execution_open(db, request_id=request_id)
        # Acceptance cannot fund another research run by freeing the original reserve.
        with pytest.raises(ValueError, match="SINGLE_SOL_NATURAL_BUDGET_PROTECTED"):
            await call(
                "inspect-single-sol-intent",
                "--instrument-id",
                str(member.instrument_id),
                "--admission-policy",
                "shared-budget",
            )
        async with factory.begin() as db:
            # A newly duplicated receipt must invalidate the next request.
            row = await db.get(ManualPaperRequest, request_id)
            await _append_frozen_receipt(db, row, member)
        assert await read() == ("unresolved", "recheck_required")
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
