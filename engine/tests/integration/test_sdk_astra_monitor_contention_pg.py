"""Concurrent formal Astra Worker and scan. Only the SDK transport and inputs are synthetic."""

import asyncio
from contextlib import ExitStack
from datetime import datetime, timedelta

import pytest
from helpers.paper_batch import CALENDAR_ID
from integration.test_sdk_astra_budget_pg import _research_only_claim, prepare_sdk_astra_slot
from nexus import worker
from nexus.agents import codex_staged
from nexus.agents.research_stages.executor import StagedFinalizationFailed
from nexus.agents.research_stages.formal_defer import FormalGrantLockBusy
from nexus.agents.research_stages.protocol import StagedProtocol, stage_evidence
from nexus.jobs.repository import LeaseLostError
from nexus.monitoring import reconciliation
from nexus.monitoring.host import PriceMonitorCoordinator
from nexus.ops.research_monitor import scan_configured_once
from nexus.paper import preparation_unknown_ack, target_service
from nexus.paper.account_transaction_turn import account_transaction_turn
from nexus.persistence.session import session_factory
from sqlalchemy import text


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["success", "deadline", "lost_lease", "account", "budget"])
async def test_formal_grant_waits_for_same_account_scan_before_opening_transaction(
    migrated_database_url, monkeypatch, outcome
):
    with ExitStack() as stack:
        settings, result, clock = await prepare_sdk_astra_slot(
            migrated_database_url, monkeypatch, sdk_stack=(stack, [])
        )
        assert result.status == "researching"
        _research_only_claim(monkeypatch, settings, clock.now())

        class TestClock(datetime):
            @classmethod
            def now(cls, tz=None):
                at = clock.now()
                return at if tz is None else at.astimezone(tz)

        monkeypatch.setattr(worker, "datetime", TestClock)
        factory = session_factory(settings)
        try:
            await _exercise(factory, settings, clock, monkeypatch, outcome)
        finally:
            await factory.kw["bind"].dispose()


async def _exercise(factory, settings, clock, monkeypatch, outcome):
    async with factory() as db:
        run, job = (
            await db.execute(
                text("SELECT run_id,job_id FROM research_stage_route ORDER BY run_id LIMIT 1")
            )
        ).one()

    account = settings.agent_paper_account_id
    held, waiting = asyncio.Event(), asyncio.Event()
    advance_to = None
    order, sent, scans = [], [], []
    reconcile = reconciliation.reconcile_account_results
    authorize = StagedProtocol.authorize
    transaction = StagedProtocol._authorize
    invoke = codex_staged.invoke_codex
    audits = preparation_unknown_ack._audits

    async def locked_reconcile(session, **kwargs):
        # require_host_admitting has already acquired the real advisory lock.
        async with factory.begin() as probe:
            assert not await target_service.try_lock_portfolio_account(probe, account)
        order.append("monitor_locked")
        held.set()
        await waiting.wait()
        assert await stage_evidence(session, run) == []
        return await reconcile(session, **kwargs)

    async def scan():
        scans.append(await scan_configured_once(settings, calendar_authority_id=CALENDAR_ID))
        order.append("monitor_committed")
        if advance_to is not None:
            # Advance both disposable clocks before yielding the account turn.
            async with factory.begin() as db:
                await clock.set(db, advance_to + timedelta(milliseconds=10))
        return scans[-1]

    monitor = PriceMonitorCoordinator(
        scan, scan_turn=lambda: account_transaction_turn(settings, account_id=account)
    )

    async def history_present(session, account_id):
        # Exercise the same-account historical grant check without creating old audit records.
        if account_id == account and held.is_set():
            return (object(),)
        return await audits(session, account_id)

    async def concurrent(protocol, claim, *, stage, **kwargs):
        nonlocal advance_to
        if stage == 1:
            if outcome == "deadline":
                advance_to = kwargs["not_after"]
                assert advance_to < claim.expires_at
            elif outcome == "lost_lease":
                advance_to = claim.expires_at
            assert protocol.sdk_astra and protocol.native_settings is None
            assert monitor.kick(clock.now())
            await asyncio.wait_for(held.wait(), timeout=10)
            order.append("grant_requested")
            waiting.set()
        return await authorize(protocol, claim, stage=stage, **kwargs)

    async def opening(protocol, claim, *, stage, **kwargs):
        if stage == 1:
            order.append("grant_transaction")
            if outcome in ("account", "budget"):
                # A separate database owner has no process-local queue. The grant
                # still needs both real locks after the scan yields its turn.
                from nexus.agents.persistence import try_lock_budget_day

                async with factory.begin() as other:
                    if outcome == "account":
                        await target_service.lock_portfolio_account(other, account)
                    else:
                        assert await try_lock_budget_day(other, clock.now().date().isoformat())
                    return await transaction(protocol, claim, stage=stage, **kwargs)
        return await transaction(protocol, claim, stage=stage, **kwargs)

    async def reply(payload, **kwargs):
        # A different DB connection must already see this stage's durable grant.
        sent.append(payload["stage"])
        async with factory() as proof:
            assert await proof.scalar(
                text("SELECT count(*) FROM research_stage_authorization WHERE run_id=:run"),
                {"run": run},
            ) == len(sent)
        return await invoke(payload, **kwargs)

    monkeypatch.setattr(reconciliation, "reconcile_account_results", locked_reconcile)
    monkeypatch.setattr(preparation_unknown_ack, "_audits", history_present)
    monkeypatch.setattr(StagedProtocol, "authorize", concurrent)
    monkeypatch.setattr(StagedProtocol, "_authorize", opening)
    monkeypatch.setattr(codex_staged, "invoke_codex", reply)
    try:
        dispatch = worker.run_agent_worker_once(
            settings, job_ids=(job,), formal_stage_capacity=True
        )
        if outcome in ("account", "budget"):
            with pytest.raises(FormalGrantLockBusy) as busy:
                await dispatch
            assert busy.value.lock == outcome
        elif outcome == "lost_lease":
            with pytest.raises(StagedFinalizationFailed) as lost:
                await dispatch
            assert isinstance(lost.value.__cause__, LeaseLostError)
        else:
            assert await dispatch
    finally:
        waiting.set()
        await monitor.close()
    assert monitor.last_diagnostic is None
    assert order == ["monitor_locked", "grant_requested", "monitor_committed", "grant_transaction"]
    assert len(scans) == 1 and scans[0]["status"] == "scanned"
    assert scans[0]["model_requests"] == scans[0]["provider_requests"] == 0
    async with factory() as db:
        results = await stage_evidence(db, run)
        if outcome == "success":
            assert sent == ["research", "critique", "synthesis"]
            assert len(results) == 3
            assert all(r["confirmed"] and r["eligible"] and r["verified"] for r in results)
        else:
            assert not sent and not results
            assert not await db.scalar(
                text("SELECT 1 FROM research_stage_authorization WHERE run_id=:run"), {"run": run}
            )
