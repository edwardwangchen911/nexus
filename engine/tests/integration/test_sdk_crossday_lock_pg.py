"""Only evidence-specific locks may survive the final SDK readback."""

from contextlib import nullcontext
from datetime import UTC
from types import SimpleNamespace
from uuid import uuid4

import pytest
from integration.test_sdk_astra_budget_pg import prepare_sdk_astra_slot
from nexus.agents.codex_formal_stage import formal_stage_job_qualified
from nexus.agents.codex_versions import BOUNDED_STAGE_BUDGET_CONFIG_VERSION
from nexus.agents.persistence import try_lock_budget_day
from nexus.agents.research_stages.routes import VERSION
from nexus.agents.sdk_dispatch_history import recheck_sdk_dispatch
from nexus.audit.service import append_audit_event
from nexus.jobs.models import QueueName
from nexus.jobs.repository import claim_next_job
from nexus.paper import sdk_crossday as gate
from nexus.paper.sdk_execution_loss import BLOCKED, fence_loss
from nexus.paper.target_service import try_lock_portfolio_account
from nexus.persistence.session import session_factory
from sqlalchemy import text


async def _prepare_scope(factory, cycle, clock):
    async with factory.begin() as db:
        rows = (
            await db.execute(
                text("""
                SELECT r.run_id, r.job_id, c.scope_id AS budget
                FROM research_stage_route r
                JOIN agent_daily_budget_reservations b ON b.run_id=r.run_id
                JOIN routine_budget_credits c ON c.run_id=r.run_id
                WHERE r.scope_id=:cycle AND r.kind='formal' ORDER BY r.run_id
                """),
                {"cycle": cycle},
            )
        ).all()
        assert len(rows) == 3 and len({row.budget for row in rows}) == 1
        # Use real attempt and lease rows. No stage is authorized or sent.
        await db.execute(text("SELECT set_config('nexus.stage_protocol',:v,true)"), {"v": VERSION})
        for row in rows:
            claim = await claim_next_job(
                db,
                queue=QueueName.GENERAL,
                worker_id="sdk-lock-test",
                now=clock.now(),
                job_ids=(row.job_id,),
                research_budget_profile=BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
                locked_job_guard=formal_stage_job_qualified,
                lease_seconds=330,
            )
            assert claim is not None
        return rows


async def _check_rows(factory, cycle, *, pinned):
    # SKIP LOCKED probes every row, rather than stopping at the first conflict.
    async with factory() as writer:
        scope = await writer.scalar(
            text("SELECT id FROM research_stage_scope WHERE id=:cycle FOR UPDATE SKIP LOCKED"),
            {"cycle": cycle},
        )
        assert scope == (None if pinned else cycle)
        for table, key, route in (
            ("agent_research_runs", "id", "run_id"),
            ("agent_daily_budget_reservations", "run_id", "run_id"),
            ("jobs", "id", "job_id"),
            ("job_attempts", "job_id", "job_id"),
            ("job_leases", "job_id", "job_id"),
        ):
            available = await writer.scalars(
                text(
                    f"SELECT {key} FROM {table} WHERE {key} IN "
                    f"(SELECT {route} FROM research_stage_route WHERE scope_id=:cycle) "
                    "FOR UPDATE SKIP LOCKED"
                ),
                {"cycle": cycle},
            )
            assert len(available.all()) == (0 if pinned else 3), table


@pytest.mark.asyncio
async def test_sdk_final_recheck_keeps_old_evidence_pinned_until_turn_exit(
    migrated_database_url, monkeypatch
):
    settings, result, clock = await prepare_sdk_astra_slot(migrated_database_url, monkeypatch)
    assert result.status == "researching"
    account_id = settings.agent_paper_account_id
    cycle = result.cycle_id
    factory = session_factory(settings)
    day = clock.now().astimezone(UTC).date().isoformat()
    checks = []

    async def events(db, account):
        # Select an existing disposable scope without fabricating a signed disposition.
        assert account == account_id
        return SimpleNamespace(payload={"cycle": str(cycle)}), object()

    async def readback(db, *, account):
        assert account == account_id and db.in_nested_transaction()
        assert await try_lock_portfolio_account(db, account)
        assert await try_lock_budget_day(db, day)
        await fence_loss(db)
        checks.append(account)

    async def audit(action, key, value, *, blocked=False):
        # Each writer runs on a separate transaction. Even positive probes roll back.
        async with factory() as writer:
            await writer.execute(text("SET LOCAL lock_timeout='1s'"))
            with pytest.raises(ValueError, match=BLOCKED) if blocked else nullcontext():
                await append_audit_event(
                    writer,
                    actor_id="sdk-lock-test",
                    action=action,
                    schema_version="lock_test_v1",
                    payload={key: str(value)},
                    occurred_at=clock.now().astimezone(UTC),
                )

    try:
        rows = await _prepare_scope(factory, cycle, clock)
        conflicts = [
            (gate.LOSS, "account", account_id),
            (gate.LOSS, "cycle", cycle),
            (gate.ACTION, "account", account_id),
            ("research.routine_budget.sdk_subscription", "scope_id", rows[0].budget),
        ]
        for row in rows:
            conflicts.extend(
                [
                    ("research.stage_failure", "run_id", row.run_id),
                    ("research.stage_failure", "job_id", row.job_id),
                ]
            )
        monkeypatch.setattr(gate, "_events", events)
        monkeypatch.setattr(gate, "require_dispatch_clear", readback)
        async with factory.begin() as sending:
            await recheck_sdk_dispatch(sending, account=account_id)
            assert checks == [account_id] and not sending.in_nested_transaction()
            await _check_rows(factory, cycle, pinned=True)
            async with factory() as monitor:
                assert await try_lock_portfolio_account(monitor, account_id)
                assert await try_lock_budget_day(monitor, day)
                await fence_loss(monitor)
            for action, key, value in conflicts:
                await audit(action, key, value, blocked=True)
                await audit(action, key, uuid4())
        await _check_rows(factory, cycle, pinned=False)
        for action, key, value in conflicts:
            await audit(action, key, value)
    finally:
        await factory.kw["bind"].dispose()
