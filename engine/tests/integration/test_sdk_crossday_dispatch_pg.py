"""Check expiry after reservation and after authorization on the real SDK Worker pathway."""

from contextlib import ExitStack
from datetime import datetime
from uuid import uuid4

import pytest
from integration.test_sdk_astra_budget_pg import _research_only_claim, prepare_sdk_astra_slot
from nexus import worker
from nexus.agents import codex_staged
from nexus.agents.sdk_dispatch_history import recheck_sdk_dispatch
from nexus.paper import sdk_crossday
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import text


@pytest.mark.asyncio
async def test_crossday_readback_releases_only_its_own_dispatch_locks(
    migrated_database_url, monkeypatch
):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    account_id = uuid4()
    lock = text("SELECT pg_try_advisory_xact_lock(:key)")

    async def validate(db, *, account):
        assert account == account_id
        assert await db.scalar(lock, {"key": 2})

    monkeypatch.setattr(sdk_crossday, "require_dispatch_clear", validate)
    try:
        async with factory.begin() as db:
            assert await db.scalar(lock, {"key": 1})
            await recheck_sdk_dispatch(db, account=account_id)
            async with factory.begin() as independent:
                assert not await independent.scalar(lock, {"key": 1})
                assert await independent.scalar(lock, {"key": 2})
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("invalidate_after_ticket", [False, True])
async def test_no_submission_when_sdk_disposition_changes(
    migrated_database_url, monkeypatch, invalidate_after_ticket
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
        calls = []
        refused = []
        grants = text("SELECT count(*) FROM research_stage_authorization")

        async def check(db, *, account):
            assert account == settings.agent_paper_account_id
            assert db.info["engine_settings"] == settings
            if db.in_nested_transaction() == invalidate_after_ticket:
                refused.append(await db.scalar(grants))
                raise ValueError("SDK_DISPOSITION_CHANGED")

        async def never(payload, **kwargs):
            calls.append(payload["stage"])
            pytest.fail("provider received a rejected request")

        monkeypatch.setattr(sdk_crossday, "require_dispatch_clear", check)
        monkeypatch.setattr(codex_staged, "invoke_codex", never)
        factory = session_factory(settings)
        try:
            async with factory() as db:
                job_id = await db.scalar(
                    text("SELECT job_id FROM research_stage_route ORDER BY run_id LIMIT 1")
                )
            await worker.run_agent_worker_once(
                settings, job_ids=(job_id,), formal_stage_capacity=True
            )
            assert not calls
            assert refused == [int(invalidate_after_ticket)]
            async with factory() as db:
                assert await db.scalar(grants) == int(invalidate_after_ticket)
        finally:
            await factory.kw["bind"].dispose()
