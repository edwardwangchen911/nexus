"""A finite startup deadline rolls back the first heartbeat without dispatch."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.ops import agent_paper_research_only as handoff
from nexus.paper import history_seal
from nexus.persistence.models.runtime import WorkerHeartbeat
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from pydantic import SecretStr
from sqlalchemy import func, select


@pytest.mark.asyncio
async def test_startup_deadline_rolls_back_unpublished_heartbeat(
    migrated_database_url, monkeypatch
):
    account, attempt = uuid4(), uuid4()
    settings = EngineSettings(
        database_url=migrated_database_url,
        release_revision="a" * 40,
        agent_paper_account_id=account,
        agent_paper_formal_model_config_id=uuid4(),
        agent_paper_candidate_batch_id=uuid4(),
        agent_paper_cycle_enabled=True,
        agent_paper_manual_enabled=True,
        agent_runtime_mode="responses",
        agent_daily_budget_usd=13,
        openai_api_key=SecretStr("sk-proj-" + "synthetic-only" * 5),
        openai_extraction_model="gpt-6.1-sol",
        openai_reasoning_model="gpt-6.1-sol",
    )
    factory = session_factory(settings)
    native_timeout = asyncio.timeout
    deadlines = []

    @asynccontextmanager
    async def controlled_deadline(seconds):
        assert seconds == 29
        async with native_timeout(seconds) as deadline:
            deadlines.append(deadline)
            yield deadline

    async def expire_after_heartbeat(*args, **kwargs):
        # Deterministic expiry after the real INSERT, without a tiny wall-clock window.
        deadlines[-1].reschedule(asyncio.get_running_loop().time() - 1)
        await asyncio.sleep(0)
        raise AssertionError("expired startup was not cancelled")

    monkeypatch.setattr(asyncio, "timeout", controlled_deadline)
    monkeypatch.setattr(handoff, "publish_research_only_start", expire_after_heartbeat)
    monkeypatch.setattr(history_seal, "require_research_intake_processes_quiescent", lambda _: None)
    readback = AsyncMock()
    monkeypatch.setattr(handoff, "latest_probe_state", readback)
    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
        with pytest.raises(handoff.ResearchHandoffUnpublished) as failed:
            await handoff.start_research_only(
                settings,
                account_id=account,
                worker_id=f"agent-paper-loop-{attempt}",
                started_at=now,
                seen_at=now,
                attempt=attempt,
                source=SimpleNamespace(),
                verify_activation=lambda: None,
            )
        assert failed.value.diagnostic["failed_stage"] == "research_handoff_database_proof"
        readback.assert_not_awaited()
        async with factory.begin() as session:
            count = await session.scalar(
                select(func.count())
                .select_from(WorkerHeartbeat)
                .where(WorkerHeartbeat.worker_id.like(f"agent-paper-loop-{attempt}%"))
            )
            assert count == 0
    finally:
        await factory.kw["bind"].dispose()
