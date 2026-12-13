"""Cross-request display witnesses on independent, real RR/RO transactions."""

from contextlib import aclosing, asynccontextmanager
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.api.routes.workbench import workbench_read_session
from nexus.paper.manual_request import account_history_evidence_scope
from nexus.persistence.models.runtime import IdempotencyRecord, UsedNonce
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from nexus.workbench.history_delta import history_delta
from sqlalchemy import delete, update


@asynccontextmanager
async def reader(factory):
    async with aclosing(workbench_read_session(factory)) as rows:
        session = await anext(rows)
        with account_history_evidence_scope(session):
            async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
                yield session


@pytest.mark.asyncio
async def test_positive_only_and_all_visible_versions(migrated_database_url):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    first, account = uuid4(), uuid4()
    now = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)

    async def read(expected, *, remember=False, who=account, at=now):
        async with reader(factory) as session:
            result = await history_delta(session, who, at)
            assert result is not None and result.released == expected
            if remember:
                result.released.add(first)
                await result.remember(session)

    try:
        await read(set(), remember=True)
        await read({first})
        await read(set(), who=uuid4())
        await read(set(), at=now - timedelta(seconds=1))
        await read(set(), at=now + timedelta(days=1))
        async with factory.begin() as s:
            assert await history_delta(s, account, now) is None
            s.add(UsedNonce(key_id="test", nonce=str(uuid4()), used_at=now))
        await read({first})
        async with factory.begin() as s:
            key = uuid4()
            s.add(
                IdempotencyRecord(
                    id=key,
                    actor_id="test",
                    route="receipt",
                    idempotency_key="late",
                    request_hash="a" * 64,
                    schema_version="test",
                    response_payload={"proof": True},
                )
            )
        await read(set(), remember=True)
        await read({first})
        async with factory.begin() as s:
            await s.execute(
                update(IdempotencyRecord)
                .where(IdempotencyRecord.id == key)
                .values(response_payload={"proof": False})
            )
        await read(set(), remember=True)
        async with factory.begin() as s:
            await s.execute(delete(IdempotencyRecord).where(IdempotencyRecord.id == key))
        await read(set())
        async with reader(factory) as session:
            async with session.begin_nested():
                assert await history_delta(session, account, now) is None
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_historical_candidate_price_window_is_live_even_without_new_rows(
    migrated_database_url,
):
    from dataclasses import replace

    from nexus.persistence.models.agents import AgentModelConfigRecord
    from nexus.workbench.history_versions import read_versions

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    now = datetime.now(UTC)
    horizon = now + timedelta(minutes=30)
    try:
        async with factory.begin() as s:
            s.add(
                AgentModelConfigRecord(
                    model_id="fixture-history-window",
                    version="fixture-v1",
                    config_hash="b" * 64,
                    max_input_tokens=10,
                    max_output_tokens=5,
                    max_tool_calls=0,
                    input_usd_per_million=0,
                    output_usd_per_million=0,
                    pricing_available_at=now - timedelta(hours=1),
                    pricing_expires_at=horizon,
                )
            )
        async with reader(factory) as s:
            seen = await read_versions(s, now)
            assert seen is not None and seen.next_clock == horizon and seen.next_read == horizon
            assert not replace(seen, clock=horizon).unchanged(seen, now)
            assert not seen.unchanged(seen, horizon)
    finally:
        await factory.kw["bind"].dispose()
