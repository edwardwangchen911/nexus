"""Fused reads must keep every explicit refresh and clock check in the same reader."""

import asyncio
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents import codex_formal_stage as formal
from nexus.agents import sol_price_authority as prices
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.agents.platform_profile import sol_business_model_fields
from nexus.monitoring import source_qualification as source
from nexus.paper.history_seal import terminal_proof_read_scope
from nexus.persistence.models.agents import AgentModelConfigRecord as Model
from nexus.workbench import history_versions
from nexus.workbench.snapshot_rows import snapshot_rows
from sqlalchemy import event, inspect
from sqlalchemy.dialects.postgresql import asyncpg
from sqlalchemy.engine.result import IteratorResult, SimpleResultMetaData
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import make_transient_to_detached
from unit.agents.test_sol_pricing import sol_price_record

AT = datetime(2026, 11, 5, 10, tzinfo=UTC)
OWNER = AT + timedelta(seconds=15)


@asynccontextmanager
async def reader(mode=None):
    # No engine or database. The ORM identity map, transaction and ownership are real.
    async with AsyncSession() as session:
        await session.begin()
        model = Model(id=uuid4(), created_at=AT, **sol_business_model_fields(sol_price_record()))
        make_transient_to_detached(model)
        loaded = await session.merge(model, load=False)
        assert not inspect(loaded).unloaded
        session.info[history_versions._SCOPE] = history_versions._Inputs(
            session.sync_session.get_transaction()
        )
        isolation = "read committed" if mode == "isolation" else "repeatable read"
        session.scalar = AsyncMock(
            side_effect=[isolation, "off" if mode == "writable" else "on"] * 2
        )
        with terminal_proof_read_scope(session) if mode != "ordinary" else nullcontext():
            async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
                yield session, loaded


async def profile(session, key):
    return await formal.require_formal_stage_model_profile(
        session, model_config_id=key, now=OWNER, frozen_owner=(AT, OWNER)
    )


@pytest.mark.asyncio
async def test_fresh_native_price_is_queried_and_checked_with_each_model_refresh():
    async with reader() as (session, model), snapshot_rows(session):
        seen = []

        def execute(state):
            seen.append((state.statement, state.parameters))
            return IteratorResult(
                SimpleResultMetaData(("model", "valid")), iter([(model, len(seen) == 1)])
            )

        event.listen(session.sync_session, "do_orm_execute", execute, retval=True)
        assert await profile(session, model.id) is model
        with pytest.raises(ValueError, match="CODEX_FORMAL_AUTHORITY_INVALID"):
            await profile(session, model.id)
        assert len(seen) == 2
        for statement, params in seen:
            assert statement is prices._FROZEN_MODEL_READ
            assert statement.get_execution_options()["populate_existing"] is True
            query = str(statement.compile(dialect=asyncpg.dialect()))
            assert "public.nexus_sol_frozen_price_valid(agent_model_configs.id," in query
            assert "WHERE agent_model_configs.id =" in query
            assert params == {"model": model.id, "decision": AT, "owner": OWNER}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    [
        "ordinary",
        "isolation",
        "writable",
        "task",
        "dirty",
        "savepoint",
        "store",
        "expired",
        "absent",
        "non_native",
        "cold",
    ],
)
async def test_unsupported_scope_or_missing_row_keeps_explicit_reloads(mode):
    async with reader(mode) as (session, model):
        key = model.id
        if mode == "dirty":
            model.version = model.version
        if mode == "cold":
            session.expunge(model)
        if mode == "non_native":
            # No ORM dirty flag or explicit registration schema can be assumed here.
            model.__dict__["platform_profile"] = None
        if mode == "savepoint":
            session.info[history_versions._SCOPE].supported = False
        if mode == "expired":
            session.expire(model, ["platform_profile"])

        def fetch(*args):
            if mode == "store":
                session.info["sec_exhibit_store"] = object()
            return SimpleNamespace(one_or_none=lambda: None if mode == "absent" else (model, True))

        # A positive result under a stale owner cannot mask this fresh rejection.
        session.execute = AsyncMock(side_effect=fetch)
        fresh = Model(id=key, created_at=AT, **sol_business_model_fields(sol_price_record()))
        session.get = AsyncMock(return_value=fresh)
        session.scalar = AsyncMock(return_value=False)
        with pytest.raises(ValueError, match="CODEX_FORMAL_AUTHORITY_INVALID"):
            if mode == "task":
                await asyncio.create_task(profile(session, key))
            else:
                await profile(session, key)
        assert session.execute.await_count == int(mode in {"absent", "store"})
        session.get.assert_awaited_once_with(Model, key, populate_existing=True)
        session.scalar.assert_awaited_once()
        assert "nexus_sol_frozen_price_valid" in str(session.scalar.await_args.args[0])


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["combined", "ordinary", "owner_changed"])
async def test_independent_source_requires_a_current_clock_after_frozen_price(monkeypatch, mode):
    account = uuid4()
    context = source.IndependentMonitorContext.model_construct(account_id=account)
    monkeypatch.setattr("nexus.agents.comparison_manifest.require_business_run", lambda *a: None)
    monkeypatch.setattr(source, "is_monitor_snapshot", lambda _: False)
    monkeypatch.setattr(source, "is_independent_snapshot", lambda _: True)
    monkeypatch.setattr(source, "require_independent_run", AsyncMock(return_value=context))
    async with reader(mode) as (session, model):
        run = SimpleNamespace(
            actor_id="fixture",
            data_snapshot_id=uuid4(),
            model_config_id=model.id,
            decision_time=AT,
            created_at=OWNER,
        )

        def fetch(*args):
            if mode == "owner_changed":
                session.info["sec_exhibit_store"] = object()
            return SimpleNamespace(one=lambda: (True, OWNER if mode == "owner_changed" else AT))

        session.get = AsyncMock(side_effect=[object(), model])
        session.execute = AsyncMock(side_effect=fetch)
        session.scalar = AsyncMock(side_effect=[True, AT])
        with pytest.raises(ValueError, match="MONITOR_SOURCE_INVALID"):
            await source._qualify_source(
                session, run=run, output=None, intent=None, account_id=account, now=OWNER
            )
        if mode == "combined":
            session.scalar.assert_not_awaited()
        else:
            price, clock = session.scalar.await_args_list
            assert "nexus_sol_frozen_price_valid" in str(price.args[0])
            assert "clock_timestamp()" in str(clock.args[0])
        if mode == "ordinary":
            session.execute.assert_not_awaited()
            return
        session.execute.assert_awaited_once()
        statement, params = session.execute.await_args.args
        assert "AS MATERIALIZED (SELECT public.nexus_sol_frozen_price_valid" in str(statement)
        assert "SELECT valid, clock_timestamp() FROM price" in str(statement)
        assert params == {"model": model.id, "decision": AT, "owner": OWNER}
