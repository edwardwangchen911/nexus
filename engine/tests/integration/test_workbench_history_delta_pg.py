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


@pytest.mark.asyncio
async def test_history_prices_follow_single_session_authority_and_all_revisions(
    migrated_database_url,
):
    from nexus.workbench.history_versions import _versions_query
    from sqlalchemy import text

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as s:
            for query in (
                """CREATE TEMP TABLE price_bar_set_authorities
                   (price_series_manifest_id int, first_session int, last_session int)
                   ON COMMIT DROP""",
                """CREATE TEMP TABLE price_bar_records
                   (price_series_manifest_id int, instrument int, revision int) ON COMMIT DROP""",
                "INSERT INTO price_bar_set_authorities VALUES (1,1,1),(1,1,1),(2,1,2),(3,2,2)",
                "INSERT INTO price_bar_records VALUES (1,7,1),(2,7,1)",
            ):
                await s.execute(text(query))
            stamp = text(_versions_query(["price_bar_records"]).replace("public.", "pg_temp."))

            async def read():
                row = (await s.execute(stamp)).one()
                return row.total, row.digest

            original = await read()
            assert original[0] == 1
            await s.execute(
                text("UPDATE price_bar_records SET revision=2 WHERE price_series_manifest_id=2")
            )
            assert await read() == original
            await s.execute(text("INSERT INTO price_bar_records VALUES (3,9,1),(1,7,2),(1,8,2)"))
            assert (await read())[0] == 4
            await s.execute(
                text(
                    "DELETE FROM price_bar_records WHERE instrument<>7 "
                    "OR (revision=2 AND price_series_manifest_id=1)"
                )
            )
            assert await read() == original
            await s.execute(
                text("UPDATE price_bar_records SET revision=2 WHERE price_series_manifest_id=1")
            )
            changed = await read()
            assert changed[0] == 1 and changed != original
            await s.execute(
                text(
                    "UPDATE price_bar_set_authorities SET last_session=1 "
                    "WHERE price_series_manifest_id=2"
                )
            )
            assert (await read())[0] == 2
            await s.execute(
                text("DELETE FROM price_bar_set_authorities WHERE price_series_manifest_id=1")
            )
            assert (await read())[0] == 1
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_history_scope_rejects_untracked_reads_and_resets_after_close(migrated_database_url):
    from nexus.paper.agent_cycle_authority import _prior_bar_query
    from nexus.persistence.models.data import PriceBarSetAuthority
    from nexus.workbench.history_versions import inputs_supported
    from sqlalchemy import text

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    account = uuid4()
    now = datetime.now(UTC) - timedelta(minutes=1)
    authority = PriceBarSetAuthority(
        price_series_manifest_id=uuid4(), first_session=now.date(), last_session=now.date()
    )
    hidden = text("SELECT 1 FROM portfolio_diagnostic_evidence_refs LIMIT 1").execution_options(
        nexus_history_versions=True
    )
    try:
        for query in (
            text("SELECT 1 FROM price_bar_records LIMIT 1"),
            text("SELECT 1 FROM portfolio_diagnostic_evidence_refs LIMIT 1"),
            _prior_bar_query(
                PriceBarSetAuthority(
                    price_series_manifest_id=uuid4(),
                    first_session=now.date(),
                    last_session=now.date() - timedelta(days=1),
                ),
                uuid4(),
            ),
        ):
            async with reader(factory) as s:
                delta = await history_delta(s, account, now)
                assert delta and delta.active(s)
                await s.execute(_prior_bar_query(authority, uuid4()))
                assert delta.active(s)
                delta.released.add(uuid4())
                await s.execute(query)
                assert not inputs_supported(s)
                await delta.remember(s)
            assert not inputs_supported(s)
            async with reader(factory) as s:
                fresh = await history_delta(s, account, now)
                assert fresh and not fresh.released
        async with reader(factory) as s:
            delta = await history_delta(s, account, now)
            assert delta
            async with s.begin_nested() as nested:
                await s.execute(hidden)
                await nested.rollback()
            assert not inputs_supported(s)
            delta.released.add(uuid4())
            await delta.remember(s)
        key = uuid4()
        async with reader(factory) as s:
            fresh = await history_delta(s, account, now)
            assert fresh and not fresh.released
            fresh.released.add(key)
            await fresh.remember(s)
        # Simulate a server-side view. Even without a client signal the
        # relation lock prevents both initial and subsequent warm use.
        async with reader(factory) as s:
            await s.execute(hidden)
            fresh = await history_delta(s, account, now)
            assert fresh and not fresh.released
        async with reader(factory) as s:
            fresh = await history_delta(s, account, now)
            assert fresh and fresh.released == {key}
            await s.execute(hidden)
            assert not await fresh.within_window(s)
            fresh.released.add(uuid4())
            await fresh.remember(s)
        async with reader(factory) as s:
            fresh = await history_delta(s, account, now)
            assert fresh and fresh.released == {key}
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_universe_file_change_invalidates_positive_witness(
    migrated_database_url, tmp_path, monkeypatch
):
    from importlib import import_module

    module = import_module("nexus.workbench.history_delta")
    source = tmp_path / "us_liquid_v1.csv"
    source.write_bytes(module._SEED.read_bytes())
    monkeypatch.setattr(module, "_SEED", source)
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    key, account = uuid4(), uuid4()
    at = datetime.now(UTC) - timedelta(minutes=1)
    try:
        async with reader(factory) as session:
            delta = await history_delta(session, account, at)
            assert delta is not None
            delta.released.add(key)
            await delta.remember(session)
        async with reader(factory) as session:
            same = await history_delta(session, account, at)
            assert same is not None and same.released == {key}
        raw = source.read_bytes()
        source.write_bytes(b"!" + raw[1:])
        async with reader(factory) as session:
            changed = await history_delta(session, account, at)
            assert changed is not None and not changed.released
        source.unlink()
        async with reader(factory) as session:
            assert await history_delta(session, account, at) is None
    finally:
        await factory.kw["bind"].dispose()
