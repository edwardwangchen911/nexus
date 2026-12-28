"""Synthetic append-only listing correction, explicitly consumed without rewriting history."""

import asyncio
import importlib
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import exchange_calendars
import pytest
from helpers.current_identity import MemoryStore, archives, filing, profile
from nexus.market.current_identity_storage import import_current_common_stock, read_current_identity
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.market import Instrument, InstrumentAlias, UniverseSnapshot
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import event, func, select, text


async def seed(factory, *, currency="USD", asset_type="common_stock"):
    identifier = uuid4()
    async with factory() as s, s.begin():
        s.add(
            Instrument(
                id=identifier,
                asset_type=asset_type,
                exchange="XNAS",
                currency=currency,
                risk_bucket="EQUITY",
                tick_size=None,
            )
        )
        await s.flush()
        s.add(
            InstrumentAlias(
                instrument_id=identifier,
                symbol="AAPL",
                alias_type="ticker",
                valid_from=datetime.now(UTC).date() - timedelta(days=3),
                valid_to=None,
            )
        )
    return identifier


async def database_archives(factory, path, **kw):
    # Synthetic receipts must use the same clock as import_current_common_stock.
    # A VM clock a few milliseconds behind the test runner is enough for
    # a real future-evidence rejection before the intended assertion.
    async with factory() as session:
        now = await session.scalar(select(func.clock_timestamp()))
    return archives(path, received=now.isoformat(), **kw)


def config(url):
    return EngineSettings(database_url=url).model_copy(
        update={"object_store_endpoint": "http://127.0.0.1:9000"}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("old_proof", [False, True])
async def test_listing_revision_only_changes_explicit_current_consumer(
    migrated_database_url, tmp_path, old_proof
):
    ops = importlib.import_module("nexus.ops.instrument_identity_local")
    revise = getattr(ops, "revise_listing")
    factory = session_factory(config(migrated_database_url))
    store = MemoryStore()
    identifier = await seed(factory)
    fm, sc = await database_archives(factory, tmp_path / "new")
    old_id = None
    try:
        if old_proof:
            old_fm, old_sc = await database_archives(
                factory,
                tmp_path / "old",
                fmp=profile(exchange="NASDAQ"),
                sec=filing()
                .replace(b"exch:XNYS", b"exch:XNAS")
                .replace(b"New York Stock Exchange", b"The Nasdaq Stock Market LLC"),
            )
            async with factory() as s, s.begin():
                previous = await import_current_common_stock(
                    s, store, symbol="AAPL", fmp_archive=old_fm, sec_archive=old_sc
                )
                old_id = previous.snapshot_id
        async with factory() as s:
            instrument = await s.get(Instrument, identifier)
            original_exchange = instrument.exchange
            before = await s.scalar(select(func.count()).select_from(DataSnapshot))
        first, replay = await asyncio.gather(
            revise(
                config(migrated_database_url),
                symbol="AAPL",
                fmp_archive=fm,
                sec_archive=sc,
                store=store,
            ),
            revise(
                config(migrated_database_url),
                symbol="AAPL",
                fmp_archive=fm,
                sec_archive=sc,
                store=store,
            ),
        )
        assert first.instrument_id == identifier and first.snapshot_id == replay.snapshot_id
        assert {first.status, replay.status} == {"created", "existing"}
        module = importlib.import_module("nexus.market.current_listing_revision")
        async with factory() as s:
            connection = (await s.connection()).sync_connection
            binding_queries: list[str] = []

            def track_binding(_conn, _cursor, statement, _parameters, _context, _executemany):
                if "FROM instrument_aliases" in statement or "FROM instruments" in statement:
                    binding_queries.append(statement)

            event.listen(connection, "before_cursor_execute", track_binding)
            try:
                proof = await module.read_listing_revision(s, store, snapshot_id=first.snapshot_id)
            finally:
                event.remove(connection, "before_cursor_execute", track_binding)
            assert len(binding_queries) == 1
            assert proof.original_exchange == original_exchange
            assert proof.identity.exchange == "XNYS" and proof.instrument_id == identifier
            assert (await s.get(Instrument, identifier)).exchange == original_exchange
            assert await s.scalar(select(func.count()).select_from(DataSnapshot)) == before + 1
            assert await s.scalar(select(func.count()).select_from(UniverseSnapshot)) == 0
            with pytest.raises(ValueError):
                await read_current_identity(s, store, snapshot_id=first.snapshot_id)
            if old_id:
                assert (
                    await read_current_identity(s, store, snapshot_id=old_id)
                ).identity.exchange == "XNAS"
            with pytest.raises(ValueError):
                await module.read_listing_revision(
                    s,
                    store,
                    snapshot_id=first.snapshot_id,
                    as_of=proof.checked_at - timedelta(microseconds=1),
                )
        effective = (
            exchange_calendars.get_calendar("XNYS")
            .date_to_session(datetime.now(UTC).date() + timedelta(days=7), direction="next")
            .date()
        )
        old = await ops.prepare_universe(
            config(migrated_database_url), effective_session=effective, store=store
        )
        new = await ops.prepare_universe(
            config(migrated_database_url),
            effective_session=effective,
            store=store,
            use_listing_revisions=True,
        )
        old_member = next(m for m in old["members"] if m["symbol"] == "AAPL")
        new_member = next(m for m in new["members"] if m["symbol"] == "AAPL")
        assert old_member["proof_snapshot_id"] == (str(old_id) if old_id else None)
        assert new_member["proof_snapshot_id"] == str(first.snapshot_id)
        assert new_member["listing_exchange"] == "XNYS"
        assert new_member["instrument_id"] == str(identifier)
        assert new["candidate_version"] != old["candidate_version"]
        assert len(new["members"]) == 49 and new["candidate"] is None
        assert new["historical_backtest_eligible"] is False and new["execution_locked"] is True
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["currency", "type", "cik", "raw", "fingerprint", "alias", "prior_authority"]
)
async def test_listing_revision_rejects_non_listing_conflicts(
    migrated_database_url, tmp_path, case
):
    ops = importlib.import_module("nexus.ops.instrument_identity_local")
    revise = getattr(ops, "revise_listing")
    factory = session_factory(config(migrated_database_url))
    store = MemoryStore()
    identifier = await seed(
        factory,
        currency="HKD" if case == "currency" else "USD",
        asset_type="equity_etf" if case == "type" else "common_stock",
    )
    fm, sc = await database_archives(factory, tmp_path)
    try:
        if case == "cik":
            async with factory() as s, s.begin():
                s.add(
                    InstrumentAlias(
                        instrument_id=identifier,
                        alias_type="cik",
                        symbol="654321",
                        valid_from=datetime.now(UTC).date(),
                        valid_to=None,
                    )
                )
        if case not in {"raw", "fingerprint", "alias", "prior_authority"}:
            with pytest.raises(ValueError):
                await revise(
                    config(migrated_database_url),
                    symbol="AAPL",
                    fmp_archive=fm,
                    sec_archive=sc,
                    store=store,
                )
            async with factory() as s:
                assert await s.scalar(select(func.count()).select_from(DataSnapshot)) == 0
        else:
            imported = await revise(
                config(migrated_database_url),
                symbol="AAPL",
                fmp_archive=fm,
                sec_archive=sc,
                store=store,
            )
            target_id = imported.snapshot_id
            if case == "raw":
                store.objects[next(iter(store.objects))] = b"corrupt"
            elif case == "alias":
                async with factory() as s, s.begin():
                    await s.execute(
                        text(
                            "ALTER TABLE instrument_aliases DROP CONSTRAINT "
                            "ex_instrument_aliases_ticker_instrument_period"
                        )
                    )
                    s.add(
                        InstrumentAlias(
                            instrument_id=identifier,
                            symbol="OTHER",
                            alias_type="ticker",
                            valid_from=datetime.now(UTC).date(),
                            valid_to=None,
                        )
                    )
            else:
                async with factory() as s, s.begin():
                    original = await s.get(DataSnapshot, imported.snapshot_id)
                    payload = dict(original.payload)
                    if case == "prior_authority":
                        payload["instrument_id"] = str(uuid4())
                    else:
                        payload["instrument_fingerprint"] = "0" * 64
                    bad = DataSnapshot(
                        source=original.source,
                        schema_version=original.schema_version,
                        provider_object_id=original.provider_object_id,
                        revision="tampered",
                        observed_at=original.observed_at,
                        received_at=original.received_at,
                        available_at=original.available_at,
                        payload=payload,
                    )
                    s.add(bad)
                    await s.flush()
                    if case != "prior_authority":
                        target_id = bad.id
            module = importlib.import_module("nexus.market.current_listing_revision")
            async with factory() as s:
                with pytest.raises(ValueError):
                    await module.read_listing_revision(s, store, snapshot_id=target_id)
        if case == "fingerprint":
            effective = (
                exchange_calendars.get_calendar("XNYS")
                .date_to_session(datetime.now(UTC).date() + timedelta(days=7), direction="next")
                .date()
            )
            report = await ops.prepare_universe(
                config(migrated_database_url),
                effective_session=effective,
                store=store,
                use_listing_revisions=True,
            )
            member = next(m for m in report["members"] if m["symbol"] == "AAPL")
            assert member["gap"] == "IDENTITY_PROOF_INVALID"
            assert member["proof_snapshot_id"] is None
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_revision_reader_rejects_snapshot_created_after_cutoff(
    migrated_database_url, tmp_path
):
    from sqlalchemy import event

    ops = importlib.import_module("nexus.ops.instrument_identity_local")
    factory = session_factory(config(migrated_database_url))
    await seed(factory)
    fm, sc = await database_archives(factory, tmp_path)

    def future_row(_mapper, _connection, target):
        if target.source == "current_listing_revision":
            target.created_at = datetime.now(UTC) + timedelta(days=1)

    event.listen(DataSnapshot, "before_insert", future_row)
    try:
        with pytest.raises(ValueError, match="CURRENT_LISTING_READBACK_INVALID"):
            await ops.revise_listing(
                config(migrated_database_url),
                symbol="AAPL",
                fmp_archive=fm,
                sec_archive=sc,
                store=MemoryStore(),
            )
    finally:
        event.remove(DataSnapshot, "before_insert", future_row)
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_listing_rows_reused_only_inside_readonly_snapshot(migrated_database_url, tmp_path):
    from nexus.market.current_listing_revision import (
        _BASE_IDENTITY_ROWS,
        _base_identity,
        read_listing_revision,
    )
    from nexus.workbench.snapshot_rows import snapshot_rows

    factory = session_factory(config(migrated_database_url))
    store = MemoryStore()
    await seed(factory)
    fm, sc = await database_archives(factory, tmp_path / "new")
    ops = importlib.import_module("nexus.ops.instrument_identity_local")
    result = await ops.revise_listing(
        config(migrated_database_url),
        symbol="AAPL",
        fmp_archive=fm,
        sec_archive=sc,
        store=store,
    )
    async with factory() as session, session.begin():
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        connection = (await session.connection()).sync_connection
        reads = clocks = 0

        @event.listens_for(connection, "before_cursor_execute")
        def count(_conn, _cursor, statement, _parameters, _context, _executemany):
            nonlocal reads, clocks
            reads += "jsonb_agg" in statement and "FROM instrument_aliases" in statement
            clocks += "clock_timestamp()" in statement

        async def read():
            return await read_listing_revision(session, store, snapshot_id=result.snapshot_id)

        async with snapshot_rows(session):
            first = await read()
            assert await read() == first
            assert clocks == 2
            assert reads == 1
            # Aggregate JSON returned to one consumer cannot contaminate a later read.
            params = {
                "expected_instrument_id": first.definition_instrument_id,
                "ticker": first.identity.symbol,
                "listing_day": first.checked_at.date(),
                "identity_object_id": f"identity:{first.identity.symbol}",
            }
            binding = (await session.execute(_BASE_IDENTITY_ROWS, params)).one()
            binding[5][0][1]["identity"]["cik"] = "0000000001"
            assert await read() == first
            assert reads == 1
            # Another day and a conflicting identity still run independently.
            await _base_identity(session, first.identity, first.checked_at + timedelta(days=1))
            assert reads == 2
            with pytest.raises(ValueError, match="CURRENT_LISTING_SOURCE_CONFLICT"):
                await _base_identity(
                    session,
                    first.identity.model_copy(update={"cik": "0000000001"}),
                    first.checked_at,
                )
            assert reads == 2
            # A cached join is not proof of archive integrity.
            original = store.objects.copy()
            store.objects.update(dict.fromkeys(original, b"corrupt"))
            with pytest.raises(ValueError, match="CURRENT_LISTING_READBACK_INVALID"):
                await read()
            store.objects.update(original)
            assert await read() == first
            assert reads == 2
            session.expire_all()
            assert await read() == first
            assert reads == 3
            await session.get(DataSnapshot, result.snapshot_id, populate_existing=True)
            assert await read() == first
            assert reads == 4
        assert await read() == first
        assert reads == 5
        # The rows fit without the aggregate, but the nested proofs alone
        # consume this entire budget. No other queries compete for capacity.
        aggregate_size = len(repr(binding[2:]).encode())
        assert aggregate_size > 1024
        async with snapshot_rows(session, max_bytes=aggregate_size):
            for _ in range(2):
                assert (await session.execute(_BASE_IDENTITY_ROWS, params)).one()[5]
            assert reads == 7


@pytest.mark.asyncio
async def test_locked_listing_observes_new_conflicts_and_checks_live_day(
    migrated_database_url, tmp_path
):
    from nexus.market.current_listing_revision import _base_identity, read_listing_revision
    from nexus.paper.recovery_history_inputs import locked_research_inputs

    factory = session_factory(config(migrated_database_url))
    store = MemoryStore()
    identifier = await seed(factory)
    fm, sc = await database_archives(factory, tmp_path / "new")
    ops = importlib.import_module("nexus.ops.instrument_identity_local")
    result = await ops.revise_listing(
        config(migrated_database_url), symbol="AAPL", fmp_archive=fm, sec_archive=sc, store=store
    )
    async with factory() as session, session.begin():
        cutoff = await session.scalar(select(func.clock_timestamp()))
        statements = []

        @event.listens_for((await session.connection()).sync_connection, "before_cursor_execute")
        def count(_conn, _cursor, statement, *_):
            if "clock_timestamp()" in statement:
                statements.append(statement)

        async def read():
            return await read_listing_revision(
                session, store, snapshot_id=result.snapshot_id, as_of=cutoff
            )

        with locked_research_inputs(session):
            first = await read()
            assert first == await read()
            assert len(statements) == 3 and all("jsonb_agg" in s for s in statements[1:])
            assert (
                await _base_identity(
                    session, first.identity, cutoff - timedelta(days=9), live_clock=True
                )
            )[0].id == identifier
            with pytest.raises(ValueError, match="CURRENT_LISTING_READBACK_INVALID"):
                await _base_identity(
                    session, first.identity, cutoff + timedelta(days=1), live_clock=True
                )
            async with factory() as writer, writer.begin():
                writer.add(
                    InstrumentAlias(
                        instrument_id=identifier,
                        symbol="0000000001",
                        alias_type="cik",
                        valid_from=cutoff.date(),
                        valid_to=None,
                    )
                )
            with pytest.raises(ValueError, match="CURRENT_LISTING_READBACK_INVALID"):
                await read()
