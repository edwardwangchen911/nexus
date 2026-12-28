"""The SDK handoff may pin evidence, never a decision or a missing row."""

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from nexus.paper.recovery_history_inputs import locked_research_inputs
from nexus.persistence.models.data import DataSnapshot
from sqlalchemy import event, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


@asynccontextmanager
async def originals(url):
    engine = create_async_engine(url)
    moment = datetime(2026, 12, 1, tzinfo=UTC)
    key = uuid4()
    reads = []

    def before(conn, cursor, statement, params, context, many):
        if "data_snapshots" in statement and statement.lstrip().startswith("SELECT"):
            reads.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", before)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(DataSnapshot.__table__.create)
            await conn.execute(
                DataSnapshot.__table__.insert().values(
                    id=key,
                    source="frozen",
                    provider_object_id="original",
                    revision="revision",
                    observed_at=moment,
                    available_at=moment,
                    received_at=moment,
                    schema_version="v1",
                    payload={"basis": "frozen"},
                )
            )
        yield async_sessionmaker(engine, expire_on_commit=False), key, reads
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_only_positive_originals_are_pinned_until_scope_exit(temporary_database_url):
    async with originals(temporary_database_url) as (factory, key, reads):
        async with factory.begin() as session:
            with locked_research_inputs(session):
                for _ in range(3):
                    assert (await session.get(DataSnapshot, key)).payload == {"basis": "frozen"}
                assert len(reads) == 1
                assert "FOR SHARE OF data_snapshots NOWAIT" in reads[0]
                missing = uuid4()
                for _ in range(2):
                    assert await session.get(DataSnapshot, missing) is None
                assert len(reads) == 3
                for _ in range(2):
                    assert await session.scalar(select(DataSnapshot).where(DataSnapshot.id == key))
                assert len(reads) == 5 and all("FOR SHARE" not in sql for sql in reads[-2:])
                assert await session.get(DataSnapshot, key, populate_existing=True)
                assert len(reads) == 6 and "FOR SHARE" not in reads[-1]
                session.expunge_all()
                assert await session.get(DataSnapshot, key)
                assert len(reads) == 7
            session.expunge_all()
            assert await session.get(DataSnapshot, key)
            assert len(reads) == 8 and "FOR SHARE" not in reads[-1]


@pytest.mark.asyncio
async def test_live_writer_blocks_admission_without_wait_or_retry(temporary_database_url):
    async with originals(temporary_database_url) as (factory, key, reads):
        async with factory.begin() as writer:
            await writer.get(DataSnapshot, key, with_for_update=True)
            with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                async with factory.begin() as session:
                    await session.execute(text("SET LOCAL lock_timeout='2s'"))
                    with locked_research_inputs(session):
                        await session.get(DataSnapshot, key)
            assert len(reads) == 2 and "NOWAIT" in reads[-1]
        async with factory.begin() as session:
            with locked_research_inputs(session):
                assert await session.get(DataSnapshot, key)
                async with factory.begin() as reader:
                    assert await reader.get(DataSnapshot, key)
                with pytest.raises(DBAPIError) as error:
                    async with factory.begin() as writer:
                        await writer.get(DataSnapshot, key, with_for_update={"nowait": True})
                assert error.value.orig.sqlstate == "55P03"
        async with factory.begin() as writer:
            assert await writer.get(DataSnapshot, key, with_for_update={"nowait": True})


@pytest.mark.asyncio
async def test_recovery_opt_in_preserves_account_lock_and_original_rejections(
    temporary_database_url, monkeypatch
):
    from nexus.paper import manual_request, preparation_unknown_ack
    from nexus.paper.target_service import try_lock_portfolio_account
    from nexus.persistence.models.runtime import ManualHostExit, WorkerHeartbeat

    async with originals(temporary_database_url) as (factory, key, reads):
        async with factory.kw["bind"].begin() as conn:
            await conn.run_sync(WorkerHeartbeat.__table__.create)
            await conn.run_sync(ManualHostExit.__table__.create)
        account = uuid4()
        calls = []
        now = datetime(2026, 12, 1, tzinfo=UTC)

        async def history(session, **kwargs):
            calls.append("history")
            assert kwargs["account_id"] == account
            async with factory.begin() as heartbeat:
                assert not await try_lock_portfolio_account(heartbeat, account)
            for _ in range(2):
                assert (await session.get(DataSnapshot, key)).payload == {"basis": "frozen"}

        async def blocked(session, **kwargs):
            calls.append("claims")
            raise ValueError("MANUAL_PREPARATION_ACK_BLOCKED")

        monkeypatch.setattr(manual_request, "_require_account_state", history)
        monkeypatch.setattr(preparation_unknown_ack, "require_acknowledged_native_claims", blocked)
        for readonly, opt_in, stopped in (
            (False, False, False),
            (True, True, False),
            (False, True, False),
            (False, False, True),
            (True, True, True),
            (False, True, True),
        ):
            calls.clear()
            reads.clear()
            async with factory.begin() as session:
                if readonly:
                    await session.execute(
                        text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                    )
                with pytest.raises(ValueError, match="MANUAL_PREPARATION_ACK_BLOCKED"):
                    await manual_request.inspect_recovery_terminal_holds(
                        session,
                        account_id=account,
                        now=now,
                        read_only=readonly,
                        _snapshot_observation=readonly,
                        _batch_research_history=opt_in,
                        _monitor_stopped_manual_execution=stopped,
                    )
                assert calls == ["history", "claims"]
                assert len(reads) == (1 if opt_in else 2)
                assert ("FOR SHARE" in reads[0]) == (opt_in and not readonly)
        async with factory.begin() as session:
            with pytest.raises(ValueError):
                await manual_request.inspect_recovery_terminal_holds(
                    session,
                    account_id=account,
                    now=now,
                    read_only=True,
                    _snapshot_observation=True,
                    _batch_research_history=True,
                )
            assert calls == ["history", "claims"]


@pytest.mark.asyncio
async def test_lock_free_inputs_have_unconditional_immutable_triggers(migrated_database_url):
    from nexus.paper.recovery_history_inputs import _IMMUTABLE

    engine = create_async_engine(migrated_database_url)
    try:
        async with engine.begin() as conn:
            # PostgreSQL trigger bits 1, 2, 8, 16: ROW, BEFORE, DELETE, UPDATE.
            rows = await conn.execute(
                text("""
                SELECT c.relname, t.tgname
                FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid=t.tgrelid
                WHERE c.relnamespace='public'::regnamespace AND t.tgenabled IN ('O', 'A')
                  AND (t.tgtype & 27)=27 AND t.tgqual IS NULL AND t.tgattr=''::int2vector
            """)
            )
            present = set(rows)
            for model in _IMMUTABLE:
                table = model.__tablename__
                suffix = (
                    "z_diagnostic_authority_immutable"
                    if table in {"instruments", "instrument_aliases", "data_artifacts"}
                    else "immutable"
                )
                assert (table, f"trg_{table}_{suffix}") in present
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_read_committed_pins_only_complete_immutable_inputs(temporary_database_url):
    import asyncio

    from nexus.paper.recovery_history_inputs import (
        pinned_inputs_active,
        recovery_syntax,
        remember_closed_cycles,
    )
    from nexus.persistence.models.diagnostics import DiagnosticPolicy as Policy
    from nexus.persistence.models.paper import AgentPaperCycleEventRecord as CycleEvent
    from nexus.persistence.models.research import ResearchEvidenceRef as Ref
    from sqlalchemy import Column, MetaData, Table

    engine = create_async_engine(temporary_database_url)
    factory = async_sessionmaker(engine)
    m = MetaData()
    policies, refs, events = (
        Table(model.__tablename__, m, *(Column(c.name, c.type) for c in model.__table__.columns))
        for model in (Policy, Ref, CycleEvent)
    )
    seen = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def observe(conn, cursor, statement, *args):
        if statement.startswith("SELECT") and any(
            t.name in statement for t in (policies, refs, events)
        ):
            seen.append(statement)

    a, b, cycle = uuid4(), uuid4(), uuid4()
    policy = select(Policy).where(Policy.key == "calendar", Policy.version == "v1")
    manifest = select(Ref).where(Ref.id.in_([a, b]))
    history = select(CycleEvent).where(CycleEvent.cycle_id == cycle).order_by(CycleEvent.sequence)
    try:
        async with engine.begin() as db:
            await db.run_sync(m.create_all)
            await db.execute(
                policies.insert().values(id=a, key="calendar", version="v1", payload={"v": 1})
            )
            await db.execute(refs.insert().values(id=a))
            await db.execute(
                events.insert().values(cycle_id=cycle, sequence=1, to_status="prepared")
            )
        async with factory.begin() as db:
            assert await db.scalar(text("SHOW transaction_isolation")) == "read committed"
            with locked_research_inputs(db):
                assert pinned_inputs_active(db) and recovery_syntax(db) is not None

                async def child():
                    assert not pinned_inputs_active(db)
                    assert recovery_syntax(db) is None

                await asyncio.create_task(child())
                for _ in range(2):
                    assert (await db.scalar(policy)).id == a
                    assert len(list(await db.scalars(manifest))) == 1
                    assert len(list(await db.scalars(history))) == 1
                assert len(seen) == 5
                async with engine.begin() as writer:
                    await writer.execute(refs.insert().values(id=b))
                    await writer.execute(
                        events.insert().values(cycle_id=cycle, sequence=2, to_status="failed")
                    )
                remember_closed_cycles(db, [cycle])
                for _ in range(2):
                    assert {r.id for r in await db.scalars(manifest)} == {a, b}
                    assert [e.sequence for e in await db.scalars(history)] == [1, 2]
                assert len(seen) == 7
                assert await db.scalar(policy.where(Policy.key == "missing")) is None
                row = await db.scalar(policy.execution_options(populate_existing=True))
                await db.scalar(policy)
                assert len(seen) == 10
                db.expunge(row)
                assert (await db.scalar(policy)).id == a
                assert len(seen) == 11
            assert recovery_syntax(db) is None
            assert not pinned_inputs_active(db)
            await db.scalar(policy)
            assert len(seen) == 12
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("limited", [True, False])
async def test_pinned_one_to_one_join_refreshes_under_lock_and_uses_exact_binds(
    temporary_database_url, limited
):
    from nexus.paper.recovery_history_inputs import _read_bound_pair, pinned_inputs_active
    from nexus.persistence.models.research import ResearchEvidenceRef as Ref
    from sqlalchemy import Column, MetaData, Table

    async with originals(temporary_database_url) as (factory, key, reads):
        engine = factory.kw["bind"]
        metadata = MetaData()
        refs = Table(
            Ref.__tablename__, metadata, *(Column(c.name, c.type) for c in Ref.__table__.columns)
        )
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)

        one = uuid4()

        def lookup(source):
            query = (
                select(DataSnapshot, Ref)
                .join(
                    Ref,
                    (Ref.source == DataSnapshot.source)
                    & (Ref.revision == DataSnapshot.revision)
                    & (Ref.provider_object_id == DataSnapshot.provider_object_id),
                )
                .where(DataSnapshot.source == source)
            )
            if limited:
                query = query.order_by(DataSnapshot.id).limit(1)
            return _read_bound_pair(session, query.where(Ref.id.in_([one])), (one,))

        async with factory.begin() as session:
            stale = await session.get(DataSnapshot, key)
            assert stale.payload == {"basis": "frozen"}
            with locked_research_inputs(session):
                assert not await lookup("frozen")
                async with engine.begin() as writer:
                    await writer.execute(
                        refs.insert().values(
                            id=one,
                            source="frozen",
                            provider_object_id="original",
                            revision="revision",
                        )
                    )
                    await writer.execute(
                        DataSnapshot.__table__.update()
                        .where(DataSnapshot.id == key)
                        .values(payload={"basis": "new"})
                    )
                for _ in range(3):
                    pair = (await lookup("frozen"))[0]
                    assert pair[0].payload == {"basis": "new"} and pair[1].id == one
                assert len(reads) == 3
                assert "FOR SHARE OF data_snapshots NOWAIT" in reads[-1]
                assert not await lookup("other")
                pair[0].payload["basis"] = "local"
                assert (await lookup("frozen"))[0][0].payload == {"basis": "new"}
                assert len(reads) == 5
                with pytest.raises(DBAPIError) as err:
                    async with factory.begin() as writer:
                        await writer.get(DataSnapshot, key, with_for_update={"nowait": True})
                assert err.value.orig.sqlstate == "55P03"
                point = await session.begin_nested()
                await point.rollback()
                assert not pinned_inputs_active(session)
                assert await lookup("frozen")
                assert "FOR SHARE" not in reads[-1]


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [0, 1024 * 1024])
async def test_preloaded_identity_is_refreshed_under_lock_even_at_capacity(
    temporary_database_url, monkeypatch, limit
):
    from nexus.paper import recovery_history_inputs as inputs

    monkeypatch.setattr(inputs, "_MAX_BYTES", limit)
    async with originals(temporary_database_url) as (factory, key, reads):
        async with factory.begin() as session:
            first = await session.get(DataSnapshot, key)
            async with factory.begin() as writer:
                row = await writer.get(DataSnapshot, key)
                row.payload = {"committed": True}
            with locked_research_inputs(session):
                refreshed = await inputs.identity_snapshot(session, key)
                assert first is refreshed and refreshed.payload == {"committed": True}
                assert await inputs.identity_snapshot(session, key) is refreshed
                assert len(reads) == (3 if limit else 4)
                refreshed.payload.clear()
                assert (await inputs.identity_snapshot(session, key)).payload == {"committed": True}
                assert all("FOR SHARE OF data_snapshots NOWAIT" in sql for sql in reads[2:])


@pytest.mark.asyncio
async def test_direct_sql_invalidates_pinned_originals(temporary_database_url):
    from nexus.paper import recovery_history_inputs as inputs

    async with originals(temporary_database_url) as (factory, key, _):
        async with factory.begin() as session:
            with locked_research_inputs(session):
                before = await inputs.identity_snapshot(session, key)
                assert before.payload == {"basis": "frozen"}
                connection = await session.connection()
                await connection.execute(
                    text("UPDATE data_snapshots SET payload='{}' WHERE id=:id"), {"id": key}
                )
                assert not inputs.pinned_inputs_active(session)
                assert (await inputs.identity_snapshot(session, key)).payload == {}


@pytest.mark.asyncio
async def test_multiline_read_and_existing_utc_guard_keep_pins_but_dml_does_not(
    temporary_database_url,
):
    from nexus.paper import recovery_history_inputs as inputs
    from sqlalchemy import update

    async with originals(temporary_database_url) as (factory, key, _):
        async with factory.begin() as session:
            with locked_research_inputs(session):
                before = await inputs.identity_snapshot(session, key)
                await session.execute(text("SELECT\n 1"))
                await session.execute(text("SET LOCAL TIME ZONE 'UTC'"))
                assert inputs.pinned_inputs_active(session)
                assert before is await inputs.identity_snapshot(session, key)
                await session.execute(
                    update(DataSnapshot)
                    .where(DataSnapshot.id == key)
                    .values(payload={})
                    .execution_options(synchronize_session=False)
                )
                assert not inputs.pinned_inputs_active(session)
                assert (await inputs.identity_snapshot(session, key)).payload == {}


@pytest.mark.asyncio
async def test_preparation_pins_belong_to_one_savepoint(temporary_database_url):
    from nexus.paper.recovery_history_inputs import identity_snapshot, pinned_inputs_active

    async with originals(temporary_database_url) as (factory, key, reads):
        async with factory.begin() as session:
            point = await session.begin_nested()
            with locked_research_inputs(session):
                assert pinned_inputs_active(session)
                assert await identity_snapshot(session, key) is not None
                assert await identity_snapshot(session, key) is not None
                assert len(reads) == 1 and "FOR SHARE" in reads[0]
                await point.rollback()
                assert not pinned_inputs_active(session)
            async with session.begin_nested():
                with locked_research_inputs(session):
                    assert await identity_snapshot(session, key) is not None
                    assert len(reads) == 2 and "FOR SHARE" in reads[-1]
                    async with session.begin_nested():
                        assert not pinned_inputs_active(session)
                    assert not pinned_inputs_active(session)
                with locked_research_inputs(session):
                    assert await identity_snapshot(session, key) is not None
                    await session.execute(text("UPDATE data_snapshots SET payload=payload"))
                    assert not pinned_inputs_active(session)


@pytest.mark.asyncio
async def test_stage_catalog_reloads_after_preparation_savepoint(migrated_database_url):
    from nexus.agents.research_stages.catalog import stage_catalog_scope, uses_current_stage_schema

    engine = create_async_engine(migrated_database_url)
    checks = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def count(conn, cursor, statement, params, context, many):
        if "pg_catalog.pg_proc" in statement:
            checks.append(statement)

    try:
        async with async_sessionmaker(engine).begin() as session:
            with stage_catalog_scope(session):
                for expected in (1, 2):
                    point = await session.begin_nested()
                    assert not await uses_current_stage_schema(session)
                    with locked_research_inputs(session):
                        assert await uses_current_stage_schema(session)
                        assert await uses_current_stage_schema(session)
                        assert len(checks) == expected
                    await point.rollback()
                assert await uses_current_stage_schema(session)
                assert len(checks) == 3
    finally:
        await engine.dispose()
