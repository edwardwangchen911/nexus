"""Repeated reads reuse rows only within one verified read-only PostgreSQL snapshot."""

import asyncio
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

import pytest
from nexus.workbench.snapshot_rows import snapshot_rows
from sqlalchemy import JSON, Integer, String, event, func, inspect, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Row(Base):
    __tablename__ = "scope_rows"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    payload: Mapped[dict] = mapped_column(JSON)


@asynccontextmanager
async def database(url):
    engine = create_async_engine(url)
    counts = []

    def before(conn, cursor, statement, params, context, many):
        if "scope_rows" in statement and statement.lstrip().startswith("SELECT"):
            counts.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", before)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            await conn.execute(
                Row.__table__.insert(),
                [{"id": 1, "payload": {"v": "original"}}, {"id": 2, "payload": {"v": "second"}}],
            )
        yield async_sessionmaker(engine, expire_on_commit=False), counts
    finally:
        await engine.dispose()


async def readonly(session):
    await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))


@pytest.mark.asyncio
async def test_exact_rows_reused_but_parameters_and_requests_stay_distinct(temporary_database_url):
    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session):
                for _ in range(2):
                    assert (await session.scalar(select(Row).where(Row.id == 1))).payload == {
                        "v": "original"
                    }
                assert (await session.scalar(select(Row).where(Row.id == 2))).payload == {
                    "v": "second"
                }
                assert await session.scalar(select(Row).where(Row.id == 3)) is None
                assert await session.scalar(select(Row).where(Row.id == 3)) is None
                assert len(reads) == 3
        async with factory.begin() as writer:
            await writer.execute(text("UPDATE scope_rows SET payload='{}' WHERE id=1"))
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session):
                assert (await session.scalar(select(Row).where(Row.id == 1))).payload == {}
        assert len(reads) == 4


@pytest.mark.asyncio
async def test_read_committed_and_writable_transactions_never_reuse(temporary_database_url):
    async with database(temporary_database_url) as (factory, reads):
        for setting in (
            "SET TRANSACTION READ ONLY",
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        ):
            async with factory.begin() as session:
                await session.execute(text(setting))
                async with snapshot_rows(session):
                    for _ in range(2):
                        await session.scalar(select(Row).where(Row.id == 1))
        assert len(reads) == 4


@pytest.mark.asyncio
async def test_limits_clock_expiry_and_cleanup(temporary_database_url):
    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session, max_entries=1):
                await session.scalar(select(Row).where(Row.id == 1))
                for _ in range(2):
                    await session.scalar(select(Row).where(Row.id == 2))
                assert len(reads) == 3
                first = await session.scalar(select(func.clock_timestamp()))
                second = await session.scalar(select(func.clock_timestamp()))
                assert second > first
                row = await session.scalar(select(Row).where(Row.id == 1))
                session.expire(row)
                await session.scalar(select(Row).where(Row.id == 1))
                assert len(reads) == 4
            await session.scalar(select(Row).where(Row.id == 1))
            assert len(reads) == 5
        async with factory.begin() as session:
            await readonly(session)
            with pytest.raises(asyncio.CancelledError):
                async with snapshot_rows(session):
                    await session.scalar(select(Row).where(Row.id == 1))
                    raise asyncio.CancelledError
            await session.scalar(select(Row).where(Row.id == 1))
            assert len(reads) == 7


@pytest.mark.asyncio
async def test_new_transaction_does_not_reuse_previous_rows(temporary_database_url):
    async with database(temporary_database_url) as (factory, reads):
        async with factory() as session:
            await readonly(session)
            async with snapshot_rows(session):
                await session.scalar(select(Row).where(Row.id == 1))
                await session.commit()
                await readonly(session)
                await session.scalar(select(Row).where(Row.id == 1))
                assert len(reads) == 2
            await session.rollback()


@pytest.mark.asyncio
async def test_dirty_state_byte_row_limits_and_clock_predicates_bypass(temporary_database_url):
    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session):
                row = await session.scalar(select(Row).where(Row.id == 1))
                row.payload = {"v": "in-memory change"}
                with session.no_autoflush:
                    for _ in range(2):
                        assert (await session.scalar(select(Row).where(Row.id == 1))).payload == {
                            "v": "in-memory change"
                        }
                assert len(reads) == 3
                session.expunge(row)
        for limits in ({"max_bytes": 1}, {"max_rows": 1}):
            async with factory.begin() as session:
                await readonly(session)
                start = len(reads)
                async with snapshot_rows(session, **limits):
                    for _ in range(2):
                        assert len((await session.scalars(select(Row))).all()) == 2
                assert len(reads) == start + 2
        async with factory.begin() as session:
            await readonly(session)
            start = len(reads)
            async with snapshot_rows(session):
                for _ in range(2):
                    await session.scalars(
                        select(Row).where(
                            Row.id > func.extract("second", func.clock_timestamp()) - 60
                        )
                    )
            assert len(reads) == start + 2


@pytest.mark.asyncio
async def test_callable_parameters_are_evaluated_once_per_query_and_never_reused(
    temporary_database_url,
):
    from sqlalchemy import bindparam

    async with database(temporary_database_url) as (factory, reads):
        values = iter((1, 2))
        stmt = select(Row).where(Row.id == bindparam("selected", callable_=lambda: next(values)))
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session):
                assert (await session.scalar(stmt)).id == 1
                assert (await session.scalar(stmt)).id == 2
        assert len(reads) == 2


class OtherRow(Base):
    __tablename__ = "other_scope_rows"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    payload: Mapped[dict] = mapped_column(JSON)


class ThirdRow(Base):
    __tablename__ = "third_scope_rows"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    payload: Mapped[dict] = mapped_column(JSON)


@pytest.mark.asyncio
async def test_refresh_keeps_unrelated_rows_but_invalidates_both_join_dependencies(
    temporary_database_url,
):
    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as writer:
            writer.add(OtherRow(id=1, payload={"v": "other"}))
            writer.add(ThirdRow(id=1, payload={"v": "third"}))
        pair = select(Row, OtherRow).join(OtherRow, OtherRow.id == Row.id)
        third = select(ThirdRow).where(ThirdRow.id == 1)
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session):
                result = (await session.execute(pair)).all()
                assert [(a.id, b.id) for a, b in result] == [(1, 1)]
                assert [a.id for a in (await session.scalars(pair)).all()] == [1]
                assert len(reads) == 1
                await session.scalar(third)
                await session.execute(
                    select(Row).where(Row.id == 1).execution_options(populate_existing=True)
                )
                assert (await session.scalar(third)).payload == {"v": "third"}
                assert len(reads) == 3
                await session.execute(pair)
                assert len(reads) == 4
                await session.execute(select(OtherRow).execution_options(populate_existing=True))
                await session.execute(pair)
                assert len(reads) == 6
                await session.scalar(third)
                assert len(reads) == 6
                refreshed = await session.get(Row, 1, populate_existing=True)
                refreshed.payload["v"] = "untracked"
                assert not session.dirty
                assert await session.get(Row, 1, populate_existing=True) is refreshed
                assert refreshed.payload == {"v": "original"}
                await session.execute(pair)
                await session.scalar(third)
                assert len(reads) == 9


@pytest.mark.asyncio
async def test_outer_join_none_and_entity_budget_are_preserved(temporary_database_url):
    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as writer:
            writer.add(OtherRow(id=1, payload={"v": "other"}))
        pair = select(Row, OtherRow).outerjoin(OtherRow, OtherRow.id == Row.id).order_by(Row.id)
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session):
                for _ in range(2):
                    result = (await session.execute(pair)).all()
                    assert [(a.id, b.id if b else None) for a, b in result] == [(1, 1), (2, None)]
                assert len(reads) == 1
                session.expunge(result[0][1])
                await session.execute(pair)
                assert len(reads) == 2
        async with factory.begin() as session:
            await readonly(session)
            start = len(reads)
            async with snapshot_rows(session, max_rows=1):
                for _ in range(2):
                    await session.execute(
                        select(Row, OtherRow).join(OtherRow, OtherRow.id == Row.id)
                    )
            assert len(reads) == start + 2


@pytest.mark.asyncio
async def test_unidentified_refresh_still_clears_all_rows(temporary_database_url):
    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session):
                await session.scalar(select(Row).where(Row.id == 1))
                await session.execute(text("SELECT 1").execution_options(populate_existing=True))
                await session.scalar(select(Row).where(Row.id == 1))
                assert len(reads) == 2


class ParentRow(Base):
    __tablename__ = "inherit_scope_rows"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    kind: Mapped[str] = mapped_column(String(20))
    payload: Mapped[dict] = mapped_column(JSON)
    __mapper_args__ = {"polymorphic_on": kind, "polymorphic_identity": "parent"}


class ChildRow(ParentRow):
    __mapper_args__ = {"polymorphic_identity": "child"}


@pytest.mark.asyncio
async def test_parent_refresh_invalidates_child_and_loader_options_fall_back(
    temporary_database_url,
):
    from sqlalchemy.orm import load_only

    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as writer:
            writer.add(ChildRow(id=1, payload={"v": "child"}))
            writer.add(ThirdRow(id=1, payload={"v": "unrelated"}))
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session):
                await session.scalar(select(ChildRow))
                await session.scalar(select(ThirdRow))
                await session.execute(select(ParentRow).execution_options(populate_existing=True))
                await session.scalar(select(ChildRow))
                await session.scalar(select(ThirdRow))
                assert len(reads) == 4
                await session.execute(select(Row).options(load_only(Row.id)))
                await session.execute(select(Row).options(load_only(Row.id)))
                assert len(reads) == 6


@pytest.mark.asyncio
@pytest.mark.parametrize("dual", [False, True])
async def test_partially_expired_member_is_loaded_by_entity_select(temporary_database_url, dual):
    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as writer:
            writer.add(OtherRow(id=1, payload={"v": "other"}))
        statement = (
            select(Row, OtherRow).join(OtherRow, OtherRow.id == Row.id)
            if dual
            else select(Row).where(Row.id == 1)
        )
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session):
                initial = (await session.execute(statement)).one()
                member = initial[1] if dual else initial[0]
                session.expire(member, ["payload"])
                assert not inspect(member).expired
                fresh = (await session.execute(statement)).one()
                assert (fresh[1] if dual else fresh[0]).payload == {
                    "v": "other" if dual else "original"
                }
                assert len(reads) == 2


@pytest.mark.asyncio
async def test_stage_rows_are_bound_to_exact_snapshot_parameters_and_task(temporary_database_url):
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from nexus.agents.research_stages.proof import _AUTHORIZATIONS, _CLEANUP
    from nexus.agents.research_stages.protocol import stage_evidence

    run, other = uuid4(), uuid4()
    now = datetime(2026, 12, 13, tzinfo=UTC)
    async with database(temporary_database_url) as (factory, _):
        engine = factory.kw["bind"]
        reads = []

        def count(_conn, _cursor, statement, *_):
            if "research_stage_" in statement and statement.strip().startswith("SELECT"):
                reads.append(statement)

        event.listen(engine.sync_engine, "before_cursor_execute", count)
        async with factory.begin() as db:
            for table, fields in (
                (
                    "authorization",
                    "wire_hash text, schema_hash text, platform_binding jsonb, "
                    "authorized_at timestamptz",
                ),
                (
                    "observation",
                    "response_hash text, input_tokens int, output_tokens int, "
                    "eligible bool, valid bool, platform_response text",
                ),
                ("verification", "verified bool"),
                ("cleanup", "confirmed bool, observed_at timestamptz"),
            ):
                await db.execute(
                    text(f"CREATE TABLE research_stage_{table} (run_id uuid, stage int, {fields})")
                )
            await db.execute(
                text("""INSERT INTO research_stage_authorization
                        VALUES (:run,1,'wire','schema','{"v":[1]}',:at)"""),
                {"run": run, "at": now},
            )
            await db.execute(
                text("INSERT INTO research_stage_cleanup VALUES (:run,1,true,:at)"),
                {"run": run, "at": now},
            )

        async def auth(db, ident=run):
            return (await db.execute(_AUTHORIZATIONS, {"run": ident})).mappings().one_or_none()

        async with factory.begin() as db:
            await readonly(db)
            async with snapshot_rows(db):
                first = await auth(db)
                first["platform_binding"]["v"].append(2)
                assert (await auth(db))["platform_binding"] == {"v": [1]}
                assert len(reads) == 1
                assert await auth(db, other) is None
                assert len(reads) == 2
                assert (await asyncio.create_task(auth(db)))["stage"] == 1
                assert len(reads) == 3
                for at, expected in ((now, 1), (now, 1), (now - timedelta(seconds=1), 0)):
                    rows = await db.execute(_CLEANUP, {"run": run, "now": at})
                    assert len(rows.all()) == expected
                assert len(reads) == 5
                stage = dict(stage=1, response_hash=None, verified=None, confirmed=None)
                for value in (None, True, None):
                    result = await stage_evidence(db, run, [dict(stage, confirmed=value)])
                    assert result[0]["confirmed"] is value
                assert len(reads) == 7
                for _ in range(2):
                    assert (await stage_evidence(db, run))[0]["confirmed"] is True
                assert len(reads) == 9
            await auth(db)
            assert len(reads) == 10
        async with factory.begin() as db:
            await readonly(db)
            async with snapshot_rows(db, max_bytes=1):
                await auth(db)
                await auth(db)
            async with snapshot_rows(db):
                await auth(db)
                await auth(db)
            assert len(reads) == 13
        async with factory.begin() as db, snapshot_rows(db):
            await auth(db)
            await auth(db)
            assert len(reads) == 15


@pytest.mark.asyncio
async def test_copied_task_and_nested_scope_cannot_reuse_entities(temporary_database_url):
    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as db:
            await readonly(db)
            stmt = select(Row).where(Row.id == 1)
            async with snapshot_rows(db):
                await db.scalar(stmt)
                await asyncio.create_task(db.scalar(stmt))
                await db.scalar(stmt)
                assert len(reads) == 2
            async with db.begin_nested(), snapshot_rows(db):
                await db.scalar(stmt)
                await db.scalar(stmt)
                assert len(reads) == 4


@pytest.mark.asyncio
async def test_raw_columns_keep_parameters_task_refresh_and_clock_boundaries(
    temporary_database_url,
):
    from uuid import uuid4

    from nexus.persistence.models.market import InstrumentAlias

    first, second = uuid4(), uuid4()
    async with database(temporary_database_url) as (factory, _):
        async with factory.begin() as db:
            await db.execute(
                text("CREATE TABLE instrument_aliases (instrument_id uuid, symbol text)")
            )
            await db.execute(
                text("INSERT INTO instrument_aliases VALUES (:a,'AAA'),(:b,'BBB')"),
                {"a": first, "b": second},
            )
        reads = []

        def count(_conn, _cursor, statement, *_):
            if "instrument_aliases" in statement and statement.strip().startswith("SELECT"):
                reads.append(statement)

        event.listen(factory.kw["bind"].sync_engine, "before_cursor_execute", count)

        def lookup(key):
            return select(InstrumentAlias.symbol).where(InstrumentAlias.instrument_id == key)

        async with factory.begin() as db:
            await readonly(db)
            async with snapshot_rows(db):
                assert await db.scalar(lookup(first)) == "AAA"
                assert (await db.execute(lookup(first))).one().symbol == "AAA"
                assert await db.scalar(lookup(second)) == "BBB"
                assert len(reads) == 2
                assert await asyncio.create_task(db.scalar(lookup(first))) == "AAA"
                assert len(reads) == 3
                for _ in range(2):
                    assert (
                        await db.scalar(lookup(first).where(func.clock_timestamp().is_not(None)))
                        == "AAA"
                    )
                assert len(reads) == 5
                assert (
                    await db.scalar(lookup(first).execution_options(populate_existing=True))
                    == "AAA"
                )
                assert await db.scalar(lookup(first)) == "AAA"
                assert len(reads) == 7
                for _ in range(2):
                    assert await db.scalar(select(func.count()).select_from(InstrumentAlias)) == 2
                assert len(reads) == 9

        async with factory.begin() as db:
            await readonly(db)
            async with snapshot_rows(db, max_bytes=1):
                for _ in range(2):
                    assert await db.scalar(lookup(first)) == "AAA"
                assert len(reads) == 11


@pytest.mark.asyncio
async def test_candidate_aliases_keep_duplicate_symbols_and_exact_cutoffs(temporary_database_url):
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from uuid import uuid4

    from nexus.paper.agent_cycle_authority import _unique_candidate_alias

    now = datetime(2026, 2, 12, 15, tzinfo=UTC)
    instrument_id = uuid4()
    candidate = SimpleNamespace(instrument_id=instrument_id, symbol="AAA")
    async with database(temporary_database_url) as (factory, _):
        async with factory.begin() as db:
            await db.execute(
                text(
                    "CREATE TABLE instrument_aliases (instrument_id uuid, symbol text, "
                    "alias_type text, valid_from date, valid_to date, created_at timestamptz)"
                )
            )
            await db.execute(
                text(
                    "INSERT INTO instrument_aliases VALUES "
                    "(:id,'AAA','ticker','2026-01-01',NULL,:first),"
                    "(:id,'AAA','ticker','2026-02-10','2026-02-12',:second),"
                    "(:id,'AAA','other','2026-02-11',NULL,:first)"
                ),
                {"id": instrument_id, "first": now, "second": now + timedelta(seconds=1)},
            )
        reads = []

        def count(_conn, _cursor, statement, *_):
            if "instrument_aliases" in statement and statement.lstrip().startswith("SELECT"):
                reads.append(statement)

        event.listen(factory.kw["bind"].sync_engine, "before_cursor_execute", count)
        async with factory.begin() as db:
            await readonly(db)
            async with snapshot_rows(db):
                for at, accepted in (
                    (now - timedelta(seconds=1), False),
                    (now, True),
                    (now + timedelta(seconds=1), False),
                    (now + timedelta(days=1), True),
                ):
                    authority = SimpleNamespace(decision_time=at, decision_session=at.date())
                    for _ in range(2):
                        assert (
                            await _unique_candidate_alias(
                                db, authority=authority, candidate=candidate
                            )
                            is accepted
                        )
                assert len(reads) == 4


@pytest.mark.asyncio
async def test_detached_entity_attached_to_another_session_is_never_reused(temporary_database_url):
    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as session, factory() as other:
            await readonly(session)
            query = select(Row).where(Row.id == 1)
            async with snapshot_rows(session):
                first = await session.scalar(query)
                assert first is await session.scalar(query)
                session.expunge(first)
                other.add(first)
                first.payload["v"] = "different owner"
                assert inspect(first).persistent
                fresh = await session.scalar(query)
                assert fresh is not first and fresh.payload == {"v": "original"}
                assert len(reads) == 2
                await session.get(Row, 1, populate_existing=True)
                await session.scalar(query)
                assert len(reads) == 4


@pytest.mark.asyncio
async def test_entity_with_literal_clock_predicate_always_executes(temporary_database_url):
    from sqlalchemy import literal_column

    async with database(temporary_database_url) as (factory, reads):
        async with factory.begin() as session:
            await readonly(session)
            query = select(Row).where(literal_column("clock_timestamp() IS NOT NULL"))
            async with snapshot_rows(session):
                assert await session.scalar(query) is not None
                assert await session.scalar(query) is not None
                assert len(reads) == 2


class SnapshotKeyRow(Base):
    __tablename__ = "snapshot_key_scope_rows"
    id: Mapped[UUID] = mapped_column(primary_key=True)
    payload: Mapped[dict] = mapped_column(JSON)


@pytest.mark.asyncio
async def test_refresh_uuid_keeps_only_other_positive_identities(temporary_database_url):
    async with database(temporary_database_url) as (factory, reads):
        first, other = uuid4(), uuid4()
        async with factory.begin() as writer:
            writer.add_all([SnapshotKeyRow(id=k, payload={"v": 1}) for k in (first, other)])
        async with factory.begin() as session:
            await readonly(session)
            async with snapshot_rows(session):
                a = select(SnapshotKeyRow).where(SnapshotKeyRow.id == first)
                b = select(SnapshotKeyRow).where(SnapshotKeyRow.id == other)
                row = await session.scalar(a)
                await session.scalar(b)
                row.payload["v"] = 2
                assert not session.dirty
                assert await session.get(SnapshotKeyRow, first, populate_existing=True) is row
                assert row.payload["v"] == 1
                assert (await session.scalar(b)).id == other
                assert len(reads) == 3
                assert (await session.scalar(a)).id == first
                assert len(reads) == 4
                await session.execute(a.execution_options(populate_existing=True))
                await session.scalar(b)
                assert len(reads) == 6


@pytest.mark.asyncio
async def test_history_refresh_keeps_complete_pk_but_rereads_database_and_misses(
    temporary_database_url,
):
    import gc

    from nexus.agents.paper_context import verified_paper_context_scope
    from nexus.persistence.models.agents import AgentResearchOutputRecord as Output
    from nexus.workbench.history_versions import history_inputs
    from sqlalchemy import Column, MetaData, Table

    key, missing = uuid4(), uuid4()
    async with database(temporary_database_url) as (factory, _):
        rows = Table(
            Output.__tablename__,
            MetaData(),
            *(Column(c.name, c.type) for c in Output.__table__.columns),
        )
        async with factory.begin() as db:
            await db.run_sync(lambda s: rows.create(s.connection()))
            await db.execute(rows.insert().values(id=key, payload={"answer": 1}))
        reads = []

        @event.listens_for(factory.kw["bind"].sync_engine, "before_cursor_execute")
        def count(_conn, _cursor, statement, *_):
            if rows.name in statement and statement.startswith("SELECT"):
                reads.append(statement)

        async with factory.begin() as db:
            await readonly(db)
            async with (
                history_inputs(db),
                snapshot_rows(db),
                verified_paper_context_scope(db, reuse_daily_sec_parses=True),
            ):
                assert (await db.get(Output, key, populate_existing=True)).payload == {"answer": 1}
                gc.collect()
                row = await db.get(Output, key)
                assert len(reads) == 1
                row.payload["answer"] = 2  # An untracked local JSON mutation.
                assert (await db.get(Output, key, populate_existing=True)).payload == {"answer": 1}
                assert len(reads) == 2
                assert await db.get(Output, missing, populate_existing=True) is None
                assert await db.get(Output, missing) is None
                assert len(reads) == 4
                db.expunge(row)
                assert (await db.get(Output, key)).payload == {"answer": 1}
                assert len(reads) == 5
        async with factory.begin() as db:
            await db.execute(rows.update().values(payload={"answer": 3}))
        async with factory.begin() as db:
            await readonly(db)
            async with (
                history_inputs(db),
                snapshot_rows(db, max_bytes=1),
                verified_paper_context_scope(db, reuse_daily_sec_parses=True),
            ):
                assert (await db.get(Output, key, populate_existing=True)).payload == {"answer": 3}
                gc.collect()
                assert (await db.get(Output, key)).payload == {"answer": 3}
                assert len(reads) == 7


@pytest.mark.asyncio
async def test_run_identity_projection_independent_of_entity_refresh_only(temporary_database_url):
    from datetime import UTC, datetime

    from nexus.agents.paper_context import verified_paper_context_scope
    from nexus.persistence.models.agents import AgentResearchRunRecord as Run
    from nexus.workbench.history_versions import history_inputs
    from sqlalchemy import Column, MetaData, Table

    key, instrument, snapshot = uuid4(), uuid4(), uuid4()
    when = datetime.now(UTC)
    lookup = select(Run.id, Run.data_snapshot_id, Run.instrument_id, Run.decision_time).where(
        Run.id == key
    )
    async with database(temporary_database_url) as (factory, _):
        rows = Table(
            Run.__tablename__,
            MetaData(),
            *(Column(c.name, c.type) for c in Run.__table__.columns),
        )
        async with factory.begin() as db:
            await db.run_sync(lambda s: rows.create(s.connection()))
            await db.execute(
                rows.insert().values(
                    id=key, data_snapshot_id=snapshot, instrument_id=instrument, decision_time=when
                )
            )
        reads = []

        @event.listens_for(factory.kw["bind"].sync_engine, "before_cursor_execute")
        def count(_conn, _cursor, statement, *_):
            if rows.name in statement and statement.startswith("SELECT"):
                reads.append(statement)

        async with factory.begin() as db:
            await readonly(db)
            async with (
                history_inputs(db),
                snapshot_rows(db),
                verified_paper_context_scope(db, reuse_daily_sec_parses=True),
            ):
                expected = (key, snapshot, instrument, when)
                assert (await db.execute(lookup)).one() == expected
                assert (await db.get(Run, key, populate_existing=True)).instrument_id == instrument
                assert (await db.execute(lookup)).one() == expected
                assert len(reads) == 2
                await db.execute(lookup.execution_options(populate_existing=True))
                assert (await db.execute(lookup)).one() == expected
                assert len(reads) == 4


@pytest.mark.asyncio
async def test_history_model_join_always_refreshes_and_only_keeps_the_model(temporary_database_url):
    import gc

    from nexus.agents.paper_context import verified_paper_context_scope
    from nexus.persistence.models.agents import AgentModelConfigRecord as Model
    from nexus.persistence.models.runtime import JobAttempt
    from nexus.workbench.history_versions import history_inputs
    from sqlalchemy import Column, MetaData, Table

    model_key, job_key, attempt_key = uuid4(), uuid4(), uuid4()
    rows = MetaData()
    models, attempts = (
        Table(cls.__tablename__, rows, *(Column(c.name, c.type) for c in cls.__table__.columns))
        for cls in (Model, JobAttempt)
    )
    check = (
        select(Model, JobAttempt)
        .join(JobAttempt, JobAttempt.job_id == job_key)
        .where(Model.id == model_key)
        .execution_options(populate_existing=True)
    )
    async with database(temporary_database_url) as (factory, _):
        async with factory.begin() as db:
            await db.run_sync(lambda s: rows.create_all(s.connection()))
            await db.execute(models.insert().values(id=model_key))
            await db.execute(attempts.insert().values(id=attempt_key, job_id=job_key))
        reads = []

        @event.listens_for(factory.kw["bind"].sync_engine, "before_cursor_execute")
        def count(_conn, _cursor, statement, *_):
            if statement.startswith("SELECT") and any(
                t.name in statement for t in (models, attempts)
            ):
                reads.append(statement)

        async with factory.begin() as db:
            await readonly(db)
            async with (
                history_inputs(db),
                snapshot_rows(db),
                verified_paper_context_scope(db, reuse_daily_sec_parses=True),
            ):
                for _ in range(2):
                    assert (await db.execute(check)).one()[0].id == model_key
                gc.collect()
                assert (await db.get(Model, model_key)).id == model_key
                assert len(reads) == 2
                assert (await db.get(JobAttempt, attempt_key)).job_id == job_key
                assert len(reads) == 3
                assert (await db.execute(check.where(JobAttempt.id != attempt_key))).all() == []
                assert len(reads) == 4
