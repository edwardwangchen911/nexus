"""Cold history reads must preserve the exact PostgreSQL snapshot and fallback."""

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.agents.research_stages import proof, proof_rows
from nexus.agents.research_stages.protocol import ProtocolRejected
from nexus.persistence.models.economic import EconomicLaneCycleRecord as Lane
from nexus.persistence.models.paper import AgentPaperCycleEventRecord as CycleEvent
from nexus.persistence.models.runtime import JobAttempt
from nexus.workbench.history_selectors import history_selectors
from nexus.workbench.snapshot_rows import snapshot_rows
from sqlalchemy import Column, MetaData, Table, event, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


@pytest.mark.asyncio
async def test_economic_links_and_attempts_preserve_absence_refresh_and_multiple_rows(
    temporary_database_url,
):
    engine = create_async_engine(temporary_database_url)
    factory = async_sessionmaker(engine)
    metadata = MetaData()
    lanes, attempts = (
        Table(cls.__tablename__, metadata, *(Column(c.name, c.type) for c in cls.__table__.columns))
        for cls in (Lane, JobAttempt)
    )
    cycles = [uuid4() for _ in range(3)]
    first, second, empty = uuid4(), uuid4(), uuid4()
    groups = {
        cycle: SimpleNamespace(
            jobs=[SimpleNamespace(id=job, payload={})], research=(), stage_jobs=(), synthesis=()
        )
        for cycle, job in zip(cycles, (first, second, empty), strict=True)
    }
    selected = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def collect(conn, cursor, statement, *args):
        if statement.startswith("SELECT") and any(t.name in statement for t in (lanes, attempts)):
            selected.append(statement)

    def lookup(key):
        return select(JobAttempt).where(JobAttempt.job_id == key)

    try:
        async with engine.begin() as db:
            await db.run_sync(metadata.create_all)
            await db.execute(lanes.insert().values(id=uuid4(), cycle_id=cycles[1]))
            await db.execute(
                attempts.insert(),
                [dict(id=uuid4(), job_id=job, attempt_no=1) for job in (first, second)],
            )
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            async with (
                snapshot_rows(db),
                verified_paper_context_scope(db, reuse_daily_sec_parses=True),
                history_selectors(db, groups),
            ):
                for key in cycles:
                    lane = await db.scalar(select(Lane).where(Lane.cycle_id == key))
                    assert (lane.cycle_id if lane else None) == (key if key == cycles[1] else None)
                for key in (first, second, empty):
                    attempt = await db.scalar(lookup(key))
                    assert (attempt.job_id if attempt else None) == (None if key == empty else key)
                assert len(selected) == 2
                latest = (
                    lookup(first)
                    .order_by(JobAttempt.attempt_no.desc())
                    .limit(1)
                    .execution_options(populate_existing=True)
                )
                assert (await db.scalar(latest)).attempt_no == 1
                assert (await db.scalar(lookup(second))).attempt_no == 1
                assert len(selected) == 4
        async with engine.begin() as db:
            await db.execute(attempts.insert().values(id=uuid4(), job_id=second, attempt_no=2))
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            async with (
                snapshot_rows(db),
                verified_paper_context_scope(db, reuse_daily_sec_parses=True),
                history_selectors(db, groups),
            ):
                observed = list(await db.scalars(lookup(second)))
                assert sorted(row.attempt_no for row in observed) == [1, 2]
                assert len(selected) == 6  # Batch plus original query, never pick one attempt.
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_batch_preserves_sequence_and_separates_history_from_later_events(
    temporary_database_url,
):
    engine = create_async_engine(temporary_database_url)
    factory = async_sessionmaker(engine)
    metadata = MetaData()
    events = Table(
        CycleEvent.__tablename__,
        metadata,
        *(Column(col.name, col.type) for col in CycleEvent.__table__.columns),
    )
    first, second, empty = uuid4(), uuid4(), uuid4()
    groups = {
        key: SimpleNamespace(research=(), stage_jobs=(), jobs=(), synthesis=())
        for key in (first, second, empty)
    }
    selected = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def collect(conn, cursor, statement, *args):
        if events.name in statement and statement.startswith("SELECT"):
            selected.append(statement)

    def lookup(key):
        return select(CycleEvent).where(CycleEvent.cycle_id == key).order_by(CycleEvent.sequence)

    try:
        async with engine.begin() as db:
            await db.run_sync(metadata.create_all)
            await db.execute(
                events.insert(),
                [
                    dict(cycle_id=first, sequence=2),
                    dict(cycle_id=second, sequence=1),
                    dict(cycle_id=first, sequence=1),
                ],
            )
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            async with (
                snapshot_rows(db),
                verified_paper_context_scope(db, reuse_daily_sec_parses=True),
                history_selectors(db, groups),
            ):
                assert [row.sequence for row in await db.scalars(lookup(first))] == [1, 2]
                assert (await db.scalar(lookup(second))).cycle_id == second
                assert not list(await db.scalars(lookup(empty)))
                assert len(selected) == 1
                async with engine.begin() as writer:
                    await writer.execute(events.insert().values(cycle_id=empty, sequence=1))
                assert await db.scalar(lookup(empty)) is None
                assert await db.scalar(lookup(first).where(CycleEvent.sequence > 9)) is None
                assert len(selected) == 2
                await db.execute(lookup(first).execution_options(populate_existing=True))
                await db.scalar(lookup(second))
                assert len(selected) == 4
        async with factory.begin() as db:
            assert (await db.scalar(lookup(empty))).sequence == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_absent_stage_never_hides_route_or_existing_member(
    temporary_database_url, monkeypatch
):
    engine = create_async_engine(temporary_database_url)
    factory = async_sessionmaker(engine)
    unselected, broken, member = uuid4(), uuid4(), uuid4()
    ids = {unselected, broken, member}
    # Deliberately simulate a failed scope join on an existing member.
    monkeypatch.setattr(proof_rows, "_members", AsyncMock(return_value={}))
    monkeypatch.setattr(proof_rows, "_executions", AsyncMock(return_value={}))
    monkeypatch.setattr(proof, "uses_current_stage_schema", AsyncMock(return_value=True))
    now = datetime.now(UTC)
    try:
        async with engine.begin() as db:
            await db.execute(text("CREATE TABLE research_stage_member (run_id uuid)"))
            await db.execute(text("CREATE TABLE research_stage_route (run_id uuid)"))
            await db.execute(text("INSERT INTO research_stage_route VALUES (:id)"), {"id": broken})
            await db.execute(text("INSERT INTO research_stage_member VALUES (:id)"), {"id": member})
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            async with verified_paper_context_scope(db, reuse_daily_sec_parses=True):
                async with proof_rows.terminal_proof_rows(db, ids):
                    assert proof_rows.unstaged_route(db, unselected) is None
                async with proof_rows.terminal_proof_rows(db, ids, display=True):
                    assert proof_rows.unstaged_route(db, unselected) is False
                    assert proof_rows.unstaged_route(db, member) is None
                    assert proof_rows.unstaged_route(db, broken) is True
                    assert await proof.read_terminal_proof(db, run_id=unselected, now=now) is None
                    with pytest.raises(ProtocolRejected, match="STAGED_TERMINAL_PROOF_INVALID"):
                        await proof.read_terminal_proof(db, run_id=broken, now=now)

                    async def child():
                        return proof_rows.unstaged_route(db, unselected)

                    assert await asyncio.create_task(child()) is None
                assert proof_rows.unstaged_route(db, unselected) is None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_manifests_bind_only_complete_rows_and_retain_unrelated_pairs(
    temporary_database_url, monkeypatch
):
    from nexus.agents.paper_context import SOURCE
    from nexus.persistence.models.data import DataSnapshot as Snapshot
    from nexus.persistence.models.research import ResearchEvidenceRef as Ref
    from pydantic import TypeAdapter

    engine = create_async_engine(temporary_database_url)
    factory = async_sessionmaker(engine)
    metadata = MetaData()
    refs, snapshots = (
        Table(cls.__tablename__, metadata, *(Column(c.name, c.type) for c in cls.__table__.columns))
        for cls in (Ref, Snapshot)
    )
    now = datetime.now(UTC)
    parsed = TypeAdapter(datetime).validate_json(f'"{now.isoformat()}"')
    first, second, other = uuid4(), uuid4(), uuid4()
    groups = {
        key: SimpleNamespace(research=(), stage_jobs=(), jobs=(), synthesis=())
        for key in (first, second)
    }
    monkeypatch.setattr(
        "nexus.workbench.history_selectors.prefetch_history",
        AsyncMock(return_value={(first,), (second, first)}),
    )
    reads = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def collect(conn, cursor, statement, *args):
        if refs.name in statement and statement.startswith("SELECT"):
            reads.append(statement)

    def context(size):
        return select(Ref).where(
            Ref.source == SOURCE,
            Ref.provider_object_id == "original",
            Ref.revision == "revision",
            Ref.content_hash == "a" * 64,
            Ref.available_at == parsed,
            Ref.location == "local",
            Ref.byte_length == size,
        )

    def manifest(*ids):
        return select(Ref).where(Ref.id.in_(list(ids)))

    pair = select(Snapshot, Ref).join(Ref, Ref.id == Snapshot.id).where(Snapshot.id == first)
    try:
        async with engine.begin() as db:
            await db.run_sync(metadata.create_all)
            await db.execute(
                refs.insert(),
                [
                    dict(
                        id=key,
                        source=SOURCE,
                        provider_object_id=provider,
                        revision="revision",
                        content_hash="a" * 64,
                        available_at=now,
                        location="local",
                        byte_length=10,
                    )
                    for key, provider in ((first, "original"), (second, "other"))
                ],
            )
            await db.execute(snapshots.insert(), [dict(id=first), dict(id=other)])
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            async with (
                snapshot_rows(db),
                verified_paper_context_scope(db, reuse_daily_sec_parses=True),
                history_selectors(db, groups),
            ):
                assert (await db.scalar(manifest(first))).id == first
                assert [r.id for r in await db.scalars(manifest(second, first))] == [second, first]
                assert (await db.scalar(context(10))).id == first
                assert len(reads) == 1
                assert await db.scalar(context(11)) is None
                assert await db.scalar(manifest(other)) is None
                assert len(reads) == 3
                await db.execute(pair)
                await db.get(Snapshot, other, populate_existing=True)
                await db.execute(pair)
                assert len(reads) == 4
                await db.get(Snapshot, first, populate_existing=True)
                await db.execute(pair)
                assert len(reads) == 5
                await db.get(Ref, first, populate_existing=True)
                assert (await db.scalar(context(10))).id == first
                await db.execute(pair)
                assert len(reads) == 8
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_full_registration_scope_keeps_the_next_group_batched(migrated_database_url):
    from contextlib import aclosing

    from nexus.api.routes.workbench import workbench_read_session
    from nexus.persistence.models.data import DataArtifact
    from nexus.research.artifact_read_scope import (
        artifact_read_scope,
        cached_artifacts,
        prefetch_artifact_rows,
        read_artifact,
    )

    engine = create_async_engine(migrated_database_url)
    factory = async_sessionmaker(engine)
    keys = [x * 64 for x in "abcde"]
    now = datetime.now(UTC)
    try:
        async with factory.begin() as db:
            for digest in keys:
                db.add(
                    DataArtifact(
                        uri=f"s3://synthetic/raw/{digest}?versionId=one",
                        sha256=digest,
                        byte_size=1,
                        mime_type="application/json",
                        schema_version="test_v1",
                        source="test",
                        observed_at=now,
                        available_at=now,
                        received_at=now,
                    )
                )
        async with aclosing(workbench_read_session(factory)) as sessions:
            db = await anext(sessions)
            with artifact_read_scope(db, max_entries=3):
                await prefetch_artifact_rows(db, keys[:3])
                assert set(cached_artifacts(db, keys)) == set(keys[:3])
                await prefetch_artifact_rows(db, keys[2:])
                assert set(cached_artifacts(db, keys)) == set(keys[2:])
                assert (await read_artifact(db, keys[0])).sha256 == keys[0]
                assert len(cached_artifacts(db, keys)) == 3
    finally:
        await engine.dispose()
