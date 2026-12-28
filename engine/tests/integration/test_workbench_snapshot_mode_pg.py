"""Display-only read mode, all independent audit candidates and paired reloads."""

import asyncio
import json
from contextlib import aclosing, asynccontextmanager
from uuid import uuid4

import pytest
from nexus.agents.codex_formal_stage import _display_job_attempt
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.api.routes.workbench import workbench_read_session
from nexus.paper import independent_unknown_acceptance as acceptance
from nexus.paper.history_seal import terminal_proof_read_scope
from nexus.persistence.models.runtime import AuditEvent, Job, JobAttempt
from nexus.workbench.history_versions import history_inputs
from nexus.workbench.snapshot_mode import display_mode
from nexus.workbench.snapshot_rows import snapshot_rows
from sqlalchemy import Column, MetaData, Table, event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


@asynccontextmanager
async def database(url):
    engine = create_async_engine(url)
    reads = []
    metadata = MetaData()
    tables = {
        model: Table(
            model.__tablename__,
            metadata,
            *(Column(c.name, c.type, primary_key=c.primary_key) for c in model.__table__.columns),
        )
        for model in (AuditEvent, Job, JobAttempt)
    }
    try:
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)

        @event.listens_for(engine.sync_engine, "before_cursor_execute")
        def count(_conn, _cur, stmt, *_):
            reads.append(stmt)

        yield async_sessionmaker(engine, expire_on_commit=False), tables, reads
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["READ WRITE", "ISOLATION LEVEL READ COMMITTED"])
async def test_snapshot_mode_pinned_by_select_and_bound_to_terminal_reader(
    temporary_database_url, change
):
    async with database(temporary_database_url) as (factory, _, reads):
        async with factory() as session, session.begin():
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            async with history_inputs(session), snapshot_rows(session):
                assert display_mode(session) is None
                with terminal_proof_read_scope(session):
                    mode = display_mode(session)
                    assert mode is not None

                    async def nested():
                        return display_mode(session)

                    assert await asyncio.create_task(nested()) is None
                    async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
                        assert display_mode(session) is mode
                        assert (
                            sum("current_setting('transaction_isolation')" in s for s in reads) == 1
                        )
                        assert not any("SHOW transaction_" in s for s in reads)
                    # SHOW by itself would allow this change before the first snapshot.
                    with pytest.raises(DBAPIError):
                        await session.execute(text("SET TRANSACTION " + change))
                    assert display_mode(session) is None
            assert not mode.current(session)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "sql",
    [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY",
    ],
)
async def test_ineligible_reader_keeps_original_transaction_checks(temporary_database_url, sql):
    async with database(temporary_database_url) as (factory, _, reads):
        async with factory.begin() as session:
            await session.execute(text(sql))
            with terminal_proof_read_scope(session):
                async with history_inputs(session), snapshot_rows(session):
                    assert display_mode(session) is None
                    async with verified_paper_context_scope(session):
                        assert any("SHOW transaction_isolation" in stmt for stmt in reads)


def _event(request_id):
    payload = {"request_id": str(request_id), "nested": [1]}
    return {
        "id": uuid4(),
        "action": acceptance.ACTION,
        "schema_version": "test",
        "actor_id": "test",
        "payload": payload,
        "canonical_event": json.dumps({"payload": payload}),
    }


@pytest.mark.asyncio
async def test_display_rechecks_all_canonical_audits_and_another_request(temporary_database_url):
    first, second = uuid4(), uuid4()
    async with database(temporary_database_url) as (factory, tables, reads):
        async with factory.begin() as writer:
            await writer.execute(
                tables[AuditEvent].insert(), [_event(first), _event(second), _event(second)]
            )

        def count():
            return sum("FROM audit_events" in stmt for stmt in reads)

        async with aclosing(workbench_read_session(factory)) as sessions:
            session = await anext(sessions)
            async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):

                async def display(key):
                    return await acceptance._audits(session, key, display=True)

                (single,) = await display(first)
                assert len(await display(second)) == 2
                assert not await display(uuid4())
                assert count() == 1
                single.payload["nested"][0] = True
                assert not session.dirty
                assert (await display(first))[0].payload["nested"][0] is not True
                assert count() == 2
                session.expire(single)
                assert len(await display(first)) == 1
                assert count() == 3
                await acceptance._audits(session, first)
                assert count() == 4
                async with session.begin_nested():
                    assert len(await display(first)) == 1
                assert len(await display(first)) == 1
                assert count() == 6
        async with aclosing(workbench_read_session(factory)) as sessions:
            session = await anext(sessions)
            async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
                assert len(await acceptance._audits(session, first, display=True)) == 1
                assert count() == 7


@pytest.mark.asyncio
async def test_display_never_masks_canonical_binding_conflict(temporary_database_url):
    first, second = uuid4(), uuid4()
    async with database(temporary_database_url) as (factory, tables, reads):
        conflict = _event(second)
        conflict["payload"]["request_id"] = str(uuid4())
        async with factory.begin() as writer:
            await writer.execute(tables[AuditEvent].insert(), [_event(first), conflict])
        async with aclosing(workbench_read_session(factory)) as sessions:
            session = await anext(sessions)
            async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
                assert len(await acceptance._audits(session, first, display=True)) == 1
                with pytest.raises(ValueError, match=acceptance.BLOCKED):
                    await acceptance._audits(session, second, display=True)
                assert sum("FROM audit_events" in stmt for stmt in reads) == 1


@pytest.mark.asyncio
async def test_job_attempt_pair_preserves_refresh_and_all_multiplicity(temporary_database_url):
    async with database(temporary_database_url) as (factory, tables, reads):
        valid, missing, ambiguous, doubled, absent = (uuid4() for _ in range(5))
        jobs = [
            {"id": uuid4(), "payload": {"run_id": str(r)}}
            for r in (valid, missing, ambiguous, ambiguous, doubled)
        ]
        async with factory.begin() as writer:
            await writer.execute(tables[Job].insert(), jobs)
            await writer.execute(
                tables[JobAttempt].insert(),
                [{"id": uuid4(), "job_id": jobs[i]["id"]} for i in (0, 2, 4, 4)],
            )
        async with aclosing(workbench_read_session(factory)) as sessions:
            db = await anext(sessions)
            job, attempt = await _display_job_attempt(db, valid)
            assert attempt.job_id == job.id
            job.payload["run_id"] = "in-memory mutation"
            assert (await _display_job_attempt(db, valid))[0].payload == jobs[0]["payload"]
            for other in (missing, ambiguous, doubled, absent):
                assert await _display_job_attempt(db, other) is None
            assert sum("LEFT OUTER JOIN job_attempts" in stmt for stmt in reads) == 6


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["match", "missing", "different", "modified", "duplicate"])
async def test_display_links_read_with_candidates_and_both_refreshes_still_run(
    temporary_database_url, case
):
    from datetime import UTC, datetime

    from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
    from nexus.paper import sdk_crossday

    account = uuid4()

    def event_values(seq, action, previous_hash):
        fact = AuditChainInput(
            event_seq=seq,
            occurred_at=datetime.now(UTC),
            actor_id="test",
            action=action,
            schema_version="test",
            payload={"account": str(account)},
        )
        body = canonical_audit_event(fact)
        return {
            **fact.model_dump(),
            "id": uuid4(),
            "previous_hash": previous_hash,
            "event_hash": audit_event_hash(previous_hash, body),
            "canonical_event": body,
            "chain_version": "audit_jcs_sha256_v1",
        }

    original = event_values(1, sdk_crossday.LOSS, "0" * 64)
    other = event_values(2, "other", original["event_hash"])
    event = event_values(
        3, sdk_crossday.ACTION, "1" * 64 if case == "different" else other["event_hash"]
    )
    docs = [original, event]
    if case != "missing":
        docs.append(other)
    if case == "duplicate":
        docs.append(event_values(4, sdk_crossday.ACTION, event["event_hash"]))
    async with database(temporary_database_url) as (factory, tables, reads):
        async with factory.begin() as writer:
            await writer.execute(tables[AuditEvent].insert(), docs)
        async with aclosing(workbench_read_session(factory)) as sessions:
            db = await anext(sessions)
            reads.clear()
            if case == "duplicate":
                with pytest.raises(ValueError):
                    await sdk_crossday._events(db, account, display_start=True)
                return
            loss, release = await sdk_crossday._events(db, account, display_start=True)
            assert loss.id == original["id"] and release.id == event["id"]
            if case == "modified":
                release.payload["account"] = "changed"
            if case == "match":
                await sdk_crossday._require_canonical_audit_event(db, release)
            else:
                with pytest.raises(ValueError):
                    await sdk_crossday._require_canonical_audit_event(db, release)
            assert len(reads) == (2 if case == "missing" else 1)
            release.payload["account"] = "in-memory"
            assert await sdk_crossday._events(db, account) == (loss, release)
            assert release.payload["account"] == str(account)
            assert len(reads) == (3 if case == "missing" else 2)
            assert "FROM audit_events AS" in reads[0]
            assert "FROM audit_events AS" not in reads[-1]


@pytest.mark.asyncio
async def test_exact_sdk_timezone_change_keeps_only_mode_not_audit_rows(temporary_database_url):
    request = uuid4()
    async with database(temporary_database_url) as (factory, tables, reads):
        async with factory.begin() as writer:
            await writer.execute(tables[AuditEvent].insert(), _event(request))
        async with aclosing(workbench_read_session(factory)) as sessions:
            db = await anext(sessions)
            async with verified_paper_context_scope(db, reuse_daily_sec_parses=True):
                mode = display_mode(db)
                assert mode is not None
                assert len(await acceptance._audits(db, request, display=True)) == 1
                assert mode.independent is not None
                await db.execute(text("SET LOCAL TIME ZONE 'UTC'"))
                assert display_mode(db) is mode and mode.independent is None
                for _ in range(2):
                    assert len(await acceptance._audits(db, request, display=True)) == 1
                assert sum("FROM audit_events" in stmt for stmt in reads) == 2
                await db.execute(text("SET LOCAL TIME ZONE 'Etc/UTC'"))
                assert display_mode(db) is None
                await db.execute(text("SET LOCAL TIME ZONE 'UTC'"))
                assert display_mode(db) is None
