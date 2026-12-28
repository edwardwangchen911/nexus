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
        # Only an already released historical cycle is retained across days.
        await read({first}, at=now + timedelta(days=1))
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


@pytest.mark.asyncio
async def test_released_history_crosses_days_only_with_fresh_original_bytes(
    migrated_database_url, monkeypatch
):
    from unittest.mock import AsyncMock

    from nexus.workbench import evidence_read_scope as evidence

    settings = EngineSettings(database_url=migrated_database_url, object_store_bucket="bucket")
    factory = session_factory(settings)
    store = AsyncMock()
    store.read_raw.return_value = b"original"
    monkeypatch.setattr(evidence, "exhibit_store_factory", lambda _: lambda: store)
    account, cycle, request = uuid4(), uuid4(), uuid4()
    today = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    before = today - timedelta(days=1, seconds=1)
    try:
        async with reader(factory) as s:
            state = await history_delta(s, account, before)
            assert state is not None
            await s.info["sec_exhibit_store"].read_raw(
                "raw/a", uri=f"s3://bucket/{settings.object_store_prefix}/raw/a?versionId=v1"
            )
            state.released.add(cycle)
            state.manual.add(request)
            await state.remember(s)
        async with reader(factory) as s:
            state = await history_delta(s, account, today)
            assert state and state.released == {cycle} and state.manual == {request}
            assert store.read_raw.await_count == 2
        store.read_raw.return_value = b"changed"
        async with reader(factory) as s:
            state = await history_delta(s, account, today)
            assert state and not state.released and not state.manual
            assert store.read_raw.await_count == 3
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_review_requires_complete_and_rejects_stale_completion(
    migrated_database_url, monkeypatch
):
    from unittest.mock import AsyncMock

    from nexus.workbench import evidence_read_scope as evidence
    from nexus.workbench.history_delta import ManualEvidence, review_read

    settings = EngineSettings(database_url=migrated_database_url, object_store_bucket="bucket")
    factory = session_factory(settings)
    store = AsyncMock()
    store.read_raw.return_value = b"original"
    monkeypatch.setattr(evidence, "exhibit_store_factory", lambda _: lambda: store)
    account, cycle = uuid4(), uuid4()
    at = datetime.now(UTC) - timedelta(days=2)
    later = at + timedelta(days=1)
    frozen = ManualEvidence(uuid4(), "r", uuid4(), uuid4(), uuid4(), at, "e", "p", uuid4(), "c")

    async def stage(s):
        proof = await history_delta(s, account, at)
        assert proof is not None
        await s.info["sec_exhibit_store"].read_raw(
            "raw/a", uri=f"s3://bucket/{settings.object_store_prefix}/raw/a?versionId=v1"
        )
        proof.released.add(cycle)
        assert not proof.evidence
        proof.evidence.add(frozen)
        await proof.remember(s)

    async def publish():
        async with reader(factory) as s:
            with review_read(s, incremental=False) as full:
                await stage(s)
                full.complete = True

    async def missing():
        async with reader(factory) as s:
            with review_read(s, incremental=True) as visit:
                assert visit is None

    try:
        await missing()
        await publish()
        assert store.read_raw.await_count == 1
        store.read_raw.return_value = b"changed"
        async with reader(factory) as s:
            with review_read(s, incremental=True) as visit:
                proof = await history_delta(s, account, later)
                assert proof and proof.released == {cycle} and visit.original_time() == at
                assert proof.evidence == {frozen}
                assert store.read_raw.await_count == 1
                await proof.remember(s)
        async with reader(factory) as s:
            with review_read(s, incremental=True) as visit:
                assert await history_delta(s, uuid4(), later) is None
                assert visit.original_time() is None
        async with reader(factory) as s:
            with review_read(s, incremental=True) as visit:
                assert await history_delta(s, account, later)
                assert visit.original_time() == at
                # The next full check reads the same URI, detects changed bytes,
                # and cannot publish a partial result as a completed review.
                async with reader(factory) as newer:
                    with review_read(newer, incremental=False):
                        rejected = await history_delta(newer, account, later)
                        assert rejected and not rejected.released
                assert store.read_raw.await_count == 2
                assert visit.original_time() is None
        await missing()
        store.read_raw.return_value = b"original"
        async with reader(factory) as s:
            with review_read(s, incremental=False) as older:
                await stage(s)
                async with reader(factory) as newer:
                    with (
                        pytest.raises(ValueError, match="unavailable"),
                        review_read(newer, incremental=False),
                    ):
                        raise ValueError("unavailable")
                older.complete = True
        await missing()
        await publish()
        async with reader(factory) as s:
            with pytest.raises(OSError), review_read(s, incremental=True) as visit:
                assert await history_delta(s, account, later)
                raise OSError("required original unavailable")
        await missing()
        await publish()
        async with reader(factory) as s:
            with review_read(s, incremental=True) as old:
                assert await history_delta(s, account, later)
                await publish()
                old.invalidate()
                assert old.original_time() is None
        async with reader(factory) as s:
            with review_read(s, incremental=True) as visit:
                assert await history_delta(s, account, later)
                assert visit.original_time() == at
        # Advancing to another accounting day is safe only while row versions match.
        async with factory() as writer, writer.begin():
            from sqlalchemy import text

            await writer.execute(text("UPDATE alembic_version SET version_num=version_num"))
        async with reader(factory) as s:
            with review_read(s, incremental=True) as visit:
                assert await history_delta(s, account, later) is None
                assert visit.original_time() is None
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_ticker_conflicts_expire_history_only_at_actual_utc_transitions(
    migrated_database_url,
):
    from dataclasses import replace

    from nexus.workbench.history_versions import Versions, _versions_query
    from sqlalchemy import text

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    midnight = datetime(2026, 3, 9, tzinfo=UTC)
    before = midnight - timedelta(microseconds=1)
    query = text(_versions_query(["instrument_aliases"]).replace("public.", "pg_temp."))
    try:
        async with factory.begin() as s:
            await s.execute(text("SET LOCAL TIME ZONE 'America/New_York'"))
            await s.execute(
                text(
                    "CREATE TEMP TABLE instrument_aliases "
                    "(alias_type text, valid_from date, valid_to date) ON COMMIT DROP"
                )
            )
            await s.execute(
                text(
                    """INSERT INTO instrument_aliases VALUES
                       ('ticker','2000-01-01',NULL), ('ticker','2001-01-01','9999-12-31'),
                       ('ticker','2002-01-01','infinity'), ('ticker','infinity',NULL),
                       ('cik','2026-03-09',NULL)"""
                )
            )

            async def read(clock):
                row = (await s.execute(query, {"clock": clock})).one()
                assert row.next_read is None
                return Versions(row.digest, clock, 1, None, row.next_clock)

            assert (await read(before)).next_clock is None
            for change in ("'2026-03-09',NULL", "'2000-01-01','2026-03-08'"):
                await s.execute(text(f"INSERT INTO instrument_aliases VALUES ('ticker',{change})"))
                old = await read(before)
                fresh = await read(midnight)
                assert old.next_clock == midnight
                assert old.unchanged(old, before)
                assert old.fingerprint == fresh.fingerprint
                assert not fresh.unchanged(old, before)
                assert fresh.next_clock is None
                later = midnight + timedelta(days=2)
                assert replace(fresh, clock=later).unchanged(fresh, later)
                await s.execute(
                    text(
                        "DELETE FROM instrument_aliases WHERE valid_from='2026-03-09' "
                        "OR valid_to='2026-03-08'"
                    )
                )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_display_exclusions_block_hidden_view_and_function_reads(migrated_database_url):
    from nexus.persistence.models.runtime import Job, JobDependency
    from nexus.workbench.history_versions import _GUARDED_TABLES, _versions_query, inputs_supported
    from sqlalchemy import text

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    now, account, key = datetime.now(UTC) - timedelta(minutes=1), uuid4(), uuid4()
    sql = _versions_query([*_GUARDED_TABLES, "audit_events", "idempotency_records"])
    assert all(table not in sql for table in _GUARDED_TABLES)
    # The route validator reads both sides of the independent research binding.
    bindings = ["research_request_manifests", "research_request_members"]
    stamps = _versions_query(bindings)
    for table in bindings:
        assert f'FROM ONLY public."{table}"' in stamps
    assert "audit_events" in sql and "idempotency_records" in sql
    try:
        async with factory.begin() as s:
            await s.execute(text("CREATE VIEW example_aux AS SELECT 1 FROM job_dependencies"))
            parent, child = uuid4(), uuid4()
            for job_id in (parent, child):
                s.add(
                    Job(
                        id=job_id,
                        job_key=f"test:{job_id}",
                        input_hash="9" * 64,
                        status="queued",
                        schema_version="test_v1",
                        payload={},
                        job_type="daily.pipeline",
                        queue="general",
                        scope_kind="global",
                        scope_id="test",
                        effective_at=now,
                        priority=280,
                        retry_policy="never",
                        max_attempts=1,
                        available_at=now,
                    )
                )
        async with reader(factory) as s:
            from nexus.workbench.history_versions import _READER_DEFINITIONS, _READER_DIGEST

            assert await s.scalar(text(_READER_DEFINITIONS)) == _READER_DIGEST
            assert await s.scalar(text("SHOW max_parallel_workers_per_gather")) == "0"
        for table in sorted(_GUARDED_TABLES):
            async with reader(factory) as s:
                state = await history_delta(s, account, now)
                assert state and not state.released
                await s.execute(text(f"SELECT 1 FROM public.{table} LIMIT 0"))
                assert not inputs_supported(s)
                state.released.add(key)
                await state.remember(s)
        for stmt in ("SELECT * FROM example_aux", "SELECT * FROM example_aux LIMIT 0"):
            async with reader(factory) as s:
                state = await history_delta(s, account, now)
                assert state and not state.released
                await s.execute(text(stmt))
                assert inputs_supported(s) and not await state.within_window(s)
                state.released.add(key)
                await state.remember(s)
        async with reader(factory) as s:
            state = await history_delta(s, account, now)
            assert state and not state.released
            state.released.add(key)
            await state.remember(s)
        # Only the unrelated edge changes. Both endpoint jobs stay protected.
        async with factory.begin() as s:
            s.add(
                JobDependency(job_id=child, depends_on_job_id=parent, required_outcome="succeeded")
            )
        async with reader(factory) as s:
            await s.execute(text("SELECT * FROM example_aux"))
            state = await history_delta(s, account, now)
            assert state and not state.released
        async with reader(factory) as s:
            state = await history_delta(s, account, now)
            assert state and state.released == {key}
            await s.execute(text("SELECT * FROM example_aux"))
            assert not await state.within_window(s)
        async with reader(factory) as s:
            state = await history_delta(s, account, now)
            assert state and state.released == {key}
            await s.execute(text("SET LOCAL max_parallel_workers_per_gather = 2"))
            assert not await state.within_window(s)
            assert await history_delta(s, account, now) is None

        # An exception block can retain a return value but drop its relation
        # lock. Never create a fresh witness in an unknown routine catalog.
        async with factory.begin() as s:
            await s.execute(
                text(
                    """CREATE FUNCTION example_indirect() RETURNS bigint LANGUAGE plpgsql
                       PARALLEL SAFE AS $$
                       DECLARE found_rows bigint;
                       BEGIN
                         BEGIN
                           SELECT count(*) INTO found_rows FROM portfolio_diagnostic_items;
                           RAISE EXCEPTION 'test';
                         EXCEPTION WHEN raise_exception THEN NULL;
                         END;
                         RETURN found_rows;
                       END $$"""
                )
            )
        async with reader(factory) as s:
            assert await s.scalar(text("SELECT example_indirect()")) == 0
            assert inputs_supported(s)
            assert await history_delta(s, account, now) is None
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_audit_stamp_and_exit_cutoff_share_a_single_bounded_scan(
    migrated_database_url, monkeypatch
):
    from nexus.workbench import history_versions as versions
    from sqlalchemy import text

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    now = datetime(2026, 6, 2, tzinfo=UTC)
    try:
        async with factory.begin() as s:
            await s.execute(
                text(
                    "CREATE TEMP TABLE audit_events (action text, occurred_at timestamptz,"
                    "created_at timestamptz) ON COMMIT DROP"
                )
            )
            await s.execute(
                text(
                    "CREATE TEMP TABLE worker_heartbeats (queue text, started_at timestamptz) "
                    "ON COMMIT DROP"
                )
            )
            await s.execute(
                text("""INSERT INTO worker_heartbeats VALUES
                    ('agent_paper', '2026-06-01T00:00Z'), ('general', '2026-06-01T00:00Z'),
                    ('agent_paper', '2026-06-02T00:00Z'), ('agent_paper', '2026-06-03T00:00Z')""")
            )

            async def read(limit=100):
                monkeypatch.setattr(versions, "_MAX_ROWS", limit)
                sql = versions._versions_query(["worker_heartbeats", "audit_events"])
                assert sql.count("public.") == 2
                return (
                    await s.execute(
                        text(sql.replace("public.", "pg_temp.")), {"at": now, "clock": now}
                    )
                ).all()

            assert not await read()
            await s.execute(
                text("""INSERT INTO audit_events VALUES
                     ('other', '2026-06-06T00:00Z', '2026-06-04T00:00Z')""")
            )
            (other,) = await read()
            assert other.total == 1
            assert other.next_clock == other.next_read == now + timedelta(days=2)
            for count, action in enumerate(
                (
                    "paper.synthesis.prepared_execution_disposed",
                    "paper.synthesis.unknown_usage_accepted",
                ),
                1,
            ):
                at = now - timedelta(days=2 - count)
                await s.execute(
                    text("INSERT INTO audit_events VALUES (:action,:at,:at)"),
                    {"action": action, "at": at},
                )
                by_table = {row.relation: row for row in await read()}
                audit = by_table.pop(other.relation)
                assert audit.total == count + 1 and audit.next_clock == other.next_clock
                assert len(by_table) == 1 and next(iter(by_table.values())).total == count
            for limit in (1, 2, 3, 4, 5):
                assert sum(row.total for row in await read(limit)) == min(5, limit + 1)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_restarted_full_reopens_originals_before_borrowing_settlement(
    migrated_database_url, tmp_path, monkeypatch
):
    from unittest.mock import AsyncMock

    from nexus.workbench import evidence_read_scope as evidence
    from nexus.workbench import history_checkpoint as cache
    from nexus.workbench.history_delta import CandidateBinding, review_read

    monkeypatch.setattr(cache, "gettempdir", lambda: str(tmp_path))
    rev = "c" * 40
    options = EngineSettings(
        database_url=migrated_database_url,
        object_store_bucket="bucket",
        release_revision=rev,
        engine_hmac_current_secret="isolated-fixture",
    )
    store = AsyncMock()
    store.read_raw.return_value = b"original"
    monkeypatch.setattr(evidence, "exhibit_store_factory", lambda _: lambda: store)
    account, cycle, run = uuid4(), uuid4(), uuid4()
    at = datetime.now(UTC) - timedelta(days=2)
    binding = CandidateBinding(cycle, "m", run, uuid4(), uuid4(), at)

    async def check(expect, *, publish=False, check_time=at):
        factory = session_factory(options)
        try:
            async with reader(factory) as s:
                with review_read(s, incremental=True) as review:
                    assert review is None
            async with reader(factory) as s:
                with review_read(s, incremental=False, revision=rev) as visit:
                    proof = await history_delta(s, account, check_time)
                    assert proof is not None
                    assert proof.released == ({cycle} if expect else set())
                    assert proof.bindings == ({binding} if expect else set())
                    if publish:
                        await s.info["sec_exhibit_store"].read_raw(
                            "raw/a",
                            uri=f"s3://bucket/{options.object_store_prefix}/raw/a?versionId=v1",
                        )
                        proof.released.add(cycle)
                        proof.bindings.add(binding)
                        await proof.remember(s)
                        visit.complete = True
        finally:
            await factory.kw["bind"].dispose()

    await check(False, publish=True)
    assert store.read_raw.await_count == 1
    await check(True, publish=True, check_time=at + timedelta(days=1))
    assert store.read_raw.await_count == 2
    await check(False)  # backwards time consumes but cannot inherit
    await check(False, publish=True)
    store.read_raw.return_value = b"damaged"
    await check(False)
    store.read_raw.return_value = b"original"
    await check(False)  # failed read cannot restore a consumed record


@pytest.mark.asyncio
async def test_event_partitions_cover_late_insert_move_delete_and_common_limit(
    migrated_database_url, monkeypatch
):
    from nexus.workbench import history_versions as versions
    from sqlalchemy import text

    engine = session_factory(EngineSettings(database_url=migrated_database_url)).kw["bind"]
    first, second = uuid4(), uuid4()
    at = datetime.now(UTC) - timedelta(days=2)
    try:
        async with engine.begin() as s:
            await s.execute(
                text(
                    "CREATE TEMP TABLE agent_research_events "
                    "(run_id uuid NOT NULL, created_at timestamptz, value int) ON COMMIT DROP"
                )
            )

            async def rows():
                sql = versions._versions_query(["agent_research_events"]).replace(
                    "public.", "pg_temp."
                )
                return (await s.execute(text(sql), dict(at=at, clock=at))).all()

            assert not await rows()
            await s.execute(
                text("INSERT INTO agent_research_events VALUES (:a,:t,1),(:b,:t,2)"),
                dict(a=first, b=second, t=at),
            )
            original = {r.member: r.digest for r in await rows()}
            assert original.keys() == {first, second}
            await s.execute(
                text("UPDATE agent_research_events SET value=3 WHERE run_id=:a"), dict(a=first)
            )
            updated = {r.member: r.digest for r in await rows()}
            assert updated[first] != original[first] and updated[second] == original[second]
            tomorrow = at + timedelta(days=1)
            await s.execute(
                text("INSERT INTO agent_research_events VALUES (:a,:t,4)"),
                dict(a=first, t=tomorrow),
            )
            current = {r.member: r for r in await rows()}
            assert current[first].total == 2 and current[first].next_clock == tomorrow
            assert current[second].digest == original[second]
            await s.execute(
                text("UPDATE agent_research_events SET run_id=:a WHERE run_id=:b"),
                dict(a=first, b=second),
            )
            (merged,) = await rows()
            assert merged.total == 3 and merged.member == first
            # Reverse the executor order without changing a single visible tuple.
            # An unordered string_agg can turn one event into many false changes.
            table = "agent_research_events"
            raw = versions._stamp(table).replace("public.", "pg_temp.")
            reverse = text(
                f"SELECT {versions._SUMMARY} FROM ({raw} ORDER BY pos DESC OFFSET 0) AS v "
                "GROUP BY relation, member"
            )
            backward = (await s.execute(reverse, dict(at=at, clock=at))).one()
            assert backward.digest == merged.digest
            await s.execute(text("UPDATE agent_research_events SET value=value WHERE value=2"))
            (updated,) = await rows()
            assert updated.digest != merged.digest
            monkeypatch.setattr(versions, "_MAX_ROWS", 1)
            assert sum(r.total for r in await rows()) == 2
            await s.execute(text("DELETE FROM agent_research_events"))
            assert not await rows()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_partial_review_revokes_incremental_but_preserves_strong_only_input(
    migrated_database_url, tmp_path, monkeypatch
):
    from dataclasses import replace
    from importlib import import_module

    from nexus.workbench import history_checkpoint as cache
    from nexus.workbench.history_delta import review_read

    module = import_module("nexus.workbench.history_delta")
    monkeypatch.setattr(cache, "gettempdir", lambda: str(tmp_path))
    rev = "c" * 40
    opts = EngineSettings(
        database_url=migrated_database_url,
        release_revision=rev,
        engine_hmac_current_secret="isolated-review",
    )
    account, first, second, run, other, manual = (uuid4() for _ in range(6))
    at = datetime.now(UTC) - timedelta(days=2)
    real = module.read_versions
    changed = False

    async def versions(session, now):
        v = await real(session, now)
        return replace(
            v,
            events={run: ("1" if changed else "0") * 64, other: "a" * 64},
            fingerprint=(b"x" if changed else b"y") * 32,
        )

    monkeypatch.setattr(module, "read_versions", versions)
    f = session_factory(opts)
    try:
        async with reader(f) as s:
            with review_read(s, incremental=False, revision=rev) as visit:
                state = await history_delta(s, account, at)
                state.released.update((first, second))
                state.manual.add(manual)
                state.members = {first: frozenset([run]), second: frozenset([other])}
                state.owners = {run: first, other: second}
                await state.remember(s)
                visit.complete = True
        changed = True
        async with reader(f) as s:
            with review_read(s, incremental=True) as review:
                assert await history_delta(s, account, at) is None
                assert review.original_time() is None
                review.invalidate()
        async with reader(f) as s:
            with review_read(s, incremental=True) as review:
                assert review is None
        async with reader(f) as s:
            with review_read(s, incremental=False, revision=rev):
                proof = await history_delta(s, account, at)
                assert proof.partial and proof.released == {second}
                assert not proof.manual and not proof.bindings and not proof.evidence
    finally:
        await f.kw["bind"].dispose()
