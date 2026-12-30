"""Exact installed issuer through normal mocked HTTP collector and durable once-only claims."""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import httpx
import pytest
from helpers.disclosure_observations import append_capture
from helpers.paper_batch import CALENDAR_ID
from integration.test_candidate_multistock_path import AT, _set_test_insert_clock
from integration.test_monitor_batches_pg import installed
from nexus.ops import monitor_disclosure_refresh as refresh
from nexus.ops.sec_index_local import collect_index
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
from nexus.persistence.models.runtime import AuditEvent, Job
from sqlalchemy import event, func, select, text


def settings_for_import(factory):
    from nexus.settings import EngineSettings

    return EngineSettings(
        database_url=factory.kw["bind"].url.render_as_string(hide_password=False),
        object_store_endpoint="http://127.0.0.1:9000",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("result_first", [False, True])
async def test_quiescence_serializes_with_original_result(
    migrated_database_url, result_first, monkeypatch
):
    from nexus.audit.service import append_audit_event
    from nexus.ops.monitor_probe_idle import require_monitor_probe_idle
    from nexus.paper import sec_capture_quiescence
    from nexus.paper.sec_capture_quiescence import (
        CaptureQuiesced,
        append_quiescence,
        original_markers,
        read_quiescence,
    )
    from nexus.persistence.session import session_factory
    from nexus.settings import EngineSettings

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    operation = str(uuid4())
    at = datetime(2026, 1, 1, 15, 0, 30, tzinfo=UTC)
    body = {
        "operation_id": operation,
        "account_id": str(uuid4()),
        "instrument_id": str(uuid4()),
        "rule_id": str(uuid4()),
        "identity_snapshot_id": str(uuid4()),
        "issuer_cik": "0000999999",
        "feed": "sec_disclosure_index",
        "durable_sec": True,
        "listed_history": False,
        "scheduled_at": at.replace(second=0).isoformat(),
        "archive_dir": "/test/immutable-archive",
    }

    async def result(session):
        return await append_audit_event(
            session,
            actor_id="research-monitor",
            action=refresh.RESULT,
            schema_version=refresh.SCHEMA,
            occurred_at=at + timedelta(seconds=1),
            payload={**body, "status": "failed", "provider_requests": 1},
        )

    # This test isolates transaction ordering. Actual source bindings are
    # exercised against the archived capture in the recovery integration proof.
    async def source_bindings(_session, _claim, _evidence, _recorded):
        pass

    monkeypatch.setattr(sec_capture_quiescence, "require_evidence_bindings", source_bindings)
    evidence = {
        "source_attempt": str(uuid4()),
        "source_seal": "a" * 64,
        "exit_at": (at + timedelta(minutes=10)).isoformat(),
        "exit_hash": "b" * 64,
        "producer": "unattributed",
        "snapshot_id": str(uuid4()),
        "snapshot_revision": "c" * 64,
        "check_id": str(uuid4()),
        "check_hash": "d" * 64,
        "policy": sec_capture_quiescence.POLICY,
        "originals": {
            name: "e" * 64
            for name in (
                "directory.json",
                "directory-receipt.json",
                "TEST-submissions.json",
                "TEST-submissions-receipt.json",
                "result.json",
            )
        },
    }

    async def close(session):
        return await append_quiescence(
            session,
            claim,
            evidence,
            now=at + timedelta(hours=1),
            check_only=False,
        )

    async def wait_for_outcome_lock(pid):
        async with factory.begin() as session, asyncio.timeout(5):
            while not await session.scalar(
                text(
                    "SELECT EXISTS (SELECT FROM pg_locks WHERE pid=:pid "
                    "AND locktype='advisory' AND NOT granted)"
                ),
                {"pid": pid},
            ):
                await asyncio.sleep(0.01)

    try:
        async with factory.begin() as issuer:
            claim = await append_audit_event(
                issuer,
                actor_id="research-monitor",
                action=refresh.CLAIM,
                schema_version=refresh.SCHEMA,
                occurred_at=at,
                payload=body,
            )
        async with factory() as first, factory() as second:
            winner = await (result(first) if result_first else close(first))
            pid = await second.scalar(text("SELECT pg_backend_pid()"))
            assert pid is not None
            follower = asyncio.create_task(close(second) if result_first else result(second))
            try:
                await wait_for_outcome_lock(pid)
                await first.commit()
                if result_first:
                    assert (await follower).id == winner.id
                    await second.commit()
                else:
                    with pytest.raises(CaptureQuiesced):
                        await follower
                    await second.rollback()
            finally:
                if not follower.done():
                    follower.cancel()
                    await asyncio.gather(follower, return_exceptions=True)
        async with factory.begin() as reader:
            original, canonical_result = await original_markers(reader, operation)
            disposition = await read_quiescence(reader, original)
            assert (canonical_result is not None) is result_first
            assert (disposition is not None) is (not result_first)
            assert (await close(reader)).id == winner.id
        if not result_first:
            for extra in ({"durable_sec": None}, {"restricted_worker": None}):
                async with factory.begin() as late:
                    with pytest.raises(CaptureQuiesced):
                        await append_audit_event(
                            late,
                            actor_id="research-monitor",
                            action=refresh.RESULT,
                            schema_version=refresh.SCHEMA,
                            occurred_at=at + timedelta(hours=2),
                            payload={**body, **extra, "status": "failed"},
                        )

            async def legacy_writer(_session, _operation):
                pass

            monkeypatch.setattr(sec_capture_quiescence, "require_capture_can_finish", legacy_writer)
            async with factory.begin() as legacy:
                await result(legacy)
            async with factory.begin() as reader:
                with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
                    await read_quiescence(reader, claim)
                for accept in (False, True):
                    with pytest.raises(ValueError, match="HOST_READ_PROBE_STATE_INVALID"):
                        await require_monitor_probe_idle(
                            reader, UUID(body["account_id"]), accept_quiesced_captures=accept
                        )
    finally:
        await factory.kw["bind"].dispose()


async def setup(database_url, monkeypatch, root, *, listed_history=False):
    factory, settings, store, captured, pointer = await installed(
        database_url, monkeypatch, root, kinds=("disclosure",), listed_history=listed_history
    )
    async with factory() as session:
        run = await session.get(AgentResearchRunRecord, pointer.source_run_id)
        model_id = run.model_config_id
    settings = settings.model_copy(
        update={"agent_paper_cycle_enabled": True, "agent_paper_formal_model_config_id": model_id}
    )
    monkeypatch.setattr(refresh, "configured_exhibit_store", lambda session: store)
    async with factory() as session, session.begin():
        later = AT + timedelta(days=3)
        session.add(
            ExchangeCalendarSessionRecord(
                calendar_authority_id=CALENDAR_ID,
                session=later.date(),
                decision_at=later.replace(hour=21),
                market_open_at=later.replace(hour=13, minute=30),
                market_close_at=later.replace(hour=20),
                created_at=AT - timedelta(hours=1),
            )
        )
    if listed_history:
        monkeypatch.setattr(
            "nexus.monitoring.disclosure_forward.configured_exhibit_store", lambda session: store
        )
    calls = []

    async def request(request):
        calls.append(str(request.url))
        if request.url.path.endswith("-submissions-001.json"):
            return httpx.Response(
                200,
                json=dict(
                    accessionNumber=["0000123456-20-000001"],
                    form=["8-K/A"],
                    acceptanceDateTime=["2020-01-05T19:00:00Z"],
                    filingDate=["2020-01-05"],
                    primaryDocument=["old.txt"],
                ),
            )
        name = "directory" if request.url.host == "www.sec.gov" else "AAPL-submissions"
        return httpx.Response(200, content=(root / "baseline" / f"{name}.json").read_bytes())

    client = httpx.AsyncClient(
        transport=httpx.MockTransport(request),
    )
    monkeypatch.setattr(
        refresh,
        "_client",
        lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(request),
        ),
    )

    async def collect(settings, **kwargs):
        return await collect_index(settings, **kwargs, store=store)

    monkeypatch.setattr(refresh, "collect_index", collect)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return captured["clock"][0].astimezone(tz)

    monkeypatch.setattr("nexus.ops.research_identity_local.datetime", Clock)
    monkeypatch.setattr("nexus.ops.sec_listed_local.datetime", Clock)

    async def invoke(
        environment=None,
        scheduled_at=None,
        *,
        calendar_id=CALENDAR_ID,
        restricted_worker=None,
        expected_probe=None,
        first_restricted_bucket=None,
        prepare_tick=False,
    ):
        if prepare_tick:
            from nexus.ops.research_monitor import refresh_configured_observations

            return await refresh_configured_observations(
                settings,
                calendar_authority_id=calendar_id,
                scheduled_at=scheduled_at or refresh._bucket(captured["clock"][0]),
                environment={"SEC_CONTACT": "Synthetic test test@example.invalid"},
                repo_root=root,
            )
        return await refresh.refresh_disclosure_observations(
            settings,
            account_id=pointer.account_id,
            calendar_authority_id=calendar_id,
            scheduled_at=scheduled_at or refresh._bucket(captured["clock"][0]),
            environment={"SEC_CONTACT": "Synthetic test test@example.invalid"}
            if environment is None
            else environment,
            repo_root=root,
            restricted_worker=restricted_worker,
            expected_probe=expected_probe,
            first_restricted_bucket=first_restricted_bucket,
        )

    return factory, store, captured, pointer, calls, client, invoke


@pytest.mark.asyncio
async def test_fresh_then_concurrent_stale_refresh_is_exact_once(
    migrated_database_url, monkeypatch, tmp_path
):
    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    try:
        fresh = await invoke({})
        assert fresh["provider_requests"] == 0 and not calls, fresh
        captured["clock"][0] = AT + timedelta(minutes=10)
        await _set_test_insert_clock(factory, captured["clock"][0])
        await append_capture(
            # Import time is current, but the real network receipt is still old.
            settings_for_import(factory),
            store,
            captured,
            factory,
            tmp_path,
            "late-stale",
            received=AT + timedelta(seconds=2),
            imported_at=captured["clock"][0],
            added=4,
        )
        async with factory() as session:
            jobs = await session.scalar(select(func.count()).select_from(Job))
        results = await asyncio.gather(invoke(), invoke())
        assert len(calls) == 2, results
        assert sorted(r["provider_requests"] for r in results) == [0, 2], results
        assert any(i["status"] == "refreshed" for r in results for i in r["items"]), results
        async with factory() as session:
            audits = tuple(
                await session.scalars(
                    select(AuditEvent).where(AuditEvent.action.in_((refresh.CLAIM, refresh.RESULT)))
                )
            )
            assert len(audits) == 2
            assert audits[0].payload["identity_snapshot_id"] == str(
                captured["identity"].snapshot_id
            )
            assert await session.scalar(select(func.count()).select_from(Job)) == jobs
        assert (await invoke())["provider_requests"] == 0
        assert len(calls) == 2
        missed = await invoke(scheduled_at=AT + timedelta(minutes=5))
        assert missed["status"] == "missed_bucket" and missed["provider_requests"] == 0
        captured["clock"][0] = AT.replace(hour=21)
        closed = await invoke()
        assert closed["status"] == "market_closed" and closed["provider_requests"] == 0
        assert len(calls) == 2
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "phase,bucket_expires",
    [("scope", False), ("claim", False), ("scope", True)],
    ids=["scope-lock-released", "claim-lock-released", "bucket-expires"],
)
async def test_refresh_survives_account_lock_contention_before_the_claim(
    migrated_database_url, monkeypatch, tmp_path, phase, bucket_expires
):
    from nexus.paper.target_service import lock_portfolio_account

    factory, _, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    first_lock_query = asyncio.Event()
    claim_pending = asyncio.Event()
    release_claim = asyncio.Event()
    make_factory = refresh.session_factory
    claim = refresh._claim

    def observe_refresh_factory(settings):
        refresh_factory = make_factory(settings)

        @event.listens_for(refresh_factory.kw["bind"].sync_engine, "before_cursor_execute")
        def observe_account_lock(conn, cursor, statement, parameters, context, executemany):
            if "advisory_xact_lock" in statement and ", 1818)" in statement:
                first_lock_query.set()

        return refresh_factory

    monkeypatch.setattr(refresh, "session_factory", observe_refresh_factory)
    if phase == "claim":

        async def hold_at_claim_start(*args, **kwargs):
            if not release_claim.is_set():
                claim_pending.set()
                await release_claim.wait()
            return await claim(*args, **kwargs)

        monkeypatch.setattr(refresh, "_claim", hold_at_claim_start)
    captured["clock"][0] = AT + timedelta(minutes=10)
    await _set_test_insert_clock(factory, captured["clock"][0])
    try:
        async with asyncio.TaskGroup() as tasks:
            if phase == "claim":
                refresh_task = tasks.create_task(invoke())
                await asyncio.wait_for(claim_pending.wait(), timeout=10)
                first_lock_query.clear()
            async with factory() as holder, holder.begin():
                await lock_portfolio_account(holder, pointer.account_id)
                if phase == "claim":
                    release_claim.set()
                else:
                    refresh_task = tasks.create_task(invoke())
                await asyncio.wait_for(first_lock_query.wait(), timeout=10)
                # Hold the real lock longer than the database's two-second lock timeout.
                await asyncio.sleep(3)
                assert not calls
                if bucket_expires:
                    captured["clock"][0] += timedelta(minutes=5)
                    await asyncio.wait_for(refresh_task, timeout=10)
        result = refresh_task.result()
        assert result["model_requests"] == 0
        assert result["job_created"] is False
        if bucket_expires:
            assert result["status"] == "missed_bucket", result
            assert result["provider_requests"] == len(calls) == 0
        else:
            assert result["status"] == "refreshed", result
            assert result["provider_requests"] == len(calls) == 2
            assert (await invoke())["provider_requests"] == 0
        async with factory() as session:
            actions = tuple(
                await session.scalars(
                    select(AuditEvent.action)
                    .where(AuditEvent.action.in_((refresh.CLAIM, refresh.RESULT)))
                    .order_by(AuditEvent.event_seq)
                )
            )
        assert actions == (() if bucket_expires else (refresh.CLAIM, refresh.RESULT))
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("expires", [False, True], ids=["same-bucket", "expired-bucket"])
async def test_host_preparation_preserves_sec_at_reconciliation_lock_contention(
    migrated_database_url, monkeypatch, tmp_path, expires
):
    from nexus.ops import monitor_price_refresh, research_monitor, sec_atom_candidates
    from nexus.paper.target_service import lock_portfolio_account

    factory, _, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    lock_requested = asyncio.Event()
    make_factory = research_monitor.session_factory

    def observe_factory(settings):
        observed_factory = make_factory(settings)

        @event.listens_for(observed_factory.kw["bind"].sync_engine, "before_cursor_execute")
        def account_lock(conn, cursor, statement, parameters, context, executemany):
            if "advisory_xact_lock" in statement and ", 1818)" in statement:
                lock_requested.set()

        return observed_factory

    async def inactive_source(*args, **kwargs):
        return {"status": "skipped", "provider_requests": 0}

    monkeypatch.setattr(research_monitor, "session_factory", observe_factory)
    monkeypatch.setattr(sec_atom_candidates, "refresh_candidates", inactive_source)
    monkeypatch.setattr(monitor_price_refresh, "refresh_price_observations", inactive_source)
    captured["clock"][0] = AT + timedelta(minutes=10)
    await _set_test_insert_clock(factory, captured["clock"][0])
    try:
        async with asyncio.TaskGroup() as tasks:
            async with factory.begin() as holder:
                await lock_portfolio_account(holder, pointer.account_id)
                tick = tasks.create_task(invoke(prepare_tick=True))
                await asyncio.wait_for(lock_requested.wait(), timeout=10)
                # Match the path that failed at the existing two-second lock timeout.
                await asyncio.sleep(3)
                assert not calls
                if expires:
                    captured["clock"][0] += timedelta(minutes=5)
                    await asyncio.wait_for(tick, timeout=10)
        outcome = tick.result()
        if expires:
            assert outcome["status"] == "missed_bucket", outcome
            assert outcome["provider_requests"] == len(calls) == 0
        else:
            assert outcome["sources"]["disclosure"]["status"] == "refreshed", outcome
            assert outcome["provider_requests"] == len(calls) == 2
        assert outcome["model_requests"] == 0
        assert outcome["job_created"] is False
        async with factory() as session:
            actions = tuple(
                await session.scalars(
                    select(AuditEvent.action)
                    .where(AuditEvent.action.in_((refresh.CLAIM, refresh.RESULT)))
                    .order_by(AuditEvent.event_seq)
                )
            )
        assert actions == (() if expires else (refresh.CLAIM, refresh.RESULT))
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("server_committed", [False, True])
async def test_forward_refresh_commit_ack_loss_preserves_claim_and_never_recollects(
    migrated_database_url, monkeypatch, tmp_path, server_committed, fault_level="application"
):
    from nexus.monitoring import disclosure_forward
    from nexus.persistence.models.data import DataSnapshot
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.orm import SessionTransaction

    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path, listed_history=True
    )
    real_establish = disclosure_forward.establish_origin
    real_commit = SessionTransaction.commit
    injected = []
    dbapi_faults, dbapi_contexts, acknowledgements = [], [], []

    async def tagged(*args, **kwargs):
        row = await real_establish(*args, **kwargs)
        args[0].info["test_forward_commit"] = row.id
        if fault_level == "dbapi":
            from helpers.commit_ack_fault import lose_commit_ack

            assert args[0].bind is not factory.kw["bind"]
            context = lose_commit_ack(args[0].bind, server_commits=server_committed)
            dbapi_contexts.append(context)
            dbapi_faults.append(context.__enter__())
        return row

    def commit(transaction, *args, **kwargs):
        if transaction.parent is None and transaction.session.info.pop("test_forward_commit", None):
            injected.append(server_committed)
            if fault_level == "dbapi":
                result = real_commit(transaction, *args, **kwargs)
                acknowledgements.append(True)
                return result
            if server_committed:
                real_commit(transaction, *args, **kwargs)
            raise OperationalError("synthetic lost commit acknowledgement", None, RuntimeError())
        return real_commit(transaction, *args, **kwargs)

    try:
        with monkeypatch.context() as fault:
            fault.setattr(disclosure_forward, "establish_origin", tagged)
            fault.setattr(SessionTransaction, "commit", commit)
            uncertain = await invoke()
            assert uncertain["status"] == "unknown", uncertain
            assert uncertain["reason"] == "SEC_INDEX_REFRESH_UNAVAILABLE"
            assert uncertain["provider_requests"] is None
        assert injected == [server_committed] and len(calls) == 4
        if fault_level == "dbapi":
            assert acknowledgements == [] and len(dbapi_faults) == 1
            assert dbapi_faults[0].boundary_calls == 1
            assert dbapi_faults[0].server_commit_completed is server_committed
        async with factory() as session:
            origins = tuple(
                await session.scalars(
                    select(DataSnapshot).where(DataSnapshot.source == disclosure_forward.SOURCE)
                )
            )
            assert len(origins) == int(server_committed)
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(AuditEvent)
                    .where(AuditEvent.action == refresh.CLAIM)
                )
                == 1
            )
            assert await session.scalar(
                select(func.count())
                .select_from(AuditEvent)
                .where(AuditEvent.action == refresh.RESULT)
            ) == int(server_committed)
            original_ids = [row.id for row in origins]
        # Same normal bucket reads the committed original or occupied claim;
        # neither lost confirmation grants another HTTP collection.
        result = await invoke()
        assert result["provider_requests"] == 0 and len(calls) == 4
        async with factory() as session:
            assert (
                list(
                    await session.scalars(
                        select(DataSnapshot.id).where(
                            DataSnapshot.source == disclosure_forward.SOURCE
                        )
                    )
                )
                == original_ids
            )
    finally:
        for context in dbapi_contexts:
            context.__exit__(None, None, None)
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_failed_claim_never_replayed_but_new_bucket_is_independent(
    migrated_database_url, monkeypatch, tmp_path
):
    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    entered = []

    async def failure(settings, **kwargs):
        entered.append(kwargs)
        raise ValueError("private provider detail")

    monkeypatch.setattr(refresh, "collect_index", failure)
    try:
        captured["clock"][0] = AT + timedelta(minutes=10)
        await _set_test_insert_clock(factory, captured["clock"][0])
        missing = await invoke({})
        assert missing["provider_requests"] == 0 and not entered, missing
        first = await invoke()
        assert first["provider_requests"] is None, first
        assert "private provider detail" not in str(first)
        second = await invoke()
        assert len(entered) == 1 and second["items"][0]["status"] == "already_claimed", second
        captured["clock"][0] += timedelta(minutes=5)
        await _set_test_insert_clock(factory, captured["clock"][0])
        await invoke()
        assert len(entered) == 2
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("late_at", ["scope", "claim"])
async def test_too_late_to_collect_never_commits_a_claim(
    migrated_database_url, monkeypatch, tmp_path, late_at, capsys
):
    import json
    from types import SimpleNamespace

    factory, _, captured, _, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    deadline = asyncio.timeout(refresh.TOTAL_TIMEOUT_SECONDS)
    original_scope, original_append = refresh._scope, refresh.append_audit_event
    attempts = []

    async def scope(*args, **kwargs):
        value = await original_scope(*args, **kwargs)
        if late_at == "scope":
            deadline.reschedule(asyncio.get_running_loop().time() + 9)
        return value

    async def append(*args, **kwargs):
        event = await original_append(*args, **kwargs)
        if kwargs["action"] == refresh.CLAIM:
            attempts.append(event.id)
            deadline.reschedule(asyncio.get_running_loop().time() + 9)
        return event

    monkeypatch.setattr(refresh, "asyncio", SimpleNamespace(timeout=lambda _: deadline))
    monkeypatch.setattr(refresh, "_scope", scope)
    monkeypatch.setattr(refresh, "append_audit_event", append)
    try:
        captured["clock"][0] = AT + timedelta(minutes=10)
        await _set_test_insert_clock(factory, captured["clock"][0])
        result = await invoke()
        assert result["status"] == "unknown" and result["reason"] == "SEC_INDEX_REFRESH_TIMEOUT"
        assert len(attempts) == (1 if late_at == "claim" else 0)
        (failure,) = [
            json.loads(line)
            for line in capsys.readouterr().err.splitlines()
            if "research.monitor.disclosure_refresh_failed" in line
        ]
        assert failure["claim_phase"] == ("before_queue" if late_at == "scope" else "before_commit")
        assert failure["claim_ordinal"] >= 1 and failure["account_lock_misses"] == 0
        assert failure["batch_elapsed_ms"] >= failure["claim_elapsed_ms"] >= 0
        assert not calls and not result["items"]
        async with factory() as session:
            assert not await session.scalar(
                select(AuditEvent.id).where(AuditEvent.action.in_((refresh.CLAIM, refresh.RESULT)))
            )
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_cancelled_collection_leaves_claim_without_replay(
    migrated_database_url, monkeypatch, tmp_path
):
    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    entered, never = asyncio.Event(), asyncio.Event()
    attempts = []

    async def suspended(settings, **kwargs):
        attempts.append(kwargs)
        entered.set()
        await never.wait()

    monkeypatch.setattr(refresh, "collect_index", suspended)
    try:
        captured["clock"][0] = AT + timedelta(minutes=10)
        await _set_test_insert_clock(factory, captured["clock"][0])
        task = asyncio.create_task(invoke())
        await asyncio.wait_for(entered.wait(), timeout=10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        result = await invoke()
        assert result["items"] == [{"status": "already_claimed"}], result
        assert len(attempts) == 1
        async with factory() as session:
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(AuditEvent)
                    .where(AuditEvent.action == refresh.CLAIM)
                )
                == 1
            )
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(AuditEvent)
                    .where(AuditEvent.action == refresh.RESULT)
                )
                == 0
            )
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_identity_drift_not_imported_and_stale_source_never_becomes_false(
    migrated_database_url, monkeypatch, tmp_path
):
    import json

    from nexus.persistence.models.data import DataSnapshot

    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    drift_calls = []

    async def drift(request):
        drift_calls.append(str(request.url))
        if request.url.host == "www.sec.gov":
            data = json.loads((tmp_path / "baseline" / "directory.json").read_bytes())
            data["data"][0][0] = 999999
        else:
            data = json.loads((tmp_path / "baseline" / "AAPL-submissions.json").read_bytes())
            data["cik"] = 999999
        return httpx.Response(200, json=data)

    drift_client = httpx.AsyncClient(transport=httpx.MockTransport(drift))

    async def collect(settings, **kwargs):
        return await collect_index(settings, **kwargs, store=store)

    monkeypatch.setattr(refresh, "collect_index", collect)
    monkeypatch.setattr(
        refresh,
        "_client",
        lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(drift),
        ),
    )
    try:
        captured["clock"][0] = AT + timedelta(minutes=10)
        await _set_test_insert_clock(factory, captured["clock"][0])
        async with factory() as session:
            before = await session.scalar(
                select(func.count())
                .select_from(DataSnapshot)
                .where(DataSnapshot.source == "sec_disclosure_index")
            )
        result = await invoke()
        assert result["items"][0]["status"] == "failed", result
        assert result["provider_requests"] == len(drift_calls) == 2
        async with factory() as session:
            after = await session.scalar(
                select(func.count())
                .select_from(DataSnapshot)
                .where(DataSnapshot.source == "sec_disclosure_index")
            )
            assert before == after
            observed = await refresh.read_disclosure_observation(
                session, plan=pointer, now=captured["clock"][0]
            )
            assert observed.result == "unknown" and observed.reason == "SEC_INDEX_STALE"
        assert (await invoke())["provider_requests"] == 0
        assert len(drift_calls) == 2
    finally:
        await drift_client.aclose()
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_valid_capture_does_not_override_later_source_gap(
    migrated_database_url, monkeypatch, tmp_path
):
    from nexus.monitoring import batches
    from nexus.persistence.models.monitoring import MonitorCheck, MonitorTrigger

    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    original = refresh.collect_index

    async def no_current_source(*args, **kwargs):
        return False

    async def source_changed(settings, **kwargs):
        result = await original(settings, **kwargs)
        # A newer daily result without coverage invalidates this old installed source.
        # Exercise the scanner's real coverage gate after source import, before D.
        monkeypatch.setattr(batches, "disclosure_source_current", no_current_source)
        return result

    monkeypatch.setattr(refresh, "collect_index", source_changed)
    try:
        captured["clock"][0] = AT + timedelta(minutes=10)
        await _set_test_insert_clock(factory, captured["clock"][0])
        result = await invoke()
        assert result["provider_requests"] == 2 and result["items"][0]["status"] == "refreshed", (
            result
        )
        async with factory() as session, session.begin():
            scan = await batches.scan_stock_batch(
                session,
                account_id=pointer.account_id,
                instrument_id=pointer.instrument_id,
                now=captured["clock"][0],
            )
            assert scan["new_triggers"] == 0 and scan["unknown"] == 1, scan
        async with factory() as session:
            check = await session.scalar(
                select(MonitorCheck).where(MonitorCheck.instrument_id == pointer.instrument_id)
            )
            assert check.result == "unknown" and check.reason == "MONITOR_AWAITING_RECONCILIATION"
            assert await session.scalar(select(func.count()).select_from(MonitorTrigger)) == 0
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_slow_original_readback_cannot_claim_a_missed_bucket(
    migrated_database_url, monkeypatch, tmp_path
):
    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    original = refresh._capture

    async def late(*args, **kwargs):
        value = await original(*args, **kwargs)
        captured["clock"][0] = AT + timedelta(minutes=15)
        return value

    monkeypatch.setattr(refresh, "_capture", late)
    try:
        captured["clock"][0] = AT + timedelta(minutes=10)
        await _set_test_insert_clock(factory, captured["clock"][0])
        result = await invoke()
        assert result["provider_requests"] == 0 and not calls, result
        async with factory() as session:
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(AuditEvent)
                    .where(AuditEvent.action == refresh.CLAIM)
                )
                == 0
            )
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_normal_refresh_publishes_forward_origin_once_without_old_events(
    migrated_database_url, monkeypatch, tmp_path
):
    from nexus.monitoring.disclosure_forward import SOURCE, ForwardObservation
    from nexus.monitoring.disclosure_observations import read_disclosure_observation
    from nexus.persistence.models.data import DataSnapshot
    from nexus.persistence.models.monitoring import MonitorPlan, MonitorTrigger

    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path, listed_history=True
    )
    try:
        results = await asyncio.gather(invoke(), invoke())
        assert len(calls) == 4, results
        assert any(r["status"] == "refreshed" for r in results), results
        async with factory() as session:
            plan = await session.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            observation = await read_disclosure_observation(
                session, plan=plan, now=captured["clock"][0]
            )
            assert isinstance(observation, ForwardObservation)
            assert observation.reason == "SEC_INDEX_FORWARD_BASELINE_ESTABLISHED"
            assert not observation.added
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(DataSnapshot)
                    .where(DataSnapshot.source == SOURCE)
                )
                == 1
            )
            assert await session.scalar(select(func.count()).select_from(MonitorTrigger)) == 0
        assert (await invoke())["provider_requests"] == 0
        assert len(calls) == 4
        captured["clock"][0] = AT + timedelta(minutes=10)
        await _set_test_insert_clock(factory, captured["clock"][0])
        assert (await invoke())["status"] == "refreshed"
        assert len(calls) == 8
        async with factory() as session:
            observation = await read_disclosure_observation(
                session, plan=plan, now=captured["clock"][0]
            )
            assert observation.result == "false" and observation.old_history_gap == "unknown"
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(DataSnapshot)
                    .where(DataSnapshot.source == SOURCE)
                )
                == 1
            )
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_forward_route_survives_complete_legacy_baseline_projection(
    migrated_database_url, monkeypatch, tmp_path
):
    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path, listed_history=True
    )
    try:
        assert (await invoke())["status"] == "refreshed"
        original = refresh._capture

        async def complete_baseline(*args, **kwargs):
            # Trusted-reader projection isolates routing from archive parsing.
            # A successor's v1 baseline completeness cannot reset its inherited v2 route.
            row, index = await original(*args, **kwargs)
            return row, index.model_copy(update={"history_complete": True})

        monkeypatch.setattr(refresh, "_capture", complete_baseline)
        captured["clock"][0] = AT + timedelta(minutes=10)
        await _set_test_insert_clock(factory, captured["clock"][0])
        result = await invoke()
        assert result["status"] == "refreshed", result
        assert len(calls) == 8
        async with factory() as session:
            from nexus.monitoring.disclosure_forward import ForwardObservation
            from nexus.persistence.models.monitoring import MonitorPlan

            plan = await session.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            observed = await refresh.read_disclosure_observation(
                session, plan=plan, now=captured["clock"][0]
            )
            assert isinstance(observed, ForwardObservation) and observed.result == "false"
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("server_committed", [False, True])
async def test_forward_refresh_dbapi_ack_loss(
    migrated_database_url, monkeypatch, tmp_path, server_committed
):
    await test_forward_refresh_commit_ack_loss_preserves_claim_and_never_recollects(
        migrated_database_url, monkeypatch, tmp_path, server_committed, fault_level="dbapi"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("listed_history", [False, True])
async def test_transport_diagnostic_preserves_stale_unknown_and_original_failed_claim(
    migrated_database_url, monkeypatch, tmp_path, capsys, listed_history
):
    import json
    from pathlib import Path

    from nexus.ops.monitor_probe_idle import require_monitor_probe_idle

    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path, listed_history=listed_history
    )
    original_client = refresh._client
    failed_requests = []

    def unavailable(request):
        failed_requests.append(request.url.path)
        raise httpx.ReadTimeout("private contact test@example.invalid")

    monkeypatch.setattr(
        refresh, "_client", lambda: httpx.AsyncClient(transport=httpx.MockTransport(unavailable))
    )
    try:
        captured["clock"][0] = AT + timedelta(minutes=10)
        await _set_test_insert_clock(factory, captured["clock"][0])
        failed = await invoke()
        assert failed["items"][0]["status"] == "failed"
        assert failed_requests == ["/files/company_tickers_exchange.json"]
        assert failed["items"][0]["provider_requests"] == 1
        assert failed["provider_requests"] == 1
        log = capsys.readouterr().err
        assert "test@example.invalid" not in log
        (failure,) = [
            json.loads(line)
            for line in log.splitlines()
            if line.startswith("{") and '"research.monitor.disclosure_refresh_failed"' in line
        ]
        assert failure["event"] == "research.monitor.disclosure_refresh_failed"
        assert failure["failure_point"] == "collect"
        assert failure["failure_code"] == "VALIDATION_REJECTED"
        assert failure["sec_failure_code"] == "RETRY_BUDGET_EXHAUSTED"
        assert failure["sec_stage"] == "directory"
        assert failure["http_timeout_phase"] == "before_response_headers"
        (receipt_log,) = [
            json.loads(line)
            for line in log.splitlines()
            if '"research.monitor.disclosure_failure_receipt_committed"' in line
        ]
        assert receipt_log.keys() == {
            "event",
            "scheduled_at",
            "operation_id",
            "account_turn_wait_ms",
            "receipt_transaction_ms",
        }
        assert receipt_log["scheduled_at"] == failure["scheduled_at"]
        assert receipt_log["operation_id"] == failure["operation_id"]
        assert type(receipt_log["account_turn_wait_ms"]) is int
        assert type(receipt_log["receipt_transaction_ms"]) is int
        assert receipt_log["account_turn_wait_ms"] >= 0
        assert receipt_log["receipt_transaction_ms"] >= 0
        async with factory() as session:
            audit = await session.scalar(
                select(AuditEvent).where(
                    AuditEvent.action == refresh.RESULT,
                    AuditEvent.payload["status"].astext == "failed",
                )
            )
            payload = dict(audit.payload)
            assert receipt_log["operation_id"] == payload["operation_id"]
            assert payload["provider_requests"] == 1
            await require_monitor_probe_idle(session, pointer.account_id)
            receipt_path = Path(payload["archive_dir"]) / "result.json"
            receipt_bytes = receipt_path.read_bytes()
            receipt = json.loads(receipt_bytes)
            assert receipt["failure_phase"] == "request"
            assert receipt["failure_code"] == "RETRY_BUDGET_EXHAUSTED"
            assert receipt["http_timeout_phase"] == "before_response_headers"
            assert receipt["stage"] == "directory" and receipt["requests"] == 1
            assert receipt.get("http_status") is None
            observed = await refresh.read_disclosure_observation(
                session, plan=pointer, now=captured["clock"][0]
            )
            assert observed.result == "unknown" and observed.reason == "SEC_INDEX_STALE"
        assert (await invoke())["items"][0]["status"] == "already_claimed"
        assert len(failed_requests) == 1
        monkeypatch.setattr(refresh, "_client", original_client)
        captured["clock"][0] += timedelta(minutes=5)
        await _set_test_insert_clock(factory, captured["clock"][0])
        next_bucket = await invoke()
        assert next_bucket["status"] == "refreshed"
        assert next_bucket["provider_requests"] == len(calls) == (4 if listed_history else 2)
        assert len(failed_requests) == 1
        assert receipt_path.read_bytes() == receipt_bytes
        async with factory() as session:
            assert (await session.get(AuditEvent, audit.id)).payload == payload
            await require_monitor_probe_idle(session, pointer.account_id)
            if not listed_history:
                observed = await refresh.read_disclosure_observation(
                    session, plan=pointer, now=captured["clock"][0]
                )
                assert observed.reason != "SEC_INDEX_STALE"
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("age_seconds", "expected_requests"), [(15, 0), (16, 2), (52, 2), (53, 2), (299, 2)]
)
async def test_reuse_keeps_full_host_preparation_and_scan_freshness_budget(
    migrated_database_url, monkeypatch, tmp_path, age_seconds, expected_requests
):
    from nexus.monitoring.disclosure_observations import read_disclosure_observation
    from nexus.persistence.models.monitoring import MonitorPlan

    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    try:
        # Installation advances with actual worker time. Date a new synthetic receipt
        # after installation, away from the bucket edge, then age that exact receipt.
        received = refresh._bucket(captured["clock"][0]) + timedelta(minutes=6)
        await append_capture(
            settings_for_import(factory),
            store,
            captured,
            factory,
            tmp_path,
            "freshness-boundary",
            received=received,
            imported_at=received,
            added=3,
        )
        async with factory() as session:
            plan = await session.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            original = await read_disclosure_observation(
                session, plan=plan, now=captured["clock"][0]
            )
            assert original.received_at == received
            assert plan.effective_at <= received < plan.valid_until
        now = original.received_at + timedelta(seconds=age_seconds)
        captured["clock"][0] = now
        await _set_test_insert_clock(factory, now)
        # This inclusive budget boundary is business time, independent of wall-clock test speed.
        original_scope = refresh._scope

        async def scope_at_business_time(*args, **kwargs):
            _, instruments = await original_scope(*args, **kwargs)
            return now, instruments

        monkeypatch.setattr(refresh, "_scope", scope_at_business_time)
        result = await invoke()
        assert result["provider_requests"] == len(calls) == expected_requests, result
        if expected_requests:
            assert any(item["status"] == "refreshed" for item in result["items"])
        async with factory() as session:
            # A reused observation must still be fresh at the full work deadline.
            checked_at = now + timedelta(seconds=285)
            observed = await read_disclosure_observation(session, plan=plan, now=checked_at)
            assert observed.reason != "SEC_INDEX_STALE"
            assert observed.received_at is not None
            assert checked_at - observed.received_at <= timedelta(seconds=300)
            audits = tuple(
                await session.scalars(
                    select(AuditEvent).where(AuditEvent.action.in_((refresh.CLAIM, refresh.RESULT)))
                )
            )
            assert len(audits) == (2 if expected_requests else 0)
        assert (await invoke())["provider_requests"] == 0
        assert len(calls) == expected_requests
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_durable_claim_reuses_versioned_identity_only_within_one_transaction(
    migrated_database_url, monkeypatch, tmp_path
):
    from unittest.mock import AsyncMock, Mock

    from nexus.market import current_identity
    from nexus.monitoring import durable_sec_host as host
    from nexus.monitoring import durable_sec_storage as durable
    from nexus.persistence.models.monitoring import MonitorPlan

    factory, settings, store, captured, pointer = await installed(
        migrated_database_url, monkeypatch, tmp_path, kinds=("disclosure",), independent=True
    )
    monkeypatch.setattr(durable, "configured_exhibit_store", lambda _: store)
    try:
        async with factory.begin() as db:
            plan = await db.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await durable.enable_rule(db, account_id=pointer.account_id, plan_id=plan.id)
        original_scope = refresh._scope

        async def scope_at_business_time(session, *args, **kwargs):
            # The fixture freezes its market calendar, but durable rule publication
            # and eligibility use the database clock.
            _, instruments = await original_scope(session, *args, **kwargs)
            now = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
            return now, instruments

        monkeypatch.setattr(refresh, "_scope", scope_at_business_time)
        read = AsyncMock(wraps=store.read_raw)
        parse = Mock(wraps=current_identity._parse_current_common_stock)
        identity = AsyncMock(wraps=host._read_identity)
        monkeypatch.setattr(store, "read_raw", read)
        monkeypatch.setattr(current_identity, "_parse_current_common_stock", parse)
        monkeypatch.setattr(host, "_read_identity", identity)

        async def claim():
            async with factory.begin() as db:
                db.info["sec_exhibit_store"] = store
                result = await refresh._claim(
                    db,
                    settings,
                    account_id=pointer.account_id,
                    calendar_id=CALENDAR_ID,
                    instrument_id=rule.instrument_id,
                    scheduled=refresh._bucket(captured["clock"][0]),
                    repo_root=tmp_path,
                    contact=None,
                )
                assert db.info["sec_exhibit_store"] is store
                return result

        for iteration in (1, 2):
            assert await claim() == {"status": "blocked", "reason": "SEC_MONITOR_CONTACT_REQUIRED"}
            # Anchor and latest still revalidate independently, even if identical.
            assert identity.await_count == 2 * iteration
            assert all(
                c.kwargs["snapshot_id"] == rule.identity_snapshot_id
                for c in identity.await_args_list
            )
            assert read.await_count == 4 * iteration
            assert parse.call_count == iteration
        read.return_value = b"tampered"
        with pytest.raises(ValueError):
            await claim()
        assert read.await_count == 9
        async with factory() as db:
            assert not await db.scalar(
                select(AuditEvent.id).where(AuditEvent.action.in_((refresh.CLAIM, refresh.RESULT)))
            )
    finally:
        await factory.kw["bind"].dispose()
