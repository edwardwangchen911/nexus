"""Real database, exact test identity, and a local replacement for Bark transport."""

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import uuid4

import httpx
import pytest
from integration.test_monitor_disclosure_refresh_pg import setup
from nexus.notifications import bark_diagnostic
from nexus.notifications.bark_diagnostic import (
    DiagnosticScope,
    dispatch_one_diagnostic,
    issue_diagnostic,
    read_diagnostic_authority,
    revoke_diagnostic,
)
from nexus.notifications.diagnostic import enqueue_diagnostic_notification
from nexus.notifications.worker import (
    BarkSecWorkerSettings,
    load_bark_worker_settings,
    run_bark_diagnostic_worker,
    run_bark_sec_worker,
    run_bark_worker,
)
from nexus.ops import bark_sec
from nexus.outbox.models import PublisherSpec
from nexus.outbox.registry import PublisherRegistry
from nexus.paper.host_probe_state import (
    BARK_HOLD_ROUTE,
    RESEARCH_SCHEMA,
    HostSendBlocked,
    ResearchOnlyState,
    _append_bark_hold,
    _store_state,
)
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.runtime import (
    IdempotencyRecord,
    OutboxDeliveryAttempt,
    OutboxEvent,
    WorkerHeartbeat,
)
from pydantic import SecretStr
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import SQLAlchemyError


async def _append_hold(db, account_id):
    attempt = uuid4()
    _append_bark_hold(db, account_id, attempt, "a" * 64)
    await db.flush()
    return await db.scalar(
        select(IdempotencyRecord.id).where(
            IdempotencyRecord.route == BARK_HOLD_ROUTE,
            IdempotencyRecord.idempotency_key == str(attempt),
        )
    )


async def diagnostic_context(database, monkeypatch, tmp_path, *, heartbeat_age=timedelta()):
    factory, _, _, pointer, _, client, _ = await setup(database, monkeypatch, tmp_path)
    monkeypatch.undo()
    await client.aclose()
    account_id = pointer.account_id
    host_attempt = uuid4()
    version = f"nexus-manual-paper-v1+{'a' * 40}"
    host_id = f"agent-paper-loop-{host_attempt}:manual:{'b' * 64}"
    async with factory.begin() as session:
        now = await session.scalar(select(func.pg_catalog.clock_timestamp()))
        hold_id = await _append_hold(session, account_id)
        started = now - timedelta(minutes=1)
        session.add(
            WorkerHeartbeat(
                queue="agent_paper",
                worker_id=host_id,
                started_at=started,
                seen_at=now - heartbeat_age,
                process_version=version,
                migration_head=CURRENT_MIGRATION_HEAD,
            )
        )
        await _store_state(
            session,
            account_id,
            ResearchOnlyState(
                worker=host_id,
                started=started.isoformat(),
                version=version,
                consecutive=0,
                total=0,
                reason="RESEARCH_ONLY_ACTIVE",
                stage="research_only_startup",
                stage_ms=0,
                elapsed_ms=0,
                operation_id=str(host_attempt),
                recorded_at=now.isoformat(),
                clean_stop="b" * 64,
                source_hold="c" * 64,
                sealed_history="a" * 64,
                notifications_allowed=False,
            ),
            BARK_HOLD_ROUTE,
            RESEARCH_SCHEMA,
            _append_bark_hold,
            same=False,
        )
    env = {
        "DATABASE_URL": database,
        "NEXUS_BARK_DEVICE_KEY": "fixture-device",
        "NEXUS_BARK_ENCRYPTION_KEY": "0123456789abcdef",
    }
    worker = BarkSecWorkerSettings.model_validate(env | {"NEXUS_BARK_SEC_CONSUMER_KEY": "2" * 64})
    legacy = load_bark_worker_settings(
        env
        | {
            "NEXUS_BARK_ENABLED": "true",
            "NEXUS_BARK_ACTIVATED_AT": (now - timedelta(minutes=5)).isoformat(),
        }
    )
    scope = DiagnosticScope(
        test_id=uuid4(),
        account_id=account_id,
        authorization_message_id=uuid4(),
        recipient_digest=worker.identity().recipient_digest,
        consumer_digest=worker.identity().consumer_digest,
        hold_ids=(hold_id,),
    )
    return factory, worker, legacy, scope, now


@pytest.mark.asyncio
async def test_managed_diagnostic_sends_only_exact_uuid_and_keeps_old_queue(
    migrated_database_url, monkeypatch, tmp_path
):
    factory, worker, legacy, scope, now = await diagnostic_context(
        migrated_database_url, monkeypatch, tmp_path
    )
    operator = bark_sec.DiagnosticOperatorSettings.model_validate(
        {"DATABASE_URL": migrated_database_url, "scope": scope}
    )
    expiry = now + timedelta(minutes=4)
    issue = bark_sec._parser().parse_args(
        [
            "--config",
            str(tmp_path / "operator.json"),
            "diagnostic-issue",
            "--expires-at",
            expiry.isoformat(),
        ]
    )
    old, other = uuid4(), uuid4()
    try:
        async with factory.begin() as db:
            for test_id in (old, other):
                await enqueue_diagnostic_notification(db, test_id=test_id, activated_at=now)
            row = await db.get(OutboxEvent, old)
            row.status = "delivering"
            row.available_at = now
            row.attempt_count = 1
            db.add(
                OutboxDeliveryAttempt(
                    outbox_event_id=old,
                    attempt_no=1,
                    worker_id="old-test-worker",
                    lease_token=uuid4(),
                    started_at=now - timedelta(seconds=1),
                    outcome="delivering",
                )
            )

        issued = await bark_sec._manage_diagnostic(operator, issue)
        assert issued["grant_status"] == "issued" and issued["attempt_count"] == 0
        assert await bark_sec._manage_diagnostic(operator, issue) == issued
        requests = []

        async def respond(request):
            requests.append((request.method, request.url.path))
            return httpx.Response(200, json={"code": 200})

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as transport:
            assert not await run_bark_diagnostic_worker(
                worker, test_id=other, verify_config=lambda: None, client=transport
            )
            assert not await run_bark_diagnostic_worker(
                worker, test_id=old, verify_config=lambda: None, client=transport
            )
            wrong = worker.model_copy(update={"consumer_key": SecretStr("3" * 64)})
            assert not await run_bark_diagnostic_worker(
                wrong, test_id=scope.test_id, verify_config=lambda: None, client=transport
            )
            assert (
                sum(
                    await asyncio.gather(
                        *(
                            run_bark_diagnostic_worker(
                                worker,
                                test_id=scope.test_id,
                                verify_config=lambda: None,
                                client=transport,
                            )
                            for _ in range(2)
                        )
                    )
                )
                == 1
            )
            assert requests == [("POST", "/push")]
            async with factory.begin() as db:
                old_row = await db.get(OutboxEvent, old)
                old_attempt = await db.scalar(
                    select(OutboxDeliveryAttempt).where(
                        OutboxDeliveryAttempt.outbox_event_id == old
                    )
                )
                stale = await db.get(OutboxEvent, other)
                assert (old_row.status, old_attempt.outcome, stale.status) == (
                    "delivering",
                    "delivering",
                    "queued",
                )
            assert await run_bark_worker(legacy, run_forever=False, client=transport) == 0
            assert await run_bark_sec_worker(worker, run_forever=False, client=transport) == 0
            assert requests == [("POST", "/push")]
        async with factory.begin() as db:
            final = await read_diagnostic_authority(db, scope)
            assert final["status"] == "provider_accepted" and final["attempt_count"] == 1
            assert final["device_delivery"] == "unverified"
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "revoke",
        "hold",
        "config",
        "expiry",
        "wrong_host_schema",
        "lost_completion",
        "transport_timeout",
    ],
)
async def test_claim_never_grants_second_transport(
    migrated_database_url, monkeypatch, tmp_path, change
):
    factory, worker, _, scope, now = await diagnostic_context(
        migrated_database_url, monkeypatch, tmp_path
    )
    try:
        async with factory.begin() as db:
            await issue_diagnostic(db, scope, now + timedelta(minutes=4))
        original_dispatch = bark_diagnostic.dispatch_outbox_once
        requests = []

        async def changed_dispatch(*args, **kwargs):
            registry = kwargs["registry"]
            kind, schema = next(iter(registry.keys))
            current = registry.resolve(kind, schema)

            async def publish(message):
                if change == "revoke":
                    async with factory.begin() as db:
                        await revoke_diagnostic(db, scope)
                elif change == "hold":
                    async with factory.begin() as db:
                        await _append_hold(db, scope.account_id)
                elif change == "wrong_host_schema":
                    async with factory.begin() as db:
                        await db.execute(
                            update(WorkerHeartbeat).values(migration_head="older-schema")
                        )
                if change == "expiry":

                    async def expired(_):
                        return now + timedelta(minutes=5)

                    with monkeypatch.context() as fake_clock:
                        fake_clock.setattr(bark_diagnostic, "_now", expired)
                        await current.publisher(message)
                else:
                    await current.publisher(message)

            async def lose_completion(_):
                if change == "lost_completion":
                    raise RuntimeError("controlled loss of completion")

            kwargs["registry"] = PublisherRegistry([PublisherSpec(kind, schema, True, publish)])
            return await original_dispatch(*args, **kwargs, after_publish=lose_completion)

        reads = 0

        def config():
            nonlocal reads
            reads += 1
            if change == "config" and reads > 1:
                raise ValueError("controlled worker configuration change")

        async def respond(request):
            requests.append((request.method, request.url.path))
            if change == "lost_completion":
                with pytest.raises(ValueError, match="BARK_SEC_SEND_FENCE_BUSY"):
                    async with factory.begin() as db:
                        await revoke_diagnostic(db, scope)
            if change == "transport_timeout":
                raise httpx.ReadTimeout("fixture response not confirmed", request=request)
            return httpx.Response(200, json={"code": 200})

        monkeypatch.setattr(bark_diagnostic, "dispatch_outbox_once", changed_dispatch)
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as transport:
            if change == "lost_completion":
                with pytest.raises(RuntimeError, match="controlled loss"):
                    await run_bark_diagnostic_worker(
                        worker, test_id=scope.test_id, verify_config=config, client=transport
                    )
            else:
                assert await run_bark_diagnostic_worker(
                    worker, test_id=scope.test_id, verify_config=config, client=transport
                )
            assert not await run_bark_diagnostic_worker(
                worker, test_id=scope.test_id, verify_config=lambda: None, client=transport
            )
        assert requests == (
            [("POST", "/push")] if change in {"lost_completion", "transport_timeout"} else []
        )
        async with factory.begin() as db:
            final = await read_diagnostic_authority(db, scope)
            assert final["status"] == "unknown" and final["attempt_count"] == 1
            if change == "revoke":
                assert final["grant_status"] == "revoked"
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_authority_requires_atomic_original_and_committed_grant(
    migrated_database_url, monkeypatch, tmp_path
):
    factory, _, _, scope, now = await diagnostic_context(
        migrated_database_url, monkeypatch, tmp_path
    )
    try:
        expiry = now + timedelta(minutes=4)
        with pytest.raises(RuntimeError, match="rollback"):
            async with factory.begin() as db:
                async with db.begin_nested():
                    await issue_diagnostic(db, scope, expiry)
                with pytest.raises(ValueError, match="SCOPE_INVALID"):
                    await read_diagnostic_authority(db, scope)
                async with factory.begin() as observer:
                    current = await read_diagnostic_authority(observer, scope)
                    assert current["grant_status"] == "not_found"
                raise RuntimeError("rollback")
        async with factory.begin() as db:
            current = await read_diagnostic_authority(db, scope)
            assert current["grant_status"] == "not_found"
            await enqueue_diagnostic_notification(db, test_id=scope.test_id, activated_at=now)
        async with factory.begin() as db:
            with pytest.raises(ValueError, match="SCOPE_INVALID"):
                await issue_diagnostic(db, scope, expiry)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_no_second_attempt_after_grant_or_claim_commit_reply_is_lost(
    migrated_database_url, monkeypatch, tmp_path
):
    factory, worker, _, scope, now = await diagnostic_context(
        migrated_database_url, monkeypatch, tmp_path
    )

    class LoseIssueReply:
        kw = factory.kw
        begins = 0

        @asynccontextmanager
        async def begin(self):
            self.begins += 1
            async with factory.begin() as db:
                yield db
            if self.begins == 1:
                raise SQLAlchemyError("isolated lost grant commit reply")

    class LoseClaimReply:
        def __init__(self, session):
            self.session = session

        def __getattr__(self, name):
            return getattr(self.session, name)

        @asynccontextmanager
        async def begin(self):
            async with self.session.begin():
                yield self.session
            raise SQLAlchemyError("isolated lost claim commit reply")

    @asynccontextmanager
    async def altered_claim_session():
        async with factory() as db:
            yield LoseClaimReply(db)

    try:
        operator = bark_sec.DiagnosticOperatorSettings.model_validate(
            {"DATABASE_URL": migrated_database_url, "scope": scope}
        )
        expiry = now + timedelta(minutes=4)
        issue = bark_sec._parser().parse_args(
            [
                "--config",
                str(tmp_path / "operator.json"),
                "diagnostic-issue",
                "--expires-at",
                expiry.isoformat(),
            ]
        )
        issuer = LoseIssueReply()
        with monkeypatch.context() as lost_reply:
            lost_reply.setattr(bark_sec, "session_factory", lambda _: issuer)
            result = await bark_sec._manage_diagnostic(operator, issue)
            assert result["grant_status"] == "issued" and issuer.begins == 2

        async def reject_transport(_):
            pytest.fail("an unconfirmed claim cannot enter transport")

        kwargs = {
            "test_id": scope.test_id,
            "consumer": worker.identity(),
            "publisher": reject_transport,
            "verify_config": lambda: None,
        }
        with pytest.raises(SQLAlchemyError, match="lost claim commit"):
            await dispatch_one_diagnostic(altered_claim_session, **kwargs)
        assert not await dispatch_one_diagnostic(factory, **kwargs)
        async with factory.begin() as db:
            final = await read_diagnostic_authority(db, scope)
            assert final["attempt_count"] == 1 and final["status"] == "unknown"
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_outbox_lock_wait_cannot_outlive_the_host_heartbeat(
    migrated_database_url, monkeypatch, tmp_path
):
    factory, worker, _, scope, now = await diagnostic_context(
        migrated_database_url, monkeypatch, tmp_path, heartbeat_age=timedelta(seconds=20)
    )
    checked = asyncio.Event()
    lock_acquired = asyncio.Event()
    requests = []
    checks = 0
    final_pid = None
    original_gate = bark_diagnostic._require_live
    original_dispatch = bark_diagnostic.dispatch_outbox_once
    expiry = now + timedelta(minutes=4)

    async def observed_gate(session, *args, **kwargs):
        nonlocal checks, final_pid
        grant = await original_gate(session, *args, **kwargs)
        checks += 1
        if checks == 2:
            final_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            checked.set()
        return grant

    async def hold_row():
        async with factory.begin() as holder:
            locked = await holder.scalar(
                select(OutboxEvent).where(OutboxEvent.id == scope.test_id).with_for_update()
            )
            holder_pid = await holder.scalar(text("SELECT pg_backend_pid()"))
            lock_acquired.set()
            async with asyncio.timeout(12):
                await checked.wait()
                while True:
                    async with factory() as observer:
                        blocked = await observer.scalar(
                            text("SELECT :holder = ANY(pg_blocking_pids(:sender))"),
                            {"holder": holder_pid, "sender": final_pid},
                        )
                    if blocked:
                        break
                    await asyncio.sleep(0.1)
            # Advance the real database clock while keeping the authorized
            # outbox row locked. Unlike the permit and lease, the beat expires.
            await holder.execute(text("SELECT pg_sleep(12)"))
            at = await holder.scalar(select(func.pg_catalog.clock_timestamp()))
            beat = await holder.scalar(select(WorkerHeartbeat.seen_at))
            assert beat + timedelta(seconds=30) < at < min(expiry, locked.available_at)

    async def delayed_dispatch(*args, **kwargs):
        registry = kwargs["registry"]
        kind, schema = next(iter(registry.keys))
        current = registry.resolve(kind, schema)

        async def publish(message):
            holder = asyncio.create_task(hold_row())
            try:
                async with asyncio.timeout(18):
                    await lock_acquired.wait()
                    await current.publisher(message)
            finally:
                await holder

        kwargs["registry"] = PublisherRegistry([PublisherSpec(kind, schema, True, publish)])
        return await original_dispatch(*args, **kwargs, raise_publisher_errors=True)

    async def receive(request):
        requests.append(request.url.path)
        return httpx.Response(200, json={"code": 200})

    try:
        async with factory.begin() as db:
            await issue_diagnostic(db, scope, expiry)
        monkeypatch.setattr(bark_diagnostic, "_require_live", observed_gate)
        monkeypatch.setattr(bark_diagnostic, "dispatch_outbox_once", delayed_dispatch)
        async with httpx.AsyncClient(transport=httpx.MockTransport(receive)) as transport:
            try:
                assert await run_bark_diagnostic_worker(
                    worker, test_id=scope.test_id, verify_config=lambda: None, client=transport
                )
            except HostSendBlocked:
                assert checked.is_set()
            assert not await run_bark_diagnostic_worker(
                worker, test_id=scope.test_id, verify_config=lambda: None, client=transport
            )
        assert checked.is_set()
        assert requests == []
        async with factory.begin() as db:
            result = await read_diagnostic_authority(db, scope)
            assert result["attempt_count"] == 1 and result["status"] == "unknown"
    finally:
        await factory.kw["bind"].dispose()
