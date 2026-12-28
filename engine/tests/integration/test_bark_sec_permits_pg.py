import asyncio
import json
import shutil
from contextlib import asynccontextmanager
from datetime import timedelta
from hashlib import sha256
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from integration.test_monitor_disclosure_refresh_pg import settings_for_import, setup
from nexus.api.routes.research import get_research_run
from nexus.jobs.models import QueueName, job_input_hash
from nexus.jobs.repository import upsert_worker_heartbeat
from nexus.monitoring import durable_sec_host, durable_sec_storage
from nexus.monitoring.durable_sec_storage import enable_rule
from nexus.ops.durable_sec_index_local import import_durable_index
from nexus.paper.host_probe_state import BARK_HOLD_ROUTE
from nexus.persistence.models.monitoring import MonitorPlan
from nexus.persistence.models.runtime import IdempotencyRecord
from sqlalchemy import func, select, text
from sqlalchemy.exc import SQLAlchemyError


async def _append_hold(session, account_id):
    attempt = uuid4()
    payload = {
        "account_id": str(account_id),
        "attempt_id": str(attempt),
        "seal": "a" * 64,
        "notifications_allowed": False,
    }
    record = IdempotencyRecord(
        actor_id=f"host-read-probe:{account_id}",
        route=BARK_HOLD_ROUTE,
        idempotency_key=str(attempt),
        request_hash=job_input_hash(payload),
        schema_version="host_bark_hold_v1",
        response_payload=payload,
    )
    session.add(record)
    await session.flush()
    return record.id


@pytest.mark.asyncio
async def test_observation_enable_commits_once_or_remains_absent(
    migrated_database_url, monkeypatch, tmp_path
):
    from nexus.notifications.bark_sec_permits import enable_observation_notices, issue_permit
    from nexus.ops import bark_sec
    from nexus.persistence.models.sec_monitor import BarkSecObservationEnable
    from sqlalchemy.exc import DBAPIError
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import SessionTransaction

    real_scalar = AsyncSession.scalar
    factory, store, _, pointer, _, client, _ = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    monkeypatch.setattr(AsyncSession, "scalar", real_scalar)
    monkeypatch.setattr(durable_sec_storage, "configured_exhibit_store", lambda session: store)
    permit_id = uuid4()
    try:
        async with factory.begin() as db:
            plan = await db.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await enable_rule(db, account_id=pointer.account_id, plan_id=plan.id)
            hold = await _append_hold(db, pointer.account_id)
            now = await db.scalar(select(func.pg_catalog.clock_timestamp()))
        effective = now + timedelta(minutes=3)
        async with factory.begin() as db:
            await issue_permit(
                db,
                operation_id=permit_id,
                rule_id=rule.id,
                account_id=pointer.account_id,
                recipient_digest="c" * 64,
                consumer_digest="d" * 64,
                covered_hold_ids=(hold,),
                expires_at=now + timedelta(minutes=6),
            )
        with pytest.raises(DBAPIError) as timeout_error:
            async with factory.begin() as writer:
                async with writer.begin_nested():
                    await enable_observation_notices(
                        writer, permit_id=permit_id, effective_at=effective
                    )
                async with factory() as reader:
                    assert await reader.get(BarkSecObservationEnable, permit_id) is None
                writer_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
                assert await writer.scalar(text("SHOW transaction_timeout")) == "8s"
                await writer.execute(text("SELECT pg_sleep(9)"))
        assert timeout_error.value.connection_invalidated
        async with factory() as reader:
            assert await reader.get(BarkSecObservationEnable, permit_id) is None
            assert not await reader.scalar(
                text("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE pid=:pid)"),
                {"pid": writer_pid},
            )

        settings = bark_sec.OperatorSettings.model_validate(
            {
                "DATABASE_URL": migrated_database_url,
                "account_id": pointer.account_id,
                "rule_ids": [rule.id],
                "recipient_digest": "c" * 64,
                "consumer_digest": "d" * 64,
            }
        )
        args = bark_sec._parser().parse_args(
            [
                "--config",
                "unused",
                "enable-observations",
                "--permit-id",
                str(permit_id),
                "--effective-at",
                effective.isoformat(),
            ]
        )
        original = bark_sec.enable_observation_notices
        commit = SessionTransaction.commit
        writes = []

        async def register(session, **kwargs):
            writes.append(kwargs["permit_id"])
            row = await original(session, **kwargs)
            session.info["test_lost_enable_ack"] = True
            return row

        def lose_confirmation(transaction, *args, **kwargs):
            lose = transaction.parent is None and transaction.session.info.pop(
                "test_lost_enable_ack", False
            )
            response = commit(transaction, *args, **kwargs)
            if lose:
                raise TimeoutError("controlled missing commit confirmation")
            return response

        monkeypatch.setattr(bark_sec, "enable_observation_notices", register)
        monkeypatch.setattr(SessionTransaction, "commit", lose_confirmation)
        result = await bark_sec._manage(settings, args)
        assert result["observation_effective_at"] == effective.isoformat()
        assert result["observation_enabled"] is False
        assert writes == [permit_id]
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_sec_permit_visibility_identity_revocation_and_new_hold(
    migrated_database_url, monkeypatch, tmp_path
):
    from nexus.notifications.bark_sec_permits import (
        issue_permit,
        read_active_permit,
        revoke_permit,
    )
    from nexus.ops import bark_sec

    factory, store, _, pointer, _, client, _ = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    monkeypatch.setattr(durable_sec_storage, "configured_exhibit_store", lambda session: store)
    try:
        account_id = pointer.account_id

        async with factory.begin() as session:
            plan = await session.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await enable_rule(session, account_id=account_id, plan_id=plan.id)
            hold_id = await _append_hold(session, account_id)
            now = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))

        scope = dict(
            account_id=account_id,
            rule_id=rule.id,
            recipient_digest="b" * 64,
            consumer_digest="c" * 64,
            covered_hold_ids=(hold_id,),
            expires_at=now + timedelta(hours=1),
        )
        with pytest.raises(RuntimeError, match="rollback without permission"):
            async with factory.begin() as writer:
                await issue_permit(writer, operation_id=uuid4(), **scope)
                raise RuntimeError("rollback without permission")
        async with factory() as observer:
            assert await read_active_permit(observer, rule_id=rule.id) is None

        async def view_permission(session, header):
            response = await get_research_run(
                run_id=pointer.source_run_id,
                actor=SimpleNamespace(request_id=uuid4()),
                session=session,
                sec_notice_permit_view=header,
            )
            return json.loads(response.body)["data"]["durable_disclosure"]

        async with factory() as observer:
            assert "notice_permit" not in await view_permission(observer, None)
            assert (await view_permission(observer, "1"))["notice_permit"] == {
                "active": False,
                "expires_at": None,
            }
        permit_id = uuid4()
        async with factory.begin() as writer:
            issued = await issue_permit(writer, operation_id=permit_id, **scope)
            assert issued.id == permit_id
            assert await read_active_permit(writer, rule_id=rule.id) is None
            async with factory() as observer:
                assert await read_active_permit(observer, rule_id=rule.id) is None

        async with factory.begin() as writer:
            prior = await issue_permit(writer, operation_id=permit_id, **scope)
            assert prior.id == permit_id and prior.effective_at == issued.effective_at
            with pytest.raises(ValueError, match="BARK_SEC_PERMIT_SCOPE_INVALID"):
                await issue_permit(
                    writer, operation_id=permit_id, **(scope | {"consumer_digest": "d" * 64})
                )
            assert (await read_active_permit(writer, rule_id=rule.id)).id == permit_id
            permit_view = (await view_permission(writer, "1"))["notice_permit"]
            assert set(permit_view) == {"active", "expires_at"}
            assert permit_view["active"] is True
            assert permit_view["expires_at"] == issued.expires_at.isoformat().replace("+00:00", "Z")

        revocation_id = uuid4()
        async with factory.begin() as writer:
            await revoke_permit(writer, permit_id=permit_id, operation_id=revocation_id)
        async with factory.begin() as writer:
            assert await read_active_permit(writer, rule_id=rule.id) is None
            await revoke_permit(writer, permit_id=permit_id, operation_id=revocation_id)
            assert (await view_permission(writer, "1"))["notice_permit"] == {
                "active": False,
                "expires_at": None,
            }

        class LoseIssueCommitAcknowledgment:
            kw = factory.kw
            calls = 0

            @asynccontextmanager
            async def begin(self):
                self.calls += 1
                async with factory.begin() as session:
                    yield session
                if self.calls == 1:
                    raise SQLAlchemyError("synthetic commit acknowledgment loss")

        next_id = uuid4()
        scoped_operator = bark_sec.OperatorSettings.model_validate(
            {
                "DATABASE_URL": migrated_database_url,
                "account_id": account_id,
                "rule_ids": [rule.id],
                "recipient_digest": scope["recipient_digest"],
                "consumer_digest": scope["consumer_digest"],
            }
        )
        issuer = LoseIssueCommitAcknowledgment()
        args = bark_sec._parser().parse_args(
            [
                "--config",
                str(tmp_path / "operator.json"),
                "issue",
                "--operation-id",
                str(next_id),
                "--rule-id",
                str(rule.id),
                "--cover-hold",
                str(hold_id),
                "--expires-at",
                scope["expires_at"].isoformat(),
            ]
        )
        with monkeypatch.context() as simulated_ack_loss:
            simulated_ack_loss.setattr(bark_sec, "session_factory", lambda _: issuer)
            rendered = await bark_sec._manage(scoped_operator, args)
        assert issuer.calls == 2 and rendered["permit_id"] == str(next_id) and rendered["active"]

        async with factory.begin() as writer:
            next_permit = await read_active_permit(writer, rule_id=rule.id)
            assert next_permit.id == next_id and next_permit.effective_at > issued.effective_at
            newer_hold_id = await _append_hold(writer, account_id)
        async with factory() as observer:
            assert await read_active_permit(observer, rule_id=rule.id) is None
            assert await observer.get(IdempotencyRecord, hold_id) is not None
            assert await observer.get(IdempotencyRecord, newer_hold_id) is not None
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()


async def _install_open_session(session, now):
    """The fixed historical research calendar does not cover this test's database clock."""
    from zoneinfo import ZoneInfo

    from nexus.persistence.models.backtest import (
        ExchangeCalendarAuthorityRecord,
        ExchangeCalendarSessionRecord,
    )

    day = now.astimezone(ZoneInfo("America/New_York")).date()
    calendar_id = uuid4()
    published = now - timedelta(minutes=10)
    session.add(
        ExchangeCalendarAuthorityRecord(
            id=calendar_id,
            exchange="XNYS",
            source="isolated synthetic calendar",
            version="finite-permit-v1",
            range_start=day,
            range_end=day,
            query_parameters={},
            completeness_status="complete",
            content_hash="a" * 64,
            published_at=published,
            created_at=published,
        )
    )
    await session.flush()
    session.add(
        ExchangeCalendarSessionRecord(
            calendar_authority_id=calendar_id,
            session=day,
            market_open_at=now - timedelta(minutes=5),
            market_close_at=now + timedelta(hours=2),
            decision_at=now + timedelta(hours=3),
            created_at=published,
        )
    )
    return calendar_id


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "current",
        "late",
        "uncommitted",
        "savepoint",
        "nested_discovery",
        "revoke_after_claim",
        "revoked_before_claim",
        "expired_before_claim",
        "config_drift",
    ],
)
async def test_normal_discovery_binds_only_new_accepted_filing(
    migrated_database_url, monkeypatch, tmp_path, case
):
    from helpers.durable_test_clock import DisposableClock
    from nexus.api.durable_sec import _read_notice
    from nexus.notifications import bark_sec_permits
    from nexus.notifications.bark_sec_permits import (
        issue_permit,
        require_bark_sec_send_fence,
        require_prospective_sec_notice,
        revoke_permit,
    )
    from nexus.notifications.durable_sec_gate import DurableSecPublisher, notice_claim_condition
    from nexus.notifications.worker import (
        BarkSecWorkerSettings,
        load_bark_worker_settings,
        run_bark_sec_worker,
        run_bark_worker,
    )
    from nexus.paper.host_probe_state import (
        RESEARCH_SCHEMA,
        ResearchOnlyState,
        _store_state,
        require_host_admitting,
    )
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
    from nexus.persistence.models.runtime import OutboxDeliveryAttempt, OutboxEvent, WorkerHeartbeat
    from nexus.persistence.models.sec_monitor import (
        BarkSecNoticeBinding,
        SecDiscoveryEvent,
        SecNotificationClaim,
    )

    permit_clock = (
        DisposableClock(migrated_database_url)
        if case in {"expired_before_claim", "revoked_before_claim"}
        else None
    )
    if permit_clock is not None:
        migrated_database_url = permit_clock.uncached_url(migrated_database_url)
    factory, store, captured, pointer, _, client, _ = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    monkeypatch.setattr(durable_sec_storage, "configured_exhibit_store", lambda session: store)
    monkeypatch.setattr(durable_sec_host, "configured_exhibit_store", lambda session: store)
    shared_config = {
        "DATABASE_URL": migrated_database_url,
        "NEXUS_BARK_DEVICE_KEY": "fixture-device",
        "NEXUS_BARK_ENCRYPTION_KEY": "0123456789abcdef",
    }
    scope_secret = "2" * 64
    worker = BarkSecWorkerSettings.model_validate(
        shared_config | {"NEXUS_BARK_SEC_CONSUMER_KEY": scope_secret}
    )
    should_bind = case not in {"late", "uncommitted", "savepoint", "nested_discovery"}
    try:
        async with factory.begin() as session:
            plan = await session.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await enable_rule(session, account_id=pointer.account_id, plan_id=plan.id)
            hold_id = await _append_hold(session, pointer.account_id)
            accepted_early = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
            calendar_id = await _install_open_session(session, accepted_early)
        permit_id = uuid4()
        permit_request = dict(
            operation_id=permit_id,
            account_id=pointer.account_id,
            rule_id=rule.id,
            recipient_digest=worker.identity().recipient_digest,
            consumer_digest=worker.identity().consumer_digest,
            covered_hold_ids=(hold_id,),
            expires_at=accepted_early + timedelta(hours=1),
        )
        permit = None
        if case not in {"uncommitted", "savepoint"}:
            async with factory.begin() as session:
                permit = await issue_permit(session, **permit_request)
        async with factory() as session:
            received = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
        accepted = accepted_early if case == "late" else received
        if permit is not None:
            assert rule.effective_at < accepted_early < permit.effective_at < received

        archive = tmp_path / "bark-prospective-filings"
        shutil.copytree(tmp_path / "baseline", archive)
        path = archive / "AAPL-submissions.json"
        document = json.loads(path.read_bytes())
        recent = document["filings"]["recent"]
        for name, value in {
            "accessionNumber": "0000123456-26-000099",
            "form": "8-K",
            "acceptanceDateTime": accepted.isoformat(),
            "filingDate": accepted.date().isoformat(),
            "primaryDocument": "new.htm",
        }.items():
            recent[name].append(value)
        path.write_text(json.dumps(document))
        for name in ("directory", "AAPL-submissions"):
            raw = (archive / f"{name}.json").read_bytes()
            receipt_path = archive / f"{name}-receipt.json"
            receipt = json.loads(receipt_path.read_bytes())
            receipt.update(
                received_at=received.isoformat(),
                sha256=sha256(raw).hexdigest(),
                byte_length=len(raw),
            )
            receipt_path.write_text(json.dumps(receipt))
        await import_durable_index(
            settings_for_import(factory),
            identity_snapshot_id=captured["identity"].snapshot_id,
            archive_dir=archive,
            store=store,
        )

        async def scan():
            async with factory.begin() as session:
                now = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
                return await durable_sec_host.scan_registered(session, rule, now)

        if case == "uncommitted":
            entered = asyncio.Event()
            continue_scan = asyncio.Event()
            original_record = durable_sec_storage._record_discovery_facts

            async def hold_discovery(session, **kwargs):
                entered.set()
                await continue_scan.wait()
                return await original_record(session, **kwargs)

            # Model a permit timestamp set before the filing was accepted. The
            # real permit transaction stays open until the scan has started.
            async def early_permit_clock(_session):
                return accepted - timedelta(microseconds=1)

            monkeypatch.setattr(durable_sec_storage, "_record_discovery_facts", hold_discovery)
            async with asyncio.timeout(10), asyncio.TaskGroup() as group:
                async with factory.begin() as session:
                    with monkeypatch.context() as clock_patch:
                        clock_patch.setattr(bark_sec_permits, "_clock", early_permit_clock)
                        permit = await issue_permit(session, **permit_request)
                    scan_task = group.create_task(scan())
                    await entered.wait()
                continue_scan.set()
            assert permit.effective_at < accepted
            scanned = scan_task.result()
        elif case == "savepoint":

            async def early_permit_clock(_session):
                return accepted - timedelta(microseconds=1)

            async with factory.begin() as session:
                async with session.begin_nested():
                    with monkeypatch.context() as clock_patch:
                        clock_patch.setattr(bark_sec_permits, "_clock", early_permit_clock)
                        permit = await issue_permit(session, **permit_request)
                assert permit.effective_at < accepted
                now = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
                scanned = await durable_sec_host.scan_registered(session, rule, now)
        elif case == "nested_discovery":
            async with factory.begin() as session, session.begin_nested():
                now = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
                scanned = await durable_sec_host.scan_registered(session, rule, now)
        else:
            scanned = await scan()
        check, discoveries, notices = scanned
        assert check.result == "true" and discoveries == notices == 1
        async with factory() as session:
            event = await session.scalar(select(SecDiscoveryEvent))
            claim = await session.scalar(select(SecNotificationClaim))
            binding = await session.get(BarkSecNoticeBinding, claim.outbox_id)
            if not should_bind:
                assert binding is None
            else:
                assert (binding.permit_id, binding.discovery_id) == (permit_id, event.id)
                assert binding.calendar_authority_id == calendar_id
                assert binding.delivery_expires_at == permit.expires_at

        # The account stays eligible for research. A genuine current heartbeat
        # must let only the scoped notification sender pass the old Bark hold.
        host_attempt = uuid4()
        version = f"nexus-manual-paper-v1+{'a' * 40}"
        host_id = f"agent-paper-loop-{host_attempt}:manual:{'b' * 64}"
        async with factory.begin() as session:
            beat = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
            started = beat - timedelta(seconds=1)
            session.add(
                WorkerHeartbeat(
                    queue="agent_paper",
                    worker_id=host_id,
                    started_at=started,
                    seen_at=beat - timedelta(milliseconds=5),
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                )
            )
            await _store_state(
                session,
                pointer.account_id,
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
                    recorded_at=beat.isoformat(),
                    clean_stop="b" * 64,
                    source_hold="c" * 64,
                    sealed_history="a" * 64,
                    notifications_allowed=False,
                ),
                RESEARCH_SCHEMA,
                same=False,
            )
        legacy = load_bark_worker_settings(
            shared_config
            | {
                "NEXUS_BARK_ENABLED": "true",
                "NEXUS_BARK_ACTIVATED_AT": rule.effective_at.isoformat(),
            }
        )
        if should_bind:
            async with factory.begin() as session:
                outbox = await session.get(OutboxEvent, claim.outbox_id)
                assert (
                    await session.scalar(
                        select(notice_claim_condition(consumer=worker.identity()))
                        .select_from(OutboxEvent)
                        .where(OutboxEvent.id == outbox.id)
                    )
                    is True
                )
                await require_bark_sec_send_fence(session)
                await require_prospective_sec_notice(session, outbox, worker.identity())
        posts = []
        claimed = []
        original_final = DurableSecPublisher.__call__

        if case == "revoke_after_claim":

            async def revoke_then_publish(publisher, message):
                async with factory.begin() as session:
                    row = await session.get(OutboxEvent, message.event_id)
                    assert message.delivery is not None and row.status == "delivering"
                    claimed.append(message.event_id)
                    await revoke_permit(session, permit_id=permit_id, operation_id=uuid4())
                await original_final(publisher, message)

            monkeypatch.setattr(DurableSecPublisher, "__call__", revoke_then_publish)

        config_reads = []

        def config_guard():
            config_reads.append(True)
            if case == "config_drift" and len(config_reads) > 1:
                raise ValueError("fixture config changed after claim")

        async def respond(request):
            posts.append(request.url.path)
            async with asyncio.timeout(10), factory.begin() as session:
                await require_host_admitting(session, pointer.account_id)
                row = await upsert_worker_heartbeat(
                    session,
                    queue=QueueName.AGENT_PAPER,
                    worker_id=host_id,
                    started_at=started,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    seen_at=beat,
                )
                assert row.started_at == started and row.seen_at == beat
            return httpx.Response(200, json={"code": 200})

        if case == "revoked_before_claim":
            assert permit_clock is not None
            async with factory.begin() as session:
                before_revocation = (
                    await session.execute(text("SELECT pg_catalog.clock_timestamp()"))
                ).scalar_one()
                after_revocation = await permit_clock.set(
                    session, before_revocation + timedelta(seconds=1), running=False
                )
                await revoke_permit(session, permit_id=permit_id, operation_id=uuid4())
            async with factory() as session:
                historical = await _read_notice(session, event, before_revocation)
                assert historical is not None and historical.closeout_reason is None
                assert permit is not None and after_revocation < permit.expires_at
                notice = await _read_notice(session, event, after_revocation)
                assert notice is not None and notice.status == "queued"
                assert notice.attempt_count == 0 and notice.closeout_reason == "permit_revoked"

        if case == "expired_before_claim":
            assert permit_clock is not None
            async with factory.begin() as session:
                before_expiry = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
                before = await _read_notice(session, event, before_expiry)
                assert before is not None
                assert before.status == "queued" and before.closeout_reason is None
                assert permit is not None
                at_expiry = await permit_clock.set(session, permit.expires_at, running=False)
                captured["clock"][0] = at_expiry
                await upsert_worker_heartbeat(
                    session,
                    queue=QueueName.AGENT_PAPER,
                    worker_id=host_id,
                    started_at=started,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    seen_at=at_expiry,
                )
                await require_host_admitting(session, pointer.account_id)

        worker_clock = {"clock": permit_clock.now} if permit_clock is not None else {}
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as transport:
            assert await run_bark_worker(legacy, run_forever=False, client=transport) == 0
            wrong = BarkSecWorkerSettings.model_validate(
                shared_config | {"NEXUS_BARK_SEC_CONSUMER_KEY": "3" * 64}
            )
            assert await run_bark_sec_worker(wrong, run_forever=False, client=transport) == 0
            total = await run_bark_sec_worker(
                worker,
                run_forever=False,
                client=transport,
                verify_config=config_guard,
                **worker_clock,
            )
            assert total == int(should_bind and permit_clock is None)
            assert await run_bark_sec_worker(worker, run_forever=False, client=transport) == 0
        assert posts == (["/push"] if case == "current" else [])
        if permit_clock is not None:
            async with factory() as session:
                final = await session.get(OutboxEvent, claim.outbox_id)
                attempt = await session.scalar(select(OutboxDeliveryAttempt))
                assert final.status == "queued" and final.attempt_count == 0 and attempt is None
                notice = await _read_notice(session, event, permit_clock.now())
                assert notice is not None
                expected = "permit_expired" if case == "expired_before_claim" else "permit_revoked"
                assert notice.closeout_reason == expected
        if case in {"revoke_after_claim", "config_drift"}:
            assert claimed == ([claim.outbox_id] if case == "revoke_after_claim" else [])
            async with factory() as session:
                final = await session.get(OutboxEvent, claim.outbox_id)
                attempt = await session.scalar(select(OutboxDeliveryAttempt))
                assert final.attempt_count == 1 and final.status == "dead_letter"
                assert attempt is not None and attempt.outcome == "failed"
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()
