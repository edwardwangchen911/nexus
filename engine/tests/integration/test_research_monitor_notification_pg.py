"""Persisted monitor triggers use the normal Bark worker, without research admission."""

import asyncio
from datetime import timedelta

import httpx
import pytest
from integration.test_bark_outbox_pg import _bark_delivery_at, _decrypted_bark_notification
from integration.test_research_monitoring_pg import _NOW, quote, seed
from nexus.monitoring.storage import record_check
from nexus.notifications.bark import BarkPublisher
from nexus.notifications.worker import (
    build_bark_registry,
    load_bark_worker_settings,
    run_bark_worker,
)
from nexus.outbox.dispatcher import dispatch_outbox_once
from nexus.outbox.failure import read_delivery_failure
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.monitoring import MonitorTrigger
from nexus.persistence.models.runtime import Job, OutboxDeliveryAttempt, OutboxEvent
from sqlalchemy import event as sa_event
from sqlalchemy import func, select


def settings(database_url):
    return load_bark_worker_settings(
        {
            "NEXUS_BARK_ENABLED": "true",
            "DATABASE_URL": database_url,
            "NEXUS_BARK_SERVER_URL": "http://localhost:8080",
            "NEXUS_BARK_DEVICE_KEY": "test-device-key",
            "NEXUS_BARK_ENCRYPTION_KEY": "0123456789abcdef",
            "NEXUS_BARK_ACTIVATED_AT": "2025-12-31T23:59:59Z",
            "NEXUS_BARK_READ_ONLY_URL": "https://nexus.local/paper",
        }
    )


async def captured_trigger(database_url, *, legacy=False, malformed=False):
    factory, plan = await seed(database_url)
    async with factory() as session, session.begin():
        if legacy:
            # Recreate the pre-single-attempt contract only on the synthetic
            # INSERT. Both payload and policy become immutable at that point.
            # record_check supplies the actual trigger and its outbox identity.
            def archive(sync_session, *_):
                for row in sync_session.new:
                    if isinstance(row, OutboxEvent):
                        assert row.event_type == "research.monitor.triggered"
                        assert row.max_attempts == 1
                        row.max_attempts = 3
                        if malformed:
                            row.payload = {}

            sa_event.listen(session.sync_session, "before_flush", archive)
        await record_check(
            session,
            plan_id=plan.id,
            scheduled_at=_NOW,
            checked_at=_NOW,
            observation=quote(plan, _NOW),
        )
        trigger = await session.scalar(select(MonitorTrigger))
        baseline = await research_counts(session)
    return factory, trigger, baseline


async def research_counts(session):
    return tuple(
        [
            await session.scalar(select(func.count()).select_from(model))
            for model in (AgentResearchRunRecord, Job)
        ]
    )


async def assert_capture_unchanged(factory, trigger, baseline):
    async with factory() as session:
        saved = await session.get(MonitorTrigger, trigger.id)
        assert (saved.status, saved.reason, saved.research_run_id) == ("pending", None, None)
        assert await research_counts(session) == baseline
        assert await session.scalar(select(func.count()).select_from(MonitorTrigger)) == 1


@pytest.mark.asyncio
async def test_concurrent_worker_claims_and_repeat_delivery_do_not_start_research(
    migrated_database_url,
):
    factory, trigger, baseline = await captured_trigger(migrated_database_url)
    entered, release = asyncio.Event(), asyncio.Event()
    seen = []

    async def transport(request):
        seen.append(_decrypted_bark_notification(request))
        entered.set()
        await release.wait()
        return httpx.Response(200, json={"code": 200})

    delivery_at = await _bark_delivery_at(factory, _NOW)
    options = dict(
        settings=settings(migrated_database_url),
        run_forever=False,
        clock=lambda: delivery_at + timedelta(seconds=1),
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        first = asyncio.create_task(run_bark_worker(client=client, **options))
        try:
            await asyncio.wait_for(entered.wait(), timeout=10)
            assert await run_bark_worker(client=client, **options) == 0
        finally:
            release.set()
        assert await first == 1
        assert await run_bark_worker(client=client, **options) == 0
    assert len(seen) == 1 and seen[0]["id"] == f"research-monitor:{trigger.id}"
    assert "待准入" in seen[0]["body"]
    await assert_capture_unchanged(factory, trigger, baseline)
    async with factory() as session:
        event = await session.get(OutboxEvent, trigger.outbox_id)
        assert (event.status, event.attempt_count) == ("published", 1)


@pytest.mark.asyncio
async def test_bark_failure_preserves_unknown_without_second_delivery_or_research(
    migrated_database_url,
):
    factory, trigger, baseline = await captured_trigger(migrated_database_url)
    seen = []

    async def transport(request):
        seen.append(_decrypted_bark_notification(request))
        return (
            httpx.Response(503, text="private provider detail")
            if len(seen) == 1
            else httpx.Response(200, json={"code": 200})
        )

    delivery_at = await _bark_delivery_at(factory, _NOW)
    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        for seconds, expected in ((1, 1), (4, 0)):
            assert (
                await run_bark_worker(
                    settings(migrated_database_url),
                    run_forever=False,
                    client=client,
                    clock=lambda: delivery_at + timedelta(seconds=seconds),
                )
                == expected
            )
    assert len(seen) == 1
    await assert_capture_unchanged(factory, trigger, baseline)
    async with factory() as session:
        event = await session.get(OutboxEvent, trigger.outbox_id)
        attempts = tuple(
            await session.scalars(
                select(OutboxDeliveryAttempt)
                .where(OutboxDeliveryAttempt.outbox_event_id == event.id)
                .order_by(OutboxDeliveryAttempt.attempt_no)
            )
        )
        assert (event.status, event.attempt_count, event.last_error_code) == (
            "dead_letter",
            1,
            "PUBLISHER_FAILED",
        )
        assert event.published_at is None and event.max_attempts == 1
        assert [(a.outcome, a.error_code) for a in attempts] == [
            ("failed", "PUBLISHER_FAILED"),
        ]


@pytest.mark.asyncio
async def test_lost_confirmation_closes_unknown_without_redelivery(migrated_database_url):
    factory, trigger, baseline = await captured_trigger(migrated_database_url)
    seen = []

    async def transport(request):
        seen.append(_decrypted_bark_notification(request))
        return httpx.Response(200, json={"code": 200})

    async def lost_confirmation(_message):
        raise RuntimeError("synthetic confirmation loss")

    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        publisher = BarkPublisher(
            client,
            "http://localhost:8080",
            "test-device-key",
            b"0123456789abcdef",
            read_only_url="https://nexus.local/paper",
        )
        with pytest.raises(RuntimeError, match="synthetic confirmation loss"):
            await dispatch_outbox_once(
                factory,
                registry=build_bark_registry(publisher),
                worker_id="monitor-notification-fixture",
                clock=lambda: _NOW + timedelta(seconds=1),
                claim_registered_only=True,
                after_publish=lost_confirmation,
            )
        assert (
            await run_bark_worker(
                settings(migrated_database_url),
                run_forever=False,
                client=client,
                clock=lambda: _NOW + timedelta(seconds=62),
            )
            == 0
        )
    assert len(seen) == 1
    async with factory() as session:
        event = await session.get(OutboxEvent, trigger.outbox_id)
        attempt = await session.scalar(select(OutboxDeliveryAttempt))
        assert (event.status, event.attempt_count, event.max_attempts) == ("dead_letter", 1, 1)
        assert event.published_at is None
        assert (attempt.outcome, attempt.error_code) == ("lost", "LEASE_EXPIRED")
    await assert_capture_unchanged(factory, trigger, baseline)


async def _assert_unclaimed(factory, config, event):
    async def forbidden(_request):
        pytest.fail("unbound notification reached transport")

    delivery_at = await _bark_delivery_at(factory, event.available_at)
    async with httpx.AsyncClient(transport=httpx.MockTransport(forbidden)) as client:
        for seconds in (1, 4):
            assert (
                await run_bark_worker(
                    config,
                    run_forever=False,
                    client=client,
                    clock=lambda: delivery_at + timedelta(seconds=seconds),
                )
                == 0
            )
    async with factory() as session:
        saved = await session.get(OutboxEvent, event.id)
        assert (saved.status, saved.attempt_count, saved.last_error_code) == ("queued", 0, None)
        assert saved.payload == event.payload and saved.available_at == event.available_at
        assert (
            await session.scalar(
                select(OutboxDeliveryAttempt.id).where(
                    OutboxDeliveryAttempt.outbox_event_id == event.id
                )
            )
            is None
        )


@pytest.mark.asyncio
async def test_ownerless_monitor_notification_is_not_acknowledged(migrated_database_url):
    from nexus.domain.ids import new_uuid7

    factory, _ = await seed(migrated_database_url)
    async with factory() as session, session.begin():
        baseline = await research_counts(session)
        event = OutboxEvent(
            aggregate_id=new_uuid7(),
            event_type="research.monitor.triggered",
            schema_version="research_price_trigger_v1",
            payload={},
            available_at=_NOW,
        )
        session.add(event)
        await session.flush()

    await _assert_unclaimed(factory, settings(migrated_database_url), event)
    async with factory() as session:
        assert await session.scalar(select(func.count()).select_from(OutboxDeliveryAttempt)) == 0
        assert await research_counts(session) == baseline
        assert await session.scalar(select(func.count()).select_from(MonitorTrigger)) == 0
    await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_cloned_notice_cannot_borrow_the_original_trigger(
    migrated_database_url,
):
    """An identical payload and aggregate do not transfer outbox ownership."""
    from nexus.domain.ids import new_uuid7

    factory, trigger, baseline = await captured_trigger(migrated_database_url)
    async with factory() as session, session.begin():
        original = await session.get(OutboxEvent, trigger.outbox_id)
        cutoff = original.created_at + timedelta(seconds=1)
        frozen = (original.status, original.max_attempts, original.attempt_count, original.payload)
        legacy = OutboxEvent(
            id=new_uuid7(),
            aggregate_id=original.aggregate_id,
            event_type=original.event_type,
            schema_version=original.schema_version,
            payload=original.payload,
            max_attempts=3,
            created_at=cutoff,
            available_at=cutoff,
        )
        session.add(legacy)
    await _assert_unclaimed(
        factory, settings(migrated_database_url).model_copy(update={"activated_at": cutoff}), legacy
    )
    async with factory() as session:
        original = await session.get(OutboxEvent, trigger.outbox_id)
        assert (
            original.status,
            original.max_attempts,
            original.attempt_count,
            original.payload,
        ) == frozen
    await assert_capture_unchanged(factory, trigger, baseline)
    await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_invalid_monitor_payload_is_not_silently_acknowledged(migrated_database_url):
    factory, trigger, baseline = await captured_trigger(
        migrated_database_url, legacy=True, malformed=True
    )

    async def forbidden(_request):
        pytest.fail("invalid notification reached transport")

    delivery_at = await _bark_delivery_at(factory, _NOW)
    async with httpx.AsyncClient(transport=httpx.MockTransport(forbidden)) as client:
        assert (
            await run_bark_worker(
                settings(migrated_database_url),
                run_forever=False,
                client=client,
                clock=lambda: delivery_at + timedelta(seconds=1),
            )
            == 1
        )
    async with factory() as session:
        saved = await session.get(OutboxEvent, trigger.outbox_id)
        assert saved.aggregate_id == trigger.id and saved.payload == {}
        assert (saved.status, saved.last_error_code) == ("queued", "PUBLISHER_FAILED")
        assert (saved.max_attempts, saved.attempt_count) == (3, 1)
        assert await read_delivery_failure(session, event_id=saved.id, attempt_no=1) == {
            "stage": "payload",
            "reason": "PAYLOAD_INVALID",
        }
    await assert_capture_unchanged(factory, trigger, baseline)
    await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_persisted_legacy_notification_keeps_its_original_attempt_policy(
    migrated_database_url,
):
    """Only the persisted, correctly bound legacy event retains three attempts."""
    factory, trigger, baseline = await captured_trigger(migrated_database_url, legacy=True)
    async with factory() as session:
        legacy = await session.get(OutboxEvent, trigger.outbox_id)
        assert legacy.aggregate_id == trigger.id and legacy.max_attempts == 3
        cutoff = legacy.created_at
    delivery_at = await _bark_delivery_at(factory, cutoff, legacy.available_at)
    sends = []

    async def transport(request):
        sends.append(_decrypted_bark_notification(request))
        return httpx.Response(503 if len(sends) == 1 else 200, json={"code": 200})

    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        for seconds in (1, 4):
            assert (
                await run_bark_worker(
                    settings(migrated_database_url).model_copy(update={"activated_at": cutoff}),
                    run_forever=False,
                    client=client,
                    clock=lambda: delivery_at + timedelta(seconds=seconds),
                )
                == 1
            )
    async with factory() as session:
        saved = await session.get(OutboxEvent, legacy.id)
        assert (saved.status, saved.max_attempts, saved.attempt_count) == ("published", 3, 2)
        assert await read_delivery_failure(session, event_id=saved.id, attempt_no=1) == {
            "stage": "response",
            "reason": "HTTP_REJECTED",
        }
        assert await read_delivery_failure(session, event_id=saved.id, attempt_no=2) is None
    assert len(sends) == 2 and sends[0] == sends[1]
    await assert_capture_unchanged(factory, trigger, baseline)
    await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_committed_claim_stops_before_transport_when_host_pauses(
    migrated_database_url,
    monkeypatch,
):
    from uuid import uuid4

    from nexus.notifications.durable_sec_gate import DurableSecPublisher
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.ops.pending_probe import ReadProbeDeadline
    from nexus.paper.host_probe_state import publish_probe_state
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
    from nexus.persistence.models.runtime import AuditEvent, WorkerHeartbeat
    from nexus.settings import EngineSettings

    factory, trigger, baseline = await captured_trigger(migrated_database_url)
    host_settings = EngineSettings(
        database_url=migrated_database_url,
        release_revision="a" * 40,
        agent_paper_account_id=trigger.account_id,
    )
    worker, version = agent_paper_host_identity(
        host_settings,
        worker_id=f"agent-paper-loop-{uuid4()}",
        account_id=trigger.account_id,
    )
    started = await _bark_delivery_at(factory, _NOW)
    binding = dict(account_id=trigger.account_id, worker=worker, started=started, version=version)
    published = DurableSecPublisher.__call__

    async def pause_after_claim(publisher, message):
        async with factory.begin() as session:
            attempt = await session.scalar(
                select(OutboxDeliveryAttempt).where(
                    OutboxDeliveryAttempt.outbox_event_id == message.event_id
                )
            )
            assert message.event_id == trigger.outbox_id
            assert attempt.outcome == "delivering"
            assert attempt.lease_token == message.delivery.lease_token
            await publish_probe_state(
                session,
                **binding,
                deadline=ReadProbeDeadline("independent_proof", 900, 1000),
            )
        await published(publisher, message)

    async def forbidden(_request):
        pytest.fail("paused notice reached external transport")

    try:
        async with factory.begin() as session:
            session.add(
                WorkerHeartbeat(
                    queue="agent_paper",
                    worker_id=worker,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    started_at=started,
                    seen_at=started,
                )
            )
        async with httpx.AsyncClient(transport=httpx.MockTransport(forbidden)) as client:
            options = dict(
                settings=settings(migrated_database_url), run_forever=False, client=client
            )
            with monkeypatch.context() as race:
                race.setattr(DurableSecPublisher, "__call__", pause_after_claim)
                assert await run_bark_worker(**options, clock=lambda: started) == 1
            async with factory.begin() as session:
                await publish_probe_state(session, **binding, deadline=None)
            assert (
                await run_bark_worker(**options, clock=lambda: started + timedelta(seconds=61)) == 0
            )

        async with factory() as session:
            event = await session.get(OutboxEvent, trigger.outbox_id)
            attempt = await session.scalar(
                select(OutboxDeliveryAttempt).where(
                    OutboxDeliveryAttempt.outbox_event_id == event.id
                )
            )
            audit = await session.scalar(
                select(AuditEvent).where(AuditEvent.action == "outbox.delivery.send_held")
            )
            assert (event.status, event.attempt_count, event.max_attempts) == ("dead_letter", 1, 1)
            assert event.published_at is None
            assert (attempt.outcome, attempt.error_code) == ("failed", "PUBLISHER_SEND_HELD")
            assert (audit.payload["stage"], audit.payload["transport_entered"]) == (
                "before_send",
                False,
            )
            assert audit.payload["event_id"] == str(event.id)
            assert audit.payload["lease_token"] == str(attempt.lease_token)
        await assert_capture_unchanged(factory, trigger, baseline)
    finally:
        await factory.kw["bind"].dispose()
