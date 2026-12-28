"""An enabled monitor-only observation reaches exactly the permitted SEC consumer."""

from datetime import timedelta
from uuid import uuid4

import httpx
import pytest
from helpers.durable_test_clock import DisposableClock
from integration.test_astra_observation_pg import _sources
from integration.test_bark_diagnostic_pg import _append_hold
from integration.test_bark_outbox_pg import _decrypted_bark_notification
from integration.test_monitor_disclosure_refresh_pg import setup
from nexus.monitoring import durable_sec_storage
from nexus.notifications.bark_sec_permits import enable_observation_notices, issue_permit
from nexus.notifications.worker import BarkSecWorkerSettings, run_bark_sec_worker
from nexus.ops import monitor_disclosure_refresh
from nexus.paper import host_probe_state as probe
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.monitoring import MonitorPlan, MonitorTrigger
from nexus.persistence.models.runtime import (
    Job,
    OutboxDeliveryAttempt,
    OutboxEvent,
    WorkerHeartbeat,
)
from nexus.persistence.models.sec_monitor import (
    BarkSecNoticeBinding,
    BarkSecObservationNotice,
    SecDiscoveryCheck,
    SecDiscoveryEvent,
    SecNotificationClaim,
)
from nexus.persistence.models.sec_research import SecEventResearchBinding
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession


async def _monitor_only(db, account, now):
    """Seed only the host receipt and pulse. Leave send and capture gates intact."""
    operation = uuid4()
    worker = f"agent-paper-loop-{operation}:manual:{'b' * 64}"
    version = f"nexus-manual-paper-v1+{'a' * 40}"
    db.add(
        WorkerHeartbeat(
            queue="agent_paper",
            worker_id=worker,
            started_at=now,
            seen_at=now,
            process_version=version,
            migration_head=CURRENT_MIGRATION_HEAD,
        )
    )
    await db.flush()
    state = probe.MonitorOnlyState(
        worker=worker,
        started=now.isoformat(),
        version=version,
        consecutive=1,
        total=1,
        reason=probe.MONITOR_REASON,
        stage="monitor_only_startup",
        stage_ms=0,
        elapsed_ms=0,
        operation_id=str(operation),
        recorded_at=now.isoformat(),
        admitting=False,
    )
    await probe._store_state(db, account, state, probe.MONITOR_SCHEMA, same=False)
    return state


def _sender(url, consumer):
    return BarkSecWorkerSettings.model_validate(
        {
            "DATABASE_URL": url,
            "NEXUS_BARK_DEVICE_KEY": "test-device-key",
            "NEXUS_BARK_ENCRYPTION_KEY": "0123456789abcdef",
            "NEXUS_BARK_SEC_CONSUMER_KEY": consumer,
        }
    )


@pytest.mark.asyncio
async def test_new_observation_uses_dedicated_sender_once_without_research(
    migrated_database_url, monkeypatch, tmp_path
):
    url = DisposableClock.uncached_url(migrated_database_url)
    clock = DisposableClock(url)
    scalar = AsyncSession.scalar
    factory, store, captured, pointer, _, client, refresh = await setup(url, monkeypatch, tmp_path)
    monkeypatch.setattr(AsyncSession, "scalar", scalar)
    monkeypatch.setattr(durable_sec_storage, "configured_exhibit_store", lambda db: store)
    sender = _sender(url, "2" * 64)
    account = pointer.account_id
    try:
        async with factory.begin() as db:
            now = await clock.set(db, captured["clock"][0], running=False)
            plan = await db.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await durable_sec_storage.enable_rule(db, account_id=account, plan_id=plan.id)
            # A prior hold disables generic delivery. This activation has no new hold.
            hold = await _append_hold(db, account)
            jobs = set(await db.scalars(select(Job.id)))
            runs = set(await db.scalars(select(AgentResearchRunRecord.id)))

        # The grant, its forward-only extension and discovery must commit separately.
        async with factory.begin() as db:
            permit = await issue_permit(
                db,
                operation_id=uuid4(),
                account_id=account,
                rule_id=rule.id,
                recipient_digest=sender.identity().recipient_digest,
                consumer_digest=sender.identity().consumer_digest,
                covered_hold_ids=(hold,),
                expires_at=None,
            )
        async with factory.begin() as db:
            await enable_observation_notices(
                db, permit_id=permit.id, effective_at=now + timedelta(minutes=1)
            )
        async with factory.begin() as db:
            at = await clock.set(db, now + timedelta(minutes=5), running=False)
            state = await _monitor_only(db, account, at)
            with pytest.raises(probe.HostSendBlocked):
                await probe.require_bark_send(db)

        captured["clock"][0] = at
        _sources(monkeypatch, tmp_path, store, at, rule.issuer_cik)
        bucket = monitor_disclosure_refresh._bucket(at)
        result = await refresh(scheduled_at=bucket, restricted_worker=state.worker)
        assert result["status"] == "refreshed", result
        assert result["execution_locked"] and not result["job_created"]
        assert result["model_requests"] == 0
        async with factory.begin() as db:
            check = (await db.scalars(select(SecDiscoveryCheck))).one()
            assert check.result == "true" and str(check.id) == result["items"][0]["check_id"]
            event = (await db.scalars(select(SecDiscoveryEvent))).one()
            assert event.observation_receipt_id is not None
            assert check.observation["observation_receipt_id"] == str(event.observation_receipt_id)
            proof = (await db.scalars(select(BarkSecObservationNotice))).one()
            assert proof.discovery_id == event.id and proof.check_id == check.id
            assert str(proof.host_operation_id) == state.operation_id
            claim = (await db.scalars(select(SecNotificationClaim))).one()
            assert claim.outbox_id == proof.outbox_id and claim.event_key == event.event_key
            binding = await db.get(BarkSecNoticeBinding, proof.outbox_id)
            assert binding.permit_id == proof.permit_id == permit.id
            assert binding.delivery_expires_at > at
            queued = await db.get(OutboxEvent, proof.outbox_id)
            assert (queued.status, queued.attempt_count) == ("queued", 0)

        posts = []

        async def capture(request):
            posts.append(_decrypted_bark_notification(request))
            return httpx.Response(200, json={"code": 200})

        async with httpx.AsyncClient(transport=httpx.MockTransport(capture)) as transport:
            options = dict(client=transport, clock=clock.now, run_forever=False)
            assert await run_bark_sec_worker(_sender(url, "3" * 64), **options) == 0
            assert not posts
            assert await run_bark_sec_worker(sender, **options) == 1
            repeat = await refresh(scheduled_at=bucket, restricted_worker=state.worker)
            assert repeat["items"] == [{"status": "already_claimed"}]
            assert await run_bark_sec_worker(sender, **options) == 0
        (notification,) = posts
        assert notification["id"] == f"sec-discovery:{event.id}"
        assert notification["message_id"] == str(proof.outbox_id)
        assert "8-K" in notification["body"]
        async with factory.begin() as db:
            outbox = (await db.scalars(select(OutboxEvent))).one()
            assert outbox.id == proof.outbox_id
            assert (outbox.status, outbox.attempt_count) == ("published", 1)
            attempt = (await db.scalars(select(OutboxDeliveryAttempt))).one()
            assert attempt.outbox_event_id == outbox.id and attempt.outcome == "published"
            assert (await db.scalars(select(SecDiscoveryEvent.id))).one() == event.id
            assert await db.scalar(select(MonitorTrigger.id)) is None
            assert await db.scalar(select(SecEventResearchBinding.id)) is None
            assert set(await db.scalars(select(Job.id))) == jobs
            assert set(await db.scalars(select(AgentResearchRunRecord.id))) == runs
            assert await probe.latest_probe_state(db, account) == state
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()
