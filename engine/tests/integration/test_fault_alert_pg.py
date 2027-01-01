"""Operational alerts with persisted host evidence and a local-only publisher."""

import asyncio
import json
from dataclasses import replace
from datetime import datetime, timedelta
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
import pytest_asyncio
from helpers.paper_batch import CALENDAR_ID, INSTRUMENTS, UNIVERSE_ID, seed_paper_batch
from integration.test_bark_diagnostic_pg import _append_hold
from nexus.notifications import fault_alert, fault_grant, fault_probe, schwab_alert, schwab_grant
from nexus.notifications.worker import BarkSecWorkerSettings
from nexus.ops import fault_alerts
from nexus.outbox.failure import FailureReason, PublisherFailure
from nexus.paper.host_probe_state import (
    MONITOR_SCHEMA,
    RESEARCH_SCHEMA,
    MonitorOnlyState,
    ResearchOnlyState,
    _store_state,
    latest_probe_state,
)
from nexus.paper.manual_host_exit import record_host_exit
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.paper import AgentPaperCandidateBatchRecord as Batch
from nexus.persistence.models.runtime import (
    AuditEvent,
    OutboxDeliveryAttempt,
    OutboxEvent,
    WorkerHeartbeat,
)
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import DBAPIError

pytestmark = pytest.mark.asyncio


@pytest.fixture
def worker(migrated_database_url):
    return BarkSecWorkerSettings.model_validate(
        {
            "DATABASE_URL": migrated_database_url,
            "NEXUS_BARK_DEVICE_KEY": "fixture-device",
            "NEXUS_BARK_ENCRYPTION_KEY": "0123456789abcdef",
            "NEXUS_BARK_SEC_CONSUMER_KEY": "2" * 64,
        }
    )


@pytest_asyncio.fixture
async def scope(migrated_database_url, worker):
    target = await seed_paper_batch(migrated_database_url)
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        batch_id = uuid4()
        async with factory.begin() as db:
            hold = await _append_hold(db, target.account_id)
            db.add(
                Batch(
                    id=batch_id,
                    account_id=target.account_id,
                    universe_snapshot_id=UNIVERSE_ID,
                    candidate_instrument_ids=[row[0] for row in INSTRUMENTS],
                    source="explicit_research_scope",
                    batch_hash="a" * 64,
                )
            )
        grant = dict(
            account_id=target.account_id,
            consumer=worker.identity(),
            hold_ids=(hold,),
        )
        await _activate(factory, grant, heartbeat=0)
        schwab_id = uuid4()
        async with factory.begin() as db:
            await schwab_grant.issue(db, grant_id=schwab_id, **grant)
        grant.update(
            grant_id=uuid4(), schwab_id=schwab_id, batch_id=batch_id, calendar_id=CALENDAR_ID
        )
        yield factory, grant
    finally:
        await factory.kw["bind"].dispose()


@pytest_asyncio.fixture
async def granted(scope):
    factory, grant = scope
    async with factory.begin() as db:
        await fault_grant.issue(db, **grant)
    return scope


async def _activate(factory, grant, *, heartbeat=None, mode="ready", retire=True):
    # A deliberately overlapping owner is used only to test ambiguous recovery.
    account = grant["account_id"]
    operation = uuid4()
    async with factory.begin() as db:
        now = await db.scalar(select(func.clock_timestamp()))
        previous = await latest_probe_state(db, account)
        if retire and previous:
            existing = await db.scalar(
                select(WorkerHeartbeat.id).where(WorkerHeartbeat.worker_id == previous.worker)
            )
            if existing:
                await record_host_exit(
                    db,
                    worker_id=previous.worker,
                    started_at=datetime.fromisoformat(previous.started),
                    process_version=previous.version,
                )
        started = now - timedelta(minutes=5)
        fields = dict(
            worker=f"agent-paper-loop-{operation}:manual:{'b' * 64}",
            started=started.isoformat(),
            recorded_at=now.isoformat(),
            operation_id=str(operation),
            version=f"nexus-manual-paper-v1+{'a' * 40}",
            stage_ms=0,
            elapsed_ms=0,
        )
        schema = RESEARCH_SCHEMA
        if mode == "monitor":
            schema = MONITOR_SCHEMA
            state = MonitorOnlyState(
                **fields,
                admitting=False,
                stage="monitor_only_startup",
                reason="RESEARCH_SETTLEMENT_HOLD",
                consecutive=1,
                total=1,
            )
        else:
            fields.update(
                stage="research_only_startup", total=0, consecutive=0, reason="RESEARCH_ONLY_ACTIVE"
            )
            if mode == "paused":
                fields.update(
                    stage="manual_requests", total=1, consecutive=1, reason="READ_PROBE_DEADLINE"
                )
            state = ResearchOnlyState(
                **fields,
                clean_stop="b" * 64,
                source_hold="c" * 64,
                sealed_history="a" * 64,
                notifications_allowed=False,
            )
        await _store_state(db, account, state, schema, same=False, expected=previous)
        if heartbeat is not None:
            db.add(
                WorkerHeartbeat(
                    queue="agent_paper",
                    worker_id=state.worker,
                    started_at=started,
                    seen_at=now - timedelta(seconds=heartbeat),
                    process_version=state.version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                )
            )
    return state


async def test_permission_is_bound_to_original_scope_and_requires_its_own_commit(scope):
    factory, grant = scope
    consumer = grant["consumer"]
    target = {"grant_id": grant["grant_id"], "consumer": consumer}
    for change in (
        {"consumer": replace(consumer, recipient_digest="f" * 64)},
        {"batch_id": uuid4()},
        {"calendar_id": uuid4()},
        {"hold_ids": ()},
        {"schwab_id": uuid4()},
        {"account_id": uuid4()},
    ):
        with pytest.raises(ValueError):
            async with factory.begin() as db:
                await fault_grant.issue(db, **(grant | change))
    async with factory.begin() as db:
        await fault_grant.issue(db, **grant)
        with pytest.raises(ValueError):
            await fault_grant.require_live(db, **target)
    async with factory.begin() as db:
        await fault_grant.issue(db, **grant)
        assert (await fault_grant.require_live(db, **target)).schwab_id == grant["schwab_id"]
    with pytest.raises(ValueError):
        async with factory.begin() as db:
            await fault_grant.issue(db, **(grant | {"grant_id": uuid4()}))
    async with factory.begin() as db:
        await fault_grant.revoke(db, grant_id=grant["grant_id"], account_id=grant["account_id"])
    with pytest.raises(ValueError):
        async with factory.begin() as db:
            await fault_grant.issue(db, **grant)


async def _observe(factory, grant):
    return await fault_alert.observe(
        factory, grant_id=grant["grant_id"], consumer=grant["consumer"]
    )


async def _send(factory, grant, event, publish, *, verify=lambda: None):
    return await fault_alert.dispatch(
        factory,
        grant_id=grant["grant_id"],
        event_id=event,
        consumer=grant["consumer"],
        publisher=publish,
        verify_config=verify,
    )


async def _events(factory):
    async with factory() as db:
        return set(
            await db.scalars(
                select(OutboxEvent.id).where(OutboxEvent.event_type == fault_alert.EVENT[0])
            )
        )


async def _exit(factory, state):
    async with factory.begin() as db:
        await record_host_exit(
            db,
            worker_id=state.worker,
            started_at=datetime.fromisoformat(state.started),
            process_version=state.version,
        )


async def test_planned_stop_only_suppresses_one_exact_heartbeat_for_ten_minutes(granted):
    factory, grant = granted
    state = await _activate(factory, grant, heartbeat=0)
    async with factory.begin() as db:
        permit = await fault_grant.require_live(db, grant["grant_id"], grant["consumer"])
        await fault_probe.mark_maintenance(db, permit)
        marked = await db.scalar(select(func.clock_timestamp()))
    await _exit(factory, state)
    async with factory.begin() as db:
        assert await fault_probe.read(db, permit, marked + timedelta(minutes=2), "host") is None
        expired = marked + timedelta(minutes=10, seconds=1)
        assert await fault_probe.read(db, permit, expired, "host") == ("offline", None)
        with pytest.raises(ValueError):
            await fault_probe.mark_maintenance(db, permit)
    # A different heartbeat with an exit receipt and no plan still expires after 90 s.
    replacement = await _activate(factory, grant, heartbeat=120)
    await _exit(factory, replacement)
    (event,) = await _observe(factory, grant)
    publish = AsyncMock()
    assert await _send(factory, grant, event, publish)
    publish.assert_awaited_once()
    assert publish.await_args.args[0].payload["kind"] == "offline"


async def test_lost_heartbeat_one_notification_until_exact_recovery_then_new_incident(granted):
    factory, grant = granted
    publish = AsyncMock()
    assert await _observe(factory, grant) == []
    await _activate(factory, grant)
    left, right = await asyncio.gather(_observe(factory, grant), _observe(factory, grant))
    (first,) = left + right
    assert isinstance(first, UUID)
    assert await _observe(factory, grant) == []
    async with factory() as db:
        assert await fault_alert.pending(db, grant["grant_id"]) == [first]
    for field in ("recipient_digest", "consumer_digest"):
        changed = replace(grant["consumer"], **{field: "f" * 64})
        with pytest.raises(ValueError):
            await _observe(factory, grant | {"consumer": changed})
        assert not await _send(factory, grant | {"consumer": changed}, first, publish)
    assert not await _send(factory, grant | {"grant_id": uuid4()}, first, publish)
    publish.assert_not_awaited()
    results = await asyncio.gather(*(_send(factory, grant, first, publish) for _ in range(2)))
    assert sorted(results) == [False, True]
    publish.assert_awaited_once()
    first_message = publish.await_args.args[0]
    assert first_message.event_id == first
    assert (first_message.payload["family"], first_message.payload["kind"]) == ("host", "offline")

    # A fresh exit marker is unknown. It cannot close an existing outage.
    await _exit(factory, await _activate(factory, grant, heartbeat=0))
    assert await _observe(factory, grant) == []
    await _activate(factory, grant, heartbeat=65)
    assert await _observe(factory, grant) == []
    async with factory() as db:
        assert (await fault_alert.latest(db, grant["grant_id"], "host")).kind == "offline"
    stale = await _activate(factory, grant, heartbeat=120)
    assert await _observe(factory, grant) == []
    async with factory.begin() as db:
        await db.execute(
            update(WorkerHeartbeat)
            .where(WorkerHeartbeat.worker_id == stale.worker)
            .values(seen_at=func.clock_timestamp())
        )
    assert await _observe(factory, grant) == []
    async with factory() as db:
        closed = await fault_alert.latest(db, grant["grant_id"], "host")
        assert (closed.kind, closed.incident_id) == ("closed", first)
    assert await _events(factory) == {first}
    await _activate(factory, grant, heartbeat=120)
    (second,) = await _observe(factory, grant)
    assert second != first
    assert await _send(factory, grant, second, publish)
    assert [call.args[0].event_id for call in publish.await_args_list] == [first, second]
    assert await _events(factory) == {first, second}


async def test_fresh_heartbeat_does_not_hide_intake_stop_or_deliver_after_recovery(granted):
    factory, grant = granted
    publish = AsyncMock()
    await _activate(factory, grant, mode="monitor", heartbeat=0)
    (first,) = await _observe(factory, grant)
    # Intake stays closed even if the cause changes between observation and delivery.
    await _activate(factory, grant, mode="paused", heartbeat=0)
    assert await _observe(factory, grant) == []
    assert await _send(factory, grant, first, publish)
    message = publish.await_args.args[0]
    assert (message.payload["family"], message.payload["kind"]) == ("intake", "monitor")
    await _activate(factory, grant, mode="monitor", heartbeat=0)
    assert await _observe(factory, grant) == []
    await _activate(factory, grant, heartbeat=0)
    assert await _observe(factory, grant) == []
    await _activate(factory, grant, mode="paused", heartbeat=0)
    (second,) = await _observe(factory, grant)
    assert second != first
    async with factory() as db:
        assert (await db.get(OutboxEvent, second)).payload["kind"] == "paused"
    await _activate(factory, grant, heartbeat=0)
    assert not await _send(factory, grant, second, publish)
    assert await _observe(factory, grant) == []
    async with factory() as db:
        assert await fault_alert.pending(db, grant["grant_id"]) == []
    assert await _events(factory) == {first, second}
    publish.assert_awaited_once()


@pytest.mark.parametrize("revocation", ["operational", "schwab", "new_hold"])
async def test_queued_notice_loses_permission_while_host_is_down(granted, revocation):
    factory, grant = granted
    publish = AsyncMock()
    await _activate(factory, grant)
    (event,) = await _observe(factory, grant)
    async with factory.begin() as db:
        if revocation == "operational":
            await fault_grant.revoke(db, grant_id=grant["grant_id"], account_id=grant["account_id"])
        elif revocation == "schwab":
            await schwab_grant.revoke(
                db, grant_id=grant["schwab_id"], account_id=grant["account_id"]
            )
        else:
            await _append_hold(db, grant["account_id"])
    with pytest.raises(ValueError):
        await _observe(factory, grant)
    assert not await _send(factory, grant, event, publish)
    publish.assert_not_awaited()
    async with factory() as db:
        assert (await db.get(OutboxEvent, event)).attempt_count == 0


@pytest.mark.parametrize("persistent", [False, True])
async def test_confirmed_alert_retries_only_local_audit_after_lock_timeout(
    granted, monkeypatch, persistent
):
    factory, grant = granted
    await _activate(factory, grant, heartbeat=120)
    (event,) = await _observe(factory, grant)
    original = schwab_alert.append_audit_event
    writes = []
    async with factory() as blocker:

        async def accept(message):
            # A different transaction can still take the chain lock during transport.
            assert message.event_id == event
            assert await blocker.scalar(
                text(
                    "SELECT pg_try_advisory_xact_lock(hashtextextended('nexus:audit-chain', 2020))"
                )
            )

        async def write_receipt(db, **kwargs):
            writes.append(kwargs["occurred_at"])
            try:
                return await original(db, **kwargs)
            except DBAPIError as error:
                assert error.orig.sqlstate == "55P03"
                if not persistent:
                    await blocker.rollback()
                raise

        monkeypatch.setattr(schwab_alert, "append_audit_event", write_receipt)
        publish = AsyncMock(side_effect=accept)
        async with asyncio.timeout(15):
            assert await _send(factory, grant, event, publish)
    assert not await _send(factory, grant, event, publish)
    assert await _observe(factory, grant) == []
    publish.assert_awaited_once()
    assert len(writes) == (3 if persistent else 2)
    assert len(set(writes)) == 1
    async with factory() as db:
        row = await db.get(OutboxEvent, event)
        attempt = (
            await db.scalars(
                select(OutboxDeliveryAttempt).where(OutboxDeliveryAttempt.outbox_event_id == event)
            )
        ).one()
        assert row.attempt_count == row.max_attempts == attempt.attempt_no == 1
        receipts = list(
            await db.scalars(
                select(AuditEvent).where(
                    AuditEvent.action == fault_alert.ACCEPTED,
                    AuditEvent.payload["event_id"].astext == str(event),
                )
            )
        )
        if persistent:
            assert (row.status, attempt.outcome) == ("dead_letter", "failed")
            assert row.last_error_code == attempt.error_code == "PROVIDER_ACCEPTED_AUDIT_BUSY"
            assert row.published_at is None and not receipts
        else:
            assert row.status == attempt.outcome == "published"
            assert row.last_error_code is attempt.error_code is None
            (receipt,) = receipts
            assert receipt.occurred_at == writes[0] < row.published_at


@pytest.mark.parametrize("failure", ["transport_timeout", "config_changed_after_claim"])
async def test_failed_attempt_is_never_replayed_or_replaced_during_same_outage(granted, failure):
    factory, grant = granted
    publish = AsyncMock()
    await _activate(factory, grant, heartbeat=120)
    (event,) = await _observe(factory, grant)
    reads = 0

    def verify():
        nonlocal reads
        reads += 1
        if reads > 1 and failure == "config_changed_after_claim":
            raise ValueError("controlled configuration change")

    if failure == "transport_timeout":
        publish.side_effect = PublisherFailure("no response", reason=FailureReason.READ_TIMEOUT)
    assert await _send(factory, grant, event, publish, verify=verify)
    assert reads >= 2
    assert not await _send(factory, grant, event, publish)
    assert await _observe(factory, grant) == []
    assert await _events(factory) == {event}
    assert publish.await_count == (1 if failure == "transport_timeout" else 0)
    async with factory() as db:
        assert await fault_alert.pending(db, grant["grant_id"]) == []
        row = await db.get(OutboxEvent, event)
        assert (row.status, row.attempt_count, row.max_attempts) == ("dead_letter", 1, 1)
        attempts = await db.scalars(
            select(OutboxDeliveryAttempt.outcome).where(
                OutboxDeliveryAttempt.outbox_event_id == event
            )
        )
        assert list(attempts) == ["failed"]


async def test_two_schwab_observers_share_one_credential_incident_while_host_is_offline(granted):
    factory, grant = granted
    await _activate(factory, grant)
    publish = AsyncMock()
    schwab_id = grant["schwab_id"]

    async def observed():
        async with factory.begin() as db:
            return await schwab_alert.record(
                db, grant_id=schwab_id, kind="invalid", evidence_at=None
            )

    async def send(event):
        return await schwab_alert.dispatch(
            factory,
            grant_id=schwab_id,
            event_id=event,
            consumer=grant["consumer"],
            publisher=publish,
            verify_config=lambda: None,
        )

    left, right = await asyncio.gather(observed(), observed())
    assert left == right and isinstance(left, UUID)
    (outage,) = await _observe(factory, grant)
    assert not await _send(factory, grant, left, publish)
    assert not await send(outage)
    assert sorted(await asyncio.gather(send(left), send(right))) == [False, True]
    assert await observed() is None
    assert await _observe(factory, grant) == []
    publish.assert_awaited_once()
    assert publish.await_args.args[0].event_id == left
    assert await _events(factory) == {outage}
    async with factory.begin() as db:
        await fault_grant.revoke(db, grant_id=grant["grant_id"], account_id=grant["account_id"])
    with pytest.raises(ValueError):
        async with factory.begin() as db:
            await schwab_grant.require_live(db, grant_id=schwab_id, consumer=grant["consumer"])


async def test_expired_unclaimed_event_replaced_once_only_while_fault_persists(
    granted, monkeypatch
):
    factory, grant = granted
    publish = AsyncMock()
    await _activate(factory, grant)
    (first,) = await _observe(factory, grant)
    async with factory() as db:
        old = await db.get(OutboxEvent, first)
        assert (old.status, old.attempt_count) == ("queued", 0)
        later = old.created_at + timedelta(minutes=6)
    monkeypatch.setattr(fault_alert, "_clock", AsyncMock(return_value=later))
    (second,) = await _observe(factory, grant)
    assert second != first
    assert not await _send(factory, grant, first, publish)
    assert await _observe(factory, grant) == []
    assert await _events(factory) == {first, second}
    async with factory() as db:
        assert await fault_alert.pending(db, grant["grant_id"]) == [second]
        assert (await db.get(OutboxEvent, first)).attempt_count == 0
        fresh = await db.get(OutboxEvent, second)
        assert (fresh.status, fresh.attempt_count, fresh.max_attempts) == ("queued", 0, 1)
    publish.assert_not_awaited()


async def test_expired_lost_delivery_becomes_dead_letter_without_replay(granted, monkeypatch):
    factory, grant = granted
    await _activate(factory, grant)
    (event,) = await _observe(factory, grant)
    # Simulate sender loss after claim commit. The external result is unknown.
    publish = AsyncMock(side_effect=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await _send(factory, grant, event, publish)
    async with factory() as db:
        row = await db.get(OutboxEvent, event)
        assert (row.status, row.attempt_count) == ("delivering", 1)
        later = row.available_at + timedelta(minutes=6)
    monkeypatch.setattr(fault_alert, "_clock", AsyncMock(return_value=later))
    assert await _observe(factory, grant) == []
    assert not await _send(factory, grant, event, publish)
    assert await _observe(factory, grant) == []
    assert await _events(factory) == {event}
    async with factory() as db:
        row = await db.get(OutboxEvent, event)
        assert (row.status, row.attempt_count, row.last_error_code) == (
            "dead_letter",
            1,
            "LEASE_EXPIRED",
        )
        attempts = await db.scalars(
            select(OutboxDeliveryAttempt.outcome).where(
                OutboxDeliveryAttempt.outbox_event_id == event
            )
        )
        assert list(attempts) == ["lost"]
    publish.assert_awaited_once()


async def test_two_live_owners_cannot_close_the_original_outage(granted):
    factory, grant = granted
    await _activate(factory, grant)
    (event,) = await _observe(factory, grant)
    older = await _activate(factory, grant, heartbeat=0)
    await _activate(factory, grant, heartbeat=0, retire=False)
    assert await _observe(factory, grant) == []
    async with factory() as db:
        notice = await fault_alert.latest(db, grant["grant_id"], "host")
        assert (notice.event_id, notice.kind) == (event, "offline")
    await _exit(factory, older)
    assert await _observe(factory, grant) == []
    async with factory() as db:
        assert (await fault_alert.latest(db, grant["grant_id"], "host")).kind == "closed"


async def test_independent_worker_delivers_encrypted_host_alert_when_another_check_fails(
    granted, worker, tmp_path, monkeypatch
):
    factory, grant = granted
    assert await _observe(factory, grant) == []
    await _activate(factory, grant)
    monkeypatch.setattr(fault_alerts, "load_config", lambda *_: worker)
    received = []
    checked = []
    original = fault_probe.read

    async def failing_check(db, permit, now, family):
        checked.append(family)
        if family == "longbridge":
            raise ValueError("synthetic query unavailable")
        return await original(db, permit, now, family)

    def accept(request):
        received.append(request)
        return httpx.Response(200, json={"code": 200, "message": "success"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(accept)) as client:

        async def run():
            return await fault_alerts.run_once(
                factory,
                grant_id=grant["grant_id"],
                config=tmp_path / "fixture.json",
                worker=worker,
                client=client,
            )

        with monkeypatch.context() as broken:
            ordered = sorted(fault_probe.FAMILIES, key=lambda family: family != "longbridge")
            broken.setattr(fault_probe, "FAMILIES", tuple(ordered))
            broken.setattr(fault_probe, "read", failing_check)
            assert await run() == "unconfirmed"
        assert checked[0] == "longbridge" and set(checked) == set(fault_probe.FAMILIES)
        assert await run() == "idle"
    (request,) = received
    (event,) = await _events(factory)
    assert request.method == "POST" and request.url.path == "/push"
    assert request.headers["X-Nexus-Bark-Event-ID"] == str(event)
    body = json.loads(request.content)
    assert set(body) == {"device_key", "ciphertext", "iv"} and body["ciphertext"]
    async with factory() as db:
        row = await db.get(OutboxEvent, event)
        assert (row.payload["kind"], row.status, row.attempt_count) == ("offline", "published", 1)


@pytest_asyncio.fixture
async def discovery_gap(granted, monkeypatch):
    # Isolate SEC window and rule evidence. Leave host selection, authorization,
    # database serialization, audit transitions and dispatch on their real paths.
    factory, grant = granted
    slot = AsyncMock()
    check = AsyncMock(return_value="gap")
    monkeypatch.setattr(fault_probe, "discovery_slot", slot)
    monkeypatch.setattr(fault_probe, "discovery", check)
    # The first observation only persists the prospective start marker.
    assert await _observe(factory, grant) == []
    slot.assert_not_awaited()
    check.assert_not_awaited()
    async with factory() as db:
        slot.return_value = await db.scalar(select(func.clock_timestamp()))
    return factory, grant, check


@pytest.mark.parametrize("mode", ["ready", "monitor"])
async def test_sec_discovery_gap_notifies_once_until_a_confirmed_complete_round(
    discovery_gap, mode
):
    factory, grant, check = discovery_gap
    publish = AsyncMock()
    await _activate(factory, grant, heartbeat=0, mode=mode)
    left, right = await asyncio.gather(_observe(factory, grant), _observe(factory, grant))
    async with factory() as db:
        (first,) = await fault_alert.pending(db, grant["grant_id"], ("discovery",))
        record = await fault_alert.latest(db, grant["grant_id"], "discovery")
        assert (record.event_id, record.kind) == (first, "gap")
    # Monitor-only intake has its own incident, separate from SEC discovery.
    assert (left + right).count(first) == 1
    assert len(left + right) == (2 if mode == "monitor" else 1)
    original = await _events(factory)
    assert sorted(
        await asyncio.gather(*(_send(factory, grant, first, publish) for _ in range(2)))
    ) == [False, True]
    publish.assert_awaited_once()
    message = publish.await_args.args[0]
    assert (message.payload["family"], message.payload["kind"]) == ("discovery", "gap")
    for result in ("gap", None, "gap"):
        check.return_value = result
        assert await _observe(factory, grant) == []
    check.return_value = "closed"
    assert await _observe(factory, grant) == []
    assert await _events(factory) == original
    async with factory() as db:
        closed = await fault_alert.latest(db, grant["grant_id"], "discovery")
        assert (closed.kind, closed.incident_id) == ("closed", first)
    check.return_value = "gap"
    (new,) = await _observe(factory, grant)
    assert new not in original
    assert await _send(factory, grant, new, publish)
    assert [call.args[0].event_id for call in publish.await_args_list] == [first, new]


@pytest.mark.parametrize("after_claim", [False, True])
async def test_late_sec_check_blocks_stale_discovery_notification(discovery_gap, after_claim):
    factory, grant, check = discovery_gap
    publish = AsyncMock()
    (event,) = await _observe(factory, grant)

    def commit_late_result():
        # The initial claim check has already read a gap. The publishing
        # transaction must query again even without an intervening observer.
        check.return_value = "closed"

    if not after_claim:
        commit_late_result()
    claimed = await _send(factory, grant, event, publish, verify=commit_late_result)
    assert claimed is after_claim
    publish.assert_not_awaited()
    assert await _observe(factory, grant) == []
    assert await _events(factory) == {event}
    async with factory() as db:
        row = await db.get(OutboxEvent, event)
        assert row.attempt_count == int(after_claim)
        assert await fault_alert.pending(db, grant["grant_id"], ("discovery",)) == []
        closed = await fault_alert.latest(db, grant["grant_id"], "discovery")
        assert (closed.kind, closed.incident_id) == ("closed", event)


async def test_offline_host_skips_discovery_and_cannot_confirm_pending_gap(discovery_gap):
    factory, grant, check = discovery_gap
    publish = AsyncMock()
    await _activate(factory, grant, heartbeat=120)
    (offline,) = await _observe(factory, grant)
    check.assert_not_awaited()
    async with factory() as db:
        assert (await db.get(OutboxEvent, offline)).payload["family"] == "host"
        assert await fault_alert.latest(db, grant["grant_id"], "discovery") is None
    await _activate(factory, grant, heartbeat=0)
    (gap,) = await _observe(factory, grant)
    check.assert_awaited()
    check.reset_mock()
    await _activate(factory, grant)
    assert not await _send(factory, grant, gap, publish)
    check.assert_not_awaited()
    publish.assert_not_awaited()
    async with factory() as db:
        assert (await db.get(OutboxEvent, gap)).attempt_count == 0


async def test_three_rules_read_only_discovery_projection(granted, monkeypatch):
    """Feed the real SQL projection synthetic rows without inserting unsigned SEC facts."""
    from nexus.notifications import fault_discovery
    from sqlalchemy import text

    factory, grant = granted
    # Only the three instruments from the actual isolated candidate batch are visible.
    seed = """
    WITH samples AS (
      SELECT account_id, unnest(candidate_instrument_ids) AS instrument_id,
             cast(:slot AS timestamptz) AS t FROM agent_paper_candidate_batches WHERE id=:batch
    ), issuers AS (
      SELECT samples.*, row_number() OVER(ORDER BY instrument_id) AS n FROM samples
    ), sec_monitor_rules AS (
      SELECT instrument_id AS id,instrument_id,account_id,n::text issuer_cik,
             'durable_sec_v1' policy_version, t effective_at,t created_at FROM issuers
    ), sec_monitor_rule_states AS (
      SELECT instrument_id id,instrument_id rule_id,0 sequence,
          CASE WHEN :scenario='paused' AND n=3 THEN 'paused' ELSE 'active' END state,
          t effective_at,t created_at FROM issuers
      UNION ALL SELECT instrument_id,instrument_id,1,'active',t+interval '1 minute',
            t+interval '1 minute' FROM issuers WHERE :scenario='mid_window' AND n=3
    ), sec_discovery_checks AS (
      SELECT instrument_id id,instrument_id rule_id,instrument_id capture_id,
        t scheduled_at,t+interval '15 seconds' checked_at,t+interval '15 seconds' created_at,
        CASE WHEN :scenario='stale' AND n=3 THEN 'unknown' ELSE 'partial' END coverage,
        CASE WHEN :scenario='stale' AND n=3 THEN 'DURABLE_SEC_SOURCE_STALE'
          ELSE 'DURABLE_SEC_ACCEPTED_CUTOFF_UNPROVEN' END reason
      FROM issuers WHERE :scenario<>'absent' AND (:scenario<>'two' OR n<>3)
    ), data_snapshots AS (
      SELECT instrument_id id,'sec_durable_disclosure_index' source,t available_at,
        jsonb_build_object('index',jsonb_build_object('issuer_cik',n::text,
          'instrument_id',instrument_id,'received_at',CASE WHEN :scenario='stale' AND n=3
          THEN t-interval '412 seconds' ELSE t END)) payload FROM issuers
    ), bindings(kind,id,at_time,binding) AS (
        SELECT 'sec_monitor_rules',id,created_at,to_jsonb(r)-'created_at' FROM sec_monitor_rules r
        UNION ALL SELECT 'sec_monitor_rule_states',id,created_at,to_jsonb(s)-'created_at'
          FROM sec_monitor_rule_states s
        UNION ALL SELECT 'sec_discovery_checks',id,created_at,to_jsonb(c)-'created_at'
          FROM sec_discovery_checks c WHERE :scenario<>'unverified'
    ), audit_events AS (
      SELECT 'research-monitor' actor_id,'research.monitor.durable_fact' action,
        'durable_sec_v1' schema_version,at_time occurred_at,at_time created_at,
        jsonb_build_object('table',kind,'row_id',id,'binding',binding) payload FROM bindings
    ),
    """
    sql = fault_discovery._ROWS.text.lstrip()
    assert sql.startswith("WITH rules")
    async with factory.begin() as db:
        permit = await fault_grant.require_live(db, grant["grant_id"], grant["consumer"])
        start = await db.scalar(select(func.clock_timestamp()))
        original = db.execute

        async def synthetic(statement, *args, **kwargs):
            if statement is fault_discovery._ROWS:
                return await original(
                    text(seed + sql.removeprefix("WITH ")), {**args[0], "scenario": scenario}
                )
            return await original(statement, *args, **kwargs)

        monkeypatch.setattr(db, "execute", synthetic)
        for scenario, expected in (
            ("absent", "gap"),
            ("two", "gap"),
            ("three", "closed"),
            ("stale", "gap"),
            ("paused", None),
            ("mid_window", None),
            ("unverified", None),
        ):
            assert (
                await fault_discovery.discovery(db, permit, start, start + timedelta(seconds=299))
                is None
            )
            value = await fault_discovery.discovery(db, permit, start, start + timedelta(minutes=6))
            assert value == expected, scenario
