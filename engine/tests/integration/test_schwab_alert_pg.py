"""Schwab recovery alerts on isolated Postgres, with no external transport."""

import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from integration.test_bark_diagnostic_pg import _append_hold, diagnostic_context
from nexus.notifications import schwab_alert
from nexus.notifications.diagnostic import enqueue_diagnostic_notification
from nexus.notifications.schwab_alert import EVENT, dispatch, record
from nexus.notifications.schwab_grant import issue, require_live, revoke
from nexus.outbox.failure import FailureReason, ProviderAcceptedAuditBusy, PublisherFailure
from nexus.persistence.models.runtime import OutboxDeliveryAttempt, OutboxEvent, WorkerHeartbeat
from sqlalchemy import func, select, update

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def context(migrated_database_url, monkeypatch, tmp_path):
    factory, worker, _, scope, before = await diagnostic_context(
        migrated_database_url, monkeypatch, tmp_path
    )
    grant = dict(
        grant_id=uuid4(),
        account_id=scope.account_id,
        hold_ids=scope.hold_ids,
        consumer=worker.identity(),
    )
    try:
        yield factory, grant, before
    finally:
        await factory.kw["bind"].dispose()


@pytest_asyncio.fixture
async def granted(context):
    factory, grant, _ = context
    async with factory.begin() as db:
        await issue(db, **grant)
    return context


async def _now(factory):
    async with factory() as db:
        return await db.scalar(select(func.pg_catalog.clock_timestamp()))


async def _observe(factory, grant, kind, at=None):
    async with factory.begin() as db:
        return await record(db, grant_id=grant["grant_id"], kind=kind, evidence_at=at)


async def _send(factory, grant, event_id, publisher, *, verify_config=lambda: None):
    return await dispatch(
        factory,
        grant_id=grant["grant_id"],
        event_id=event_id,
        consumer=grant["consumer"],
        publisher=publisher,
        verify_config=verify_config,
    )


async def _events(factory):
    async with factory() as db:
        return list(
            await db.scalars(
                select(OutboxEvent.id).where(
                    OutboxEvent.event_type == EVENT[0], OutboxEvent.schema_version == EVENT[1]
                )
            )
        )


async def test_no_grant_or_wrong_account_and_holds_cannot_authorize(context):
    factory, grant, _ = context
    with pytest.raises(ValueError):
        await _observe(factory, grant, "invalid")
    for change in ({"account_id": uuid4()}, {"hold_ids": (uuid4(),)}):
        with pytest.raises(ValueError):
            async with factory.begin() as db:
                await issue(db, **(grant | change))
    assert await _events(factory) == []


async def test_grant_must_commit_and_cannot_be_rebound_or_revived(context):
    factory, grant, _ = context
    identity = grant["grant_id"]
    async with factory.begin() as db:
        await issue(db, **grant)
        with pytest.raises(ValueError):
            await require_live(db, grant_id=identity)
    async with factory.begin() as db:
        await issue(db, **grant)
    changed = replace(grant["consumer"], recipient_digest="f" * 64)
    for change in ({"consumer": changed}, {"grant_id": uuid4(), "consumer": changed}):
        with pytest.raises(ValueError):
            async with factory.begin() as db:
                await issue(db, **(grant | change))
    async with factory.begin() as db:
        await revoke(db, grant_id=identity, account_id=grant["account_id"])
    with pytest.raises(ValueError):
        async with factory.begin() as db:
            await issue(db, **grant)
    with pytest.raises(ValueError):
        await _observe(factory, grant, "invalid")
    assert await _events(factory) == []


async def test_only_a_new_rejection_and_a_later_confirmed_recovery_notify(granted):
    factory, grant, before = granted
    publish = AsyncMock()
    async with factory.begin() as db:
        await require_live(db, grant_id=grant["grant_id"], consumer=grant["consumer"])
    assert await _observe(factory, grant, "rejected", before) is None
    assert await _observe(factory, grant, "recovered", await _now(factory)) is None
    for kind in ("pending", "clear"):
        assert await _observe(factory, grant, kind) is None
    assert await _events(factory) == []

    failed_at = await _now(factory)
    failed, concurrent = await asyncio.gather(
        *(_observe(factory, grant, "rejected", failed_at) for _ in range(2))
    )
    assert isinstance(failed, UUID)
    assert concurrent == failed
    before_delivery = await _now(factory)
    assert await _send(factory, grant, failed, publish)
    assert await _observe(factory, grant, "rejected", failed_at) is None
    for kind in ("pending", "clear"):
        assert await _observe(factory, grant, kind) is None
    assert await _observe(factory, grant, "recovered", failed_at) is None
    assert await _observe(factory, grant, "recovered", before_delivery) is None
    assert await _events(factory) == [failed]

    recovered_at = await _now(factory)
    restored = await _observe(factory, grant, "recovered", recovered_at)
    assert isinstance(restored, UUID) and restored != failed
    assert await _send(factory, grant, restored, publish)
    assert await _observe(factory, grant, "recovered", recovered_at) is None
    assert await _observe(factory, grant, "rejected", failed_at) is None
    assert set(await _events(factory)) == {failed, restored}
    assert [call.args[0].event_id for call in publish.await_args_list] == [failed, restored]
    assert [call.args[0].aggregate_id for call in publish.await_args_list] == [failed, failed]
    later = await _observe(factory, grant, "rejected", await _now(factory))
    assert isinstance(later, UUID) and later not in {failed, restored}


async def test_recovery_before_delivery_silently_closes_only_the_current_fault(granted):
    factory, grant, _ = granted
    publish = AsyncMock()
    old = await _observe(factory, grant, "rejected", await _now(factory))
    assert isinstance(old, UUID)
    assert await _observe(factory, grant, "recovered", await _now(factory)) is None
    assert not await _send(factory, grant, old, publish)
    publish.assert_not_awaited()
    current = await _observe(factory, grant, "rejected", await _now(factory))
    assert isinstance(current, UUID) and current != old
    assert await _send(factory, grant, current, publish)
    publish.assert_awaited_once()
    assert publish.await_args.args[0].event_id == current


async def test_expired_recovery_proof_cannot_clear_fault_or_deliver(granted, monkeypatch):
    factory, grant, _ = granted
    publish = AsyncMock()
    fault = await _observe(factory, grant, "invalid")
    assert await _send(factory, grant, fault, publish)
    evidence = await _now(factory)

    async def expired(_):
        return evidence + timedelta(minutes=6)

    with monkeypatch.context() as clock:
        clock.setattr(schwab_alert, "_now", expired)
        assert await _observe(factory, grant, "recovered", evidence) is None
    assert await _events(factory) == [fault]
    restored = await _observe(factory, grant, "recovered", evidence)
    assert isinstance(restored, UUID)
    with monkeypatch.context() as clock:
        clock.setattr(schwab_alert, "_now", expired)
        assert not await _send(factory, grant, restored, publish)
    publish.assert_awaited_once()


async def test_same_fault_concurrent_claims_are_exact_and_single_use(granted):
    factory, grant, _ = granted
    publish = AsyncMock()
    unrelated = uuid4()
    async with factory.begin() as db:
        await enqueue_diagnostic_notification(
            db, test_id=unrelated, activated_at=await db.scalar(select(func.clock_timestamp()))
        )
    event = await _observe(factory, grant, "invalid")
    assert isinstance(event, UUID)
    assert not await _send(factory, grant, unrelated, publish)
    assert not await _send(factory, grant | {"grant_id": uuid4()}, event, publish)
    for field in ("recipient_digest", "consumer_digest"):
        changed = replace(grant["consumer"], **{field: "f" * 64})
        assert not await _send(factory, grant | {"consumer": changed}, event, publish)
    publish.assert_not_awaited()

    results = await asyncio.gather(*(_send(factory, grant, event, publish) for _ in range(2)))
    assert sorted(results) == [False, True]
    publish.assert_awaited_once()
    message = publish.await_args.args[0]
    assert (message.event_type, message.schema_version) == EVENT
    assert message.event_id == event
    assert await _observe(factory, grant, "invalid") is None
    assert not await _send(factory, grant, event, publish)
    async with factory() as db:
        row = await db.get(OutboxEvent, event)
        assert (row.status, row.attempt_count, row.max_attempts) == ("published", 1, 1)
        untouched = await db.get(OutboxEvent, unrelated)
        assert (untouched.status, untouched.attempt_count) == ("queued", 0)


@pytest.mark.parametrize("change", ["revoked", "hold", "heartbeat"])
async def test_queued_fault_loses_permission_before_claim(granted, change):
    factory, grant, _ = granted
    publish = AsyncMock()
    event = await _observe(factory, grant, "uncertain")
    assert isinstance(event, UUID)
    async with factory.begin() as db:
        if change == "revoked":
            await revoke(db, grant_id=grant["grant_id"], account_id=grant["account_id"])
        elif change == "hold":
            await _append_hold(db, grant["account_id"])
        else:
            await db.execute(update(WorkerHeartbeat).values(migration_head="older-schema"))
    with pytest.raises(ValueError):
        async with factory.begin() as db:
            await require_live(db, grant_id=grant["grant_id"])
    assert not await _send(factory, grant, event, publish)
    publish.assert_not_awaited()


async def test_recheck_config_after_claim_cannot_retry_on_change(granted):
    factory, grant, _ = granted
    publish = AsyncMock()
    event = await _observe(factory, grant, "invalid")
    reads = 0

    def verify_config():
        nonlocal reads
        reads += 1
        if reads > 1:
            raise ValueError("controlled configuration change")

    assert await _send(factory, grant, event, publish, verify_config=verify_config)
    assert reads >= 2
    assert not await _send(factory, grant, event, publish)
    publish.assert_not_awaited()


async def test_unrecorded_acceptance_cannot_authorize_recovery(granted, monkeypatch):
    factory, grant, _ = granted
    event = await _observe(factory, grant, "invalid")
    publish = AsyncMock()
    receipt = AsyncMock(side_effect=ProviderAcceptedAuditBusy("do not persist exception text"))
    monkeypatch.setattr(schwab_alert, "_record_acceptance", receipt)
    assert await _send(factory, grant, event, publish)
    assert not await _send(factory, grant, event, publish)
    assert await _observe(factory, grant, "recovered", await _now(factory)) is None
    assert await _events(factory) == [event]
    receipt.assert_awaited_once()
    publish.assert_awaited_once()
    async with factory() as db:
        row = await db.get(OutboxEvent, event)
        assert row.status == "dead_letter" and row.attempt_count == 1
        assert row.last_error_code == "PROVIDER_ACCEPTED_AUDIT_BUSY"
        assert (await schwab_alert.latest(db, grant["grant_id"])).kind == "closed"


@pytest.mark.parametrize("lost_completion", [False, True])
async def test_unknown_delivery_cannot_replay_or_report_recovery(
    granted, monkeypatch, lost_completion
):
    factory, grant, _ = granted
    publish = AsyncMock()
    event = await _observe(factory, grant, "uncertain")
    assert isinstance(event, UUID)
    if lost_completion:
        original = schwab_alert.dispatch_outbox_once

        async def interrupt(_):
            raise RuntimeError("completion lost")

        async def dispatch_and_interrupt(*args, **kwargs):
            return await original(*args, after_publish=interrupt, **kwargs)

        with monkeypatch.context() as interrupted:
            interrupted.setattr(schwab_alert, "dispatch_outbox_once", dispatch_and_interrupt)
            with pytest.raises(RuntimeError, match="completion lost"):
                await _send(factory, grant, event, publish)
    else:
        publish.side_effect = PublisherFailure("no response", reason=FailureReason.READ_TIMEOUT)
        assert await _send(factory, grant, event, publish)
    assert not await _send(factory, grant, event, publish)
    assert await _observe(factory, grant, "uncertain") is None
    assert await _events(factory) == [event]
    assert await _observe(factory, grant, "recovered", await _now(factory)) is None
    publish.assert_awaited_once()
    async with factory() as db:
        row = await db.get(OutboxEvent, event)
        assert row.status == ("delivering" if lost_completion else "dead_letter")
        assert row.attempt_count == 1
        attempts = await db.scalars(
            select(OutboxDeliveryAttempt.outcome).where(
                OutboxDeliveryAttempt.outbox_event_id == event
            )
        )
        assert list(attempts) == ["delivering" if lost_completion else "failed"]


@pytest.mark.parametrize("new_authorization", [False, True])
async def test_only_dated_pending_authorization_retires_queued_rejection(
    granted, new_authorization
):
    factory, grant, _ = granted
    publish = AsyncMock()
    rejected_at = await _now(factory)
    old = await _observe(factory, grant, "rejected", rejected_at)
    assert isinstance(old, UUID)
    evidence = await _now(factory) if new_authorization else None
    assert await _observe(factory, grant, "pending", evidence) is None
    assert await _events(factory) == [old]
    if new_authorization:
        assert not await _send(factory, grant, old, publish)
        assert await _observe(factory, grant, "rejected", rejected_at) is None
        publish.assert_not_awaited()
    else:
        assert await _send(factory, grant, old, publish)
        publish.assert_awaited_once()
        assert publish.await_args.args[0].event_id == old


async def test_dated_pending_after_published_rejection_still_needs_quote_proof(granted):
    factory, grant, _ = granted
    publish = AsyncMock()
    fault = await _observe(factory, grant, "rejected", await _now(factory))
    assert await _send(factory, grant, fault, publish)
    assert await _observe(factory, grant, "pending", await _now(factory)) is None
    assert await _events(factory) == [fault]
    recovery = await _observe(factory, grant, "recovered", await _now(factory))
    assert isinstance(recovery, UUID) and recovery != fault
    assert await _send(factory, grant, recovery, publish)
    assert [call.args[0].payload["kind"] for call in publish.await_args_list] == [
        "rejected",
        "recovered",
    ]
    assert publish.await_args.args[0].aggregate_id == fault


@pytest.mark.parametrize("first_kind", ["invalid", "uncertain"])
async def test_new_rejection_supersedes_unsent_ambiguous_notice(granted, first_kind):
    factory, grant, _ = granted
    publish = AsyncMock()
    old = await _observe(factory, grant, first_kind)
    assert isinstance(old, UUID)
    rejected_at = await _now(factory)
    new = await _observe(factory, grant, "rejected", rejected_at)
    assert isinstance(new, UUID) and new != old
    assert not await _send(factory, grant, old, publish)
    assert await _send(factory, grant, new, publish)
    assert not await _send(factory, grant, old, publish)
    assert await _observe(factory, grant, "rejected", rejected_at) is None
    publish.assert_awaited_once()
    message = publish.await_args.args[0]
    assert (message.event_id, message.payload["kind"]) == (new, "rejected")


async def test_recovery_seen_before_delivery_commit_waits_for_confirmation(granted, monkeypatch):
    factory, grant, _ = granted
    publish = AsyncMock()
    fault = await _observe(factory, grant, "rejected", await _now(factory))
    original = schwab_alert.dispatch_outbox_once
    observed_at = None

    async def between_send_and_commit(message):
        nonlocal observed_at
        assert message.event_id == fault
        async with factory() as db:
            row = await db.get(OutboxEvent, fault)
            assert row.status == "delivering" and row.published_at is None
        observed_at = await _now(factory)
        assert await _observe(factory, grant, "recovered", observed_at) is None
        assert await _events(factory) == [fault]
        async with factory() as db:
            current = await schwab_alert.latest(db, grant["grant_id"])
            assert current.event_id == fault and current.kind == "rejected"

    async def interleave(*args, **kwargs):
        return await original(*args, after_publish=between_send_and_commit, **kwargs)

    with monkeypatch.context() as hook:
        hook.setattr(schwab_alert, "dispatch_outbox_once", interleave)
        assert await _send(factory, grant, fault, publish)
    assert observed_at is not None
    async with factory() as db:
        row = await db.get(OutboxEvent, fault)
        assert row.status == "published" and row.published_at is not None
        published_at = row.published_at
    if observed_at <= published_at:
        assert await _observe(factory, grant, "recovered", observed_at) is None
        observed_at = await _now(factory)
    recovery = await _observe(factory, grant, "recovered", observed_at)
    assert isinstance(recovery, UUID) and recovery != fault
    assert await _send(factory, grant, recovery, publish)
    assert not await _send(factory, grant, recovery, publish)
    assert await _observe(factory, grant, "recovered", observed_at) is None
    assert set(await _events(factory)) == {fault, recovery}
    assert [call.args[0].event_id for call in publish.await_args_list] == [fault, recovery]


async def test_standalone_observer_to_encrypted_transport(
    migrated_database_url, monkeypatch, tmp_path
):
    import httpx
    from nexus.notifications.schwab_grant import read_status
    from nexus.ops import schwab_alerts as cli
    from nexus.ops.schwab_alert_probe import Observation
    from pydantic import SecretStr

    factory, worker, _, scope, _ = await diagnostic_context(
        migrated_database_url, monkeypatch, tmp_path
    )
    grant_id = uuid4()
    config = tmp_path / "mock.json"
    requests = []
    observer = AsyncMock()
    monkeypatch.setattr(cli, "observe", observer)
    monkeypatch.setattr(cli, "load_config", lambda *_: worker)

    def accept(request):
        requests.append(request)
        return httpx.Response(200, json={"code": 200, "message": "success"})

    async def inspect(kind, at=None):
        observer.return_value = Observation(kind, at)
        return await cli.inspect_once(
            factory,
            grant_id=grant_id,
            root=tmp_path,
            environment={"NEXUS_AGENT_PAPER_ACCOUNT_ID": str(scope.account_id)},
        )

    try:
        with pytest.raises(ValueError):
            await inspect("invalid")
        observer.assert_not_awaited()
        async with factory.begin() as db:
            await issue(
                db,
                grant_id=grant_id,
                account_id=scope.account_id,
                consumer=worker.identity(),
                hold_ids=scope.hold_ids,
            )
        async with factory.begin() as db:
            assert await read_status(db, grant_id=grant_id, account_id=uuid4()) == "not_found"
            with pytest.raises(ValueError):
                await revoke(db, grant_id=grant_id, account_id=uuid4())
        async with httpx.AsyncClient(transport=httpx.MockTransport(accept)) as client:

            async def send():
                return await cli.send_once(
                    factory, grant_id=grant_id, config=config, worker=worker, client=client
                )

            assert await inspect("clear") == "clear"
            assert await send() == "idle"
            assert await inspect("rejected", await _now(factory)) == "queued"
            with monkeypatch.context() as drift:
                drift.setattr(
                    cli,
                    "load_config",
                    lambda *_: worker.model_copy(update={"database_url": SecretStr("changed")}),
                )
                with pytest.raises(ValueError):
                    await send()
            assert not requests
            assert await send() == "provider_accepted"
            assert await send() == "idle"
            assert await inspect("pending", await _now(factory)) == "no_new_notice"
            assert await send() == "idle"
            assert await inspect("recovered", await _now(factory)) == "queued"
            assert await send() == "provider_accepted"
            assert await send() == "idle"
            assert len(requests) == 2
            assert all(b"ciphertext" in request.content for request in requests)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.parametrize("new_state", ["pending", "recovered"])
async def test_reauthorization_after_claim_blocks_stale_send(granted, monkeypatch, new_state):
    factory, grant, _ = granted
    publish = AsyncMock()
    event = await _observe(factory, grant, "rejected", await _now(factory))
    original = schwab_alert._serialize

    async def interleave(session, grant_id):
        monkeypatch.setattr(schwab_alert, "_serialize", original)
        async with factory() as db:
            assert (await db.get(OutboxEvent, event)).status == "delivering"
        await _observe(factory, grant, new_state, await _now(factory))
        await original(session, grant_id)

    monkeypatch.setattr(schwab_alert, "_serialize", interleave)
    assert await _send(factory, grant, event, publish)
    publish.assert_not_awaited()
    async with factory() as db:
        assert (await schwab_alert.latest(db, grant["grant_id"])).kind == "closed"


async def test_another_rejection_before_full_quotes_opens_one_new_incident(granted):
    factory, grant, _ = granted
    publish = AsyncMock()
    first_at = await _now(factory)
    first = await _observe(factory, grant, "rejected", first_at)
    assert await _send(factory, grant, first, publish)
    obtained = await _now(factory)
    assert await _observe(factory, grant, "pending", obtained) is None
    assert await _observe(factory, grant, "rejected", first_at) is None
    assert await _events(factory) == [first]

    # A separate credential has its own immutable refusal, even if no quote arrived yet.
    second_at = await _now(factory)
    second = await _observe(factory, grant, "rejected", second_at)
    assert isinstance(second, UUID) and second != first
    assert await _observe(factory, grant, "rejected", second_at) == second
    assert await _observe(factory, grant, "recovered", obtained) is None
    assert await _send(factory, grant, second, publish)
    assert not await _send(factory, grant, second, publish)
    for at in (first_at, second_at):
        assert await _observe(factory, grant, "rejected", at) is None
    assert set(await _events(factory)) == {first, second}
    assert [
        (call.args[0].aggregate_id, call.args[0].payload["kind"])
        for call in publish.await_args_list
    ] == [(first, "rejected"), (second, "rejected")]
