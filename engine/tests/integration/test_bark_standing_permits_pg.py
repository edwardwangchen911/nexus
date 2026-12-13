"""Standing subscriptions use normal management and isolated database time only."""

import json
from datetime import timedelta
from uuid import uuid4

import pytest
from helpers.durable_test_clock import DisposableClock
from integration.test_monitor_batches_pg import installed
from nexus.monitoring.durable_sec_storage import enable_rule
from nexus.notifications.bark_sec_permits import notice_deadline, read_active_permit
from nexus.ops.bark_sec import _manage, _parser, load_config
from nexus.paper.host_probe_state import BARK_HOLD_ROUTE, _append_bark_hold
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
from nexus.persistence.models.monitoring import MonitorPlan
from nexus.persistence.models.runtime import IdempotencyRecord
from sqlalchemy import select


def test_empty_sec_hold_and_standing_permit_round_trip(migrated_database_url):
    from pathlib import Path

    from alembic import command
    from alembic.config import Config

    config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
    command.downgrade(config, "0154_sec_daily_filing_transport")
    command.upgrade(config, "head")


async def extend_fixture_calendar(factory):
    """The existing research fixture ends on its execution day; add future sessions."""
    async with factory() as db, db.begin():
        last = await db.scalar(
            select(ExchangeCalendarSessionRecord)
            .order_by(ExchangeCalendarSessionRecord.session.desc())
            .limit(1)
        )
        for _ in range(2):
            day = last.session + timedelta(days=1)
            while day.weekday() >= 5:
                day += timedelta(days=1)
            shift = day - last.session
            row = ExchangeCalendarSessionRecord(
                calendar_authority_id=last.calendar_authority_id,
                session=day,
                market_open_at=last.market_open_at + shift,
                market_close_at=last.market_close_at + shift,
                decision_at=last.decision_at + shift,
            )
            db.add(row)
            last = row


@pytest.mark.asyncio
async def test_normal_management_standing_cross_day_revoke_and_new_hold(
    migrated_database_url, monkeypatch, tmp_path
):
    url = DisposableClock.uncached_url(migrated_database_url)
    factory, settings, store, captured, pointer = await installed(
        url, monkeypatch, tmp_path, kinds=("disclosure",)
    )
    monkeypatch.setattr(
        "nexus.monitoring.durable_sec_storage.configured_exhibit_store", lambda db: store
    )
    await extend_fixture_calendar(factory)
    clock = DisposableClock(url)
    try:
        async with factory() as db, db.begin():
            now = await clock.set(db, captured["clock"][0], running=False)
            plan = await db.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await enable_rule(db, account_id=pointer.account_id, plan_id=plan.id)
            _append_bark_hold(db, pointer.account_id, uuid4(), "a" * 64)
            await db.flush()
            holds = list(
                await db.scalars(
                    select(IdempotencyRecord.id).where(IdempotencyRecord.route == BARK_HOLD_ROUTE)
                )
            )
            rule_id = rule.id
        from nexus.persistence.models.sec_monitor import BarkSecNoticePermit
        from sqlalchemy.exc import IntegrityError

        with pytest.raises(IntegrityError, match="validity_mode"):
            async with factory() as db, db.begin():
                db.add(
                    BarkSecNoticePermit(
                        id=uuid4(),
                        rule_id=rule_id,
                        recipient_digest="b" * 64,
                        consumer_digest="c" * 64,
                        hold_digest="d" * 64,
                        expires_at=None,
                    )
                )  # Missing explicit until_revoked must never silently grant forever.
                await db.flush()
        config = tmp_path / "operator.json"
        config.write_text(
            json.dumps(
                dict(
                    role="operator",
                    DATABASE_URL=url,
                    account_id=str(pointer.account_id),
                    rule_ids=[str(rule_id)],
                    recipient_digest="b" * 64,
                    consumer_digest="c" * 64,
                )
            )
        )
        config.chmod(0o600)
        operator = load_config(config, "operator")
        op = uuid4()
        args = _parser().parse_args(
            [
                "--config",
                str(config),
                "issue",
                "--operation-id",
                str(op),
                "--rule-id",
                str(rule_id),
                "--until-revoked",
                *[part for hold in holds for part in ("--cover-hold", str(hold))],
            ]
        )
        first = await _manage(operator, args)
        assert first["active"] is True and first["until_revoked"] is True
        assert first["expires_at"] is None
        assert await _manage(operator, args) == first  # Same operation, not a new grant.

        import asyncio
        from pathlib import Path

        from alembic import command
        from alembic.config import Config
        from sqlalchemy.exc import SQLAlchemyError

        monkeypatch.setenv("DATABASE_URL", url)
        with pytest.raises(SQLAlchemyError, match="BARK_STANDING_COMPATIBLE_READER_REQUIRED"):
            await asyncio.to_thread(
                command.downgrade,
                Config(str(Path(__file__).parents[2] / "alembic.ini")),
                "0155_sec_manual_unknown_hold",
            )
        async with factory() as db, db.begin():
            await clock.set(db, now + timedelta(days=3), running=False)
        async with factory() as db:
            permit = await read_active_permit(db, rule_id=rule_id)
            assert permit is not None and permit.id == op
        from nexus.monitoring.durable_sec_storage import change_state

        async with factory() as db, db.begin():
            await change_state(db, account_id=pointer.account_id, rule_id=rule_id, state="paused")
        async with factory() as db:
            assert await read_active_permit(db, rule_id=rule_id) is None
        async with factory() as db, db.begin():
            await clock.set(db, now + timedelta(days=3, seconds=1), running=False)
            await change_state(db, account_id=pointer.account_id, rule_id=rule_id, state="active")
        async with factory() as db:
            assert await read_active_permit(db, rule_id=rule_id) is None
        revoke = _parser().parse_args(
            [
                "--config",
                str(config),
                "revoke",
                "--permit-id",
                str(op),
                "--operation-id",
                str(uuid4()),
            ]
        )
        stopped = await _manage(operator, revoke)
        assert stopped["active"] is False
        assert await _manage(operator, revoke) == stopped
        args.operation_id = uuid4()
        args.until_revoked = False
        args.expires_at = now + timedelta(days=3, hours=1)
        finite = await _manage(operator, args)
        assert finite["active"] is True and finite["until_revoked"] is False
        assert finite["expires_at"] == args.expires_at.isoformat()
        async with factory() as db, db.begin():
            _append_bark_hold(db, pointer.account_id, uuid4(), "d" * 64)
        async with factory() as db:
            assert await read_active_permit(db, rule_id=rule_id) is None
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_deadlines_use_original_calendar_and_never_roll_to_next_session(
    migrated_database_url, monkeypatch, tmp_path
):
    from nexus.persistence.models.sec_monitor import BarkSecNoticePermit

    factory, settings, store, captured, pointer = await installed(
        migrated_database_url, monkeypatch, tmp_path, kinds=("disclosure",)
    )
    await extend_fixture_calendar(factory)
    try:
        async with factory() as db:
            sessions = list(
                await db.scalars(
                    select(ExchangeCalendarSessionRecord).order_by(
                        ExchangeCalendarSessionRecord.session
                    )
                )
            )
            current = next(
                row
                for row in sessions
                if row.market_open_at <= captured["clock"][0] < row.market_close_at
            )
            seen = captured["clock"][0]
            standing = BarkSecNoticePermit(expires_at=None)
            frozen = await notice_deadline(db, seen, standing)
            assert frozen == (current.calendar_authority_id, current.market_close_at)
            finite = BarkSecNoticePermit(expires_at=seen + timedelta(minutes=20))
            assert (await notice_deadline(db, seen, finite))[1] == finite.expires_at
            finite.expires_at = current.market_close_at + timedelta(days=3)
            assert await notice_deadline(db, seen, finite) == frozen
            assert await notice_deadline(db, current.market_close_at, standing) is None
            assert (
                await notice_deadline(db, current.market_open_at - timedelta(seconds=1), standing)
                is None
            )
            assert await notice_deadline(db, seen - timedelta(days=100), standing) is None
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["delivery", "published", "no_calendar", "late_bind"])
async def test_original_import_to_bound_notice_dedup_and_close_boundary(
    migrated_database_url, monkeypatch, tmp_path, scenario
):
    import shutil
    from hashlib import sha256
    from uuid import UUID

    from nexus.monitoring import durable_sec_storage as durable
    from nexus.notifications.bark_sec_permits import (
        BarkSecConsumer,
        issue_permit,
        prospective_notice_condition,
        require_prospective_sec_notice,
    )
    from nexus.ops.durable_sec_index_local import import_durable_index
    from nexus.paper.host_probe_state import HostSendBlocked
    from nexus.persistence.models.agents import AgentResearchRunRecord
    from nexus.persistence.models.paper import AgentPaperCycleRecord, PaperOrderRecord
    from nexus.persistence.models.runtime import Job, OutboxDeliveryAttempt, OutboxEvent
    from nexus.persistence.models.sec_monitor import BarkSecNoticeBinding
    from sqlalchemy import func

    url = DisposableClock.uncached_url(migrated_database_url)
    factory, settings, store, captured, pointer = await installed(
        url, monkeypatch, tmp_path, kinds=("disclosure",)
    )
    monkeypatch.setattr(durable, "configured_exhibit_store", lambda db: store)
    await extend_fixture_calendar(factory)
    clock = DisposableClock(url)

    async def downstream_counts(db):
        return [
            await db.scalar(select(func.count()).select_from(model))
            for model in (Job, AgentResearchRunRecord, AgentPaperCycleRecord, PaperOrderRecord)
        ]

    try:
        async with factory() as db, db.begin():
            before_discovery = await downstream_counts(db)
            now = await clock.set(db, captured["clock"][0], running=False)
            plan = await db.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await enable_rule(db, account_id=pointer.account_id, plan_id=plan.id)
            _append_bark_hold(db, pointer.account_id, uuid4(), "a" * 64)
        async with factory() as db, db.begin():
            holds = list(
                await db.scalars(
                    select(IdempotencyRecord.id).where(IdempotencyRecord.route == BARK_HOLD_ROUTE)
                )
            )
            permit = await issue_permit(
                db,
                operation_id=uuid4(),
                account_id=pointer.account_id,
                rule_id=rule.id,
                recipient_digest="b" * 64,
                consumer_digest="c" * 64,
                covered_hold_ids=tuple(holds),
                expires_at=None,
            )
        received = now + timedelta(minutes=1)
        captured["clock"][0] = received
        async with factory() as db, db.begin():
            await clock.set(db, received, running=False)
        archive = tmp_path / "new-original"
        shutil.copytree(tmp_path / "baseline", archive)
        path = archive / "AAPL-submissions.json"
        document = json.loads(path.read_bytes())
        recent = document["filings"]["recent"]
        for key, value in {
            "accessionNumber": "0000123456-26-000099",
            "form": "8-K",
            "acceptanceDateTime": received.isoformat(),
            "filingDate": received.date().isoformat(),
            "primaryDocument": "new.htm",
        }.items():
            recent[key].append(value)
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
        imported = await import_durable_index(
            settings,
            identity_snapshot_id=captured["identity"].snapshot_id,
            archive_dir=archive,
            store=store,
        )
        from nexus.notifications import bark_sec_permits
        from sqlalchemy.exc import IntegrityError

        original_deadline = bark_sec_permits.notice_deadline
        if scenario in {"no_calendar", "late_bind"}:
            from types import SimpleNamespace

            from nexus.persistence.models.sec_monitor import SecDiscoveryEvent

            async def unavailable(*args):
                return None

            original_bind = durable.bind_prospective_notice

            async def past_close(db, **kwargs):
                frozen = await original_deadline(
                    db, kwargs["discovery"].first_seen_at, kwargs["candidate"]
                )
                await clock.set(db, frozen[1], running=False)
                await original_bind(db, **kwargs)

            with monkeypatch.context() as missing:
                if scenario == "no_calendar":
                    missing.setattr(bark_sec_permits, "notice_deadline", unavailable)
                    missing.setattr(durable, "notice_deadline", unavailable)
                else:
                    missing.setattr(durable, "bind_prospective_notice", past_close)
                async with factory() as db, db.begin():
                    saved = await durable.record_discovery(
                        db,
                        account_id=pointer.account_id,
                        rule_id=rule.id,
                        capture_id=UUID(imported["snapshot_id"]),
                        scheduled_at=received.replace(
                            minute=received.minute // 5 * 5, second=0, microsecond=0
                        ),
                    )
                    assert saved.result == "true"
                    if scenario == "no_calendar":
                        event = await db.scalar(select(SecDiscoveryEvent))
                        # Negative observation publication boundary: no stage/claim
                        # may begin when the calendar is unavailable.
                        await durable._publish_discovery_notice(
                            db, event, observation=(saved, SimpleNamespace(permit_id=permit.id))
                        )
            async with factory() as db:
                assert await db.scalar(select(func.count()).select_from(SecDiscoveryEvent)) == 1
                assert await db.scalar(select(func.count()).select_from(BarkSecNoticeBinding)) == 0
                assert (
                    await db.scalar(
                        select(OutboxEvent.id).where(
                            prospective_notice_condition(BarkSecConsumer("b" * 64, "c" * 64))
                        )
                    )
                    is None
                )
            return

        from nexus.persistence.models.backtest import ExchangeCalendarAuthorityRecord

        async with factory() as db, db.begin():
            current_id, current_close = await original_deadline(db, received, permit)
            current = await db.get(ExchangeCalendarAuthorityRecord, current_id)
            current_session = await db.get(
                ExchangeCalendarSessionRecord, (current_id, received.date())
            )
            older = ExchangeCalendarAuthorityRecord(
                id=uuid4(),
                exchange="XNYS",
                version="bark-older-calendar",
                source="fixture",
                range_start=current.range_start,
                range_end=current.range_end,
                query_parameters={},
                completeness_status="complete",
                content_hash="e" * 64,
                published_at=current.published_at - timedelta(days=1),
                created_at=current.created_at - timedelta(days=1),
            )
            db.add(older)
            await db.flush()
            db.add(
                ExchangeCalendarSessionRecord(
                    calendar_authority_id=older.id,
                    session=current_session.session,
                    market_open_at=current_session.market_open_at,
                    market_close_at=current_close + timedelta(hours=1),
                    decision_at=current_close + timedelta(hours=1),
                    created_at=older.created_at,
                )
            )

        async def stale_pair(*args):
            return older.id, current_close + timedelta(hours=1)

        async def inflated_deadline(*args):
            bound = await original_deadline(*args)
            assert bound is not None
            return bound[0], bound[1] + timedelta(days=1)

        for invalid_deadline in (inflated_deadline, stale_pair):
            with monkeypatch.context() as invalid:
                invalid.setattr(bark_sec_permits, "notice_deadline", invalid_deadline)
                with pytest.raises(IntegrityError, match="BARK_SEC_DELIVERY_DEADLINE_INVALID"):
                    async with factory() as db, db.begin():
                        await durable.record_discovery(
                            db,
                            account_id=pointer.account_id,
                            rule_id=rule.id,
                            capture_id=UUID(imported["snapshot_id"]),
                            scheduled_at=received.replace(
                                minute=received.minute // 5 * 5, second=0, microsecond=0
                            ),
                        )
        async with factory() as db, db.begin():
            check = await durable.record_discovery(
                db,
                account_id=pointer.account_id,
                rule_id=rule.id,
                capture_id=UUID(imported["snapshot_id"]),
                scheduled_at=received.replace(
                    minute=received.minute // 5 * 5, second=0, microsecond=0
                ),
            )
            assert check.result == "true"
        consumer = BarkSecConsumer("b" * 64, "c" * 64)
        async with factory() as db, db.begin():
            binding = await db.scalar(select(BarkSecNoticeBinding))
            assert binding is not None and binding.permit_id == permit.id
            assert binding.delivery_expires_at is not None
            before = await db.scalar(select(func.count()).select_from(OutboxEvent))
            repeated = await durable.record_discovery(
                db,
                account_id=pointer.account_id,
                rule_id=rule.id,
                capture_id=UUID(imported["snapshot_id"]),
                scheduled_at=check.scheduled_at,
            )
            assert repeated.id == check.id
            assert await db.scalar(select(func.count()).select_from(OutboxEvent)) == before
            assert (
                await db.scalar(
                    select(OutboxEvent.id).where(prospective_notice_condition(consumer))
                )
                == binding.outbox_id
            )

        # Only unrelated host liveness is represented by a local fixture here;
        # the actual binding/permission/final-send checks and SQL clock are retained.
        async def healthy_host(*args, **kwargs):
            return None

        monkeypatch.setattr(
            "nexus.notifications.bark_sec_permits.require_bark_sec_host_send", healthy_host
        )
        async with factory() as db:
            event = await db.get(OutboxEvent, binding.outbox_id)
            await require_prospective_sec_notice(db, event, consumer)
            original_binding = await db.get(BarkSecNoticeBinding, binding.outbox_id)
            calendar_id, expiry = (
                original_binding.calendar_authority_id,
                original_binding.delivery_expires_at,
            )
            # Corrupt-read shapes only, never write or bypass immutable SQL facts.
            with db.no_autoflush:
                for missing in ("calendar_authority_id", "delivery_expires_at"):
                    setattr(original_binding, missing, None)
                    with pytest.raises(HostSendBlocked):
                        await require_prospective_sec_notice(db, event, consumer)
                    original_binding.calendar_authority_id = calendar_id
                    original_binding.delivery_expires_at = expiry
            await db.rollback()
        async with factory() as db, db.begin():
            await clock.set(db, binding.delivery_expires_at, running=False)
        async with factory() as db:
            assert await read_active_permit(db, rule_id=rule.id) is not None
            assert (
                await db.scalar(
                    select(OutboxEvent.id).where(prospective_notice_condition(consumer))
                )
                is None
            )
            event = await db.get(OutboxEvent, binding.outbox_id)
            with pytest.raises(HostSendBlocked):
                await require_prospective_sec_notice(db, event, consumer)
            assert event.attempt_count == 0  # No transport or phone call in this test.

        # The next real session uses the SAME standing permit. Yesterday's
        # unattempted queue remains present but cannot block today's new event.
        async with factory() as db:
            next_session = await db.scalar(
                select(ExchangeCalendarSessionRecord)
                .where(ExchangeCalendarSessionRecord.market_open_at > received)
                .order_by(ExchangeCalendarSessionRecord.market_open_at)
                .limit(1)
            )
        later = next_session.market_open_at + timedelta(minutes=1)
        captured["clock"][0] = later
        async with factory() as db, db.begin():
            await clock.set(db, later, running=False)
        recent["accessionNumber"][-1] = "0000123456-26-000100"
        recent["acceptanceDateTime"][-1] = later.isoformat()
        recent["filingDate"][-1] = later.date().isoformat()
        path.write_text(json.dumps(document))
        for name in ("directory", "AAPL-submissions"):
            raw = (archive / f"{name}.json").read_bytes()
            receipt_path = archive / f"{name}-receipt.json"
            receipt = json.loads(receipt_path.read_bytes())
            receipt.update(
                received_at=later.isoformat(), sha256=sha256(raw).hexdigest(), byte_length=len(raw)
            )
            receipt_path.write_text(json.dumps(receipt))
        next_import = await import_durable_index(
            settings,
            identity_snapshot_id=captured["identity"].snapshot_id,
            archive_dir=archive,
            store=store,
        )
        async with factory() as db, db.begin():
            today = await durable.record_discovery(
                db,
                account_id=pointer.account_id,
                rule_id=rule.id,
                capture_id=UUID(next_import["snapshot_id"]),
                scheduled_at=later.replace(minute=later.minute // 5 * 5, second=0, microsecond=0),
            )
            assert today.result == "true"
        async with factory() as db:
            claimable = list(
                await db.scalars(
                    select(OutboxEvent.id).where(prospective_notice_condition(consumer))
                )
            )
            assert len(claimable) == 1 and binding.outbox_id not in claimable
            new_binding = await db.get(BarkSecNoticeBinding, claimable[0])
            assert new_binding.permit_id == permit.id
            old = await db.get(OutboxEvent, binding.outbox_id)
            assert old.status == "queued" and old.attempt_count == 0

        # Exercise the dispatcher and publisher with a recording transport.
        # The late case reaches close after claim while the lease is still valid.
        from nexus.notifications import durable_sec_gate as gate
        from nexus.notifications.durable_sec import DURABLE_SEC_EVENT
        from nexus.outbox.dispatcher import dispatch_outbox_once
        from nexus.outbox.models import PublisherSpec
        from nexus.outbox.registry import PublisherRegistry

        posts = []

        async def capture_transport(message):
            posts.append(message.event_id)

        original_check = gate.require_prospective_sec_notice

        async def cross_close(db, event, identity):
            deadline = await original_check(db, event, identity)
            await clock.set(db, deadline, running=False)
            return deadline

        if scenario == "delivery":
            monkeypatch.setattr(gate, "require_prospective_sec_notice", cross_close)
        async with factory() as db, db.begin():
            await clock.set(
                db, new_binding.delivery_expires_at - timedelta(seconds=1), running=False
            )
        publisher = gate.DurableSecPublisher(factory, capture_transport, consumer=consumer)
        registry = PublisherRegistry([PublisherSpec(*DURABLE_SEC_EVENT, True, publisher)])

        async def dispatch():
            return await dispatch_outbox_once(
                factory,
                registry=registry,
                worker_id="bark-notifications-standing-test",
                clock=clock.now,
                lease_seconds=30,
                claim_condition=gate.notice_claim_condition(check_host=False, consumer=consumer),
                event_id=new_binding.outbox_id,
            )

        assert await dispatch()
        if scenario == "published":
            assert posts == [new_binding.outbox_id]
            assert not await dispatch()
            assert posts == [new_binding.outbox_id]
        else:
            assert posts == []

        async with factory() as db:
            current = await db.get(OutboxEvent, new_binding.outbox_id)
            assert current.attempt_count == 1
            if scenario == "published":
                assert current.status == "published" and current.published_at is not None
                attempt = (
                    await db.scalars(
                        select(OutboxDeliveryAttempt).where(
                            OutboxDeliveryAttempt.outbox_event_id == current.id
                        )
                    )
                ).one()
                assert attempt.attempt_no == 1 and attempt.outcome == "published"
                assert attempt.finished_at is not None
                active = await read_active_permit(db, rule_id=rule.id)
                assert active.id == permit.id and active.expires_at is None
                assert await downstream_counts(db) == before_discovery
            else:
                assert current.status == "dead_letter"
            old = await db.get(OutboxEvent, binding.outbox_id)
            assert old.status == "queued" and old.attempt_count == 0
    finally:
        await factory.kw["bind"].dispose()
