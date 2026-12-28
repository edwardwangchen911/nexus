"""Astra preflight denials retain ordinary monitoring and only pre-authorized SEC notices."""

import json
from datetime import datetime, timedelta
from uuid import uuid4

import httpx
import pytest
from helpers.durable_test_clock import DisposableClock
from helpers.paper_batch import CALENDAR_ID
from integration.test_bark_standing_permits_pg import extend_fixture_calendar
from integration.test_monitor_batches_pg import installed
from nexus.monitoring import durable_sec_host, durable_sec_storage
from nexus.notifications.bark_sec_permits import (
    BarkSecConsumer,
    issue_permit,
    require_prospective_sec_notice,
)
from nexus.notifications.durable_sec_gate import notice_claim_guard
from nexus.ops import durable_sec_index_local, monitor_disclosure_refresh, research_monitor
from nexus.ops import sec_atom_candidates as atom
from nexus.ops.astra_intake import NO_RELOAD, Intake
from nexus.ops.split_process import FAILED
from nexus.paper import host_probe_state as probe
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.monitoring import MonitorPlan
from nexus.persistence.models.runtime import IdempotencyRecord, Job, OutboxEvent, WorkerHeartbeat
from nexus.persistence.models.sec_monitor import (
    BarkSecNoticeBinding,
    SecDiscoveryCheck,
    SecDiscoveryEvent,
)
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession


async def _activate(db, account, now, settings, reason):
    operation = uuid4()
    worker = f"agent-paper-loop-{operation}:manual:{'b' * 64}"
    started = now - timedelta(minutes=1)
    version = f"nexus-manual-paper-v1+{'a' * 40}"
    db.add(
        WorkerHeartbeat(
            queue="agent_paper",
            worker_id=worker,
            started_at=started,
            seen_at=now,
            process_version=version,
            migration_head=CURRENT_MIGRATION_HEAD,
        )
    )
    probe._append_bark_hold(db, account, operation, "a" * 64)
    await probe._store_state(
        db,
        account,
        probe.ResearchOnlyState(
            worker=worker,
            started=started.isoformat(),
            version=version,
            consecutive=0,
            total=0,
            reason="RESEARCH_ONLY_ACTIVE",
            stage="research_only_startup",
            split_identity="5" * 64 if reason == FAILED else None,
            stage_ms=0,
            elapsed_ms=0,
            operation_id=str(operation),
            recorded_at=now.isoformat(),
            clean_stop="b" * 64,
            source_hold="c" * 64,
            sealed_history="a" * 64,
            notifications_allowed=False,
        ),
        probe.RESEARCH_SCHEMA,
        same=False,
    )
    return Intake(account, worker, started, version, settings), operation


def _sources(monkeypatch, root, store, now, cik):
    # Only the source transport, clock and object store are synthetic. Use
    # normal claims, imports, release gates, PostgreSQL triggers and checks.
    class ClockMeta(type):
        def __instancecheck__(cls, value):
            return isinstance(value, datetime)

    class Clock(datetime, metaclass=ClockMeta):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    def serve(request):
        if request.url.host == "www.sec.gov":
            if "CIK" in request.url.params:
                xml = (
                    '<feed xmlns="http://www.w3.org/2005/Atom">'
                    f"<company-info><cik>{cik}</cik></company-info>"
                    f"<updated>{now.isoformat()}</updated></feed>"
                )
                return httpx.Response(200, content=xml.encode())
            return httpx.Response(200, content=(root / "baseline/directory.json").read_bytes())
        document = json.loads((root / "baseline/AAPL-submissions.json").read_bytes())
        document["filings"]["files"] = []
        recent = document["filings"]["recent"]
        for key, value in {
            "accessionNumber": "0000123456-26-000099",
            "form": "8-K",
            "acceptanceDateTime": now.isoformat(),
            "filingDate": now.date().isoformat(),
            "primaryDocument": "astra-observation.htm",
        }.items():
            recent[key].append(value)
        return httpx.Response(200, json=document)

    for module in (atom, monitor_disclosure_refresh, durable_sec_host):
        monkeypatch.setattr(module, "configured_exhibit_store", lambda db: store)
    for module in (atom, monitor_disclosure_refresh):
        monkeypatch.setattr(
            module, "_client", lambda: httpx.AsyncClient(transport=httpx.MockTransport(serve))
        )
    monkeypatch.setattr(durable_sec_index_local, "_store", lambda settings, supplied: store)
    monkeypatch.setattr("nexus.ops.research_identity_local.datetime", Clock)
    monkeypatch.setattr("nexus.research.sec_disclosure_index.datetime", Clock)
    monkeypatch.setattr(atom, "datetime", Clock)


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", [NO_RELOAD, FAILED])
async def test_preflight_hold_keeps_managed_price_and_sec_scan_with_existing_notice_only(
    migrated_database_url, monkeypatch, tmp_path, reason
):
    url = DisposableClock.uncached_url(migrated_database_url)
    scalar = AsyncSession.scalar
    factory, settings, store, captured, pointer = await installed(
        url, monkeypatch, tmp_path, added=0
    )
    monkeypatch.setattr(AsyncSession, "scalar", scalar)
    account = pointer.account_id
    consumer = BarkSecConsumer("b" * 64, "c" * 64)
    clock = DisposableClock(url)
    monkeypatch.setattr(durable_sec_storage, "configured_exhibit_store", lambda db: store)
    try:
        await extend_fixture_calendar(factory)
        async with factory.begin() as db:
            now = await clock.set(db, captured["clock"][0], running=False)
            parent = await db.get(AgentResearchRunRecord, pointer.source_run_id)
            settings = settings.model_copy(
                update={
                    "agent_paper_cycle_enabled": True,
                    "agent_paper_formal_model_config_id": parent.model_config_id,
                }
            )
            plan = await db.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await durable_sec_storage.enable_rule(db, account_id=account, plan_id=plan.id)
            intake, operation = await _activate(db, account, now, settings, reason)
            jobs = await db.scalar(select(func.count()).select_from(Job))
        async with factory.begin() as db:
            holds = tuple(
                await db.scalars(
                    select(IdempotencyRecord.id).where(
                        IdempotencyRecord.route == probe.BARK_HOLD_ROUTE
                    )
                )
            )
            permit = await issue_permit(
                db,
                operation_id=uuid4(),
                account_id=account,
                rule_id=rule.id,
                recipient_digest=consumer.recipient_digest,
                consumer_digest=consumer.consumer_digest,
                covered_hold_ids=holds,
                expires_at=None,
            )
        await intake.publish(factory, reason=reason, new_slot=reason == NO_RELOAD)
        async with factory.begin() as db:
            assert isinstance(await probe.latest_probe_state(db, account), probe.AstraIntakeHold)
            with pytest.raises(ValueError, match=probe.PAUSED):
                await probe.require_host_admitting(db, account)
            with pytest.raises(probe.HostSendBlocked):
                await probe.require_host_send(db, account, native_research=True)
            with pytest.raises(probe.HostSendBlocked):
                await probe.require_bark_sec_host_send(
                    db, account, research_operation_id=str(operation)
                )
            now = await clock.set(db, now + timedelta(seconds=5), running=False)
        captured["clock"][0] = now
        _sources(monkeypatch, tmp_path, store, now, rule.issuer_cik)
        bucket = monitor_disclosure_refresh._bucket(now)
        prepared = await research_monitor.refresh_configured_observations(
            settings,
            calendar_authority_id=CALENDAR_ID,
            scheduled_at=bucket,
            environment={"SEC_CONTACT": "Synthetic test test@example.invalid"},
            repo_root=tmp_path,
            managed_attempt=operation,
        )
        assert prepared["status"] == "refreshed", prepared
        assert prepared["model_requests"] == 0 and not prepared["job_created"]
        assert prepared["official_candidates"]["status"] == "observed"
        (candidate,) = prepared["official_candidates"]["items"]
        assert candidate["snapshot_id"] and not candidate["negative_conclusion_authorized"]
        assert prepared["sources"]["price"]["status"] == "prepared"
        disclosure = prepared["sources"]["disclosure"]
        assert disclosure["status"] == "refreshed"
        assert disclosure["research_bridge"]["status"] == "skipped"
        for _ in range(2):
            scanned = await research_monitor.scan_configured_once(
                settings, calendar_authority_id=CALENDAR_ID, scheduled_at=bucket
            )
            assert scanned["status"] == "scanned" and scanned["model_requests"] == 0
            assert scanned["checks"] >= 2  # Price plan and SEC disclosure.
        async with factory.begin() as db:
            check = (await db.scalars(select(SecDiscoveryCheck))).one()
            event = (await db.scalars(select(SecDiscoveryEvent))).one()
            assert check.result == "true" and check.scheduled_at == bucket
            assert event.observation_receipt_id is None and event.rule_id == rule.id
            binding = (await db.scalars(select(BarkSecNoticeBinding))).one()
            assert binding.permit_id == permit.id
            outbox = await db.get(OutboxEvent, binding.outbox_id)
            assert await notice_claim_guard(db, outbox, consumer=consumer)
            assert not await notice_claim_guard(db, outbox)
            assert not await notice_claim_guard(
                db, outbox, consumer=BarkSecConsumer("f" * 64, "c" * 64)
            )
            await require_prospective_sec_notice(db, outbox, consumer)
            assert outbox.attempt_count == 0
            assert await db.scalar(select(func.count()).select_from(Job)) == jobs
            assert await probe.latest_probe_state(db, account) == intake.held
    finally:
        await factory.kw["bind"].dispose()
