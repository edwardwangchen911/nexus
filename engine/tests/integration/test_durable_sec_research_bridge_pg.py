"""Actual-current normal ordinary research binds a new SEC event without another notice."""

import argparse
import asyncio
import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import func, select, text


@pytest.mark.asyncio
@pytest.mark.parametrize("notice_result", ["published", "dead_letter", "automatic_overlap"])
async def test_ordinary_current_source_reaches_research_only_material_batch(
    migrated_database_url, monkeypatch, tmp_path, notice_result
):
    from helpers import disclosure_observations as reader
    from integration import test_candidate_multistock_path as candidate
    from integration import test_monitor_batches_pg as batches
    from integration import test_monitor_disclosure_refresh_pg as refresh_fixture
    from integration import test_monitor_filing_content_pg as filing_fixture
    from nexus.monitoring import durable_sec_research as bridge
    from nexus.monitoring import durable_sec_storage as durable
    from nexus.ops.research_monitor import run
    from nexus.persistence.models.agents import AgentResearchRunRecord
    from nexus.persistence.models.monitoring import MonitorIncrement, MonitorPlan
    from nexus.persistence.models.runtime import Job, OutboxEvent
    from nexus.persistence.models.sec_monitor import SecNotificationClaim
    from nexus.persistence.models.sec_research import SecEventResearchBinding
    from nexus.research.durable_sec_index_storage import persist_durable_index_archive
    from sqlalchemy.ext.asyncio import AsyncSession

    automatic_overlap = notice_result == "automatic_overlap"
    if automatic_overlap:
        notice_result = "published"
    original_scalar = AsyncSession.scalar
    now = datetime.now(UTC)
    at = now.replace(hour=15, minute=0, second=0, microsecond=0)
    if at >= now:
        at -= timedelta(days=1)
    while at.weekday() > 4:
        at -= timedelta(days=1)
    for module in (candidate, batches, refresh_fixture, filing_fixture, reader):
        monkeypatch.setattr(module, "AT", at)
    factory, settings, store, captured, pointer = await batches.installed(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        kinds=("disclosure",),
        independent=True,
        # The last weekday decision must also be valid on Monday before 15:00 UTC.
        monitoring_lifetime_days=4,
    )
    monkeypatch.setattr(AsyncSession, "scalar", original_scalar)
    monkeypatch.setattr(durable, "configured_exhibit_store", lambda session: store)
    monkeypatch.setattr(bridge, "configured_exhibit_store", lambda session: store)
    monkeypatch.setattr(
        "nexus.monitoring.filing_archive.configured_exhibit_store", lambda session: store
    )
    try:
        async with factory() as session, session.begin():
            plan = await session.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await durable.enable_rule(
                session, account_id=pointer.account_id, plan_id=plan.id
            )
            assert (
                await session.scalar(
                    text("SELECT single_monitor_root_request(:run)"), {"run": plan.source_run_id}
                )
                is None
            )
            assert (
                await session.get(AgentResearchRunRecord, plan.source_run_id)
            ).actor_id != "local-single-monitor-sol-v1"
        accepted = datetime.now(UTC)
        captured["clock"][0] = accepted
        directory = (tmp_path / "baseline/directory.json").read_bytes()
        document = json.loads((tmp_path / "baseline/AAPL-submissions.json").read_bytes())
        accession = "0000123456-26-000099"
        document["filings"]["recent"] = {
            "accessionNumber": [accession],
            "form": ["8-K"],
            "acceptanceDateTime": [accepted.isoformat()],
            "filingDate": [accepted.date().isoformat()],
            "primaryDocument": ["new.htm"],
        }
        raw = json.dumps(document).encode()
        received = datetime.now(UTC)

        def receipt(raw, url):
            return json.dumps(
                {
                    "source_url": url,
                    "received_at": received.isoformat(),
                    "sha256": sha256(raw).hexdigest(),
                    "byte_length": len(raw),
                    "http_status": 200,
                }
            ).encode()

        captured["clock"][0] = datetime.now(UTC)
        async with factory() as session, session.begin():
            capture, _ = await persist_durable_index_archive(
                session,
                store,
                identity_snapshot_id=rule.identity_snapshot_id,
                directory=(
                    directory,
                    receipt(directory, "https://www.sec.gov/files/company_tickers_exchange.json"),
                ),
                submissions=(
                    raw,
                    receipt(raw, f"https://data.sec.gov/submissions/CIK{rule.issuer_cik}.json"),
                ),
                now=datetime.now(UTC),
            )
        async with factory() as session, session.begin():
            now = datetime.now(UTC)
            check = await durable.record_discovery(
                session,
                account_id=pointer.account_id,
                rule_id=rule.id,
                capture_id=capture.id,
                scheduled_at=now.replace(minute=now.minute // 5 * 5, second=0, microsecond=0),
            )
            assert check.result == "true", check.reason
        async with factory() as session:
            original_notices = await session.scalar(select(func.count()).select_from(OutboxEvent))
            original_claims = await session.scalar(
                select(func.count()).select_from(SecNotificationClaim)
            )
            original_runs = await session.scalar(
                select(func.count()).select_from(AgentResearchRunRecord)
            )
            original_jobs = await session.scalar(select(func.count()).select_from(Job))
        if automatic_overlap:
            from nexus.ops.filing_collection_once import AutomaticFilingOrigin
            from nexus.ops.monitor_content_local import collect_filing_content

            async with factory() as session:
                original_event = (await session.scalars(select(bridge.SecDiscoveryEvent))).one()
            original = filing_fixture.archive(tmp_path / "automatic-fixture", original_event.entry)
            private = tmp_path / "automatic-custody"
            private.mkdir(mode=0o700)
            first = asyncio.Event()
            continue_reading = asyncio.Event()
            requests = []

            async def transport(request):
                name = request.url.path.rsplit("/", 1)[-1]
                requests.append(name)
                if len(requests) == 1:
                    first.set()
                    await continue_reading.wait()
                return httpx.Response(200, content=(original / name).read_bytes())

            async def automatic_owner(db):
                # Represent the already-authorized automatic owner across a
                # successor becoming usable; keep actual lease, lock and HTTP.
                await durable._lock(db, rule)
                return AutomaticFilingOrigin(pointer.account_id, original_event.id, now.date(), now)

            async def before_request():
                return None

            async def before_import(db):
                assert not await db.scalar(select(SecEventResearchBinding.id))

            async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
                collection = asyncio.create_task(
                    collect_filing_content(
                        settings,
                        index_snapshot_id=capture.id,
                        accession=accession,
                        archive_dir=private / "original",
                        contact="fixture@example.invalid",
                        http_client=client,
                        store=store,
                        authorize_automatic=automatic_owner,
                        before_request=before_request,
                        before_import=before_import,
                    )
                )
                try:
                    await asyncio.wait_for(first.wait(), timeout=10)
                    async with factory.begin() as session:
                        assert (
                            await bridge.prepare_durable_sec_research_batch(
                                session, account_id=pointer.account_id, rule_id=rule.id
                            )
                            is None
                        )
                        assert not await session.scalar(select(SecEventResearchBinding.id))
                finally:
                    continue_reading.set()
                    archived = await asyncio.wait_for(collection, timeout=15)
                assert archived["status"] == "created" and archived["provider_requests"] == 3
                assert requests == [f"{accession}-index.html", "new.htm", "ex99.htm"]
        captured["clock"][0] = datetime.now(UTC)
        async with factory() as session, session.begin():
            batch = await bridge.prepare_durable_sec_research_batch(
                session, account_id=pointer.account_id, rule_id=rule.id
            )
            assert batch is not None
            assert batch.outbox_id is None and batch.routing_version == bridge.ROUTING
            batch_id = batch.id
        async with factory() as session:
            binding = await session.scalar(
                select(SecEventResearchBinding).where(SecEventResearchBinding.batch_id == batch_id)
            )
            event = await session.get(bridge.SecDiscoveryEvent, binding.event_id)
        from nexus.api.durable_sec import read_durable_sec_view
        from nexus.api.research_disclosure_monitoring import read_disclosure_monitoring_view
        from nexus.audit.service import append_audit_event
        from nexus.notifications.worker import load_bark_worker_settings, run_bark_worker
        from nexus.ops.monitor_batch_prepare import RESULT, SCHEMA, _result

        bark = load_bark_worker_settings(
            {
                "NEXUS_BARK_ENABLED": "true",
                "DATABASE_URL": settings.database_url,
                "NEXUS_BARK_DEVICE_KEY": "test-device-key",
                "NEXUS_BARK_ENCRYPTION_KEY": "0123456789abcdef",
                "NEXUS_BARK_ACTIVATED_AT": rule.effective_at.isoformat(),
            }
        )
        async with factory() as session:
            before_delivery = await session.scalar(select(func.clock_timestamp()))
        sent = []

        def accept(request):
            sent.append(request.url.path)
            if notice_result == "dead_letter":
                raise httpx.ReadTimeout("controlled timeout")
            return httpx.Response(200, json={"code": 200})

        async with httpx.AsyncClient(transport=httpx.MockTransport(accept)) as transport:
            assert await run_bark_worker(bark, run_forever=False, client=transport) == 1
            assert await run_bark_worker(bark, run_forever=False, client=transport) == 0
        assert sent == ["/push"]

        async with factory() as session:
            read_at = await session.scalar(select(func.clock_timestamp()))
            source = await session.get(AgentResearchRunRecord, binding.source_run_id)
            durable_view = await read_durable_sec_view(
                session, source, now=read_at, include_notice=True
            )
            linked = next(item for item in durable_view.events if item.event_id == event.id)
            assert linked.notice.status == notice_result
            assert linked.notice.device_result == "unknown"
            disclosure = await read_disclosure_monitoring_view(session, source, now=read_at)
            trigger = next(
                row for row in disclosure.triggers if row.trigger_id == binding.trigger_id
            )
            assert trigger.notification_status == linked.notice.status
            earlier = await read_disclosure_monitoring_view(session, source, now=before_delivery)
            assert earlier.triggers[0].notification_status == "queued"
            stored_binding = await session.get(SecEventResearchBinding, binding.id)
            with session.no_autoflush:
                stored_binding.metadata_hash = "0" * 64
                unverified = await read_disclosure_monitoring_view(session, source, now=read_at)
            assert unverified.triggers[0].notification_status == "unknown"

        async with factory() as session, session.begin():
            source = await session.get(AgentResearchRunRecord, binding.source_run_id)
            rejection_at = await session.scalar(select(func.clock_timestamp()))
            payload = {
                **_result(batch_id, "blocked", "MONITOR_PREPARATION_INELIGIBLE"),
                "operation_id": str(uuid4()),
                "account_id": str(binding.account_id),
                "instrument_id": str(binding.instrument_id),
            }
            for author in ("other-writer", "research-monitor"):
                trial = await session.begin_nested()
                await append_audit_event(
                    session,
                    actor_id=author,
                    action=RESULT,
                    schema_version=SCHEMA,
                    payload=payload,
                    occurred_at=rejection_at,
                )
                read_at = await session.scalar(select(func.clock_timestamp()))
                view = await read_durable_sec_view(
                    session, source, now=read_at, include_research=True, include_preparation=True
                )
                original = next(item for item in view.events if item.event_id == event.id)
                assert original.research_status == "bound"
                if author == "research-monitor":
                    assert original.preparation_rejection.model_dump() == {
                        "rejected_at": rejection_at,
                        "reason": "ineligible",
                    }
                    earlier = await read_durable_sec_view(
                        session,
                        source,
                        now=binding.bound_at,
                        include_research=True,
                        include_preparation=True,
                    )
                    assert earlier.events[0].preparation_rejection is None
                else:
                    assert original.preparation_rejection is None
                await trial.rollback()
        if not automatic_overlap:
            monkeypatch.setattr(filing_fixture, "AT", datetime.now(UTC) - timedelta(seconds=8))
            archive = filing_fixture.archive(tmp_path / "filing", event.entry)
            captured["clock"][0] = datetime.now(UTC)
            await run(
                settings,
                argparse.Namespace(
                    action="import-content",
                    index_snapshot_id=capture.id,
                    accession=event.entry["accession_number"],
                    archive_dir=archive,
                ),
            )
        captured["clock"][0] = datetime.now(UTC)
        material = await run(
            settings, argparse.Namespace(action="prepare-batch", batch_id=batch_id)
        )
        assert material["status"] == "prepared", material
        async with factory() as session:
            assert (
                await session.scalar(select(func.count()).select_from(OutboxEvent))
                == original_notices
            )
            assert (
                await session.scalar(select(func.count()).select_from(SecNotificationClaim))
                == original_claims
            )
            assert (
                await session.scalar(select(func.count()).select_from(AgentResearchRunRecord))
                == original_runs
            )
            assert await session.scalar(select(func.count()).select_from(Job)) == original_jobs
            assert not tuple(await session.scalars(select(MonitorIncrement)))
    finally:
        await factory.kw["bind"].dispose()
