"""The ordinary scan can offer one non-model preparation for a confirmed new discovery."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import func, select


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "preparation",
    [
        "valid",
        "unconfirmed",
        "expires_before_seal",
        "proof_crosses_deadline",
        "occupancy_during_proof",
        "late_occupancy",
    ],
)
async def test_confirmed_first_bucket_discovery_uses_ordinary_preparation_once(
    migrated_database_url, monkeypatch, tmp_path, preparation
):
    from helpers import disclosure_observations as reader
    from helpers.paper_batch import CALENDAR_ID
    from integration import test_candidate_multistock_path as candidate
    from integration import test_monitor_batches_pg as batches
    from integration import test_monitor_disclosure_refresh_pg as refresh_fixture
    from integration import test_monitor_filing_content_pg as filing_fixture
    from nexus.audit.service import append_audit_event
    from nexus.monitoring import durable_sec_host, scanning
    from nexus.monitoring import durable_sec_research as bridge
    from nexus.monitoring import durable_sec_storage as durable
    from nexus.ops import monitor_disclosure_refresh, research_monitor
    from nexus.paper import agent_cycle_authority, single_sol_obligations
    from nexus.persistence.models.agents import AgentResearchRunRecord
    from nexus.persistence.models.monitoring import MonitorObservationBatch, MonitorPlan
    from nexus.persistence.models.runtime import IdempotencyRecord, Job, OutboxEvent
    from nexus.persistence.models.sec_monitor import SecDiscoveryCheck, SecNotificationClaim
    from nexus.persistence.models.sec_research import SecEventResearchBinding
    from nexus.research.durable_sec_index_storage import persist_durable_index_archive
    from nexus.settings import AgentRuntimeMode
    from sqlalchemy.ext.asyncio import AsyncSession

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
        # Friday's frozen decision must still cover Monday before 15:00 UTC.
        # The expiry case below crosses the actual plan boundary separately.
        monitoring_lifetime_days=4,
    )
    monkeypatch.setattr(AsyncSession, "scalar", original_scalar)
    monkeypatch.setattr(durable, "configured_exhibit_store", lambda session: store)
    monkeypatch.setattr(bridge, "configured_exhibit_store", lambda session: store)
    monkeypatch.setattr(durable_sec_host, "configured_exhibit_store", lambda session: store)
    monkeypatch.setattr(
        "nexus.monitoring.filing_archive.configured_exhibit_store", lambda session: store
    )
    try:
        async with factory() as session, session.begin():
            plan = await session.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await durable.enable_rule(
                session, account_id=pointer.account_id, plan_id=plan.id
            )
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
        bucket = received.replace(minute=received.minute // 5 * 5, second=0, microsecond=0)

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
        proof = {
            "operation_id": str(uuid4()),
            "account_id": str(pointer.account_id),
            "instrument_id": str(pointer.instrument_id),
            "rule_id": str(rule.id),
            "issuer_cik": rule.issuer_cik,
            "identity_snapshot_id": str(rule.identity_snapshot_id),
            "scheduled_at": bucket.isoformat(),
            "feed": monitor_disclosure_refresh.FEED,
            "durable_sec": True,
        }
        async with factory() as session, session.begin():
            await append_audit_event(
                session,
                actor_id="research-monitor",
                action=monitor_disclosure_refresh.CLAIM,
                schema_version=monitor_disclosure_refresh.SCHEMA,
                occurred_at=received,
                payload=proof,
            )
            item = {
                "status": "refreshed",
                "snapshot_id": str(capture.id),
                "snapshot_hash": capture.revision,
                "provider_requests": 2,
            }
            collected = await append_audit_event(
                session,
                actor_id="research-monitor",
                action=monitor_disclosure_refresh.RESULT,
                schema_version=monitor_disclosure_refresh.SCHEMA,
                occurred_at=datetime.now(UTC),
                payload={**proof, **item},
            )
            item |= {
                "instrument_id": str(pointer.instrument_id),
                "operation_id": proof["operation_id"],
                "receipt_id": str(collected.id),
            }
        calendar = SimpleNamespace(
            session=bucket.date(),
            market_open_at=bucket,
            market_close_at=bucket + timedelta(hours=1),
        )
        monkeypatch.setattr(
            scanning,
            "load_agent_paper_service_calendar_authority",
            AsyncMock(return_value=calendar),
        )
        scanned = await research_monitor.scan_configured_once(
            settings, calendar_authority_id=CALENDAR_ID, scheduled_at=bucket
        )
        assert scanned["status"] == "scanned", scanned
        async with factory() as session:
            check = await session.scalar(
                select(SecDiscoveryCheck).where(
                    SecDiscoveryCheck.rule_id == rule.id, SecDiscoveryCheck.scheduled_at == bucket
                )
            )
            assert check is not None
            assert (check.result, check.coverage, check.capture_id) == (
                "true",
                "partial",
                capture.id,
            )
        async with factory() as session:
            original_notices = await session.scalar(select(func.count()).select_from(OutboxEvent))
            original_claims = await session.scalar(
                select(func.count()).select_from(SecNotificationClaim)
            )
            original_runs = await session.scalar(
                select(func.count()).select_from(AgentResearchRunRecord)
            )
            original_jobs = await session.scalar(select(func.count()).select_from(Job))
            source_run = await session.get(AgentResearchRunRecord, plan.source_run_id)
            assert source_run is not None
        # Use a real committed event and the ordinary bridge. Only freeze the
        # fixture's clock/window so this does not depend on the test run time.
        bridge_settings = settings.model_copy(
            update={
                "agent_paper_cycle_enabled": True,
                "agent_paper_formal_model_config_id": source_run.model_config_id,
                "agent_runtime_mode": AgentRuntimeMode.CODEX_SDK,
            }
        )
        with monkeypatch.context() as opening_scope:
            opening_scope.setattr(
                monitor_disclosure_refresh,
                "_scope",
                AsyncMock(side_effect=lambda *_: (datetime.now(UTC), (pointer.instrument_id,))),
            )
            opening_scope.setattr(
                agent_cycle_authority,
                "load_agent_paper_service_calendar_authority",
                AsyncMock(return_value=calendar),
            )
            opening_scope.setattr(single_sol_obligations, "original_slot", lambda _: daily_slot)
            opening_scope.setattr(
                research_monitor, "load_host_settings", AsyncMock(return_value=bridge_settings)
            )
            earlier = await durable_sec_host.prepare_registered_research(
                bridge_settings,
                account_id=pointer.account_id,
                calendar_authority_id=CALENDAR_ID,
                scheduled_at=check.scheduled_at,
            )
            assert earlier["items"] == []
            assert earlier["model_requests"] == earlier["provider_requests"] == 0
            async with factory() as session:
                assert not await session.scalar(select(SecEventResearchBinding.event_id))

            daily_slot = bucket + timedelta(minutes=30)

            async def after_scan(*, status="refreshed", item=item, bridge_result=earlier):
                await research_monitor.prepare_host_first_bucket_research(
                    bridge_settings,
                    account_id=pointer.account_id,
                    calendar_authority_id=CALENDAR_ID,
                    scheduled_at=bucket,
                    repo_root=tmp_path,
                    env_file=None,
                    observations={
                        "status": "refreshed",
                        "sources": {
                            "disclosure": {
                                "status": status,
                                "items": [item],
                                "research_bridge": bridge_result,
                            },
                        },
                    },
                )

            captured["clock"][0] = datetime.now(UTC)
            await after_scan(status="partial")
            await after_scan(item={**item, "receipt_id": str(uuid4())})
            await after_scan(
                bridge_result={**earlier, "items": [{"instrument_id": str(pointer.instrument_id)}]}
            )
            original_slot = daily_slot
            daily_slot = bucket + timedelta(minutes=5)
            await after_scan()
            daily_slot = original_slot
            async with factory() as session:
                assert not await session.scalar(select(SecEventResearchBinding.event_id))
                assert not await session.scalar(
                    select(IdempotencyRecord.id).where(
                        IdempotencyRecord.route == durable_sec_host.FIRST_BUCKET_CLAIM
                    )
                )
            if preparation == "proof_crosses_deadline":
                verified = False
                verify = durable_sec_host._require_confirmed_refresh

                async def slow_proof(*args, **kwargs):
                    nonlocal verified
                    await verify(*args, **kwargs)
                    verified = True

                async def deadline_clock(session, statement, *args, **kwargs):
                    if (
                        verified
                        and str(statement) == "SELECT clock_timestamp() AS clock_timestamp_1"
                    ):
                        return bucket + timedelta(minutes=5)
                    return await original_scalar(session, statement, *args, **kwargs)

                opening_scope.setattr(durable_sec_host, "_require_confirmed_refresh", slow_proof)
                opening_scope.setattr(AsyncSession, "scalar", deadline_clock)
                await after_scan()
                assert verified
                async with factory() as session:
                    assert not await session.scalar(select(SecEventResearchBinding.event_id))
                    assert not await session.scalar(
                        select(IdempotencyRecord.id).where(
                            IdempotencyRecord.route == durable_sec_host.FIRST_BUCKET_CLAIM
                        )
                    )
                return
            if preparation in {"occupancy_during_proof", "late_occupancy"}:
                occupied = ValueError("MONITOR_ACCOUNT_BUSY_OR_UNKNOWN")
                during_proof = preparation == "occupancy_during_proof"
                proof_read = asyncio.Event()
                verify = durable_sec_host._require_confirmed_refresh

                async def proof_with_new_occupancy(*args, **kwargs):
                    await verify(*args, **kwargs)
                    proof_read.set()

                async def reject_after_proof(*args, **kwargs):
                    assert proof_read.is_set()
                    raise occupied

                if during_proof:
                    opening_scope.setattr(
                        durable_sec_host, "_require_confirmed_refresh", proof_with_new_occupancy
                    )
                checked = AsyncMock(
                    side_effect=reject_after_proof if during_proof else [None, occupied, occupied]
                )
                opening_scope.setattr(
                    "nexus.monitoring.admission.require_monitor_account_available", checked
                )
                await after_scan()
                await after_scan()
                assert checked.await_count == (2 if during_proof else 3)
                async with factory() as session:
                    assert not await session.scalar(select(SecEventResearchBinding.event_id))
                    assert await session.scalar(
                        select(func.count())
                        .select_from(IdempotencyRecord)
                        .where(
                            IdempotencyRecord.route == durable_sec_host.FIRST_BUCKET_CLAIM,
                            IdempotencyRecord.idempotency_key == str(check.id),
                        )
                    ) == (0 if during_proof else 1)
                return
            if preparation != "valid":
                if preparation == "unconfirmed":
                    attempt = AsyncMock(
                        side_effect=RuntimeError("fixture lost preparation outcome")
                    )
                    opening_scope.setattr(bridge, "prepare_durable_sec_research_batch", attempt)
                    with pytest.raises(RuntimeError, match="fixture lost preparation outcome"):
                        await after_scan()
                    expected_awaits = 1
                else:
                    before_expiry = datetime.now(UTC)
                    assert before_expiry < plan.valid_until
                    attempt = AsyncMock(side_effect=[before_expiry, plan.valid_until])
                    opening_scope.setattr(bridge, "_time", attempt)
                    await after_scan()
                    expected_awaits = 2
                await after_scan()
                assert attempt.await_count == expected_awaits
                async with factory() as session:
                    assert not await session.scalar(select(SecEventResearchBinding.event_id))
                    assert (
                        await session.scalar(
                            select(IdempotencyRecord.id).where(
                                IdempotencyRecord.route == durable_sec_host.FIRST_BUCKET_CLAIM,
                                IdempotencyRecord.idempotency_key == str(check.id),
                            )
                        )
                    ) is not None
                return
            await asyncio.gather(
                after_scan(bridge_result={**earlier, "items": [{"instrument_id": str(uuid4())}]}),
                after_scan(),
            )
        async with factory() as session:
            batch = await session.scalar(
                select(MonitorObservationBatch).where(
                    MonitorObservationBatch.routing_version == bridge.ROUTING
                )
            )
            assert batch is not None
            assert batch.outbox_id is None
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(IdempotencyRecord)
                    .where(IdempotencyRecord.route == durable_sec_host.FIRST_BUCKET_CLAIM)
                )
                == 1
            )
            batch_id = batch.id
            binding = await session.scalar(
                select(SecEventResearchBinding).where(SecEventResearchBinding.batch_id == batch_id)
            )
            assert binding is not None and binding.instrument_id == pointer.instrument_id
            for model, count in (
                (OutboxEvent, original_notices),
                (SecNotificationClaim, original_claims),
                (AgentResearchRunRecord, original_runs),
                (Job, original_jobs),
            ):
                assert await session.scalar(select(func.count()).select_from(model)) == count
    finally:
        await factory.kw["bind"].dispose()
