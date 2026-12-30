"""One foundation SEC event traverses ordinary native daily research and receipts."""

import argparse
import json
import os
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import httpx
import pytest
from botocore.exceptions import ClientError
from helpers.database_clock import is_fixture_clock_read
from helpers.durable_session_inputs import (
    append_prior_session_daily,
    append_session_fresh_inputs,
)
from helpers.durable_test_clock import DisposableClock
from helpers.paper_batch import CALENDAR_ID
from integration import test_candidate_multistock_path as candidate
from integration import test_monitor_batches_pg as batches
from integration import test_monitor_disclosure_refresh_pg as refresh
from integration import test_monitor_filing_content_pg as filing
from nexus.monitoring import durable_sec_research as bridge
from nexus.monitoring import durable_sec_storage as durable
from nexus.ops.research_monitor import run
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
from nexus.persistence.models.monitoring import (
    MonitorCoverageReceipt,
    MonitorDailyEventReceipt,
    MonitorIncrement,
    MonitorPlan,
    MonitorTrigger,
)
from nexus.persistence.models.runtime import Job, OutboxEvent
from nexus.persistence.models.sec_monitor import SecDiscoveryEvent, SecNotificationClaim
from nexus.persistence.models.sec_research import (
    SecEventResearchBinding,
)
from nexus.research.durable_sec_index_storage import persist_durable_index_archive
from nexus.settings import AgentRuntimeMode
from pydantic import SecretStr
from sqlalchemy import func, inspect, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine


async def collect_fixture_filing(
    settings,
    store,
    capture_id,
    event,
    tmp_path,
    monkeypatch,
    *,
    verify_transport_reuse=False,
    automatic_at=None,
    pause_after_request=None,
    confirmed_refresh=None,
):
    import asyncio

    from nexus.ops import monitor_content_local
    from nexus.ops.filing_collection_once import FilingCollectionHeld
    from nexus.ops.research_monitor import parser

    accession = event.entry["accession_number"]
    originals = filing.archive(tmp_path / f"edge-{accession}", event.entry)
    private = tmp_path / f"collection-{accession}"
    private.mkdir(mode=0o700)
    requested = []
    started = asyncio.Event()
    finish = asyncio.Event()

    async def sec_transport(_transport, request):
        name = request.url.path.rsplit("/", 1)[-1]
        receipt = json.loads((originals / f"{name}.receipt.json").read_bytes())
        assert request.method == "GET" and str(request.url) == receipt["source_url"]
        requested.append(name)
        if pause_after_request == len(requested):
            await run(settings, parser().parse_args(["pause-sec-filing-auto"]))
        elif (verify_transport_reuse or automatic_at is not None) and len(requested) == 1:
            started.set()
            await finish.wait()
        return httpx.Response(200, content=(originals / name).read_bytes())

    with monkeypatch.context() as capture_scope:
        capture_scope.setattr(httpx.AsyncHTTPTransport, "handle_async_request", sec_transport)
        capture_scope.setattr(monitor_content_local, "_store", lambda *_: store)
        args = parser().parse_args(
            [
                "collect-content",
                "--index-snapshot-id",
                str(capture_id),
                "--accession",
                accession,
                "--archive-dir",
                str(private / "originals"),
            ]
        )
        args._sec_contact = "fixture@example.invalid"
        if automatic_at is not None:
            from nexus.monitoring.filing_archive import SOURCE
            from nexus.ops import unbound_sec_content
            from nexus.ops.filing_collection_once import CLAIM, _read_record
            from nexus.persistence.models.data import DataSnapshot
            from nexus.persistence.session import session_factory

            async def ordinary_fixture_activation(*_):
                return None

            capture_scope.setattr(unbound_sec_content, "_host", ordinary_fixture_activation)
            capture_scope.setattr(unbound_sec_content, "configured_exhibit_store", lambda _: store)
            inputs = dict(
                calendar_id=CALENDAR_ID,
                bucket=automatic_at,
                repo_root=tmp_path,
                contact="fixture@example.invalid",
                deadline=asyncio.get_running_loop().time() + 75,
            )
            if confirmed_refresh is not None:
                from dataclasses import replace

                wrong_stock = replace(confirmed_refresh, instrument_id=uuid4())
                wrong_receipt = replace(confirmed_refresh, receipt_id=uuid4())
                assert await unbound_sec_content.prepare_unbound_content(
                    settings, **inputs, confirmed_refreshes=(wrong_stock,)
                ) == {"status": "empty", "provider_requests": 0}
                assert await unbound_sec_content.prepare_unbound_content(
                    settings, **inputs, confirmed_refreshes=(wrong_receipt,)
                ) == {"status": "deferred", "provider_requests": 0}
                assert not requested
                factory = session_factory(settings)
                try:
                    async with factory() as db:
                        key = event.event_key.removeprefix("sec:")
                        assert await _read_record(db, CLAIM, key) is None
                finally:
                    await factory.kw["bind"].dispose()
                inputs["confirmed_refreshes"] = (confirmed_refresh,)
            if pause_after_request is not None:
                # The test revokes through the normal CLI while the outbound
                # request is with the isolated SEC transport.
                finish.set()
                result = await unbound_sec_content.prepare_unbound_content(settings, **inputs)
                assert result == {"status": "deferred", "provider_requests": None}
                assert len(requested) == pause_after_request
                assert (await unbound_sec_content.prepare_unbound_content(settings, **inputs)) == {
                    "status": "disabled",
                    "provider_requests": 0,
                }
                with pytest.raises(
                    FilingCollectionHeld,
                    match="SEC_MONITOR_CONTENT_REQUEST_UNCONFIRMED|SEC_MONITOR_CONTENT_REQUEST_FAILED",
                ):
                    await run(settings, args)
                factory = session_factory(settings)
                try:
                    async with factory() as db:
                        key = event.event_key.removeprefix("sec:")
                        claim = await _read_record(db, CLAIM, key)
                        assert claim is not None
                        assert (
                            await db.scalar(
                                select(DataSnapshot.id).where(
                                    DataSnapshot.source == SOURCE,
                                    DataSnapshot.provider_object_id == key,
                                )
                            )
                            is None
                        )
                finally:
                    await factory.kw["bind"].dispose()
                assert len(requested) == pause_after_request
                return None
            operation = asyncio.create_task(
                unbound_sec_content.prepare_unbound_content(settings, **inputs)
            )
            try:
                await asyncio.wait_for(started.wait(), timeout=10)
                with pytest.raises(
                    FilingCollectionHeld, match="SEC_MONITOR_CONTENT_REQUEST_UNCONFIRMED"
                ):
                    await run(settings, args)
                assert requested == [f"{accession}-index.html"]
            finally:
                finish.set()
                result = await asyncio.wait_for(operation, timeout=15)
            assert result == {"status": "created", "provider_requests": 3}
            existing = await run(settings, args)
            assert existing["status"] == "existing" and existing["provider_requests"] == 0
            assert requested == [
                f"{accession}-index.html",
                event.entry["primary_document"],
                "ex99.htm",
            ]
            result = await unbound_sec_content.prepare_unbound_content(settings, **inputs)
            assert result["provider_requests"] == 0 and len(requested) == 3
            factory = session_factory(settings)
            try:
                async with factory() as db:
                    stored = (
                        await db.scalars(
                            select(DataSnapshot).where(
                                DataSnapshot.source == SOURCE,
                                DataSnapshot.provider_object_id
                                == event.event_key.removeprefix("sec:"),
                            )
                        )
                    ).one()
                    return {"snapshot_id": str(stored.id)}
            finally:
                await factory.kw["bind"].dispose()
        if verify_transport_reuse:
            other = argparse.Namespace(
                **(vars(args) | {"archive_dir": private / "separate-operation"})
            )
            original = asyncio.create_task(run(settings, args))
            try:
                await asyncio.wait_for(started.wait(), timeout=10)
                with pytest.raises(
                    FilingCollectionHeld, match="SEC_MONITOR_CONTENT_REQUEST_UNCONFIRMED"
                ):
                    await run(settings, other)
                assert len(requested) == 1
            finally:
                finish.set()
                result = await asyncio.wait_for(original, timeout=15)
            repeated = await run(settings, other)
            assert repeated["status"] == "existing"
            assert repeated["snapshot_id"] == result["snapshot_id"]
            assert repeated["provider_requests"] == 0
            assert not other.archive_dir.exists()
            from nexus.ops.filing_collection_once import CLAIM, RESULT
            from nexus.persistence.session import session_factory

            factory = session_factory(settings)
            try:
                async with factory.begin() as db:
                    for route in (CLAIM, RESULT):
                        with pytest.raises(DBAPIError, match="SEC_FILING_COLLECTION_IMMUTABLE"):
                            async with db.begin_nested():
                                await db.execute(
                                    text("DELETE FROM idempotency_records WHERE route=:route"),
                                    {"route": route},
                                )
            finally:
                await factory.kw["bind"].dispose()
        else:
            result = await run(settings, args)
    assert requested == [f"{accession}-index.html", event.entry["primary_document"], "ex99.htm"]
    assert result["status"] == "created" and result["provider_requests"] == 3
    assert result["model_requests"] == 0 and result["job_created"] is False
    return result


async def accept_fixture_notices(database_url, day, event_ids, *, event_at):
    from integration.test_bark_outbox_pg import _decrypted_bark_notification
    from integration.test_research_monitor_notification_pg import settings as bark_settings
    from nexus.notifications.worker import run_bark_worker

    delivered = []

    def accept(request):
        delivered.append(_decrypted_bark_notification(request)["id"])
        return httpx.Response(200, json={"code": 200})

    settings = bark_settings(database_url).model_copy(update={"activated_at": event_at})
    async with httpx.AsyncClient(transport=httpx.MockTransport(accept)) as client:
        for expected in (1, 1, 0):
            assert (
                await run_bark_worker(
                    settings,
                    run_forever=False,
                    client=client,
                    clock=lambda: day + timedelta(seconds=1),
                )
                == expected
            )
    assert sorted(delivered) == sorted(f"sec-discovery:{event_id}" for event_id in event_ids)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "resolution",
    (
        "addressed",
        "unresolved",
        "absent",
        "issue",
        "adopted_graphic",
        "collected",
        "automatic",
        "automatic_partial",
        "automatic_pause_after_claim",
        "automatic_pause_before_import",
        "newer_failed_run",
        "newer_failed_run_after_claim",
        "current_daily_run_after_claim",
        "missing_index",
        "late_content",
        "late_refresh",
        "expired_unavailable",
        "legacy_batch_gap",
    ),
)
async def test_unbound_foundation_normal_sol_daily_addressed_receipt(
    migrated_database_url, monkeypatch, tmp_path, resolution
):
    browser_root = (
        os.environ.get("NEXUS_TEST_MONITOR_BROWSER_DIR") if resolution == "collected" else None
    )
    adopted_graphic = resolution == "adopted_graphic"
    competing_event_claim = resolution in {
        "newer_failed_run_after_claim",
        "current_daily_run_after_claim",
    }
    newer_failed_run = resolution in {"newer_failed_run", "newer_failed_run_after_claim"}
    automatic = resolution.startswith("automatic")
    automatic_partial = resolution == "automatic_partial"
    pause_after_request = {
        "automatic_pause_after_claim": 1,
        "automatic_pause_before_import": 3,
    }.get(resolution)
    collected = resolution == "collected" or automatic or competing_event_claim or newer_failed_run
    missing_index = resolution == "missing_index"
    late_content = resolution == "late_content"
    legacy_batch_gap = resolution == "legacy_batch_gap"
    late_refresh = resolution in {"late_refresh", "expired_unavailable"}
    if adopted_graphic or collected or legacy_batch_gap or late_refresh:
        resolution = "addressed"
    from helpers import disclosure_observations as reader

    async def forbidden_real_http(*args, **kwargs):
        raise AssertionError("Only controlled local MockTransport is permitted")

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", forbidden_real_http)

    at = datetime(2026, 11, 11, 15, tzinfo=UTC)
    sessions = (datetime(2026, 11, 12, 15, tzinfo=UTC), datetime(2026, 11, 13, 15, tzinfo=UTC))
    following_open = datetime(2026, 11, 16, 14, 30, tzinfo=UTC)
    assert all(t < datetime.now(UTC) and t.weekday() < 5 for t in sessions)
    controller = DisposableClock(migrated_database_url)
    url = controller.uncached_url(migrated_database_url)
    setup = create_async_engine(url)
    async with async_sessionmaker(setup).begin() as db:
        await controller.set(db, at.replace(hour=21) - timedelta(days=1, seconds=30), running=False)
    await setup.dispose()
    scalar = AsyncSession.scalar
    for module in (candidate, batches, refresh, filing, reader):
        monkeypatch.setattr(module, "AT", at)
    for module in tuple(sys.modules.values()):
        if module is not None and getattr(module, "__name__", "").startswith(
            ("integration.", "helpers.")
        ):
            old = getattr(module, "_set_test_insert_clock", None)
            if old is not None:

                async def synchronized(factory, at, _old=old):
                    await _old(factory, at)
                    async with factory.begin() as db:
                        await controller.set(db, at, running=False, refresh_defaults=True)

                monkeypatch.setattr(module, "_set_test_insert_clock", synchronized)
    from nexus import worker
    from nexus.persistence.session import session_factory

    original_worker = worker.run_agent_worker_once

    async def synchronized_worker(settings, *args, **kwargs):
        temporary = session_factory(settings)
        try:
            async with temporary() as db, db.begin():
                await controller.set(db, worker.datetime.now(UTC), running=True)
        finally:
            await temporary.kw["bind"].dispose()
        return await original_worker(settings, *args, **kwargs)

    for module in tuple(sys.modules.values()):
        if module is not None and getattr(module, "__name__", "").startswith(
            ("integration.", "helpers.")
        ):
            if getattr(module, "run_agent_worker_once", None) is original_worker:
                monkeypatch.setattr(module, "run_agent_worker_once", synchronized_worker)

    async def dbclock(self, statement, *args, **kwargs):
        if is_fixture_clock_read(statement):
            return controller.now()
        return await scalar(self, statement, *args, **kwargs)

    from nexus.paper import research_request

    normal_prepare = research_request.prepare_research_request

    async def synchronized_prepare(db, settings, **kwargs):
        from nexus.research import current_identity_storage, observation_identity_storage

        monkeypatch.setattr(current_identity_storage, "func", func)
        monkeypatch.setattr(observation_identity_storage, "func", func)
        async with session_factory(settings).begin() as setup_db:
            await controller.set(setup_db, worker.datetime.now(UTC), running=True)
        monkeypatch.setattr(AsyncSession, "scalar", dbclock)
        return await normal_prepare(db, settings, **kwargs)

    monkeypatch.setattr(research_request, "prepare_research_request", synchronized_prepare)
    factory, settings, store, captured, pointer = await batches.installed(
        url,
        monkeypatch,
        tmp_path,
        added=1 if legacy_batch_gap else 2,
        kinds=("disclosure",),
        independent=True,
    )

    monkeypatch.setattr(AsyncSession, "scalar", dbclock)

    class WorkerClock(datetime):
        @classmethod
        def now(cls, tz=None):
            t = controller.now()
            return t if tz is None else t.astimezone(tz)

    monkeypatch.setattr("nexus.worker.datetime", WorkerClock)
    for module in (durable, bridge):
        monkeypatch.setattr(module, "configured_exhibit_store", lambda _: store)
    monkeypatch.setattr("nexus.monitoring.filing_archive.configured_exhibit_store", lambda _: store)
    from integration.test_sol_native_stage_pg import install_sol_http
    from integration.test_sol_profile_pg import current_record, register
    from nexus.agents.research_stages.proof import read_terminal_proof
    from nexus.monitoring import durable_sec_host as host
    from nexus.monitoring import filing_archive
    from nexus.paper.agent_cycle import start_schwab_agent_paper_cycle
    from nexus.paper.agent_cycle_authority import load_quasi_realtime_cycle_authority
    from nexus.paper.candidate_batch import load_agent_paper_candidate_batch
    from nexus.persistence.models.sec_daily import SecDurableDailyEventReceipt

    try:
        monkeypatch.setattr(host, "configured_exhibit_store", lambda _: store)
        legacy_trigger_id = None
        if legacy_batch_gap:
            # The old typed batch has a genuine trigger, but never acquired material or a Run.
            # Create it through the earlier scan before installing the independent foundation.
            async with factory.begin() as db:
                scanned = await batches.scan_stock_batch(
                    db,
                    account_id=pointer.account_id,
                    instrument_id=pointer.instrument_id,
                    now=captured["clock"][0],
                )
                assert scanned["new_triggers"] == 1
                legacy_trigger = (
                    await db.scalars(
                        select(MonitorTrigger).where(
                            MonitorTrigger.batch_id == UUID(scanned["batch_id"])
                        )
                    )
                ).one()
                assert legacy_trigger.status == "pending" and legacy_trigger.research_run_id is None
                legacy_trigger_id = legacy_trigger.id
        async with factory.begin() as db:
            plan = await db.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await durable.enable_rule(db, account_id=pointer.account_id, plan_id=plan.id)
            if collected:
                db.add_all(
                    ExchangeCalendarSessionRecord(
                        calendar_authority_id=CALENDAR_ID,
                        session=session.date(),
                        decision_at=session.replace(hour=21),
                        market_open_at=session.replace(hour=14, minute=30),
                        market_close_at=session.replace(hour=21),
                    )
                    for session in (*sessions[1:], following_open)
                )
        day = (sessions[-1] if collected else at) + timedelta(minutes=20)
        captured["clock"][0] = day
        async with factory.begin() as db:
            await controller.set(db, day, running=False, refresh_defaults=True)
        async with factory() as read_batch:
            from nexus.paper.candidate_batch import load_agent_paper_candidate_batch

            candidate_scope = await load_agent_paper_candidate_batch(
                read_batch, batch_id=settings.agent_paper_candidate_batch_id
            )
        for instrument in candidate_scope.instrument_ids:
            await append_session_fresh_inputs(factory, instrument, day, decision_session=day.date())
            if collected:
                await append_prior_session_daily(
                    factory, monkeypatch, instrument, sessions[0].date()
                )
        price = await current_record(factory)
        model_id = await register(factory, price)
        settings = settings.model_copy(
            update={
                "agent_paper_formal_model_config_id": model_id,
                "agent_runtime_mode": AgentRuntimeMode.RESPONSES,
                "openai_api_key": SecretStr("sk-proj-" + "synthetic-only" * 5),
                "openai_extraction_model": "gpt-6.1-sol",
                "openai_reasoning_model": "gpt-6.1-sol",
                "agent_daily_budget_usd": Decimal("13"),
                "agent_paper_cycle_enabled": True,
            }
        )
        # Keep discovery in the previous bucket with time for the staged daily readback.
        event_at = day - timedelta(minutes=2) if automatic else day
        if late_refresh:
            event_at = day - timedelta(seconds=247.581)
            async with factory.begin() as db:
                await controller.set(db, event_at, running=False, refresh_defaults=True)
        if automatic:
            from nexus.ops.filing_collection_once import _record_values
            from nexus.ops.unbound_sec_content import POLICY
            from nexus.persistence.models.runtime import IdempotencyRecord

            async with factory.begin() as db:
                await controller.set(db, event_at, running=False, refresh_defaults=True)
                # The ordinary production CLI verifies all three known issuer rules.
                # The fixture only publishes one rule, since the other shares must
                # retain their existing daily input and have no new source action.
                db.add(
                    IdempotencyRecord(
                        **_record_values(
                            POLICY,
                            str(pointer.account_id),
                            {
                                "batch_id": str(candidate_scope.batch_id),
                                "rules": [str(rule.id), str(uuid4()), str(uuid4())],
                            },
                        ),
                        created_at=event_at - timedelta(seconds=1),
                    )
                )
        entry = dict(
            accession_number="0000123456-26-000097",
            form="8-K",
            accepted_at=event_at.isoformat(),
            filed_at=event_at.replace(hour=0, minute=0, second=0, microsecond=0).isoformat(),
            primary_document="foundation.htm",
        )
        document = json.loads((tmp_path / "baseline/AAPL-submissions.json").read_bytes())
        document["filings"]["recent"] = {
            "accessionNumber": [entry["accession_number"]],
            "form": ["8-K"],
            "acceptanceDateTime": [event_at.isoformat()],
            "filingDate": [day.date().isoformat()],
            "primaryDocument": ["foundation.htm"],
        }
        if resolution == "issue" or collected:
            recent = document["filings"]["recent"]
            for key, value in {
                "accessionNumber": "0000123456-26-000098",
                "form": "8-K",
                "acceptanceDateTime": event_at.isoformat(),
                "filingDate": day.date().isoformat(),
                "primaryDocument": "second.htm" if collected else "unavailable.htm",
            }.items():
                recent[key].append(value)
        directory = (tmp_path / "baseline/directory.json").read_bytes()
        raw = json.dumps(document).encode()

        def receipt(body, url, received_at=event_at):
            return json.dumps(
                dict(
                    source_url=url,
                    received_at=received_at.isoformat(),
                    sha256=sha256(body).hexdigest(),
                    byte_length=len(body),
                    http_status=200,
                )
            ).encode()

        async with factory.begin() as db:
            capture, _ = await persist_durable_index_archive(
                db,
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
                now=event_at,
            )
        async with factory.begin() as db:
            discovered = await durable.record_discovery(
                db,
                account_id=pointer.account_id,
                rule_id=rule.id,
                capture_id=capture.id,
                scheduled_at=event_at.replace(
                    minute=event_at.minute // 5 * 5, second=0, microsecond=0
                ),
            )
            assert discovered.result == "true", discovered.reason
            event = await db.scalar(
                select(SecDiscoveryEvent).where(
                    SecDiscoveryEvent.rule_id == rule.id,
                    SecDiscoveryEvent.event_key
                    == f"sec:{rule.issuer_cik}:{entry['accession_number']}",
                )
            )
            second_event = (
                await db.scalar(
                    select(SecDiscoveryEvent).where(
                        SecDiscoveryEvent.rule_id == rule.id,
                        SecDiscoveryEvent.event_key
                        == f"sec:{rule.issuer_cik}:0000123456-26-000098",
                    )
                )
                if collected
                else None
            )
        if automatic or late_refresh:
            async with factory.begin() as db:
                await controller.set(db, day, running=False, refresh_defaults=True)
        if resolution == "addressed":
            # Rejected before FK/audit completion; no fake receipt is persisted.
            insert_attempt = text("""INSERT INTO sec_durable_daily_event_receipts
                (id,event_id,cycle_id,run_id,output_id,snapshot_id,context_hash,
                 proposal_hash,review_hash,created_at,observed_at)
                SELECT :id,:event,:scope,:scope,:scope,:scope,
                 repeat('a',64),repeat('a',64),repeat('a',64),
                 clock_timestamp()-CAST(:lag AS interval),clock_timestamp()-CAST(:lag AS interval)
            """)
            for isolation, lag, code in (
                ("REPEATABLE READ", timedelta(0), "SEC_DAILY_ISOLATION_INVALID"),
                ("READ COMMITTED", timedelta(days=1), "SEC_DAILY_TIME_INVALID"),
            ):
                async with factory.kw["bind"].connect() as connection:
                    connection = await connection.execution_options(isolation_level=isolation)
                    async with connection.begin():
                        with pytest.raises(DBAPIError) as rejected:
                            await connection.execute(
                                insert_attempt,
                                {
                                    "id": uuid4(),
                                    "event": event.id,
                                    "scope": uuid4(),
                                    "lag": lag,
                                },
                            )
                        assert rejected.value.orig.sqlstate == "23514"
                        assert code in str(rejected.value)
        monkeypatch.setattr(filing, "AT", day - timedelta(seconds=8))
        if collected:
            from nexus.ops.research_monitor import parser

            assert plan.valid_until <= day
            with pytest.raises(ValueError, match="MONITOR_AWAITING_RECONCILIATION"):
                await run(
                    settings,
                    parser().parse_args(["prepare-sec-event-research", "--rule-id", str(rule.id)]),
                )
            assert second_event is not None
            capture_id = capture.id
            confirmed_refresh = None
            if automatic_partial:
                from nexus.monitoring.durable_sec_contracts import SecRefreshProof
                from nexus.ops import (
                    durable_sec_index_local,
                    monitor_disclosure_refresh,
                    research_identity_local,
                )

                source_calls = []

                def read_source(request):
                    source_calls.append(request.url.path)
                    if request.url.host == "www.sec.gov":
                        return httpx.Response(200, content=directory)
                    assert request.url.path == f"/submissions/CIK{rule.issuer_cik}.json"
                    return httpx.Response(200, content=raw)

                with monkeypatch.context() as source:
                    source.setattr(research_identity_local, "datetime", WorkerClock)
                    source.setattr(durable_sec_index_local, "_store", lambda *_: store)
                    source.setattr(
                        monitor_disclosure_refresh, "configured_exhibit_store", lambda _: store
                    )
                    source.setattr(
                        monitor_disclosure_refresh,
                        "_client",
                        lambda: httpx.AsyncClient(transport=httpx.MockTransport(read_source)),
                    )
                    current_source = (
                        await monitor_disclosure_refresh.refresh_disclosure_observations(
                            settings,
                            account_id=pointer.account_id,
                            calendar_authority_id=CALENDAR_ID,
                            scheduled_at=day,
                            environment={"SEC_CONTACT": "fixture@example.invalid"},
                            repo_root=tmp_path,
                            only_instrument=rule.instrument_id,
                        )
                    )
                assert current_source["status"] == "refreshed" and len(source_calls) == 2
                (result,) = current_source["items"]
                assert result["status"] == "refreshed"
                capture_id = UUID(result["snapshot_id"])
                confirmed_refresh = SecRefreshProof(
                    rule.instrument_id,
                    UUID(result["operation_id"]),
                    UUID(result["receipt_id"]),
                    capture_id,
                    result["snapshot_hash"],
                )
            imported = await collect_fixture_filing(
                settings,
                store,
                capture_id,
                event,
                tmp_path,
                monkeypatch,
                verify_transport_reuse=not automatic,
                automatic_at=day if automatic else None,
                pause_after_request=pause_after_request,
                confirmed_refresh=confirmed_refresh,
            )
            if pause_after_request is not None:
                assert imported is None
                return
            await collect_fixture_filing(
                settings, store, capture.id, second_event, tmp_path, monkeypatch
            )
            await accept_fixture_notices(url, day, (event.id, second_event.id), event_at=event_at)
        elif adopted_graphic:
            from helpers.filing_relations import assert_relation_cli

            imported = await assert_relation_cli(
                factory,
                settings,
                store,
                str(capture.id),
                tmp_path / "graphic-originals",
                monkeypatch,
                target_accession=entry["accession_number"],
                keep_policy=True,
            )
        elif not late_content:
            imported = await run(
                settings,
                argparse.Namespace(
                    action="import-content",
                    index_snapshot_id=capture.id,
                    accession=entry["accession_number"],
                    archive_dir=filing.archive(tmp_path / "foundation-content", event.entry),
                ),
            )
        async with factory() as db:
            if not late_content:
                assert (
                    await filing_archive.read_filing_content(
                        db, snapshot_id=UUID(imported["snapshot_id"]), as_of=day
                    )
                    is not None
                ), "FROZEN_FILING_READER_REFUSED"
            await host.current_identity(db, rule, day)
            assert not tuple(await db.scalars(select(SecEventResearchBinding)))
            assert not tuple(await db.scalars(select(SecDurableDailyEventReceipt)))
            batch = await load_agent_paper_candidate_batch(
                db, batch_id=settings.agent_paper_candidate_batch_id
            )
            notices = await db.scalar(select(func.count()).select_from(OutboxEvent))
            claims = await db.scalar(select(func.count()).select_from(SecNotificationClaim))
        normal_read_raw = store.read_raw
        failures = []
        if missing_index:
            submissions_uri = capture.payload["originals"][2]["uri"]

            async def read_raw(key, *, uri):
                if uri == submissions_uri:
                    failures.append(key)
                    raise ClientError({"Error": {"Code": "NoSuchVersion"}}, "GetObject")
                return await normal_read_raw(key, uri=uri)

            monkeypatch.setattr(store, "read_raw", read_raw)
        async with factory.begin() as db:
            authority = await load_quasi_realtime_cycle_authority(
                db,
                account_id=pointer.account_id,
                now=day,
                expected_calendar_authority_id=CALENDAR_ID,
                expected_universe_snapshot_id=batch.universe_snapshot_id,
            )
            cycle = await start_schwab_agent_paper_cycle(
                db,
                authority=authority,
                decision_slot_at=day.replace(second=0, microsecond=0),
                idempotency_key="foundation-daily-normal-native",
                requested_instrument_ids=batch.instrument_ids,
                candidate_batch_id=batch.batch_id,
                daily_limit_usd=settings.agent_daily_budget_usd,
                formal_stage_capacity=True,
                formal_model_config_id=model_id,
                platform_credential=__import__(
                    "nexus.agents.platform_native", fromlist=["credential_for_preparation"]
                ).credential_for_preparation(settings),
            )
            if cycle.result_code != "RESEARCH_JOBS_PREPARED":
                from nexus.paper.agent_cycle import _events

                facts = (await _events(db, cycle.cycle_id))[-1].fact_ids
                print(
                    "DAILY_ADMISSION_FIXED",
                    {k: v for k, v in facts.items() if k in ("failure_phase", "failure_code")},
                )
            assert cycle.result_code == "RESEARCH_JOBS_PREPARED", cycle.result_code
        assert len(cycle.research_run_ids) == len(batch.instrument_ids) == 3
        if missing_index:
            assert failures
            monkeypatch.setattr(store, "read_raw", normal_read_raw)
        if late_content:
            published_at = day + timedelta(seconds=30)
            captured["clock"][0] = published_at
            async with factory.begin() as db:
                await controller.set(db, published_at, running=False, refresh_defaults=True)
            imported = await collect_fixture_filing(
                settings, store, capture.id, event, tmp_path, monkeypatch
            )
            late_snapshot_id = UUID(imported["snapshot_id"])
            async with factory() as db:
                assert (
                    await filing_archive.read_filing_content(
                        db, snapshot_id=late_snapshot_id, as_of=day
                    )
                    is None
                )
                assert (
                    await filing_archive.read_filing_content(
                        db, snapshot_id=late_snapshot_id, as_of=published_at
                    )
                    is not None
                )
        async with factory() as db:
            target = await db.scalar(
                select(AgentResearchRunRecord).where(
                    AgentResearchRunRecord.id.in_(cycle.research_run_ids),
                    AgentResearchRunRecord.instrument_id == pointer.instrument_id,
                )
            )
            snapshot = await db.get(
                __import__("nexus.persistence.models.data", fromlist=["DataSnapshot"]).DataSnapshot,
                target.data_snapshot_id,
            )
            paper = snapshot.payload["agent_paper_context"]
            quote = paper["decision_quote"]
            midpoint = (Decimal(quote["bid"]) + Decimal(quote["ask"])) / 2
            price_view = {
                "version": "schwab_l1_review_v1",
                "currency": "USD",
                "price_basis": "unadjusted_bid_ask_midpoint",
                "midpoint": format(midpoint, "f"),
            }
            assert "price_review_basis" not in paper
            assert snapshot.payload["price_review_basis"] == {
                **price_view,
                "context_hash": sha256(
                    json.dumps(paper, sort_keys=True, separators=(",", ":")).encode()
                ).hexdigest(),
            }
            if second_event is not None:
                review_target = snapshot.payload["disclosure_review_target"]
                assert review_target == {
                    "calendar_authority_id": str(CALENDAR_ID),
                    "next_session": following_open.date().isoformat(),
                    "next_market_open_at": following_open.isoformat().replace("+00:00", "Z"),
                    "opening_event_next_bucket_at": (following_open + timedelta(minutes=5))
                    .isoformat()
                    .replace("+00:00", "Z"),
                }
                assert "disclosure_review_target" not in paper
            assert paper.get("pending_monitoring_v2") is None
            if legacy_batch_gap:
                assert paper["pending_monitoring_v2_gap"]["reason"] == "MONITOR_CONTENT_MISSING"
                assert paper["pending_monitoring_v2_gap"]["pending_count"] == 1
            if missing_index or late_content:
                from nexus.api.auth import VerifiedServiceActor
                from nexus.api.routes.research import get_research_run

                assert paper.get("pending_durable_sec") is None
                gap = paper["pending_durable_sec_gap"]
                assert gap["reason"] == "DURABLE_SEC_PENDING_EVIDENCE_INVALID"
                assert gap["pending_count"] == 1
                response = await get_research_run(
                    target.id,
                    daily_sec_input_view="1",
                    actor=VerifiedServiceActor(
                        actor_id="fixture", request_id=uuid4(), key_id="fixture"
                    ),
                    session=db,
                )
                payload = json.loads(bytes(response.body))["data"]["daily_sec_input_gap"]
                assert payload == {
                    "observed_at": gap["observed_at"],
                    "pending_count": gap["pending_count"],
                    "reason": gap["reason"],
                    "issues": [
                        {"event_key": issue["event_key"], "reason": issue["reason"]}
                        for issue in gap["issues"]
                    ],
                }
                if missing_index:
                    assert paper["disclosure_monitoring"]["gap_reason"] == "SEC_BASELINE_INVALID"
                else:
                    assert [(issue["event_id"], issue["reason"]) for issue in gap["issues"]] == [
                        (str(event.id), "DURABLE_SEC_EVENT_EVIDENCE_UNAVAILABLE")
                    ]
            else:
                assert paper.get("pending_durable_sec") is not None, paper.get(
                    "pending_durable_sec_gap"
                )
                expected_events = {str(event.id)}
                if second_event is not None:
                    expected_events.add(str(second_event.id))
                assert {
                    x["event_id"] for x in paper["pending_durable_sec"]["events"]
                } == expected_events
                if second_event is not None:
                    from nexus.monitoring.durable_sec_daily import (
                        DurableSecPendingContext,
                        validate_durable_sec_pending,
                    )
                    from nexus.persistence.models.data import DataSnapshot
                    from nexus.research import durable_sec_index, durable_sec_index_storage

                    context = DurableSecPendingContext.model_validate(paper["pending_durable_sec"])
                    first, second = context.events
                    assert first.capture_id == second.capture_id
                    original_captures = {
                        item.content.archive.index_snapshot_id for item in context.events
                    }
                    # The partial refresh reopens the previous filing with a new
                    # capture. Its sibling still uses the original filing receipt.
                    expected_captures = (
                        {capture.id, capture_id} if automatic_partial else {capture.id}
                    )
                    assert original_captures == expected_captures
                    assert len(expected_captures) == (2 if automatic_partial else 1)
                    receipt_hashes = {}
                    for key in expected_captures:
                        source = await db.get(DataSnapshot, key)
                        assert source is not None
                        receipt_hashes[key] = source.payload["originals"][3]["sha256"]
                    assert len(set(receipt_hashes.values())) == len(expected_captures)
                    parse = Mock(wraps=durable_sec_index._parse_durable_rows)
                    read = AsyncMock(wraps=durable_sec_index_storage.read_durable_index_capture)
                    archive = AsyncMock(wraps=filing_archive.read_monitor_index)
                    verify = Mock(wraps=durable_sec_index._receipt)

                    def assert_round():
                        # Both submissions have identical bytes and no acceptance boundary
                        # between receipts. Only the row parse may be shared.
                        assert parse.call_count == 1
                        assert [c.kwargs["snapshot_id"] for c in read.await_args_list] == [
                            first.capture_id,
                            second.capture_id,
                        ]
                        assert [c.kwargs["snapshot_id"] for c in archive.await_args_list] == [
                            item.content.archive.index_snapshot_id for item in context.events
                        ]
                        # Each event and its filing independently check the submission receipt.
                        assert verify.call_count == 4
                        assert all(c.args[0] == raw for c in verify.call_args_list)
                        assert [sha256(c.args[1]).hexdigest() for c in verify.call_args_list] == [
                            receipt_hashes[key]
                            for event_item in context.events
                            for key in (
                                event_item.capture_id,
                                event_item.content.archive.index_snapshot_id,
                            )
                        ]

                    with monkeypatch.context() as proof_scope:
                        proof_scope.setattr(durable_sec_index, "_parse_durable_rows", parse)
                        proof_scope.setattr(durable_sec_index, "_receipt", verify)
                        proof_scope.setattr(filing_archive, "read_monitor_index", archive)
                        proof_scope.setattr(
                            durable_sec_index_storage, "read_durable_index_capture", read
                        )
                        assert await validate_durable_sec_pending(db, context)
                        assert_round()
                        for spy in (read, archive, verify, parse):
                            spy.reset_mock()

                        wrong_hash = sha256((second.capture_hash + "wrong").encode()).hexdigest()
                        mismatched = second.model_copy(update={"capture_hash": wrong_hash})
                        changed = context.model_copy(update={"events": (first, mismatched)})
                        assert not await validate_durable_sec_pending(db, changed)
                        assert_round()
            if resolution == "issue":
                assert [x["event_key"] for x in paper["pending_durable_sec"]["issues"]] == [
                    f"sec:{rule.issuer_cik}:0000123456-26-000098"
                ]
            assert not tuple(await db.scalars(select(MonitorIncrement)))
            jobs = tuple(
                await db.scalars(
                    select(Job).where(
                        Job.payload["run_id"].astext.in_([str(x) for x in cycle.research_run_ids])
                    )
                )
            )
        seen = []

        def model_response(body, payload):
            has_event = payload.get("durable_sec_pending_context_hash") is not None
            if has_event:
                assert (
                    payload["frozen_inputs"]["security_snapshot"]["price_review_basis"]
                    == price_view
                )
                assert ("price_review_basis" in payload["instructions"]) == (
                    payload["stage"] == "research"
                )
                seen.append(payload["stage"])
                if second_event is not None:
                    assert (
                        payload["frozen_inputs"]["security_snapshot"]["disclosure_review_target"]
                        == review_target
                    )
                    assert "opening_event_next_bucket_at" in payload["instructions"]
            for role in body.get("roles", ()):
                role["vote"] = "support"
            reference = next(
                x["index"]
                for x in payload["evidence"]
                if x["source"] == "nexus_agent_paper_context"
            )
            if payload["stage"] == "synthesis":
                for review in body["synthesis_assessment"]["reviews"]:
                    review.update(
                        status="accepted",
                        resolved=True,
                        missing_evidence=[],
                        prevented_conclusion=None,
                    )
                body["synthesis_assessment"].update(
                    stance="watch", review_conclusion="sufficient", uncertainties=[]
                )
            if not has_event or resolution == "absent":
                return
            if payload["stage"] == "research":
                for role in body["roles"]:
                    if role["role"] == "orchestrator":
                        role["durable_sec_pending_proposal"] = {
                            "context_hash": payload["durable_sec_pending_context_hash"],
                            "items": [
                                {
                                    "event_id": str(event.id),
                                    "status": "addressed" if resolution == "issue" else resolution,
                                    "rationale": "Review the exact frozen filing and metadata.",
                                    "citations": [reference],
                                }
                            ],
                        }
                        if second_event is not None:
                            role["durable_sec_pending_proposal"]["items"].append(
                                {
                                    "event_id": str(second_event.id),
                                    "status": "addressed"
                                    if competing_event_claim
                                    else "unresolved",
                                    "rationale": (
                                        "The second filing was incorporated into the assessment."
                                        if competing_event_claim
                                        else "The second filing's impact is unresolved."
                                    ),
                                    "citations": [reference],
                                }
                            )
            elif payload["stage"] == "critique":
                for role in body["roles"]:
                    role["durable_sec_pending_review"] = {
                        "proposal_hash": payload["durable_sec_pending_proposal"]["content_hash"],
                        "decision": "accepted",
                        "rationale": "Independently reviewed every frozen event.",
                        "citations": [reference],
                    }
            else:
                for review in body["synthesis_assessment"]["reviews"]:
                    review.update(
                        status="accepted",
                        resolved=True,
                        missing_evidence=[],
                        prevented_conclusion=None,
                    )
                body["synthesis_assessment"].update(
                    stance="watch", review_conclusion="sufficient", uncertainties=[]
                )
                body["durable_sec_pending_adoption_hash"] = payload["durable_sec_pending_proposal"][
                    "content_hash"
                ]

        calls, _ = install_sol_http(monkeypatch, store, model_response=model_response)
        normal_mock = httpx.MockTransport.handle_async_request

        async def headers(self, request):
            trace = request.extensions.get("trace")
            if trace is not None:
                await trace("http11.send_request_headers.started", {})
                await trace("http11.send_request_headers.complete", {})
            return await normal_mock(self, request)

        monkeypatch.setattr(httpx.MockTransport, "handle_async_request", headers)
        if late_refresh:
            import asyncio

            from nexus.audit.service import append_audit_event
            from nexus.monitoring import formal_sec_refresh
            from nexus.ops.monitor_disclosure_refresh import RESULT, SCHEMA
            from nexus.paper.account_transaction_turn import (
                account_transaction_turn,
                owns_account_turn,
            )

            normal_wait = formal_sec_refresh.wait_for_refresh
            waits = []
            async with factory.begin() as db:
                await controller.set(db, day + timedelta(seconds=139.787), running=False)

            async def publish_after_probe(reader, index, *, remaining):
                # At the first preflight the previous issuer is done but ours
                # has not even been claimed. No stage ticket can precede it.
                assert not owns_account_turn(settings, asyncio.current_task())
                assert index.instrument_id == rule.instrument_id and not waits
                assert index.checked_at - capture.observed_at >= timedelta(seconds=387.368)
                waits.append(index)
                async with account_transaction_turn(settings), factory.begin() as db:
                    assert not await db.scalar(
                        text("SELECT 1 FROM research_stage_authorization WHERE run_id=:run"),
                        {"run": target.id},
                    )
                    claim = await host.claim_refresh(
                        db,
                        rule=rule,
                        now=index.checked_at,
                        scheduled=day,
                        repo_root=tmp_path,
                        contact="fixture@example.invalid",
                    )
                    assert claim and claim.get("durable_sec") is True
                if resolution == "expired_unavailable":
                    async with factory.begin() as db:
                        await append_audit_event(
                            db,
                            actor_id="research-monitor",
                            action=RESULT,
                            schema_version=SCHEMA,
                            occurred_at=controller.now(),
                            payload={**claim, "status": "unavailable", "provider_requests": 0},
                        )
                    return await normal_wait(reader, index, remaining=remaining)
                received = index.checked_at + timedelta(seconds=6.168)
                available = index.checked_at + timedelta(seconds=7.276)
                async with factory.begin() as db:
                    await controller.set(db, available, running=True)
                    fresh, _ = await persist_durable_index_archive(
                        db,
                        store,
                        identity_snapshot_id=rule.identity_snapshot_id,
                        directory=(
                            directory,
                            receipt(
                                directory,
                                "https://www.sec.gov/files/company_tickers_exchange.json",
                                received,
                            ),
                        ),
                        submissions=(
                            raw,
                            receipt(
                                raw,
                                f"https://data.sec.gov/submissions/CIK{rule.issuer_cik}.json",
                                received,
                            ),
                        ),
                        now=available,
                    )
                    assert fresh.id != capture.id
                async with account_transaction_turn(settings), factory.begin() as db:
                    await append_audit_event(
                        db,
                        actor_id="research-monitor",
                        action=RESULT,
                        schema_version=SCHEMA,
                        occurred_at=controller.now(),
                        payload={
                            **claim,
                            "status": "refreshed",
                            "snapshot_id": str(fresh.id),
                            "snapshot_hash": fresh.revision,
                            "provider_requests": 0,
                        },
                    )
                return await normal_wait(reader, index, remaining=remaining)

            monkeypatch.setattr(formal_sec_refresh, "wait_for_refresh", publish_after_probe)
        if resolution == "expired_unavailable":
            from types import SimpleNamespace

            from nexus.notifications.fault_probe import read

            job = next(j for j in jobs if j.payload["run_id"] == str(target.id))
            await synchronized_worker(settings, job_ids=(job.id,), formal_stage_capacity=True)
            assert len(waits) == 1 and not calls
            async with factory() as db:
                assert not await db.scalar(
                    text("SELECT 1 FROM research_stage_authorization WHERE run_id=:run"),
                    {"run": target.id},
                )
                failed = await db.scalar(
                    text(
                        "SELECT created_at FROM audit_events "
                        "WHERE action='research.stage_failure' AND payload->>'run_id'=:run "
                        "AND payload->>'failure_code'='SEC_RESEARCH_PERMISSION_INVALID'"
                    ),
                    {"run": str(target.id)},
                )
                assert failed
                permit = SimpleNamespace(
                    issued_at=failed - timedelta(minutes=1),
                    account_id=pointer.account_id,
                    batch_id=candidate_scope.batch_id,
                )
                assert await read(db, permit, failed + timedelta(seconds=1), "research") == (
                    "sec",
                    cycle.cycle_id,
                )
                permit.issued_at = failed + timedelta(microseconds=1)
                assert await read(db, permit, failed + timedelta(seconds=1), "research") is None
            return
        try:
            for job in jobs:
                assert await synchronized_worker(
                    settings, job_ids=(job.id,), formal_stage_capacity=True
                )
        except BaseException:
            async with factory() as diagnostic:
                print(
                    "DAILY_NATIVE_STAGE_DIAGNOSTIC",
                    calls,
                    seen,
                    [
                        r.status
                        for r in await diagnostic.scalars(
                            select(AgentResearchRunRecord).where(
                                AgentResearchRunRecord.id.in_(cycle.research_run_ids)
                            )
                        )
                    ],
                )
            raise
        async with factory() as db:
            finished = await db.scalar(select(func.clock_timestamp()))
            child = await db.get(AgentResearchRunRecord, target.id)
            assert child.status == "completed", child.status
            hold = await db.scalar(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id == child.id
                )
            )
            assert hold.state == "settled" and hold.settled_usd == child.settled_cost_usd
            proof = await read_terminal_proof(db, run_id=child.id, now=finished)
            assert (
                proof is not None
                and proof.known
                and proof.budget_settled
                and proof.cleanup_confirmed
            )
        if newer_failed_run:
            from nexus.monitoring.reconciliation import _earlier_daily_sec_runs

            # The earlier result came through all native stages. Model an intervening
            # failed Run with no output in this isolated database before reconciliation.
            async with factory.begin() as db:
                older = await db.get(AgentResearchRunRecord, target.id)
                assert older is not None and finished > older.decision_time
                fields = {
                    column.key: getattr(older, column.key)
                    for column in inspect(AgentResearchRunRecord).column_attrs
                }
                fields.update(
                    id=uuid4(),
                    idempotency_key="intervening-failed-source",
                    status="failed",
                    decision_time=finished,
                    created_at=finished,
                    settled_cost_usd=None,
                    input_tokens=None,
                    output_tokens=None,
                )
                newer = AgentResearchRunRecord(**fields)
                db.add(newer)
                await db.flush()
                assert (
                    await db.scalar(select(func.count()).select_from(SecDurableDailyEventReceipt))
                    == 0
                )
                terminal = await db.scalar(
                    select(AgentResearchOutputRecord).where(
                        AgentResearchOutputRecord.run_id == older.id,
                        AgentResearchOutputRecord.role.is_(None),
                        AgentResearchOutputRecord.status == "completed",
                    )
                )
                assert terminal is not None and terminal.intent is not None
                expires = datetime.fromisoformat(terminal.intent["valid_until"])
                scope = {
                    "account_id": pointer.account_id,
                    "instrument_ids": (pointer.instrument_id,),
                    "latest_ids": (newer.id,),
                }
                assert await _earlier_daily_sec_runs(db, now=finished, **scope) == (older,)
                assert not await _earlier_daily_sec_runs(
                    db, now=expires + timedelta(microseconds=1), **scope
                )

        async def reconcile():
            if not competing_event_claim:
                return await run(settings, argparse.Namespace(action="reconcile"))
            # Simulate an ownership check that sees a competing binding after the
            # proposal was selected. The sibling receipt still writes to PG.
            current_scalar = AsyncSession.scalar

            async def with_competing_binding(db, statement, *args, **kwargs):
                columns = getattr(statement, "column_descriptions", ())
                if (
                    len(columns) == 1
                    and columns[0].get("entity") is SecEventResearchBinding
                    and columns[0].get("name") == "id"
                    and event.id in statement.compile().params.values()
                ):
                    return event.id
                return await current_scalar(db, statement, *args, **kwargs)

            with monkeypatch.context() as late_claim:
                late_claim.setattr(AsyncSession, "scalar", with_competing_binding)
                return await run(settings, argparse.Namespace(action="reconcile"))

        await reconcile()
        addressed_event = second_event if competing_event_claim else event
        pending_event = event if competing_event_claim else second_event
        async with factory() as db:
            from nexus.api.durable_sec import _read_notice, read_event_research_status

            read_at = await db.scalar(select(func.clock_timestamp()))
            rows = tuple(await db.scalars(select(SecDurableDailyEventReceipt)))
            if legacy_trigger_id is not None:
                original = await db.get(MonitorTrigger, legacy_trigger_id)
                assert original.status == "pending" and original.research_run_id is None
                assert (
                    await db.scalar(
                        select(MonitorDailyEventReceipt.id).where(
                            MonitorDailyEventReceipt.trigger_id == legacy_trigger_id
                        )
                    )
                    is None
                )
            if resolution in {"addressed", "issue"}:
                assert addressed_event is not None
                assert (
                    len(rows) == 1
                    and rows[0].event_id == addressed_event.id
                    and rows[0].run_id == child.id
                )
                assert (
                    await read_event_research_status(db, addressed_event, read_at)
                    == "addressed_daily"
                )
                if legacy_batch_gap:
                    from nexus.api.auth import VerifiedServiceActor
                    from nexus.api.routes.research import get_research_run

                    response = await get_research_run(
                        child.id,
                        sec_research_view="1",
                        sec_event_id_view="1",
                        daily_monitoring_view="1",
                        actor=VerifiedServiceActor(
                            actor_id="fixture", request_id=uuid4(), key_id="fixture"
                        ),
                        session=db,
                    )
                    payload = json.loads(bytes(response.body))["data"]
                    assert payload["daily_monitoring_gap"] == paper["pending_monitoring_v2_gap"]
                    events = payload["durable_disclosure"]["events"]
                    assert [(item["event_id"], item["research_status"]) for item in events] == [
                        (str(event.id), "addressed_daily")
                    ]
                if newer_failed_run:
                    assert not await db.scalar(
                        select(MonitorCoverageReceipt.id).where(
                            MonitorCoverageReceipt.run_id == child.id
                        )
                    )
            else:
                assert not rows
                assert await read_event_research_status(db, event, read_at) == "no_receipt"
            if second_event is not None:
                assert pending_event is not None
                assert await read_event_research_status(db, pending_event, read_at) == "no_receipt"
                for discovered_event in (event, second_event):
                    notice = await _read_notice(db, discovered_event, read_at)
                    assert notice is not None
                    assert (notice.status, notice.attempt_count, notice.server_result) == (
                        "published",
                        1,
                        "accepted",
                    )
                from nexus.api.auth import VerifiedServiceActor
                from nexus.api.routes.research import get_research_run

                actor = VerifiedServiceActor(
                    actor_id="fixture", request_id=uuid4(), key_id="fixture"
                )
                response = await get_research_run(
                    child.id, daily_sec_review_view="1", actor=actor, session=db
                )
                payload = json.loads(bytes(response.body))["data"]
                reviewed = {item["event_key"]: item for item in payload["daily_sec_reviews"]}
                assert set(reviewed) == {event.event_key, second_event.event_key}
                saved = reviewed[addressed_event.event_key]
                assert (saved["judgment"], saved["receipt_status"]) == ("addressed", "recorded")
                assert datetime.fromisoformat(saved["receipt_at"]) == rows[0].created_at
                pending_review = reviewed[pending_event.event_key]
                assert pending_review["judgment"] == (
                    "addressed" if competing_event_claim else "unresolved"
                )
                assert (pending_review["receipt_status"], pending_review["receipt_at"]) == (
                    "not_recorded",
                    None,
                )
                legacy = await get_research_run(child.id, actor=actor, session=db)
                assert "daily_sec_reviews" not in json.loads(bytes(legacy.body))["data"]
            from nexus.monitoring.durable_sec_daily import freeze_durable_sec_pending

            pending, gap = await freeze_durable_sec_pending(
                db, cycle_id=cycle.cycle_id, instrument_id=pointer.instrument_id, as_of=finished
            )
            if resolution == "issue":
                assert pending is None and gap is not None and gap.pending_count == 1
                assert tuple(x.event_key for x in gap.issues) == (
                    f"sec:{rule.issuer_cik}:0000123456-26-000098",
                )
            elif second_event is not None:
                assert gap is None and pending is not None
                assert pending_event is not None
                assert tuple(x.event_id for x in pending.events) == (pending_event.id,)
            else:
                assert gap is None
                assert (pending is None) is (resolution == "addressed")
            if pending is not None and second_event is None:
                assert tuple(x.event_id for x in pending.events) == (event.id,)
            if late_content:
                before, before_gap = await freeze_durable_sec_pending(
                    db, cycle_id=cycle.cycle_id, instrument_id=pointer.instrument_id, as_of=day
                )
                assert before is None and before_gap is not None
                assert before_gap.model_dump(mode="json") == paper["pending_durable_sec_gap"]
                assert (
                    pending is not None
                    and pending.events[0].content.snapshot_id == late_snapshot_id
                )
                saved = await db.get(type(snapshot), snapshot.id)
                assert saved.revision == snapshot.revision and saved.payload == snapshot.payload
            assert not tuple(await db.scalars(select(MonitorIncrement)))
            assert await db.scalar(select(func.count()).select_from(OutboxEvent)) == notices
            assert await db.scalar(select(func.count()).select_from(SecNotificationClaim)) == claims
        if second_event is not None:
            from nexus.persistence.models.runtime import AuditEvent

            # A later supervisor pass can see the same completed daily run.
            # Keep its original receipt and do not resolve the other event.
            original_receipt_id = rows[0].id
            repeated = await reconcile()
            assert repeated["unverified"] == 0, repeated
            async with factory() as db:
                receipts = tuple(await db.scalars(select(SecDurableDailyEventReceipt)))
                assert [receipt.id for receipt in receipts] == [original_receipt_id]
                assert (
                    await db.scalar(
                        select(func.count())
                        .select_from(AuditEvent)
                        .where(
                            AuditEvent.action == "research.monitor.sec_daily_consumed",
                            AuditEvent.payload["row_id"].astext == str(original_receipt_id),
                        )
                    )
                    == 1
                )
                read_at = await db.scalar(select(func.clock_timestamp()))
                assert pending_event is not None
                assert await read_event_research_status(db, pending_event, read_at) == "no_receipt"
                assert not tuple(await db.scalars(select(MonitorIncrement)))
                assert await db.scalar(select(func.count()).select_from(OutboxEvent)) == notices
                assert (
                    await db.scalar(select(func.count()).select_from(SecNotificationClaim))
                    == claims
                )
        if browser_root:
            from helpers.monitoring_readview_browser import verify_monitoring_browser
            from helpers.paper_api import app

            assert addressed_event is not None and pending_event is not None
            destination = Path(browser_root).resolve() / "sec-daily-receipts"
            destination.mkdir(parents=True, exist_ok=False)
            (destination / "ready.json").write_text(
                json.dumps(
                    {
                        "run_id": str(target.id),
                        "instrument_id": str(pointer.instrument_id),
                        "reviews": list(reviewed.values()),
                        "recorded_event_key": addressed_event.event_key,
                        "unresolved_event_key": pending_event.event_key,
                    }
                )
            )
            application = app(url, now=read_at)
            try:
                with monkeypatch.context() as browser:
                    browser.setattr("nexus.api.routes.research.utc_now", lambda: read_at)
                    await verify_monitoring_browser(
                        application,
                        directory=destination,
                        spec_path="tests/e2e/sec-daily-receipts-live.spec.ts",
                    )
            finally:
                await application.state.session_factory.kw["bind"].dispose()

        stages = ["research", "critique", "synthesis"]
        if late_refresh:
            assert len(waits) == 1
        assert calls == stages * 3
        assert seen == ([] if missing_index or late_content else stages)
        if second_event is None and resolution in {"addressed", "unresolved"}:
            from nexus.ops import monitor_disclosure_refresh

            # Exercise the scheduler against the real committed daily receipt.
            # Stub the expensive producer to detect unnecessary qualification.
            with monkeypatch.context() as scheduled_pass:
                scheduled_pass.setattr(
                    monitor_disclosure_refresh,
                    "_scope",
                    AsyncMock(return_value=(finished, (pointer.instrument_id,))),
                )
                producer = AsyncMock(return_value=None)
                scheduled_pass.setattr(bridge, "prepare_durable_sec_research_batch", producer)
                next_bucket = finished.replace(
                    minute=finished.minute // 5 * 5, second=0, microsecond=0
                ) + timedelta(minutes=5)
                result = await host.prepare_registered_research(
                    settings,
                    account_id=pointer.account_id,
                    calendar_authority_id=CALENDAR_ID,
                    scheduled_at=next_bucket,
                )
                if resolution == "addressed":
                    producer.assert_not_awaited()
                    assert result["items"] == []
                else:
                    producer.assert_awaited_once()
                    assert result["items"] == [
                        {
                            "instrument_id": str(pointer.instrument_id),
                            "rule_id": str(rule.id),
                            "status": "empty",
                            "batch_id": None,
                        }
                    ]
    finally:
        await factory.kw["bind"].dispose()
