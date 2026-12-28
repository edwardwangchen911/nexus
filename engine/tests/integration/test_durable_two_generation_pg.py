"""Two legal past NY sessions use ordinary source, native jobs and exact event receipts."""

import argparse
import asyncio
import json
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from uuid import UUID, uuid4

import httpx
import pytest
from helpers.database_clock import is_fixture_clock_read
from helpers.durable_session_inputs import (
    append_prior_session_daily,
    append_session_fresh_inputs,
    candidate_input_boundary,
)
from helpers.durable_test_clock import DisposableClock
from helpers.mixed_stage import add_mixed_fields
from helpers.paper_batch import CALENDAR_ID
from integration import test_candidate_multistock_path as candidate
from integration import test_monitor_batches_pg as batches
from integration import test_monitor_disclosure_refresh_pg as refresh
from integration import test_monitor_filing_content_pg as filing
from nexus.monitoring import durable_sec_research as bridge
from nexus.monitoring import durable_sec_storage as durable
from nexus.monitoring.auto_increment_policy import enable_scope
from nexus.ops.research_monitor import run
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentModelConfigRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
from nexus.persistence.models.monitoring import (
    MonitorCoverageReceipt,
    MonitorIncrement,
    MonitorMixedEventReceipt,
    MonitorObservationBatch,
    MonitorPlan,
)
from nexus.persistence.models.runtime import Job, OutboxEvent
from nexus.persistence.models.sec_monitor import (
    SecAutoIncrementDayClaim,
    SecDiscoveryEvent,
    SecNotificationClaim,
)
from nexus.persistence.models.sec_research import (
    SecEventConsumptionReceipt,
    SecEventResearchBinding,
)
from nexus.research.durable_sec_index_storage import persist_durable_index_archive
from nexus.settings import AgentRuntimeMode
from pydantic import SecretStr
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "budget_pressure",
    [
        False,
        True,
        "allocator",
        "send_refusal",
        "stage2_refusal",
        "cleanup_unconfirmed",
        "host_handoff",
        "sec_expired_before_material",
        "sec_conflicting_before_material",
        "sec_expired",
        "refrozen_increment_failed",
        "partial_bridge_cutoff",
        "partial_bridge_mixed_batch",
        "sec_refresh_on_dispatch",
        "sec_refresh_unavailable",
        "sec_refresh_slot_guard",
        "sec_refresh_dispatch_fenced",
        "sec_refresh_crosses_cutoff",
        "daily_handoff",
        "daily_handoff_blocked",
        "daily_handoff_capacity",
        "distinct_first_claim",
        "unknown_first_rival",
        "live_first_rival",
    ],
    ids=[
        "two-generations",
        "natural-budget-protection",
        "shared-allocation",
        "send-refusal",
        "stage2-refusal",
        "cleanup-unconfirmed",
        "host-open-handoff",
        "sec-expires-before-material",
        "sec-conflicting-before-material",
        "sec-expires-in-queue",
        "refrozen-increment-failure-readback",
        "partial-bridge-preserves-disjoint-batch",
        "partial-bridge-refuses-mixed-batch",
        "sec-refresh-before-first-claim",
        "sec-refresh-unavailable-no-claim",
        "sec-refresh-respects-slot",
        "sec-refresh-refuses-prior-dispatch",
        "sec-refresh-rolls-back-marker-at-cutoff",
        "bound-event-daily-handoff",
        "bound-event-with-legacy-gap",
        "partition-capacity-fallback",
        "distinct-first-claim",
        "unknown-first-rival",
        "live-first-rival",
    ],
)
async def test_two_ordinary_ny_sessions_complete_native_settlement_and_successor(
    migrated_database_url, monkeypatch, tmp_path, budget_pressure
):
    from helpers import disclosure_observations as reader

    async def forbidden_real_http(*args, **kwargs):
        raise AssertionError("Only controlled local MockTransport is permitted")

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", forbidden_real_http)

    at = datetime(2026, 11, 11, 15, tzinfo=UTC)
    sessions = (datetime(2026, 11, 12, 15, tzinfo=UTC), datetime(2026, 11, 13, 15, tzinfo=UTC))
    partial_bridge = budget_pressure in {"partial_bridge_cutoff", "partial_bridge_mixed_batch"}
    host_handoff = budget_pressure == "host_handoff"
    capacity_handoff = budget_pressure == "daily_handoff_capacity"
    blocked_handoff = budget_pressure == "daily_handoff_blocked" or capacity_handoff
    daily_handoff = budget_pressure == "daily_handoff" or blocked_handoff
    if host_handoff:
        sessions = (sessions[0].replace(hour=14, minute=24),)
    if budget_pressure == "distinct_first_claim":
        sessions = (sessions[0].replace(minute=4, second=50),)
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
        # Identity inserts and their visibility cutoff must use the same database clock.
        with monkeypatch.context() as preparation:
            preparation.setattr(AsyncSession, "scalar", scalar)
            return await normal_prepare(db, settings, **kwargs)

    monkeypatch.setattr(research_request, "prepare_research_request", synchronized_prepare)
    factory, settings, store, captured, pointer = await batches.installed(
        url,
        monkeypatch,
        tmp_path,
        added=1 if blocked_handoff and not capacity_handoff else 2,
        kinds=("disclosure",),
        independent=True,
    )

    factory.kw.setdefault("info", {})["sec_exhibit_store"] = store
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
    try:
        async with factory() as db, db.begin():
            plan = await db.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            source = await db.get(AgentResearchRunRecord, plan.source_run_id)
            assert source.actor_id != "local-single-monitor-sol-v1"
            assert (
                await db.scalar(text("SELECT single_monitor_root_request(:id)"), {"id": source.id})
                is None
            )
            await enable_scope(
                db,
                account_id=pointer.account_id,
                candidate_batch_id=settings.agent_paper_candidate_batch_id,
            )
            legacy_batch_id = None
            if blocked_handoff:
                report = await batches.scan_stock_batch(
                    db,
                    account_id=pointer.account_id,
                    instrument_id=pointer.instrument_id,
                    now=captured["clock"][0],
                )
                assert report["new_triggers"] == (2 if capacity_handoff else 1), report
                legacy_batch_id = UUID(report["batch_id"])
            rule = await durable.enable_rule(db, account_id=pointer.account_id, plan_id=plan.id)
            for day in (*sessions, datetime(2026, 11, 16, 15, tzinfo=UTC)):
                prior = await db.scalar(
                    select(ExchangeCalendarSessionRecord).where(
                        ExchangeCalendarSessionRecord.calendar_authority_id == CALENDAR_ID,
                        ExchangeCalendarSessionRecord.session == day.date(),
                    )
                )
                if day == sessions[0]:
                    assert prior is not None and prior.created_at <= at
                    assert prior.market_open_at == day.replace(hour=14, minute=30, second=0)
                    assert prior.market_close_at == day.replace(hour=21, minute=0, second=0)
                    continue
                assert prior is None, day
                db.add(
                    ExchangeCalendarSessionRecord(
                        calendar_authority_id=CALENDAR_ID,
                        session=day.date(),
                        decision_at=day.replace(hour=21),
                        market_open_at=day.replace(hour=14, minute=30),
                        market_close_at=day.replace(hour=21),
                    )
                )
        settings = settings.model_copy(
            update={
                "agent_paper_formal_model_config_id": source.model_config_id,
                "agent_runtime_mode": AgentRuntimeMode.RESPONSES,
                "openai_api_key": SecretStr("sk-proj-" + "synthetic-only" * 5),
                "openai_extraction_model": "gpt-6.1-sol",
                "openai_reasoning_model": "gpt-6.1-sol",
                "agent_paper_cycle_enabled": True,
                "agent_daily_budget_usd": Decimal("13"),
            }
        )
        from integration.test_sol_native_stage_pg import install_sol_http
        from integration.test_sol_profile_pg import current_record, register
        from nexus.monitoring.disclosure_contracts import disclosure_from_inputs

        baseline_states = []
        install_errors = []
        admission_errors = []
        from nexus.monitoring import mixed_admission

        async def row_ids():
            async with factory() as db:
                return {
                    label: set(await db.scalars(select(column)))
                    for label, column in (
                        ("run", AgentResearchRunRecord.id),
                        ("job", Job.id),
                        ("budget", AgentDailyBudgetReservationRecord.id),
                        ("increment", MonitorIncrement.id),
                        ("day_claim", SecAutoIncrementDayClaim.run_id),
                        ("notice", OutboxEvent.id),
                    )
                }

        normal_admit = mixed_admission.admit_batch

        async def capture_admission(*args, **kwargs):
            try:
                return await normal_admit(*args, **kwargs)
            except ValueError as error:
                import re
                import traceback

                code = str(error)
                admission_errors.append(
                    dict(
                        code=code
                        if re.fullmatch(r"[A-Z0-9_]+", code)
                        else "UNCLASSIFIED_VALUE_ERROR",
                        frames=[
                            f"{f.filename}:{f.lineno}"
                            for f in traceback.extract_tb(error.__traceback__)
                        ],
                    )
                )
                raise

        monkeypatch.setattr(mixed_admission, "admit_batch", capture_admission)
        from nexus.monitoring import disclosure_installation

        normal_disclosure_install = disclosure_installation._install_mixed_or_legacy_disclosure

        async def capture_install(*args, **kwargs):
            try:
                return await normal_disclosure_install(*args, **kwargs)
            except ValueError as error:
                install_errors.append(str(error))
                raise

        monkeypatch.setattr(
            disclosure_installation, "_install_mixed_or_legacy_disclosure", capture_install
        )

        def model_response(body, payload):
            for role in body.get("roles", ()):
                role["vote"] = "support"
            add_mixed_fields(body, payload)
            if daily_handoff and payload["stage"] == "research":
                for role in body["roles"]:
                    for item in (role.get("mixed_event_proposal") or {}).get("items", ()):
                        item["status"] = "unresolved"
            context = disclosure_from_inputs(payload["frozen_inputs"])
            baseline = context.get("baseline") if isinstance(context, dict) else None
            baseline_states.append((payload["stage"], context))
            reference = next(
                row["index"]
                for row in payload["evidence"]
                if row["source"] == "nexus_monitor_increment_v2"
            )
            if payload["stage"] == "research":
                for row in body["roles"]:
                    row["disclosure_proposal"] = None
                    if row["role"] == "market_state" and baseline is not None:
                        row["disclosure_proposal"] = dict(
                            condition=dict(
                                signal="sec.issuer_disclosure_added",
                                operator="exists_new",
                                threshold=True,
                                unit="filing",
                                purpose="review",
                                source="sec",
                                forms=["8-K", "8-K/A"],
                                max_age_seconds=300,
                                time_authority="frozen_index_vs_local_receipt",
                            ),
                            baseline_hash=baseline["snapshot_hash"],
                            rationale="Review each frozen original and the current thesis.",
                            citations=[reference],
                            review_due_at=(day + timedelta(days=1)).isoformat(),
                            valid_until=(day + timedelta(days=2)).isoformat(),
                        )
            elif payload["stage"] == "critique":
                for row in body["roles"]:
                    row["disclosure_review"] = (
                        None
                        if payload.get("disclosure_proposal") is None
                        else dict(
                            proposal_hash=payload["disclosure_proposal"]["content_hash"],
                            decision="accepted",
                            rationale="Review exact baseline, source and time.",
                            citations=[reference],
                        )
                    )
            else:
                body["disclosure_adoption_hash"] = (
                    payload["disclosure_proposal"]["content_hash"]
                    if payload.get("disclosure_proposal") is not None
                    else None
                )

        calls, clients = install_sol_http(
            monkeypatch,
            store,
            model_response=model_response,
            fail_stream_close=budget_pressure == "cleanup_unconfirmed",
        )
        normal_mock = httpx.MockTransport.handle_async_request

        async def synthetic_headers(self, request):
            if request.url.host in {"www.sec.gov", "data.sec.gov"}:
                return await normal_mock(self, request)
            trace = request.extensions.get("trace")
            assert trace is not None, "Active SEC request must have a send fence"
            await trace("http11.send_request_headers.started", {})
            await trace("http11.send_request_headers.complete", {})
            if budget_pressure == "unknown_first_rival":
                calls.append("research")
                raise httpx.ReadTimeout("controlled timeout after request headers")
            return await normal_mock(self, request)

        if not host_handoff:
            monkeypatch.setattr(httpx.MockTransport, "handle_async_request", synthetic_headers)
        directory = (tmp_path / "baseline/directory.json").read_bytes()
        entries = []
        run_ids = []
        plan_ids = [plan.id]
        event_ids = []
        for index, day in enumerate(sessions):
            monkeypatch.setattr(candidate, "AT", day)
            captured["clock"][0] = day
            async with factory() as db, db.begin():
                await controller.set(db, day, running=False)
            price = await current_record(factory)
            model_id = await register(factory, price)
            settings = settings.model_copy(update={"agent_paper_formal_model_config_id": model_id})
            if index:
                async with factory() as historical:
                    prior_run = await historical.get(AgentResearchRunRecord, run_ids[-1])
                    original_model = await historical.get(
                        AgentModelConfigRecord, prior_run.model_config_id
                    )
                    assert original_model.pricing_expires_at <= controller.now()
                    assert prior_run.model_config_id != model_id
                    assert (
                        prior_run.status == "completed"
                        and prior_run.settled_cost_usd == Decimal("0.0897")
                    )
            if not host_handoff:
                await append_session_fresh_inputs(
                    factory, pointer.instrument_id, controller.now(), decision_session=day.date()
                )
                boundary_before = await candidate_input_boundary(
                    factory, settings, pointer.instrument_id, controller.now(), CALENDAR_ID
                )
                if index:
                    assert boundary_before == dict(
                        candidate_count=0,
                        prior_session=sessions[0].date(),
                        daily_authorities=0,
                        quote_present=True,
                        same_quote=False,
                    ), boundary_before
                    await append_prior_session_daily(
                        factory,
                        monkeypatch,
                        pointer.instrument_id,
                        boundary_before["prior_session"],
                    )
                    boundary_after = await candidate_input_boundary(
                        factory, settings, pointer.instrument_id, controller.now(), CALENDAR_ID
                    )
                    assert boundary_after == dict(
                        candidate_count=1,
                        prior_session=sessions[0].date(),
                        daily_authorities=1,
                        quote_present=True,
                        same_quote=True,
                    ), boundary_after
                    print(
                        "E2_CURRENT_INPUT_BOUNDARY="
                        + json.dumps(
                            dict(before=boundary_before, after=boundary_after), default=str
                        ),
                        flush=True,
                    )
                else:
                    assert (
                        boundary_before["candidate_count"] == 1 and boundary_before["same_quote"]
                    ), boundary_before
            accepted = controller.now()
            entry = dict(
                accession_number=f"0000123456-26-00009{index + 1}",
                form="8-K",
                accepted_at=accepted.isoformat(),
                filed_at=accepted.replace(hour=0, minute=0, second=0, microsecond=0).isoformat(),
                primary_document=f"event-{index + 1}.htm",
            )
            entries.append(entry)
            if budget_pressure == "sec_conflicting_before_material":
                entries.append(
                    {
                        **entry,
                        "accession_number": "0000123456-26-000099",
                        "primary_document": "second-event.htm",
                    }
                )
            document = json.loads((tmp_path / "baseline/AAPL-submissions.json").read_bytes())
            document["filings"]["recent"] = {
                "accessionNumber": [x["accession_number"] for x in entries],
                "form": [x["form"] for x in entries],
                "acceptanceDateTime": [x["accepted_at"] for x in entries],
                "filingDate": [x["filed_at"][:10] for x in entries],
                "primaryDocument": [x["primary_document"] for x in entries],
            }
            raw = json.dumps(document).encode()
            received = controller.now()

            def receipt(body, url):
                return json.dumps(
                    dict(
                        source_url=url,
                        received_at=received.isoformat(),
                        sha256=sha256(body).hexdigest(),
                        byte_length=len(body),
                        http_status=200,
                    )
                ).encode()

            async def save_capture(db, submissions):
                stored, _ = await persist_durable_index_archive(
                    db,
                    store,
                    identity_snapshot_id=rule.identity_snapshot_id,
                    directory=(
                        directory,
                        receipt(
                            directory, "https://www.sec.gov/files/company_tickers_exchange.json"
                        ),
                    ),
                    submissions=(
                        submissions,
                        receipt(
                            submissions,
                            f"https://data.sec.gov/submissions/CIK{rule.issuer_cik}.json",
                        ),
                    ),
                    now=controller.now(),
                )
                return stored

            async def record_rival_event(scheduled):
                rival = {
                    **entry,
                    "accession_number": "0000123456-26-000098",
                    "accepted_at": (scheduled - timedelta(seconds=1)).isoformat(),
                    "primary_document": "rival-event.htm",
                }
                repeated = json.loads(raw)
                for field, key in (
                    ("accessionNumber", "accession_number"),
                    ("form", "form"),
                    ("acceptanceDateTime", "accepted_at"),
                    ("filingDate", "filed_at"),
                    ("primaryDocument", "primary_document"),
                ):
                    repeated["filings"]["recent"][field].append(
                        rival[key][:10] if field == "filingDate" else rival[key]
                    )
                async with factory.begin() as db:
                    rival_index = await save_capture(db, json.dumps(repeated).encode())
                async with factory.begin() as db:
                    check = await durable.record_discovery(
                        db,
                        account_id=pointer.account_id,
                        rule_id=rule.id,
                        capture_id=rival_index.id,
                        scheduled_at=scheduled,
                    )
                    assert check.result == "true", check.reason
                    event = await db.scalar(
                        select(SecDiscoveryEvent).where(
                            SecDiscoveryEvent.event_key
                            == f"sec:{rule.issuer_cik}:{rival['accession_number']}"
                        )
                    )
                    assert event is not None
                    return rival_index.id, event

            async def prepare_rival_batch(scheduled):
                rival_index_id, rival_event = await record_rival_event(scheduled)
                async with factory.begin() as db:
                    rival_batch = await bridge.prepare_durable_sec_research_batch(
                        db, account_id=pointer.account_id, rule_id=rule.id
                    )
                    assert rival_batch is not None and rival_batch.id != batch.id
                    rival_binding = await db.scalar(
                        select(SecEventResearchBinding).where(
                            SecEventResearchBinding.batch_id == rival_batch.id,
                            SecEventResearchBinding.event_id == rival_event.id,
                        )
                    )
                    assert rival_binding is not None and rival_binding.plan_id == plan_ids[-1]
                monkeypatch.setattr(filing, "AT", controller.now() - timedelta(seconds=8))
                await run(
                    settings,
                    argparse.Namespace(
                        action="import-content",
                        index_snapshot_id=rival_index_id,
                        accession=rival_event.entry["accession_number"],
                        archive_dir=filing.archive(tmp_path / "rival-event", rival_event.entry),
                    ),
                )
                materials = await run(
                    settings, argparse.Namespace(action="prepare-batch", batch_id=rival_batch.id)
                )
                assert materials["status"] == "prepared", materials
                return rival_batch, rival_event, materials

            async with factory() as db, db.begin():
                capture = await save_capture(db, raw)
            async with factory() as db, db.begin():
                check = await durable.record_discovery(
                    db,
                    account_id=pointer.account_id,
                    rule_id=rule.id,
                    capture_id=capture.id,
                    scheduled_at=day.replace(minute=day.minute // 5 * 5, second=0, microsecond=0),
                )
                assert check.result == "true", check.reason
                event = await db.scalar(
                    select(SecDiscoveryEvent).where(
                        SecDiscoveryEvent.event_key
                        == f"sec:{rule.issuer_cik}:{entry['accession_number']}"
                    )
                )
                event_ids.append(event.id)
                notices = await db.scalar(select(func.count()).select_from(OutboxEvent))
                claims = await db.scalar(select(func.count()).select_from(SecNotificationClaim))
            scheduled_batch_id = None
            if budget_pressure is False:
                from nexus.monitoring.durable_sec_host import prepare_registered_research

                assert event.first_seen_at >= check.scheduled_at
                if index:
                    async with factory() as db:
                        assert (
                            await db.scalar(
                                select(SecEventConsumptionReceipt.id).where(
                                    SecEventConsumptionReceipt.event_id == event_ids[index - 1]
                                )
                            )
                            is not None
                        )
                scheduled = await prepare_registered_research(
                    settings,
                    account_id=pointer.account_id,
                    calendar_authority_id=CALENDAR_ID,
                    scheduled_at=check.scheduled_at,
                )
                if index:
                    (item,) = scheduled["items"]
                    assert item["status"] == "sealed", scheduled
                    scheduled_batch_id = UUID(item["batch_id"])
                else:
                    assert scheduled["items"] == []
            if not partial_bridge:
                async with factory() as db, db.begin():
                    if scheduled_batch_id is None:
                        batch = await bridge.prepare_durable_sec_research_batch(
                            db, account_id=pointer.account_id, rule_id=rule.id
                        )
                    else:
                        batch = await db.get(MonitorObservationBatch, scheduled_batch_id)
                    assert batch is not None
                    binding = await db.scalar(
                        select(SecEventResearchBinding).where(
                            SecEventResearchBinding.batch_id == batch.id,
                            SecEventResearchBinding.event_id == event.id,
                        )
                    )
                    assert binding.event_id == event.id and binding.plan_id == plan_ids[-1]
            if partial_bridge:
                from nexus.monitoring import durable_sec_host
                from nexus.monitoring.durable_sec_contracts import SecRefreshProof
                from nexus.monitoring.durable_sec_refreeze import require_current_batch
                from nexus.ops import monitor_disclosure_refresh

                original_recent = document["filings"]["recent"]
                cutoff = (received + timedelta(minutes=5)).replace(second=0, microsecond=0)
                received = cutoff + timedelta(seconds=1)
                next_accession = "0000123456-26-000099"
                new_recent = {
                    "accessionNumber": [next_accession],
                    "form": [entry["form"]],
                    "acceptanceDateTime": [cutoff.isoformat()],
                    "filingDate": [cutoff.date().isoformat()],
                    "primaryDocument": ["second-event.htm"],
                }
                combined_recent = {
                    name: original_recent[name] + values for name, values in new_recent.items()
                }
                mixed_existing = budget_pressure == "partial_bridge_mixed_batch"
                document["filings"]["recent"] = combined_recent if mixed_existing else new_recent
                async with factory.begin() as db:
                    await controller.set(db, received, running=False, refresh_defaults=True)
                    latest = await save_capture(db, json.dumps(document).encode())
                async with factory.begin() as db:
                    checked = await durable.record_discovery(
                        db,
                        account_id=pointer.account_id,
                        rule_id=rule.id,
                        capture_id=latest.id,
                        scheduled_at=cutoff,
                    )
                    assert checked.result == "true", checked.reason
                    new_event_id = await db.scalar(
                        select(SecDiscoveryEvent.id).where(
                            SecDiscoveryEvent.event_key == f"sec:{rule.issuer_cik}:{next_accession}"
                        )
                    )
                    assert new_event_id is not None
                    existing = await bridge.prepare_durable_sec_research_batch(
                        db, account_id=pointer.account_id, rule_id=rule.id
                    )
                    assert existing is not None

                async def members(db, batch_id):
                    return set(
                        await db.scalars(
                            select(SecEventResearchBinding.event_id).where(
                                SecEventResearchBinding.batch_id == batch_id
                            )
                        )
                    )

                async def collect_saved_capture(*args, **kwargs):
                    assert kwargs["identity_snapshot_id"] == rule.identity_snapshot_id
                    async with factory.begin() as db:
                        saved = await save_capture(db, json.dumps(document).encode())
                    return {"snapshot_id": str(saved.id), "provider_requests": 0}

                # Replace the network with saved SEC-format bytes. Use real database
                # transactions for the claim, receipt, exact proof readback, and bridge.
                document["filings"]["recent"] = combined_recent
                received += timedelta(minutes=1)
                async with factory.begin() as db:
                    await controller.set(db, received, running=False, refresh_defaults=True)
                monkeypatch.setattr(
                    "nexus.ops.durable_sec_index_local.collect_durable_index", collect_saved_capture
                )
                for module in (durable_sec_host, monitor_disclosure_refresh):
                    monkeypatch.setattr(module, "configured_exhibit_store", lambda _: store)
                monitored = settings.model_copy(
                    update={"object_store_endpoint": "http://127.0.0.1:9000"}
                )
                refreshed = await monitor_disclosure_refresh.refresh_disclosure_observations(
                    monitored,
                    account_id=pointer.account_id,
                    calendar_authority_id=CALENDAR_ID,
                    scheduled_at=cutoff,
                    environment={"SEC_CONTACT": "Nexus Integration test@example.com"},
                    repo_root=tmp_path,
                    only_instrument=pointer.instrument_id,
                )
                assert refreshed["status"] == "refreshed", refreshed
                (item,) = refreshed["items"]
                assert item["instrument_id"] == str(pointer.instrument_id)
                proof = SecRefreshProof(
                    pointer.instrument_id,
                    UUID(item["operation_id"]),
                    UUID(item["receipt_id"]),
                    UUID(item["snapshot_id"]),
                    item["snapshot_hash"],
                )

                async def prepare_confirmed():
                    return await durable_sec_host.prepare_registered_research(
                        monitored,
                        account_id=pointer.account_id,
                        calendar_authority_id=CALENDAR_ID,
                        scheduled_at=cutoff,
                        confirmed_refreshes=(proof,),
                    )

                original_counts = await row_ids()
                prepared = await prepare_confirmed()
                (item,) = prepared["items"]
                if mixed_existing:
                    assert item["reason"] == "DURABLE_SEC_PENDING_EVENTS_DEFERRED", prepared
                else:
                    assert item["status"] == "sealed", prepared
                    earlier_id = UUID(item["batch_id"])
                    assert earlier_id != existing.id
                    async with factory() as db:
                        assert await members(db, earlier_id) == {event.id}
                assert await prepare_confirmed() == prepared
                async with factory() as db:
                    await require_current_batch(db, existing.id)
                    expected = {event.id, new_event_id} if mixed_existing else {new_event_id}
                    assert await members(db, existing.id) == expected
                assert await row_ids() == original_counts
                return
            if budget_pressure == "refrozen_increment_failed":
                from nexus.monitoring.durable_sec_refreeze import require_current_batch
                from nexus.persistence.models.sec_refreeze import SecResearchBatchSupersession

                original_batch = batch.id
                received = (received + timedelta(minutes=5)).replace(second=0, microsecond=0)
                next_entry = dict(
                    entry,
                    accession_number="0000123456-26-000099",
                    accepted_at=received.isoformat(),
                    primary_document="second-event.htm",
                )
                recent = document["filings"]["recent"]
                recent["accessionNumber"].append(next_entry["accession_number"])
                recent["form"].append(next_entry["form"])
                recent["acceptanceDateTime"].append(next_entry["accepted_at"])
                recent["filingDate"].append(next_entry["filed_at"][:10])
                recent["primaryDocument"].append(next_entry["primary_document"])
                async with factory.begin() as db:
                    await controller.set(db, received, running=False, refresh_defaults=True)
                    capture = await save_capture(db, json.dumps(document).encode())
                await append_session_fresh_inputs(
                    factory, pointer.instrument_id, received, decision_session=day.date()
                )
                async with factory.begin() as db:
                    checked = await durable.record_discovery(
                        db,
                        account_id=pointer.account_id,
                        rule_id=rule.id,
                        capture_id=capture.id,
                        scheduled_at=received.replace(minute=received.minute // 5 * 5),
                    )
                    assert checked.result == "true", checked.reason
                    cutoff = received.replace(minute=received.minute // 5 * 5)
                    original_counts = await row_ids()
                    with pytest.raises(ValueError, match="DURABLE_SEC_RESEARCH_EVIDENCE_INVALID"):
                        await bridge.prepare_durable_sec_research_batch(
                            db,
                            account_id=pointer.account_id,
                            rule_id=rule.id,
                            partial_refresh=(cutoff, uuid4()),
                        )
                    earlier = await bridge.prepare_durable_sec_research_batch(
                        db,
                        account_id=pointer.account_id,
                        rule_id=rule.id,
                        partial_refresh=(cutoff, capture.id),
                    )
                    assert earlier is not None and earlier.id == original_batch
                    members = tuple(
                        await db.scalars(
                            select(SecEventResearchBinding.event_id).where(
                                SecEventResearchBinding.batch_id == earlier.id
                            )
                        )
                    )
                    assert members == (event.id,)
                    assert await row_ids() == original_counts
                    batch = await bridge.prepare_durable_sec_research_batch(
                        db, account_id=pointer.account_id, rule_id=rule.id
                    )
                    assert batch is not None and batch.id != original_batch
                    transition_at = await db.scalar(
                        select(SecResearchBatchSupersession.created_at).where(
                            SecResearchBatchSupersession.old_batch_id == original_batch,
                            SecResearchBatchSupersession.new_batch_id == batch.id,
                        )
                    )
                    assert transition_at is not None
                    with pytest.raises(ValueError, match="DURABLE_SEC_RESEARCH_BATCH_SUPERSEDED"):
                        await require_current_batch(db, original_batch)
                    assert (
                        await db.scalar(select(func.count()).select_from(OutboxEvent))
                        == notices + 1
                    )
                monkeypatch.setattr(filing, "AT", controller.now() - timedelta(seconds=8))
                await run(
                    settings,
                    argparse.Namespace(
                        action="import-content",
                        index_snapshot_id=capture.id,
                        accession=next_entry["accession_number"],
                        archive_dir=filing.archive(tmp_path / "second-event", next_entry),
                    ),
                )
            monkeypatch.setattr(filing, "AT", controller.now() - timedelta(seconds=8))
            await run(
                settings,
                argparse.Namespace(
                    action="import-content",
                    index_snapshot_id=capture.id,
                    accession=entry["accession_number"],
                    archive_dir=filing.archive(tmp_path / f"event-{index}", event.entry),
                ),
            )
            if budget_pressure in {
                "sec_expired_before_material",
                "sec_conflicting_before_material",
            }:
                from nexus.ops import monitor_batch_prepare as preparation
                from nexus.ops.monitor_dispatch import dispatch_configured_once
                from nexus.persistence.models.monitoring import MonitorTrigger
                from nexus.persistence.models.runtime import AuditEvent

                conflicting = budget_pressure == "sec_conflicting_before_material"
                if conflicting:
                    assert len(batch.trigger_ids) == 2
                    received += timedelta(seconds=1)
                    async with factory.begin() as db:
                        await controller.set(db, received, running=False, refresh_defaults=True)
                        later = await db.get(MonitorTrigger, UUID(batch.trigger_ids[1]))
                        assert later is not None
                        altered = json.loads(raw)
                        recent = altered["filings"]["recent"]
                        changed = recent["accessionNumber"].index(later.event_key.rsplit(":", 1)[1])
                        recent["primaryDocument"][changed] = "different.htm"
                        await save_capture(db, json.dumps(altered).encode())
                expired_at = received + timedelta(seconds=301)
                async with factory.begin() as db:
                    await controller.set(db, expired_at, running=False, refresh_defaults=True)
                    jobs = await db.scalar(select(func.count()).select_from(Job))
                options = dict(
                    trigger_id=UUID(batch.trigger_ids[0]),
                    calendar_authority_id=CALENDAR_ID,
                    repo_root=tmp_path,
                    prepare_materials_only=True,
                )
                declined = await dispatch_configured_once(settings, **options)
                assert declined["status"] == "blocked", declined
                assert declined["provider_requests"] == declined["model_requests"] == 0
                if conflicting:
                    assert declined["reason"] == "MONITOR_PREPARATION_INELIGIBLE"
                    assert declined["preparation_phase"] == "material_before_collection"
                    assert declined["preparation_failure_code"] == (
                        "DURABLE_SEC_RESEARCH_EVIDENCE_INVALID"
                    )
                    assert "deferred_before_collection" not in declined
                    async with factory.begin() as db:
                        assert (
                            await preparation.inspect_batch_preparation(db, batch.id) == "blocked"
                        )
                        assert await db.scalar(select(func.count()).select_from(Job)) == jobs
                    return
                assert declined["reason"] == "DURABLE_SEC_CURRENT_CAPTURE_EXPIRED", declined
                assert "deferred_before_collection" not in declined
                assert (await dispatch_configured_once(settings, **options))["status"] == "checked"
                async with factory.begin() as db:
                    assert await preparation.inspect_batch_preparation(db, batch.id) == "pending"
                    received = expired_at + timedelta(minutes=5)
                    await controller.set(db, received, running=False, refresh_defaults=True)
                async with factory.begin() as db:
                    latest = await save_capture(db, raw)
                    checked = await durable.record_discovery(
                        db,
                        account_id=pointer.account_id,
                        rule_id=rule.id,
                        capture_id=latest.id,
                        scheduled_at=received.replace(minute=received.minute // 5 * 5, second=0),
                    )
                    assert checked.result != "true"

                async def account_unavailable(*args, **kwargs):
                    raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")

                with monkeypatch.context() as hold:
                    hold.setattr(
                        preparation, "require_manual_account_available", account_unavailable
                    )
                    blocked = await dispatch_configured_once(settings, **options)
                assert blocked["status"] == "blocked"
                assert blocked["reason"] == "MONITOR_ACCOUNT_WAIT_AFTER_SEC_EXPIRY"
                assert "deferred_before_collection" not in blocked
                assert blocked["provider_requests"] == blocked["model_requests"] == 0
                async with factory.begin() as db:
                    assert await preparation.inspect_batch_preparation(db, batch.id) == "pending"
                    next_bucket = (received + timedelta(minutes=5)).replace(second=0, microsecond=0)
                    await controller.set(db, next_bucket, running=False, refresh_defaults=True)
                prepared = await dispatch_configured_once(settings, **options)
                assert prepared["status"] == "prepared", prepared
                assert prepared["provider_requests"] == prepared["model_requests"] == 0
                async with factory() as db:
                    assert await db.scalar(select(func.count()).select_from(Job)) == jobs
                    assert await db.scalar(select(func.count()).select_from(OutboxEvent)) == notices
                    assert (
                        await db.scalar(select(func.count()).select_from(SecNotificationClaim))
                        == claims
                    )
                    assert not await db.scalar(
                        select(AuditEvent.id).where(
                            AuditEvent.action == preparation.CLAIM,
                            AuditEvent.payload["batch_id"].astext == str(batch.id),
                        )
                    )
                    assert not await db.scalar(
                        select(MonitorIncrement.id).where(MonitorIncrement.batch_id == batch.id)
                    )
                return
            material = await run(
                settings, argparse.Namespace(action="prepare-batch", batch_id=batch.id)
            )
            assert material["status"] == "prepared", material
            if budget_pressure == "distinct_first_claim":
                original_as_of = controller.now()
                received = received.replace(minute=5, second=0, microsecond=0)
                monkeypatch.setattr(candidate, "AT", received)
                captured["clock"][0] = received
                async with factory.begin() as db:
                    await controller.set(db, received, running=False, refresh_defaults=True)
                await append_session_fresh_inputs(
                    factory, pointer.instrument_id, controller.now(), decision_session=day.date()
                )
                rival_batch, _, materials = await prepare_rival_batch(received)
                assert len(set(rival_batch.trigger_ids)) == 2
                from nexus.monitoring.durable_sec_refreeze import require_current_batch

                async with factory.begin() as db:
                    with pytest.raises(ValueError, match="DURABLE_SEC_RESEARCH_BATCH_SUPERSEDED"):
                        await require_current_batch(db, batch.id)
                    await require_current_batch(db, rival_batch.id)

                def admission_args(batch_id, snapshot_id):
                    return argparse.Namespace(
                        action="admit-batch",
                        batch_id=batch_id,
                        materials_snapshot_id=UUID(snapshot_id),
                        calendar_authority_id=CALENDAR_ID,
                    )

                before = await row_ids()
                assert not before["day_claim"] and not calls
                first_args = admission_args(batch.id, material["snapshot_id"])
                second_args = admission_args(rival_batch.id, materials["snapshot_id"])
                superseded, admitted = await asyncio.gather(
                    run(settings, first_args), run(settings, second_args)
                )
                assert superseded["status"] == "blocked", (superseded, admission_errors)
                assert admitted["status"] == "admitted", (admitted, admission_errors)
                assert not calls
                after = await row_ids()
                assert all(before[key] <= rows for key, rows in after.items())
                assert {key: len(rows - before[key]) for key, rows in after.items()} == {
                    "run": 1,
                    "job": 1,
                    "budget": 1,
                    "increment": 1,
                    "day_claim": 1,
                    "notice": 0,
                }
                winning_id = UUID(admitted["run_id"])
                assert after["day_claim"] == {winning_id}
                async with factory() as db:
                    (owner,) = tuple(await db.scalars(select(SecAutoIncrementDayClaim)))
                    assert owner.session_date == day.date() and owner.run_id == winning_id
                from nexus.api.research_disclosure_monitoring import read_disclosure_monitoring_view

                async with factory() as db:
                    source_run = await db.get(AgentResearchRunRecord, plan.source_run_id)
                    current_view = await read_disclosure_monitoring_view(
                        db, source_run, now=controller.now()
                    )
                    earlier_view = await read_disclosure_monitoring_view(
                        db, source_run, now=original_as_of
                    )
                actual = (
                    superseded.get("error_code"),
                    current_view.trigger_count,
                    len({trigger.event_key for trigger in current_view.triggers}),
                    earlier_view.trigger_count,
                )
                assert actual == ("DURABLE_SEC_RESEARCH_BATCH_SUPERSEDED", 2, 2, 1), (
                    actual,
                    admission_errors,
                )
                assert all(
                    item.batch_id == rival_batch.id and item.run_id == winning_id
                    for item in current_view.triggers
                )
                assert earlier_view.triggers[0].batch_id == batch.id
                return
            if host_handoff:
                from helpers.durable_host_open import verify_open_handoff

                await verify_open_handoff(
                    monkeypatch,
                    tmp_path,
                    factory,
                    settings,
                    store,
                    captured,
                    pointer,
                    controller,
                    rule,
                    batch.id,
                    UUID(material["snapshot_id"]),
                    directory,
                    raw,
                    calls,
                )
                return
            if index:
                # These two sessions predate the migration installed in this database.
                # The historical tariff binding still rejects an expired price, even
                # though the current admission check treats its age as informational.
                decision_at = controller.now()
                async with factory() as db:
                    pricing = (
                        await db.execute(
                            text("""
                                SELECT public.nexus_sol_price_policy_cutover(),
                                       public.nexus_sol_paid_price_status(:model,:at,NULL),
                                       public.nexus_sol_frozen_price_valid(:model,:at,:at),
                                       public.nexus_sol_frozen_price_valid(
                                           :model,:at,public.nexus_sol_price_policy_cutover()
                                       )
                                """),
                            {"model": original_model.id, "at": decision_at},
                        )
                    ).one()
                cutover_at, admission_price_status, historical_valid, current_valid = pricing
                assert decision_at < cutover_at
                assert (admission_price_status, historical_valid, current_valid) == (
                    "ok",
                    False,
                    True,
                )

                async def row_counts():
                    async with factory() as counts_db:
                        return tuple(
                            [
                                await counts_db.scalar(select(func.count()).select_from(model))
                                for model in (
                                    AgentResearchRunRecord,
                                    Job,
                                    AgentDailyBudgetReservationRecord,
                                    MonitorIncrement,
                                )
                            ]
                        )

                before_expired = await row_counts()
                before_expired_calls = list(calls)
                with pytest.raises(DBAPIError, match="ROUTINE_BUDGET_CREDIT_UNPROVEN"):
                    await run(
                        settings.model_copy(
                            update={"agent_paper_formal_model_config_id": original_model.id}
                        ),
                        argparse.Namespace(
                            action="admit-batch",
                            batch_id=batch.id,
                            materials_snapshot_id=UUID(material["snapshot_id"]),
                            calendar_authority_id=CALENDAR_ID,
                        ),
                    )
                assert await row_counts() == before_expired
                assert calls == before_expired_calls
            if budget_pressure is True:
                # Two unrelated original reservations occupy this UTC day. They
                # never receive a route or transport; the isolated ledger is real.
                async with factory.begin() as db:
                    base = {
                        column.name: getattr(source, column.name)
                        for column in source.__table__.columns
                    }
                    model = await db.get(AgentModelConfigRecord, model_id)
                    other_members = await db.scalar(
                        text(
                            "SELECT candidate_instrument_ids FROM agent_paper_candidate_batches "
                            "WHERE id=:id"
                        ),
                        {"id": settings.agent_paper_candidate_batch_id},
                    )
                    other_instrument = next(i for i in other_members if i != pointer.instrument_id)
                    for _ in range(2):
                        identity = uuid4()
                        db.add(
                            AgentResearchRunRecord(
                                **(
                                    base
                                    | dict(
                                        id=identity,
                                        actor_id="unrelated-budget-fixture",
                                        instrument_id=other_instrument,
                                        idempotency_key=str(identity),
                                        input_hash=identity.hex * 2,
                                        decision_time=controller.now(),
                                        created_at=controller.now(),
                                        status="prepared",
                                        model_config_id=model.id,
                                        model_hash=model.config_hash,
                                        pricing_version=model.version,
                                        reserved_cost_usd=model.worst_case_cost_usd,
                                        settled_cost_usd=None,
                                        input_tokens=None,
                                        output_tokens=None,
                                    )
                                )
                            )
                        )
                        await db.flush()
                        db.add(
                            AgentDailyBudgetReservationRecord(
                                run_id=identity,
                                business_date=day.date(),
                                state="reserved",
                                reserved_usd=model.worst_case_cost_usd,
                                settled_usd=None,
                                pricing_version=model.version,
                            )
                        )
                assert calls == []
            admission = argparse.Namespace(
                action="admit-batch",
                batch_id=batch.id,
                materials_snapshot_id=UUID(material["snapshot_id"]),
                calendar_authority_id=CALENDAR_ID,
            )
            if budget_pressure is False and index == 0:
                before = await row_ids()
                assert not before["day_claim"]
                admitted, duplicate = await asyncio.gather(
                    run(settings, admission), run(settings, admission)
                )
                assert admitted == duplicate
                assert admitted["model_requests"] == admitted["provider_requests"] == 0
                after = await row_ids()
                assert all(before[label] <= values for label, values in after.items())
                assert {label: len(values - before[label]) for label, values in after.items()} == {
                    "run": 1,
                    "job": 1,
                    "budget": 1,
                    "increment": 1,
                    "day_claim": 1,
                    "notice": 0,
                }
                assert after["day_claim"] == {UUID(admitted["run_id"])}
            else:
                admitted = await run(settings, admission)
            if budget_pressure is True:
                assert admitted["status"] == "blocked", admitted
                assert admitted["reason"] == "MONITOR_BUDGET_UNAVAILABLE", dict(
                    result=admitted, errors=admission_errors
                )
                assert calls == []
                async with factory() as db:
                    assert await db.scalar(select(func.count()).select_from(MonitorIncrement)) == 0
                return
            assert admitted["status"] == "admitted", json.dumps(
                dict(result=admitted, errors=admission_errors), default=str
            )
            if budget_pressure == "allocator":
                from helpers.routine_budget_assertions import assert_allocations

                await assert_allocations(settings, UUID(admitted["run_id"]), controller.now())
                from helpers.routine_budget_assertions import assert_price_updates

                await assert_price_updates(settings, UUID(admitted["run_id"]), controller.now())
                assert calls == []
                return
            if budget_pressure in {
                "sec_expired",
                "refrozen_increment_failed",
                "sec_refresh_on_dispatch",
                "sec_refresh_unavailable",
                "sec_refresh_slot_guard",
                "sec_refresh_dispatch_fenced",
                "sec_refresh_crosses_cutoff",
            }:
                from nexus.agents.research_stages.protocol import stage_evidence
                from nexus.monitoring import durable_sec_permission
                from nexus.persistence.models.runtime import AuditEvent

                run_id = UUID(admitted["run_id"])
                job_id = UUID(admitted["job_id"])
                async with factory.begin() as db:
                    assert await durable_sec_permission.require_new_send(db, run_id)
                    assert (await db.get(Job, job_id)).attempt_count == 0
                # Model the real ordering: custody was fresh when admitted,
                # but no new official receipt arrives before the first claim.
                expired_at = received + timedelta(seconds=301)
                assert expired_at > controller.now()
                async with factory.begin() as db:
                    await controller.set(db, expired_at, running=False, refresh_defaults=True)

                if budget_pressure not in {"sec_expired", "refrozen_increment_failed"}:
                    from helpers.durable_host_open import install_durable_refresh_mock
                    from nexus.agents.research_stages.proof import read_terminal_proof
                    from nexus.ops.agent_paper_loop import (
                        AgentPaperLoopSnapshot,
                        choose_loop_action,
                    )
                    from nexus.ops.monitor_dispatch import (
                        SEC_DEFERRED_ACTION,
                        WORKER_ACTION,
                        confirm_monitor_shutdown,
                        dispatch_configured_once,
                        inspect_monitor_queue,
                    )

                    failed_source = budget_pressure == "sec_refresh_unavailable"
                    sec_calls = install_durable_refresh_mock(
                        monkeypatch,
                        store,
                        controller,
                        directory,
                        raw,
                        unavailable=failed_source,
                    )
                    with pytest.raises(ValueError, match="SEC_RESEARCH_PERMISSION_INVALID"):
                        async with factory.begin() as db:
                            await durable_sec_permission.require_new_send(db, run_id)
                    monkeypatch.setattr(worker, "run_agent_worker_once", synchronized_worker)
                    options = dict(
                        trigger_id=UUID(batch.trigger_ids[0]),
                        calendar_authority_id=CALENDAR_ID,
                        repo_root=tmp_path,
                        environment={"SEC_CONTACT": "nexus test@example.invalid"},
                    )
                    if budget_pressure == "sec_refresh_slot_guard":
                        options["refresh_not_after"] = controller.now() + timedelta(seconds=89)
                    dispatched = budget_pressure == "sec_refresh_dispatch_fenced"
                    if dispatched:
                        from nexus.audit.service import append_audit_event

                        async with factory.begin() as db:
                            await append_audit_event(
                                db,
                                actor_id="research-monitor",
                                action=WORKER_ACTION,
                                schema_version="monitor_dispatch_v1",
                                payload={
                                    "trigger_id": str(options["trigger_id"]),
                                    "job_id": str(job_id),
                                },
                                occurred_at=controller.now(),
                            )

                    crosses_cutoff = budget_pressure == "sec_refresh_crosses_cutoff"
                    if crosses_cutoff:
                        from nexus.audit import service as audit

                        cutoff = controller.now() + timedelta(seconds=180)
                        options["refresh_not_after"] = cutoff
                        normal_append = audit.append_audit_event

                        async def append_at_cutoff(db, **kwargs):
                            event = await normal_append(db, **kwargs)
                            if kwargs["action"] == WORKER_ACTION:
                                await controller.set(db, cutoff, running=False)
                            return event

                        monkeypatch.setattr(audit, "append_audit_event", append_at_cutoff)

                    result = await dispatch_configured_once(settings, **options)
                    if budget_pressure != "sec_refresh_on_dispatch":
                        assert result["status"] == ("unconfirmed" if dispatched else "deferred"), (
                            result
                        )
                        assert not calls and len(sec_calls) == (
                            2 if crosses_cutoff else int(failed_source)
                        )
                        async with factory() as db:
                            job = await db.get(Job, job_id)
                            assert (job.status, job.attempt_count) == ("queued", 0)
                            sent = await db.scalar(
                                select(AuditEvent.id).where(
                                    AuditEvent.action == WORKER_ACTION,
                                    AuditEvent.payload["job_id"].astext == str(job_id),
                                )
                            )
                            assert bool(sent) is dispatched
                            receipt = await db.scalar(
                                select(AuditEvent).where(
                                    AuditEvent.action == SEC_DEFERRED_ACTION,
                                    AuditEvent.payload["job_id"].astext == str(job_id),
                                )
                            )
                            assert (receipt is None) is dispatched
                        if not dispatched:
                            now = controller.now()
                            snapshot = AgentPaperLoopSnapshot(
                                now=now,
                                calendar_authority_id=CALENDAR_ID,
                                decision_window_start_at=now - timedelta(hours=2),
                                decision_window_end_at=now - timedelta(minutes=1),
                                next_decision_window_start_at=now + timedelta(days=1),
                            )
                            selected = await inspect_monitor_queue(
                                settings, account_id=pointer.account_id, snapshot=snapshot
                            )
                            assert selected.monitor_preclaim_deferred
                            assert selected.monitor_trigger_id is None
                            assert choose_loop_action(selected) == choose_loop_action(snapshot)
                            # The completed HTTP 503 records its request count.
                            assert receipt.payload["source_confirmed"] is True
                            assert await confirm_monitor_shutdown(
                                settings,
                                account_id=pointer.account_id,
                                trigger_id=options["trigger_id"],
                                action_started_at=expired_at,
                            )
                    else:
                        assert result["status"] == "completed", result
                        assert result["run_id"] == str(run_id)
                        assert calls == ["research", "critique", "synthesis"]
                        assert len(sec_calls) == 2
                        async with factory() as db:
                            job = await db.get(Job, job_id)
                            assert (job.status, job.attempt_count) == ("succeeded", 1)
                            proof = await read_terminal_proof(
                                db, run_id=run_id, now=controller.now()
                            )
                            assert proof is not None and proof.known and proof.budget_settled
                            assert proof.cleanup_confirmed
                    before = len(calls), len(sec_calls)
                    await dispatch_configured_once(settings, **options)
                    assert (len(calls), len(sec_calls)) == before
                    return

                refusals = []
                native_send = durable_sec_permission.require_new_send

                async def observed_send(db, selected):
                    try:
                        return await native_send(db, selected)
                    except ValueError as error:
                        assert selected == run_id
                        refusals.append(str(error))
                        raise

                monkeypatch.setattr(durable_sec_permission, "require_new_send", observed_send)
                assert await synchronized_worker(
                    settings, job_ids=(job_id,), formal_stage_capacity=True
                )
                assert refusals == ["SEC_RESEARCH_PERMISSION_INVALID"] and calls == []
                async with factory() as db:
                    job = await db.get(Job, job_id)
                    assert (job.status, job.attempt_count, job.manual_retry_count) == (
                        "failed",
                        1,
                        0,
                    )
                    terminal = await db.scalar(
                        text("SELECT known FROM research_stage_terminal WHERE run_id=:run"),
                        {"run": run_id},
                    )
                    assert terminal is False and await stage_evidence(db, run_id) == []
                    failure = await db.scalar(
                        select(AuditEvent).where(
                            AuditEvent.action == "research.stage_failure",
                            AuditEvent.payload["run_id"].astext == str(run_id),
                        )
                    )
                    assert failure.payload["failure_phase"] == "authorization"
                    hold = await db.scalar(
                        select(AgentDailyBudgetReservationRecord).where(
                            AgentDailyBudgetReservationRecord.run_id == run_id
                        )
                    )
                    assert hold.state == "reserved" and hold.settled_usd is None
                    if budget_pressure == "refrozen_increment_failed":
                        from nexus.api import durable_sec as api

                        parent = await db.get(AgentResearchRunRecord, binding.source_run_id)
                        assert parent is not None
                        view = await api.read_durable_sec_view(
                            db,
                            parent,
                            now=controller.now(),
                            include_research=True,
                            include_notice=True,
                        )
                        assert view is not None
                        status = {item.event_key: item.research_status for item in view.events}
                        assert status[event.event_key] == "increment_failed"
                        assert (
                            status[f"sec:{rule.issuer_cik}:{next_entry['accession_number']}"]
                            == "increment_failed"
                        )
                        assert (
                            await api.read_event_research_status(
                                db, event, transition_at - timedelta(microseconds=1)
                            )
                            == "bound"
                        )
                        audit = api._audited

                        async def missing_supersession_proof(db, row, now):
                            if isinstance(row, SecResearchBatchSupersession):
                                return False
                            return await audit(db, row, now)

                        with monkeypatch.context() as readback:
                            readback.setattr(api, "_audited", missing_supersession_proof)
                            assert (
                                await api.read_event_research_status(db, event, controller.now())
                                == "unverified"
                            )
                        assert (
                            await db.scalar(select(func.count()).select_from(MonitorIncrement)) == 1
                        )
                        assert (
                            await db.scalar(
                                select(func.count()).select_from(SecAutoIncrementDayClaim)
                            )
                            == 1
                        )
                        assert (
                            await db.scalar(select(func.count()).select_from(OutboxEvent))
                            == notices + 1
                        )
                if budget_pressure == "refrozen_increment_failed":
                    assert not await synchronized_worker(
                        settings, job_ids=(job_id,), formal_stage_capacity=True
                    )
                    return
                assert not await synchronized_worker(
                    settings, job_ids=(job_id,), formal_stage_capacity=True
                )
                from helpers.original_monitor_occupancy import assert_disposition

                async with factory.begin() as db:
                    expiry = await db.scalar(
                        text("SELECT expires_at FROM job_leases WHERE job_id=:job"), {"job": job_id}
                    )
                    closed_at = expiry + timedelta(seconds=1)
                    await controller.set(db, closed_at, running=False, refresh_defaults=True)
                await assert_disposition(
                    factory,
                    monkeypatch,
                    pointer.account_id,
                    run_id,
                    job_id,
                    failure.event_hash,
                    closed_at,
                )
                assert calls == []
                return
            if budget_pressure in {"unknown_first_rival", "live_first_rival"}:
                from unittest.mock import AsyncMock

                from nexus.agents.research_stages.proof import read_terminal_proof
                from nexus.audit.service import append_audit_event
                from nexus.monitoring import durable_sec_host
                from nexus.monitoring.admission import require_monitor_account_available
                from nexus.monitoring.durable_sec_contracts import SecRefreshProof
                from nexus.ops import monitor_disclosure_refresh
                from nexus.persistence.models.data import DataSnapshot
                from nexus.persistence.models.runtime import IdempotencyRecord, JobLease

                job_id, run_id = UUID(admitted["job_id"]), UUID(admitted["run_id"])
                live_rival = budget_pressure == "live_first_rival"
                if live_rival:
                    # Keep the real staged claim and lease without entering execution.
                    execute = AsyncMock()
                    with monkeypatch.context() as live:
                        live.setattr(
                            "nexus.agents.research_stages.executor.execute_staged_claim",
                            execute,
                        )
                        assert await synchronized_worker(
                            settings, job_ids=(job_id,), formal_stage_capacity=True
                        )
                    execute.assert_awaited_once()
                else:
                    assert await synchronized_worker(
                        settings, job_ids=(job_id,), formal_stage_capacity=True
                    )
                async with factory() as db:
                    hold = (
                        await db.scalars(
                            select(AgentDailyBudgetReservationRecord).where(
                                AgentDailyBudgetReservationRecord.run_id == run_id
                            )
                        )
                    ).one()
                    assert hold.state == "reserved" and hold.settled_usd is None
                    if not live_rival:
                        proof = await read_terminal_proof(db, run_id=run_id, now=controller.now())
                        child = await db.get(AgentResearchRunRecord, run_id)
                        job = await db.get(Job, job_id)
                        assert proof is not None and proof.cleanup_confirmed and not proof.known
                        assert child.status == job.status == "failed"
                        assert child.settled_cost_usd is None
                        assert job.attempt_count == 1 and calls == ["research"]

                received = controller.now().replace(second=0, microsecond=0)
                received += timedelta(minutes=5 - received.minute % 5)
                if not live_rival:
                    captured["clock"][0] = received
                    async with factory.begin() as db:
                        await controller.set(db, received, running=False, refresh_defaults=True)
                        unchanged = await save_capture(db, raw)
                    async with factory.begin() as db:
                        unchanged_check = await durable.record_discovery(
                            db,
                            account_id=pointer.account_id,
                            rule_id=rule.id,
                            capture_id=unchanged.id,
                            scheduled_at=received,
                        )
                        assert unchanged_check.result != "true"
                    received += timedelta(minutes=5)
                monkeypatch.setattr(candidate, "AT", received)
                captured["clock"][0] = received
                async with factory.begin() as db:
                    await controller.set(db, received, running=False, refresh_defaults=True)
                await append_session_fresh_inputs(
                    factory, pointer.instrument_id, controller.now(), decision_session=day.date()
                )
                earlier = await durable_sec_host.prepare_registered_research(
                    settings,
                    account_id=pointer.account_id,
                    calendar_authority_id=CALENDAR_ID,
                    scheduled_at=received,
                )
                assert earlier["items"] == []
                rival_capture_id, rival_event = await record_rival_event(received)
                operation = uuid4()
                async with factory.begin() as db:
                    rival_capture = await db.get(DataSnapshot, rival_capture_id)
                    payload = {
                        "operation_id": str(operation),
                        "account_id": str(pointer.account_id),
                        "instrument_id": str(pointer.instrument_id),
                        "rule_id": str(rule.id),
                        "issuer_cik": rule.issuer_cik,
                        "identity_snapshot_id": str(rule.identity_snapshot_id),
                        "scheduled_at": received.isoformat(),
                        "feed": monitor_disclosure_refresh.FEED,
                        "durable_sec": True,
                    }
                    for action, result in (
                        (monitor_disclosure_refresh.CLAIM, {}),
                        (
                            monitor_disclosure_refresh.RESULT,
                            {
                                "status": "refreshed",
                                "snapshot_id": str(rival_capture_id),
                                "snapshot_hash": rival_capture.revision,
                                "provider_requests": 2,
                            },
                        ),
                    ):
                        receipt = await append_audit_event(
                            db,
                            actor_id="research-monitor",
                            action=action,
                            schema_version=monitor_disclosure_refresh.SCHEMA,
                            payload={**payload, **result},
                            occurred_at=received,
                        )
                fresh = SecRefreshProof(
                    pointer.instrument_id,
                    operation,
                    receipt.id,
                    rival_capture_id,
                    rival_capture.revision,
                )
                checks = []

                async def observe_occupied(*args, **kwargs):
                    try:
                        await require_monitor_account_available(*args, **kwargs)
                    except ValueError as error:
                        checks.append(str(error))
                        raise

                with monkeypatch.context() as occupancy:
                    occupancy.setattr(
                        "nexus.monitoring.admission.require_monitor_account_available",
                        observe_occupied,
                    )
                    await durable_sec_host.prepare_first_bucket_research(
                        settings,
                        account_id=pointer.account_id,
                        calendar_authority_id=CALENDAR_ID,
                        scheduled_at=received,
                        proofs=(fresh,),
                    )
                assert checks == ["MONITOR_ACCOUNT_BUSY_OR_UNKNOWN"]
                async with factory.begin() as db:
                    assert not await db.scalar(
                        select(IdempotencyRecord.id).where(
                            IdempotencyRecord.route == durable_sec_host.FIRST_BUCKET_CLAIM
                        )
                    )
                    if live_rival:
                        current = await db.get(Job, job_id)
                        lease = await db.scalar(select(JobLease).where(JobLease.job_id == job_id))
                        assert current.status == "running" and lease.expires_at > received
                        assert calls == []
                        assert not await db.scalar(
                            select(SecEventResearchBinding.id).where(
                                SecEventResearchBinding.event_id == rival_event.id
                            )
                        )
                if live_rival:
                    return
                before = await row_ids()

                async def prepare_after_unknown():
                    async with factory.begin() as db:
                        with pytest.raises(ValueError, match="^MONITOR_AWAITING_RECONCILIATION$"):
                            await bridge.prepare_durable_sec_research_batch(
                                db, account_id=pointer.account_id, rule_id=rule.id
                            )

                await asyncio.gather(prepare_after_unknown(), prepare_after_unknown())
                assert not await synchronized_worker(
                    settings, job_ids=(job_id,), formal_stage_capacity=True
                )
                assert await row_ids() == before and calls == ["research"]
                async with factory.begin() as db:
                    with pytest.raises(ValueError, match="^MONITOR_ACCOUNT_BUSY_OR_UNKNOWN$"):
                        await require_monitor_account_available(
                            db, account_id=pointer.account_id, now=controller.now()
                        )
                    (claim,) = tuple(await db.scalars(select(SecAutoIncrementDayClaim)))
                    assert claim.run_id == run_id and claim.session_date == day.date()
                    assert not await db.scalar(
                        select(SecEventResearchBinding.id).where(
                            SecEventResearchBinding.event_id == rival_event.id
                        )
                    )
                    held = await db.get(AgentDailyBudgetReservationRecord, hold.id)
                    assert held.state == "reserved" and held.settled_usd is None
                    assert held.reserved_usd == hold.reserved_usd
                return
            if budget_pressure == "cleanup_unconfirmed":
                from nexus.agents.research_stages.proof import read_terminal_proof
                from nexus.monitoring.admission import require_monitor_account_available
                from nexus.ops.monitor_dispatch import confirm_monitor_shutdown

                job_id, run_id = UUID(admitted["job_id"]), UUID(admitted["run_id"])
                trigger_id = UUID(batch.trigger_ids[0])
                assert await synchronized_worker(
                    settings, job_ids=(job_id,), formal_stage_capacity=True
                )
                async with factory.begin() as db:
                    child = await db.get(AgentResearchRunRecord, run_id)
                    job = await db.get(Job, job_id)
                    proof = await read_terminal_proof(db, run_id=run_id, now=controller.now())
                    assert proof is not None and proof.known and proof.budget_settled
                    assert not proof.cleanup_confirmed
                    assert child.status == job.status == "failed"
                    assert child.settled_cost_usd == Decimal("0.0299")
                    assert (child.input_tokens, child.output_tokens) == (12000, 1000)
                    assert job.attempt_count == 1 and job.manual_retry_count == 0
                    with pytest.raises(ValueError, match="^MONITOR_ACCOUNT_BUSY_OR_UNKNOWN$"):
                        await require_monitor_account_available(
                            db, account_id=pointer.account_id, now=controller.now()
                        )
                finished = await run(
                    settings, argparse.Namespace(action="finish", trigger_id=trigger_id)
                )
                assert finished["status"] == "admitted"
                assert not await confirm_monitor_shutdown(
                    settings, account_id=pointer.account_id, trigger_id=trigger_id
                )
                assert not await synchronized_worker(
                    settings, job_ids=(job_id,), formal_stage_capacity=True
                )
                assert calls == ["research"]
                return
            if budget_pressure == "stage2_refusal":
                from nexus.agents.budget import BudgetExhausted
                from nexus.agents.research_stages.proof import read_terminal_proof
                from nexus.paper import routine_budget

                normal_send = routine_budget.require_new_send

                async def refuse_after_first(*args, **kwargs):
                    if calls:
                        raise BudgetExhausted("ROUTINE_NATURAL_BUDGET_PROTECTED")
                    return await normal_send(*args, **kwargs)

                monkeypatch.setattr(routine_budget, "require_new_send", refuse_after_first)
                assert await synchronized_worker(
                    settings, job_ids=(UUID(admitted["job_id"]),), formal_stage_capacity=True
                )
                assert calls == ["research"]
                async with factory() as db:
                    identity = UUID(admitted["run_id"])
                    proof = await read_terminal_proof(db, run_id=identity, now=controller.now())
                    assert (
                        proof is not None
                        and proof.known
                        and proof.budget_settled
                        and proof.cleanup_confirmed
                    )
                    assert (
                        await db.scalar(
                            text(
                                "SELECT count(*) FROM research_stage_authorization "
                                "WHERE run_id=:run"
                            ),
                            {"run": identity},
                        )
                        == 1
                    )
                    assert (
                        await db.scalar(
                            text(
                                "SELECT state FROM agent_daily_budget_reservations "
                                "WHERE run_id=:run"
                            ),
                            {"run": identity},
                        )
                        == "settled"
                    )
                return
            if budget_pressure == "send_refusal":
                from nexus.agents.budget import BudgetExhausted
                from nexus.paper import routine_budget

                async def refuse_new_send(*args, **kwargs):
                    raise BudgetExhausted("ROUTINE_NATURAL_BUDGET_PROTECTED")

                monkeypatch.setattr(routine_budget, "require_new_send", refuse_new_send)
                assert await synchronized_worker(
                    settings, job_ids=(UUID(admitted["job_id"]),), formal_stage_capacity=True
                )
                assert calls == []
                async with factory() as db:
                    job = await db.get(Job, UUID(admitted["job_id"]))
                    terminal = (
                        await db.execute(
                            text("SELECT known FROM research_stage_terminal WHERE run_id=:run"),
                            {"run": UUID(admitted["run_id"])},
                        )
                    ).one_or_none()
                    assert (
                        job.status == "skipped"
                        and job.result_code == "AGENT_ABSTAINED"
                        and job.last_error_code != "AUTHORIZATION_COMMIT_UNCONFIRMED"
                    )
                    from nexus.paper.research_failure import (
                        require_claimed_uncalled_research_closed,
                    )

                    await require_claimed_uncalled_research_closed(
                        db, run_id=UUID(admitted["run_id"]), job_id=job.id, now=controller.now()
                    )
                    assert terminal is None
                    assert (
                        await db.scalar(
                            text("SELECT count(*) FROM research_stage_member WHERE run_id=:run"),
                            {"run": UUID(admitted["run_id"])},
                        )
                        == 0
                    )
                    assert (
                        await db.scalar(
                            text(
                                "SELECT count(*) FROM research_stage_authorization "
                                "WHERE run_id=:run"
                            ),
                            {"run": UUID(admitted["run_id"])},
                        )
                        == 0
                    )
                return
            run_ids.append(UUID(admitted["run_id"]))
            assert await synchronized_worker(
                settings, job_ids=(UUID(admitted["job_id"]),), formal_stage_capacity=True
            )
            async with factory() as diagnostic:
                actual_job = await diagnostic.get(Job, UUID(admitted["job_id"]))
                actual_run = await diagnostic.get(AgentResearchRunRecord, run_ids[-1])
                terminal = (
                    (
                        await diagnostic.execute(
                            text(
                                "SELECT known,closed_at,observed_stages "
                                "FROM research_stage_terminal WHERE run_id=:run"
                            ),
                            {"run": run_ids[-1]},
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                stages = (
                    await diagnostic.execute(
                        text(
                            "SELECT stage,valid,eligible,observed_at "
                            "FROM research_stage_observation WHERE run_id=:run ORDER BY stage"
                        ),
                        {"run": run_ids[-1]},
                    )
                ).all()
                assert actual_run.status == "completed", dict(
                    job=actual_job.status,
                    error=actual_job.last_error_code,
                    result=actual_job.result_code,
                    run=actual_run.status,
                    calls=calls,
                    terminal=terminal,
                    stages=stages,
                )
                from nexus.agents.research_stages.proof import read_terminal_proof

                now = await diagnostic.scalar(select(func.clock_timestamp()))
                proof = await read_terminal_proof(diagnostic, run_id=run_ids[-1], now=now)
                assert proof is not None and proof.cleanup_confirmed and proof.budget_settled, dict(
                    proof=proof, now=now, terminal=terminal
                )
            finished = await run(
                settings, argparse.Namespace(action="finish", trigger_id=UUID(batch.trigger_ids[0]))
            )
            assert finished["status"] == "completed", finished
            await run(settings, argparse.Namespace(action="reconcile"))
            from nexus.ops.monitor_dispatch import confirm_monitor_shutdown

            assert await confirm_monitor_shutdown(
                settings, account_id=pointer.account_id, trigger_id=UUID(batch.trigger_ids[0])
            )
            if daily_handoff:
                # Daily research and portfolio fixtures each emit their own
                # send trace. Do not fire the incremental trace a second time.
                monkeypatch.setattr(httpx.MockTransport, "handle_async_request", normal_mock)
                await _assert_bound_daily_handoff(
                    factory,
                    settings,
                    controller,
                    captured,
                    pointer,
                    batch,
                    event,
                    run_ids[-1],
                    day,
                    at.date(),
                    store,
                    monkeypatch,
                    synchronized_worker,
                    legacy_batch_id=legacy_batch_id,
                    capacity_handoff=capacity_handoff,
                )
                return
            async with factory() as db:
                child = await db.get(AgentResearchRunRecord, run_ids[-1])
                assert child.status == "completed"
                assert child.settled_cost_usd == Decimal("0.0897")
                job = await db.get(Job, UUID(admitted["job_id"]))
                assert (
                    job.status == "succeeded"
                    and job.attempt_count == 1
                    and job.manual_retry_count == 0
                )
                reservation = await db.scalar(
                    select(AgentDailyBudgetReservationRecord).where(
                        AgentDailyBudgetReservationRecord.run_id == child.id
                    )
                )
                assert reservation.state == "settled"
                member = await db.scalar(
                    select(MonitorIncrement).where(MonitorIncrement.run_id == child.id)
                )
                assert member.session_date == day.date() and member.reserved_sdk_calls == 3
                coverage = await db.scalar(
                    select(MonitorCoverageReceipt).where(
                        MonitorCoverageReceipt.run_id == child.id,
                        MonitorCoverageReceipt.kind == "disclosure",
                    )
                )
                assert coverage.status == "installed", json.dumps(
                    dict(
                        status=coverage.status,
                        reason=coverage.reason,
                        install_errors=install_errors,
                        baseline_states=baseline_states,
                    ),
                    default=str,
                )
                successor = await db.get(MonitorPlan, coverage.active_plan_id)
                assert successor.source_run_id == child.id and successor.generation == index + 2
                plan_ids.append(successor.id)
                proof = await db.scalar(
                    select(SecEventConsumptionReceipt).where(
                        SecEventConsumptionReceipt.event_id == event.id
                    )
                )
                assert proof is not None
                native_receipt = await db.get(MonitorMixedEventReceipt, proof.mixed_receipt_id)
                assert native_receipt.run_id == child.id
                from nexus.api.durable_sec import read_event_research_status

                read_at = await db.scalar(select(func.clock_timestamp()))
                assert await read_event_research_status(db, event, read_at) == "addressed_increment"
                assert await db.scalar(select(func.count()).select_from(OutboxEvent)) == notices
                assert (
                    await db.scalar(select(func.count()).select_from(SecNotificationClaim))
                    == claims
                )
            if budget_pressure is False and index == 0:
                stable = (await row_ids())["notice"]
                received = controller.now().replace(second=0, microsecond=0)
                received += timedelta(minutes=5 - received.minute % 5)
                async with factory.begin() as db:
                    await controller.set(db, received, running=False, refresh_defaults=True)
                    old_index = await save_capture(db, raw)

                async def check_index(capture_id, scheduled):
                    async with factory.begin() as db:
                        check = await durable.record_discovery(
                            db,
                            account_id=pointer.account_id,
                            rule_id=rule.id,
                            capture_id=capture_id,
                            scheduled_at=scheduled,
                        )
                        return check.id, check.result

                first_scan, racing_scan = await asyncio.gather(
                    check_index(old_index.id, received), check_index(old_index.id, received)
                )
                assert first_scan == racing_scan and first_scan[1] != "true"
                assert (await row_ids())["notice"] == stable
                received += timedelta(minutes=5)
                monkeypatch.setattr(candidate, "AT", received)
                captured["clock"][0] = received
                async with factory.begin() as db:
                    await controller.set(db, received, running=False, refresh_defaults=True)
                await append_session_fresh_inputs(
                    factory, pointer.instrument_id, controller.now(), decision_session=day.date()
                )
                rival_batch, rival_event, materials = await prepare_rival_batch(received)
                assert len(rival_batch.trigger_ids) == 1
                before = await row_ids()
                assert len(before["notice"] - stable) == 1
                calls_before = list(calls)
                contender = argparse.Namespace(
                    action="admit-batch",
                    batch_id=rival_batch.id,
                    materials_snapshot_id=UUID(materials["snapshot_id"]),
                    calendar_authority_id=CALENDAR_ID,
                )
                competing_results = await asyncio.gather(
                    run(settings, contender), run(settings, contender)
                )
                observed_codes = [item["code"] for item in admission_errors[-2:]]
                assert all(x["status"] == "blocked" for x in competing_results)
                assert await row_ids() == before and calls == calls_before
                async with factory() as db:
                    day_claims = list(await db.scalars(select(SecAutoIncrementDayClaim)))
                    assert len(day_claims) == 1 and day_claims[0].run_id == child.id
                assert observed_codes == ["DURABLE_SEC_DAY_ALREADY_CLAIMED"] * 2
                assert all(
                    x["error_code"] == "DURABLE_SEC_DAY_ALREADY_CLAIMED"
                    and x["reason"] == "DURABLE_SEC_DAY_ALREADY_CLAIMED"
                    for x in competing_results
                ), competing_results
                from nexus.api.research_disclosure_monitoring import read_disclosure_monitoring_view

                async with factory() as db:
                    parent = await db.get(AgentResearchRunRecord, child.id)
                    view = await read_disclosure_monitoring_view(db, parent, now=controller.now())
                    displayed = next(
                        x for x in view.triggers if x.event_key == rival_event.event_key
                    )
                    assert (
                        displayed.status == "blocked"
                        and displayed.blocked_reason == "one_time_limit"
                    )
                    assert displayed.run_id is None and displayed.usage_status == "not_started"

                # The USD day has changed while New York is still on the first
                # session date. Keep the existing claim across the closed market.
                rollover = day.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(
                    days=1
                )
                captured["clock"][0] = rollover
                async with factory.begin() as db:
                    await controller.set(db, rollover, running=False, refresh_defaults=True)
                    utc_day, ny_day = (
                        await db.execute(
                            text("""
                        SELECT (pg_catalog.clock_timestamp() AT TIME ZONE 'UTC')::date,
                               (pg_catalog.clock_timestamp() AT TIME ZONE 'America/New_York')::date
                    """)
                        )
                    ).one()
                    assert (utc_day, ny_day) == (rollover.date(), day.date())
                after_rollover = await run(settings, contender)
                assert after_rollover["status"] == "blocked", after_rollover
                assert await row_ids() == before and calls == calls_before

                from nexus.monitoring.durable_sec_claims import claim_increment_day

                async with factory.begin() as db:
                    original = (
                        await db.scalars(
                            select(MonitorIncrement).where(MonitorIncrement.run_id == run_ids[-1])
                        )
                    ).one()
                    original_claim = await claim_increment_day(
                        db, original, calendar_authority_id=CALENDAR_ID, now=rollover
                    )
                    assert original_claim is not None and original_claim.run_id == original.run_id
                    assert original_claim.session_date == day.date()
                    rival = MonitorIncrement(
                        id=uuid4(),
                        account_id=original.account_id,
                        instrument_id=original.instrument_id,
                        session_date=original.session_date,
                        run_id=uuid4(),
                    )
                    with pytest.raises(ValueError, match="^DURABLE_SEC_DAY_ALREADY_CLAIMED$"):
                        await claim_increment_day(
                            db, rival, calendar_authority_id=CALENDAR_ID, now=rollover
                        )
                assert await row_ids() == before

        assert calls == ["research", "critique", "synthesis"] * 2
        assert len(clients) == 6 and all(client.is_closed for client in clients)
        assert len(set(run_ids)) == 2 and len(set(plan_ids)) == 3 and len(set(event_ids)) == 2
    finally:
        await factory.kw["bind"].dispose()


async def _assert_bound_daily_handoff(
    factory,
    settings,
    clock,
    captured,
    pointer,
    batch,
    event,
    original_run_id,
    day,
    prior_session,
    store,
    monkeypatch,
    worker,
    *,
    legacy_batch_id=None,
    capacity_handoff=False,
):
    from helpers.mixed_stage import install_mixed_responses
    from nexus.agents.platform_native import credential_for_preparation
    from nexus.api.durable_sec import read_event_research_status
    from nexus.paper.agent_cycle import (
        finish_schwab_agent_paper_trigger,
        reserve_schwab_agent_paper_trigger,
        start_schwab_agent_paper_cycle,
    )
    from nexus.paper.agent_cycle_authority import load_quasi_realtime_cycle_authority
    from nexus.paper.candidate_batch import load_agent_paper_candidate_batch
    from nexus.paper.routine_budget import scope
    from nexus.paper.single_sol_obligations import original_slot
    from nexus.persistence.models.agents import AgentResearchOutputRecord
    from nexus.persistence.models.data import DataSnapshot
    from nexus.persistence.models.monitoring import MonitorDailyEventReceipt
    from nexus.persistence.models.sec_daily import SecDurableDailyEventReceipt

    slot = original_slot(day.date())
    factory.configure(info={**factory.kw.get("info", {}), "engine_settings": settings})

    async with factory.begin() as db:
        original = await db.get(AgentResearchRunRecord, original_run_id)
        original_cost = original.settled_cost_usd
        assert original.status == "completed" and original_cost == Decimal("0.0897")
        original_output = await db.scalar(
            select(AgentResearchOutputRecord).where(
                AgentResearchOutputRecord.run_id == original_run_id,
                AgentResearchOutputRecord.role.is_(None),
                AgentResearchOutputRecord.status == "completed",
            )
        )
        assert original_output is not None
        original_output_hash = original_output.content_hash
        original_reserve = await db.scalar(
            select(AgentDailyBudgetReservationRecord).where(
                AgentDailyBudgetReservationRecord.run_id == original_run_id,
            )
        )
        assert original_reserve.state == "settled"
        assert original_reserve.settled_usd == original_cost
        assert await read_event_research_status(db, event, clock.now()) == "bound"
        assert not await db.scalar(select(SecEventConsumptionReceipt.id))
        now = max(slot, clock.now() + timedelta(seconds=1))
        assert now < slot + timedelta(minutes=5)
        candidate_scope = await load_agent_paper_candidate_batch(
            db, batch_id=settings.agent_paper_candidate_batch_id
        )
        old_notice_ids = set(await db.scalars(select(OutboxEvent.id)))
        await clock.set(db, now, running=False, refresh_defaults=True)
    captured["clock"][0] = now
    monkeypatch.setattr(candidate, "AT", now)
    for instrument_id in candidate_scope.instrument_ids:
        if instrument_id != pointer.instrument_id:
            await append_prior_session_daily(factory, monkeypatch, instrument_id, prior_session)
        await append_session_fresh_inputs(factory, instrument_id, now, decision_session=day.date())
    async with factory.begin() as db:
        reservation = await reserve_schwab_agent_paper_trigger(
            db,
            account_id=pointer.account_id,
            client_idempotency_key=slot.isoformat(),
            now=now,
            candidate_batch_id=candidate_scope.batch_id,
            require_synthesis_prompt=True,
            formal_stage_capacity=True,
            formal_model_config_id=settings.agent_paper_formal_model_config_id,
        )
        assert reservation.replay is None and reservation.decision_slot_at == slot
    if capacity_handoff:
        from nexus.agents import platform_native

        allocate = platform_native.native_run_allocation
        capacity_frozen = []

        async def reject_first_partition(db, *, run, model):
            snapshot = await db.get(DataSnapshot, run.data_snapshot_id)
            raw = snapshot.payload.get("agent_paper_context", {})
            typed = raw.get("pending_monitoring_v2", {})
            if typed.get("partition"):
                capacity_frozen.append(typed)
                raise ValueError("PLATFORM_INPUT_TOO_LARGE")
            return await allocate(db, run=run, model=model)

        # Keep normal admission, the savepoint retry and the capacity decision
        # handler. Inject only the allocator's exact provider-independent outcome.
        monkeypatch.setattr(platform_native, "native_run_allocation", reject_first_partition)
    async with factory.begin() as db:
        authority = await load_quasi_realtime_cycle_authority(
            db,
            account_id=pointer.account_id,
            now=now,
            expected_calendar_authority_id=CALENDAR_ID,
            expected_universe_snapshot_id=candidate_scope.universe_snapshot_id,
        )
        result = await start_schwab_agent_paper_cycle(
            db,
            authority=authority,
            decision_slot_at=slot,
            idempotency_key=slot.isoformat(),
            requested_instrument_ids=candidate_scope.instrument_ids,
            candidate_batch_id=candidate_scope.batch_id,
            daily_limit_usd=settings.agent_daily_budget_usd,
            formal_stage_capacity=True,
            formal_model_config_id=settings.agent_paper_formal_model_config_id,
            platform_credential=credential_for_preparation(settings),
        )
        if result.result_code != "RESEARCH_JOBS_PREPARED":
            from nexus.paper.agent_cycle import _events

            details = (await _events(db, result.cycle_id))[-1].fact_ids
            pytest.fail(
                str(
                    (
                        result.result_code,
                        {key: details.get(key) for key in ("failure_phase", "failure_code")},
                    )
                )
            )
        await finish_schwab_agent_paper_trigger(db, reservation=reservation, result=result)
    async with factory() as db:
        target = await db.scalar(
            select(AgentResearchRunRecord).where(
                AgentResearchRunRecord.id.in_(result.research_run_ids),
                AgentResearchRunRecord.instrument_id == pointer.instrument_id,
            )
        )
        snapshot = await db.get(DataSnapshot, target.data_snapshot_id)
        frozen = snapshot.payload["agent_paper_context"]
        guard = await scope(db, day.date())
        assert guard is not None and guard["daily_limit"] == Decimal("13")
        credits = set(
            await db.scalars(
                text("SELECT task FROM routine_budget_credits WHERE budget_day=:day"),
                {"day": day.date()},
            )
        )
        assert credits == {
            "increment",
            *(f"research:{key}" for key in candidate_scope.instrument_ids),
        }
        if capacity_handoff:
            from nexus.api.auth import VerifiedServiceActor
            from nexus.api.routes.research import get_research_run
            from nexus.persistence.models.monitoring import MonitorTrigger

            (first,) = capacity_frozen
            assert len(first["trigger_checks"]) == 1
            (omitted,) = first["partition"]["deferred"]
            assert len(omitted["trigger_ids"]) == 2
            assert frozen.get("pending_monitoring_v2") is None
            assert frozen["pending_monitoring_v2_gap"]["reason"] == "MONITOR_CONTENT_CAPACITY"
            assert frozen["pending_monitoring_v2_gap"]["pending_count"] == 3
            for identifier in (first["trigger_checks"][0]["trigger_id"], *omitted["trigger_ids"]):
                assert await db.get(MonitorTrigger, UUID(identifier)) is not None
            assert not await db.scalar(select(MonitorDailyEventReceipt.id))
            assert not await db.scalar(select(SecEventConsumptionReceipt.id))
            response = await get_research_run(
                target.id,
                daily_monitoring_view="1",
                daily_monitoring_partition_view="1",
                actor=VerifiedServiceActor(
                    actor_id="fixture", request_id=uuid4(), key_id="fixture"
                ),
                session=db,
            )
            data = json.loads(bytes(response.body))["data"]
            assert data["daily_monitoring_gap"] == frozen["pending_monitoring_v2_gap"]
            assert data["daily_monitoring_partition"] is None
            return
        if legacy_batch_id is not None:
            from nexus.persistence.models.monitoring import MonitorTrigger
            from nexus.persistence.models.sec_research import SecEventResearchBinding

            stale = (
                await db.scalars(
                    select(MonitorTrigger).where(MonitorTrigger.batch_id == legacy_batch_id)
                )
            ).one()
            assert stale.status == "pending" and stale.research_run_id is None
            fresh = (
                await db.scalars(
                    select(SecEventResearchBinding).where(
                        SecEventResearchBinding.event_id == event.id
                    )
                )
            ).one()
            trigger = await db.get(MonitorTrigger, fresh.trigger_id)
            assert trigger.research_run_id == original_run_id and trigger.id != stale.id
            assert original_cost == Decimal("0.0897")
            assert not await db.scalar(select(MonitorDailyEventReceipt.id))
            assert frozen.get("pending_durable_sec") is None
        assert "pending_monitoring_v2" in frozen, frozen.get("pending_monitoring_v2_gap")
        context = frozen["pending_monitoring_v2"]
        assert {row["trigger_id"] for row in context["trigger_checks"]} == set(batch.trigger_ids)
        assert {row["original_run_id"] for row in context["trigger_checks"]} == {
            str(original_run_id)
        }
        assert frozen.get("pending_durable_sec") is None
        job = await db.scalar(select(Job).where(Job.payload["run_id"].astext == str(target.id)))

    if legacy_batch_id is not None:
        from copy import deepcopy

        from integration.test_monitor_kinds_pg import clone

        assert context["partition"] == {
            "version": "daily_batch_partition_v1",
            "deferred": [
                {
                    "batch_id": str(legacy_batch_id),
                    "trigger_ids": [str(stale.id)],
                    "reason": "MONITOR_CONTENT_MISSING",
                }
            ],
        }
        assert frozen.get("pending_monitoring_v2_gap") is None
        for invalid in ("omitted", "duplicate", "forged_reason", "wrong_member"):
            payload = deepcopy(snapshot.payload)
            forged = payload["agent_paper_context"]["pending_monitoring_v2"]
            deferred = forged["partition"]["deferred"]
            if invalid == "omitted":
                forged.pop("partition")
            elif invalid == "duplicate":
                deferred.append(deferred[0])
            elif invalid == "forged_reason":
                deferred[0]["reason"] = "MONITOR_CONTENT_INVALID"
            else:
                deferred[0]["trigger_ids"] = [str(trigger.id)]
            with pytest.raises(DBAPIError, match="MONITOR_DAILY_PARTITION_"):
                async with factory.begin() as db:
                    db.add(
                        clone(
                            snapshot,
                            id=uuid4(),
                            payload=payload,
                            revision=sha256(
                                json.dumps(payload, sort_keys=True).encode()
                            ).hexdigest(),
                        )
                    )

    def respond(body, wire):
        for role in body.get("roles", ()):
            role["vote"] = "support"
        if wire["stage"] == "synthesis":
            assessment = body["synthesis_assessment"]
            for review in assessment["reviews"]:
                review.update(
                    status="accepted", resolved=True, missing_evidence=[], prevented_conclusion=None
                )
            assessment.update(stance="watch", review_conclusion="sufficient", uncertainties=[])
        if not wire.get("daily_pending_context_hash"):
            return
        citation = next(
            r["index"] for r in wire["evidence"] if r["source"] == "nexus_agent_paper_context"
        )
        if wire["stage"] == "research":
            for role in body["roles"]:
                if role["role"] == "orchestrator":
                    role["daily_pending_proposal"] = {
                        "context_hash": wire["daily_pending_context_hash"],
                        "items": [
                            {
                                "trigger_id": row["trigger_id"],
                                "status": "addressed",
                                "rationale": "Reviewed the exact filing and original finding.",
                                "citations": [citation],
                            }
                            for row in context["trigger_checks"]
                        ],
                    }
        elif wire["stage"] == "critique":
            for role in body["roles"]:
                role["daily_pending_review"] = {
                    "proposal_hash": wire["daily_pending_proposal"]["content_hash"],
                    "decision": "accepted",
                    "rationale": "Separately reviewed the original evidence and remaining impact.",
                    "citations": [citation],
                }
        else:
            body["daily_pending_adoption_hash"] = wire["daily_pending_proposal"]["content_hash"]

    sent, clients = install_mixed_responses(monkeypatch, store, response=respond)
    assert await worker(settings, job_ids=(job.id,), formal_stage_capacity=True)
    assert sent == ["research", "critique", "synthesis"]
    assert all(client.is_closed for client in clients)
    for _ in range(2):
        await run(settings, argparse.Namespace(action="reconcile"))
    async with factory() as db:
        proof = await db.scalar(
            select(SecEventConsumptionReceipt).where(
                SecEventConsumptionReceipt.event_id == event.id
            )
        )
        if proof is None:
            diagnostic = await db.scalars(
                select(MonitorCoverageReceipt).where(MonitorCoverageReceipt.run_id == target.id)
            )
            pytest.fail(str([(c.kind, c.status, c.reason) for c in diagnostic]))
        assert proof.daily_receipt_id is not None
        assert proof.mixed_receipt_id is None
        daily = await db.get(MonitorDailyEventReceipt, proof.daily_receipt_id)
        assert daily.original_run_id == original_run_id and daily.run_id == target.id
        assert await read_event_research_status(db, event, clock.now()) == "addressed_daily"
        if legacy_batch_id is not None:
            from nexus.api.auth import VerifiedServiceActor
            from nexus.api.routes.research import get_research_run

            original = await db.get(MonitorTrigger, stale.id)
            assert original.status == "pending" and original.research_run_id is None
            actor = VerifiedServiceActor(actor_id="fixture", request_id=uuid4(), key_id="fixture")
            legacy = await get_research_run(target.id, actor=actor, session=db)
            assert "daily_monitoring_partition" not in json.loads(bytes(legacy.body))["data"]
            response = await get_research_run(
                target.id,
                daily_monitoring_partition_view="1",
                sec_research_view="1",
                sec_event_id_view="1",
                actor=actor,
                session=db,
            )
            data = json.loads(bytes(response.body))["data"]
            assert data["daily_monitoring_partition"] == {
                "observed_at": context["decision_time"],
                "included_trigger_ids": batch.trigger_ids,
                "consumed_trigger_ids": batch.trigger_ids,
                "deferred": context["partition"]["deferred"],
            }
            assert [
                (item["event_id"], item["research_status"])
                for item in data["durable_disclosure"]["events"]
            ] == [(str(event.id), "addressed_daily")]
        assert not await db.scalar(select(SecDurableDailyEventReceipt.id))
        assert (
            await db.get(AgentResearchRunRecord, original_run_id)
        ).settled_cost_usd == original_cost
        assert (
            await db.get(AgentResearchOutputRecord, original_output.id)
        ).content_hash == original_output_hash
        assert set(await db.scalars(select(OutboxEvent.id))) == old_notice_ids
        assert await db.scalar(select(func.count()).select_from(MonitorIncrement)) == 1
        assert await db.scalar(select(func.count()).select_from(SecEventConsumptionReceipt)) == 1

    if legacy_batch_id is not None:
        from alembic import command
        from alembic.config import Config
        from integration.test_daily_v2_readback_pg import close_daily_cycle

        # A settled member does not close the formal cycle. Prove that both
        # downgrade guards fire, on their respective sides of normal closeout.
        with pytest.raises(ValueError, match="FORMAL_DISPATCH_STILL_ACTIVE"):
            await asyncio.to_thread(
                command.downgrade, Config("engine/alembic.ini"), "0167_send_audit"
            )
        remaining = set(result.research_run_ids) - {target.id}
        async with factory() as db:
            jobs = list(
                await db.scalars(
                    select(Job.id).where(
                        Job.payload["run_id"].astext.in_([str(r) for r in remaining])
                    )
                )
            )
        assert len(jobs) == len(remaining)
        for job_id in jobs:
            assert await worker(settings, job_ids=(job_id,), formal_stage_capacity=True)
        captured["responses_clock"] = clock
        await close_daily_cycle(
            factory,
            settings,
            captured,
            pointer,
            result,
            clock.now(),
            monkeypatch,
            first_target=True,
        )
        with pytest.raises(DBAPIError, match="MONITOR_DAILY_PARTITION_COMPATIBLE_READER_REQUIRED"):
            await asyncio.to_thread(
                command.downgrade, Config("engine/alembic.ini"), "0146_sec_handset_receipt"
            )
