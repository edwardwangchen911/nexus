"""Normal archived filings and authenticated read-only SEC event projection."""

from datetime import timedelta

import httpx
import pytest
from helpers.monitor_materials import prepared_materials
from helpers.paper_api import app, headers
from nexus.api.research_disclosure_monitoring import read_disclosure_monitoring_view
from nexus.outbox.dispatcher import dispatch_outbox_once
from nexus.outbox.failure import FailureReason, PublisherFailure
from nexus.outbox.models import OutboxMessage, PublisherSpec
from nexus.outbox.registry import PublisherRegistry
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.monitoring import MonitorObservationBatch
from nexus.persistence.models.runtime import OutboxEvent
from sqlalchemy import select


@pytest.mark.asyncio
@pytest.mark.parametrize("failed_notice", [False, "read_timeout", "lease_expired"])
async def test_normal_two_sec_events_are_separate_from_price_and_time_filtered(
    migrated_database_url, monkeypatch, tmp_path, failed_notice
):
    factory, settings, store, captured, pointer, batch_id, _ = await prepared_materials(
        migrated_database_url, monkeypatch, tmp_path
    )
    from integration.test_candidate_multistock_path import _set_test_insert_clock
    from integration.test_monitor_view_pg import business_facts

    scan_at = captured["clock"][0]
    now = scan_at
    if failed_notice:
        async with factory() as session:
            outbox = await session.scalar(
                select(OutboxEvent)
                .join(MonitorObservationBatch, MonitorObservationBatch.outbox_id == OutboxEvent.id)
                .where(MonitorObservationBatch.id == batch_id)
            )
            assert outbox is not None and outbox.max_attempts == 1

        async def read_timeout(message: OutboxMessage) -> None:
            assert outbox is not None and message.event_id == outbox.id
            if failed_notice == "read_timeout":
                raise PublisherFailure("sensitive raw response", reason=FailureReason.READ_TIMEOUT)

        async def lose_completion(message: OutboxMessage) -> None:
            assert message.event_id == outbox.id
            raise RuntimeError("fixture: completion interrupted")

        now = max(scan_at, outbox.available_at) + timedelta(seconds=2)
        await _set_test_insert_clock(factory, now)
        dispatch_options = {
            "registry": PublisherRegistry(
                [PublisherSpec(outbox.event_type, outbox.schema_version, True, read_timeout)]
            ),
            "worker_id": "bark-notifications-fixture",
            "clock": lambda: now,
            "claim_condition": OutboxEvent.id == outbox.id,
        }
        if failed_notice == "lease_expired":
            with pytest.raises(RuntimeError, match="completion interrupted"):
                await dispatch_outbox_once(
                    factory, **dispatch_options, after_publish=lose_completion
                )
            now += timedelta(seconds=61)
            await _set_test_insert_clock(factory, now)
            assert not await dispatch_outbox_once(factory, **dispatch_options)
        else:
            assert await dispatch_outbox_once(factory, **dispatch_options)
    before_facts = await business_facts(factory)
    monkeypatch.setattr("nexus.api.routes.research.utc_now", lambda: now)
    application = app(migrated_database_url, now=now)
    path = f"/internal/v1/research-runs/{pointer.source_run_id}"
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=application), base_url="http://test"
        ) as client:
            request_headers = headers("GET", path)
            response = await client.get(path, headers=request_headers)
            assert response.status_code == 200, response.text
            assert all(
                "notification_closeout_reason" not in trigger
                for trigger in response.json()["data"]["disclosure_monitoring"]["triggers"]
            )
            response = await client.get(
                path, headers={**headers("GET", path), "X-Nexus-SEC-Notice-Closeout-View": "1"}
            )
        assert response.status_code == 200, response.text
        body = response.json()["data"]
        view = body["disclosure_monitoring"]
        assert view["state"] == "valid", view
        assert view["condition"]["signal"] == "sec.issuer_disclosure_added"
        assert view["trigger_count"] == 2 and len(view["triggers"]) == 2
        assert {t["batch_id"] for t in view["triggers"]} == {str(batch_id)}
        assert all(t["event_key"].startswith("sec:") for t in view["triggers"])
        assert {t["notification_failure_reason"] for t in view["triggers"]} == (
            {"READ_TIMEOUT"} if failed_notice == "read_timeout" else {None}
        )
        assert {t.get("notification_closeout_reason") for t in view["triggers"]} == (
            {"lease_expired"} if failed_notice == "lease_expired" else {None}
        )
        if failed_notice:
            assert {t["notification_status"] for t in view["triggers"]} == {"dead_letter"}
        assert "sensitive raw response" not in response.text
        assert all(
            t["event_review"] == "not_performed" and t["usage_status"] == "not_started"
            for t in view["triggers"]
        )
        assert body["monitoring"]["trigger_count"] == 1
        assert view["execution_locked"] and body["monitoring"]["execution_locked"]
        async with factory() as session:
            source = await session.get(AgentResearchRunRecord, pointer.source_run_id)
            before = await read_disclosure_monitoring_view(
                session, source, now=scan_at - timedelta(seconds=3)
            )
            assert before.trigger_count == 0 and before.latest_check is None
            if failed_notice:
                historical = await read_disclosure_monitoring_view(
                    session, source, now=now - timedelta(microseconds=1)
                )
                assert len(historical.triggers) == 2
                assert all(t.notification_failure_reason is None for t in historical.triggers)
                assert all(
                    "notification_closeout_reason" not in t.model_dump()
                    for t in historical.triggers
                )
        assert await business_facts(factory) == before_facts
    finally:
        await application.state.session_factory.kw["bind"].dispose()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [False, "unresolved", "sec_unresolved", "veto", "rollback"])
async def test_native_review_proofs_not_completion_control_sec_view(
    migrated_database_url, monkeypatch, tmp_path, mode
):
    from integration import test_monitor_mixed_increment_pg as native
    from nexus.api import research_disclosure_monitoring as reader
    from nexus.api.research_monitoring import read_monitoring_view
    from nexus.persistence.models.monitoring import MonitorMixedEventReceipt
    from sqlalchemy import select

    if mode == "sec_unresolved":
        from helpers import mixed_stage

        add_fields = mixed_stage.add_mixed_fields

        def sec_first(body, wire):
            add_fields(body, wire)
            if wire["stage"] == "research":
                proposal = next(
                    row["mixed_event_proposal"]
                    for row in body["roles"]
                    if row["role"] == "market_state"
                )
                proposal["items"].sort(key=lambda row: row["kind"] != "disclosure")
            return body

        monkeypatch.setattr(mixed_stage, "add_mixed_fields", sec_first)

    captured_fixture = []
    prepare = native.prepared_materials

    async def capture(*args, **kwargs):
        fixture = await prepare(*args, **kwargs)
        captured_fixture.append(fixture)
        return fixture

    monkeypatch.setattr(native, "prepared_materials", capture)
    await native.test_sealed_price_and_two_filings_admit_one_single_stock_job_and_three_calls(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        "unresolved" if mode == "sec_unresolved" else mode,
    )
    factory, _, _, captured, pointer, batch_id, _ = captured_fixture[0]
    qualified = reader.load_qualified_source
    calls = []

    async def tracked(*args, **kwargs):
        calls.append(kwargs["output_id"])
        return await qualified(*args, **kwargs)

    monkeypatch.setattr(reader, "load_qualified_source", tracked)
    try:
        async with factory() as session:
            source = await session.get(AgentResearchRunRecord, pointer.source_run_id)
            view = await reader.read_disclosure_monitoring_view(
                session, source, now=captured["clock"][0]
            )
            assert view.trigger_count == 2
            assert all(t.batch_id == batch_id and t.usage_status == "known" for t in view.triggers)
            if mode in (False, "unresolved"):
                assert {t.event_review for t in view.triggers} == {"addressed"}, view
                assert view.state == "superseded"
                assert len(calls) == 1  # One exact qualified source for both SEC events.
                proof = await session.scalar(
                    select(MonitorMixedEventReceipt).where(
                        MonitorMixedEventReceipt.trigger_id == view.triggers[0].trigger_id
                    )
                )
                original_hash = proof.review_hash
                original_child = view.triggers[0].run_id
                # Simulate a damaged persisted projection without bypassing immutable DB guards.
                with session.no_autoflush:
                    proof.review_hash = "0" * 64
                    damaged = await reader.read_disclosure_monitoring_view(
                        session, source, now=captured["clock"][0]
                    )
                    item = next(t for t in damaged.triggers if t.trigger_id == proof.trigger_id)
                    assert (item.status, item.event_review, item.run_id, item.usage_status) == (
                        "unknown",
                        "unverified",
                        original_child,
                        "known",
                    )
                    proof.review_hash = original_hash
                if mode == "unresolved":
                    price = await read_monitoring_view(session, source, now=captured["clock"][0])
                    assert price.coverage_reason == "events_unresolved"
            elif mode == "sec_unresolved":
                assert {t.event_review for t in view.triggers} == {"addressed", "unresolved"}
                assert view.state == "withdrawn" and view.coverage_reason == "events_unresolved"
                assert len(calls) == 1
            else:
                assert {t.event_review for t in view.triggers} == {"unverified"}
                assert view.state == "withdrawn"
                assert view.coverage_reason == (
                    "review_unverified" if mode == "veto" else "replacement_rejected"
                )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_daily_sec_proof_overrides_only_when_original_proof_valid(
    migrated_database_url, monkeypatch, tmp_path
):
    from integration import test_monitor_daily_v2_native_pg as native
    from nexus.api import research_disclosure_monitoring as reader
    from nexus.persistence.models.monitoring import MonitorDailyEventReceipt
    from sqlalchemy import func, select

    fixtures = []
    prepare = native.unresolved_then_daily

    async def captured(*args, **kwargs):
        result = await prepare(*args, **kwargs)
        fixtures.append(result)
        return result

    monkeypatch.setattr(native, "unresolved_then_daily", captured)
    await native.test_new_daily_native_consumes_only_qualified_historical_events(
        migrated_database_url, monkeypatch, tmp_path, "addressed"
    )
    factory, _, pointer, _, _, old_run, _, now, _, _ = fixtures[0]
    try:
        async with factory() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            parent = await session.get(AgentResearchRunRecord, pointer.source_run_id)
            view = await reader.read_disclosure_monitoring_view(session, parent, now=now)
            assert view.trigger_count == 2
            assert all(
                t.status == "covered"
                and t.event_review == "addressed"
                and t.usage_status == "known"
                and t.run_id != old_run
                for t in view.triggers
            )
            target = view.triggers[0]
            proof = await session.scalar(
                select(MonitorDailyEventReceipt).where(
                    MonitorDailyEventReceipt.trigger_id == target.trigger_id
                )
            )
            validate = reader.validate_daily_event_receipt

            async def damaged(session, receipt_id):
                return False if receipt_id == proof.id else await validate(session, receipt_id)

            monkeypatch.setattr(reader, "validate_daily_event_receipt", damaged)
            broken = await reader.read_disclosure_monitoring_view(session, parent, now=now)
            damaged_item = next(t for t in broken.triggers if t.trigger_id == target.trigger_id)
            assert (
                damaged_item.status,
                damaged_item.event_review,
                damaged_item.run_id,
                damaged_item.usage_status,
            ) == ("unknown", "unverified", old_run, "known")
            assert sum(t.status == "covered" for t in broken.triggers) == 1
    finally:
        await factory.kw["bind"].dispose()
