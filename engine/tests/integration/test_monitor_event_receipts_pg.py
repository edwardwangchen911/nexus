"""Mixed event receipts require original reviews and atomic typed coverage."""

import asyncio
import json
from hashlib import sha256
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

HEAD = "0096_monitor_event_receipts"


async def receipt_table(url):
    engine = create_async_engine(url)
    try:
        async with engine.connect() as conn:
            return await conn.scalar(
                text("SELECT to_regclass('research_monitor_mixed_event_receipts')::text")
            )
    finally:
        await engine.dispose()


def test_empty_receipt_migration_roundtrip(migrated_database_url, monkeypatch):
    assert asyncio.run(receipt_table(migrated_database_url)) is not None
    monkeypatch.setenv("DATABASE_URL", migrated_database_url)
    config = Config(str(Path(__file__).parents[2] / "alembic.ini"))
    command.downgrade(config, "0095_monitor_mixed_increments")
    assert asyncio.run(receipt_table(migrated_database_url)) is None
    command.upgrade(config, HEAD)
    assert asyncio.run(receipt_table(migrated_database_url)) is not None
    command.upgrade(config, "head")
    assert asyncio.run(receipt_table(migrated_database_url)) is not None


@pytest.mark.asyncio
async def test_receipt_canonical_hash_matches_python(migrated_database_url):
    engine = create_async_engine(migrated_database_url)
    try:
        async with engine.connect() as conn:
            for value in (
                {"中文": ["文本😀", 'line\nquote"slash\\', None], "a": True},
                {"z": "\x7f", "a": {"b": 2}},
            ):
                expected = json.dumps(value, sort_keys=True, separators=(",", ":"))
                actual = await conn.scalar(
                    text("SELECT nexus_mixed_receipt_canonical(CAST(:v AS jsonb))"),
                    {"v": json.dumps(value)},
                )
                assert actual == expected
                assert (
                    await conn.scalar(
                        text(
                            "SELECT encode(sha256(convert_to("
                            "nexus_mixed_receipt_canonical(CAST(:v AS jsonb)),'UTF8')),'hex')"
                        ),
                        {"v": json.dumps(value)},
                    )
                    == sha256(expected.encode()).hexdigest()
                )
    finally:
        await engine.dispose()


async def native_result(url, monkeypatch, root, mode):
    import argparse
    from datetime import timedelta
    from uuid import UUID

    from helpers.mixed_stage import (
        add_mixed_fields,
        install_mixed_responses,
        mixed_responses_settings,
    )
    from helpers.monitor_materials import prepared_materials
    from helpers.paper_batch import CALENDAR_ID
    from integration.test_candidate_multistock_path import _set_test_insert_clock
    from integration.test_monitor_increment_pg import append_fresh_inputs
    from nexus.agents import execution
    from nexus.ops.research_monitor import run
    from nexus.persistence.models.agents import (
        AgentDataSnapshotEvidenceRecord,
    )
    from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
    from nexus.persistence.models.data import DataSnapshot
    from nexus.persistence.models.monitoring import MonitorIncrement
    from nexus.persistence.models.runtime import JobLease
    from nexus.worker import run_agent_worker_once
    from sqlalchemy import func, select

    factory, settings, store, captured, pointer, batch, materials = await prepared_materials(
        url, monkeypatch, root
    )
    async with factory() as session:
        later = await session.scalar(select(func.max(JobLease.expires_at))) + timedelta(seconds=1)
    captured["clock"][0] = later
    await _set_test_insert_clock(factory, later)
    await append_fresh_inputs(factory, pointer.instrument_id, later)
    async with factory() as session, session.begin():
        monday = later + timedelta(days=3)
        session.add(
            ExchangeCalendarSessionRecord(
                calendar_authority_id=CALENDAR_ID,
                session=monday.date(),
                decision_at=monday.replace(hour=21),
                market_open_at=monday.replace(hour=13, minute=30),
                market_close_at=monday.replace(hour=20),
            )
        )
    settings, _ = await mixed_responses_settings(url, factory, settings, later)
    admitted = await run(
        settings,
        argparse.Namespace(
            action="admit-batch",
            batch_id=batch,
            materials_snapshot_id=materials,
            calendar_authority_id=CALENDAR_ID,
        ),
    )
    assert admitted["status"] == "admitted", admitted
    async with factory() as session:
        member = await session.scalar(
            select(MonitorIncrement).where(MonitorIncrement.run_id == UUID(admitted["run_id"]))
        )
        frozen = await session.get(DataSnapshot, member.snapshot_id)
        binding = await session.scalar(
            select(AgentDataSnapshotEvidenceRecord).where(
                AgentDataSnapshotEvidenceRecord.data_snapshot_id == member.snapshot_id,
                AgentDataSnapshotEvidenceRecord.source == "nexus_monitor_increment_v2",
            )
        )
    from nexus.domain.evidence import EvidenceRef

    context_ref = EvidenceRef(
        source=binding.source,
        object_id=binding.provider_object_id,
        available_at=binding.available_at,
        location=binding.location,
        content_hash=binding.content_hash,
    ).model_dump(mode="json")
    context = frozen.payload["monitor_context"]
    proposal = {"context_hash": member.context_hash, "items": []}
    for event in context["trigger_checks"]:
        content = next(
            (
                x["snapshot_id"]
                for x in context["materials"]["contents"]
                if event["event_key"].endswith(x["archive"]["entry"]["accession_number"])
            ),
            None,
        )
        proposal["items"].append(
            dict(
                trigger_id=event["trigger_id"],
                kind=event["kind"],
                event_key=event["event_key"],
                status="unresolved"
                if mode in {"all_unresolved", "unresolved_receipt"}
                else "addressed",
                rationale="原件已审阅😀",
                evidence_refs=[context_ref],
                content_snapshot_id=content,
            )
        )
    if mode == "missing_context_ref":
        proposal["items"][0]["evidence_refs"] = []
    if mode == "wrong_member":
        proposal["items"][0]["kind"] = "disclosure"

    def digest(v):
        return sha256(json.dumps(v, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    ph = digest(proposal)
    reviews = {
        role: dict(
            proposal_hash=ph,
            decision="accepted",
            rationale="独立审阅通过",
            evidence_refs=[context_ref],
        )
        for role in ("bear", "evidence_audit")
    }
    if mode == "foreign_review_ref":
        reviews["bear"]["evidence_refs"] = [{**context_ref, "object_id": "not-frozen"}]
    original = execution._append_output

    async def with_original_aux(session, research, **kwargs):
        # This seam deliberately mutates persisted aux to challenge the SQL fences.
        # The model response itself remains valid; the normal producer/reconciler is
        # covered separately and is not replaced by this relational regression.
        role = kwargs["role"]
        payload = dict(kwargs["payload"])
        if role == "market_state":
            payload["mixed_event_proposal"] = proposal
        elif role in reviews:
            payload["mixed_event_review"] = reviews[role]
            if role == "evidence_audit" and mode == "veto":
                payload["vote"] = "oppose"
        elif role == "portfolio" and mode != "unadopted":
            payload["mixed_event_adoption_hash"] = ph
        return await original(session, research, **{**kwargs, "payload": payload})

    monkeypatch.setattr(execution, "_append_output", with_original_aux)
    requests, _ = install_mixed_responses(
        monkeypatch, store, response=add_mixed_fields, fail_on_critique=mode == "unknown"
    )
    assert await run_agent_worker_once(
        settings, job_ids=(member.job_id,), formal_stage_capacity=True
    )
    expected_stages = ["research", "critique"]
    if mode != "unknown":
        expected_stages.append("synthesis")
    assert requests == expected_stages
    async with factory() as session:
        observed_at = await session.scalar(select(func.clock_timestamp()))
    return factory, member, context, ph, digest(reviews), observed_at


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    [
        "valid",
        "missing_kind",
        "wrong_member",
        "unknown",
        "veto",
        "zero_events_partial",
        "all_unresolved",
        "missing_context_ref",
        "foreign_review_ref",
        "unresolved_receipt",
    ],
)
async def test_original_mixed_receipts_and_atomic_coverage(
    migrated_database_url, monkeypatch, tmp_path, mode
):
    from nexus.persistence.models.agents import AgentResearchOutputRecord
    from nexus.persistence.models.monitoring import (
        MonitorCoverageReceipt,
        MonitorMixedEventReceipt,
        MonitorTrigger,
    )
    from sqlalchemy import select, update
    from sqlalchemy.exc import DBAPIError

    factory, member, context, ph, rh, now = await native_result(
        migrated_database_url, monkeypatch, tmp_path, mode
    )
    async with factory() as session:
        output = await session.scalar(
            select(AgentResearchOutputRecord)
            .where(
                AgentResearchOutputRecord.run_id == member.run_id,
                AgentResearchOutputRecord.role.is_(None),
            )
            .order_by(AgentResearchOutputRecord.sequence.desc())
        )

    async def consume():
        async with factory() as session, session.begin():
            await session.execute(
                update(MonitorTrigger)
                .where(MonitorTrigger.batch_id == member.batch_id)
                .values(status="completed")
            )
            for kind in (
                ("price",)
                if mode in {"missing_kind", "zero_events_partial"}
                else ("price", "disclosure")
            ):
                session.add(
                    MonitorCoverageReceipt(
                        account_id=member.account_id,
                        instrument_id=member.instrument_id,
                        run_id=member.run_id,
                        output_id=output.id,
                        kind=kind,
                        prior_plan_id=None,
                        active_plan_id=None,
                        research_as_of=member.research_as_of,
                        observed_at=now,
                        status="gap",
                        reason="MONITOR_NO_NEW_PLAN",
                        quality_status=None,
                    )
                )
            for event in (
                []
                if mode in {"zero_events_partial", "all_unresolved"}
                else context["trigger_checks"]
            ):
                session.add(
                    MonitorMixedEventReceipt(
                        account_id=member.account_id,
                        instrument_id=member.instrument_id,
                        batch_id=member.batch_id,
                        trigger_id=event["trigger_id"],
                        run_id=member.run_id,
                        output_id=output.id,
                        materials_snapshot_id=context["materials_snapshot_id"],
                        context_hash=member.context_hash,
                        proposal_hash=ph,
                        review_hash=rh,
                        observed_at=now,
                    )
                )
            await session.flush()
            await session.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))

    try:
        if mode in {"valid", "all_unresolved"}:
            await consume()
            async with factory() as session:
                assert len(tuple(await session.scalars(select(MonitorMixedEventReceipt)))) == (
                    0 if mode == "all_unresolved" else 3
                )
                receipts = tuple(
                    await session.scalars(
                        select(MonitorCoverageReceipt).where(
                            MonitorCoverageReceipt.run_id == member.run_id
                        )
                    )
                )
                assert {r.kind for r in receipts} == {"price", "disclosure"}
            monkeypatch.setenv("DATABASE_URL", migrated_database_url)
            # The Sol compatibility guard blocks the full chain first. Exercise
            # the older receipt guard independently in its rollback-only test.
            with pytest.raises(
                RuntimeError, match="PLATFORM_SOL_COMPATIBLE_READER_ROLLBACK_REQUIRED"
            ):
                await asyncio.to_thread(
                    command.downgrade,
                    Config(str(Path(__file__).parents[2] / "alembic.ini")),
                    "0095_monitor_mixed_increments",
                )
            from helpers.migration_guard import historical_downgrade_guard

            with pytest.raises(DBAPIError, match="MONITOR_EVENT_HISTORY_DOWNGRADE_FORBIDDEN"):
                await historical_downgrade_guard(
                    migrated_database_url, "0096_monitor_event_receipts"
                )
        else:
            code = {
                "missing_kind": "COVERAGE",
                "zero_events_partial": "COVERAGE",
                "wrong_member": "ITEMS",
                "unknown": "NATIVE",
                "veto": "REVIEW",
                "missing_context_ref": "ITEMS",
                "foreign_review_ref": "REVIEW",
                "unresolved_receipt": "ITEMS",
            }[mode]
            with pytest.raises(DBAPIError, match="MONITOR_EVENT_RECEIPT_" + code + "_INVALID"):
                await consume()
            async with factory() as session:
                assert not tuple(await session.scalars(select(MonitorMixedEventReceipt)))
                assert not tuple(
                    await session.scalars(
                        select(MonitorCoverageReceipt).where(
                            MonitorCoverageReceipt.run_id == member.run_id
                        )
                    )
                )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_legacy_price_admission_ignores_mixed_receipt_guard(
    migrated_database_url, monkeypatch
):
    from integration import test_monitor_mixed_db_pg as legacy

    await legacy.test_legacy_single_price_admission_stays_valid(migrated_database_url, monkeypatch)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "adopted,paired",
    [(False, False), (True, False), (True, True), (False, True), ("unknown", True)],
)
async def test_mixed_plan_requires_atomic_coverage(
    migrated_database_url, monkeypatch, tmp_path, adopted, paired
):
    from datetime import timedelta

    from integration.test_monitor_mixed_db_pg import clone
    from nexus.persistence.models.agents import AgentResearchOutputRecord
    from nexus.persistence.models.monitoring import (
        MonitorCoverageReceipt,
        MonitorMixedEventReceipt,
        MonitorPlan,
        MonitorTrigger,
    )
    from sqlalchemy import select, update
    from sqlalchemy.exc import DBAPIError

    factory, member, context, ph, rh, now = await native_result(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        "unknown" if adopted == "unknown" else "valid" if adopted else "unadopted",
    )
    try:
        async with factory() as session:
            prior = await session.get(MonitorPlan, member.plan_id)
            output = await session.scalar(
                select(AgentResearchOutputRecord)
                .where(
                    AgentResearchOutputRecord.run_id == member.run_id,
                    AgentResearchOutputRecord.role.is_(None),
                )
                .order_by(AgentResearchOutputRecord.sequence.desc())
            )

        async def install():
            async with factory() as session, session.begin():
                plan = clone(
                    prior,
                    generation=prior.generation + 1,
                    predecessor_id=prior.id,
                    source_run_id=member.run_id,
                    source_output_id=output.id,
                    source_hash=output.content_hash,
                    data_snapshot_id=member.snapshot_id,
                    effective_at=now,
                    review_due_at=now + timedelta(minutes=30),
                    valid_until=now + timedelta(hours=1),
                )
                session.add(plan)
                await session.flush()
                if paired:
                    for kind in ("price", "disclosure"):
                        session.add(
                            MonitorCoverageReceipt(
                                account_id=member.account_id,
                                instrument_id=member.instrument_id,
                                run_id=member.run_id,
                                output_id=output.id,
                                kind=kind,
                                prior_plan_id=prior.id if kind == "price" else None,
                                active_plan_id=plan.id if kind == "price" else None,
                                research_as_of=member.research_as_of,
                                observed_at=now,
                                status="installed" if kind == "price" else "gap",
                                reason="MONITOR_TEST_ATOMIC",
                                quality_status=None,
                            )
                        )
                    if adopted is True:
                        await session.execute(
                            update(MonitorTrigger)
                            .where(MonitorTrigger.batch_id == member.batch_id)
                            .values(status="completed")
                        )
                        for event in context["trigger_checks"]:
                            session.add(
                                MonitorMixedEventReceipt(
                                    account_id=member.account_id,
                                    instrument_id=member.instrument_id,
                                    batch_id=member.batch_id,
                                    trigger_id=event["trigger_id"],
                                    run_id=member.run_id,
                                    output_id=output.id,
                                    materials_snapshot_id=context["materials_snapshot_id"],
                                    context_hash=member.context_hash,
                                    proposal_hash=ph,
                                    review_hash=rh,
                                    observed_at=now,
                                )
                            )
                    await session.flush()
                await session.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))

        if paired and adopted is True:
            await install()
        else:
            with pytest.raises(DBAPIError, match="MONITOR_MIXED_PLAN_COVERAGE_INVALID"):
                await install()
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_readonly_batch_validator_is_exact_lock_free_copy(migrated_database_url):
    engine = create_async_engine(migrated_database_url)
    try:
        async with engine.connect() as conn:
            original = await conn.scalar(
                text(
                    "SELECT pg_get_functiondef("
                    "'nexus_monitor_validate_batch_legacy_v1(uuid)'::regprocedure)"
                )
            )
            readonly = await conn.scalar(
                text(
                    "SELECT pg_get_functiondef("
                    "'nexus_monitor_validate_batch_readonly_legacy_v1(uuid)'::regprocedure)"
                )
            )
            assert readonly == original.replace(
                "FUNCTION public.nexus_monitor_validate_batch_legacy_v1(",
                "FUNCTION public.nexus_monitor_validate_batch_readonly_legacy_v1(",
            ).replace(
                "PERFORM 1 FROM public.outbox_events WHERE id=b.outbox_id FOR UPDATE;",
                "PERFORM 1 FROM public.outbox_events WHERE id=b.outbox_id;",
            )
            assert original.count("FOR UPDATE") == 1
            router = await conn.scalar(
                text(
                    "SELECT pg_get_functiondef("
                    "'nexus_monitor_validate_batch_readonly(uuid)'::regprocedure)"
                )
            )
            assert "routing_version='durable_research_v2'" in router
            assert "PERFORM public.sec_research_validate_batch(b)" in router
            legacy_call = "ELSE PERFORM public.nexus_monitor_validate_batch_readonly_legacy_v1(b)"
            assert legacy_call in router
            assert "FOR UPDATE" not in router
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_readonly_batch_revalidates_original_members(
    migrated_database_url, monkeypatch, tmp_path
):
    from integration import test_monitor_mixed_db_pg as legacy
    from sqlalchemy.exc import DBAPIError

    factory, batch, now, context = await legacy.mixed_fixture(
        migrated_database_url, monkeypatch, tmp_path
    )
    try:
        async with factory() as session, session.begin():
            await session.execute(text("SET TRANSACTION READ ONLY"))
            await session.execute(
                text("SELECT nexus_monitor_validate_batch_readonly(:batch)"), {"batch": batch.id}
            )
        # Deliberate corruption producer in this disposable synthetic database only.
        # Do not weaken the production immutable/deferred guards to fabricate damage.
        async with factory() as session, session.begin():
            await session.execute(text("SET LOCAL session_replication_role=replica"))
            await session.execute(
                text("UPDATE research_monitor_batches SET trigger_ids='[]'::jsonb WHERE id=:batch"),
                {"batch": batch.id},
            )
        with pytest.raises(DBAPIError, match="MONITOR_BATCH_MEMBERS_INVALID"):
            async with factory() as session, session.begin():
                await session.execute(text("SET TRANSACTION READ ONLY"))
                await session.execute(
                    text("SELECT nexus_monitor_validate_batch_readonly(:batch)"),
                    {"batch": batch.id},
                )
    finally:
        await factory.kw["bind"].dispose()
