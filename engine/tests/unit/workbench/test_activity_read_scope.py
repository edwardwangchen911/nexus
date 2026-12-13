"""One workbench projection reuses immutable inputs, never results across reads."""

import asyncio
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.monitoring import batch_inputs
from nexus.persistence.models.data import DataArtifact
from nexus.research import identity_sources
from nexus.research.artifact_read_scope import read_archive_registrations, read_artifact
from nexus.workbench import activity_read
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, "error", "cancel"])
async def test_activity_reuses_source_parsing_and_registrations_only_within_read(
    monkeypatch, failure
):
    raw = json.dumps(
        {
            "fields": ["cik", "name", "ticker", "exchange"],
            "data": [[123456, "Example", "AAPL", "Nasdaq"]],
        }
    ).encode()
    parsed = []
    native = identity_sources.parse_identity_source

    def parse(value):
        parsed.append(value)
        return native(value)

    monkeypatch.setattr(identity_sources, "parse_identity_source", parse)
    now = datetime.now(UTC)
    row = DataArtifact(
        id=uuid4(),
        sha256="a" * 64,
        uri="s3://synthetic/a?versionId=fixed",
        byte_size=8,
        mime_type="application/json",
        schema_version="test",
        source="sec",
        observed_at=now,
        available_at=now,
        received_at=now,
        created_at=now,
    )
    session = AsyncSession()
    monkeypatch.setattr(session, "scalar", AsyncMock(return_value=row))
    bodies = []

    async def body(*args, **kwargs):
        bodies.append(len(bodies))
        for _ in range(2):
            assert identity_sources.directory_binding_from_raw(raw, "AAPL") == (
                "0000123456",
                "XNAS",
            )
            assert (await read_artifact(session, "a" * 64)).uri == row.uri
        if failure == "error":
            raise ValueError("READ_REJECTED")
        if failure == "cancel":
            raise asyncio.CancelledError
        return bodies[-1]

    monkeypatch.setattr(activity_read, "_read_activity", body)
    try:
        if failure:
            with pytest.raises(ValueError if failure == "error" else asyncio.CancelledError):
                await activity_read.read_activity(session, read_at=now, decision_session=None)
        else:
            assert (
                await activity_read.read_activity(session, read_at=now, decision_session=None) == 0
            )
        assert len(parsed) == 1 and session.scalar.await_count == 1
        assert session.info == {} and identity_sources._PARSE_SCOPE.get() is None
        failure = None
        assert await activity_read.read_activity(session, read_at=now, decision_session=None) == 1
        assert len(parsed) == 2 and session.scalar.await_count == 2 and len(bodies) == 2
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_activity_uses_one_stage_catalog_per_read_without_sharing_between_reads(monkeypatch):
    from nexus.agents.research_stages.catalog import uses_current_stage_schema

    now = datetime.now(UTC)
    observed = []

    async def inspect_schema(query):
        if str(query) == "SHOW transaction_isolation":
            return "repeatable read"
        if str(query) == "SHOW transaction_read_only":
            return "on"
        assert "nexus_sol_native_route_valid" in str(query)
        observed.append(True)
        return len(observed) == 1

    async def body(session, **kwargs):
        return [await uses_current_stage_schema(session) for _ in range(2)]

    monkeypatch.setattr(activity_read, "_read_activity", body)
    async with AsyncSession() as session, session.begin():
        monkeypatch.setattr(session, "scalar", inspect_schema)
        for expected in (True, False):
            result = await activity_read.read_activity(session, read_at=now, decision_session=None)
            assert result == [expected, expected]
            assert not await uses_current_stage_schema(session)
            assert session.info == {}
        assert len(observed) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    ["same", "live", "write", "task", "store", "transaction", "nested", "pending", "digest"],
)
async def test_activity_frozen_batches_repeat_checks_and_share_only_immutable_registrations(
    monkeypatch, change
):
    now = datetime.now(UTC)
    artifact = dict(
        id=uuid4(),
        sha256="a" * 64,
        uri="s3://synthetic/a?versionId=fixed",
        byte_size=8,
        mime_type="application/json",
        schema_version="test",
        source="sec",
        observed_at=now,
        available_at=now,
        received_at=now,
        created_at=now,
    )
    assemblies = []
    registrations = AsyncMock(return_value=SimpleNamespace(mappings=lambda: [artifact]))

    async def settings(query):
        return {
            "SHOW transaction_isolation": "repeatable read",
            "SHOW transaction_read_only": "off" if change == "write" else "on",
        }[str(query)]

    async def inputs(session, batch, now, *, current_eligibility, **kwargs):
        from nexus.agents.paper_context import can_reuse_batch_registrations

        # A nested byte reader must not silently disable original row reuse.
        eligible = change != "write" and (len(assemblies) % 2 == 0 or change in {"same", "digest"})
        assert can_reuse_batch_registrations(session) is eligible
        assemblies.append(current_eligibility)
        digest = "b" * 64 if change == "digest" and len(assemblies) == 2 else artifact["sha256"]
        rows = await read_archive_registrations(session, [(artifact["id"], digest)])
        if change == "pending" and len(assemblies) == 2:
            assert not rows
        else:
            assert rows[artifact["id"]].uri == artifact["uri"]
        if len(assemblies) % 2 == 0:
            raise batch_inputs.MaterialGap("MONITOR_SOURCE_INVALID")
        return batch

    async def body(session, **kwargs):
        async def read(*, live=False):
            return await batch_inputs._inputs_with_original_reuse(
                session, batch, now, current_eligibility=live
            )

        assert await read() is batch
        if change == "store":
            session.info["sec_exhibit_store"] = object()
        elif change == "transaction":
            next_tx = SimpleNamespace(is_active=True)
            monkeypatch.setattr(session.sync_session, "get_transaction", lambda: next_tx)
        elif change == "nested":
            monkeypatch.setattr(session, "in_nested_transaction", lambda: True)
        elif change == "pending":
            session.add(DataArtifact(**artifact))
        with pytest.raises(batch_inputs.MaterialGap, match="MONITOR_SOURCE_INVALID"):
            if change == "task":
                await asyncio.create_task(read())
            else:
                await read(live=change == "live")

    batch = object()
    monkeypatch.setattr(activity_read, "_read_activity", body)
    monkeypatch.setattr(batch_inputs, "_inputs", inputs)
    async with AsyncSession() as session, session.begin():
        store = object()
        session.info["sec_exhibit_store"] = store
        monkeypatch.setattr(session, "scalar", settings)
        monkeypatch.setattr(session, "execute", registrations)
        await activity_read.read_activity(session, read_at=now, decision_session=None)
        assert assemblies == [False, change == "live"]
        assert registrations.await_count == (1 if change in {"same", "pending"} else 2)
        assert session.info == {"sec_exhibit_store": store}
        if change == "pending":
            session.expunge_all()
        if change == "same":
            await activity_read.read_activity(session, read_at=now, decision_session=None)
            assert registrations.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("write", [False, True])
async def test_trend_registration_reuse_rechecks_uri_and_cutoff(monkeypatch, write):
    from datetime import timedelta
    from hashlib import sha256

    from nexus.research import current_price_trends_storage as trends

    now = datetime.now(UTC)
    location = "s3://synthetic/trends?versionId=first"
    raw = b"synthetic"
    document = SimpleNamespace(
        canonical_bytes=lambda: raw, materialized_at=now, originals=(), available_at=now
    )
    row = DataArtifact(
        id=uuid4(),
        sha256=sha256(raw).hexdigest(),
        uri=location,
        byte_size=len(raw),
        mime_type="application/json",
        schema_version=trends.SCHEMA,
        source=trends.SOURCE,
        observed_at=now,
        available_at=now,
        received_at=now,
        created_at=now,
    )
    registrations = AsyncMock(return_value=[row])

    async def settings(query):
        return {
            "SHOW transaction_isolation": "repeatable read",
            "SHOW transaction_read_only": "off" if write else "on",
        }[str(query)]

    async def body(session, **kwargs):
        check = trends._artifacts_valid
        assert await check(session, document, now, location)
        assert not await check(session, document, now, location.replace("first", "second"))
        assert not await check(session, document, now - timedelta(seconds=1), location)

    monkeypatch.setattr(activity_read, "_read_activity", body)
    async with AsyncSession() as session, session.begin():
        monkeypatch.setattr(session, "scalar", settings)
        monkeypatch.setattr(session, "scalars", registrations)
        for ordinal in (1, 2):
            await activity_read.read_activity(session, read_at=now, decision_session=None)
            assert registrations.await_count == ordinal * (3 if write else 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["frozen", "write", "store_changed"])
async def test_increment_source_rebuilds_once_per_verified_invocation(monkeypatch, mode):
    from nexus.agents.research_job_identity import research_run_job_input_hash
    from nexus.monitoring import admission
    from nexus.monitoring import source_qualification as source
    from nexus.persistence.models.data import DataSnapshot
    from nexus.persistence.models.monitoring import MonitorTrigger
    from nexus.persistence.models.runtime import Job

    now = datetime.now(UTC)
    account, instrument = uuid4(), uuid4()
    run = SimpleNamespace(
        id=uuid4(),
        actor_id="monitor",
        decision_time=now,
        data_snapshot_id=uuid4(),
        instrument_id=instrument,
        pricing_version="original",
        **dict.fromkeys(
            [
                "input_hash",
                "schema_hash",
                "model_hash",
                "prompt_hash",
                "tool_hash",
                "evidence_hash",
            ],
            "a" * 64,
        ),
    )
    job = SimpleNamespace(
        id=uuid4(),
        payload={"run_id": str(run.id)},
        job_type="agent.paper.research",
        schema_version="agent_research_job_v1",
        max_attempts=1,
        manual_retry_count=0,
        scope_kind="instrument",
        scope_id=str(instrument),
        effective_at=now,
        input_hash=research_run_job_input_hash(run),
    )
    trigger = SimpleNamespace(
        id=uuid4(),
        kind="price",
        status="unknown",
        research_run_id=run.id,
        reason="unknown",
        account_id=account,
        instrument_id=instrument,
    )
    member = SimpleNamespace(
        account_id=account,
        instrument_id=instrument,
        batch_id=None,
        trigger_id=trigger.id,
        plan_id=uuid4(),
        job_id=job.id,
        snapshot_id=run.data_snapshot_id,
        research_as_of=now,
        session_date=now.date(),
        reserved_sdk_calls=3,
        daily_sdk_call_limit=9,
        context_hash="b" * 64,
    )
    member.manifest_hash = admission.increment_manifest_hash(member, run, job)
    snapshot = SimpleNamespace(
        source="nexus_price_monitor_increment",
        schema_version="price_monitor_increment_v1",
        payload={},
    )
    context = SimpleNamespace(account_id=account, plan_id=member.plan_id, trigger_checks=[member])
    evidence = SimpleNamespace(content_hash=member.context_hash)

    async def original(session, **kwargs):
        if mode == "store_changed":
            session.info["sec_exhibit_store"] = object()
        return context, evidence

    reads = AsyncMock(side_effect=original)
    monkeypatch.setattr(admission, "read_monitor_context", reads)
    monkeypatch.setattr(source, "read_monitor_context", reads)

    async def body(session, **kwargs):
        options = dict(run=run, output=None, intent=None, account_id=account, now=now)
        # The binding alone is insufficient. An unknown trigger still rejects.
        with pytest.raises(ValueError, match="MONITOR_SOURCE_INVALID"):
            await source._qualify_source(session, **options)
        assert reads.await_count == (1 if mode == "frozen" else 2)
        evidence.content_hash = "d" * 64
        with pytest.raises(ValueError, match="MONITOR_INCREMENT_BINDING_INVALID"):
            await source._qualify_source(session, **options)
        assert reads.await_count == (2 if mode == "frozen" else 3)

    async def scalar(statement):
        return {
            "SHOW transaction_read_only": "off" if mode == "write" else "on",
            "SHOW transaction_isolation": "repeatable read",
        }.get(str(statement), member)

    monkeypatch.setattr(activity_read, "_read_activity", body)
    async with AsyncSession() as session, session.begin():
        monkeypatch.setattr(
            session,
            "get",
            AsyncMock(
                side_effect=lambda model, key: {
                    DataSnapshot: snapshot,
                    Job: job,
                    MonitorTrigger: trigger,
                }[model]
            ),
        )
        monkeypatch.setattr(session, "scalar", scalar)
        monkeypatch.setattr(session, "scalars", AsyncMock(return_value=[trigger]))
        await activity_read.read_activity(session, read_at=now, decision_session=None)
