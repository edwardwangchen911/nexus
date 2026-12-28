"""Cold input lookahead is optional and can never establish a proof."""

import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.workbench import history_inputs as reader


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["single", "disabled", "overflow", "owner", "manifest"])
async def test_unsupported_lookahead_returns_to_normal_readers(monkeypatch, change):
    owner = object()
    batch = [
        SimpleNamespace(data_snapshot_id=uuid4(), evidence_manifest=[{"id": str(uuid4())}])
        for _ in range({"single": 1, "overflow": 201}.get(change, 2))
    ]
    if change == "manifest":
        batch[0].evidence_manifest *= 101
    db = SimpleNamespace(execute=AsyncMock())

    async def snapshots(statement):
        nonlocal owner
        if change == "owner":
            owner = object()
        return []

    db.scalars = AsyncMock(side_effect=snapshots)
    monkeypatch.setattr(
        reader, "current_daily_sec_parses", lambda _: None if change == "disabled" else owner
    )
    prefetch = AsyncMock()
    monkeypatch.setattr(reader, "prefetch_registrations", prefetch)
    await reader.prefetch_history(db, batch)
    db.execute.assert_not_awaited()
    prefetch.assert_not_awaited()
    if change in {"single", "overflow", "disabled"}:
        db.scalars.assert_not_awaited()


@pytest.mark.asyncio
async def test_lookahead_reads_only_bounded_hints_and_keeps_storage_check(monkeypatch):
    owner = object()
    primary, reference, security, artifact = uuid4(), uuid4(), uuid4(), uuid4()
    run = SimpleNamespace(data_snapshot_id=primary, evidence_manifest=[{"id": str(reference)}])
    context = {"disclosure_monitoring": {"baseline": {"snapshot_id": str(security)}}}
    material = SimpleNamespace(payload={"agent_paper_context": context})
    second = uuid4()
    originals = [
        {"artifact_id": str(artifact), "sha256": "a" * 64},
        {"artifact_id": str(second), "sha256": "d" * 64},
    ]
    linked = SimpleNamespace(payload={"originals": originals})
    trend = SimpleNamespace(
        payload={
            "identity_snapshot_id": str(uuid4()),
            "originals": [{"content_hash": "b" * 64}, None, {"content_hash": "bad"}],
        }
    )
    db = SimpleNamespace(
        scalars=AsyncMock(side_effect=[[material], [linked]]),
        execute=AsyncMock(return_value=[(trend.payload, reader.TRENDS, "c" * 64)]),
    )
    monkeypatch.setattr(reader, "current_daily_sec_parses", lambda _: owner)
    registrations, archives = AsyncMock(), AsyncMock()
    monkeypatch.setattr(reader, "prefetch_registrations", registrations)
    monkeypatch.setattr(reader, "read_archive_registrations", archives)
    assert await reader.prefetch_history(db, [run, run]) == {(reference,)}
    registrations.assert_awaited_once_with(db, {"b" * 64, "c" * 64})
    assert dict(archives.await_args.args[1]) == {artifact: "a" * 64, second: "d" * 64}


@pytest.mark.asyncio
async def test_hint_join_projects_only_values_but_preserves_alias_and_registration_hints(
    monkeypatch,
):
    owner, instrument, ref = object(), uuid4(), uuid4()
    at = datetime(2026, 4, 1, 13, tzinfo=UTC)
    run = SimpleNamespace(
        instrument_id=instrument,
        decision_time=at,
        data_snapshot_id=uuid4(),
        evidence_manifest=[{"id": str(ref), "source": reader.TRENDS}],
    )
    payload = {
        "instrument_id": str(instrument),
        "symbol": "TEST",
        "identity_asof": at.date().isoformat(),
        "originals": [
            {"content_hash": "a" * 64},
            {
                "content_hash": "b" * 64,
                "raw_text": json.dumps({"identity_resolved_at": at.isoformat()}),
            },
        ],
    }
    db = SimpleNamespace(
        scalars=AsyncMock(return_value=[]),
        execute=AsyncMock(return_value=[(payload, reader.TRENDS, "c" * 64)]),
    )
    registrations = AsyncMock()
    monkeypatch.setattr(reader, "current_daily_sec_parses", lambda _: owner)
    monkeypatch.setattr(reader, "prefetch_registrations", registrations)
    hints = reader.Hints()
    assert await reader.prefetch_history(db, [run, run], lookups=hints) == {(ref,)}
    assert hints.aliases == {(instrument, "TEST", at.date(), at)}
    registrations.assert_awaited_once_with(db, {"a" * 64, "b" * 64, "c" * 64})
    db.scalars.assert_awaited_once()
    assert db.scalars.await_args.args[0].column_descriptions[0]["expr"] is reader.DataSnapshot
    db.execute.assert_awaited_once()
    projection = db.execute.await_args.args[0].column_descriptions
    expected = (
        reader.DataSnapshot.payload,
        reader.ResearchEvidenceRef.source,
        reader.ResearchEvidenceRef.content_hash,
    )
    assert all(d["expr"] is column for d, column in zip(projection, expected, strict=True))


@pytest.mark.asyncio
async def test_monitoring_hints_only_extend_the_bounded_snapshot_set(monkeypatch):
    owner = object()
    run = SimpleNamespace(data_snapshot_id=uuid4(), evidence_manifest=[])
    base, independent, increment = uuid4(), uuid4(), uuid4()

    def context(key):
        return {"disclosure_monitoring": {"baseline": {"snapshot_id": str(key)}}}

    snapshots = [
        SimpleNamespace(
            payload={
                "independent_monitor_context": context(independent)
                | {"source_snapshot_id": str(base)}
            }
        ),
        SimpleNamespace(payload={"monitor_context": context(increment)}),
        SimpleNamespace(payload={"independent_monitor_context": {"source_snapshot_id": "bad"}}),
        SimpleNamespace(payload={"monitor_context": context(independent)}),
    ]
    db = SimpleNamespace(scalars=AsyncMock(side_effect=[snapshots, []]))
    monkeypatch.setattr(reader, "current_daily_sec_parses", lambda _: owner)
    monkeypatch.setattr(reader, "prefetch_registrations", AsyncMock())
    assert await reader.prefetch_history(db, [run, run]) == set()
    ids = db.scalars.await_args.args[0].whereclause.right.value
    assert set(ids) == {base, independent, increment}
    db.scalars = AsyncMock(
        return_value=[
            SimpleNamespace(payload={"monitor_context": context(uuid4())}) for _ in range(257)
        ]
    )
    assert await reader.prefetch_history(db, [run, run]) == set()
    db.scalars.assert_awaited_once()
