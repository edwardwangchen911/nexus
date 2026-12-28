from uuid import uuid4

import pytest


@pytest.mark.asyncio
@pytest.mark.parametrize("allowed", [True, False])
async def test_native_final_send_rechecks_prepared_dispositions(monkeypatch, allowed):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.paper import host_probe_state as host
    from nexus.paper import independent_unknown_acceptance
    from nexus.paper import synthesis_prepared_disposition as disposition

    now = datetime.now(UTC)
    account = uuid4()
    monkeypatch.setattr(host, "_host_send_fence", AsyncMock())
    monkeypatch.setattr(host, "latest_probe_state", AsyncMock(return_value=None))
    recheck = AsyncMock(
        side_effect=None if allowed else ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    )
    monkeypatch.setattr(disposition, "require_prepared_dispositions_for_send", recheck)
    monkeypatch.setattr(
        independent_unknown_acceptance, "require_shared_single_sol_send_history", AsyncMock()
    )
    session = SimpleNamespace(scalar=AsyncMock(return_value=now))
    if allowed:
        await host.require_host_send(session, account, native_research=True)
    else:
        with pytest.raises(host.HostSendBlocked):
            await host.require_host_send(session, account, native_research=True)
    recheck.assert_awaited_once_with(session, account, now=now)


def test_source_preserves_original_float_types_without_relaxing_audit_json():
    from datetime import UTC, datetime

    from nexus.audit.canonical import canonical_json
    from nexus.paper.host_probe_state import MonitorSynthesisAncestry
    from nexus.paper.synthesis_prepared_disposition import DispositionSource, _source_json

    now = datetime(2026, 12, 11, tzinfo=UTC)
    source = DispositionSource(
        attempt=uuid4(),
        worker="test-monitor",
        version="test-version",
        source_schema="0154",
        exited_at=now,
        clean_stop="a" * 64,
        maintenance_binding="e" * 64,
        ancestry=MonitorSynthesisAncestry(
            uuid4(),
            "test-root",
            "test-version",
            now,
            "a" * 64,
            "b" * 64,
            uuid4(),
            "c" * 64,
            "d" * 64,
            uuid4(),
        ),
        clean={"ancestry": {"root_exited_at": 1796930000.123456}},
    )
    with pytest.raises(TypeError, match="binary floats"):
        canonical_json(source.model_dump(mode="json"))
    encoded = _source_json(source)
    import json

    legacy = source.model_dump(mode="json")
    legacy["ancestry"] = legacy["ancestry"][:-1]
    assert encoded == json.dumps(legacy, sort_keys=True, separators=(",", ":"), allow_nan=False)
    assert len(json.loads(encoded)["ancestry"]) == 11
    mixed = source.model_copy(
        update={"ancestry": source.ancestry._replace(clean_source={"proof": "original"})}
    )
    mixed_encoded = _source_json(mixed)
    assert mixed_encoded != encoded
    assert json.loads(mixed_encoded)["ancestry"][-1] == {"proof": "original"}
    assert DispositionSource.model_validate_json(mixed_encoded) == mixed
    assert canonical_json({"source_json": encoded})
    assert DispositionSource.model_validate_json(encoded) == source
    assert (
        type(DispositionSource.model_validate_json(encoded).clean["ancestry"]["root_exited_at"])
        is float
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "valid",
        "duplicate",
        "wrong_action",
        "wrong_actor",
        "wrong_schema",
        "future",
        "wrong_cycle",
        "old_acceptance",
    ],
)
async def test_conflicting_disposition_never_reaches_occupancy_proof(monkeypatch, case):
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.paper import synthesis_prepared_disposition as disposition
    from nexus.paper.host_probe_state import MonitorSynthesisAncestry

    account, cycle, run = uuid4(), uuid4(), uuid4()
    now = datetime(2026, 12, 11, tzinfo=UTC)
    source = disposition.DispositionSource(
        attempt=uuid4(),
        worker="test-source",
        version="test-version",
        source_schema="0154",
        exited_at=now - timedelta(minutes=1),
        clean_stop="a" * 64,
        maintenance_binding="e" * 64,
        ancestry=MonitorSynthesisAncestry(
            uuid4(),
            "test-root",
            "test-version",
            now - timedelta(hours=1),
            "a" * 64,
            "b" * 64,
            uuid4(),
            "c" * 64,
            "d" * 64,
            uuid4(),
            "f" * 64,
        ),
    )
    payload = {
        "account_id": str(account),
        "cycle_id": str(cycle),
        "run_id": str(run),
        "budget_preserved": True,
        "old_execution_allowed": False,
        "output_accepted": False,
        "source_json": disposition._source_json(source),
    }
    row = SimpleNamespace(
        action=disposition.ACTION,
        actor_id=disposition.ACTOR,
        schema_version=disposition.SCHEMA,
        occurred_at=now,
        payload=payload.copy(),
    )
    if case == "wrong_action":
        row.action = "other"
    if case == "wrong_actor":
        row.actor_id = "other"
    if case == "wrong_schema":
        row.schema_version = "future-schema"
    if case == "future":
        row.occurred_at += timedelta(seconds=1)
    if case == "wrong_cycle":
        row.payload["cycle_id"] = str(uuid4())
    monkeypatch.setattr(
        disposition,
        "_records",
        AsyncMock(return_value=[row, row] if case == "duplicate" else [row]),
    )
    monkeypatch.setattr(
        disposition.usage,
        "_audits",
        AsyncMock(return_value=[object()] if case == "old_acceptance" else []),
    )
    canonical = AsyncMock()
    monkeypatch.setattr(disposition.usage, "_require_canonical_audit_event", canonical)
    facts = AsyncMock(return_value=payload)
    monkeypatch.setattr(disposition, "_facts", facts)
    if case == "valid":
        assert await disposition.prepared_synthesis_disposed(
            None, cycle_id=cycle, run_id=run, now=now
        )
        canonical.assert_awaited_once_with(None, row)
        facts.assert_awaited_once_with(
            None, account_id=account, cycle_id=cycle, run_id=run, source=source, now=now
        )
    else:
        with pytest.raises(ValueError, match=disposition.BLOCKED):
            await disposition.prepared_synthesis_disposed(None, cycle_id=cycle, run_id=run, now=now)
        canonical.assert_not_awaited()
        facts.assert_not_awaited()
