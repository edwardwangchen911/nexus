"""Clean SEC successors retain their original combination proof in maintenance."""

import hashlib
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from nexus.ops import managed_exit_reconciliation as adapter
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD


@pytest.fixture
def archive(tmp_path, monkeypatch):
    env = tmp_path / "env"
    env.write_bytes(b"SYNTHETIC_CONFIG=1\n")
    attempt = {"id": "clean-successor", "runtime_mode": "monitor_only"}
    lineage = {"ancestry": {"root_digest": "a" * 64}, "links": []}
    state = dict(
        root=str(tmp_path),
        env_file=str(env),
        boot="same-boot",
        project="nexus-fosun-live",
        schema=CURRENT_MIGRATION_HEAD,
        config_hash=hashlib.sha256(env.read_bytes()).hexdigest(),
        desired="maintenance",
        active_attempt=attempt,
    )
    manager = SimpleNamespace(
        read=lambda _: state,
        boot_id=lambda: "same-boot",
        clean_monitor_stop=Mock(return_value=("b" * 64, 1_000_000_000)),
    )
    reconciliation = SimpleNamespace(
        archived_synthesis_ancestry=Mock(return_value=None),
        clean_synthesis_lineage=Mock(return_value=lineage),
    )
    service = SimpleNamespace(
        _recovery_module=lambda: manager,
        _reconciliation_module=lambda: reconciliation,
    )
    monkeypatch.setattr(adapter, "_load_service", lambda _: service)
    return tmp_path, env, state, manager, reconciliation, lineage


def test_clean_successor_uses_verified_lineage_without_forging_abnormal_exit(archive):
    root, env, state, manager, reconciliation, lineage = archive
    result = adapter.archived_synthesis_maintenance_source(root, env)
    assert result == (
        state["active_attempt"],
        "b" * 64,
        datetime.fromtimestamp(1, UTC),
        {"clean_synthesis": lineage},
    )
    reconciliation.clean_synthesis_lineage.assert_called_once_with(
        root, state, state["active_attempt"]
    )
    assert "exit_reconciliation_sha256" not in state["active_attempt"]
    manager.clean_monitor_stop.assert_called_once()


@pytest.mark.parametrize(
    "field,value",
    [
        ("desired", "enabled"),
        ("boot", "old-boot"),
        ("config_hash", "0" * 64),
        ("schema", "old-schema"),
    ],
)
def test_clean_lineage_never_replaces_maintenance_identity_checks(archive, field, value):
    root, env, state, *_ = archive
    state[field] = value
    with pytest.raises(ValueError, match="SCOPE_INVALID"):
        adapter.archived_synthesis_maintenance_source(root, env)


def test_missing_clean_lineage_is_not_an_eligible_source(archive):
    root, env, _, _, reconciliation, _ = archive
    reconciliation.clean_synthesis_lineage.return_value = None
    assert adapter.archived_synthesis_maintenance_source(root, env) is None


def test_direct_archive_retains_original_shape(archive):
    root, env, state, _, reconciliation, _ = archive
    state["active_attempt"]["exit_reconciliation_sha256"] = "c" * 64
    reconciliation.archived_synthesis_ancestry.return_value = {"root": "original"}
    assert adapter.archived_synthesis_maintenance_source(root, env)[3] == {"root": "original"}
    reconciliation.clean_synthesis_lineage.assert_not_called()


@pytest.mark.parametrize("digest", [None, "", False, [], "bad", "a" * 63])
def test_invalid_direct_pointer_never_downgrades_to_clean(archive, digest):
    root, env, state, _, reconciliation, _ = archive
    state["active_attempt"]["exit_reconciliation_sha256"] = digest
    with pytest.raises(ValueError, match="SCOPE_INVALID"):
        adapter.archived_synthesis_maintenance_source(root, env)
    reconciliation.clean_synthesis_lineage.assert_not_called()


def test_conflicting_source_markers_are_rejected(archive):
    root, env, state, _, reconciliation, _ = archive
    state["active_attempt"].update(exit_reconciliation_sha256="c" * 64, clean_synthesis_parent={})
    with pytest.raises(ValueError, match="SCOPE_INVALID"):
        adapter.archived_synthesis_maintenance_source(root, env)
    reconciliation.clean_synthesis_lineage.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["valid", "invalid_lineage", "wrong_run"])
async def test_native_maintenance_rechecks_clean_database_lineage(tmp_path, monkeypatch, outcome):
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from nexus.agents import platform_native, platform_profile
    from nexus.ops import agent_paper_loop, agent_paper_recovery
    from nexus.paper import host_probe_state as host
    from nexus.paper import synthesis_usage_acceptance as maintenance
    from nexus.settings import EngineSettings

    account, cycle, run, model_id, attempt = (uuid4() for _ in range(5))
    settings = EngineSettings(agent_paper_account_id=account)
    model = SimpleNamespace(platform_profile={})
    session = SimpleNamespace(
        get=AsyncMock(
            side_effect=[SimpleNamespace(cycle_id=cycle, model_config_id=model_id), model]
        ),
        scalar=AsyncMock(return_value=None),
    )
    source = (
        {"id": str(attempt), "revision": "a" * 40},
        "b" * 64,
        datetime(2026, 12, 11, tzinfo=UTC),
        {"clean_synthesis": {"ancestry": {"root": "verified"}, "links": []}},
    )
    monkeypatch.setattr(platform_native, "native_runtime_matches", lambda _: True)
    monkeypatch.setattr(platform_profile, "sol_business_model_matches", lambda _: True)
    monkeypatch.setattr(host, "latest_probe_state", AsyncMock(return_value=None))
    monkeypatch.setattr(host, "monitor_only_origin_hash", AsyncMock(return_value="origin"))
    monkeypatch.setattr(
        agent_paper_loop, "agent_paper_host_identity", lambda *a, **k: ("worker", "version")
    )
    resolved = object()
    resolve = Mock(return_value=resolved)
    monkeypatch.setattr(agent_paper_recovery, "resolve_monitor_synthesis_ancestry", resolve)
    monkeypatch.setattr(maintenance, "_read_native_maintenance_source", lambda *a: source)
    original = AsyncMock(side_effect=AssertionError("must validate clean edges"))
    monkeypatch.setattr(host, "inspect_monitor_synthesis_successor", original)
    hold = maintenance.MonitorSynthesisHold(
        cycle, uuid4() if outcome == "wrong_run" else run, "c" * 64
    )
    verify = AsyncMock(return_value=("digest", "seal", hold, "parent"))
    if outcome == "invalid_lineage":
        verify.side_effect = ValueError("HOST_READ_PROBE_STATE_INVALID")
    monkeypatch.setattr(host, "inspect_clean_monitor_synthesis", verify)
    options = dict(
        account_id=account,
        cycle_id=cycle,
        run_id=run,
        settings=settings,
        repo_root=tmp_path,
        env_file=tmp_path / "env",
        now=source[2],
    )
    if outcome == "valid":
        assert await maintenance._native_maintenance_source(session, **options) == source
    else:
        with pytest.raises(ValueError):
            await maintenance._native_maintenance_source(session, **options)
    original.assert_not_awaited()
    verify.assert_awaited_once()
    checked = verify.await_args.kwargs
    assert checked["clean_stop"] == source[1]
    assert checked["attempt"] == attempt and checked["direct_origin"] == "origin"
    assert checked["lineage"].ancestry is resolved
    assert checked["lineage"].source == source[3]["clean_synthesis"]
    assert checked["source_schema"] == CURRENT_MIGRATION_HEAD
