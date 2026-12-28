"""Only an explicit, same-schema host transition can change the Astra channel."""

import hashlib
import importlib.util
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.agents.platform_pricing import ASTRA_MODEL, OFFICIAL_PRICE_URL
from nexus.agents.platform_profile import sol_business_model_fields
from nexus.agents.platform_schema import COMPACT_PLATFORM_UNITS_VERSION
from nexus.ops.agent_paper_recovery_activation import _dispatch_matches
from nexus.ops.research_profile_transition import prepare_profile_transition, proven_source_settings
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.settings import AgentRuntimeMode, EngineSettings
from pydantic import SecretStr
from unit.agents.test_astra_sdk_profile import _row
from unit.agents.test_sol_pricing import sol_price_record

_API = AgentRuntimeMode.RESPONSES
_SDK = AgentRuntimeMode.CODEX_SDK
_STOP = "c" * 64
_SEAL = "e" * 64


def _digest(contents):
    return hashlib.sha256(contents).hexdigest()


def _settings(mode, *, sol=False):
    model = "gpt-6.1-sol" if sol else ASTRA_MODEL
    return EngineSettings.model_construct(
        agent_runtime_mode=mode,
        agent_paper_formal_model_config_id=UUID(int=3 if sol else 2 if mode == _SDK else 1),
        agent_paper_cycle_enabled=True,
        agent_paper_account_id=UUID(int=4),
        agent_paper_candidate_batch_id=UUID(int=5),
        agent_paper_manual_enabled=True,
        openai_reasoning_model=model,
        openai_extraction_model=model,
        agent_daily_budget_usd=Decimal("13.00" if sol else "43.00"),
    )


def _contents(settings):
    return (
        f"AGENT_RUNTIME_MODE={settings.agent_runtime_mode}\n"
        f"NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID={settings.agent_paper_formal_model_config_id}\n"
        f"OPENAI_REASONING_MODEL={settings.openai_reasoning_model}\n"
        f"OPENAI_EXTRACTION_MODEL={settings.openai_extraction_model}\n"
        f"AGENT_DAILY_BUDGET_USD={settings.agent_daily_budget_usd}\n"
        "NEXUS_BARK_ENABLED=false\nOTHER=unchanged\n"
    ).encode()


def _prepare(path, previous, target, *, contents=None, rollback_hash=None):
    source_hash = _digest(_contents(previous))
    contents = _contents(target) if contents is None else contents
    return prepare_profile_transition(
        path,
        contents,
        source_hash,
        target,
        stop=_STOP,
        sdk_source_hash=source_hash if previous.agent_runtime_mode is _SDK else None,
        rollback_hash=rollback_hash,
    )


def _model(settings):
    if settings.agent_runtime_mode is _SDK:
        return _row(id=settings.agent_paper_formal_model_config_id)
    record = sol_price_record()
    if settings.openai_extraction_model == ASTRA_MODEL:
        record.update(
            schema_version="platform-astra-pricing-v1",
            model_id=ASTRA_MODEL,
            source_url=OFFICIAL_PRICE_URL,
            ordinary_input_usd_per_million="8",
            cache_read_usd_per_million="0.4",
            cache_write_30m_usd_per_million="10",
            output_usd_per_million="40",
        )
    return AgentModelConfigRecord(
        id=settings.agent_paper_formal_model_config_id,
        **sol_business_model_fields(record, units_version=COMPACT_PLATFORM_UNITS_VERSION),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "direction", ["subscription", "explicit_api", "legacy_astra", "legacy_sol"]
)
@pytest.mark.parametrize("change", [None, "source", "target", "other", "file"])
async def test_reverse_delta_proves_both_frozen_rows(tmp_path, direction, change):
    previous, target = {
        "subscription": (_settings(_API), _settings(_SDK)),
        "explicit_api": (_settings(_SDK), _settings(_API)),
        "legacy_astra": (_settings(_API, sol=True), _settings(_API)),
        "legacy_sol": (_settings(_API), _settings(_API, sol=True)),
    }[direction]
    path = tmp_path.resolve() / "synthetic"
    contents = _contents(target)
    if change == "other":
        contents = contents.replace(b"unchanged", b"different")
    path.write_bytes(contents)
    path.chmod(0o600)
    proof = _prepare(path, previous, target, contents=contents, rollback_hash=_digest(contents))
    assert proof is not None
    assert proof.sdk_astra == (not direction.startswith("legacy"))
    old, new = _model(previous), _model(target)
    if change in ("source", "target"):
        (old if change == "source" else new).config_hash = "f" * 64
    if change == "file":
        path.write_bytes(contents + b"# changed after check\n")
    rows = {old.id: old, new.id: new}
    session = SimpleNamespace(
        get=AsyncMock(side_effect=lambda cls, key: rows[key]),
        scalars=AsyncMock(return_value=[UUID(int=6), new.id, old.id]),
    )
    if change:
        with pytest.raises(ValueError, match="SCOPE_INVALID"):
            await proven_source_settings(session, proof, target)
    else:
        source = await proven_source_settings(session, proof, target)
        assert source == previous
        assert source is not target


@pytest.mark.parametrize(
    "before,after",
    [
        (b"codex_sdk", b"responses"),
        (b"codex_sdk", b"'codex_sdk'"),
        (b"codex_sdk", b"codex_sdk\nAGENT_RUNTIME_MODE=codex_sdk"),
        (b"codex_sdk", b"codex_sdk\nagent_runtime_mode=codex_sdk"),
        (b"codex_sdk", b"codex_sdk\nAGENT_EXTRACTION_MODEL_ID=ignored"),
        (b"codex_sdk", b"codex_sdk\nAGENT_PAPER_FORMAL_MODEL_CONFIG_ID=ignored"),
        (b"false", b"true"),
        (b"43.00", b"43"),
        (b"gpt-6.3-astra", b"gpt-6.1-sol"),
        (b"unchanged", b"${VAR}"),
    ],
)
def test_noncanonical_or_expanded_sdk_delta_is_rejected(tmp_path, before, after):
    target = _settings(_SDK)
    assert (
        _prepare(
            tmp_path, _settings(_API), target, contents=_contents(target).replace(before, after)
        )
        is None
    )


def test_return_to_api_requires_previous_exact_hash(tmp_path):
    for invalid in ("bad", _digest(_contents(_settings(_SDK)))):
        assert _prepare(tmp_path, _settings(_SDK), _settings(_API), rollback_hash=invalid) is None
    assert _prepare(tmp_path, _settings(_SDK), _settings(_API)) is None
    assert _prepare(tmp_path, _settings(_SDK), _settings(_API, sol=True)) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["valid", "unknown", "different_file", "changed_price", "stale", "corrupt"]
)
async def test_return_to_renewed_api_proves_original_and_exact_terms(tmp_path, case):
    sdk, original = _settings(_SDK), _settings(_API)
    target = original.model_copy(
        update={
            "agent_paper_formal_model_config_id": UUID(int=7),
            "openai_api_key": SecretStr("isolated"),
        }
    )
    old = _model(original)
    record = dict(old.platform_profile["price_record"])
    if case != "stale":
        record.update(
            verified_at="2026-11-09T02:00:00Z",
            expires_at="2026-11-16T02:00:00Z",
            source_evidence_sha256="b" * 64,
        )
    renewed = AgentModelConfigRecord(
        id=UUID(int=7),
        **sol_business_model_fields(record, units_version=COMPACT_PLATFORM_UNITS_VERSION),
    )
    if case == "changed_price":
        renewed.platform_profile["price_record"]["cache_read_usd_per_million"] = "0.5"
    if case == "corrupt":
        old.config_hash = "f" * 64
    prior = _digest(_contents(original) + (b"# different" if case == "different_file" else b""))
    if case == "unknown":
        prior = "a" * 64
    path = tmp_path.resolve() / "synthetic"
    path.write_bytes(_contents(target))
    path.chmod(0o600)
    proof = _prepare(path, sdk, target, rollback_hash=prior)
    assert proof and proof.renewal_from == prior
    rows = {x.id: x for x in (_model(sdk), old, renewed)}
    session = SimpleNamespace(
        get=AsyncMock(side_effect=lambda cls, key: rows.get(key)),
        scalars=AsyncMock(return_value=list(rows)),
    )
    if case == "valid":
        assert await proven_source_settings(session, proof, target) == sdk
        assert target.openai_api_key is not None
    else:
        with pytest.raises(ValueError, match="SCOPE_INVALID|PRICE_RENEWAL_INVALID"):
            await proven_source_settings(session, proof, target)


@pytest.fixture
def manager():
    script = Path(__file__).resolve().parents[4] / "scripts/macos/agent-paper-recovery.py"
    spec = importlib.util.spec_from_file_location("test_sdk_activation_manager", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _state(mode, previous):
    state = {
        "schema": CURRENT_MIGRATION_HEAD,
        "project": "nexus-fosun-live",
        "desired": "disabled",
        "boot": "same",
        "active_attempt": {
            "id": "original",
            "runtime_mode": mode,
            "revision": "a" * 40,
            "clean_monitor_seal": _SEAL,
        },
        "config_hash": _digest(_contents(previous)),
        "stopped_confirmed": True,
    }
    if previous.agent_runtime_mode is _SDK:
        state["sdk_astra_config_hash"] = state["config_hash"]
        state["previous_research_config_hash"] = _digest(_contents(_settings(_API)))
    return state


def test_renewal_bound_through_second_check(manager):
    state = _state("monitor_only", _settings(_SDK))
    target = "8" * 64
    checked = _check(_API) | dict(
        profile_transition=True, sdk_astra_transition=True, checked_config_hash=target
    )

    def stage():
        manager._stage_research_profile(state, checked, (_STOP, 1), target, research_only=True)

    for bad in (None, "7" * 64, state["config_hash"], target):
        checked["renewal_from"] = bad
        with pytest.raises(ValueError, match="BINDING_CHANGED"):
            stage()
    checked["renewal_from"] = state["previous_research_config_hash"]
    stage()
    state["config_hash"] = target
    stage()
    del checked["renewal_from"]
    with pytest.raises(ValueError, match="BINDING_CHANGED"):
        stage()


def _check(mode):
    return {
        "status": "research_only" if mode else "monitor_only",
        "paid_dispatch_ready": mode is _API,
        "subscription_dispatch_ready": mode is _SDK,
        "clean_monitor_stop": _STOP,
        "clean_monitor_seal": _SEAL,
        "clean_monitor_stop_hold": "b" * 64,
        "execution_locked": True,
        "external_requests": 1 if mode is _SDK else 0,
        **({"subscription_probe": "account_limits_only"} if mode is _SDK else {}),
        "migration_head": CURRENT_MIGRATION_HEAD,
    }


@pytest.mark.parametrize("mode", [_SDK, _API, None])
@pytest.mark.parametrize(
    "paid,subscription",
    [(True, True), (True, False), (False, True), (False, False), (0, True), (True, 0)],
)
def test_manager_and_child_require_runtime_specific_mutually_exclusive_dispatch(
    manager, mode, paid, subscription
):
    check = _check(mode) | {
        "paid_dispatch_ready": paid,
        "subscription_dispatch_ready": subscription,
    }
    research = mode is not None
    state = _state("monitor_only", _settings(_SDK))
    legal_bits = (
        (paid is True and subscription is False or paid is False and subscription is True)
        if research
        else paid is False and subscription is False
    )
    assert manager._ready_for_start(check, research_only=research) is (
        legal_bits and (mode is _SDK) == subscription
    )
    assert (
        manager.clean_monitor_readiness(state, (_STOP, 1), check, research_only=research)
        is legal_bits
    )
    assert _dispatch_matches(_settings(mode or _SDK), check, research_only=research) is (
        legal_bits and (mode is _SDK) == subscription
    )


@pytest.mark.parametrize("mode", ["monitor_only", "research_only"])
@pytest.mark.parametrize("target_mode", [_SDK, _API])
@pytest.mark.parametrize(
    "case", ["valid", "changed_schema", "changed_seal", "pending", "changed_channel", "no_proof"]
)
def test_manager_requires_exact_source_stop_and_route(manager, mode, target_mode, case):
    target = _settings(target_mode)
    prior = _settings(_SDK if target_mode is _API else _API)
    state = _state(mode, prior)
    digest = _digest(_contents(target))
    checked = _check(target_mode) | {
        "checked_config_hash": digest,
        "profile_transition": True,
        "sdk_astra_transition": True,
    }
    if case == "changed_schema":
        state["schema"] = "previous_migration"
    if case == "changed_seal":
        checked["clean_monitor_seal"] = "f" * 64
    if case == "pending":
        state["attempt"] = {"id": "pending"}
    if case == "changed_channel":
        checked.update(
            subscription_dispatch_ready=target_mode is _API, paid_dispatch_ready=target_mode is _SDK
        )
    if case == "no_proof":
        del checked["sdk_astra_transition"]

    def stage():
        manager._stage_research_profile(state, checked, (_STOP, 1), digest, research_only=True)

    if case != "valid":
        with pytest.raises(ValueError, match="BINDING_CHANGED"):
            stage()
        assert "research_profile_transition" not in state
        return
    stage()
    assert state["research_profile_transition"] == {
        "source": _digest(_contents(prior)),
        "target": digest,
        "attempt": "original",
        "stop": _STOP,
        "sdk_astra": True,
        "subscription": target_mode is _SDK,
    }
    state["config_hash"] = digest
    stage()
    checked.update(
        subscription_dispatch_ready=target_mode is _API, paid_dispatch_ready=target_mode is _SDK
    )
    with pytest.raises(ValueError, match="BINDING_CHANGED"):
        stage()


@pytest.mark.parametrize(
    "case",
    [
        "stage",
        "activation",
        "different_schema",
        "different_seal",
        "changed_boot",
        "changed_stop",
        "lineage",
        "restored",
        "pending_restore",
    ],
)
def test_manager_and_child_prove_clean_origin_before_sdk_transition(
    tmp_path, monkeypatch, manager, case
):
    from nexus.ops import managed_exit_reconciliation as adapter

    root = tmp_path.resolve()
    path = root / "infra/.env.local"
    path.parent.mkdir()
    dummy = root / ".secrets/nexus-agent-paper/recovery.json"
    dummy.parent.mkdir(parents=True)
    dummy.touch()
    config = _settings(_SDK)
    before = _settings(_API)
    state = _state("monitor_only", before)
    state.update(root=str(root), env_file=str(path), attempts=[])
    restored = case in ("restored", "pending_restore")
    target_hash = _digest(_contents(config))
    proof = (_STOP, 1_000_000_000)
    pending = None
    if case in {"activation", "changed_stop", "restored", "pending_restore"}:
        checked = _check(_SDK) | {
            "checked_config_hash": target_hash,
            "profile_transition": True,
            "sdk_astra_transition": True,
        }
        manager._stage_research_profile(state, checked, proof, target_hash, research_only=True)
        state.update(config_hash=target_hash)
        if case != "restored":
            pending = {"runtime_mode": "research_only", "clean_monitor_stop": _STOP}
            state.update(desired="enabled", attempt=pending)
        if case == "changed_stop":
            state["research_profile_transition"]["stop"] = "b" * 64
    if case == "different_seal":
        del state["active_attempt"]["clean_monitor_seal"]
    if case == "changed_boot":
        state["boot"] = "previous"
    path.write_bytes(_contents(before if restored else config))
    path.chmod(0o600)
    manager.boot_id = lambda: "same"
    manager.read = lambda _: state
    manager.stopped_monitor_proof = lambda *_: proof
    manager.clean_monitor_stop = lambda *_, **kw: proof
    service = SimpleNamespace(
        _recovery_module=lambda: manager,
        _launchctl_inspection=lambda *_: ("stopped", None),
        _reconciliation_module=lambda: SimpleNamespace(
            clean_synthesis_lineage=lambda *_: {"next_parent": "x"} if case == "lineage" else None
        ),
    )
    monkeypatch.setattr(adapter, "_load_service", lambda _: service)
    schema = CURRENT_MIGRATION_HEAD if case != "different_schema" else "previous-schema"
    monkeypatch.setattr(
        adapter,
        "subprocess",
        SimpleNamespace(
            run=lambda *_, **kw: SimpleNamespace(returncode=0),
            check_output=lambda *_, **kw: f"CURRENT_MIGRATION_HEAD = {schema!r}",
        ),
    )
    evidence = adapter.read_clean_monitor_stop(
        root,
        path,
        pending=pending,
        same_boot=not restored,
        checked_config_hash=None if restored else target_hash,
        profile_settings=None if restored else config,
    )
    if case == "restored":
        assert "profile_transition" not in evidence[1]
        manager._stage_research_profile(
            state, _check(None), proof, _digest(_contents(before)), research_only=False
        )
        assert "research_profile_transition" not in state
    elif case in ("stage", "activation"):
        assert evidence[0] == _STOP and evidence[2] == CURRENT_MIGRATION_HEAD
        assert evidence[1]["profile_transition"] == _prepare(path, before, config)
        assert "profile_transition" not in state["active_attempt"]
    else:
        assert evidence is None


@pytest.mark.parametrize(
    "change",
    [
        {"subscription_probe": "inference"},
        {"subscription_probe": None},
        {"external_requests": 2},
        {"external_requests": True},
        {"external_requests": 0},
    ],
)
def test_sdk_activation_requires_one_labeled_limit_probe(manager, change):
    check = _check(_SDK) | change
    assert not manager._ready_for_start(check, research_only=True)
    assert not _dispatch_matches(_settings(_SDK), check, research_only=True)
    assert not manager.ready_to_start(check | {"status": "ready"})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode", ["subscription", "missing_binding", "expired", "paid", "monitor", "changed_count"]
)
async def test_guard_reads_limits_only_for_verified_sdk_research_child(tmp_path, monkeypatch, mode):
    import json
    import sys
    from contextlib import nullcontext

    from nexus.ops import agent_paper_recovery as recovery
    from nexus.ops import agent_paper_recovery_activation as activation
    from nexus.ops import managed_exit_reconciliation as adapter
    from nexus.paper import history_seal
    from unit.ops.test_recovery_activation import state as activation_state

    env, generation, attempt, state_file = activation_state(tmp_path)
    doc = json.loads(state_file.read_text())
    research = mode != "monitor"
    doc["attempt"].update(
        runtime_mode="research_only" if research else "monitor_only",
        clean_monitor_stop=_STOP,
        clean_monitor_stop_hold="b" * 64,
        clean_monitor_seal=_SEAL,
    )
    if mode != "missing_binding":
        doc["sdk_astra_config_hash"] = doc["config_hash"]
    state_file.write_text(json.dumps(doc))
    settings = _settings(_SDK).model_copy(update={"release_revision": doc["revision"]})
    monkeypatch.setattr(activation, "_boot_id", lambda: doc["attempt"]["boot"])
    monkeypatch.setattr(activation, "_service_control_lock", lambda _: nullcontext())
    monkeypatch.setattr(
        adapter,
        "read_clean_monitor_stop",
        lambda *_, **kw: (_STOP, {"runtime_mode": "monitor_only"}, CURRENT_MIGRATION_HEAD, 123),
    )
    monkeypatch.setattr(recovery, "require_research_bark_disabled", lambda _: None)
    monkeypatch.setattr(history_seal, "require_research_intake_processes_quiescent", lambda _: None)
    monkeypatch.setattr(recovery, "require_monitor_replacement_process_quiescence", lambda: None)
    events = []

    async def inspect_origin(*args, **kwargs):
        events.append("origin")
        return SimpleNamespace(sealed_history=_SEAL, clean_synthesis=None)

    async def refresh(effective):
        assert effective is settings
        events.append("limits")
        if mode == "expired":
            raise ValueError("expired")

    async def inspect(effective, **kwargs):
        events.append("readiness")
        return {
            "status": "research_only" if research else "monitor_only",
            "paid_dispatch_ready": mode == "paid",
            "subscription_dispatch_ready": research,
            "external_requests": int(mode == "changed_count"),
        }

    monkeypatch.setitem(
        sys.modules, "nexus.ops.astra_subscription", SimpleNamespace(refresh_subscription=refresh)
    )
    monkeypatch.setattr(recovery, "inspect_monitor_replacement", inspect_origin)
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", inspect)
    guard = activation.make_recovery_guard(
        settings, repo_root=tmp_path, env_file=env, generation=generation, attempt_id=attempt
    )
    if mode in {"subscription", "monitor"}:
        assert await guard(settings) == doc["attempt"]["runtime_mode"]
    else:
        with pytest.raises(ValueError, match="ACTIVATION_BLOCKED"):
            await guard(settings)
    if mode == "missing_binding":
        assert events == []
    elif mode == "monitor":
        assert events == ["origin", "readiness"]
    else:
        assert events == ["origin", "limits"] + ([] if mode == "expired" else ["readiness"])
    if mode == "expired":
        receipt = json.loads(guard.receipt_path.read_text())
        assert receipt["phase"] == "rejected"
        assert receipt["reason"] == "PRE_ACTIVATION_REJECTED"
        assert receipt["failed_stage"] == "subscription_probe"
        assert "expired" not in json.dumps(receipt)
