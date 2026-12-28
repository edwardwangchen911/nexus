"""A budget or model edit alone cannot authorize a restart or clear an old hold."""

from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.agents import platform_native
from nexus.agents.platform_profile import sol_business_model_fields
from nexus.agents.platform_schema import COMPACT_PLATFORM_UNITS_VERSION
from nexus.ops import agent_paper_recovery as recovery
from nexus.ops import managed_exit_reconciliation as exits
from nexus.ops import research_profile_transition as switch
from nexus.paper import history_seal
from nexus.paper.manual_entry import manual_host_scope
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.settings import AgentRuntimeMode, EngineSettings
from unit.agents.test_sol_pricing import sol_price_record

_SOL = ("gpt-6.1-sol", "13.00", UUID(int=11))
_ASTRA = ("gpt-6.3-astra", "43.00", UUID(int=12))


def _env(profile):
    name, budget, model_id = profile
    return (
        f"OTHER=unchanged\nOPENAI_EXTRACTION_MODEL={name}\r\n"
        f"NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID={model_id}\nOPENAI_REASONING_MODEL={name}\n"
        f"AGENT_DAILY_BUDGET_USD={budget}\nNEXUS_BARK_ENABLED=false"
    ).encode()


def _settings(profile):
    name, budget, model_id = profile
    return EngineSettings.model_construct(
        agent_runtime_mode=AgentRuntimeMode.RESPONSES,
        agent_paper_cycle_enabled=True,
        agent_paper_manual_enabled=True,
        agent_paper_account_id=UUID(int=1),
        agent_paper_candidate_batch_id=UUID(int=2),
        database_url="postgresql+asyncpg://127.0.0.1/synthetic",
        openai_reasoning_model=name,
        openai_extraction_model=name,
        agent_daily_budget_usd=Decimal(budget),
        agent_paper_formal_model_config_id=model_id,
    )


def test_compact_proof_requires_the_frozen_hash_model_and_units():
    old = AgentModelConfigRecord(**sol_business_model_fields(sol_price_record()))
    assert not switch._compact(old, _SOL[0])
    compact = AgentModelConfigRecord(
        **sol_business_model_fields(
            sol_price_record(), units_version=COMPACT_PLATFORM_UNITS_VERSION
        )
    )
    assert switch._compact(compact, _SOL[0])
    assert not switch._compact(compact, _ASTRA[0])
    compact.config_hash = "0" * 64
    assert not switch._compact(compact, _SOL[0])


@pytest.fixture
def frozen(monkeypatch, tmp_path):
    records = {
        key: SimpleNamespace(model_id=name, units=COMPACT_PLATFORM_UNITS_VERSION)
        for name, _, key in (_SOL, _ASTRA)
    }
    db = AsyncMock(info={})
    db.get.side_effect = lambda _, key: records.get(key)
    db.scalars.return_value = [UUID(int=99), _SOL[2], _ASTRA[2]]

    @asynccontextmanager
    async def begin():
        yield db

    factory = SimpleNamespace(begin=begin, kw={"bind": AsyncMock()})
    monkeypatch.setattr(recovery, "session_factory", lambda _: factory)
    monkeypatch.setattr(switch, "sol_business_units_version", lambda model: model.units)
    return records, db, tmp_path / "synthetic.env"


async def _verify(frozen, contents, source_digest, target_settings, rollback_hash=None):
    _, session, env = frozen
    env.write_bytes(contents)
    env.chmod(0o600)
    proof = switch.prepare_profile_transition(
        env, contents, source_digest, target_settings, stop="a" * 64, rollback_hash=rollback_hash
    )
    if proof is None:
        return None
    try:
        return await switch.proven_source_settings(session, proof, target_settings)
    except ValueError:
        return None


@pytest.mark.asyncio
@pytest.mark.parametrize("reverse", (False, True))
@pytest.mark.parametrize(
    "fault",
    [None, "digest", "source", "target", "source_units", "target_units", "budget", "binding"],
)
async def test_only_the_exact_two_frozen_models_and_their_budgets_match(frozen, reverse, fault):
    records, _, _ = frozen
    source, target = (_ASTRA, _SOL) if reverse else (_SOL, _ASTRA)
    settings = _settings(target)
    original = _env(source)
    if fault == "source":
        del records[source[2]]
    if fault == "target":
        del records[target[2]]
    if fault == "source_units":
        records[source[2]].units = "legacy"
    if fault == "target_units":
        records[target[2]].units = "legacy"
    if fault == "budget":
        settings = settings.model_copy(update={"agent_daily_budget_usd": Decimal(source[1])})
    if fault == "binding":
        settings = settings.model_copy(update={"agent_paper_formal_model_config_id": source[2]})
    if fault == "digest":
        original += b"\n"
    restored = await _verify(
        frozen, _env(target), sha256(original).hexdigest(), settings, sha256(_env(_SOL)).hexdigest()
    )
    assert (restored is not None) == (fault is None)
    if fault is None:
        assert restored == _settings(source)
        assert settings == _settings(target)


@pytest.mark.asyncio
async def test_rollback_only_accepts_the_exact_previous_sol_file(frozen):
    for wrong in (None, sha256(_env(_SOL) + b"\n").hexdigest()):
        assert (
            await _verify(
                frozen, _env(_SOL), sha256(_env(_ASTRA)).hexdigest(), _settings(_SOL), wrong
            )
            is None
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "extra",
    [
        b"OPENAI_REASONING_MODEL=gpt-6.3-astra",
        b"export OPENAI_EXTRACTION_MODEL = other",
        b"openai_extraction_model=other",
        b"AGENT_EXTRACTION_MODEL_ID=other",
        b"AGENT_REASONING_MODEL_ID=other",
        b"AGENT_PAPER_FORMAL_MODEL_CONFIG_ID=ignored",
        b"'AGENT_DAILY_BUDGET_USD'=43.00",
        b"OTHER=${OPENAI_REASONING_MODEL}",
    ],
)
async def test_even_unchanged_ambiguous_assignments_are_rejected(frozen, extra):
    suffix = b"\n" + extra + b"\n"
    assert not await _verify(
        frozen, _env(_ASTRA) + suffix, sha256(_env(_SOL) + suffix).hexdigest(), _settings(_ASTRA)
    )
    frozen[1].get.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("old", "new"),
    [
        (b"unchanged", b"extra-change"),
        (b"43.00", b"43"),
        (b"43.00", b"13.00"),
        (b"43.00", b"43.00 # comment"),
        (b"gpt-6.3-astra", b"gpt-6.1-sol"),
        (b"false", b"true"),
        (b"\r\n", b"\n"),
        (b"OPENAI_EXTRACTION_MODEL", b"export OPENAI_EXTRACTION_MODEL"),
    ],
)
async def test_partial_or_additional_changes_fail_even_with_a_registered_target(frozen, old, new):
    assert not await _verify(
        frozen, _env(_ASTRA).replace(old, new, 1), sha256(_env(_SOL)).hexdigest(), _settings(_ASTRA)
    )


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "boot",
        "pending",
        "unconfirmed",
        "monitor",
        "unbound",
        "dirty",
        "changed",
        "stale_stop",
        "stale_attempt",
        "wrong_target",
    ],
)
@pytest.mark.asyncio
async def test_only_a_clean_same_boot_research_stop_can_use_the_transition(
    tmp_path, monkeypatch, frozen, fault
):
    control = tmp_path / ".secrets/nexus-agent-paper"
    control.mkdir(parents=True)
    (control / "recovery.json").touch()
    env = tmp_path / "infra/.env.local"
    env.parent.mkdir()
    candidate = _env(_ASTRA)
    env.write_bytes(candidate)
    env.chmod(0o600)
    state = {
        "root": str(tmp_path),
        "env_file": str(env),
        "project": "nexus-fosun-live",
        "desired": "disabled",
        "boot": "old" if fault == "boot" else "current",
        "attempt": None,
        "stopped_confirmed": fault != "unconfirmed",
        "active_attempt": {
            "revision": "a" * 40,
            "id": str(UUID(int=100)),
            "runtime_mode": "monitor_only" if fault == "monitor" else "research_only",
        },
        "config_hash": sha256(_env(_SOL)).hexdigest(),
        "attempts": [],
    }
    proof = ("b" * 64, 1_000_000_000)
    manager = SimpleNamespace(
        read=lambda root: state,
        boot_id=lambda: "current",
        stopped_monitor_proof=lambda *_: None if fault == "dirty" else proof,
        clean_monitor_stop=lambda *_, **__: proof,
    )
    service = SimpleNamespace(
        _recovery_module=lambda: manager,
        _launchctl_inspection=lambda *_: ("stopped", None),
    )
    monkeypatch.setattr(exits, "_load_service", lambda _: service)
    monkeypatch.setattr(exits.subprocess, "run", lambda *_, **__: SimpleNamespace(returncode=0))
    monkeypatch.setattr(
        exits.subprocess, "check_output", lambda *_, **__: 'CURRENT_MIGRATION_HEAD = "fixture"'
    )
    if fault == "changed":

        def change_file(_):
            env.write_bytes(candidate + b"\n")
            return [_SOL[2]]

        frozen[1].scalars.side_effect = change_file

    def read(pending=None):
        return exits.read_clean_monitor_stop(
            tmp_path,
            env,
            pending=pending,
            same_boot=True,
            checked_config_hash=sha256(candidate).hexdigest(),
            profile_settings=None if fault == "unbound" else _settings(_ASTRA),
        )

    first = read({} if fault == "pending" else None)
    assert state["config_hash"] == sha256(_env(_SOL)).hexdigest()
    if fault in {"boot", "pending", "unconfirmed", "monitor", "unbound", "dirty"}:
        assert first is None
        return
    assert first is not None
    assert "profile_transition" not in state["active_attempt"]

    monkeypatch.setattr(platform_native, "native_runtime_matches", lambda _: True)
    monkeypatch.setattr(recovery, "native_runtime_matches", lambda _: True)
    origin_hash = AsyncMock(return_value="e" * 64)
    monkeypatch.setattr(recovery, "monitor_only_origin_hash", origin_hash)
    monkeypatch.setattr(history_seal, "terminal_proof_read_scope", lambda _: nullcontext())
    monkeypatch.setattr(history_seal, "read_aapl_monitor_seal", AsyncMock(return_value=None))
    frozen[1].scalar.return_value = datetime(2026, 12, 14, tzinfo=UTC)

    async def inspect(evidence):
        replacement = await recovery.inspect_monitor_replacement(
            _settings(_ASTRA),
            evidence[1],
            source_schema=evidence[2],
            exited_at=evidence[3],
            clean_stop=evidence[0],
        )
        assert replacement.worker.endswith(":manual:" + manual_host_scope(_settings(_SOL)))
        assert not replacement.worker.endswith(":manual:" + manual_host_scope(_settings(_ASTRA)))
        assert "REPEATABLE READ READ ONLY" in str(frozen[1].execute.await_args_list[0].args[0])

    if fault == "changed":
        with pytest.raises(ValueError, match="SCOPE_INVALID"):
            await inspect(first)
        origin_hash.assert_not_awaited()
        return
    await inspect(first)

    # Same code used by the manager before it replaces state.config_hash.
    module = _manager()
    target_hash = sha256(candidate).hexdigest()
    checked = {
        "clean_monitor_stop": proof[0],
        "checked_config_hash": target_hash,
        "profile_transition": True,
    }
    module._stage_research_profile(state, checked, proof, target_hash, research_only=True)
    state.update(config_hash=target_hash, desired="enabled")
    staged = state["research_profile_transition"]
    if fault in {"stale_stop", "stale_attempt", "wrong_target"}:
        staged[
            {"stale_stop": "stop", "stale_attempt": "attempt", "wrong_target": "target"}[fault]
        ] = "wrong"
        assert read() is None
        return
    second = read()
    assert second == first
    await inspect(second)
    pending = {"runtime_mode": "research_only", "clean_monitor_stop": proof[0]}
    state.update(attempt=pending, stopped_confirmed=False)
    child = read(pending)
    assert child == first
    await inspect(child)
    assert origin_hash.await_count == 3
    del frozen[0][_SOL[2]]
    with pytest.raises(ValueError, match="SCOPE_INVALID"):
        await inspect(child)


def _manager():
    return _real_service(Path(__file__).resolve().parents[4])._recovery_module()


_real_service = exits._load_service


def test_interrupted_prelaunch_install_only_allows_exact_restore():
    module = _manager()
    state = {
        "active_attempt": {"id": "active", "runtime_mode": "research_only"},
        "config_hash": "a" * 64,
        "stopped_confirmed": True,
    }
    proof = ("d" * 64, 1)
    target = "c" * 64
    checked = {
        "clean_monitor_stop": proof[0],
        "profile_transition": True,
        "checked_config_hash": target,
    }
    module._stage_research_profile(state, checked, proof, target, research_only=True)
    state["config_hash"] = target
    checked.pop("profile_transition")
    checked["checked_config_hash"] = "e" * 64
    with pytest.raises(ValueError, match="BINDING_CHANGED"):
        module._stage_research_profile(state, checked, proof, "e" * 64, research_only=True)
    checked["checked_config_hash"] = "a" * 64
    module._stage_research_profile(state, checked, proof, "a" * 64, research_only=True)
    assert "research_profile_transition" not in state
