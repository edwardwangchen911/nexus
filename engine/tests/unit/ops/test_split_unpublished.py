"""The exact pair is bound to a single new SDK activation without changing either receipt."""

import hashlib
import os
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest
from nexus.agents.astra_sdk_profile import SDK_ASTRA_MODEL
from nexus.ops import agent_paper_recovery_activation as activation
from nexus.ops import managed_exit_reconciliation as adapter
from nexus.ops import monitor_unpublished as unpublished
from nexus.ops.split_process import digest
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment

SDK_SCHEMA = "0162_sdk_astra_budget"


@pytest.fixture
def chain(tmp_path, monkeypatch):
    for module in (adapter, unpublished):
        monkeypatch.setattr(module, "CURRENT_MIGRATION_HEAD", SDK_SCHEMA)
    env = tmp_path / "infra/.env.local"
    env.parent.mkdir()
    env.write_bytes(b"fixture")
    config = hashlib.sha256(env.read_bytes()).hexdigest()
    private = tmp_path / ".secrets/nexus-agent-paper"
    private.mkdir(parents=True, mode=0o700)
    (private / "recovery.json").touch()
    boot = str(uuid4())
    settings = EngineSettings.model_construct(
        environment=Environment.DEVELOPMENT,
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        database_url=None,
        agent_paper_account_id=uuid4(),
        agent_paper_candidate_batch_id=uuid4(),
        agent_paper_formal_model_config_id=uuid4(),
        agent_daily_budget_usd=Decimal("43"),
        openai_reasoning_model=SDK_ASTRA_MODEL,
        openai_extraction_model=SDK_ASTRA_MODEL,
        release_revision="c" * 40,
    )

    def attempt(mode, when, rev):
        return dict(
            id=str(uuid4()),
            generation=str(uuid4()),
            runtime_mode=mode,
            at=when,
            boot=boot,
            revision=rev * 40,
            clean_monitor_stop="d" * 64,
            clean_monitor_stop_hold="e" * 64,
            clean_monitor_seal="f" * 64,
        )

    original = attempt("research_only", 300, "a")
    first = attempt("research_only", 500, "b")
    last = attempt("monitor_only", 600, "b")
    successor = attempt("research_only", 700, "c")
    successor["split_recovery_digest"] = "1" * 64
    state = dict(
        root=str(tmp_path),
        env_file=str(env),
        boot=boot,
        active_attempt=original,
        attempt=last,
        attempts=[original, first, last],
        config_hash=config,
        sdk_astra_config_hash=config,
        schema=SDK_SCHEMA,
    )
    manager = SimpleNamespace(
        read=lambda _: state,
        boot_id=lambda: boot,
        stopped_monitor_proof=lambda *_: None,
        clean_monitor_stop=Mock(side_effect=AssertionError),
        split_unpublished_stop=Mock(return_value=(("d" * 64, 400_000_000_000), first, last)),
    )
    service = SimpleNamespace(
        _recovery_module=lambda: manager, _launchctl_inspection=lambda *_: ("inactive", 1)
    )
    monkeypatch.setattr(adapter, "_load_service", lambda _: service)
    monkeypatch.setattr(adapter.subprocess, "run", lambda *_a, **_k: SimpleNamespace(returncode=0))
    monkeypatch.setattr(
        adapter.subprocess,
        "check_output",
        lambda *_a, **_k: f"CURRENT_MIGRATION_HEAD = {SDK_SCHEMA!r}",
    )

    def read(*, target=True):
        if target and state["attempt"] == last:
            state["attempts"].append(successor)
            state["attempt"] = successor
        return adapter.read_clean_monitor_stop(
            tmp_path,
            env,
            same_boot=True,
            checked_config_hash=config,
            pending=successor if target else None,
            profile_settings=settings,
        )

    return SimpleNamespace(**locals())


def test_split_uses_preflight_then_exact_pending_receipt(chain):
    first = chain.read(target=False)
    assert first is not None
    chain.manager.split_unpublished_stop.assert_called_once_with(
        chain.tmp_path, chain.state, pending=None, observed=("inactive", 1)
    )
    effective = chain.read()
    assert effective is not None
    chain.manager.split_unpublished_stop.assert_called_with(
        chain.tmp_path, chain.state, pending=chain.successor, observed=None
    )
    assert first[0] == effective[0] == "d" * 64
    assert (
        first[1]["verified_unpublished_pair"]
        == effective[1]["verified_unpublished_pair"]
        == tuple(
            (UUID(a["id"]), datetime.fromtimestamp(a["at"], tz=UTC))
            for a in (chain.first, chain.last)
        )
    )
    assert first[1]["verified_pair_digest"] is None
    assert effective[1]["verified_pair_digest"] == chain.successor["split_recovery_digest"]
    assert not any(k.startswith("verified") for row in chain.state["attempts"] for k in row)


@pytest.mark.parametrize(
    "failure",
    [
        "manager",
        "scope",
        "boot",
        "head",
        "login",
        "role",
        "order",
        "repeat",
        "replay",
        "seal",
        "hold",
        "stale",
        "version",
        "transition",
        "injection",
        "unknown",
    ],
)
def test_split_rejects_any_change_to_closed_chain(chain, failure):
    c = chain
    if failure == "manager":
        c.manager.split_unpublished_stop.return_value = None
    if failure == "scope":
        c.settings.agent_daily_budget_usd = Decimal("44")
    if failure == "boot":
        c.first["boot"] = "different"
    if failure == "head":
        c.state["schema"] = "other"
    if failure == "login":
        c.state["sdk_astra_config_hash"] = "x" * 64
    if failure == "role":
        c.last["runtime_mode"] = "research_only"
    if failure == "order":
        c.first["at"] = 610
    if failure == "repeat":
        c.last["id"] = c.first["id"]
    if failure == "replay":
        c.original["split_recovery_digest"] = c.successor["split_recovery_digest"]
    if failure == "seal":
        c.first["clean_monitor_seal"] = "1" * 64
    if failure == "hold":
        c.last["clean_monitor_stop_hold"] = "1" * 64
    if failure == "stale":
        c.successor["split_recovery_digest"] = "bad"
    if failure == "version":
        c.last["revision"] = "d" * 40
    if failure == "transition":
        c.state["research_profile_transition"] = {"sdk_astra": True}
    if failure == "injection":
        c.original["verified_unpublished_pair"] = ()
    if failure == "unknown":
        c.state["unconfirmed_exit"] = {"failed": True}
    assert c.read() is None


@pytest.mark.parametrize(
    "change", ["none", "parent", "operation", "identity", "scope", "receipt", "digest"]
)
def test_final_recheck_matches_consumed_attempt_and_exact_child(chain, monkeypatch, change):
    c = chain
    proof = c.read()
    guard = activation.RecoveryActivation(
        c.settings,
        repo_root=c.tmp_path,
        env_file=c.env,
        generation=c.successor["generation"],
        attempt_id=c.successor["id"],
        loaded_config_hash=c.config,
    )
    guard._checked_clean_stop = (*proof, "e" * 64, "f" * 64)
    guard.monitor_replacement = SimpleNamespace(
        unpublished_pair=proof[1]["verified_unpublished_pair"]
    )
    binding = dict(
        attempt=c.successor["id"],
        generation=c.successor["generation"],
        config=c.config,
        parent=os.getpid(),
        revision=c.settings.release_revision,
        account=str(c.settings.agent_paper_account_id),
    )
    if change == "operation":
        binding["attempt"] = c.first["id"]
    if change == "scope":
        binding["config"] = "f" * 64
    if change == "parent":
        binding["parent"] = 0
    identity = digest(binding)
    if change == "identity":
        binding["child"] = 123
    monkeypatch.setattr(activation, "_read", lambda _: binding)

    def revalidate(settings):
        if change == "receipt":
            guard._checked_clean_stop = None
        if change == "digest":
            changed = {**proof[1], "verified_pair_digest": "8" * 64}
            guard._checked_clean_stop = (proof[0], changed, *proof[2:], "e" * 64, "f" * 64)

    monkeypatch.setattr(guard, "_validate", revalidate)
    if change == "none":
        guard.verify_monitor_synthesis_ancestry(split_identity=identity)
    else:
        with pytest.raises(ValueError, match="ACTIVATION_BLOCKED"):
            guard.verify_monitor_synthesis_ancestry(split_identity=identity)


def test_pair_is_strictly_separate_from_legacy_0158(monkeypatch):
    monkeypatch.setattr(unpublished, "CURRENT_MIGRATION_HEAD", SDK_SCHEMA)
    a, b = uuid4(), uuid4()
    begin = datetime.fromtimestamp(200, tz=UTC)
    end = datetime.fromtimestamp(300, tz=UTC)
    pair = ((a, begin), (b, end))
    for bad in (
        None,
        (),
        pair[:1],
        tuple(reversed(pair)),
        ((a, begin), (a, end)),
        ((a, begin), (b, end.replace(tzinfo=None))),
    ):
        with pytest.raises(ValueError, match="SCOPE_INVALID"):
            unpublished.validate_pair(bad)
    assert unpublished.validate_pair(pair) == pair
    for other in ("0158_astra_budget", "0168_formal_manifest"):
        monkeypatch.setattr(unpublished, "CURRENT_MIGRATION_HEAD", other)
        with pytest.raises(ValueError, match="SCOPE_INVALID"):
            unpublished.validate_pair(pair)
