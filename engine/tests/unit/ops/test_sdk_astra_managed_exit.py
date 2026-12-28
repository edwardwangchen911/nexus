"""The activated SDK research host can yield only its original, restricted v6 proof."""

import hashlib
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest
from nexus.agents.astra_sdk_profile import SDK_ASTRA_MODEL
from nexus.ops import agent_paper_recovery as recovery
from nexus.ops import managed_exit_reconciliation as adapter
from nexus.paper.manual_entry import manual_host_scope
from nexus.settings import AgentRuntimeMode, EngineSettings

SDK_SCHEMA = "0162_sdk_astra_budget"


@pytest.fixture
def sdk_exit(tmp_path, monkeypatch):
    from nexus.ops import sdk_execution_close

    for module in (adapter, recovery, sdk_execution_close):
        monkeypatch.setattr(module, "CURRENT_MIGRATION_HEAD", SDK_SCHEMA)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path / "home"))
    service = adapter._load_service(Path(__file__).resolve().parents[4])
    manager = service._recovery_module()
    helper = service._reconciliation_module()
    monkeypatch.setattr(adapter, "_load_service", lambda _: service)
    monkeypatch.setattr(service, "_recovery_module", lambda: manager)
    monkeypatch.setattr(service, "_launchctl_inspection", lambda *_: ("inactive", 1))
    monkeypatch.setattr(service, "_checkout_revision", lambda _: "b" * 40)
    monkeypatch.setattr(manager, "boot_id", lambda: str(UUID(int=4)))
    monkeypatch.setattr(manager, "process", lambda _: None)
    settings = EngineSettings.model_construct(
        database_url="postgresql+asyncpg://local@127.0.0.1/test",
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        agent_paper_cycle_enabled=True,
        agent_paper_manual_enabled=True,
        agent_paper_account_id=UUID(int=1),
        agent_paper_candidate_batch_id=UUID(int=2),
        agent_paper_formal_model_config_id=UUID(int=3),
        release_revision="b" * 40,
        openai_extraction_model=SDK_ASTRA_MODEL,
        openai_reasoning_model=SDK_ASTRA_MODEL,
        agent_daily_budget_usd=Decimal("43"),
    )
    root = tmp_path
    env = root / "env"
    env.write_bytes(b"NEXUS_BARK_ENABLED=false\n")
    project = "nexus-fosun-live"
    attempt = {
        "at": 100.0,
        "id": str(UUID(int=5)),
        "generation": str(UUID(int=6)),
        "boot": manager.boot_id(),
        "revision": "a" * 40,
        "runtime_mode": "research_only",
        "clean_monitor_seal": "d" * 64,
        "clean_monitor_stop": "c" * 64,
        "clean_monitor_stop_hold": "e" * 64,
    }
    state = {
        **manager.binding(service, root, env, project),
        "revision": attempt["revision"],
        "boot": attempt["boot"],
        "generation": str(UUID(int=7)),
        "schema": SDK_SCHEMA,
        "version": 1,
        "desired": "maintenance",
        "checked_at": 200.0,
        "failure_streak": 0,
        "instance": {"pid": 123, "started": "original"},
        "attempts": [attempt],
        "active_attempt": attempt,
        "attempt": None,
        "sdk_astra_config_hash": hashlib.sha256(env.read_bytes()).hexdigest(),
        "rejected_sdk_transition": {"attempt": str(UUID(int=9))},
    }
    directory = service._private_directory(root)
    activation = directory / f"recovery-activation-{attempt['id']}.json"
    helper._publish(
        activation,
        {
            **{key: attempt[key] for key in ("boot", "generation", "revision")},
            "version": 1,
            "attempt_id": attempt["id"],
            "phase": "exited",
            "reason": "unclassified",
            "exit_code": "AGENT_PAPER_LOOP_RESULT_UNKNOWN",
            "pid": 123,
            "process_started": "original",
        },
    )
    ready = {
        "status": "monitor_only",
        "blocking_codes": [],
        "paid_dispatch_ready": False,
        "subscription_dispatch_ready": False,
        "execution_locked": True,
        "external_requests": 0,
        "scope_hash": manual_host_scope(settings),
        "migration_head": SDK_SCHEMA,
    }
    events = []
    origin = SimpleNamespace(digest="f" * 64)

    async def inspect(config, original, **kwargs):
        assert config is settings and original == attempt
        assert kwargs["research_exit"] is True
        assert kwargs["source_schema"] == SDK_SCHEMA
        assert kwargs["source_exit_hash"] == hashlib.sha256(activation.read_bytes()).hexdigest()
        assert kwargs["exited_at"] == datetime.fromtimestamp(activation.stat().st_mtime, UTC)
        assert kwargs.get("expected") == (origin.digest if "inspect" in events else None)
        events.append("inspect")
        return origin

    async def canonical(config, *, sealed_monitor):
        assert config is settings and sealed_monitor is origin
        events.append("canonical")
        return ready

    monkeypatch.setattr(recovery, "inspect_monitor_replacement", inspect)
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", canonical)
    monkeypatch.setattr(recovery, "require_research_bark_disabled", lambda _: events.append("bark"))
    monkeypatch.setattr(
        recovery, "require_monitor_replacement_process_quiescence", lambda: events.append("idle")
    )
    monkeypatch.setattr(
        recovery, "require_recovery_process_quiescence", lambda: pytest.fail("ordinary exit")
    )
    args = {
        "repo_root": root,
        "env_file": env,
        "project": project,
        "monitor_research_exit_attempt_id": UUID(attempt["id"]),
    }
    manager.write(root, state)
    return SimpleNamespace(
        manager=manager,
        helper=helper,
        state=state,
        settings=settings,
        args=args,
        events=events,
        proof=helper._proof_path(root, attempt["id"]),
        ready=ready,
        service=service,
    )


def test_sdk_abnormal_exit_checks_twice_and_publishes_only_monitor_origin(sdk_exit, tmp_path):
    case = sdk_exit
    for check, expected in [
        (True, "eligible_at_check"),
        (False, "reconciled"),
        (False, "already_reconciled"),
    ]:
        case.events.clear()
        result = adapter.reconcile_managed_exit(case.settings, check_only=check, **case.args)
        assert result["status"] == expected, (result, case.events)
        assert result["external_requests"] == 0 and result["execution_locked"] is True
        assert case.events == ["bark", "idle", "inspect", "canonical", "bark", "idle", "inspect"]
        if check:
            assert not case.proof.exists() and case.manager.read(tmp_path) == case.state
    state = case.manager.read(tmp_path)
    assert state["rejected_sdk_transition"] == case.state["rejected_sdk_transition"]
    proof = case.helper._bound_proof(tmp_path, state)
    assert proof["version"] == 6 and proof["replay_authorized"] is False
    assert proof["observed_readiness"] == case.ready
    source, origin, _ = case.helper.monitor_replacement_origin(tmp_path, state, "b" * 40)
    assert source["revision"] == "a" * 40 and origin == "f" * 64
    assert case.manager.ready_to_start(case.ready)


def test_legacy_sdk_recovery_rejects_formal_manifest(sdk_exit, tmp_path, monkeypatch):
    monkeypatch.setattr(adapter, "CURRENT_MIGRATION_HEAD", "0168_formal_manifest")
    assert_denied(sdk_exit, tmp_path)
    assert sdk_exit.events == []


def assert_denied(case, root):
    result = adapter.reconcile_managed_exit(case.settings, check_only=False, **case.args)
    assert result["status"] == "blocked" and result["external_requests"] == 0
    assert not case.proof.exists() and "exit_reconciliation" not in case.manager.read(root)


@pytest.mark.parametrize(
    ("section", "changes"),
    [
        ("args", {"monitor_research_exit_attempt_id": None}),
        ("args", {"monitor_research_exit_attempt_id": UUID(int=90)}),
        ("args", {"project": "nexus"}),
        ("args", {"target_model_config_id": UUID(int=91)}),
        ("args", {"record_original_nvda_proof": "a" * 64}),
        ("args", {"quiesce_sec_capture_id": UUID(int=92)}),
        ("state", {"sdk_astra_config_hash": "b" * 64}),
        ("state", {"sdk_astra_config_hash": None}),
        ("state", {"research_profile_transition": {}}),
        ("state", {"schema": "0158_astra_budget"}),
        ("state", {"boot": str(UUID(int=93))}),
        ("state", {"revision": "c" * 40}),
        ("attempt", {"runtime_mode": "monitor_only"}),
        ("attempt", {"clean_monitor_seal": None}),
        ("attempt", {"profile_transition": {}}),
        ("ready", {"paid_dispatch_ready": True}),
        ("ready", {"subscription_dispatch_ready": True}),
        ("ready", {"status": "research_only"}),
        ("ready", {"status": "ready"}),
    ],
)
def test_sdk_exit_requires_the_original_identity_and_denied_dispatch(
    sdk_exit, tmp_path, section, changes
):
    case = sdk_exit
    target = case.state["active_attempt"] if section == "attempt" else getattr(case, section)
    target.update(changes)
    case.manager.write(tmp_path, case.state)
    assert_denied(case, tmp_path)
    if section == "ready":
        assert case.events == ["bark", "idle", "inspect", "canonical"]
    else:
        assert case.events == []


@pytest.mark.parametrize(
    "fault",
    ["legacy_sdk", "config", "exit", "pending", "stale", "missing_subscription", "marker_drift"],
)
def test_sdk_exit_fails_closed_on_missing_or_stale_proof(sdk_exit, tmp_path, monkeypatch, fault):
    case = sdk_exit
    state = case.state
    if fault == "legacy_sdk":
        case.settings = case.settings.model_copy(update={"agent_daily_budget_usd": Decimal("13")})
    elif fault == "config":
        case.args["env_file"].write_bytes(b"changed")
    elif fault == "exit":
        monkeypatch.setattr(case.service, "_launchctl_inspection", lambda *_: ("inactive", 2))
    elif fault == "pending":
        state["attempt"] = state["active_attempt"]
    elif fault == "stale":
        state["attempts"].append({**state["active_attempt"], "id": str(UUID(int=95))})
    elif fault == "missing_subscription":
        del case.ready["subscription_dispatch_ready"]
    elif fault == "marker_drift":
        original = recovery.inspect_recovery_readiness

        async def drift(*args, **kwargs):
            case.manager.write(tmp_path, {**state, "sdk_astra_config_hash": None})
            return await original(*args, **kwargs)

        monkeypatch.setattr(recovery, "inspect_recovery_readiness", drift)
    case.manager.write(tmp_path, state)
    assert_denied(case, tmp_path)
    if fault == "marker_drift":
        assert case.events[-1] == "inspect" and case.events.count("inspect") == 2
    elif fault == "missing_subscription":
        assert case.events[-1] == "canonical"
    else:
        assert case.events == []


def capture_sdk(case):
    from nexus.ops.sdk_execution_close import _capture

    return _capture(
        case.service,
        case.args["repo_root"],
        case.args["env_file"],
        case.settings,
        case.args["monitor_research_exit_attempt_id"],
    )


def test_execution_close_captures_only_original_activation(sdk_exit):
    source, active, generation = capture_sdk(sdk_exit)
    assert str(source.host) == active["id"]
    assert generation == sdk_exit.state["generation"]
    assert source.revision == "a" * 40
    assert source.exited_at.tzinfo == UTC
    assert (
        source.receipt
        == hashlib.sha256(
            (sdk_exit.proof.parent / f"recovery-activation-{source.host}.json").read_bytes()
        ).hexdigest()
    )
    assert not sdk_exit.proof.exists()


@pytest.mark.parametrize(
    "drift",
    [
        "owner",
        "process",
        "boot",
        "credentials",
        "mode",
        "transition",
        "generation",
        "successor",
        "receipt",
        "maintenance",
    ],
)
def test_execution_close_rejects_ambiguous_source(sdk_exit, monkeypatch, drift):
    case = sdk_exit
    root = case.args["repo_root"]
    state = case.manager.read(root)
    if drift == "owner":
        case.args["monitor_research_exit_attempt_id"] = UUID(int=23)
    elif drift == "process":
        monkeypatch.setattr(case.manager, "process", lambda _: object())
    elif drift == "boot":
        monkeypatch.setattr(case.manager, "boot_id", lambda: str(UUID(int=10)))
    elif drift == "credentials":
        case.args["env_file"].write_bytes(b"changed")
    elif drift == "mode":
        state["active_attempt"]["runtime_mode"] = "monitor_only"
    elif drift == "transition":
        state["research_profile_transition"] = {}
    elif drift == "generation":
        state["active_attempt"]["generation"] = str(UUID(int=11))
    elif drift == "successor":
        state["attempts"].append(dict(state["active_attempt"], id=str(UUID(int=23))))
    elif drift == "receipt":
        item = case.proof.parent / f"recovery-activation-{state['active_attempt']['id']}.json"
        item.write_bytes(
            item.read_bytes().replace(b"AGENT_PAPER_LOOP_RESULT_UNKNOWN", b"DIFFERENT")
        )
    else:
        state["desired"] = "enabled"
    case.manager.write(root, state)
    with pytest.raises(ValueError):
        capture_sdk(case)
    assert not case.proof.exists()


@pytest.mark.parametrize(
    "changes",
    [
        {"source_schema": "0160_pricing_cached_context"},
        {"clean_stop": "a" * 64},
        {"source_is_research": False},
        {"source_exit_hash": None},
        {"sealed_history": None},
        {"sealed_monitor_exit": True},
        {"unpublished_monitor": (UUID(int=10), datetime(2026, 12, 1, tzinfo=UTC))},
    ],
)
def test_only_direct_sdk_exit_may_use_loss_audit(sdk_exit, changes):
    from nexus.paper.host_probe_state import MonitorReplacement

    source, active, _ = capture_sdk(sdk_exit)
    parent = MonitorReplacement(
        source.host,
        "worker",
        "version",
        "d" * 64,
        source_schema=SDK_SCHEMA,
        exited_at=source.exited_at,
        sealed_history=active["clean_monitor_seal"],
        source_is_research=True,
        source_exit_hash=source.receipt,
    )
    assert parent.sdk_research_exit(sdk_exit.settings)
    assert not parent.sdk_research_exit(None)
    assert not parent._replace(**changes).sdk_research_exit(sdk_exit.settings)


@pytest.mark.asyncio
async def test_no_record_or_invalid_proof_never_issues_a_write(sdk_exit, monkeypatch):
    from nexus.ops import sdk_execution_close as maintenance
    from nexus.paper.sdk_execution_loss import BLOCKED

    def unexpected():
        pytest.fail("invalid proof reached lifecycle or data layer")

    with pytest.raises(ValueError, match=BLOCKED):
        await maintenance._run(sdk_exit.settings, UUID(int=10), "", unexpected)


@pytest.fixture
def sdk_monitor(sdk_exit, tmp_path, monkeypatch):
    """Fully published v6 successor, then an unrelated monitor-only pulse failure."""
    case = sdk_exit
    assert (
        adapter.reconcile_managed_exit(case.settings, check_only=False, **case.args)["status"]
        == "reconciled"
    )
    state = case.manager.read(tmp_path)
    root = state["active_attempt"]
    pointer = state["exit_reconciliation"]
    instance = {"pid": 222, "started": "second"}
    attempt = {
        "id": str(UUID(int=94)),
        "boot": root["boot"],
        "at": 300.0,
        "revision": "b" * 40,
        "generation": str(UUID(int=90)),
        "old_instance": state["instance"],
        "old_exit": 1,
        "runtime_mode": "monitor_only",
        "exit_reconciliation_sha256": pointer["evidence_sha256"],
    }
    pointer.update(enable_generation=attempt["generation"], consumed_by=attempt["id"])
    state.update(revision=attempt["revision"], generation=attempt["generation"])
    state["attempts"].append(attempt)
    case.helper.archive_consumed(
        tmp_path,
        state,
        attempt,
        reason="SUCCESSOR_ACTIVATED",
        observed_at=305.0,
        confirmed_instance=instance,
    )
    state.update(active_attempt=attempt, instance=instance)
    case.manager.write(tmp_path, state)
    path = case.proof.parent / f"recovery-activation-{attempt['id']}.json"
    case.helper._publish(
        path,
        {
            **{key: attempt[key] for key in ("boot", "generation", "revision")},
            "version": 1,
            "attempt_id": attempt["id"],
            "phase": "exited",
            "reason": "unclassified",
            "exit_code": "AGENT_PAPER_LOOP_RESULT_UNKNOWN",
            "pid": instance["pid"],
            "process_started": instance["started"],
        },
    )
    case.state = state
    case.args.pop("monitor_research_exit_attempt_id")
    case.previous_proof = case.proof
    case.proof = case.helper._proof_path(tmp_path, attempt["id"])
    case.events.clear()
    case.settings = case.settings.model_copy(update={"release_revision": "c" * 40})
    monkeypatch.setattr(case.service, "_checkout_revision", lambda *_: "c" * 40)
    parent = case.helper.sdk_monitor_source(tmp_path, state, attempt)
    case.parent = recovery._sdk_monitor_parent(case.settings, UUID(int=1), parent)
    from nexus.paper.host_probe_state import MonitorReplacement

    case.child = MonitorReplacement(
        UUID(attempt["id"]),
        "worker",
        "version",
        "a" * 64,
        source_schema=SDK_SCHEMA,
        exited_at=datetime.fromtimestamp(path.stat().st_mtime, UTC),
        sealed_history=root["clean_monitor_seal"],
        sealed_monitor_exit=True,
        sdk_parent=case.parent,
    )

    async def inspect(config, original, **kwargs):
        assert config == case.settings and original == parent
        assert kwargs.get("sealed_monitor_exit") is True
        assert kwargs["source_schema"] == SDK_SCHEMA
        assert kwargs.get("expected", case.child.digest) == case.child.digest
        assert kwargs["exited_at"] == case.child.exited_at
        case.events.append("inspect")
        return case.child

    async def canonical(config, *, sealed_monitor):
        assert config == case.settings and sealed_monitor is case.child
        assert sealed_monitor.sdk_loss_source(config) == case.parent
        case.events.append("canonical")
        return case.ready

    monkeypatch.setattr(recovery, "inspect_monitor_replacement", inspect)
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", canonical)
    return case


def test_sdk_activated_monitor_recovery(sdk_monitor, tmp_path):
    case = sdk_monitor
    original = case.previous_proof.read_bytes()
    for check, status in (
        (True, "eligible_at_check"),
        (False, "reconciled"),
        (False, "already_reconciled"),
    ):
        case.events.clear()
        result = adapter.reconcile_managed_exit(case.settings, check_only=check, **case.args)
        assert result["status"] == status, (result, case.events)
        assert case.events == ["bark", "idle", "inspect", "canonical", "bark", "idle", "inspect"]
        if check:
            assert not case.proof.exists() and case.manager.read(tmp_path) == case.state
    assert case.previous_proof.read_bytes() == original
    state = case.manager.read(tmp_path)
    proof = case.helper._bound_proof(tmp_path, state)
    assert proof["version"] == 8 and proof["replay_authorized"] is False
    assert proof["observed_readiness"] == case.ready
    source, digest, _, seal, sealed = case.helper.monitor_replacement_origin(
        tmp_path, state, "c" * 40
    )
    assert sealed and seal == case.child.sealed_history and digest == case.child.digest
    assert recovery._sdk_monitor_parent(case.settings, UUID(int=1), source) == case.parent
    # Recovery and activation both need the v6 receipt, even after publication.
    case.previous_proof.write_bytes(original + b" ")
    with pytest.raises(ValueError):
        case.helper.monitor_replacement_origin(tmp_path, state, "c" * 40)


@pytest.mark.parametrize(
    "drift",
    [
        "archive",
        "consumer",
        "config",
        "mode",
        "pending",
        "instance",
        "exit",
        "revision",
        "history",
        "paid",
        "subscription",
        "bark",
        "source",
    ],
)
def test_sdk_activated_monitor_rejects_drift(sdk_monitor, tmp_path, monkeypatch, drift):
    case = sdk_monitor
    state = case.state
    if drift == "archive":
        state["exit_reconciliation_history"].clear()
    elif drift == "consumer":
        state["exit_reconciliation_history"][0]["archive_reason"] = "REVOKED_BEFORE_ACTIVATION"
    elif drift == "config":
        state["sdk_astra_config_hash"] = "b" * 64
    elif drift == "mode":
        state["active_attempt"]["runtime_mode"] = "research_only"
    elif drift == "pending":
        state["attempt"] = state["active_attempt"]
    elif drift == "instance":
        state["instance"] = {"pid": 333, "started": "unexpected"}
    elif drift == "exit":
        monkeypatch.setattr(case.service, "_launchctl_inspection", lambda *_: ("inactive", 2))
    elif drift == "revision":
        state["revision"] = "d" * 40
    elif drift == "history":
        state["attempts"].insert(1, dict(state["active_attempt"], id=str(UUID(int=10))))
    elif drift == "paid":
        case.ready["paid_dispatch_ready"] = True
    elif drift == "subscription":
        case.ready["subscription_dispatch_ready"] = True
    elif drift == "bark":

        def reject(_):
            raise ValueError("AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED")

        monkeypatch.setattr(recovery, "require_research_bark_disabled", reject)
    else:
        case.previous_proof.write_bytes(case.previous_proof.read_bytes() + b" ")
    case.manager.write(tmp_path, state)
    assert_denied(case, tmp_path)


@pytest.mark.asyncio
async def test_inherited_sdk_monitor_rechecks_original_and_prior_hold(sdk_monitor, monkeypatch):
    from datetime import timedelta
    from unittest.mock import AsyncMock

    from nexus.paper import host_probe_state as host

    case = sdk_monitor
    parent, child = case.parent, case.child
    session = SimpleNamespace(info={"engine_settings": case.settings})
    started = parent.exited_at + timedelta(seconds=1)
    child = child._replace(exited_at=started + timedelta(seconds=3))
    denied = host.MonitorOnlyState(
        worker=child.worker,
        started=started.isoformat(),
        version=child.version,
        consecutive=1,
        total=1,
        stage="monitor_only_startup",
        stage_ms=0,
        elapsed_ms=0,
        reason="RESEARCH_SETTLEMENT_HOLD",
        operation_id=str(child.attempt),
        recorded_at=started.isoformat(),
        admitting=False,
    )
    sentinel = object()

    async def archived(_, account, worker):
        assert account == UUID(int=1)
        return {child.worker: denied, parent.worker: sentinel}[worker]

    monkeypatch.setattr(host, "_archived_probe_state", archived)
    historical = AsyncMock(return_value=parent.digest)
    monkeypatch.setattr(host, "_monitor_only_origin_hash", historical)
    synthesis = AsyncMock(return_value=None)
    monkeypatch.setattr(host, "inspect_research_exit_synthesis_hold", synthesis)
    hold = SimpleNamespace(response_payload={"seal": child.sealed_history}, request_hash="c" * 64)
    barrier = AsyncMock(return_value=hold)
    monkeypatch.setattr(host, "monitor_activation_bark_hold", barrier)
    monkeypatch.setattr(host, "monitor_only_origin_hash", AsyncMock(return_value="a" * 64))
    child = child._replace(
        digest=await host.sdk_monitor_origin(
            session,
            account_id=UUID(int=1),
            parent=parent,
            attempt=child.attempt,
            worker=child.worker,
            exited_at=child.exited_at,
            direct_origin=host.sealed_monitor_exit_origin(
                "a" * 64,
                seal=child.sealed_history,
                exited_at=child.exited_at,
            ),
        )
    )
    await host._require_replacement_origin(session, UUID(int=1), child)
    assert historical.await_count == barrier.await_count == 2
    assert historical.await_args.kwargs["historical"] is True
    assert historical.await_args.kwargs["state"] is sentinel
    assert historical.await_args.kwargs["source_exit_hash"] == parent.source_exit_hash
    for mock, altered in [(historical, "b" * 64), (barrier, None), (synthesis, object())]:
        original = mock.return_value
        mock.return_value = altered
        with pytest.raises(ValueError, match=host.INVALID):
            await host._require_replacement_origin(session, UUID(int=1), child)
        mock.return_value = original
    for mismatch in [
        {"sealed_history": "9" * 64},
        {"attempt": parent.attempt},
        {"exited_at": parent.exited_at},
        {"source_is_research": True},
        {"source_schema": "0158_astra_budget"},
        {"clean_stop": "a" * 64},
        {"sealed_monitor_exit": False},
        {"sdk_parent": parent._replace(source_exit_hash=None)},
    ]:
        with pytest.raises(ValueError, match=host.INVALID):
            child._replace(**mismatch).sdk_loss_source(case.settings)


@pytest.fixture
def idle_successor(sdk_exit, tmp_path, monkeypatch):
    """Build synthetic originals. No host filenames or deployment credentials are needed."""
    case = sdk_exit
    h = case.helper
    monkeypatch.setattr(case.service, "_reconciliation_module", lambda: h)
    monkeypatch.setattr(h, "_IDLE_SOURCE_REVISION", "b" * 40)
    original = case.state["active_attempt"]
    original["revision"] = "b" * 40
    case.state["revision"] = original["revision"]
    case.state["attempts"][:0] = [
        dict(original, id=str(UUID(int=i)), at=0.1) for i in range(1000, 1379)
    ]
    activation = case.proof.parent / f"recovery-activation-{original['id']}.json"
    receipt, _ = h._read(activation)
    activation.unlink()
    h._publish(activation, dict(receipt, revision=original["revision"], exit_stage="host_loop"))
    case.manager.write(tmp_path, case.state)
    assert (
        adapter.reconcile_managed_exit(case.settings, check_only=False, **case.args)["status"]
        == "reconciled"
    )
    state = case.manager.read(tmp_path)
    pointer = state["exit_reconciliation"]
    pointer.update(registration_retired=True, retirement_requested=True)
    digest = pointer["evidence_sha256"]
    h._publish(
        case.proof.parent / f"split-idle-{original['id']}.json", {"contract": "published_held_v2"}
    )
    for i in (381, 382):
        attempt = {
            "id": str(UUID(int=i)),
            "generation": str(UUID(int=i + 100)),
            "boot": original["boot"],
            "old_instance": state["instance"],
            "old_exit": None,
            "at": float(i),
            "runtime_mode": "monitor_only",
            "revision": "b" * 40,
            "exit_reconciliation_sha256": digest,
        }
        instance = {"pid": i, "started": "time"}
        new_receipt = {
            **{key: attempt[key] for key in ("boot", "generation", "revision")},
            "version": 1,
            "attempt_id": attempt["id"],
            "pid": i,
            "process_started": instance["started"],
        }
        if i == 381:
            new_receipt.update(
                phase="rejected",
                reason="PRE_ACTIVATION_REJECTED",
                failed_stage="process_after_check",
                safe_code="PROCESS_QUIESCENCE_UNCONFIRMED",
            )
        else:
            new_receipt.update(
                phase="exited",
                reason="unclassified",
                exit_stage="host_loop",
                exit_code="AGENT_PAPER_LOOP_RESULT_UNKNOWN",
            )
        h._publish(case.proof.parent / f"recovery-activation-{attempt['id']}.json", new_receipt)
        state.update(attempt=attempt, generation=attempt["generation"])
        state["attempts"].append(attempt)
        state["exit_reconciliation"] = dict(
            pointer, enable_generation=attempt["generation"], consumed_by=attempt["id"]
        )
        h.archive_consumed(
            tmp_path,
            state,
            attempt,
            reason="REVOKED_BEFORE_ACTIVATION" if i == 381 else "SUCCESSOR_ACTIVATED",
            observed_at=float(i) + 0.1,
            confirmed_instance=None if i == 381 else instance,
        )
        if i == 381:
            state["attempt_resolutions"] = [
                {
                    "at": 381.1,
                    "exit": 1,
                    "reason": "REVOKED_BEFORE_ACTIVATION",
                    "attempt_id": attempt["id"],
                }
            ]
    state.update(active_attempt=attempt, attempt=None, instance=instance)
    case.manager.write(tmp_path, state)
    case.state = state
    case.proof = h._proof_path(tmp_path, attempt["id"])
    monkeypatch.setattr(h, "_IDLE_V6_WITNESS", h._idle_v6_hash(digest))
    monkeypatch.setattr(h, "_IDLE_SUCCESSOR_BINDING", h._idle_chain_hash(tmp_path, state))
    parent = h.sdk_monitor_source(tmp_path, state, attempt)
    assert parent["verified_idle_successor"]["rejected"] == str(UUID(int=381))
    case.args.pop("monitor_research_exit_attempt_id")
    case.settings = case.settings.model_copy(update={"release_revision": "c" * 40})
    monkeypatch.setattr(case.service, "_checkout_revision", lambda *_: "c" * 40)
    replacement = SimpleNamespace(digest="f" * 64, sealed_history=original["clean_monitor_seal"])

    async def inspect(config, source, **kwargs):
        assert source == parent and kwargs["sealed_monitor_exit"] and config == case.settings
        return replacement

    async def canonical(config, *, sealed_monitor):
        assert sealed_monitor is replacement and config == case.settings
        return case.ready

    monkeypatch.setattr(recovery, "inspect_monitor_replacement", inspect)
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", canonical)
    return case


def test_retired_idle_source_cannot_issue_new_proof(idle_successor, tmp_path):
    case = idle_successor
    for check in (True, False):
        outcome = adapter.reconcile_managed_exit(case.settings, check_only=check, **case.args)
        assert not outcome["current_eligible"] and not case.proof.exists()
        assert case.manager.read(tmp_path) == case.state


@pytest.fixture
def recorded_idle_exit(idle_successor, tmp_path):
    """Restore the historical v10 document without calling a current issuer."""
    case = idle_successor
    h = case.helper
    args = case.service, case.manager, tmp_path, case.args["env_file"], case.args["project"]
    capture = h.capture_exit(*args)
    active = case.state["active_attempt"]
    source = h.sdk_monitor_source(tmp_path, case.state, active)
    proof = {
        "version": 10,
        "capture": capture,
        "observed_readiness": case.ready,
        "historical_effects": "not_determined",
        "business_disposition": "unchanged",
        "execution_locked": True,
        "replay_authorized": False,
        "monitor_only_origin": "f" * 64,
        "monitor_sealed_exit": {
            "exit_at": h.monitor_replacement_exited_at(tmp_path, capture),
            "seal": source["clean_monitor_seal"],
            "sdk_parent": active["exit_reconciliation_sha256"],
            "idle_successor": source["verified_idle_successor"],
        },
    }
    h._publish(case.proof, proof)
    _, digest = h._read(case.proof)
    case.state["exit_reconciliation"] = h._matching_pointer(case.state, active["id"], digest)
    case.manager.write(tmp_path, case.state)
    return case, args


def test_retired_idle_proof_cannot_be_rebound_or_reclaimed(recorded_idle_exit, tmp_path):
    case, args = recorded_idle_exit
    h = case.helper
    state = case.manager.read(tmp_path)
    origin = h.monitor_replacement_origin(tmp_path, state, "c" * 40)
    with pytest.raises(ValueError, match="STATE_INVALID"):
        h.validate_target_readiness(
            case.service, tmp_path, state, dict(case.ready, monitor_only_origin=origin[1])
        )
    with pytest.raises(ValueError, match="STATE_INVALID"):
        case.manager.enable(case.service, *args[2:])
    with pytest.raises(ValueError, match="STATE_INVALID"):
        h.qualified_exit(*args, state, "inactive", 1)
    with pytest.raises(ValueError, match="STATE_INVALID"):
        h.qualified_exit(*args, state, "stopped", None, require_enable=True)
    with pytest.raises(ValueError, match="STATE_INVALID"):
        h.authorize_retirement(*args, "inactive", 1)
    assert case.manager.read(tmp_path) == state
    before = case.proof.read_bytes()
    del state["exit_reconciliation"]
    case.manager.write(tmp_path, state)
    outcome = adapter.reconcile_managed_exit(case.settings, check_only=False, **case.args)
    assert not outcome["current_eligible"] and case.proof.read_bytes() == before
    assert case.manager.read(tmp_path) == state


def test_only_one_idle_consumer_and_archived_readback(recorded_idle_exit, tmp_path, monkeypatch):
    case, args = recorded_idle_exit
    h = case.helper
    state = case.manager.read(tmp_path)
    proof = h._bound_proof(tmp_path, state)
    assert proof["version"] == 10
    with pytest.raises(ValueError):
        h._target({**proof, "version": 8})
    origin = h.monitor_replacement_origin(tmp_path, state, "c" * 40)
    assert (
        len(origin) == 5
        and origin[0]["verified_idle_successor"] == proof["monitor_sealed_exit"]["idle_successor"]
    )
    pointer = state["exit_reconciliation"]
    new = dict(
        state["active_attempt"],
        old_instance=state["instance"],
        id=str(UUID(int=383)),
        generation=str(UUID(int=483)),
        revision="c" * 40,
        at=390.0,
        exit_reconciliation_sha256=pointer["evidence_sha256"],
    )
    pointer.update(registration_retired=True, retirement_requested=True)
    case.manager.write(tmp_path, state)
    state.update(revision=new["revision"], generation=new["generation"])
    pointer.update(enable_generation=new["generation"])
    with pytest.raises(ValueError, match="STATE_INVALID"):
        h.bind_enabled_target(tmp_path, state)
    case.manager.write(tmp_path, state)
    state.update(attempt=new)
    state["attempts"].append(new)
    pointer.update(
        enable_generation=new["generation"],
        consumed_by=new["id"],
        retirement_requested=True,
        registration_retired=True,
    )
    assert not h.qualified_exit(*args, state, "stopped", None, require_enable=True)
    scope = case.ready["scope_hash"]
    with pytest.raises(ValueError):
        h.validate_activation_scope(
            tmp_path, state, new, scope, dict(case.ready, subscription_dispatch_ready=True)
        )
    h.validate_activation_scope(tmp_path, state, new, scope, case.ready)
    with pytest.raises(ValueError):
        h.validate_pending_activation(tmp_path, state, new)
    monkeypatch.setattr(
        h.subprocess, "run", lambda *a, **kw: SimpleNamespace(returncode=0, stdout="c" * 40)
    )
    h.validate_pending_activation(tmp_path, state, new)
    assert h.monitor_replacement_origin(tmp_path, state, "c" * 40, attempt=new) == origin
    with pytest.raises(ValueError):
        h.archive_consumed(
            tmp_path, state, new, reason="REVOKED_BEFORE_ACTIVATION", observed_at=400.0
        )
    instance = {"pid": 383, "started": "live"}
    receipt = dict(
        version=1,
        attempt_id=new["id"],
        pid=383,
        process_started="live",
        boot=new["boot"],
        generation=new["generation"],
        revision=new["revision"],
        phase="activated",
        reason="READY",
    )
    path = case.proof.parent / f"recovery-activation-{new['id']}.json"
    h._publish(path, receipt)
    h.archive_consumed(
        tmp_path,
        state,
        new,
        reason="SUCCESSOR_ACTIVATED",
        observed_at=400.0,
        confirmed_instance=instance,
    )
    state.update(instance=instance, active_attempt=new, attempt=None)
    assert h.archived_idle_successor_origin(tmp_path, state, new, scope) == origin
    with pytest.raises(ValueError):
        h.sdk_monitor_source(tmp_path, state, new)
    path.unlink()
    h._publish(path, dict(receipt, phase="exited", reason="stop_requested"))
    assert h.archived_sealed_exit_monitor_seal(tmp_path, state, new, state["boot"]) == origin[3]
    state["exit_reconciliation_history"][0]["archived_at"] += 1
    with pytest.raises(ValueError):
        h.archived_sealed_exit_monitor_seal(tmp_path, state, new, state["boot"])


@pytest.mark.parametrize(
    "drift",
    [
        "receipt",
        "duplicate",
        "revocation",
        "removed",
        "decision",
        "replacement",
        "token",
        "child",
        "rebound",
        "old_revision",
    ],
)
def test_idle_monitor_rejects_changed_lineage(recorded_idle_exit, tmp_path, monkeypatch, drift):
    case, _ = recorded_idle_exit
    state = case.state
    key = state["attempts"][380]["id"]
    p = case.proof.parent / f"recovery-activation-{key}.json"
    if drift == "receipt":
        p.write_bytes(p.read_bytes() + b" ")
    elif drift == "replacement":
        import os

        t = p.stat()
        p.write_bytes(p.read_bytes())
        os.utime(p, ns=(t.st_atime_ns, t.st_mtime_ns))
    elif drift == "token":
        (case.proof.parent / f"split-idle-{state['attempts'][379]['id']}.json").unlink()
    elif drift == "child":
        (case.proof.parent / f"research-process-{key}.binding").touch()
    elif drift == "duplicate":
        state["exit_reconciliation_history"].append(state["exit_reconciliation_history"][0])
    elif drift == "revocation":
        state["exit_reconciliation_history"][0]["archive_reason"] = "SUCCESSOR_ACTIVATED"
    elif drift == "removed":
        state["attempts"].pop(380)
        state["exit_reconciliation_history"].pop(0)
    elif drift == "decision":
        state["attempt_resolutions"][0]["exit"] = 75
    elif drift == "rebound":
        state["exit_reconciliation_history"].append(
            dict(state["exit_reconciliation_history"][0], attempt_id=state["active_attempt"]["id"])
        )
    elif drift == "old_revision":
        monkeypatch.setattr(case.service, "_checkout_revision", lambda *_: "b" * 40)
        case.settings = case.settings.model_copy(update={"release_revision": "b" * 40})
    with pytest.raises(FileNotFoundError if drift == "token" else ValueError):
        case.helper.monitor_replacement_origin(tmp_path, state, case.settings.release_revision)
    case.manager.write(tmp_path, state)
    outcome = adapter.reconcile_managed_exit(case.settings, check_only=False, **case.args)
    assert not outcome["current_eligible"] and case.proof.exists()
