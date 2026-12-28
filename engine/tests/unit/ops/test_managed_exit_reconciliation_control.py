"""Explicit exit reconciliation never changes an old activation or starts work."""

import json
import os
import runpy
import shutil
import subprocess
import sys
import sysconfig
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call
from uuid import UUID

import pytest
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from unit.ops.test_agent_paper_host_service import _invoke, _register
from unit.ops.test_agent_paper_recovery_control import (
    add_activation,
    recovery_root,
    register_pid,
    starts,
)


def ended_activated_host(tmp_path, *, schema=CURRENT_MIGRATION_HEAD, scope_hash=None):
    root, env = recovery_root(tmp_path, schema=schema, scope_hash=scope_hash)
    (root / ".venv/bin/python3").symlink_to(Path(sys.executable).resolve())
    source = Path(__file__).resolve().parents[4]
    shutil.copy2(source / "scripts/macos/agent-paper-reconciliation.py", root / "scripts/macos")
    engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
    engine.write_text(
        engine.read_text().replace(
            "if '--service-status' in sys.argv:",
            "if '--service-exit-reconciliation' in sys.argv:\n"
            + "    sys.path.insert(0, "
            + repr(str(source / "engine/src"))
            + ")\n"
            + "    sys.path.insert(0, "
            + repr(sysconfig.get_path("purelib"))
            + ")\n"
            + "    from uuid import UUID\n"
            + "    from nexus.settings import EngineSettings\n"
            + "    from nexus.ops.managed_exit_reconciliation import reconcile_managed_exit\n"
            # Simulate the installed engine version independently of the test runner.
            + "    from nexus.ops import managed_exit_reconciliation as exit_checks\n"
            + f"    exit_checks.CURRENT_MIGRATION_HEAD={schema!r}\n"
            + "    from nexus.ops import agent_paper_recovery as checks\n"
            + "    from nexus.paper.manual_entry import manual_host_scope\n"
            + "    config=EngineSettings(database_url='postgresql+asyncpg://local@127.0.0.1/test', "
            + "agent_runtime_mode='codex_sdk', agent_paper_cycle_enabled=True, "
            + "agent_paper_account_id=UUID(int=1),agent_paper_candidate_batch_id=UUID(int=2), "
            + "agent_paper_formal_model_config_id=UUID(int=3),release_revision='a'*40)\n"
            + "    async def inspect(settings):\n"
            + "        return {'status':options.get('recovery_status','ready'), "
            + "'blocking_codes':options.get('blocking_codes',[]), "
            + f"'migration_head':{schema!r},"
            + "'scope_hash':manual_host_scope(config), "
            + "'execution_locked':True,'external_requests':0,'checked_at':'2026-10-27T14:00:00Z'}\n"
            + "    checks.inspect_recovery_readiness=inspect\n"
            + "    checks.require_recovery_process_quiescence=lambda:None\n"
            + "    outcome=reconcile_managed_exit(config,repo_root=Path(__file__).parents[2], "
            + "env_file=Path(__file__).parents[2]/'infra/.env.test',project='nexus-test', "
            + "check_only=sys.argv[sys.argv.index('--service-exit-reconciliation')+1]=='check')\n"
            + "    print(json.dumps(outcome));sys.exit(1 if outcome['status']=='blocked' else 0)\n"
            + "if '--service-status' in sys.argv:",
        )
    )
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        state_path, receipt_path = add_activation(root)
        state = json.loads(state_path.read_text())
        state["active_attempt"] = state["attempts"][-1]
        state_path.write_text(json.dumps(state))
        receipt = json.loads(receipt_path.read_text())
        receipt.update(phase="activated", reason="READY")
        receipt_path.write_text(json.dumps(receipt))
    finally:
        child.terminate()
        child.wait(timeout=10)
    _register(root, state="inactive", exit_code=1)
    assert _invoke(root, env, "maintenance").returncode == 0
    return root, env, state_path, receipt_path


def test_reconciliation_check_does_not_rewrite_old_activation_or_start(tmp_path):
    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    original_state = state_path.read_bytes()
    original_activation = receipt_path.read_bytes()
    result = _invoke(root, env, "reconcile-exit", "--check-only")
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["status"] == "eligible_at_check"
    assert state_path.read_bytes() == original_state
    assert receipt_path.read_bytes() == original_activation
    assert not list(receipt_path.parent.glob("recovery-reconciliation-*.json"))
    assert starts(root) == []


@pytest.mark.parametrize(
    "wrong", ["old_version", "missing_root", "duplicate_identity", "paid_ready"]
)
def test_synthesis_successor_proof_cannot_be_downgraded_or_enable_paid_work(wrong):
    source = Path(__file__).resolve().parents[4]
    helper = runpy.run_path(str(source / "scripts/macos/agent-paper-reconciliation.py"))
    proof = {
        "version": 7,
        "historical_effects": "not_determined",
        "business_disposition": "unchanged",
        "execution_locked": True,
        "replay_authorized": False,
        "capture": {
            "producer": {
                "active_attempt": {"runtime_mode": "monitor_only"},
                "schema": CURRENT_MIGRATION_HEAD,
            },
            "exit_code": 1,
            "reconciliation_revision": "a" * 40,
        },
        "observed_readiness": {
            "status": "monitor_only",
            "paid_dispatch_ready": False,
            "migration_head": CURRENT_MIGRATION_HEAD,
            "blocking_codes": [],
            "execution_locked": True,
            "external_requests": 0,
        },
        "monitor_only_origin": "b" * 64,
        "monitor_synthesis_successor": {
            "exit_at": 1700000000.0,
            "first_activation": str(UUID(int=1)),
            "root_attempt": str(UUID(int=2)),
            "root_digest": "c" * 64,
        },
    }
    assert helper["_target"](proof) is None
    if wrong == "old_version":
        proof["version"] = 5
    elif wrong == "missing_root":
        del proof["monitor_synthesis_successor"]
    elif wrong == "duplicate_identity":
        proof["monitor_synthesis_successor"]["root_attempt"] = str(UUID(int=1))
    else:
        proof["observed_readiness"]["paid_dispatch_ready"] = True
    with pytest.raises(ValueError, match="PROOF_INVALID"):
        helper["_target"](proof)


@pytest.mark.parametrize("version", [5, 99])
def test_reconcile_rejects_unsupported_archived_successor(tmp_path, monkeypatch, version):
    from nexus.ops import managed_exit_reconciliation as command
    from nexus.settings import AgentRuntimeMode

    source = Path(__file__).resolve().parents[4]
    script = runpy.run_path(str(source / "scripts/macos/agent-paper-reconciliation.py"))
    directory = tmp_path / ".secrets/nexus-agent-paper"
    directory.mkdir(parents=True, mode=0o700)
    predecessor = str(UUID(int=1))
    attempt_id = str(UUID(int=2))
    archive_path = script["_proof_path"](tmp_path, predecessor)
    script["_publish"](
        archive_path,
        {
            "version": version,
            "historical_effects": "not_determined",
            "business_disposition": "unchanged",
            "execution_locked": True,
            "replay_authorized": False,
            "monitor_synthesis_successor": {},
            "capture": {
                "producer": {
                    "active_attempt": {"runtime_mode": "monitor_only"},
                    "schema": CURRENT_MIGRATION_HEAD,
                },
                "exit_code": 1,
                "reconciliation_revision": "a" * 40,
            },
            "observed_readiness": {
                "status": "monitor_only",
                "paid_dispatch_ready": False,
                "migration_head": CURRENT_MIGRATION_HEAD,
                "blocking_codes": [],
                "execution_locked": True,
                "external_requests": 0,
            },
            "monitor_only_origin": "b" * 64,
        },
    )
    _, digest = script["_read"](archive_path)
    attempt = {
        "id": attempt_id,
        "runtime_mode": "monitor_only",
        "exit_reconciliation_sha256": digest,
    }
    receipt_path = directory / f"recovery-activation-{attempt_id}.json"
    script["_publish"](receipt_path, {"phase": "exited", "reason": "unclassified"})
    _, receipt_sha = script["_read"](receipt_path)
    state = {
        "active_attempt": attempt,
        "boot": str(UUID(int=3)),
        "exit_reconciliation_history": [
            {"attempt_id": predecessor, "consumed_by": attempt_id, "evidence_sha256": digest}
        ],
    }
    capture = {
        "producer": {
            "active_attempt": attempt,
            "schema": CURRENT_MIGRATION_HEAD,
            "receipt_sha256": receipt_sha,
        },
        "exit_code": 1,
        "reconciliation_revision": "a" * 40,
    }
    helper = SimpleNamespace(
        capture_exit=lambda *_: capture,
        monitor_replacement_exited_at=script["monitor_replacement_exited_at"],
        synthesis_successor=script["synthesis_successor"],
        SAFE_CODES=script["SAFE_CODES"],
    )
    service = SimpleNamespace(
        _reconciliation_module=lambda: helper,
        _recovery_module=lambda: SimpleNamespace(read=lambda _: state),
        _service_control_lock=nullcontext,
    )
    monkeypatch.setattr(command, "_load_service", lambda _: service)
    monkeypatch.setattr(command, "acquire_agent_paper_lock", nullcontext)

    def reached_business_gate(*_args, **_kwargs):
        pytest.fail("invalid archive reached ordinary recovery")

    monkeypatch.setattr(
        command.recovery, "require_monitor_replacement_process_quiescence", reached_business_gate
    )
    result = command.reconcile_managed_exit(
        SimpleNamespace(agent_runtime_mode=AgentRuntimeMode.RESPONSES, release_revision="a" * 40),
        repo_root=tmp_path,
        env_file=tmp_path / "unused",
        project="nexus-fosun-live",
        check_only=True,
    )
    assert result["blocking_codes"] == ["AGENT_PAPER_EXIT_RECONCILIATION_PROOF_INVALID"]
    assert result["external_requests"] == 0
    assert not script["_proof_path"](tmp_path, attempt_id).exists()


def test_apply_is_immutable_and_explicit_enable_consumes_once(tmp_path):
    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    original_activation = receipt_path.read_bytes()
    old = json.loads(state_path.read_text())
    first = _invoke(root, env, "reconcile-exit")
    assert first.returncode == 0, first.stdout + first.stderr
    value = json.loads(first.stdout)
    assert value["status"] == "reconciled"
    proof = receipt_path.with_name("recovery-reconciliation-" + value["proof_id"] + ".json")
    frozen = proof.read_bytes()
    assert _invoke(root, env, "recover").returncode == 0
    assert starts(root) == []
    again = _invoke(root, env, "reconcile-exit")
    assert again.returncode == 0, again.stdout + again.stderr
    assert json.loads(again.stdout)["status"] == "already_reconciled"
    assert proof.read_bytes() == frozen and receipt_path.read_bytes() == original_activation
    state = json.loads(state_path.read_text())
    assert state["instance"] == old["instance"]
    assert state.get("stop_proof") == old.get("stop_proof")
    assert state.get("stopped_confirmed") == old.get("stopped_confirmed")
    assert state["desired"] == "maintenance"
    from unit.ops.test_agent_paper_recovery_control import options

    options(root, kickstart_state="inactive", exit=1)
    _invoke(root, env, "enable-recovery")
    state = json.loads(state_path.read_text())
    assert len(starts(root)) == 1
    assert state["attempt"]["exit_reconciliation_sha256"] == value["proof_hash"]
    assert state["exit_reconciliation"]["consumed_by"] == state["attempt"]["id"]
    _invoke(root, env, "enable-recovery")
    _invoke(root, env, "recover")
    assert len(starts(root)) == 1
    assert proof.read_bytes() == frozen and receipt_path.read_bytes() == original_activation


def test_retirement_preserves_nonzero_exit_and_allows_upgrade(tmp_path):
    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    activation = receipt_path.read_bytes()
    old = json.loads(state_path.read_text())
    stopped = _invoke(root, env, "stop")
    assert stopped.returncode == 0, stopped.stdout + stopped.stderr
    after = json.loads(state_path.read_text())
    assert after.get("stop_proof") == old.get("stop_proof")
    assert after.get("stopped_confirmed") == old.get("stopped_confirmed")
    assert after["exit_reconciliation"]["registration_retired"] is True
    subprocess.run(
        [
            "git",
            "-C",
            str(root),
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "--allow-empty",
            "-qm",
            "upgrade",
        ],
        check=True,
        capture_output=True,
    )
    from unit.ops.test_agent_paper_recovery_control import options

    options(root, kickstart_state="inactive", exit=1)
    _invoke(root, env, "enable-recovery")
    assert len(starts(root)) == 1
    assert receipt_path.read_bytes() == activation


@pytest.mark.parametrize("fault", ["enabled", "pending", "exit75", "receipt", "unknown"])
def test_unsafe_reconciliation_does_not_publish_or_start(tmp_path, fault):
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    state = json.loads(state_path.read_text())
    if fault == "enabled":
        state["desired"] = "enabled"
    elif fault == "pending":
        state["attempt"] = state["active_attempt"]
    elif fault == "exit75":
        _register(root, state="inactive", exit_code=75)
    elif fault == "receipt":
        receipt = json.loads(receipt_path.read_text())
        receipt["pid"] += 1
        receipt_path.write_text(json.dumps(receipt))
    elif fault in {"unknown"}:
        options(root, recovery_status="blocked", blocking_codes=["MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"])
    state_path.write_text(json.dumps(state))
    before = state_path.read_bytes(), receipt_path.read_bytes()
    result = _invoke(root, env, "reconcile-exit")
    assert result.returncode != 0
    assert json.loads(result.stdout)["status"] == "blocked"
    assert not list(receipt_path.parent.glob("recovery-reconciliation-*.json"))
    assert (state_path.read_bytes(), receipt_path.read_bytes()) == before
    assert starts(root) == []


def test_late_business_unknown_and_receipt_change_block_enable(tmp_path):
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    options(root, recovery_status="blocked", blocking_codes=["MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"])
    assert _invoke(root, env, "enable-recovery").returncode != 0
    assert starts(root) == []
    options(root)
    receipt = json.loads(receipt_path.read_text())
    receipt["late_field"] = True
    receipt_path.write_text(json.dumps(receipt))
    assert _invoke(root, env, "enable-recovery").returncode != 0
    assert starts(root) == []


def test_child_activation_rechecks_consumed_original_proof(tmp_path, monkeypatch):
    from uuid import UUID

    from nexus.ops.agent_paper_recovery_activation import RecoveryActivation
    from nexus.settings import EngineSettings
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    options(root, kickstart_state="inactive", exit=1)
    _invoke(root, env, "enable-recovery")
    state = json.loads(state_path.read_text())
    config = EngineSettings(
        database_url="postgresql+asyncpg://local@127.0.0.1/test",
        agent_runtime_mode="codex_sdk",
        agent_paper_cycle_enabled=True,
        agent_paper_account_id=UUID(int=1),
        agent_paper_candidate_batch_id=UUID(int=2),
        agent_paper_formal_model_config_id=UUID(int=3),
        release_revision=state["revision"],
    )
    monkeypatch.setattr("nexus.ops.agent_paper_recovery_activation._boot_id", lambda: state["boot"])
    guard = RecoveryActivation(
        config,
        repo_root=root,
        env_file=root / "infra/.env.test",
        generation=state["generation"],
        attempt_id=state["attempt"]["id"],
    )
    guard._validate(config)
    old = json.loads(receipt_path.read_text())
    old["late_change"] = True
    receipt_path.write_text(json.dumps(old))
    with pytest.raises(ValueError, match="BINDING_CHANGED"):
        guard._validate(config)


def test_orphan_proof_requires_revalidation_before_pointer_link(
    tmp_path, monkeypatch, *, schema=CURRENT_MIGRATION_HEAD
):
    import importlib.util

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    for name in ("HOME", "PATH"):
        monkeypatch.setenv(name, env[name])
    spec = importlib.util.spec_from_file_location(
        "reconcile_failure_service", root / "scripts/macos/agent-paper-loop-service.py"
    )
    service = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(service)
    recovery = service._recovery_module()
    helper = service._reconciliation_module()
    original_state = state_path.read_bytes()
    capture = helper.capture_exit(service, recovery, root, root / "infra/.env.test", "nexus-test")
    ready = {
        "status": "ready",
        "blocking_codes": [],
        "execution_locked": True,
        "external_requests": 0,
        "migration_head": schema,
        "scope_hash": "a" * 64,
        "checked_at": "2026-10-27T14:00:00Z",
    }

    def fail_pointer(*args):
        raise OSError("synthetic pointer failure")

    monkeypatch.setattr(recovery, "write", fail_pointer)
    with pytest.raises(OSError, match="synthetic pointer"):
        helper.publish_exit(
            service,
            recovery,
            root,
            root / "infra/.env.test",
            "nexus-test",
            capture=capture,
            readiness=ready,
            check_only=False,
        )
    assert state_path.read_bytes() == original_state
    proofs = list(receipt_path.parent.glob("recovery-reconciliation-*.json"))
    assert len(proofs) == 1
    frozen = proofs[0].read_bytes()
    from unit.ops.test_agent_paper_recovery_control import options

    options(root, recovery_status="blocked", blocking_codes=["MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"])
    assert _invoke(root, env, "reconcile-exit").returncode != 0
    assert state_path.read_bytes() == original_state
    options(root)
    result = _invoke(root, env, "reconcile-exit")
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["status"] == "already_reconciled"
    assert proofs[0].read_bytes() == frozen
    assert starts(root) == []


def test_old_boot_proof_does_not_block_original_prior_boot_recovery(tmp_path):
    from uuid import uuid4

    from unit.ops.test_agent_paper_host_service import _executable
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, _ = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    # Exact crash boundary: explicit enable published its new generation, but
    # no attempt was consumed or launched before the machine's boot changed.
    state = json.loads(state_path.read_text())
    state.update(desired="enabled", generation=str(uuid4()))
    state["exit_reconciliation"]["enable_generation"] = state["generation"]
    state_path.write_text(json.dumps(state))
    _executable(root.parent / "bin/sysctl", "print('22222222-2222-2222-2222-222222222222')\n")
    options(root, kickstart_state="inactive", exit=1)
    result = _invoke(root, env, "recover")
    assert result.returncode == 0, result.stdout + result.stderr
    assert len(starts(root)) == 1
    after = json.loads(state_path.read_text())
    assert after.get("exit_reconciliation") is None
    assert after["exit_reconciliation_history"][0]["consumed_by"] is None
    assert "exit_reconciliation_sha256" not in after["attempt"]


def test_unconsumed_proof_remains_historical_across_two_code_upgrades(tmp_path):
    import time

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    proof = next(receipt_path.parent.glob("recovery-reconciliation-*.json"))
    frozen = proof.read_bytes()
    state = json.loads(state_path.read_text())
    state["next_start_at"] = time.time() + 600
    state_path.write_text(json.dumps(state))
    for version in ("B", "C"):
        subprocess.run(
            [
                "git",
                "-C",
                str(root),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "--allow-empty",
                "-qm",
                version,
            ],
            check=True,
            capture_output=True,
        )
        if version == "B":
            assert _invoke(root, env, "enable-recovery").returncode == 0
            assert _invoke(root, env, "maintenance").returncode == 0
    result = _invoke(root, env, "reconcile-exit")
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["status"] == "already_reconciled"
    assert proof.read_bytes() == frozen
    assert starts(root) == []
    assert json.loads(state_path.read_text())["next_start_at"] == state["next_start_at"]


def test_consumed_proof_archives_only_after_confirmed_successor_and_survives_toggle(tmp_path):
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, old_receipt = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    proof = next(old_receipt.parent.glob("recovery-reconciliation-*.json"))
    frozen = proof.read_bytes(), old_receipt.read_bytes()
    options(root, kickstart_state="inactive", exit=1)
    assert _invoke(root, env, "enable-recovery").returncode == 0
    pending = json.loads(state_path.read_text())["attempt"]
    pointer = json.loads(state_path.read_text())["exit_reconciliation"]
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "recover").returncode == 0
        assert json.loads(state_path.read_text())["exit_reconciliation"] == pointer
        started = subprocess.check_output(
            ["/bin/ps", "-p", str(child.pid), "-o", "lstart="], text=True
        ).strip()
        receipt = json.loads(old_receipt.read_text())
        receipt.update(
            attempt_id=pending["id"],
            generation=pending["generation"],
            revision=pending["revision"],
            boot=pending["boot"],
            pid=child.pid,
            process_started=started,
        )
        target = old_receipt.with_name("recovery-activation-" + pending["id"] + ".json")
        target.write_text(json.dumps(receipt))
        target.chmod(0o600)
        options(root, health_revision="b" * 40)
        assert _invoke(root, env, "recover").returncode == 0
        assert json.loads(state_path.read_text())["exit_reconciliation"] == pointer
        options(root)
        result = _invoke(root, env, "recover")
        assert result.returncode == 0, result.stdout + result.stderr
        state = json.loads(state_path.read_text())
        assert state["reason"] == "HEALTHY" and state["active_attempt"] == pending
        assert state.get("exit_reconciliation") is None
        history = state["exit_reconciliation_history"]
        assert len(history) == 1
        assert history[0]["consumed_by"] == pending["id"]
        assert history[0]["consumer_attempt"] == pending
        assert history[0]["confirmed_instance"] == {"pid": child.pid, "started": started}
        assert history[0]["evidence_sha256"] == pointer["evidence_sha256"]
        for action in ("recover", "maintenance", "enable-recovery"):
            result = _invoke(root, env, action)
            assert result.returncode == 0, result.stdout + result.stderr
            assert json.loads(state_path.read_text())["exit_reconciliation_history"] == history
        assert len(starts(root)) == 1
    finally:
        child.terminate()
        child.wait(timeout=10)
    _register(root, state="inactive", exit_code=1)
    assert _invoke(root, env, "maintenance").returncode == 0
    result = _invoke(root, env, "reconcile-exit")
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["proof_id"] == pending["id"]
    assert (proof.read_bytes(), old_receipt.read_bytes()) == frozen
    assert len(starts(root)) == 1


def test_reconciliation_entry_timeout_is_bounded_and_keeps_result_unknown(
    tmp_path, monkeypatch, capsys
):
    import importlib.util

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    before = state_path.read_bytes(), receipt_path.read_bytes()
    spec = importlib.util.spec_from_file_location(
        "bounded_reconciliation_service", root / "scripts/macos/agent-paper-loop-service.py"
    )
    service = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(service)
    for name in ("HOME", "PATH"):
        monkeypatch.setenv(name, env[name])
    original_run = subprocess.run
    calls = []

    def timeout(command, **kwargs):
        if "--service-exit-reconciliation" in command:
            calls.append(command)
            assert kwargs.get("timeout") == 45
            raise subprocess.TimeoutExpired(command, 45, output="sensitive raw response")
        return original_run(command, **kwargs)

    monkeypatch.setattr(subprocess, "run", timeout)
    result = service.main(
        [
            "reconcile-exit",
            "--repo-root",
            str(root),
            "--env-file",
            str(root / "infra/.env.test"),
            "--project-name",
            "nexus-test",
        ]
    )
    assert result == 1
    output = capsys.readouterr().out
    value = json.loads(output)
    assert value["status"] == "result_unknown"
    assert value["error_code"] == "AGENT_PAPER_EXIT_RECONCILIATION_TIMEOUT"
    assert "sensitive raw response" not in output
    assert len(calls) == 1 and starts(root) == []
    assert (state_path.read_bytes(), receipt_path.read_bytes()) == before


@pytest.mark.parametrize("extra_link", [False, True])
def test_interrupted_link_publication_reenters_without_replacing_proof(tmp_path, extra_link):
    import os

    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
    engine.write_text(
        engine.read_text().replace(
            "    outcome=reconcile_managed_exit(",
            "    if options.get('interrupt_link'):\n"
            "        import os\n"
            "        original_link=os.link\n"
            "        def interrupted_link(*args, **kwargs):\n"
            "            original_link(*args, **kwargs)\n"
            "            os._exit(86)\n"
            "        os.link=interrupted_link\n"
            "    outcome=reconcile_managed_exit(",
        )
    )
    original = state_path.read_bytes(), receipt_path.read_bytes()
    options(root, interrupt_link=True)
    result = _invoke(root, env, "reconcile-exit")
    assert result.returncode == 86
    proof = next(receipt_path.parent.glob("recovery-reconciliation-*.json"))
    frozen, inode = proof.read_bytes(), proof.stat().st_ino
    assert proof.stat().st_nlink == 2
    os.utime(proof, (1, proof.stat().st_mtime))
    temporary = list(proof.parent.glob("reconciliation.*"))
    assert len(temporary) == 1
    assert (state_path.read_bytes(), receipt_path.read_bytes()) == original
    options(root)
    if extra_link:
        os.link(proof, root.parent / "foreign-link")
        result = _invoke(root, env, "reconcile-exit")
        assert result.returncode != 0
        assert proof.stat().st_nlink == 3 and temporary[0].exists()
        assert (state_path.read_bytes(), receipt_path.read_bytes()) == original
    else:
        checked = _invoke(root, env, "reconcile-exit", "--check-only")
        assert checked.returncode == 0
        assert proof.stat().st_nlink == 2 and temporary[0].exists()
        result = _invoke(root, env, "reconcile-exit")
        assert result.returncode == 0, result.stdout + result.stderr
        assert json.loads(result.stdout)["status"] == "already_reconciled"
        assert proof.stat().st_nlink == 1 and not temporary[0].exists()
    assert proof.read_bytes() == frozen and proof.stat().st_ino == inode
    assert receipt_path.read_bytes() == original[1] and starts(root) == []


@pytest.mark.parametrize("stage", ["inspection", "publication"])
def test_real_diagnostic_timeout_releases_locks_and_preserves_partial_proof(tmp_path, stage):
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
    engine.write_text(
        engine.read_text()
        .replace(
            "    async def inspect(settings):\n",
            "    async def inspect(settings):\n"
            "        if options.get('pause_stage')=='inspection':\n"
            "            import asyncio\n"
            "            await asyncio.sleep(120)\n",
        )
        .replace(
            "    outcome=reconcile_managed_exit(",
            "    if options.get('pause_stage')=='publication':\n"
            "        import os, time\n"
            "        original_link=os.link\n"
            "        def paused_link(*args, **kwargs):\n"
            "            original_link(*args, **kwargs)\n"
            "            time.sleep(120)\n"
            "        os.link=paused_link\n"
            "    outcome=reconcile_managed_exit(",
        )
    )
    before = state_path.read_bytes(), receipt_path.read_bytes()
    options(root, pause_stage=stage)
    result = _invoke(root, env, "reconcile-exit")
    assert result.returncode == 1
    value = json.loads(result.stdout)
    assert value["status"] == "result_unknown"
    assert value["error_code"] == "AGENT_PAPER_EXIT_RECONCILIATION_TIMEOUT"
    assert (state_path.read_bytes(), receipt_path.read_bytes()) == before
    proofs = list(receipt_path.parent.glob("recovery-reconciliation-*.json"))
    assert len(proofs) == (1 if stage == "publication" else 0)
    frozen = proofs[0].read_bytes() if proofs else None
    options(root)
    checked = _invoke(root, env, "reconcile-exit", "--check-only")
    assert checked.returncode == 0, checked.stdout + checked.stderr
    assert (state_path.read_bytes(), receipt_path.read_bytes()) == before
    if proofs:
        result = _invoke(root, env, "reconcile-exit")
        assert result.returncode == 0, result.stdout + result.stderr
        assert proofs[0].read_bytes() == frozen
    assert starts(root) == []


def test_unused_prior_boot_proof_is_archived_without_being_consumed(tmp_path):
    from uuid import uuid4

    from unit.ops.test_agent_paper_host_service import _executable
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    original = json.loads(state_path.read_text())["exit_reconciliation"]
    proof = next(receipt_path.parent.glob("recovery-reconciliation-*.json"))
    frozen = proof.read_bytes(), receipt_path.read_bytes()
    state = json.loads(state_path.read_text())
    state.update(desired="enabled", generation=str(uuid4()))
    state["exit_reconciliation"]["enable_generation"] = state["generation"]
    state_path.write_text(json.dumps(state))
    _executable(root.parent / "bin/sysctl", "print('22222222-2222-2222-2222-222222222222')\n")
    options(root, kickstart_state="inactive", exit=1)
    assert _invoke(root, env, "recover").returncode == 0
    state = json.loads(state_path.read_text())
    assert state.get("exit_reconciliation") is None
    archived = state["exit_reconciliation_history"][0]
    assert archived["evidence_sha256"] == original["evidence_sha256"]
    assert archived["consumed_by"] is None
    assert "exit_reconciliation_sha256" not in state["attempt"]
    assert (proof.read_bytes(), receipt_path.read_bytes()) == frozen
    assert len(starts(root)) == 1

    pending = state["attempt"]
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        started = subprocess.check_output(
            ["/bin/ps", "-p", str(child.pid), "-o", "lstart="], text=True
        ).strip()
        receipt = json.loads(receipt_path.read_text())
        receipt.update(
            attempt_id=pending["id"],
            generation=pending["generation"],
            revision=pending["revision"],
            boot=pending["boot"],
            pid=child.pid,
            process_started=started,
        )
        target = receipt_path.with_name("recovery-activation-" + pending["id"] + ".json")
        target.write_text(json.dumps(receipt))
        target.chmod(0o600)
        options(root)
        result = _invoke(root, env, "recover")
        assert result.returncode == 0, result.stdout + result.stderr
        assert json.loads(state_path.read_text())["reason"] == "HEALTHY"
    finally:
        child.terminate()
        child.wait(timeout=10)
    _register(root, state="inactive", exit_code=1)
    assert _invoke(root, env, "maintenance").returncode == 0
    result = _invoke(root, env, "reconcile-exit")
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["proof_id"] == pending["id"]
    assert (proof.read_bytes(), receipt_path.read_bytes()) == frozen
    assert len(starts(root)) == 1


@pytest.mark.parametrize("ending", ["revoked", "prior_boot"])
def test_consumed_proof_archives_with_its_confirmed_pending_end(tmp_path, ending):
    from unit.ops.test_agent_paper_host_service import _executable
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    options(root, kickstart_state="inactive", exit=1)
    assert _invoke(root, env, "enable-recovery").returncode == 0
    state = json.loads(state_path.read_text())
    pending = state["attempt"]
    pointer = state["exit_reconciliation"]
    proof = next(receipt_path.parent.glob("recovery-reconciliation-*.json"))
    frozen = proof.read_bytes(), receipt_path.read_bytes()
    if ending == "revoked":
        assert _invoke(root, env, "disable-recovery").returncode == 0
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        try:
            started = subprocess.check_output(
                ["/bin/ps", "-p", str(child.pid), "-o", "lstart="], text=True
            ).strip()
        finally:
            child.terminate()
            child.wait(timeout=10)
        receipt = json.loads(receipt_path.read_text())
        receipt.update(
            attempt_id=pending["id"],
            generation=pending["generation"],
            revision=pending["revision"],
            phase="rejected",
            reason="PRE_ACTIVATION_REJECTED",
            pid=child.pid,
            process_started=started,
        )
        target = receipt_path.with_name("recovery-activation-" + pending["id"] + ".json")
        target.write_text(json.dumps(receipt))
        target.chmod(0o600)
    else:
        _executable(root.parent / "bin/sysctl", "print('22222222-2222-2222-2222-222222222222')\n")
        state["next_start_at"] = 0
        state_path.write_text(json.dumps(state))
    result = _invoke(root, env, "recover")
    assert result.returncode == 0, result.stdout + result.stderr
    after = json.loads(state_path.read_text())
    assert after.get("exit_reconciliation") is None
    assert after["exit_reconciliation_history"][0]["consumed_by"] == pending["id"]
    assert after["exit_reconciliation_history"][0]["evidence_sha256"] == pointer["evidence_sha256"]
    if ending == "revoked":
        assert after["desired"] == "disabled" and after["attempt"] is None
        assert len(starts(root)) == 1
    else:
        assert after["attempt"]["id"] != pending["id"]
        assert "exit_reconciliation_sha256" not in after["attempt"]
        assert len(starts(root)) == 2
    assert (proof.read_bytes(), receipt_path.read_bytes()) == frozen


@pytest.mark.parametrize("field", ["evidence_sha256", "attempt_id", "consumed_by"])
def test_check_and_apply_both_reject_inconsistent_pointer(tmp_path, field):
    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    state = json.loads(state_path.read_text())
    state["exit_reconciliation"][field] = "incorrect"
    state_path.write_text(json.dumps(state))
    before = state_path.read_bytes(), receipt_path.read_bytes()
    for flags in (("--check-only",), ()):
        result = _invoke(root, env, "reconcile-exit", *flags)
        assert result.returncode != 0
        assert json.loads(result.stdout)["current_eligible"] is False
        assert (state_path.read_bytes(), receipt_path.read_bytes()) == before
    assert starts(root) == []


@pytest.mark.parametrize("fault", [None, "unknown", "exit75", "receipt", "config"])
def test_maintenance_across_boot_explicit_enable_archives_unused_proof(tmp_path, fault):
    from unit.ops.test_agent_paper_host_service import _executable
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    before = json.loads(state_path.read_text())
    assert before["desired"] == "maintenance"
    proof = next(receipt_path.parent.glob("recovery-reconciliation-*.json"))
    frozen = proof.read_bytes(), receipt_path.read_bytes()
    _executable(root.parent / "bin/sysctl", "print('22222222-2222-2222-2222-222222222222')\n")
    options(root, kickstart_state="inactive", exit=1)
    if fault == "unknown":
        options(root, recovery_status="blocked")
    elif fault == "exit75":
        _register(root, state="inactive", exit_code=75)
    elif fault == "receipt":
        value = json.loads(receipt_path.read_text())
        value["late_change"] = True
        receipt_path.write_text(json.dumps(value))
    elif fault == "config":
        config = root / "infra/.env.test"
        config.write_text(config.read_text() + "# changed config fingerprint\n")
    state_before = state_path.read_bytes()
    result = _invoke(root, env, "enable-recovery")
    if fault is not None:
        assert result.returncode != 0
        assert state_path.read_bytes() == state_before
        assert proof.read_bytes() == frozen[0] and starts(root) == []
        return
    assert result.returncode == 0, result.stdout + result.stderr
    state = json.loads(state_path.read_text())
    assert state.get("exit_reconciliation") is None
    assert state["exit_reconciliation_history"][0]["consumed_by"] is None
    assert "exit_reconciliation_sha256" not in state["attempt"]
    assert (proof.read_bytes(), receipt_path.read_bytes()) == frozen
    assert len(starts(root)) == 1


def test_normal_stop_before_first_healthy_archives_consumer_and_allows_next_exit(tmp_path):
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, old_receipt = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    proof = next(old_receipt.parent.glob("recovery-reconciliation-*.json"))
    frozen = proof.read_bytes(), old_receipt.read_bytes()
    for iteration in (0, 1):
        options(root, kickstart_state="inactive", exit=1)
        state = json.loads(state_path.read_text())
        state["next_start_at"] = 0
        state_path.write_text(json.dumps(state))
        assert _invoke(root, env, "enable-recovery").returncode == 0
        state = json.loads(state_path.read_text())
        pending = state["attempt"]
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        try:
            register_pid(root, child.pid)
            started = subprocess.check_output(
                ["/bin/ps", "-p", str(child.pid), "-o", "lstart="], text=True
            ).strip()
            receipt = json.loads(old_receipt.read_text())
            receipt.update(
                attempt_id=pending["id"],
                generation=pending["generation"],
                revision=pending["revision"],
                boot=pending["boot"],
                pid=child.pid,
                process_started=started,
            )
            target = old_receipt.with_name("recovery-activation-" + pending["id"] + ".json")
            target.write_text(json.dumps(receipt))
            target.chmod(0o600)
            if iteration:
                options(root)
                assert _invoke(root, env, "recover").returncode == 0
                assert json.loads(state_path.read_text())["reason"] == "HEALTHY"
        finally:
            child.terminate()
            child.wait(timeout=10)
        _register(root, state="inactive", exit_code=0 if iteration == 0 else 1)
        if iteration == 0:
            result = _invoke(root, env, "stop")
            assert result.returncode == 0, result.stdout + result.stderr
            stopped = json.loads(state_path.read_text())
            assert stopped.get("exit_reconciliation") is None
            assert stopped["exit_reconciliation_history"][0]["consumed_by"] == pending["id"]
            assert stopped["stop_proof"]["instance"]["pid"] == child.pid
    assert _invoke(root, env, "maintenance").returncode == 0
    result = _invoke(root, env, "reconcile-exit")
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["proof_id"] == pending["id"]
    assert (proof.read_bytes(), old_receipt.read_bytes()) == frozen
    assert len(starts(root)) == 2


def test_cross_boot_install_failure_keeps_unused_proof_for_explicit_reentry(tmp_path):
    from unit.ops.test_agent_paper_host_service import _executable
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    pointer = json.loads(state_path.read_text())["exit_reconciliation"]
    proof = next(receipt_path.parent.glob("recovery-reconciliation-*.json"))
    frozen = proof.read_bytes(), receipt_path.read_bytes()
    _executable(root.parent / "bin/sysctl", "print('22222222-2222-2222-2222-222222222222')\n")
    launchctl = root.parent / "bin/launchctl"
    launchctl.write_text(
        launchctl.read_text().replace(
            "action = sys.argv[1]",
            "if options.get('install_failure') and any('com.nexus.agent-paper-recovery' in a "
            "for a in sys.argv): sys.exit(1)\naction = sys.argv[1]",
        )
    )
    options(root, install_failure=True)
    assert _invoke(root, env, "enable-recovery").returncode != 0
    state = json.loads(state_path.read_text())
    assert state["desired"] == "disabled" and state["attempt"] is None
    assert state.get("exit_reconciliation") == pointer
    assert state.get("exit_reconciliation_history", []) == []
    assert starts(root) == [] and (proof.read_bytes(), receipt_path.read_bytes()) == frozen
    options(root, kickstart_state="inactive", exit=1)
    result = _invoke(root, env, "enable-recovery")
    assert result.returncode == 0, result.stdout + result.stderr
    state = json.loads(state_path.read_text())
    assert state.get("exit_reconciliation") is None
    assert len(state["exit_reconciliation_history"]) == 1
    assert state["exit_reconciliation_history"][0]["consumed_by"] is None
    assert "exit_reconciliation_sha256" not in state["attempt"]
    assert len(starts(root)) == 1 and (proof.read_bytes(), receipt_path.read_bytes()) == frozen


def test_cross_boot_rate_limit_then_disable_keeps_explicit_enable_reentry(tmp_path):
    import time

    from unit.ops.test_agent_paper_host_service import _executable
    from unit.ops.test_agent_paper_recovery_control import options

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    assert _invoke(root, env, "reconcile-exit").returncode == 0
    _executable(root.parent / "bin/sysctl", "print('22222222-2222-2222-2222-222222222222')\n")
    state = json.loads(state_path.read_text())
    pointer = state["exit_reconciliation"]
    state["next_start_at"] = time.time() + 600
    state_path.write_text(json.dumps(state))
    options(root, kickstart_state="inactive", exit=1)
    assert _invoke(root, env, "enable-recovery").returncode == 0
    assert json.loads(state_path.read_text())["reason"] == "RATE_LIMITED"
    assert starts(root) == []
    assert _invoke(root, env, "disable-recovery").returncode == 0
    state = json.loads(state_path.read_text())
    assert state.get("exit_reconciliation") == pointer
    assert state.get("exit_reconciliation_history", []) == []
    state["next_start_at"] = 0
    state_path.write_text(json.dumps(state))
    result = _invoke(root, env, "enable-recovery")
    assert result.returncode == 0, result.stdout + result.stderr
    state = json.loads(state_path.read_text())
    assert state.get("exit_reconciliation") is None
    assert len(state["exit_reconciliation_history"]) == 1
    assert state["exit_reconciliation_history"][0]["consumed_by"] is None
    assert "exit_reconciliation_sha256" not in state["attempt"]
    assert len(starts(root)) == 1


@pytest.mark.parametrize("after_publish", [False, True])
def test_unconfirmed_receipt_write_blocks_reconciliation_and_consumption(tmp_path, after_publish):
    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    if after_publish:
        assert _invoke(root, env, "reconcile-exit").returncode == 0
    marker = receipt_path.with_suffix(".write-pending")
    marker.write_text("unconfirmed")
    marker.chmod(0o600)
    before = receipt_path.read_bytes()
    action = "enable-recovery" if after_publish else "reconcile-exit"
    assert _invoke(root, env, action).returncode != 0
    assert starts(root) == []
    assert marker.exists() and receipt_path.read_bytes() == before


@pytest.mark.parametrize("pid_matches", [True, False])
def test_archived_sealed_exit_carries_seal_only_for_proven_stop_instance(tmp_path, pid_matches):
    source = Path(__file__).resolve().parents[4]
    helper = runpy.run_path(str(source / "scripts/macos/agent-paper-reconciliation.py"))
    archive = helper["archived_sealed_exit_monitor_seal"]
    attempt = {
        "id": str(UUID(int=1)),
        "generation": str(UUID(int=2)),
        "boot": str(UUID(int=3)),
        "revision": "a" * 40,
    }
    seal = "b" * 64
    archive.__globals__["_archived_monitor_proof"] = lambda *_: (
        {"version": 8, "monitor_sealed_exit": {"seal": seal}},
        "c" * 64,
    )
    directory = tmp_path / ".secrets/nexus-agent-paper"
    directory.mkdir(parents=True, mode=0o700)
    path = directory / f"recovery-activation-{attempt['id']}.json"
    helper["_publish"](
        path,
        {
            "version": 1,
            "attempt_id": attempt["id"],
            "generation": attempt["generation"],
            "boot": attempt["boot"],
            "revision": attempt["revision"],
            "phase": "exited",
            "reason": "stop_requested",
            "pid": 1000,
            "process_started": "original-process",
        },
    )
    instance = {"pid": 1000 if pid_matches else 1001, "started": "original-process"}
    if pid_matches:
        assert archive(tmp_path, {"instance": instance}, attempt, attempt["boot"]) == seal
    else:
        with pytest.raises(ValueError, match="BINDING_CHANGED"):
            archive(tmp_path, {"instance": instance}, attempt, attempt["boot"])
    with pytest.raises(ValueError, match="BINDING_CHANGED"):
        helper["_verify_monitor_activation_instance"](tmp_path, attempt, instance)


@pytest.mark.parametrize(
    ("source_schema", "reader_schema", "fault"),
    [
        ("0154_sec_daily_filing_transport", "0155_sec_manual_unknown_hold", None),
        ("0154_sec_daily_filing_transport", "0155_sec_manual_unknown_hold", "receipt_changed"),
        ("0154_sec_daily_filing_transport", "0155_sec_manual_unknown_hold", "wrong_consumer"),
        ("0154_sec_daily_filing_transport", "0155_sec_manual_unknown_hold", "wrong_schema"),
        ("0154_sec_daily_filing_transport", "0156_bark_standing_permits", None),
        ("0155_sec_manual_unknown_hold", "0156_bark_standing_permits", None),
        ("0154_sec_daily_filing_transport", "0158_astra_budget", None),
        ("0155_sec_manual_unknown_hold", "0158_astra_budget", None),
        ("0156_bark_standing_permits", "0158_astra_budget", None),
        ("0158_astra_budget", "0159_pricing_context", None),
        ("0158_astra_budget", "0159_pricing_context", "receipt_changed"),
        ("0158_astra_budget", "0159_pricing_context", "wrong_consumer"),
        ("0158_astra_budget", "0159_pricing_context", "wrong_schema"),
        ("0156_bark_standing_permits", "0159_pricing_context", "unverified"),
        ("0159_pricing_context", "0158_astra_budget", "unverified"),
        ("0154_sec_daily_filing_transport", "0156_bark_standing_permits", "receipt_changed"),
        ("0154_sec_daily_filing_transport", "0156_bark_standing_permits", "wrong_consumer"),
        ("0154_sec_daily_filing_transport", "0156_bark_standing_permits", "wrong_schema"),
        ("0154_sec_daily_filing_transport", "other-schema", "unverified"),
        ("0153_routine_shared_sol_owner", "0156_bark_standing_permits", "unverified"),
        ("0156_bark_standing_permits", "0154_sec_daily_filing_transport", "unverified"),
    ],
)
def test_consumed_monitor_archive_retains_producer_schema(
    tmp_path, monkeypatch, source_schema, reader_schema, fault
):
    """A later failed migration must not invalidate an already consumed old receipt."""
    source = Path(__file__).resolve().parents[4]
    helper = runpy.run_path(str(source / "scripts/macos/agent-paper-reconciliation.py"))
    archive = helper["archived_monitor_seal"]
    original = {
        "id": str(UUID(int=1)),
        "boot": str(UUID(int=3)),
        "runtime_mode": "research_only",
        "clean_monitor_seal": "b" * 64,
    }
    old_instance = {"pid": 1000, "started": "original-process"}
    current_instance = {"pid": 1001, "started": "consumer-process"}
    directory = tmp_path / ".secrets/nexus-agent-paper"
    directory.mkdir(parents=True, mode=0o700)
    receipt_path = directory / f"recovery-activation-{original['id']}.json"
    helper["_publish"](receipt_path, {"phase": "exited", "reason": "unclassified"})
    _, receipt_hash = helper["_read"](receipt_path)
    producer = {
        "active_attempt": original,
        "instance": old_instance,
        "root": str(tmp_path),
        "env_file": str(tmp_path / "env"),
        "project": "nexus-fosun-live",
        "boot": original["boot"],
        "schema": source_schema,
        "config_hash": "c" * 64,
        "receipt_sha256": receipt_hash,
    }
    proof = {
        "version": 6,
        "historical_effects": "not_determined",
        "business_disposition": "unchanged",
        "execution_locked": True,
        "replay_authorized": False,
        "monitor_only_origin": "d" * 64,
        "monitor_research_exit_at": 1700000000.0,
        "capture": {"producer": producer, "exit_code": 1, "reconciliation_revision": "a" * 40},
        "observed_readiness": {
            "status": "monitor_only",
            "paid_dispatch_ready": False,
            "migration_head": producer["schema"],
            "blocking_codes": [],
            "execution_locked": True,
            "external_requests": 0,
        },
    }
    if fault == "wrong_schema":
        proof["observed_readiness"]["migration_head"] = "0155_sec_manual_unknown_hold"
    proof_path = helper["_proof_path"](tmp_path, original["id"])
    helper["_publish"](proof_path, proof)
    _, digest = helper["_read"](proof_path)
    attempt = {
        "id": str(UUID(int=2)),
        "generation": str(UUID(int=4)),
        "boot": original["boot"],
        "revision": "a" * 40,
        "runtime_mode": "monitor_only",
        "old_instance": old_instance,
        "exit_reconciliation_sha256": digest,
    }
    pointer = {
        "attempt_id": original["id"],
        "consumed_by": attempt["id"],
        "evidence_sha256": digest,
        "archive_reason": "SUCCESSOR_ACTIVATED",
        "consumer_attempt": attempt,
        "confirmed_instance": current_instance,
        "enable_generation": attempt["generation"],
    }
    state = {
        **producer,
        "schema": reader_schema,
        "active_attempt": attempt,
        "instance": current_instance,
        "attempts": [original, attempt],
        "exit_reconciliation_history": [pointer],
    }
    frozen = json.dumps(state, sort_keys=True)
    monkeypatch.setitem(
        archive.__globals__, "monitor_replacement_exited_at", lambda *_a, **_k: 1700000000.0
    )
    read = Mock(wraps=helper["_read"])
    parse = Mock(wraps=helper["_target"])
    monkeypatch.setitem(archive.__globals__, "_read", read)
    monkeypatch.setitem(archive.__globals__, "_target", parse)
    if fault == "receipt_changed":
        receipt_path.write_text('{"phase":"changed"}')
    if fault == "wrong_consumer":
        pointer["confirmed_instance"] = old_instance
    if fault is None:
        assert archive(tmp_path, state, attempt, original["boot"]) == original["clean_monitor_seal"]
        assert read.call_args_list == [call(proof_path), call(receipt_path)]
        parse.assert_called_once_with(proof)
        assert (
            helper["archived_sealed_exit_monitor_seal"](tmp_path, state, attempt, original["boot"])
            is None
        )
        assert json.dumps(state, sort_keys=True) == frozen
        assert helper["_read"](receipt_path)[1] == receipt_hash
        proof_path.write_text("{}")
        with pytest.raises(ValueError, match="BINDING_CHANGED"):
            archive(tmp_path, state, attempt, original["boot"])
    else:
        with pytest.raises(ValueError, match="BINDING_CHANGED|PROOF_INVALID"):
            archive(tmp_path, state, attempt, original["boot"])


@pytest.mark.parametrize("upgraded", [False, True])
def test_research_exit_proof_binds_original_timestamp_and_forbids_paid_start(
    tmp_path, monkeypatch, upgraded
):
    import copy
    import os
    from uuid import uuid4

    from nexus.ops.managed_exit_reconciliation import _load_service

    root, env, state_path, receipt_path = ended_activated_host(tmp_path)
    for name in ("HOME", "PATH"):
        monkeypatch.setenv(name, env[name])
    original = json.loads(state_path.read_text())
    old = original["active_attempt"]
    old.update(
        runtime_mode="research_only",
        clean_monitor_stop="a" * 64,
        clean_monitor_stop_hold="b" * 64,
        clean_monitor_seal="c" * 64,
    )
    original["attempts"][-1] = old
    state_path.write_text(json.dumps(original))
    receipt = json.loads(receipt_path.read_text())
    receipt.update(phase="exited", reason="unclassified")
    receipt_path.write_text(json.dumps(receipt))
    original_receipt = receipt_path.read_bytes()
    if upgraded:
        subprocess.run(
            [
                "git",
                "-C",
                str(root),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "--allow-empty",
                "-qm",
                "upgrade",
            ],
            check=True,
            capture_output=True,
        )
    service = _load_service(root)
    manager = service._recovery_module()
    helper = service._reconciliation_module()
    env_file = root / "infra/.env.test"
    capture = helper.capture_exit(service, manager, root, env_file, "nexus-test")
    assert capture["producer"]["active_attempt"]["revision"] == old["revision"]
    assert (capture["reconciliation_revision"] != old["revision"]) is upgraded
    with pytest.raises(ValueError, match="BINDING_CHANGED"):
        helper.monitor_replacement_exited_at(root, capture)
    exited_at = helper.monitor_replacement_exited_at(root, capture, research_exit=True)
    readiness = {
        "status": "monitor_only",
        "paid_dispatch_ready": False,
        "blocking_codes": [],
        "execution_locked": True,
        "external_requests": 0,
        "migration_head": CURRENT_MIGRATION_HEAD,
        "scope_hash": "e" * 64,
        "monitor_only_origin": "d" * 64,
    }
    for check_only in (True, False):
        proof = helper.publish_exit(
            service,
            manager,
            root,
            env_file,
            "nexus-test",
            capture=capture,
            readiness=readiness,
            check_only=check_only,
            monitor_only_origin="d" * 64,
            monitor_research_exit_at=exited_at,
        )
        assert proof["status"] == ("eligible_at_check" if check_only else "reconciled")
        if check_only:
            assert json.loads(state_path.read_text()) == original
    state = manager.read(root)
    assert state["active_attempt"] == old
    assert receipt_path.read_bytes() == original_receipt
    assert helper.monitor_replacement_origin(root, state, capture["reconciliation_revision"]) == (
        {**old, "verified_exit_hash": capture["producer"]["receipt_sha256"]},
        "d" * 64,
        exited_at,
    )
    helper.validate_target_readiness(service, root, state, readiness)
    with pytest.raises(ValueError, match="BUSINESS_BLOCKED"):
        helper.validate_target_readiness(
            service, root, state, readiness | {"status": "ready", "paid_dispatch_ready": True}
        )
    pointer = state["exit_reconciliation"]
    attempt = {
        "id": str(uuid4()),
        "generation": str(uuid4()),
        "boot": state["boot"],
        "old_instance": state["instance"],
        "runtime_mode": "monitor_only",
        "revision": capture["reconciliation_revision"],
        "exit_reconciliation_sha256": pointer["evidence_sha256"],
    }
    pointer.update(consumed_by=attempt["id"], enable_generation=attempt["generation"])
    assert helper.monitor_replacement_origin(root, state, attempt["revision"], attempt=attempt) == (
        {**old, "verified_exit_hash": capture["producer"]["receipt_sha256"]},
        "d" * 64,
        exited_at,
    )
    for changed in ({"runtime_mode": "research_only"}, {"revision": "9" * 40}):
        with pytest.raises(ValueError, match="BINDING_CHANGED"):
            helper.monitor_replacement_origin(
                root, state, attempt["revision"], attempt=attempt | changed
            )
    instance = {"pid": 1024, "started": "Mon Oct 12 10:00:00 2026"}
    stopped = copy.deepcopy(state)
    stopped["attempts"].append(attempt)
    helper.archive_consumed(
        root,
        stopped,
        attempt,
        reason="SUCCESSOR_ACTIVATED",
        observed_at=exited_at + 1,
        confirmed_instance=instance,
    )
    stopped.update(active_attempt=attempt, instance=instance)
    frozen_archive = copy.deepcopy(stopped)
    check = helper.archived_monitor_seal
    assert check(root, stopped, attempt, state["boot"]) == old["clean_monitor_seal"]
    assert stopped == frozen_archive
    for field, value in (
        ("archive_reason", "SUCCESSOR_STOPPED"),
        ("confirmed_instance", {"pid": 1025, "started": instance["started"]}),
        ("evidence_sha256", "0" * 64),
        ("consumer_attempt", attempt | {"revision": "9" * 40}),
    ):
        wrong = copy.deepcopy(stopped)
        wrong["exit_reconciliation_history"][-1][field] = value
        with pytest.raises(ValueError):
            check(root, wrong, attempt, state["boot"])
    with pytest.raises(ValueError):
        check(root, stopped, attempt, str(uuid4()))
    # A deployed schema may be newer. Tampering with the producer's
    # original schema must still be rejected by the archive reader.
    proof = helper._bound_proof(root, state)
    changed = copy.deepcopy(proof)
    changed["capture"]["producer"]["schema"] = "other-schema"
    with pytest.raises(ValueError, match="PROOF_INVALID"):
        helper._target(changed)
    for changed_state in (
        {"config_hash": "0" * 64},
        {"exit_reconciliation_history": []},
    ):
        with pytest.raises(ValueError):
            check(root, stopped | changed_state, attempt, state["boot"])
    wrong_parent = attempt | {"old_instance": instance}
    wrong = copy.deepcopy(stopped)
    wrong["active_attempt"] = wrong_parent
    wrong["attempts"][-1] = wrong_parent
    wrong["exit_reconciliation_history"][-1]["consumer_attempt"] = wrong_parent
    with pytest.raises(ValueError):
        check(root, wrong, wrong_parent, state["boot"])
    duplicate = copy.deepcopy(stopped)
    duplicate["exit_reconciliation_history"].append(duplicate["exit_reconciliation_history"][-1])
    with pytest.raises(ValueError):
        check(root, duplicate, attempt, state["boot"])
    os.utime(receipt_path, (exited_at, exited_at - 1))
    with pytest.raises(ValueError, match="BINDING_CHANGED"):
        helper.monitor_replacement_origin(root, state, attempt["revision"], attempt=attempt)
    with pytest.raises(ValueError, match="BINDING_CHANGED"):
        check(root, stopped, attempt, state["boot"])
    assert receipt_path.read_bytes() == original_receipt
    assert starts(root) == []


def _build_sealed_exit_history(tmp_path):
    script = Path(__file__).resolve().parents[4] / "scripts/macos/agent-paper-reconciliation.py"
    helper = runpy.run_path(str(script))
    directory = tmp_path / ".secrets/nexus-agent-paper"
    directory.mkdir(parents=True, mode=0o700)
    boot = str(UUID(int=30))
    revision = "a" * 40
    seal = "b" * 64
    scope = {
        "root": str(tmp_path),
        "env_file": str(tmp_path / "service.env"),
        "project": "nexus-fosun-live",
        "boot": boot,
        "revision": revision,
        "config_hash": "c" * 64,
        "schema": CURRENT_MIGRATION_HEAD,
    }
    first = {
        "id": str(UUID(int=1)),
        "generation": str(UUID(int=20)),
        "boot": boot,
        "revision": revision,
        "runtime_mode": "monitor_only",
        "clean_monitor_seal": seal,
        "clean_monitor_stop": "d" * 64,
        "clean_monitor_stop_hold": "e" * 64,
    }
    source = first
    owner = {"pid": 1001, "started": "fixture instance 1"}
    history = []
    attempts = [first]
    state = dict(scope)
    for index in range(1, 4):
        at = 100.0 * index
        receipt = directory / f"recovery-activation-{source['id']}.json"
        helper["_publish"](
            receipt,
            {
                "version": 1,
                "attempt_id": source["id"],
                "generation": source["generation"],
                "boot": boot,
                "revision": revision,
                "phase": "exited",
                "reason": "unclassified",
                "pid": owner["pid"],
                "process_started": owner["started"],
            },
        )
        os.utime(receipt, (at, at))
        persisted = {"exit_at": at, "seal": seal}
        if index != 1:
            persisted = helper["sealed_exit_successor"](tmp_path, state, source, at)
            assert persisted is not None and persisted["seal"] == seal
        capture = {
            "producer": {
                **scope,
                "active_attempt": source,
                "instance": owner,
                "receipt_sha256": helper["_read"](receipt)[1],
            },
            "exit_code": 1,
            "reconciliation_revision": revision,
        }
        proof = {
            "version": 8 if index == 1 else 9,
            "capture": capture,
            "observed_readiness": {
                "status": "monitor_only",
                "paid_dispatch_ready": False,
                "migration_head": CURRENT_MIGRATION_HEAD,
                "blocking_codes": [],
                "execution_locked": True,
                "external_requests": 0,
            },
            "monitor_only_origin": "f" * 64,
            "monitor_sealed_exit": persisted,
            "historical_effects": "not_determined",
            "business_disposition": "unchanged",
            "execution_locked": True,
            "replay_authorized": False,
        }
        assert helper["_target"](proof) is None
        if index > 1:
            assert helper["_sealed_repeat"](proof) and not helper["_pending_monitor"](proof)
            for conflict in (
                {"kind": "pending_monitor_exit"},
                {"monitor_research_exit_at": at},
                {"monitor_sealed_exit": {"exit_at": at, "seal": seal}},
            ):
                with pytest.raises(ValueError, match="PROOF_INVALID"):
                    helper["_target"]({**proof, **conflict})
        path = helper["_proof_path"](tmp_path, source["id"])
        helper["_publish"](path, proof)
        original = source
        _, digest = helper["_read"](path)
        source = {
            "id": str(UUID(int=index + 1)),
            "generation": str(UUID(int=20 + index)),
            "boot": boot,
            "revision": revision,
            "runtime_mode": "monitor_only",
            "old_instance": owner,
            "exit_reconciliation_sha256": digest,
        }
        owner = {"pid": 1001 + index, "started": f"fixture instance {index + 1}"}
        history.append(
            {
                "attempt_id": original["id"],
                "consumed_by": source["id"],
                "evidence_sha256": digest,
                "archive_reason": "SUCCESSOR_ACTIVATED",
                "consumer_attempt": source,
                "confirmed_instance": owner,
                "enable_generation": source["generation"],
                "archived_at": at + 5,
            }
        )
        attempts.append(source)
        state = {
            **scope,
            "active_attempt": source,
            "instance": owner,
            "attempts": attempts,
            "exit_reconciliation_history": history,
        }
    return helper, state, directory, seal


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing_intermediate",
        "fork",
        "changed_digest",
        "wrong_consumer",
        "wrong_current_pid",
        "late_prior_exit",
        "late_consumption",
        "missing_root",
        "cyclic_source",
    ],
)
def test_sealed_exit_successor_checks_each_ancestor_and_preserves_clean_stop(tmp_path, fault):
    helper, state, directory, seal = _build_sealed_exit_history(tmp_path)
    history = state["exit_reconciliation_history"]
    current = state["active_attempt"]
    owner = state["instance"]
    if fault == "missing_intermediate":
        helper["_proof_path"](tmp_path, history[1]["attempt_id"]).unlink()
    elif fault == "missing_root":
        helper["_proof_path"](tmp_path, history[0]["attempt_id"]).unlink()
    elif fault == "fork":
        history.append({**history[1], "consumed_by": str(UUID(int=40))})
    elif fault == "changed_digest":
        history[1]["evidence_sha256"] = "f" * 64
    elif fault == "wrong_consumer":
        history[1]["consumer_attempt"] = history[0]["consumer_attempt"]
    elif fault == "late_prior_exit":
        old = directory / f"recovery-activation-{history[1]['attempt_id']}.json"
        os.utime(old, (399.0, 399.0))
    elif fault == "late_consumption":
        history[1]["archived_at"] = 450.0
    elif fault == "cyclic_source":
        history[-1]["attempt_id"] = current["id"]
    receipt = directory / f"recovery-activation-{current['id']}.json"
    instance_receipt = {
        "version": 1,
        "attempt_id": current["id"],
        "generation": current["generation"],
        "boot": current["boot"],
        "revision": current["revision"],
        "phase": "exited",
        "reason": "unclassified",
        "pid": owner["pid"],
        "process_started": owner["started"],
    }
    if fault == "wrong_current_pid":
        instance_receipt["pid"] += 1
    helper["_publish"](receipt, instance_receipt)
    successor = helper["sealed_exit_successor"]
    if fault:
        with pytest.raises((OSError, ValueError)):
            successor(tmp_path, state, current, 400.0)
        return

    assert successor(tmp_path, state, current, 400.0) == {
        "exit_at": 400.0,
        "seal": seal,
        "first_activation": history[0]["consumed_by"],
        "root_attempt": history[0]["attempt_id"],
        "root_digest": history[0]["evidence_sha256"],
        "parent_attempt": history[-1]["attempt_id"],
        "parent_digest": history[-1]["evidence_sha256"],
    }
    receipt.unlink()
    helper["_publish"](receipt, {**instance_receipt, "reason": "stop_requested"})
    assert (
        helper["archived_sealed_exit_monitor_seal"](tmp_path, state, current, current["boot"])
        == seal
    )
    with pytest.raises(ValueError, match="BINDING_CHANGED"):
        successor(tmp_path, state, current, 400.0)
