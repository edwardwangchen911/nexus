"""A rejected handoff can resume only its exact sealed monitor, never retry research."""

import hashlib
import importlib.util
import json
import os
import time
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from nexus.ops import managed_exit_reconciliation as adapter
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from unit.ops.test_agent_paper_host_service import _executable, _invoke, _register
from unit.ops.test_agent_paper_recovery_control import (
    options,
    prior_boot_maintenance,
    recovery_root,
    starts,
)


@pytest.fixture
def rejected(tmp_path):
    root, env = recovery_root(tmp_path)
    registry, original = prior_boot_maintenance(root, env, tmp_path)
    state = json.loads(registry.read_text())
    active = state["active_attempt"]
    active.update(runtime_mode="monitor_only", clean_monitor_seal="d" * 64)
    state["attempts"][-1] = active
    stopped = json.loads(original.read_text()) | {"phase": "exited", "reason": "stop_requested"}
    original.write_text(json.dumps(stopped))
    stop = {
        "boot": state["boot"],
        "instance": state["instance"],
        "generation": state["generation"],
        "exit": 0,
    }
    stat = original.stat()
    original_identity = (stat.st_dev, stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size)
    digest = hashlib.sha256(
        json.dumps(
            [active, stop, stopped, original_identity, state["boot"]], sort_keys=True
        ).encode()
    ).hexdigest()
    failed = {
        "id": str(uuid4()),
        "at": time.time() - 180,
        "boot": state["boot"],
        "generation": state["generation"],
        "revision": state["revision"],
        "old_instance": state["instance"],
        "old_exit": None,
        "runtime_mode": "research_only",
        "clean_monitor_stop_hold": "b" * 64,
        "clean_monitor_seal": "d" * 64,
        "clean_monitor_stop": digest,
    }
    staged = {
        "attempt": active["id"],
        "source": state["config_hash"],
        "target": "a" * 64,
        "stop": digest,
        "sdk_astra": True,
        "subscription": True,
    }
    state.update(
        project="nexus-fosun-live",
        desired="enabled",
        stopped_confirmed=False,
        config_hash=staged["target"],
        research_profile_transition=staged,
        stop_proof=stop,
        attempt=failed,
        reason="START_RESULT_UNKNOWN",
        next_start_at=0,
    )
    state["attempts"].append(failed)
    registry.write_text(json.dumps(state))
    receipt = original.with_name(f"recovery-activation-{failed['id']}.json")
    rejection = {key: failed[key] for key in ("boot", "generation", "revision")} | {
        "version": 1,
        "attempt_id": failed["id"],
        "phase": "rejected",
        "reason": "PRE_ACTIVATION_REJECTED",
        "pid": 917213,
        "process_started": "isolated rejection",
    }
    receipt.write_text(json.dumps(rejection))
    receipt.chmod(0o600)
    _executable(tmp_path / "bin/sysctl", f"print({state['boot']!r})\n")
    registered = _register(root, state="inactive", exit_code=1)
    registered["ProgramArguments"][-1] = "nexus-fosun-live"
    (tmp_path / "state").write_text(json.dumps(registered))
    options(
        root,
        recovery_status="monitor_only",
        paid_dispatch_ready=False,
        clean_monitor_stop=digest,
        clean_monitor_stop_hold="b" * 64,
        clean_monitor_seal="d" * 64,
    )
    return root, env, registry, original, receipt


def _manager(root, monkeypatch, boot):
    spec = importlib.util.spec_from_file_location(
        "test_rejected_sdk_manager",
        Path(__file__).resolve().parents[4] / "scripts/macos/agent-paper-recovery.py",
    )
    manager = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(manager)
    manager.boot_id = lambda: boot
    manager.process = lambda pid: None
    service = SimpleNamespace(
        _recovery_module=lambda: manager,
        _launchctl_inspection=lambda *_: ("inactive", 1),
        _reconciliation_module=lambda: SimpleNamespace(clean_synthesis_lineage=lambda *_: None),
    )
    monkeypatch.setattr(adapter, "_load_service", lambda _: service)
    monkeypatch.setattr(
        adapter,
        "subprocess",
        SimpleNamespace(
            check_output=lambda *_, **kw: f"CURRENT_MIGRATION_HEAD = {CURRENT_MIGRATION_HEAD!r}"
        ),
    )
    return manager


@pytest.mark.parametrize(
    "reason",
    [
        "PRE_ACTIVATION_REJECTED",
        "RESEARCH_HANDOFF_NOT_PUBLISHED",
        "api_rollback",
        "renewed_rollback",
    ],
)
def test_verified_rejection_resumes_only_original_monitor_and_rechecks_receipt(
    rejected, monkeypatch, reason
):
    root, env, registry, original, receipt = rejected
    before = json.loads(registry.read_text())
    failed = before["attempt"]
    if reason in ("api_rollback", "renewed_rollback"):
        switch = before["research_profile_transition"]
        switch["subscription"] = False
        before["sdk_astra_config_hash"] = switch["source"]
        before["previous_research_config_hash"] = switch["target"]
        if reason == "renewed_rollback":
            before["previous_research_config_hash"] = switch["renewal_from"] = "9" * 64
        registry.write_text(json.dumps(before))
        reason = "PRE_ACTIVATION_REJECTED"
    receipt.write_text(json.dumps(json.loads(receipt.read_text()) | {"reason": reason}))
    previous = (original.read_bytes(), receipt.read_bytes())
    _manager(root, monkeypatch, before["boot"])

    def evidence(pending=None):
        return adapter.read_clean_monitor_stop(root, root / "infra/.env.test", pending=pending)

    assert evidence()[1]["unpublished_monitor_attempt"] == failed["id"]
    result = _invoke(root, env, "enable-recovery", "--project-name", "nexus-fosun-live")
    after = json.loads(registry.read_text())
    assert len(starts(root)) == 1, result.stdout + result.stderr
    assert (original.read_bytes(), receipt.read_bytes()) == previous
    assert after["attempt"]["runtime_mode"] == "monitor_only"
    assert after["last_resolved_attempt"] == failed
    assert after["attempts"][-3:] == [before["active_attempt"], failed, after["attempt"]]
    assert after["config_hash"] == before["research_profile_transition"]["source"]
    assert after.get("sdk_astra_config_hash") == before.get("sdk_astra_config_hash")
    assert after.get("previous_research_config_hash") == before.get("previous_research_config_hash")
    assert "research_profile_transition" not in after
    assert after["rejected_sdk_transition"]["rejected"] == failed["id"]
    assert evidence(after["attempt"])[1]["unpublished_monitor_attempt"] == failed["id"]
    receipt.write_text(receipt.read_text() + "\n")
    assert evidence(after["attempt"]) is None


@pytest.mark.parametrize(
    "case", ["unknown", "live", "other_source", "generation", "seal", "missing", "other_reason"]
)
def test_manager_refuses_unconfirmed_or_changed_research_attempt(rejected, case):
    root, env, registry, _, receipt = rejected
    if case == "unknown":
        receipt.write_text(json.dumps(json.loads(receipt.read_text()) | {"phase": "checking"}))
    elif case == "other_reason":
        receipt.write_text(json.dumps(json.loads(receipt.read_text()) | {"reason": "unclassified"}))
    elif case == "live":
        receipt.write_text(json.dumps(json.loads(receipt.read_text()) | {"pid": os.getpid()}))
    elif case == "generation":
        registry.write_text(
            json.dumps(json.loads(registry.read_text()) | {"generation": str(uuid4())})
        )
    elif case == "seal":
        change = json.loads(registry.read_text())
        change["attempts"][-1]["clean_monitor_seal"] = "4" * 64
        change["attempt"] = change["attempts"][-1]
        registry.write_text(json.dumps(change))
    elif case == "missing":
        receipt.unlink()
    elif case == "other_source":
        with (root / "infra/.env.test").open("a") as stream:
            stream.write("\nCHANGED=true\n")
    previous = registry.read_bytes()
    result = _invoke(root, env, "enable-recovery", "--project-name", "nexus-fosun-live")
    assert result.returncode == 1 and starts(root) == []
    assert registry.read_bytes() == previous
