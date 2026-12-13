"""Real manager processes with isolated launchd and engine boundaries."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from unit.ops.test_agent_paper_host_service import (
    ROOT,
    _calls,
    _executable,
    _invoke,
    _register,
    _service_root,
)

RECOVERY_CHECK_BRANCH = (
    "if {'--service-recovery-check','--service-research-only-check'} & set(sys.argv):\n"
)


def recovery_root(tmp_path, *, schema=CURRENT_MIGRATION_HEAD, scope_hash=None):
    root, environment = _service_root(tmp_path)
    source = ROOT / "scripts/macos/agent-paper-recovery.py"
    if source.exists():
        shutil.copy2(source, root / "scripts/macos" / source.name)
    subprocess.run(["git", "-C", str(root), "add", "."], check=True, capture_output=True)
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
            "-qm",
            "fixture",
        ],
        check=True,
        capture_output=True,
    )
    launchctl = tmp_path / "bin/launchctl"
    launchctl.write_text(
        launchctl.read_text()
        .replace(
            "job = json.loads(state.read_text())",
            "if any('com.nexus.agent-paper-recovery' in arg for arg in sys.argv):\n"
            "    state = state.with_name('recovery-registration')\n"
            "    if not state.exists(): state.write_text('{}')\n"
            "job = json.loads(state.read_text())",
        )
        .replace("elif action == 'kill':\n", "elif action == 'kill':\n    job.pop('pid', None)\n")
        .replace(
            "    sys.exit(options.get('kickstart_exit', 0))",
            "    if options.get('kickstart_timeout'):\n"
            "        __import__('time').sleep(30)\n"
            "    sys.exit(options.get('kickstart_exit', 0))",
        )
    )
    _executable(tmp_path / "bin/sysctl", "print('11111111-1111-1111-1111-111111111111')\n")
    engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
    engine.write_text(
        engine.read_text().replace(
            "if '--service-startup-preflight' in sys.argv:",
            "if '--service-status' in sys.argv:\n"
            "    import subprocess\n"
            "    revision = subprocess.check_output(['git','-C',str(Path(__file__).parents[2]),"
            "'rev-parse','HEAD'],text=True).strip()\n"
            "    heartbeat = {'status':'fresh','release_revision':"
            f"options.get('health_revision',revision),'migration_head':{schema!r}}}\n"
            "    heartbeat.update(options.get('heartbeat_override',{}))\n"
            "    preflight={'status':options.get('health_preflight','ready')}\n"
            "    print(json.dumps({'heartbeat':heartbeat,'preflight':preflight})); "
            "sys.exit(0)\n"
            + RECOVERY_CHECK_BRANCH
            + "    env_file = Path(sys.argv[sys.argv.index('--env-file')+1])\n"
            "    digest = __import__('hashlib').sha256(env_file.read_bytes()).hexdigest()\n"
            "    if options.get('recovery_mutate_env'): env_file.write_bytes(b'CHANGED=true\\n')\n"
            + "    print(json.dumps({'status':options.get('recovery_status','ready'), "
            f"'migration_head':{schema!r}, "
            f"'scope_hash':options.get('scope_hash',{scope_hash!r}), "
            "'blocking_codes':options.get('blocking_codes',[]), "
            "'failed_stage':options.get('failed_stage'), 'safe_code':options.get('safe_code'), "
            "'stage_elapsed_ms':options.get('stage_elapsed_ms'), "
            "'paid_dispatch_ready':options.get('paid_dispatch_ready'), "
            "'execution_locked':True, 'external_requests':0, "
            "'checked_config_hash':digest, "
            "'clean_monitor_stop':options.get('clean_monitor_stop'), "
            "'clean_monitor_stop_hold':options.get('clean_monitor_stop_hold'), "
            "'clean_monitor_seal':options.get('clean_monitor_seal')})); sys.exit(0)\n"
            "if '--service-startup-preflight' in sys.argv:",
        )
    )
    return root, environment


def options(root, **values):
    (root.parent / "control").write_text(json.dumps(values))


def register_pid(root, pid):
    job = _register(root)
    job["pid"] = pid
    (root.parent / "state").write_text(json.dumps(job))


def starts(root):
    return [call for call in _calls(root) if call[:2] == ["launchctl", "kickstart"]]


def test_enable_observes_healthy_host_without_restarting_it(tmp_path):
    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    result = _invoke(root, env, "enable-recovery")
    assert result.returncode == 0, result.stdout + result.stderr
    assert _invoke(root, env, "recover").returncode == 0
    assert starts(root) == []
    state = json.loads((root / ".secrets/nexus-agent-paper/recovery.json").read_text())
    assert state["desired"] == "enabled" and state["attempts"] == []


@pytest.mark.parametrize(
    "override,expected",
    [
        (dict(heartbeat_override=dict(status="stale")), "HEARTBEAT_STALE"),
        (dict(heartbeat_override=dict(status="missing")), "HEARTBEAT_MISSING"),
        (dict(heartbeat_override=dict(status="incompatible")), "HEARTBEAT_INCOMPATIBLE"),
        (dict(heartbeat_override=dict(status="unavailable")), "HEARTBEAT_UNAVAILABLE"),
        (dict(heartbeat_override=dict(status="untrusted child detail")), "HEALTH_REPLY_INVALID"),
        (dict(health_revision="b" * 40), "HEARTBEAT_RELEASE_MISMATCH"),
        (dict(health_preflight="blocked"), "HEALTH_PREFLIGHT_BLOCKED"),
        (
            dict(heartbeat_override=dict(research_only_attempt_id="untrusted child detail")),
            "HEALTH_RUNTIME_MODE_MISMATCH",
        ),
    ],
)
def test_running_health_check_retains_safe_failure_through_recovery(tmp_path, override, expected):
    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    assert _invoke(root, env, "enable-recovery").returncode == 0

    options(root, **override)
    assert _invoke(root, env, "recover").returncode == 0
    result = json.loads(_invoke(root, env, "status").stdout)["recovery"]
    assert result["reason"] == "RUNNING_UNVERIFIED"
    diagnostic = result["last_health_diagnostic"]
    assert set(diagnostic) == {"code", "observed_at", "elapsed_ms"}
    assert diagnostic["code"] == expected
    assert diagnostic["observed_at"] == result["checked_at"]
    assert type(diagnostic["elapsed_ms"]) is int and diagnostic["elapsed_ms"] >= 0

    options(root)
    assert _invoke(root, env, "recover").returncode == 0
    resolved = json.loads(_invoke(root, env, "status").stdout)["recovery"]
    assert resolved["reason"] == "HEALTHY"
    assert resolved["last_health_diagnostic"] == diagnostic
    assert starts(root) == []


def test_manual_stop_disables_recovery_before_failed_stop(tmp_path):
    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    assert _invoke(root, env, "enable-recovery").returncode == 0
    options(root, stop_exit=75)
    assert _invoke(root, env, "stop").returncode == 1
    state = json.loads((root / ".secrets/nexus-agent-paper/recovery.json").read_text())
    assert state["desired"] == "disabled"
    assert _invoke(root, env, "recover").returncode == 0
    assert starts(root) == []


def test_fresh_wrong_revision_cannot_enable_recovery(tmp_path):
    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    options(root, health_revision="b" * 40)
    assert _invoke(root, env, "enable-recovery").returncode == 1
    assert starts(root) == []


def test_existing_observer_registration_must_match_exact_owner(tmp_path):
    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    assert _invoke(root, env, "enable-recovery").returncode == 0
    target = root.parent / "recovery-registration"
    job = json.loads(target.read_text())
    job["ProgramArguments"][1] = "/other/agent-paper-loop-service.py"
    target.write_text(json.dumps(job))
    assert _invoke(root, env, "enable-recovery").returncode == 1
    assert starts(root) == []


@pytest.mark.parametrize("action", ["disable-recovery", "maintenance"])
def test_delayed_wrapper_never_downgrades_after_management_is_disabled(tmp_path, action):
    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    assert _invoke(root, env, "enable-recovery").returncode == 0
    assert _invoke(root, env, action).returncode == 0
    result = _invoke(root, env, "run")
    assert result.returncode == 1
    assert not any(call[0] == "environment" for call in _calls(root))


@pytest.mark.parametrize("action", ["recover", "enable-recovery"])
def test_pending_start_is_not_cleared_by_old_healthy_instance(tmp_path, action):
    from uuid import uuid4

    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    assert _invoke(root, env, "enable-recovery").returncode == 0
    target = root / ".secrets/nexus-agent-paper/recovery.json"
    value = json.loads(target.read_text())
    pending = {
        "id": str(uuid4()),
        "at": value["checked_at"],
        "boot": value["boot"],
        "generation": value["generation"],
        "old_instance": value["instance"],
        "old_exit": 0,
    }
    value["attempt"] = pending
    value["attempts"].append(pending)
    target.write_text(json.dumps(value))
    _invoke(root, env, action)
    after = json.loads(target.read_text())
    assert after["attempt"] == pending and after["generation"] == value["generation"]
    assert starts(root) == []


def test_nonfinite_management_time_fails_closed(tmp_path):
    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    assert _invoke(root, env, "enable-recovery").returncode == 0
    target = root / ".secrets/nexus-agent-paper/recovery.json"
    value = json.loads(target.read_text())
    value["checked_at"] = float("nan")
    target.write_text(json.dumps(value))
    assert _invoke(root, env, "recover").returncode == 1
    assert starts(root) == []


def test_explicit_restart_after_verified_stop_keeps_managed_activation(tmp_path):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        child.terminate()
        child.wait(timeout=10)
        assert _invoke(root, env, "stop").returncode == 0
    finally:
        child.terminate()
        child.wait(timeout=10)
    options(root, kickstart_state="inactive", kickstart_exit=1, exit=0)
    _invoke(root, env, "start")
    value = json.loads((root / ".secrets/nexus-agent-paper/recovery.json").read_text())
    assert value["desired"] == "enabled" and value["attempt"] is not None
    assert len(starts(root)) == 1


def test_classified_dependency_exit_is_rechecked_without_erasing_original_exit(tmp_path):
    from uuid import uuid4

    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
    finally:
        child.terminate()
        child.wait(timeout=10)
    target = root / ".secrets/nexus-agent-paper/recovery.json"
    value = json.loads(target.read_text())
    attempt = {
        "id": str(uuid4()),
        "at": value["checked_at"] - 3601,
        "generation": value["generation"],
        "boot": value["boot"],
        "old_instance": None,
        "old_exit": 0,
    }
    value["attempts"].append(attempt)
    value["attempt"] = attempt
    target.write_text(json.dumps(value))
    receipt = target.with_name("recovery-activation-" + attempt["id"] + ".json")
    receipt.write_text(
        json.dumps(
            {
                "version": 1,
                "attempt_id": attempt["id"],
                "generation": value["generation"],
                "revision": value["revision"],
                "boot": value["boot"],
                "pid": child.pid,
                "process_started": value["instance"]["started"],
                "phase": "exited",
                "reason": "database_unavailable",
            }
        )
    )
    receipt.chmod(0o600)
    _register(root, state="inactive", exit_code=1)
    options(root, kickstart_state="inactive", kickstart_exit=1, exit=1)
    _invoke(root, env, "recover")
    assert len(starts(root)) == 1
    assert json.loads((root.parent / "state").read_text())["exit"] == 1
    assert json.loads(target.read_text())["attempts"][0] == attempt


@pytest.mark.parametrize("block", ["unknown", "nonzero", "safe"])
def test_exited_owned_process_requires_current_eligibility_and_never_repeats_start(tmp_path, block):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
    finally:
        child.terminate()
        child.wait(timeout=10)
    job = _register(root, state="inactive", exit_code=1 if block == "nonzero" else 0)
    (root.parent / "state").write_text(json.dumps(job))
    if block == "unknown":
        options(root, recovery_status="blocked", blocking_codes=["MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"])
    else:
        options(root, kickstart_state="inactive", kickstart_exit=1, exit=0)
    _invoke(root, env, "recover")
    first = len(starts(root))
    assert first == (1 if block == "safe" else 0)
    _invoke(root, env, "recover")
    assert len(starts(root)) == first
    assert json.loads((root.parent / "state").read_text())["exit"] == (
        1 if block == "nonzero" else 0
    )


def test_managed_start_keeps_normal_running_status_contract(tmp_path):
    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    assert _invoke(root, env, "enable-recovery").returncode == 0
    result = _invoke(root, env, "start")
    assert result.returncode == 0
    assert json.loads(result.stdout)["status"] == "running"
    assert starts(root) == []


@pytest.mark.parametrize("launch_state", ["inactive", "starting", "timeout"])
def test_managed_start_never_reports_success_for_an_unconfirmed_launch(tmp_path, launch_state):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        child.terminate()
        child.wait(timeout=10)
        assert _invoke(root, env, "stop").returncode == 0
    finally:
        child.terminate()
        child.wait(timeout=10)
    options(
        root,
        kickstart_state="inactive" if launch_state == "timeout" else launch_state,
        kickstart_timeout=launch_state == "timeout",
        kickstart_exit=1,
        exit=0,
    )
    result = _invoke(root, env, "start")
    assert result.returncode == 1
    assert json.loads(result.stdout)["error_code"] == "AGENT_PAPER_RECOVERY_START_UNCONFIRMED"
    target = root / ".secrets/nexus-agent-paper/recovery.json"
    attempt = json.loads(target.read_text())["attempt"]
    assert attempt is not None
    repeated = _invoke(root, env, "start")
    assert repeated.returncode == 1
    assert json.loads(repeated.stdout) == json.loads(result.stdout)
    assert json.loads(target.read_text())["attempt"] == attempt
    assert len(starts(root)) == 1


@pytest.mark.parametrize(
    "case", ["hourly_limit", "backoff", "clock_reversed", "reboot", "pid_reused"]
)
def test_recovery_preserves_limits_and_boot_process_identity(tmp_path, case):
    from uuid import uuid4

    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
    finally:
        child.terminate()
        child.wait(timeout=10)
    target = root / ".secrets/nexus-agent-paper/recovery.json"
    value = json.loads(target.read_text())
    if case == "hourly_limit":
        value["attempts"] = [
            {
                "id": str(uuid4()),
                "at": value["checked_at"],
                "boot": value["boot"],
                "generation": value["generation"],
            }
            for _ in range(3)
        ]
    elif case == "backoff":
        value["next_start_at"] = value["checked_at"] + 900
    elif case == "clock_reversed":
        value["checked_at"] += 3600
    elif case == "reboot":
        value["boot"] = str(uuid4())
    elif case == "pid_reused":
        value["instance"] = {"pid": os.getpid(), "started": "old-process-start"}
    target.write_text(json.dumps(value))
    _register(root, state="inactive", exit_code=1 if case == "reboot" else 0)
    options(root, kickstart_state="inactive", kickstart_exit=1)
    _invoke(root, env, "recover")
    assert len(starts(root)) == (1 if case == "reboot" else 0)
    after = json.loads(target.read_text())
    assert after["attempts"][: len(value["attempts"])] == value["attempts"]
    if case in {"backoff", "hourly_limit"}:
        assert after["reason"] == "RATE_LIMITED"


def test_failed_inspection_replaces_stale_healthy_diagnostic(tmp_path):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
    finally:
        child.terminate()
        child.wait(timeout=10)
    _register(root, state="inactive", exit_code=0)
    (root / ".venv/bin/nexus-engine-agent-paper-loop").write_text("print('bad receipt')\n")
    assert _invoke(root, env, "recover").returncode == 0
    result = _invoke(root, env, "status")
    assert json.loads(result.stdout)["recovery"]["reason"] == "INSPECTION_UNAVAILABLE"
    assert starts(root) == []


def add_activation(root, *, pending=False):
    from uuid import uuid4

    target = root / ".secrets/nexus-agent-paper/recovery.json"
    value = json.loads(target.read_text())
    attempt = {
        "id": str(uuid4()),
        "at": value["checked_at"] - 3601,
        "generation": value["generation"],
        "boot": value["boot"],
        "revision": value["revision"],
        "old_instance": None,
        "old_exit": 0,
    }
    value["attempts"].append(attempt)
    value["attempt"] = attempt if pending else None
    target.write_text(json.dumps(value))
    receipt = target.with_name("recovery-activation-" + attempt["id"] + ".json")
    receipt.write_text(
        json.dumps(
            {
                "version": 1,
                "attempt_id": attempt["id"],
                "generation": attempt["generation"],
                "revision": value["revision"],
                "boot": value["boot"],
                "pid": value["instance"]["pid"],
                "process_started": value["instance"]["started"],
                "phase": "exited",
                "reason": "database_unavailable",
            }
        )
    )
    receipt.chmod(0o600)
    return target, receipt


@pytest.mark.parametrize("pending", [False, True])
def test_verified_managed_stop_and_upgrade_preserve_history_and_allow_one_new_start(
    tmp_path, pending
):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        target, receipt = add_activation(root, pending=pending)
    finally:
        child.terminate()
        child.wait(timeout=10)
    before = receipt.read_bytes()
    assert _invoke(root, env, "stop").returncode == 0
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
    options(root, kickstart_state="inactive", kickstart_exit=1, exit=0)
    _invoke(root, env, "start")
    assert len(starts(root)) == 1
    assert receipt.read_bytes() == before
    assert json.loads(target.read_text())["attempt"] is not None


def test_historical_classified_exit_never_authorizes_new_instance_unknown_exit(tmp_path):
    from uuid import uuid4

    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        target, _ = add_activation(root)
    finally:
        child.terminate()
        child.wait(timeout=10)
    value = json.loads(target.read_text())
    value["generation"] = str(uuid4())
    target.write_text(json.dumps(value))
    _register(root, state="inactive", exit_code=1)
    _invoke(root, env, "recover")
    assert starts(root) == []
    assert json.loads(target.read_text())["reason"] == "EXIT_UNCLASSIFIED"


def test_observed_unconfirmed_exit_remains_blocked_after_new_boot(tmp_path):
    from uuid import uuid4

    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
    finally:
        child.terminate()
        child.wait(timeout=10)
    _register(root, state="inactive", exit_code=75)
    _invoke(root, env, "recover")
    target = root / ".secrets/nexus-agent-paper/recovery.json"
    value = json.loads(target.read_text())
    value["boot"] = str(uuid4())
    target.write_text(json.dumps(value))
    (root.parent / "state").write_text("{}")
    _invoke(root, env, "recover")
    assert starts(root) == []


@pytest.mark.parametrize("fault", ["exit75", "owner", "corrupt"])
def test_status_keeps_management_diagnostics_on_errors(tmp_path, fault):
    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    assert _invoke(root, env, "enable-recovery").returncode == 0
    if fault == "exit75":
        _register(root, state="inactive", exit_code=75)
    elif fault == "owner":
        options(root, duplicate_owner=True)
    else:
        (root / ".secrets/nexus-agent-paper/recovery.json").write_text("private-invalid-canary")
    result = _invoke(root, env, "status")
    assert result.returncode == 1
    payload = json.loads(result.stdout)
    assert payload["recovery"]["desired"] == ("unknown" if fault == "corrupt" else "enabled")
    assert "private-invalid-canary" not in result.stdout + result.stderr


def test_deployment_can_enroll_existing_host_in_maintenance_before_one_managed_cutover(tmp_path):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "maintenance").returncode == 0
        target = root / ".secrets/nexus-agent-paper/recovery.json"
        assert json.loads(target.read_text())["desired"] == "maintenance"
        assert not (root.parent / "recovery-registration").exists()
    finally:
        child.terminate()
        child.wait(timeout=10)
    assert _invoke(root, env, "stop").returncode == 0
    options(root, kickstart_state="inactive", kickstart_exit=1, exit=0)
    _invoke(root, env, "start")
    assert len(starts(root)) == 1
    assert json.loads(target.read_text())["attempt"] is not None


def test_missing_registration_does_not_become_a_clean_exit_through_stop(tmp_path):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
    finally:
        child.terminate()
        child.wait(timeout=10)
    (root.parent / "state").write_text("{}")
    result = _invoke(root, env, "stop")
    assert result.returncode == 1
    value = json.loads((root / ".secrets/nexus-agent-paper/recovery.json").read_text())
    assert value.get("stopped_confirmed") is not True
    _invoke(root, env, "start")
    assert starts(root) == []


@pytest.mark.parametrize(
    "last_exit,expected",
    [
        (0, "AGENT_PAPER_RECOVERY_START_UNCONFIRMED"),
        (75, "AGENT_PAPER_SERVICE_START_FAILED"),
    ],
)
def test_new_running_process_requires_activation_receipt_and_safe_exit(
    tmp_path, last_exit, expected
):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
    finally:
        child.terminate()
        child.wait(timeout=10)
    assert _invoke(root, env, "stop").returncode == 0
    options(root, kickstart_state="running", kickstart_exit=0, exit=last_exit)
    result = _invoke(root, env, "start")
    assert result.returncode == 1
    assert json.loads(result.stdout)["error_code"] == expected
    value = json.loads((root / ".secrets/nexus-agent-paper/recovery.json").read_text())
    assert value["attempt"] is not None and len(starts(root)) == 1


def test_reenrolling_same_healthy_instance_keeps_its_activation_exit_authority(tmp_path):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        target, receipt = add_activation(root)
        value = json.loads(target.read_text())
        value["active_attempt"] = value["attempts"][-1]
        target.write_text(json.dumps(value))
        original = receipt.read_bytes()
        assert _invoke(root, env, "disable-recovery").returncode == 0
        assert _invoke(root, env, "enable-recovery").returncode == 0
        assert starts(root) == []
    finally:
        child.terminate()
        child.wait(timeout=10)
    _register(root, state="inactive", exit_code=1)
    _invoke(root, env, "recover")
    assert len(starts(root)) == 1
    assert receipt.read_bytes() == original


@pytest.mark.parametrize("eligible", [False, True])
def test_old_boot_pending_keeps_history_and_requires_current_business_eligibility(
    tmp_path, eligible
):
    from uuid import uuid4

    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        target, receipt = add_activation(root, pending=True)
        value = json.loads(target.read_text())
        original_attempt = value["attempt"]
        content = json.loads(receipt.read_text())
        content["phase"] = "activated"
        receipt.write_text(json.dumps(content))
        original_receipt = receipt.read_bytes()
    finally:
        child.terminate()
        child.wait(timeout=10)
    _executable(tmp_path / "bin/sysctl", "print(" + repr(str(uuid4())) + ")\n")
    (root.parent / "state").write_text("{}")
    options(root, recovery_status="ready" if eligible else "blocked")
    _invoke(root, env, "recover")
    assert len(starts(root)) == int(eligible)
    assert receipt.read_bytes() == original_receipt
    current = json.loads(target.read_text())
    assert current["attempts"][0] == original_attempt
    assert (current["attempt"]["id"] != original_attempt["id"]) is eligible


@pytest.mark.parametrize("phase", ["missing", "checking", "rejected", "wrong_health", "activated"])
def test_pending_confirmation_requires_exact_activation_and_fresh_health(tmp_path, phase):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        target, receipt = add_activation(root, pending=True)
        pending = json.loads(target.read_text())["attempt"]
        if phase == "missing":
            receipt.unlink()
        else:
            value = json.loads(receipt.read_text())
            value["phase"] = "activated" if phase == "wrong_health" else phase
            receipt.write_text(json.dumps(value))
        if phase == "wrong_health":
            options(root, health_revision="b" * 40)
        _invoke(root, env, "recover")
        state = json.loads(target.read_text())
        if phase == "activated":
            assert state["attempt"] is None
            assert state["active_attempt"] == pending
            result = _invoke(root, env, "start")
            assert result.returncode == 0 and json.loads(result.stdout)["status"] == "running"
        else:
            assert state["attempt"] == pending
        assert starts(root) == []
    finally:
        child.terminate()
        child.wait(timeout=10)


@pytest.mark.parametrize(
    "case",
    [
        "ready",
        "unknown",
        "missing",
        "checking",
        "wrong_attempt",
        "wrong_boot",
        "wrong_generation",
        "wrong_revision",
        "live",
        "exit75",
    ],
)
def test_revoked_pending_guard_exit_settles_disabled_then_reenables_once(tmp_path, case):
    """Real child guard, manager subprocesses and process exit; only launchd/DB are isolated."""
    root, env = recovery_root(tmp_path)
    clock = tmp_path / "clock"
    clock.write_text("2000000000")
    helper = root / "scripts/macos/agent-paper-recovery.py"
    helper.write_text(
        helper.read_text().replace(
            'LABEL = "com.nexus.agent-paper-recovery"',
            f"time.time = lambda: float(Path({str(clock)!r}).read_text())\n"
            'LABEL = "com.nexus.agent-paper-recovery"',
        )
    )
    previous = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, previous.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
    finally:
        previous.terminate()
        previous.wait(timeout=10)
    _register(root, state="inactive", exit_code=0)
    options(root, kickstart_state="inactive", exit=1)
    assert _invoke(root, env, "recover").returncode == 0
    target = root / ".secrets/nexus-agent-paper/recovery.json"
    before = json.loads(target.read_text())
    original = before["attempt"]
    assert original is not None and len(starts(root)) == 1
    # Pause immediately before the actual guard's final locked validation.
    source = """
import asyncio, json, sys
from pathlib import Path
from nexus.ops import agent_paper_recovery as readiness
from nexus.ops.agent_paper_recovery_activation import make_recovery_guard
from nexus.settings import EngineSettings
root = Path(sys.argv[1])
state = json.loads((root / ".secrets/nexus-agent-paper/recovery.json").read_text())
settings = EngineSettings(release_revision=state["revision"])
async def ready(_): return {"status": "ready"}
checks = []
def quiescent():
    checks.append(True)
    if len(checks) == 2:
        print("at-final-guard", flush=True)
        assert sys.stdin.readline().strip() == "continue"
readiness.inspect_recovery_readiness = ready
readiness.require_recovery_process_quiescence = quiescent
guard = make_recovery_guard(settings, repo_root=root,
    env_file=root / "infra/.env.test", generation=state["generation"],
    attempt_id=state["attempt"]["id"])
try:
    asyncio.run(guard(settings))
except ValueError:
    print("rejected", flush=True)
    assert sys.stdin.readline().strip() == "exit"
    sys.exit(1)
raise AssertionError("revoked child activated")
"""
    child_env = {**env, "PYTHONPATH": str(ROOT / "engine/src")}
    child = subprocess.Popen(
        [sys.executable, "-u", "-c", source, str(root)],
        env=child_env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout.readline().strip() == "at-final-guard"
        assert _invoke(root, env, "disable-recovery").returncode == 0
        disabled = json.loads(target.read_text())
        assert disabled["generation"] != original["generation"]
        assert disabled["attempt"] == original
        child.stdin.write("continue\n")
        child.stdin.flush()
        assert child.stdout.readline().strip() == "rejected"
        receipt = target.with_name(f"recovery-activation-{original['id']}.json")
        saved = receipt.read_bytes()
        evidence = json.loads(saved)
        assert evidence["phase"] == "rejected"
        assert evidence["reason"] == "PRE_ACTIVATION_REJECTED"
        if case != "live":
            child.stdin.write("exit\n")
            child.stdin.flush()
            assert child.wait(timeout=10) == 1
        if case == "missing":
            receipt.unlink()
        elif case in {
            "checking",
            "wrong_attempt",
            "wrong_boot",
            "wrong_generation",
            "wrong_revision",
        }:
            field, value = {
                "checking": ("phase", "checking"),
                "wrong_attempt": ("attempt_id", "22222222-2222-2222-2222-222222222222"),
                "wrong_boot": ("boot", "22222222-2222-2222-2222-222222222222"),
                "wrong_generation": ("generation", "22222222-2222-2222-2222-222222222222"),
                "wrong_revision": ("revision", "b" * 40),
            }[case]
            evidence[field] = value
            receipt.write_text(json.dumps(evidence))
        _register(root, state="inactive", exit_code=75 if case == "exit75" else 1)
        preserved = receipt.read_bytes() if receipt.exists() else None
        _invoke(root, env, "recover")
        settled = json.loads(target.read_text())
        assert settled["desired"] == "disabled"
        assert settled["attempts"] == before["attempts"]
        assert len(starts(root)) == 1
        assert (receipt.read_bytes() if receipt.exists() else None) == preserved
        if case in {"ready", "unknown"}:
            assert settled["attempt"] is None
            assert settled["last_attempt_resolution"] == "REVOKED_BEFORE_ACTIVATION"
            assert settled["attempt_resolutions"][-1]["exit"] == 1
            assert settled["rejected_start"] == original
        else:
            assert settled["attempt"] == original
        if case == "unknown":
            options(
                root, recovery_status="blocked", blocking_codes=["MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"]
            )
        clock.write_text("2000000061")
        result = _invoke(root, env, "enable-recovery")
        after = json.loads(target.read_text())
        if case == "ready":
            assert result.returncode == 0, result.stdout + result.stderr
            assert len(starts(root)) == 2
            assert after["attempt"]["id"] != original["id"]
            assert after["attempts"][:-1] == before["attempts"]
            assert after["desired"] == "enabled"
            assert any(c[0] == "engine" and "--service-recovery-check" in c for c in _calls(root))
            _invoke(root, env, "recover")
            assert len(starts(root)) == 2
        else:
            assert result.returncode == 1
            assert after["desired"] == "disabled"
            assert len(starts(root)) == 1
        assert (receipt.read_bytes() if receipt.exists() else None) == preserved
    finally:
        if child.poll() is None:
            child.terminate()
        child.communicate(timeout=10)


def test_healthy_reenrollment_keeps_local_resolution_audit(tmp_path):
    root, env = recovery_root(tmp_path)
    register_pid(root, os.getpid())
    assert _invoke(root, env, "enable-recovery").returncode == 0
    target = root / ".secrets/nexus-agent-paper/recovery.json"
    before = json.loads(target.read_text())
    audit = [{"reason": "REVOKED_BEFORE_ACTIVATION", "exit": 1, "at": before["checked_at"]}]
    before["attempt_resolutions"] = audit
    target.write_text(json.dumps(before))
    assert _invoke(root, env, "disable-recovery").returncode == 0
    assert _invoke(root, env, "enable-recovery").returncode == 0
    assert json.loads(target.read_text())["attempt_resolutions"] == audit
    assert starts(root) == []


def test_exact_unclassified_exit_diagnostic_does_not_allow_auto_recovery(tmp_path):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        target, receipt = add_activation(root)
        data = json.loads(target.read_text())
        data["active_attempt"] = data["attempts"][-1]
        target.write_text(json.dumps(data))
        value = json.loads(receipt.read_text())
        value.update(
            reason="unclassified",
            exit_stage="host_loop",
            exit_code="AGENT_PAPER_LOOP_RESULT_UNKNOWN",
        )
        receipt.write_text(json.dumps(value))
    finally:
        child.terminate()
        child.wait(timeout=10)
    before = receipt.read_bytes()
    _register(root, state="inactive", exit_code=1)
    _invoke(root, env, "recover")
    assert starts(root) == []
    assert json.loads(target.read_text())["reason"] == "EXIT_UNCLASSIFIED"
    assert receipt.read_bytes() == before


def test_pending_receipt_write_cannot_authorize_recovery(tmp_path):
    root, env = recovery_root(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        target, receipt = add_activation(root)
        data = json.loads(target.read_text())
        data["active_attempt"] = data["attempts"][-1]
        target.write_text(json.dumps(data))
        marker = receipt.with_suffix(".write-pending")
        marker.write_text("unconfirmed")
        marker.chmod(0o600)
    finally:
        child.terminate()
        child.wait(timeout=10)
    _register(root, state="inactive", exit_code=1)
    _invoke(root, env, "recover")
    assert starts(root) == []
    assert marker.exists()


def prior_boot_maintenance(root, env, tmp_path):
    """A managed active instance lost to reboot, with its original receipt intact."""
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        register_pid(root, child.pid)
        assert _invoke(root, env, "enable-recovery").returncode == 0
        target, receipt = add_activation(root)
        state = json.loads(target.read_text())
        state["active_attempt"] = state["attempts"][-1]
        target.write_text(json.dumps(state))
        value = json.loads(receipt.read_text())
        value.update(phase="activated", reason="READY")
        receipt.write_text(json.dumps(value))
        assert _invoke(root, env, "maintenance").returncode == 0
    finally:
        child.terminate()
        child.wait(timeout=10)
    _executable(tmp_path / "bin/sysctl", "print('22222222-2222-2222-2222-222222222222')\n")
    (root.parent / "state").write_text("{}")
    return target, receipt


@pytest.mark.parametrize("eligible,reused_pid", [(False, False), (True, False), (True, True)])
def test_reenable_prior_boot_active_host_preserves_history_and_current_admission(
    tmp_path, eligible, reused_pid
):
    root, env = recovery_root(tmp_path)
    target, receipt = prior_boot_maintenance(root, env, tmp_path)
    if reused_pid:
        # A current unrelated process may reuse the old numeric PID after reboot.
        state = json.loads(target.read_text())
        evidence = json.loads(receipt.read_text())
        state["instance"]["pid"] = evidence["pid"] = os.getpid()
        target.write_text(json.dumps(state))
        receipt.write_text(json.dumps(evidence))
    before = target.read_bytes()
    state = json.loads(before)
    original_receipt = receipt.read_bytes()
    options(root, recovery_status="ready" if eligible else "blocked")
    result = _invoke(root, env, "enable-recovery")
    assert result.returncode == (0 if eligible else 1), result.stdout + result.stderr
    assert len(starts(root)) == int(eligible)
    after = json.loads(target.read_text())
    if eligible:
        assert after["desired"] == "enabled"
        assert after["attempts"][:-1] == state["attempts"]
        assert after["attempt"]["boot"] == "22222222-2222-2222-2222-222222222222"
        assert after["attempt"]["id"] != state["active_attempt"]["id"]
        assert after["active_attempt"] == state["active_attempt"]
        assert after.get("stopped_confirmed") is not True
        assert after.get("stop_proof") == state.get("stop_proof")
        assert any(c[0] == "engine" and "--service-recovery-check" in c for c in _calls(root))
        _invoke(root, env, "recover")
        assert len(starts(root)) == 1
    else:
        assert target.read_bytes() == before
    assert receipt.read_bytes() == original_receipt


@pytest.mark.parametrize(
    "case",
    [
        "same_boot",
        "attempt_boot",
        "missing_receipt",
        "receipt_boot",
        "receipt_attempt",
        "receipt_generation",
        "receipt_revision",
        "receipt_owner",
        "checking",
        "unclassified",
        "write_pending",
        "owner_binding",
        "boot_unavailable",
        "status_unknown",
        "unknown_exit",
        "exit75",
        "pending",
        "config_changed",
    ],
)
def test_reenable_prior_boot_active_rejects_unverified_identity_without_mutation(tmp_path, case):
    root, env = recovery_root(tmp_path)
    target, receipt = prior_boot_maintenance(root, env, tmp_path)
    state = json.loads(target.read_text())
    evidence = json.loads(receipt.read_text())
    if case == "same_boot":
        _executable(tmp_path / "bin/sysctl", "print('11111111-1111-1111-1111-111111111111')\n")
    elif case == "attempt_boot":
        state["active_attempt"]["boot"] = "33333333-3333-3333-3333-333333333333"
        state["attempts"][-1] = state["active_attempt"]
    elif case.startswith("receipt_"):
        key, value = {
            "receipt_boot": ("boot", "33333333-3333-3333-3333-333333333333"),
            "receipt_attempt": ("attempt_id", "33333333-3333-3333-3333-333333333333"),
            "receipt_generation": ("generation", "33333333-3333-3333-3333-333333333333"),
            "receipt_revision": ("revision", "b" * 40),
            "receipt_owner": ("process_started", "another process birth"),
        }[case]
        evidence[key] = value
    elif case == "checking":
        evidence["phase"] = "checking"
    elif case == "unclassified":
        evidence.update(phase="exited", reason="unclassified")
    elif case == "write_pending":
        marker = receipt.with_suffix(".write-pending")
        marker.write_text("unconfirmed")
        marker.chmod(0o600)
    elif case == "owner_binding":
        state["instance"]["pid"] = os.getpid()
    elif case == "boot_unavailable":
        _executable(tmp_path / "bin/sysctl", "print('unavailable')\n")
    elif case == "status_unknown":
        _register(root, state="error")
    elif case == "unknown_exit":
        state["unconfirmed_exit"] = {"exit": 75}
    elif case == "exit75":
        _register(root, state="inactive", exit_code=75)
    elif case == "pending":
        state["attempt"] = state["active_attempt"]
    elif case == "config_changed":
        with (root / "infra/.env.test").open("a") as stream:
            stream.write("\n# changed configuration\n")
    target.write_text(json.dumps(state))
    receipt.write_text(json.dumps(evidence))
    if case == "missing_receipt":
        receipt.unlink()
    original_state = target.read_bytes()
    original_receipt = receipt.read_bytes() if receipt.exists() else None
    result = _invoke(root, env, "enable-recovery")
    assert result.returncode == 1, result.stdout + result.stderr
    assert starts(root) == []
    assert target.read_bytes() == original_state
    assert (receipt.read_bytes() if receipt.exists() else None) == original_receipt


@pytest.mark.parametrize("pause", ["install", "rate", "business"])
def test_prior_boot_reenable_upgrade_and_reentry_keep_original_authority(tmp_path, pause):
    root, env = recovery_root(tmp_path)
    target, receipt = prior_boot_maintenance(root, env, tmp_path)
    state = json.loads(target.read_text())
    state["schema"] = "0098_sdk_tool_barrier"
    state["exit_reconciliation_history"] = [{"consumed_by": "historical-only"}]
    if pause == "rate":
        state["next_start_at"] = state["checked_at"] + 3600
    target.write_text(json.dumps(state))
    original_receipt = receipt.read_bytes()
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
    revision = subprocess.check_output(
        ["git", "-C", str(root), "rev-parse", "HEAD"], text=True
    ).strip()
    registration = root.parent / "recovery-registration"
    saved_registration = registration.read_bytes()
    engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
    saved_engine = engine.read_text()
    if pause == "install":
        registration.write_text("{}")
        launchctl = tmp_path / "bin/launchctl"
        saved_launchctl = launchctl.read_text()
        launchctl.write_text(
            saved_launchctl.replace(
                "if action == 'bootstrap':",
                "if action == 'bootstrap' and 'com.nexus.agent-paper-recovery' in sys.argv[3]:\n"
                "    sys.exit(1)\n"
                "if action == 'bootstrap':",
            )
        )
    elif pause == "business":
        engine.write_text(
            saved_engine.replace(
                RECOVERY_CHECK_BRANCH,
                RECOVERY_CHECK_BRANCH
                + "    if options.get('seen_ready'): options['recovery_status'] = 'blocked'\n"
                "    else: control.write_text(json.dumps({'seen_ready':True}))\n",
            )
        )
    first = _invoke(root, env, "enable-recovery")
    after = json.loads(target.read_text())
    assert starts(root) == []
    assert after["attempts"] == state["attempts"]
    assert after["active_attempt"] == state["active_attempt"]
    assert after["instance"] == state["instance"] and after["boot"] == state["boot"]
    assert after["exit_reconciliation_history"] == state["exit_reconciliation_history"]
    assert after["revision"] == revision and after["schema"] == CURRENT_MIGRATION_HEAD
    assert after["next_start_at"] == state["next_start_at"]
    assert receipt.read_bytes() == original_receipt
    if pause == "install":
        assert first.returncode == 1 and after["desired"] == "disabled"
        launchctl.write_text(saved_launchctl)
        registration.write_bytes(saved_registration)
    elif pause == "rate":
        assert after["reason"] == "RATE_LIMITED"
        # Advance only the deterministic test's rate window, not production policy.
        after["next_start_at"] = 0
        target.write_text(json.dumps(after))
    else:
        assert after["reason"] == "BUSINESS_OR_DEPENDENCY_BLOCKED"
        diagnostic = after["last_start_diagnostic"]
        assert diagnostic == {
            "check": "engine_readiness",
            "blocking_codes": [],
            "mode": "automatic",
            "observed_at": after["checked_at"],
        }
        engine.write_text(saved_engine)
        options(root)
    second = _invoke(root, env, "enable-recovery")
    assert second.returncode == 0, second.stdout + second.stderr
    final = json.loads(target.read_text())
    assert len(starts(root)) == 1 and final["attempts"][:-1] == state["attempts"]
    assert final["active_attempt"] == state["active_attempt"]
    assert final["exit_reconciliation_history"] == state["exit_reconciliation_history"]
    assert receipt.read_bytes() == original_receipt
    if pause == "business":
        visible = json.loads(_invoke(root, env, "status").stdout)["recovery"]
        assert visible["last_start_diagnostic"] == diagnostic


@pytest.mark.parametrize("boundary", ["admission", "install"])
def test_prior_boot_reenable_rechecks_evidence_after_external_boundaries(tmp_path, boundary):
    root, env = recovery_root(tmp_path)
    target, receipt = prior_boot_maintenance(root, env, tmp_path)
    before = json.loads(target.read_text())
    mutation = f"Path({str(receipt.with_suffix('.write-pending'))!r}).write_text('unknown')"
    if boundary == "admission":
        engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
        engine.write_text(
            engine.read_text().replace(
                RECOVERY_CHECK_BRANCH,
                RECOVERY_CHECK_BRANCH + "    " + mutation + "\n",
            )
        )
    else:
        (root.parent / "recovery-registration").write_text("{}")
        launchctl = tmp_path / "bin/launchctl"
        launchctl.write_text(
            launchctl.read_text().replace(
                "if action == 'bootstrap':",
                "if action == 'bootstrap' and 'com.nexus.agent-paper-recovery' in sys.argv[3]:\n"
                "    " + mutation + "\nif action == 'bootstrap':",
            )
        )
    result = _invoke(root, env, "enable-recovery")
    assert result.returncode == 1
    after = json.loads(target.read_text())
    assert starts(root) == [] and after["attempts"] == before["attempts"]
    assert after["active_attempt"] == before["active_attempt"]
    assert after["desired"] == ("maintenance" if boundary == "admission" else "disabled")


def _start_with_inspection_timeout(root, env, *, recheck):
    from contextlib import redirect_stderr, redirect_stdout
    from io import StringIO
    from unittest.mock import patch

    from nexus.ops.managed_exit_reconciliation import _load_service

    original = subprocess.run
    inspections = 0
    final_inspection = False

    def run(command, **kwargs):
        nonlocal inspections, final_inspection
        if inspections == 2 and command[:2] == ["launchctl", "print"]:
            final_inspection = True
        if "--service-research-only-check" in command:
            inspections += 1
            assert kwargs["timeout"] == 45
            assert "--report-readiness-stage" in command
            if inspections == (2 if recheck else 1):
                raise subprocess.TimeoutExpired(
                    ["private-sentinel"],
                    45,
                    output=b"private-sentinel",
                    stderr=(
                        b"private-sentinel\nnexus-readiness-stage=host_lock\n"
                        b"nexus-readiness-stage=monitor_replacement\n"
                        b"nexus-readiness-stage=private-sentinel\n"
                    )
                    if recheck
                    else None,
                )
        return original(command, **kwargs)

    args = [
        "start",
        "--resume-research-only",
        "--repo-root",
        str(root),
        "--env-file",
        "infra/.env.test",
        "--project-name",
        "nexus-fosun-live",
    ]
    with (
        patch.dict(os.environ, env, clear=True),
        patch.dict(sys.modules),
        patch.object(subprocess, "run", run),
        redirect_stdout(StringIO()) as out,
        redirect_stderr(StringIO()) as err,
    ):
        code = _load_service(root).main(args)
    assert inspections == (2 if recheck else 1)
    assert final_inspection == recheck
    return subprocess.CompletedProcess(args, code, out.getvalue(), err.getvalue())


@pytest.mark.parametrize(
    "case",
    (
        "valid",
        "reused_pid",
        "wrong_boot",
        "bad_exit",
        "late_pending",
        "paid",
        "forged",
        "no_hold",
        "verified_seal",
        "bad_seal",
        "wrong_receipt",
        "unconfirmed_exit",
        "same_boot_reused_pid",
        "newer_attempt",
        "explicit_research",
        "research_other_boot",
        "research_missing_seal",
        "research_dependency_timeout",
        "research_second_check_timeout",
        "research_unpublished",
        "research_commit_unknown",
        "research_config_changed_after_check",
        "research_first_nasdaq_port",
        "research_profile_switch",
        "research_profile_missing_recheck",
        "research_initial_timeout",
        "research_recheck_timeout",
        "research_invalid_reply",
        "research_process_failure",
    ),
)
def test_clean_restricted_stop_across_boot_preserves_original_proof(tmp_path, case):
    import hashlib
    from uuid import uuid4

    root, env = recovery_root(tmp_path)
    target, receipt = prior_boot_maintenance(root, env, tmp_path)
    state = json.loads(target.read_text())
    old = state["active_attempt"]
    profile = case.startswith("research_profile_")
    old["runtime_mode"] = "research_only" if profile else "monitor_only"
    state["attempts"][-1] = old
    state["desired"] = "disabled"
    state["project"] = "nexus-fosun-live"
    # The first fixture uses its ordinary test project. Isolate the formal-label
    # equivalent of a boot whose supervision registration has not loaded yet.
    (tmp_path / "recovery-registration").unlink(missing_ok=True)
    for plist in tmp_path.rglob("com.nexus.agent-paper-recovery.plist"):
        plist.unlink()
    state["stopped_confirmed"] = True
    evidence = json.loads(receipt.read_text())
    evidence.update(phase="exited", reason="stop_requested")
    if case in {"reused_pid", "same_boot_reused_pid"}:
        state["instance"]["pid"] = evidence["pid"] = os.getpid()
    state["stop_proof"] = {
        "boot": state["boot"],
        "instance": state["instance"],
        "exit": 0,
        "generation": state["generation"],
    }
    target_boot = "22222222-2222-2222-2222-222222222222"
    research = case == "explicit_research" or case.startswith("research_")
    if case in {
        "same_boot_reused_pid",
        "explicit_research",
        "research_missing_seal",
        "research_dependency_timeout",
        "research_second_check_timeout",
        "research_unpublished",
        "research_commit_unknown",
        "research_config_changed_after_check",
        "research_first_nasdaq_port",
        "research_profile_switch",
        "research_profile_missing_recheck",
        "research_initial_timeout",
        "research_recheck_timeout",
        "research_invalid_reply",
        "research_process_failure",
    }:
        target_boot = state["boot"]
        _executable(tmp_path / "bin/sysctl", f"print({target_boot!r})\n")
    if case == "wrong_boot":
        # The same proof cannot authorize any other destination boot.
        _executable(tmp_path / "bin/sysctl", "print('33333333-3333-3333-3333-333333333333')\n")
    if case == "bad_exit":
        state["stop_proof"]["exit"] = 75
    if case == "late_pending":
        state["attempt"] = old
    if case == "wrong_receipt":
        evidence["process_started"] = "wrong"
    if case == "unconfirmed_exit":
        state["unconfirmed_exit"] = {"exit": 75}
    if case == "newer_attempt":
        state["attempts"].append({**old, "id": str(uuid4()), "boot": target_boot})
    target.write_text(json.dumps(state))
    receipt.write_text(json.dumps(evidence))
    before_receipt = receipt.read_bytes()
    info = receipt.stat()
    stat_binding = (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns, info.st_size)
    digest = hashlib.sha256(
        json.dumps(
            [old, state["stop_proof"], evidence, stat_binding, target_boot], sort_keys=True
        ).encode()
    ).hexdigest()
    timeout = case in {"research_dependency_timeout", "research_second_check_timeout"}
    options(
        root,
        recovery_status="blocked"
        if case == "research_dependency_timeout"
        else "research_only"
        if research
        else "ready"
        if case == "paid"
        else "monitor_only",
        paid_dispatch_ready=case == "paid" or research,
        clean_monitor_stop="a" * 64 if case == "forged" else digest,
        clean_monitor_stop_hold=None if case == "no_hold" else "b" * 64,
        clean_monitor_seal={
            "verified_seal": "d" * 64,
            "explicit_research": "d" * 64,
            "research_second_check_timeout": "d" * 64,
            "research_recheck_timeout": "d" * 64,
            "research_other_boot": "d" * 64,
            "research_unpublished": "d" * 64,
            "research_commit_unknown": "d" * 64,
            "research_config_changed_after_check": "d" * 64,
            "research_first_nasdaq_port": "d" * 64,
            "research_profile_switch": "d" * 64,
            "research_profile_missing_recheck": "d" * 64,
            "bad_seal": "wrong",
        }.get(case),
        recovery_mutate_env=case == "research_config_changed_after_check",
        failed_stage="account_occupancy" if timeout else None,
        safe_code="RECOVERY_CHECK_DEADLINE_EXCEEDED" if timeout else None,
        blocking_codes=["AGENT_PAPER_RECOVERY_UNAVAILABLE", "synthetic private fixture detail"]
        if timeout
        else [],
        stage_elapsed_ms=9_017 if timeout else None,
    )
    if case == "research_second_check_timeout":
        engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
        engine.write_text(
            engine.read_text().replace(
                RECOVERY_CHECK_BRANCH,
                RECOVERY_CHECK_BRANCH
                + "    marker = control.with_name('initial-readiness-completed')\n"
                "    if marker.exists(): options['recovery_status'] = 'blocked'\n"
                "    else: marker.touch()\n",
            )
        )
    if case == "research_process_failure":
        options(
            root,
            recovery_status="blocked",
            blocking_codes=["AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED", "private-sentinel"],
            failed_stage="research_processes",
            safe_code="HOST_CHANGED_DURING_CHECK",
            stage_elapsed_ms=123,
        )
    if case == "research_invalid_reply":
        engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
        engine.write_text(
            engine.read_text().replace(
                RECOVERY_CHECK_BRANCH,
                RECOVERY_CHECK_BRANCH + "    print('private-sentinel'); sys.exit(1)\n",
            )
        )
    if case == "research_first_nasdaq_port":
        with Path(state["env_file"]).open("ab") as stream:
            stream.write(b"\nNEXUS_NASDAQ_PUBLIC_PROXY_PORT=8080\n")
    if profile:
        # The engine's independent model/price checks are covered separately.
        with Path(state["env_file"]).open("ab") as stream:
            stream.write(b"\nOPENAI_REASONING_MODEL=gpt-6.3-astra\n")
        engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
        reply = (
            "True"
            if case == "research_profile_switch"
            else ("not control.with_name('first-check').exists()")
        )
        engine.write_text(
            engine.read_text()
            .replace(
                RECOVERY_CHECK_BRANCH,
                RECOVERY_CHECK_BRANCH
                + f"    transitioned = {reply}\n"
                + "    control.with_name('first-check').touch()\n",
            )
            .replace(
                "'checked_config_hash':digest",
                "'profile_transition':transitioned,'checked_config_hash':digest",
            )
        )
    action = ("start", "--resume-research-only") if research else ("enable-recovery",)
    if case in {"research_initial_timeout", "research_recheck_timeout"}:
        result = _start_with_inspection_timeout(
            root, env, recheck=case == "research_recheck_timeout"
        )
    else:
        result = _invoke(root, env, *action, "--project-name", "nexus-fosun-live")
    after = json.loads(target.read_text())
    assert receipt.read_bytes() == before_receipt
    assert after["stop_proof"] == state["stop_proof"]
    assert after["active_attempt"] == old
    if case in {
        "research_initial_timeout",
        "research_recheck_timeout",
        "research_invalid_reply",
        "research_process_failure",
    }:
        assert result.returncode == 1 and starts(root) == []
        assert "private-sentinel" not in result.stdout + result.stderr + target.read_text()
        recheck = case == "research_recheck_timeout"
        if recheck:
            assert after["desired"] == "enabled"
            assert after["reason"] == "INSPECTION_UNAVAILABLE"
            assert after["attempt"] is None and after["attempts"] == state["attempts"]
        else:
            assert after == state
        if case == "research_process_failure":
            assert json.loads(result.stdout) == {
                "error_code": "AGENT_PAPER_RECOVERY_DEPENDENCY_BLOCKED",
                "diagnostic": {
                    "check": "engine_readiness",
                    "inspection": "initial",
                    "blocking_codes": ["AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED"],
                    "failed_stage": "research_processes",
                    "safe_code": "HOST_CHANGED_DURING_CHECK",
                    "stage_elapsed_ms": 123,
                },
            }
        else:
            assert json.loads(result.stdout) == {
                "error_code": "AGENT_PAPER_SERVICE_START_FAILED"
                if recheck
                else "AGENT_PAPER_RECOVERY_INSPECTION_FAILED",
                "diagnostic": {
                    "check": "engine_inspection",
                    "inspection": "recheck" if recheck else "initial",
                    "safe_code": "RECOVERY_ENGINE_REPLY_INVALID"
                    if case == "research_invalid_reply"
                    else "RECOVERY_ENGINE_TIMEOUT",
                    **({"last_stage": "monitor_replacement"} if recheck else {}),
                },
            }
        return
    if timeout:
        assert result.returncode == 1
        diagnostic = {
            "check": "engine_readiness",
            "inspection": "initial" if case == "research_dependency_timeout" else "recheck",
            "blocking_codes": ["AGENT_PAPER_RECOVERY_UNAVAILABLE"],
            "failed_stage": "account_occupancy",
            "safe_code": "RECOVERY_CHECK_DEADLINE_EXCEEDED",
            "stage_elapsed_ms": 9_017,
        }
        assert json.loads(result.stdout) == {
            "error_code": "AGENT_PAPER_RECOVERY_DEPENDENCY_BLOCKED",
            "diagnostic": diagnostic,
        }
        assert starts(root) == []
        if case == "research_dependency_timeout":
            assert after == state
        else:
            assert after["attempts"] == state["attempts"]
            assert after["attempt"] is None
            assert after["desired"] == "enabled"
            assert after["reason"] == "BUSINESS_OR_DEPENDENCY_BLOCKED"
            visible = json.loads(
                _invoke(root, env, "status", "--project-name", "nexus-fosun-live").stdout
            )
            assert visible["recovery"]["last_start_diagnostic"] == {
                **diagnostic,
                "mode": "research_only",
                "observed_at": after["checked_at"],
            }
        return
    if profile:
        assert after["research_profile_transition"] == {
            "attempt": old["id"],
            "stop": digest,
            "source": state["config_hash"],
            "target": hashlib.sha256(Path(state["env_file"]).read_bytes()).hexdigest(),
        }
        if case == "research_profile_missing_recheck":
            assert result.returncode == 1
            assert starts(root) == []
            assert after["attempt"] is None
        else:
            assert len(starts(root)) == 1
            assert after["attempt"]["runtime_mode"] == "research_only"
            assert after["attempt"]["clean_monitor_stop"] == digest
        return
    if case in {"research_unpublished", "research_commit_unknown"}:
        assert len(starts(root)) == 1, result.stdout + result.stderr
        failed = after["attempt"]
        proof = receipt.with_name(f"recovery-activation-{failed['id']}.json")
        known = case == "research_unpublished"
        proof.write_text(
            json.dumps(
                {
                    "version": 1,
                    "attempt_id": failed["id"],
                    "generation": failed["generation"],
                    "revision": failed["revision"],
                    "boot": failed["boot"],
                    "pid": 917213,
                    "process_started": "test exit",
                    "phase": "rejected" if known else "exited",
                    "reason": "RESEARCH_HANDOFF_NOT_PUBLISHED" if known else "unclassified",
                }
            )
        )
        proof.chmod(0o600)
        after["next_start_at"] = 0
        target.write_text(json.dumps(after))
        launchd = root.parent / "state"
        registered = json.loads(launchd.read_text())
        registered.update(state="inactive", exit=1)
        registered.pop("pid", None)
        launchd.write_text(json.dumps(registered))
        options(
            root,
            recovery_status="monitor_only",
            paid_dispatch_ready=False,
            clean_monitor_stop=digest,
            clean_monitor_stop_hold="b" * 64,
            clean_monitor_seal="d" * 64,
        )
        _invoke(root, env, "recover", "--project-name", "nexus-fosun-live")
        final = json.loads(target.read_text())
        assert receipt.read_bytes() == before_receipt and proof.is_file()
        assert len(starts(root)) == (2 if known else 1)
        if known:
            assert final["attempt"]["runtime_mode"] == "monitor_only"
            assert final["attempts"][-3:] == [old, failed, final["attempt"]]
            assert final["attempt"]["clean_monitor_stop"] == digest
        else:
            assert final["reason"] == "START_RESULT_UNKNOWN"
            assert final["attempt"] == failed
    elif case in {
        "valid",
        "reused_pid",
        "verified_seal",
        "explicit_research",
        "research_first_nasdaq_port",
    }:
        assert len(starts(root)) == 1, result.stdout + result.stderr
        assert after["attempt"]["runtime_mode"] == ("research_only" if research else "monitor_only")
        assert after["attempt"]["boot"] == target_boot
        assert after["attempt"]["clean_monitor_stop"] == digest
        assert after["attempt"]["clean_monitor_stop_hold"] == "b" * 64
        assert after["attempt"].get("clean_monitor_seal") == (
            "d" * 64
            if case in {"verified_seal", "explicit_research", "research_first_nasdaq_port"}
            else None
        )
        if case == "research_first_nasdaq_port":
            config = Path(state["env_file"]).read_bytes()
            assert after["config_hash"] == hashlib.sha256(config).hexdigest()
            assert after["config_hash"] != state["config_hash"]
        _invoke(root, env, "recover", "--project-name", "nexus-fosun-live")
        assert len(starts(root)) == 1
        # A second reboot with the newly dispatched activation still pending
        # is not another chance to consume the original clean stop.
        _executable(tmp_path / "bin/sysctl", "print('44444444-4444-4444-4444-444444444444')\n")
        (root.parent / "state").write_text("{}")
        _invoke(root, env, "recover", "--project-name", "nexus-fosun-live")
        final = json.loads(target.read_text())
        assert final["reason"] == "START_RESULT_UNKNOWN"
        assert final["attempt"] == after["attempt"]
        assert len(starts(root)) == 1
    else:
        assert not starts(root)
        assert after["attempt"] == state["attempt"]
        if case == "research_config_changed_after_check":
            assert json.loads(result.stdout)["error_code"] == "AGENT_PAPER_RECOVERY_BINDING_CHANGED"
            assert after["config_hash"] == state["config_hash"]


@pytest.mark.parametrize(
    "case",
    (
        "known",
        "occupancy_deadline",
        "wrong_stage",
        "wrong_code",
        "dependency_timeout",
        "commit_unknown",
        "research_direct",
        "version_update",
        "occupancy_deadline",
        "lost_start_confirmation",
        "changed_generation",
        "second_version_update",
        "unknown",
        "other_boot",
        "other_config",
        "live_pid",
        "paid",
    ),
)
def test_unpublished_monitor_reapplies_original_stop(tmp_path, case):
    import hashlib
    import time
    from uuid import uuid4

    root, env = recovery_root(tmp_path)
    registry, original = prior_boot_maintenance(root, env, tmp_path)
    state = json.loads(registry.read_text())
    state["active_attempt"]["runtime_mode"] = (
        "research_only" if case in ("occupancy_deadline", "research_direct") else "monitor_only"
    )
    state["attempts"][-1] = state["active_attempt"]
    failed = {
        "id": str(uuid4()),
        "at": time.time() - 180,
        "boot": state["boot"],
        "generation": state["generation"],
        "revision": state["revision"],
        "old_instance": state["instance"],
        "old_exit": None,
        "runtime_mode": "monitor_only",
        "clean_monitor_stop_hold": "b" * 64,
        "clean_monitor_seal": "d" * 64,
    }
    stopped = json.loads(original.read_text())
    stopped.update(phase="exited", reason="stop_requested")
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
            [state["active_attempt"], stop, stopped, original_identity, state["boot"]],
            sort_keys=True,
        ).encode()
    ).hexdigest()
    failed["clean_monitor_stop"] = digest
    state.update(
        project="nexus-fosun-live",
        desired="enabled",
        stopped_confirmed=False,
        stop_proof=stop,
        attempt=failed,
        reason="START_RESULT_UNKNOWN",
        next_start_at=0,
    )
    state["attempts"].append(failed)
    registry.write_text(json.dumps(state))
    receipt = original.with_name(f"recovery-activation-{failed['id']}.json")
    stage, code = {
        "occupancy_deadline": ("account_occupancy", "RECOVERY_CHECK_DEADLINE_EXCEEDED"),
        "wrong_stage": ("process_before_check", "RECOVERY_CHECK_DEADLINE_EXCEEDED"),
        "wrong_code": ("account_occupancy", "PROCESS_QUIESCENCE_UNCONFIRMED"),
        "dependency_timeout": ("account_occupancy", "RECOVERY_DEPENDENCY_TIMEOUT"),
        "commit_unknown": ("activation_receipt", "RECOVERY_CHECK_DEADLINE_EXCEEDED"),
        "research_direct": ("account_occupancy", "RECOVERY_CHECK_DEADLINE_EXCEEDED"),
    }.get(case, ("process_before_check", "PROCESS_QUIESCENCE_UNCONFIRMED"))
    receipt.write_text(
        json.dumps(
            {key: failed[key] for key in ("boot", "generation", "revision")}
            | {
                "version": 1,
                "attempt_id": failed["id"],
                "phase": "checking" if case == "unknown" else "rejected",
                "reason": "PRE_ACTIVATION_REJECTED",
                "failed_stage": stage,
                "safe_code": code,
                "pid": os.getpid() if case == "live_pid" else 917213,
                "process_started": "test rejected activation",
            }
        )
    )
    receipt.chmod(0o600)
    original_bytes, rejected_bytes = original.read_bytes(), receipt.read_bytes()
    if case != "other_boot":
        _executable(tmp_path / "bin/sysctl", f"print({state['boot']!r})\n")

    def advance_checkout():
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
                "repair",
            ],
            check=True,
        )

    if case in {
        "version_update",
        "lost_start_confirmation",
        "changed_generation",
        "second_version_update",
    }:
        advance_checkout()
    if case == "second_version_update":
        intermediate = subprocess.check_output(
            ["git", "-C", str(root), "rev-parse", "HEAD"], text=True
        ).strip()
        state["monitor_recovery_target_update"] = {
            "from_revision": state["revision"],
            "to_revision": intermediate,
            "pending_attempt": failed["id"],
            "stop_digest": digest,
        }
        state["revision"] = intermediate
        registry.write_text(json.dumps(state))
        advance_checkout()
    if case == "changed_generation":
        engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
        gate = "if {'--service-recovery-check','--service-research-only-check'} & set(sys.argv):"
        engine.write_text(
            engine.read_text().replace(
                gate,
                gate
                + "\n    registry = "
                + f"Path({str(registry)!r})"
                + "\n    saved = json.loads(registry.read_text())"
                + "\n    saved['generation'] = '11111111-1111-1111-1111-111111111111'"
                + "\n    registry.write_text(json.dumps(saved))",
            )
        )
    if case == "other_config":
        with (root / "infra/.env.test").open("a") as configuration:
            configuration.write("\nNEXUS_TEST_CHANGED=yes\n")
    registered = _register(root, state="inactive", exit_code=1)
    registered["ProgramArguments"][-1] = "nexus-fosun-live"
    (tmp_path / "state").write_text(json.dumps(registered))
    options(
        root,
        recovery_status="ready" if case == "paid" else "monitor_only",
        paid_dispatch_ready=case == "paid",
        clean_monitor_stop=digest,
        clean_monitor_stop_hold="b" * 64,
        clean_monitor_seal="d" * 64,
    )
    action = (
        "recover" if case in {"known", "unknown", "other_boot", "live_pid", "paid"} else "start"
    )
    registry_before = registry.read_bytes()
    result = _invoke(
        root,
        env,
        action,
        "--project-name",
        "nexus-fosun-live",
        *(["--resume-research-only"] if case == "research_direct" else []),
    )
    after = json.loads(registry.read_text())
    assert original.read_bytes() == original_bytes and receipt.read_bytes() == rejected_bytes
    assert after["stop_proof"] == stop
    if case in {"known", "version_update", "lost_start_confirmation", "occupancy_deadline"}:
        assert len(starts(root)) == 1, result.stdout + result.stderr
        assert after["attempt"]["runtime_mode"] == "monitor_only"
        assert after["attempt"]["clean_monitor_stop"] == digest
        assert after["attempt"]["revision"] == after["revision"]
        assert after["last_resolved_attempt"] == failed
        assert after["attempts"][-3:] == [state["active_attempt"], failed, after["attempt"]]
        if case == "lost_start_confirmation":
            assert (
                json.loads(result.stdout)["error_code"] == "AGENT_PAPER_RECOVERY_START_UNCONFIRMED"
            )
            _invoke(root, env, "start", "--project-name", "nexus-fosun-live")
            assert len(starts(root)) == 1
            assert json.loads(registry.read_text())["attempt"] == after["attempt"]
    else:
        assert not starts(root)
        assert after["attempt"] == failed
        assert after["revision"] == state["revision"]
        if case == "second_version_update":
            assert registry.read_bytes() == registry_before
            assert json.loads(result.stdout)["error_code"] == "AGENT_PAPER_RECOVERY_BINDING_CHANGED"
