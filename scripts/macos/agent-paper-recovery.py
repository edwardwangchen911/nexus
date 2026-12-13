"""Bounded local supervision; never owns or retries business requests."""

from __future__ import annotations

import hashlib
import json
import math
import os
import plistlib
import re
import stat
import subprocess
import time
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID, uuid4

LABEL = "com.nexus.agent-paper-recovery"
_READINESS_CODES = frozenset(
    {
        "AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED",
        "AGENT_PAPER_RECOVERY_HOST_PRESENT",
        "AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED",
        "AGENT_PAPER_RECOVERY_SCHEMA_MISMATCH",
        "AGENT_PAPER_RECOVERY_SCOPE_INVALID",
        "AGENT_PAPER_RECOVERY_UNAVAILABLE",
        "INITIAL_PROJECTION_OCCUPANCY_AUTHORITY_CONFLICT",
        "INITIAL_PROJECTION_OCCUPIED_OR_UNKNOWN",
        "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN",
        "MANUAL_PREPARATION_ACK_BLOCKED",
        "MANUAL_PREPARATION_RECOVERY_BLOCKED",
        "MONITOR_ACCOUNT_BUSY_OR_UNKNOWN",
        "PLATFORM_PRICE_CHANGED",
        "PLATFORM_PRICE_SCOPE_UNCONFIRMED",
        "PLATFORM_PRICE_SOURCE_MISSING",
        "PLATFORM_PRICE_WINDOW_INVALID",
        "RESEARCH_ACCOUNTING_UNSETTLED",
        "SINGLE_SOL_BUDGET_SCOPE_INVALID",
        "SINGLE_SOL_FROZEN_MODEL_CONFLICT",
        "SINGLE_SOL_SERVICE_SCOPE_MISMATCH",
    }
)
_RESEARCH_CHECK_STAGES = frozenset(
    {
        "configuration",
        "host_lock",
        "monitor_origin",
        "clean_stop_proof",
        "bark_isolation",
        "research_processes",
        "monitor_replacement",
        "recovery_readiness",
        "clean_stop_recheck",
    }
)
_READINESS_STAGES = _RESEARCH_CHECK_STAGES | frozenset(
    {
        "account_occupancy",
        "account_scope",
        "daily_budget_scope",
        "database_clock",
        "database_close",
        "database_session",
        "host_heartbeat",
        "paid_price",
        "research_accounting",
        "schema",
        "sec_observation_closeout",
    }
)
_READINESS_DETAIL_CODES = _READINESS_CODES | {
    "HOST_SNAPSHOT_UNCONFIRMED",
    "HOST_MAPPING_UNCONFIRMED",
    "HOST_SIGNATURE_UNCONFIRMED",
    "HOST_IDENTITY_UNCONFIRMED",
    "HOST_CHANGED_DURING_CHECK",
    "CONTAINER_LIST_UNCONFIRMED",
    "CONTAINER_PROCESSES_UNCONFIRMED",
    "RECOVERY_CHECK_DEADLINE_EXCEEDED",
    "RECOVERY_DB_LOCK_UNAVAILABLE",
    "RECOVERY_DEPENDENCY_TIMEOUT",
    "RECOVERY_QUERY_CANCELLED",
}
_START_DIAGNOSTIC_CHECKS = frozenset(
    {
        "engine_readiness",
        "migration_head",
        "configuration_binding",
        "clean_stop_proof",
        "clean_stop_lineage",
        "clean_stop_recheck",
    }
)
_HEARTBEAT_STATUS_CODES = {
    "missing": "HEARTBEAT_MISSING",
    "stale": "HEARTBEAT_STALE",
    "incompatible": "HEARTBEAT_INCOMPATIBLE",
    "unavailable": "HEARTBEAT_UNAVAILABLE",
}
_HEALTH_DIAGNOSTIC_CODES = frozenset(_HEARTBEAT_STATUS_CODES.values()) | {
    "HEALTH_REPLY_INVALID",
    "HEALTH_CHECK_TIMEOUT",
    "HEALTH_CHECK_UNAVAILABLE",
    "HEARTBEAT_RELEASE_MISMATCH",
    "HEARTBEAT_SCHEMA_UNCONFIRMED",
    "HEALTH_PREFLIGHT_BLOCKED",
    "HEALTH_RUNTIME_MODE_MISMATCH",
    "HEALTH_RESEARCH_BINDING_UNCONFIRMED",
    "HEALTH_MONITOR_BINDING_UNCONFIRMED",
}


class StartInspectionFailed(ValueError):
    """The child did not deliver a usable reply. Never forward its output or command."""

    def __init__(self, inspection, error):
        super().__init__(
            "AGENT_PAPER_RECOVERY_INSPECTION_FAILED"
            if inspection == "initial"
            else "AGENT_PAPER_SERVICE_START_FAILED"
        )
        self.diagnostic = {"check": "engine_inspection", "inspection": inspection}
        if isinstance(error, subprocess.TimeoutExpired):
            self.diagnostic["safe_code"] = "RECOVERY_ENGINE_TIMEOUT"
            # TimeoutExpired can carry partial bytes even when text=True.
            progress = error.stderr or ""
            if isinstance(progress, bytes):
                progress = progress.decode("utf-8", errors="replace")
            for line in reversed(progress.splitlines()):
                marker, _, stage = line.partition("=")
                if marker == "nexus-readiness-stage" and stage in _RESEARCH_CHECK_STAGES:
                    self.diagnostic["last_stage"] = stage
                    break
        elif isinstance(error, ValueError):
            self.diagnostic["safe_code"] = "RECOVERY_ENGINE_REPLY_INVALID"
        else:
            self.diagnostic["safe_code"] = "RECOVERY_ENGINE_UNAVAILABLE"


class StartDependencyBlocked(ValueError):
    """Preserve the fixed readiness rejection without exposing the raw engine reply."""

    def __init__(self, check, result, *, inspection=None):
        super().__init__("AGENT_PAPER_RECOVERY_DEPENDENCY_BLOCKED")
        self.diagnostic = {"check": check}
        if check != "engine_readiness":
            return
        if inspection in ("initial", "recheck"):
            self.diagnostic["inspection"] = inspection
        codes = result.get("blocking_codes")
        if isinstance(codes, list):
            self.diagnostic["blocking_codes"] = list(
                dict.fromkeys(
                    code for code in codes if isinstance(code, str) and code in _READINESS_CODES
                )
            )
        stage = result.get("failed_stage")
        if isinstance(stage, str) and stage in _READINESS_STAGES:
            self.diagnostic["failed_stage"] = stage
        code = result.get("safe_code")
        if isinstance(code, str) and code in _READINESS_DETAIL_CODES:
            self.diagnostic["safe_code"] = code
        elapsed = result.get("stage_elapsed_ms")
        if type(elapsed) is int and 0 <= elapsed <= 45_000:
            self.diagnostic["stage_elapsed_ms"] = elapsed


def path(root):
    return root / ".secrets/nexus-agent-paper/recovery.json"


def read(root):
    target = path(root)
    if not target.exists() and not target.is_symlink():
        return None
    descriptor = os.open(target, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(descriptor, "r") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_nlink != 1
            or info.st_size > 2_000_000
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_STATE_UNSAFE")
        result = json.load(stream)
    if (
        not isinstance(result, dict)
        or result.get("version") != 1
        or result.get("desired") not in {"enabled", "disabled", "maintenance"}
        or not isinstance(result.get("attempts"), list)
        or not isinstance(result.get("generation"), str)
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_STATE_INVALID")
    UUID(result["generation"])

    def finite(value):
        return type(value) in {int, float} and math.isfinite(value) and value >= 0

    if (
        not finite(result.get("checked_at"))
        or not finite(result.get("next_start_at", 0))
        or (result.get("healthy_since") is not None and not finite(result["healthy_since"]))
        or type(result.get("failure_streak")) is not int
        or not 0 <= result["failure_streak"] <= 3
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_STATE_INVALID")
    identifiers = []
    for attempt in result["attempts"]:
        if not isinstance(attempt, dict) or not finite(attempt.get("at")):
            raise ValueError("AGENT_PAPER_RECOVERY_STATE_INVALID")
        identifiers.append(str(UUID(attempt["id"])))
        UUID(attempt["generation"])
        UUID(attempt["boot"])
    if len(set(identifiers)) != len(identifiers) or (
        result.get("attempt") is not None and result["attempt"] not in result["attempts"]
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_STATE_INVALID")
    if (
        result.get("active_attempt") is not None
        and result["active_attempt"] not in result["attempts"]
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_STATE_INVALID")
    if (
        result.get("rejected_start") is not None
        and result["rejected_start"] not in result["attempts"]
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_STATE_INVALID")
    UUID(result["boot"])
    instance = result.get("instance")
    if instance is not None and (
        not isinstance(instance, dict)
        or type(instance.get("pid")) is not int
        or instance["pid"] <= 0
        or not isinstance(instance.get("started"), str)
        or not instance["started"]
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_STATE_INVALID")
    return result


def write(root, state):
    # Caller holds the global service-control lock. Commit before launch or stop.
    target = path(root)
    with NamedTemporaryFile(dir=target.parent, prefix="recovery.", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            os.fchmod(stream.fileno(), 0o600)
            stream.write((json.dumps(state, sort_keys=True) + "\n").encode())
            stream.flush()
            os.fsync(stream.fileno())
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
    try:
        os.replace(temporary, target)
        descriptor = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    finally:
        temporary.unlink(missing_ok=True)


def binding(service, root, env_file, project):
    revision = service._checkout_revision(root)
    if revision is None:
        raise ValueError("AGENT_PAPER_RECOVERY_VERSION_INVALID")
    return {
        "root": str(root),
        "env_file": str(env_file),
        "project": project,
        "revision": revision,
        "config_hash": hashlib.sha256(env_file.read_bytes()).hexdigest(),
    }


def bound(service, root, env_file, project, state):
    if any(
        state.get(key) != value for key, value in binding(service, root, env_file, project).items()
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")


def boot_id():
    value = subprocess.run(
        ["sysctl", "-n", "kern.bootsessionuuid"],
        capture_output=True,
        text=True,
        timeout=5,
        check=True,
    ).stdout.strip()
    return str(UUID(value))


def process(pid):
    if type(pid) is not int or pid <= 0:
        raise ValueError("AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED")
    result = subprocess.run(
        ["/bin/ps", "-p", str(pid), "-o", "uid=,lstart="],
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
    )
    if result.returncode == 1 and not result.stdout.strip():
        return None
    pieces = result.stdout.strip().split(None, 1)
    if result.returncode or len(pieces) != 2 or pieces[0] != str(os.getuid()):
        raise ValueError("AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED")
    return {"pid": pid, "started": pieces[1]}


def identity(service, root, env_file, project):
    state, _ = service._launchctl_inspection("launchctl", root, env_file, project)
    if state != "running":
        raise ValueError("AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED")
    result = subprocess.run(
        ["launchctl", "print", f"gui/{os.getuid()}/{service.LABEL}"],
        capture_output=True,
        text=True,
        timeout=5,
        check=True,
    )
    pids = re.findall(r"^\s*pid = ([1-9][0-9]*)\s*$", result.stdout, re.MULTILINE)
    if len(pids) != 1:
        raise ValueError("AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED")
    value = process(int(pids[0]))
    if value is None:
        raise ValueError("AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED")
    return value


def engine_check(service, root, env_file, argument):
    result = subprocess.run(
        [
            service._runtime_executable(),
            str(root / ".venv/bin/nexus-engine-agent-paper-loop"),
            argument,
            *(["--report-readiness-stage"] if argument == "--service-research-only-check" else []),
            *service._engine_arguments(root, env_file),
        ],
        cwd=root,
        env=service._engine_environment(root),
        capture_output=True,
        text=True,
        timeout=45,
        check=False,
    )
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise ValueError("AGENT_PAPER_RECOVERY_INSPECTION_FAILED")
    return value


def ready_to_start(check):
    return check.get("status") == "ready" or (
        check.get("status") == "monitor_only"
        and check.get("paid_dispatch_ready") is False
        and check.get("execution_locked") is True
        and check.get("external_requests") == 0
    )


def _ready_for_start(check, *, research_only):
    if not research_only:
        return ready_to_start(check)
    return (
        check.get("status") == "research_only"
        and check.get("paid_dispatch_ready") is True
        and check.get("execution_locked") is True
        and check.get("external_requests") == 0
    )


def inspect_health(service, root, env_file):
    value = engine_check(service, root, env_file, "--service-status")
    heartbeat = value.get("heartbeat", {})
    preflight = value.get("preflight", {})
    if not isinstance(heartbeat, dict) or not isinstance(preflight, dict):
        return None, "HEALTH_REPLY_INVALID"
    status = heartbeat.get("status")
    if status != "fresh":
        return None, (
            _HEARTBEAT_STATUS_CODES.get(status, "HEALTH_REPLY_INVALID")
            if isinstance(status, str)
            else "HEALTH_REPLY_INVALID"
        )
    if heartbeat.get("release_revision") != service._checkout_revision(root):
        return None, "HEARTBEAT_RELEASE_MISMATCH"
    if not isinstance(heartbeat.get("migration_head"), str):
        return None, "HEARTBEAT_SCHEMA_UNCONFIRMED"
    denied_but_live = (
        value.get("runtime_ready") is True
        and heartbeat.get("intake_hold_current") is True
        and heartbeat.get("dispatch_ready") is False
        and heartbeat.get("dispatch_reason")
        in {
            "READ_PROBE_DEADLINE",
            "READ_PROBE_PAUSE_UNCONFIRMED",
            "RESEARCH_SETTLEMENT_HOLD",
            "PORTFOLIO_SYNTHESIS_CLOSED_TIMEOUT",
        }
    )
    if preflight.get("status") != "ready" and not denied_but_live:
        return None, "HEALTH_PREFLIGHT_BLOCKED"
    return heartbeat, None


def healthy(service, root, env_file):
    heartbeat, _ = inspect_health(service, root, env_file)
    return heartbeat


def install(service, root, env_file, project):
    directory = Path.home() / "Library/LaunchAgents"
    directory.mkdir(parents=True, exist_ok=True)
    if directory.is_symlink() or directory.stat().st_uid != os.getuid():
        raise ValueError("AGENT_PAPER_RECOVERY_DIRECTORY_UNSAFE")
    target = directory / f"{LABEL}.plist"
    payload = {
        "Label": LABEL,
        "ProgramArguments": [
            service._runtime_executable(),
            str(root / "scripts/macos/agent-paper-loop-service.py"),
            "recover",
            "--repo-root",
            str(root),
            "--env-file",
            str(env_file),
            "--project-name",
            project,
        ],
        "WorkingDirectory": service._service_working_directory(),
        "RunAtLoad": True,
        "StartInterval": 60,
        "KeepAlive": False,
    }
    if target.exists() or target.is_symlink():
        if target.is_symlink() or plistlib.loads(target.read_bytes()) != payload:
            raise ValueError("AGENT_PAPER_RECOVERY_OWNER_MISMATCH")
    else:
        descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, "wb") as stream:
            plistlib.dump(payload, stream)
            stream.flush()
            os.fsync(stream.fileno())
    label = f"gui/{os.getuid()}/{LABEL}"
    inspected = subprocess.run(["launchctl", "print", label], capture_output=True, timeout=5)
    if inspected.returncode == 113:
        subprocess.run(
            ["launchctl", "bootstrap", f"gui/{os.getuid()}", str(target)],
            capture_output=True,
            timeout=10,
            check=True,
        )
    elif inspected.returncode != 0:
        raise ValueError("AGENT_PAPER_RECOVERY_REGISTRATION_UNCONFIRMED")
    service._launchctl_inspection(
        "launchctl",
        root,
        env_file,
        project,
        label=LABEL,
        expected_arguments=payload["ProgramArguments"],
    )


def prior_boot_active(service, root, env_file, project, state, current_boot, status, last_exit):
    """Read exact old activation evidence; a reboot never settles business effects."""
    if (
        state is None
        or status not in {"stopped", "inactive"}
        or last_exit == 75
        or any(
            state.get(key) is not None
            for key in ("attempt", "unconfirmed_exit", "exit_reconciliation", "rejected_start")
        )
        or state.get("boot") == current_boot
    ):
        return None
    attempt = state.get("active_attempt")
    owner = state.get("instance")
    if (
        not isinstance(attempt, dict)
        or attempt not in state["attempts"]
        or attempt.get("boot") != state["boot"]
        or not isinstance(owner, dict)
    ):
        return None
    target = binding(service, root, env_file, project)
    if any(state.get(key) != target[key] for key in ("root", "env_file", "project", "config_hash")):
        return None
    receipt = activation_receipt(root, state, attempt)
    if (
        receipt is None
        or receipt.get("phase") != "activated"
        or receipt.get("reason") != "READY"
        or type(receipt.get("pid")) is not int
        or receipt.get("pid") != owner["pid"]
        or receipt.get("process_started") != owner["started"]
    ):
        return None
    # Numeric PIDs can be reused after reboot. Current process exclusion belongs
    # to canonical admission and the child's existing unique lifecycle lock.
    return {
        "attempt": attempt,
        "owner": owner,
        "receipt": receipt,
        "target": target,
        "boot": current_boot,
    }


def recheck_prior_boot_active(service, root, env_file, project, expected):
    status, last_exit = service._launchctl_inspection("launchctl", root, env_file, project)
    observed = prior_boot_active(
        service, root, env_file, project, read(root), boot_id(), status, last_exit
    )
    if observed != expected:
        raise ValueError("AGENT_PAPER_RECOVERY_EXIT_UNCONFIRMED")


def continue_unpublished_monitor(service, root, env_file, project, state, *, report):
    """Use the normal recovery gate while preserving the rejected activation and stop proof."""
    status, last_exit = service._launchctl_inspection("launchctl", root, env_file, project)
    proof = unpublished_monitor_stop(root, state, status, last_exit)
    if proof is None or state["desired"] != "enabled":
        raise ValueError("AGENT_PAPER_RECOVERY_START_UNCONFIRMED")
    target = binding(service, root, env_file, project)
    if any(state[key] != target[key] for key in ("root", "env_file", "project", "config_hash")):
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    pending = state["attempt"]
    if state["revision"] != target["revision"]:
        if state["revision"] != pending["revision"]:
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        if (
            subprocess.run(
                [
                    "git",
                    "-C",
                    str(root),
                    "merge-base",
                    "--is-ancestor",
                    state["revision"],
                    target["revision"],
                ],
                capture_output=True,
                timeout=5,
                check=False,
            ).returncode
            != 0
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        checked = engine_check(service, root, env_file, "--service-recovery-check")
        if (
            not ready_to_start(checked)
            or not clean_monitor_readiness(state, proof, checked, fallback=True)
            or checked.get("migration_head") != state["schema"]
            or checked.get("clean_monitor_stop_hold") != pending.get("clean_monitor_stop_hold")
            or checked.get("clean_monitor_seal") != pending.get("clean_monitor_seal")
        ):
            raise StartDependencyBlocked("engine_readiness", checked)
        current = read(root)
        observed = service._launchctl_inspection("launchctl", root, env_file, project)
        if (
            current != state
            or binding(service, root, env_file, project) != target
            or unpublished_monitor_stop(root, current, *observed) != proof
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        state["monitor_recovery_target_update"] = {
            "from_revision": state["revision"],
            "to_revision": target["revision"],
            "pending_attempt": pending["id"],
            "stop_digest": proof[0],
        }
        state["revision"] = target["revision"]
        write(root, state)
    return recover(service, root, env_file, project, report=report)


def _stage_research_profile(state, checked, clean_stop, target_hash, *, research_only):
    """Keep the pre-rebind digest through the second check and child activation."""
    staged = state.get("research_profile_transition")
    if checked.get("profile_transition") is not True and staged is None:
        return
    active = state.get("active_attempt") or {}
    if (
        not research_only
        or clean_stop is None
        or state.get("attempt") is not None
        or active.get("runtime_mode") != "research_only"
        or state.get("stopped_confirmed") is not True
        or checked.get("clean_monitor_stop") != clean_stop[0]
        or checked.get("checked_config_hash") != target_hash
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    if staged is not None:
        if (
            not isinstance(staged, dict)
            or staged.get("attempt") != active.get("id")
            or staged.get("stop") != clean_stop[0]
            or staged.get("target") != state.get("config_hash")
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        if checked.get("profile_transition") is True and target_hash == staged["target"]:
            return
        # A failed install can be undone before launch by restoring the exact
        # original file. Never change the previous binding after a pending start.
        if checked.get("profile_transition") is None and target_hash == staged.get("source"):
            del state["research_profile_transition"]
            return
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    if target_hash == state["config_hash"]:
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    state["research_profile_transition"] = {
        "source": state["config_hash"],
        "target": target_hash,
        "stop": clean_stop[0],
        "attempt": active["id"],
    }


def enable(service, root, env_file, project, *, report=True, research_only=False):
    service._private_directory(root)
    previous = read(root)
    if previous is not None and previous.get("attempt") is not None:
        if not research_only:
            return continue_unpublished_monitor(
                service, root, env_file, project, previous, report=report
            )
        raise ValueError("AGENT_PAPER_RECOVERY_START_UNCONFIRMED")
    status, last_exit = service._launchctl_inspection("launchctl", root, env_file, project)
    if research_only and (project != "nexus-fosun-live" or status != "stopped"):
        raise ValueError("AGENT_PAPER_RECOVERY_EXIT_UNCONFIRMED")
    if status != "running":
        current_boot = boot_id()
        prior_boot_unused = (
            previous is not None
            and previous.get("boot") != current_boot
            and previous.get("unconfirmed_exit") is None
            and last_exit != 75
            and isinstance(previous.get("exit_reconciliation"), dict)
            and previous["exit_reconciliation"].get("consumed_by") is None
        )
        rejected = previous is not None and rejected_start_proven(
            root, previous, previous.get("rejected_start"), boot_id(), status, last_exit
        )
        reconciled = (
            previous is not None
            and not prior_boot_unused
            and previous.get("exit_reconciliation") is not None
            and service._reconciliation_module().qualified_exit(
                service,
                service._recovery_module(),
                root,
                env_file,
                project,
                previous,
                status,
                last_exit,
            )
        )
        prior_active = None
        if previous is not None and not (
            previous.get("stopped_confirmed") or rejected or reconciled or prior_boot_unused
        ):
            prior_active = prior_boot_active(
                service, root, env_file, project, previous, current_boot, status, last_exit
            )
        if previous is None or not (
            previous.get("stopped_confirmed")
            or rejected
            or reconciled
            or prior_boot_unused
            or prior_active is not None
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_EXIT_UNCONFIRMED")
        if any(
            previous.get(key) != value
            for key, value in {
                "root": str(root),
                "env_file": str(env_file),
                "project": project,
            }.items()
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        clean_stop = stopped_monitor_proof(root, previous, status, last_exit)
        if research_only and (
            clean_stop is None
            or previous.get("boot") != current_boot
            or previous.get("desired") != "disabled"
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_EXIT_UNCONFIRMED")
        check_argument = (
            "--service-research-only-check" if research_only else "--service-recovery-check"
        )
        try:
            checked = engine_check(service, root, env_file, check_argument)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            if research_only and not report:
                raise StartInspectionFailed("initial", error) from None
            raise
        if not _ready_for_start(checked, research_only=research_only):
            raise StartDependencyBlocked(
                "engine_readiness", checked, inspection="initial" if research_only else None
            )
        if not clean_monitor_readiness(previous, clean_stop, checked, research_only=research_only):
            raise StartDependencyBlocked("clean_stop_lineage", checked)
        if not isinstance(checked.get("migration_head"), str):
            raise StartDependencyBlocked("migration_head", checked)
        if prior_boot_unused:
            current_binding = binding(service, root, env_file, project)
            if (
                previous.get("config_hash") != current_binding["config_hash"]
                or checked["migration_head"] != previous["schema"]
            ):
                raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
            service._reconciliation_module().validate_unused_prior_boot(
                root, previous, current_boot
            )
        if prior_active is not None:
            recheck_prior_boot_active(service, root, env_file, project, prior_active)
        if reconciled:
            service._reconciliation_module().validate_target_readiness(
                service, root, previous, checked
            )
        target_binding = binding(service, root, env_file, project)
        if research_only and checked.get("checked_config_hash") != target_binding["config_hash"]:
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        _stage_research_profile(
            previous,
            checked,
            clean_stop,
            target_binding["config_hash"],
            research_only=research_only,
        )
        previous.update(target_binding)
        previous.update(
            desired="disabled", generation=str(uuid4()), schema=checked["migration_head"]
        )
        if reconciled:
            previous["exit_reconciliation"]["enable_generation"] = previous["generation"]
            service._reconciliation_module().bind_enabled_target(root, previous)
        write(root, previous)
        install(service, root, env_file, project)
        if reconciled:
            if read(root) != previous:
                raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
            observed_status, observed_exit = service._launchctl_inspection(
                "launchctl", root, env_file, project
            )
            if not service._reconciliation_module().qualified_exit(
                service,
                service._recovery_module(),
                root,
                env_file,
                project,
                previous,
                observed_status,
                observed_exit,
            ):
                raise ValueError("AGENT_PAPER_RECOVERY_EXIT_UNCONFIRMED")
        if prior_active is not None:
            recheck_prior_boot_active(service, root, env_file, project, prior_active)
        if clean_stop is not None:
            observed_status, observed_exit = service._launchctl_inspection(
                "launchctl", root, env_file, project
            )
            if (
                stopped_monitor_proof(root, read(root), observed_status, observed_exit)
                != clean_stop
            ):
                raise ValueError("AGENT_PAPER_RECOVERY_EXIT_UNCONFIRMED")
        if prior_boot_unused:
            # Preserve reentry through installation, backoff and dependency failures.
            # recover archives only with the first new attempt, after full admission.
            service._reconciliation_module().validate_unused_prior_boot(
                root, previous, current_boot
            )
        previous["desired"] = "enabled"
        write(root, previous)
        return recover(service, root, env_file, project, report=report, research_only=research_only)
    owner = identity(service, root, env_file, project)
    health = healthy(service, root, env_file)
    if health is None:
        raise ValueError("AGENT_PAPER_RECOVERY_HEALTH_UNCONFIRMED")
    if previous is not None and previous["desired"] == "enabled":
        bound(service, root, env_file, project, previous)
        install(service, root, env_file, project)
        if report:
            service._emit({"status": "enabled", "label": LABEL})
        return 0
    state = enrolled_state(service, root, env_file, project, owner, health, previous)
    # Install in disabled state: bootstrap's immediate tick cannot start work.
    write(root, {**state, "desired": "disabled"})
    install(service, root, env_file, project)
    write(root, state)
    if report:
        service._emit({"status": "enabled", "label": LABEL})
    return 0


def enrolled_state(service, root, env_file, project, owner, health, previous):
    now = time.time()
    state = {
        **binding(service, root, env_file, project),
        "version": 1,
        "schema": health["migration_head"],
        "generation": str(uuid4()),
        "desired": "enabled",
        "boot": boot_id(),
        "instance": owner,
        "attempts": [] if previous is None else previous["attempts"],
        "attempt_resolutions": [] if previous is None else previous.get("attempt_resolutions", []),
        "checked_at": now,
        "healthy_since": now,
        "failure_streak": 0 if previous is None else previous["failure_streak"],
        "next_start_at": 0 if previous is None else previous.get("next_start_at", 0),
        "reason": "HEALTHY",
        "attempt": None,
    }
    if previous is not None and all(
        previous.get(key) == state.get(key)
        for key in ("instance", "boot", "revision", "config_hash", "schema")
    ):
        state["active_attempt"] = previous.get("active_attempt")
        if "previous_research_config_hash" in previous:
            state["previous_research_config_hash"] = previous["previous_research_config_hash"]
    if previous is not None:
        for key in ("exit_reconciliation", "exit_reconciliation_history"):
            if key in previous:
                state[key] = previous[key]
    if previous is not None and previous.get("unconfirmed_exit") is not None:
        state["unconfirmed_exit"] = previous["unconfirmed_exit"]
    return state


def maintenance(service, root, env_file, project):
    service._private_directory(root)
    previous = read(root)
    if previous is not None:
        disable(root, maintenance=True)
        return
    owner = identity(service, root, env_file, project)
    health = healthy(service, root, env_file)
    if health is None:
        raise ValueError("AGENT_PAPER_RECOVERY_HEALTH_UNCONFIRMED")
    state = enrolled_state(service, root, env_file, project, owner, health, None)
    state["desired"] = "maintenance"
    write(root, state)


def disable(root, *, maintenance=False):
    state = read(root)
    if state is not None:
        state.update(desired="maintenance" if maintenance else "disabled", generation=str(uuid4()))
        write(root, state)


def clean_monitor_stop(root, state, *, pending=None):
    """Revalidate the original clean exit without conferring paid readiness."""
    attempt = state.get("active_attempt")
    owner = state.get("instance")
    proof = state.get("stop_proof")
    history = state["attempts"]
    target_boot = boot_id()
    rejected = None
    if pending is None:
        history_matches = history[-1:] == [attempt]
    else:
        history_matches = history[-2:] == [attempt, pending]
        if (
            not history_matches
            and pending.get("runtime_mode") == "monitor_only"
            and len(history) >= 3
            and history[-3] == attempt
            and history[-1] == pending
            and (
                _research_attempt_never_published(root, state, history[-2], target_boot)
                or monitor_attempt_never_published(root, state, history[-2], target_boot)
            )
        ):
            rejected = history[-2]
            history_matches = True
    if (
        state.get("project") != "nexus-fosun-live"
        or any(
            state.get(k) is not None
            for k in ("unconfirmed_exit", "exit_reconciliation", "rejected_start")
        )
        or state.get("attempt") != pending
        or not isinstance(owner, dict)
        or not isinstance(proof, dict)
        or proof.get("boot") != state.get("boot")
        or proof.get("instance") != owner
        or proof.get("exit") != 0
        or not isinstance(attempt, dict)
        or not history_matches
        or attempt.get("runtime_mode") not in {"monitor_only", "research_only"}
        or attempt.get("boot") != state.get("boot")
        # A reused numeric PID on a new boot is not the original host. The
        # registered current service and current process guard are checked separately.
        or (state["boot"] == target_boot and process(owner["pid"]) is not None)
        or (pending is None and state.get("stopped_confirmed") is not True)
        or (
            pending is not None
            and (
                pending.get("old_instance") != owner
                or pending.get("boot") != target_boot
                or pending.get("runtime_mode") not in {"monitor_only", "research_only"}
            )
        )
    ):
        return None
    source = activation_receipt(root, state, attempt, include_file_identity=True)
    if source is None:
        return None
    receipt, file_identity = source
    if (
        receipt.get("phase") != "exited"
        or receipt.get("reason") != "stop_requested"
        or receipt.get("pid") != owner["pid"]
        or receipt.get("process_started") != owner["started"]
    ):
        return None
    digest = hashlib.sha256(
        json.dumps([attempt, proof, receipt, file_identity, target_boot], sort_keys=True).encode()
    ).hexdigest()
    if rejected is not None and (
        rejected.get("clean_monitor_stop") != digest
        or rejected.get("clean_monitor_stop_hold") != pending.get("clean_monitor_stop_hold")
        or rejected.get("clean_monitor_seal") != pending.get("clean_monitor_seal")
    ):
        return None
    return digest, file_identity[2]


def stopped_monitor_proof(root, state, status, last_exit):
    if state is None or status != "stopped" or last_exit is not None:
        return None
    if state.get("stopped_confirmed") is not True:
        return None
    active = state.get("active_attempt")
    if not isinstance(active, dict) or active.get("runtime_mode") not in {
        "monitor_only",
        "research_only",
    }:
        return None
    return clean_monitor_stop(root, state)


def clean_monitor_readiness(state, proof, checked, *, research_only=False, fallback=False):
    active = state.get("active_attempt") or {}
    expects_clean_monitor = (
        state.get("project") == "nexus-fosun-live"
        and (state.get("stopped_confirmed") is True or fallback)
        and active.get("runtime_mode") in {"monitor_only", "research_only"}
    )
    if not expects_clean_monitor:
        return not research_only and checked.get("clean_monitor_stop") is None
    hold = checked.get("clean_monitor_stop_hold")
    seal = checked.get("clean_monitor_seal")
    return (
        proof is not None
        and checked.get("clean_monitor_stop") == proof[0]
        and checked.get("status") == ("research_only" if research_only else "monitor_only")
        and checked.get("paid_dispatch_ready") is research_only
        and isinstance(hold, str)
        and re.fullmatch(r"[0-9a-f]{64}", hold) is not None
        and (
            seal is None
            and not research_only
            or isinstance(seal, str)
            and re.fullmatch(r"[0-9a-f]{64}", seal)
        )
    )


def record_stop(service, root, *, observed_clean_exit):
    state = read(root)
    if state is None:
        return
    current_boot = boot_id()
    if not observed_clean_exit and not (
        state.get("stopped_confirmed") is True
        and state.get("stop_proof", {}).get("boot") == current_boot
        and state.get("stop_proof", {}).get("instance") == state.get("instance")
        and state.get("stop_proof", {}).get("exit") == 0
    ):
        raise ValueError("AGENT_PAPER_SERVICE_STOP_UNCONFIRMED")
    pending = state.get("attempt")
    if pending is not None:
        receipt = activation_receipt(root, state, pending)
        if (
            receipt is not None
            and pending.get("boot") == current_boot
            and receipt.get("phase") in {"activated", "exited", "rejected"}
            and type(receipt.get("pid")) is int
            and isinstance(receipt.get("process_started"), str)
            and receipt["process_started"]
            and process(receipt["pid"]) is None
        ):
            if state.get("exit_reconciliation") is not None:
                service._reconciliation_module().archive_consumed(
                    root,
                    state,
                    pending,
                    reason="SUCCESSOR_STOPPED",
                    observed_at=time.time(),
                    confirmed_instance={
                        "pid": receipt["pid"],
                        "started": receipt["process_started"],
                    },
                )
            state["instance"] = {"pid": receipt["pid"], "started": receipt["process_started"]}
            state["last_resolved_attempt"] = pending
            state["attempt"] = None
    owner = state.get("instance")
    if owner is None or process(owner["pid"]) is not None:
        raise ValueError("AGENT_PAPER_SERVICE_STOP_UNCONFIRMED")
    state["stopped_confirmed"] = True
    state["stop_proof"] = {
        "boot": current_boot,
        "instance": owner,
        "generation": state["generation"],
        "exit": 0,
    }
    write(root, state)


def summary(root):
    state = read(root)
    if state is None:
        return {"desired": "disabled", "reason": "NOT_CONFIGURED"}
    result = {
        key: state.get(key)
        for key in ("desired", "reason", "checked_at", "next_start_at", "attempt")
    }
    diagnostic = state.get("last_start_diagnostic")
    if isinstance(diagnostic, dict):
        check = diagnostic.get("check")
        mode = diagnostic.get("mode")
        observed_at = diagnostic.get("observed_at")
        if (
            isinstance(check, str)
            and check in _START_DIAGNOSTIC_CHECKS
            and mode in ("automatic", "research_only")
            and type(observed_at) in {int, float}
            and 0 <= observed_at <= state["checked_at"]
        ):
            result["last_start_diagnostic"] = {
                **StartDependencyBlocked(
                    check,
                    diagnostic,
                    inspection=diagnostic.get("inspection") if mode == "research_only" else None,
                ).diagnostic,
                "mode": mode,
                "observed_at": observed_at,
            }
    diagnostic = state.get("last_health_diagnostic")
    if isinstance(diagnostic, dict):
        code = diagnostic.get("code")
        observed_at = diagnostic.get("observed_at")
        elapsed_ms = diagnostic.get("elapsed_ms")
        if (
            isinstance(code, str)
            and code in _HEALTH_DIAGNOSTIC_CODES
            and type(observed_at) in {int, float}
            and 0 <= observed_at <= state["checked_at"]
            and type(elapsed_ms) is int
            and 0 <= elapsed_ms <= 2**53 - 1
        ):
            result["last_health_diagnostic"] = {
                "code": code,
                "observed_at": observed_at,
                "elapsed_ms": elapsed_ms,
            }
    return result


def _receipt_file_identity(info):
    return info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns, info.st_size


def activation_receipt(root, state, attempt, *, include_file_identity=False):
    target = path(root).parent / f"recovery-activation-{attempt['id']}.json"
    pending = target.with_suffix(".write-pending")
    if pending.exists() or pending.is_symlink():
        raise ValueError("AGENT_PAPER_RECOVERY_EXIT_WRITE_UNCONFIRMED")
    if not target.exists() and not target.is_symlink():
        return None
    descriptor = os.open(target, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(descriptor) as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_nlink != 1
            or info.st_size > 65536
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_STATE_UNSAFE")
        receipt = json.load(stream)
    if (
        not isinstance(receipt, dict)
        or receipt.get("version") != 1
        or receipt.get("attempt_id") != attempt["id"]
        or receipt.get("generation") != attempt["generation"]
        or receipt.get("boot") != attempt["boot"]
        or receipt.get("revision") != attempt.get("revision", state["revision"])
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_STATE_INVALID")
    if pending.exists() or pending.is_symlink():
        raise ValueError("AGENT_PAPER_RECOVERY_EXIT_WRITE_UNCONFIRMED")
    if include_file_identity:
        identity = _receipt_file_identity(info)
        if _receipt_file_identity(target.lstat()) != identity:
            raise ValueError("AGENT_PAPER_RECOVERY_EXIT_WRITE_UNCONFIRMED")
        return receipt, identity
    return receipt


def _research_attempt_never_published(root, state, attempt, current_boot):
    if (
        attempt.get("runtime_mode") != "research_only"
        or attempt.get("boot") != current_boot
        or not attempt.get("clean_monitor_seal")
        or attempt.get("old_instance") != state.get("instance")
    ):
        return False
    receipt = activation_receipt(root, state, attempt)
    return bool(
        receipt is not None
        and receipt.get("phase") == "rejected"
        and receipt.get("reason") in {"PRE_ACTIVATION_REJECTED", "RESEARCH_HANDOFF_NOT_PUBLISHED"}
        and type(receipt.get("pid")) is int
        and isinstance(receipt.get("process_started"), str)
        and receipt["process_started"]
        and process(receipt["pid"]) is None
    )


def monitor_attempt_never_published(root, state, attempt, current_boot):
    if (
        state.get("project") != "nexus-fosun-live"
        or attempt.get("runtime_mode") != "monitor_only"
        or attempt.get("boot") != current_boot
        or attempt.get("old_instance") != state.get("instance")
        or not isinstance(attempt.get("clean_monitor_stop_hold"), str)
        or re.fullmatch(r"[0-9a-f]{64}", attempt["clean_monitor_stop_hold"]) is None
    ):
        return False
    receipt = activation_receipt(root, state, attempt)
    return (
        receipt is not None
        and receipt.get("phase") == "rejected"
        and receipt.get("reason") == "PRE_ACTIVATION_REJECTED"
        # Both exact rejections precede activation. A timeout while checking
        # occupancy is emitted only by the read-only readiness transaction.
        # Recheck the original stop and absence of durable publication below.
        and (receipt.get("failed_stage"), receipt.get("safe_code"))
        in (
            ("process_before_check", "PROCESS_QUIESCENCE_UNCONFIRMED"),
            ("account_occupancy", "RECOVERY_CHECK_DEADLINE_EXCEEDED"),
        )
        and type(receipt.get("pid")) is int
        and isinstance(receipt.get("process_started"), str)
        and bool(receipt["process_started"])
        and process(receipt["pid"]) is None
    )


def unpublished_monitor_stop(root, state, status, last_exit):
    if state is None:
        return None
    pending = state.get("attempt")
    current_boot = boot_id()
    if (
        pending is None
        or status != "inactive"
        or last_exit != 1
        or state.get("boot") != current_boot
        or state.get("generation") != pending.get("generation")
        or not monitor_attempt_never_published(root, state, pending, current_boot)
    ):
        return None
    original = clean_monitor_stop(root, state, pending=pending)
    if original is None or original[0] != pending.get("clean_monitor_stop"):
        return None
    if pending.get("revision") != state["revision"] and state.get(
        "monitor_recovery_target_update"
    ) != {
        "from_revision": pending.get("revision"),
        "to_revision": state["revision"],
        "pending_attempt": pending["id"],
        "stop_digest": original[0],
    }:
        return None
    return original


def unpublished_research_stop(root, state, status, last_exit):
    """Reapply only the original clean monitor proof after a known unpublished handoff."""
    pending = state.get("attempt")
    current_boot = boot_id()
    if (
        pending is None
        or status != "inactive"
        or type(last_exit) is not int
        or last_exit == 75
        or state.get("boot") != current_boot
        or not _research_attempt_never_published(root, state, pending, current_boot)
    ):
        return None
    original = clean_monitor_stop(root, state, pending=pending)
    return (
        original
        if original is not None and original[0] == pending.get("clean_monitor_stop")
        else None
    )


def rejected_start_proven(root, state, attempt, current_boot, status, last_exit):
    """A current revoked start can prove non-activation, never business settlement."""
    if (
        attempt is None
        or attempt not in state["attempts"]
        or attempt.get("generation") == state["generation"]
        or attempt.get("boot") != current_boot
        or status != "inactive"
        or type(last_exit) is not int
        or last_exit == 75
        or state.get("unconfirmed_exit") is not None
    ):
        return False
    receipt = activation_receipt(root, state, attempt)
    return (
        receipt is not None
        and receipt.get("phase") == "rejected"
        and receipt.get("reason") == "PRE_ACTIVATION_REJECTED"
        and type(receipt.get("pid")) is int
        and isinstance(receipt.get("process_started"), str)
        and bool(receipt["process_started"])
        and process(receipt["pid"]) is None
        and (state.get("instance") is None or process(state["instance"]["pid"]) is None)
    )


def recover(service, root, env_file, project, *, report=True, research_only=False):
    state = read(root)
    if state is None or state["desired"] != "enabled":
        if state is not None and state.get("attempt") is not None:
            bound(service, root, env_file, project, state)
            status, last_exit = service._launchctl_inspection("launchctl", root, env_file, project)
            now = time.time()
            if now < state["checked_at"]:
                raise ValueError("AGENT_PAPER_RECOVERY_CLOCK_REVERSED")
            if last_exit == 75:
                state["unconfirmed_exit"] = {
                    "boot": boot_id(),
                    "instance": state.get("instance"),
                    "exit": 75,
                }
                write(root, state)
            if rejected_start_proven(root, state, state["attempt"], boot_id(), status, last_exit):
                pending = state["attempt"]
                if state.get("exit_reconciliation") is not None:
                    service._reconciliation_module().archive_consumed(
                        root, state, pending, reason="REVOKED_BEFORE_ACTIVATION", observed_at=now
                    )
                state.setdefault("attempt_resolutions", []).append(
                    {
                        "attempt_id": pending["id"],
                        "generation": state["generation"],
                        "at": now,
                        "reason": "REVOKED_BEFORE_ACTIVATION",
                        "exit": last_exit,
                    }
                )
                state.update(
                    attempt=None,
                    rejected_start=pending,
                    last_resolved_attempt=pending,
                    last_attempt_resolution="REVOKED_BEFORE_ACTIVATION",
                    reason="REVOKED_BEFORE_ACTIVATION",
                    checked_at=now,
                )
                write(root, state)
        if report:
            service._emit({"status": "disabled", "label": LABEL})
        return 0
    bound(service, root, env_file, project, state)
    now = time.time()
    if now < state["checked_at"]:
        raise ValueError("AGENT_PAPER_RECOVERY_CLOCK_REVERSED")
    current_boot = boot_id()
    status, last_exit = service._launchctl_inspection("launchctl", root, env_file, project)

    def finish(reason, *, health_code=None, health_started=None):
        state.update(reason=reason, checked_at=now)
        if health_code is not None and health_started is not None:
            state["last_health_diagnostic"] = {
                "code": health_code,
                "observed_at": now,
                "elapsed_ms": (time.monotonic_ns() - health_started) // 1_000_000,
            }
        write(root, state)
        if report:
            service._emit({"status": "observed", "reason": reason, "label": LABEL})
        return 0

    def start_blocked(check_name, checked=None):
        blocked = StartDependencyBlocked(
            check_name,
            checked if checked is not None else {},
            inspection="recheck" if research_only else None,
        )
        state["last_start_diagnostic"] = {
            **blocked.diagnostic,
            "mode": "research_only" if research_only else "automatic",
            "observed_at": now,
        }
        result = finish("BUSINESS_OR_DEPENDENCY_BLOCKED")
        if not report:
            raise blocked
        return result

    if status == "running":
        owner = identity(service, root, env_file, project)
        if state.get("attempt") is not None:
            receipt = activation_receipt(root, state, state["attempt"])
            if (
                receipt is None
                or receipt.get("phase") != "activated"
                or receipt.get("pid") != owner["pid"]
                or receipt.get("process_started") != owner["started"]
                or owner == state["attempt"].get("old_instance")
            ):
                return finish("START_RESULT_UNKNOWN")
        health_started = time.monotonic_ns()

        def unverified(reason, code):
            return finish(reason, health_code=code, health_started=health_started)

        try:
            verified, health_code = inspect_health(service, root, env_file)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            state["healthy_since"] = None
            return unverified(
                "HEALTH_UNVERIFIED",
                "HEALTH_CHECK_TIMEOUT"
                if isinstance(error, subprocess.TimeoutExpired)
                else "HEALTH_CHECK_UNAVAILABLE",
            )
        if not verified:
            state["healthy_since"] = None
            return unverified("RUNNING_UNVERIFIED", health_code)
        current_attempt = state.get("attempt") or state.get("active_attempt") or {}
        if (current_attempt.get("runtime_mode") == "research_only") != bool(
            verified.get("research_only_attempt_id")
        ):
            return unverified("RUNNING_UNVERIFIED", "HEALTH_RUNTIME_MODE_MISMATCH")
        if current_attempt.get("runtime_mode") == "research_only" and (
            verified.get("research_only_attempt_id") != current_attempt.get("id")
            or verified.get("notifications_allowed") is not False
            or verified.get("migration_head") != state.get("schema")
        ):
            return unverified("RUNNING_UNVERIFIED", "HEALTH_RESEARCH_BINDING_UNCONFIRMED")
        if (current_attempt.get("runtime_mode") == "monitor_only") != (
            verified.get("dispatch_reason") == "RESEARCH_SETTLEMENT_HOLD"
        ):
            return unverified("RUNNING_UNVERIFIED", "HEALTH_RUNTIME_MODE_MISMATCH")
        if current_attempt.get("runtime_mode") == "monitor_only" and (
            verified.get("intake_hold_attempt_id") != current_attempt.get("id")
            or verified.get("migration_head") != state.get("schema")
        ):
            return unverified("RUNNING_UNVERIFIED", "HEALTH_MONITOR_BINDING_UNCONFIRMED")
        if state.get("attempt") is not None and state.get("exit_reconciliation") is not None:
            service._reconciliation_module().archive_consumed(
                root,
                state,
                state["attempt"],
                reason="SUCCESSOR_ACTIVATED",
                observed_at=now,
                confirmed_instance=owner,
            )
        if state.get("instance") != owner or state["boot"] != current_boot:
            state["healthy_since"] = now
            state["active_attempt"] = None
        if state.get("attempt") is not None:
            if staged := state.pop("research_profile_transition", None):
                if (
                    state["attempt"].get("runtime_mode") != "research_only"
                    or state["attempt"].get("clean_monitor_stop") != staged["stop"]
                    or state["config_hash"] != staged["target"]
                ):
                    raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
                state["previous_research_config_hash"] = staged["source"]
            state["active_attempt"] = state["attempt"]
        state.update(instance=owner, boot=current_boot, attempt=None)
        since = state.get("healthy_since")
        if since is None:
            state["healthy_since"] = now
        elif now - since >= 600:
            state["failure_streak"] = 0
        return finish(
            "DEGRADED_INTAKE_BLOCKED" if verified.get("dispatch_ready") is False else "HEALTHY"
        )
    if last_exit == 75:
        state["unconfirmed_exit"] = {
            "boot": current_boot,
            "instance": state.get("instance"),
            "exit": 75,
        }
    if state.get("unconfirmed_exit") is not None:
        return finish("EXIT_UNCONFIRMED")
    pending = state.get("attempt")
    unpublished = unpublished_research_stop(root, state, status, last_exit)
    if not research_only and unpublished is None:
        unpublished = unpublished_monitor_stop(root, state, status, last_exit)
    if (
        pending is not None
        and pending.get("runtime_mode") == "research_only"
        and unpublished is None
    ):
        return finish("START_RESULT_UNKNOWN")
    pending_prior_boot = pending is not None and pending["boot"] != current_boot
    attempt_to_inspect = pending or state.get("active_attempt")
    # A current instance retains its activation identity across management toggles.
    # Arbitrary historical attempts never classify another instance's exit.
    exit_receipt = (
        activation_receipt(root, state, attempt_to_inspect)
        if attempt_to_inspect is not None
        and (
            (pending is not None and attempt_to_inspect.get("generation") == state["generation"])
            or (pending is None and attempt_to_inspect == state.get("active_attempt"))
        )
        and attempt_to_inspect.get("boot") == current_boot
        else None
    )
    qualified_exit = (
        exit_receipt is not None
        and exit_receipt.get("phase") in {"exited", "rejected"}
        and exit_receipt.get("reason")
        in {
            "stop_requested",
            "stop_calendar_unavailable",
            "database_unavailable",
            "PRE_ACTIVATION_REJECTED",
        }
        and type(exit_receipt.get("pid")) is int
        and isinstance(exit_receipt.get("process_started"), str)
        and bool(exit_receipt["process_started"])
        and (
            state.get("attempt") is not None
            or state.get("instance")
            == {
                "pid": exit_receipt["pid"],
                "started": exit_receipt["process_started"],
            }
        )
        and process(exit_receipt["pid"]) is None
    )
    if pending is None and state.get("rejected_start") is not None:
        qualified_exit = rejected_start_proven(
            root, state, state["rejected_start"], current_boot, status, last_exit
        )
    reconciled = (
        pending is None
        and current_boot == state["boot"]
        and state.get("exit_reconciliation") is not None
        and service._reconciliation_module().qualified_exit(
            service,
            service._recovery_module(),
            root,
            env_file,
            project,
            state,
            status,
            last_exit,
            require_enable=True,
        )
    )
    qualified_exit = qualified_exit or reconciled or unpublished is not None
    if (
        pending is not None
        and not qualified_exit
        and (not pending_prior_boot or pending.get("clean_monitor_stop") is not None)
    ):
        return finish("START_RESULT_UNKNOWN")
    if current_boot == state["boot"]:
        old = state.get("instance")
        if old is None or process(old["pid"]) is not None:
            return finish("EXIT_UNCONFIRMED")
        stopped = (
            status == "stopped"
            and state.get("stopped_confirmed") is True
            and state.get("stop_proof", {}).get("boot") == current_boot
            and state.get("stop_proof", {}).get("instance") == old
        )
        if not stopped and not qualified_exit and (status != "inactive" or last_exit != 0):
            return finish("EXIT_UNCLASSIFIED")
    recent = [item for item in state["attempts"] if item["at"] > now - 3600]
    if len(recent) >= 3 or now < state.get("next_start_at", 0):
        return finish("RATE_LIMITED")
    clean_stop = stopped_monitor_proof(root, state, status, last_exit) or unpublished
    if research_only and (clean_stop is None or state.get("boot") != current_boot):
        return start_blocked("clean_stop_proof")
    try:
        check = engine_check(
            service,
            root,
            env_file,
            "--service-research-only-check" if research_only else "--service-recovery-check",
        )
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        result = finish("INSPECTION_UNAVAILABLE")
        if research_only and not report and state.get("attempt") is None:
            raise StartInspectionFailed("recheck", error) from None
        return result
    if not _ready_for_start(check, research_only=research_only):
        return start_blocked("engine_readiness", check)
    if check.get("migration_head") != state["schema"]:
        return start_blocked("migration_head")
    if research_only and check.get("checked_config_hash") != state.get("config_hash"):
        return start_blocked("configuration_binding")
    if (state.get("research_profile_transition") is not None) != (
        research_only and check.get("profile_transition") is True
    ):
        return start_blocked("configuration_binding")
    if (
        unpublished is not None
        and (
            check.get("clean_monitor_stop_hold") != pending.get("clean_monitor_stop_hold")
            or check.get("clean_monitor_seal") != pending.get("clean_monitor_seal")
        )
        or not clean_monitor_readiness(
            state, clean_stop, check, research_only=research_only, fallback=unpublished is not None
        )
    ):
        return start_blocked("clean_stop_lineage")
    if research_only:
        bound(service, root, env_file, project, state)
    if reconciled:
        if read(root) != state:
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        observed_status, observed_exit = service._launchctl_inspection(
            "launchctl", root, env_file, project
        )
        if not service._reconciliation_module().qualified_exit(
            service,
            service._recovery_module(),
            root,
            env_file,
            project,
            state,
            observed_status,
            observed_exit,
            require_enable=True,
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_EXIT_UNCONFIRMED")
    # A changed boot ends a local process lifetime, never its unknown business effects.
    # Only the successful full read-only admission above permits a new attempt.
    if pending is not None:
        if state.get("exit_reconciliation") is not None:
            service._reconciliation_module().archive_consumed(
                root,
                state,
                pending,
                reason="PRIOR_BOOT_ENDED" if pending_prior_boot else "EXIT_CONFIRMED",
                observed_at=now,
            )
        state["last_resolved_attempt"] = pending
        state["last_attempt_resolution"] = (
            "PRIOR_BOOT_ENDED" if pending_prior_boot else "EXIT_CONFIRMED"
        )
        state["attempt"] = None
    if current_boot != state["boot"] and state.get("exit_reconciliation") is not None:
        service._reconciliation_module().archive_unused_prior_boot(
            root, state, current_boot, observed_at=now
        )
    # No engine lock is held across launchctl: child obtains it and rechecks.
    attempt = {
        "id": str(uuid4()),
        "at": now,
        "boot": current_boot,
        "old_instance": state.get("instance"),
        "old_exit": last_exit,
        "generation": state["generation"],
        "revision": state["revision"],
    }
    if check.get("status") == "monitor_only":
        attempt["runtime_mode"] = "monitor_only"
    elif research_only:
        attempt["runtime_mode"] = "research_only"
    if clean_stop is not None:
        observed_status, observed_exit = service._launchctl_inspection(
            "launchctl", root, env_file, project
        )
        observed_state = read(root)
        observed_clean = stopped_monitor_proof(root, observed_state, observed_status, observed_exit)
        if observed_clean is None and unpublished is not None:
            observed_clean = unpublished_research_stop(
                root, observed_state, observed_status, observed_exit
            ) or unpublished_monitor_stop(root, observed_state, observed_status, observed_exit)
        if observed_clean != clean_stop:
            return start_blocked("clean_stop_recheck")
        attempt["clean_monitor_stop"] = clean_stop[0]
        attempt["clean_monitor_stop_hold"] = check["clean_monitor_stop_hold"]
        if check.get("clean_monitor_seal") is not None:
            attempt["clean_monitor_seal"] = check["clean_monitor_seal"]
    if reconciled:
        pointer = state["exit_reconciliation"]
        attempt["exit_reconciliation_sha256"] = pointer["evidence_sha256"]
        pointer["consumed_by"] = attempt["id"]
    state["attempts"].append(attempt)
    state["attempt"] = attempt
    state.pop("rejected_start", None)
    streak = min(state["failure_streak"], 2)
    state.update(
        failure_streak=streak + 1,
        next_start_at=now + (60, 300, 900)[streak],
        reason="START_PENDING",
        checked_at=now,
        healthy_since=None,
        stopped_confirmed=False,
    )
    write(root, state)
    if status == "stopped":
        directory = service._private_directory(root)
        service_path = service._write_service_plist(
            root, directory, service._private_log_directory(), env_file, project
        )
        subprocess.run(
            ["launchctl", "bootstrap", f"gui/{os.getuid()}", str(service_path)],
            capture_output=True,
            timeout=10,
            check=True,
        )
    subprocess.run(
        ["launchctl", "kickstart", f"gui/{os.getuid()}/{service.LABEL}"],
        capture_output=True,
        timeout=10,
        check=False,
    )
    return finish("START_PENDING")


def activation_arguments(service, root, env_file):
    state = read(root)
    if state is None:
        return []
    if state["desired"] != "enabled":
        raise ValueError("AGENT_PAPER_RECOVERY_DISABLED")
    bound(service, root, env_file, state["project"], state)
    attempt = state.get("attempt")
    if not isinstance(attempt, dict) or attempt.get("generation") != state["generation"]:
        raise ValueError("AGENT_PAPER_RECOVERY_START_UNCONFIRMED")
    return ["--recovery-generation", state["generation"], "--recovery-attempt", attempt["id"]]
