"""Bounded local supervision; never owns or retries business requests."""

from __future__ import annotations

import hashlib
import heapq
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
PROCESS_CODES = (
    "HOST_IDENTITY_UNCONFIRMED",
    "HOST_CHANGED_DURING_CHECK",
    "HOST_MAPPING_UNCONFIRMED",
    "HOST_SNAPSHOT_UNCONFIRMED",
    "HOST_SIGNATURE_UNCONFIRMED",
    "CONTAINER_LIST_UNCONFIRMED",
    "CONTAINER_PROCESSES_UNCONFIRMED",
)
_PROCESS_DETAILS = {
    "diagnostic_issue": (
        "timeout",
        "command_error",
        "nonzero_exit",
        "candidates_changed",
        "process_identity_changed",
        "cwd_changed",
        "cwd_metadata_changed",
        "executable_changed",
        "research_process_present",
    ),
    "diagnostic_command": ("ps", "lsof", "codesign", "docker_ps", "docker_top"),
    "diagnostic_signature": ("running_process", "executable_file"),
    "diagnostic_reason": (
        "ANCESTOR_MISSING",
        "ANCESTOR_CYCLE",
        "OWNER_MISMATCH",
        "EXECUTABLE_MISMATCH",
    ),
    "diagnostic_chain": ("direct", "nested"),
    "diagnostic_hop": ("candidate", "repl", "node", "ancestor_codex", "desktop", "aperitif"),
    "diagnostic_observed": ("codex", "chatgpt", "repl", "node", "aperitif", "other", "missing"),
}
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
        "engine_lock",
        "clean_stop_proof",
        "research_processes",
        "monitor_replacement",
        "clean_stop_recheck",
        "bark",
        "readiness",
        "configuration",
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
_READINESS_DETAIL_CODES = (
    _READINESS_CODES
    | frozenset(PROCESS_CODES)
    | {
        "RECOVERY_CHECK_DEADLINE_EXCEEDED",
        "RECOVERY_DB_LOCK_UNAVAILABLE",
        "RECOVERY_DEPENDENCY_TIMEOUT",
        "RECOVERY_QUERY_CANCELLED",
    }
)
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

    def __init__(self, error, *, recheck=False):
        super().__init__(
            "AGENT_PAPER_SERVICE_START_FAILED"
            if recheck
            else "AGENT_PAPER_RECOVERY_INSPECTION_FAILED"
        )
        self.diagnostic = {
            "check": "engine_inspection",
            "inspection": "recheck" if recheck else "initial",
        }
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
        if (
            result.get("diagnostic_stage") == "research_processes"
            and result.get("diagnostic_code") in PROCESS_CODES
        ):
            self.diagnostic.update(
                diagnostic_stage="research_processes", diagnostic_code=result["diagnostic_code"]
            )
            for key, allowed in _PROCESS_DETAILS.items():
                if result.get(key) in allowed:
                    self.diagnostic[key] = result[key]
        stage = result.get("failed_stage")
        if isinstance(stage, str) and stage in _READINESS_STAGES:
            self.diagnostic["failed_stage"] = stage
        code = result.get("safe_code")
        if isinstance(code, str) and code in _READINESS_DETAIL_CODES:
            self.diagnostic["safe_code"] = code
        elapsed = result.get("stage_elapsed_ms")
        if type(elapsed) is int and 0 <= elapsed <= 100_000:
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


def engine_check(service, root, env_file, argument, *, deadline=None):
    timeout = 120 if argument == "--service-recovery-check" else 45
    if deadline is not None:
        timeout = min(timeout, deadline - time.monotonic())
        if timeout <= 0:
            raise ValueError("AGENT_PAPER_RECOVERY_START_UNCONFIRMED")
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
        timeout=timeout,
        check=False,
    )
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise ValueError("AGENT_PAPER_RECOVERY_INSPECTION_FAILED")
    return value


def _dispatch_matches(check, *, research_only):
    subscription = check.get("subscription_dispatch_ready", False)
    return (subscription is False or research_only and subscription is True) and check.get(
        "paid_dispatch_ready"
    ) is (research_only and not subscription)


def ready_to_start(check):
    if check.get("subscription_dispatch_ready", False) is not False:
        return False
    return check.get("status") == "ready" or (
        check.get("status") == "monitor_only"
        and check.get("paid_dispatch_ready") is False
        and check.get("execution_locked") is True
        and check.get("external_requests") == 0
    )


def _ready_for_start(check, *, research_only):
    if not research_only:
        return ready_to_start(check)
    subscription = check.get("subscription_dispatch_ready") is True
    return (
        check.get("status") == "research_only"
        and _dispatch_matches(check, research_only=True)
        and check.get("execution_locked") is True
        and type(check.get("external_requests")) is int
        and check.get("external_requests") == (1 if subscription else 0)
        and check.get("subscription_probe") == ("account_limits_only" if subscription else None)
    )


def inspect_health(service, root, env_file, *, deadline=None):
    options = {} if deadline is None else {"deadline": deadline}
    value = engine_check(service, root, env_file, "--service-status", **options)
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
            "ASTRA_NO_RELOAD_UNCONFIRMED",
            "ASTRA_SUBSCRIPTION_UNCONFIRMED",
            "RESEARCH_PROCESS_UNAVAILABLE",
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


def rejected_sdk_transition(root, state, failed, proof, source_hash):
    """Bind a failed switch to the unchanged original monitor and the same rejection."""
    active = state.get("active_attempt") or {}
    staged = state.get("research_profile_transition")
    previous = state.get("rejected_sdk_transition")
    transition = staged if staged is not None else previous
    if (
        proof is None
        or not isinstance(transition, dict)
        or transition.get("sdk_astra") is not True
        or state.get("desired") != "enabled"
        or state.get("project") != "nexus-fosun-live"
        or state.get("boot") != boot_id()
        or state.get("generation") != failed.get("generation")
        or state.get("revision") != failed.get("revision")
        or state.get("revision") != active.get("revision")
        or transition.get("attempt") != active.get("id")
        or transition.get("stop") != proof[0]
        or transition.get("source") != source_hash
        or transition.get("target") == source_hash
        or not isinstance(transition.get("target"), str)
        or re.fullmatch(r"[0-9a-f]{64}", transition["target"]) is None
        or type(transition.get("subscription")) is not bool
        or transition["subscription"] == (state.get("sdk_astra_config_hash") == source_hash)
        or "renewal_from" in transition
        and (
            transition["subscription"]
            or not isinstance(transition["renewal_from"], str)
            or re.fullmatch(r"[0-9a-f]{64}", transition["renewal_from"]) is None
            or transition["renewal_from"] in (source_hash, transition["target"])
        )
        or not transition["subscription"]
        and transition.get("renewal_from", transition["target"])
        != state.get("previous_research_config_hash")
        or state.get("config_hash") != (transition.get("target") if staged else source_hash)
        or failed.get("clean_monitor_stop") != proof[0]
        or failed.get("clean_monitor_seal") != active.get("clean_monitor_seal")
        or "clean_synthesis_parent" in failed
        or "clean_synthesis_parent" in active
        or "exit_reconciliation_sha256" in active
        or not _research_attempt_never_published(root, state, failed, state["boot"])
    ):
        return None
    identity = activation_receipt(root, state, failed, include_file_identity=True)
    if identity is None or not _research_rejection_proven(identity[0]):
        return None
    receipt_hash = hashlib.sha256(
        json.dumps([failed, identity], sort_keys=True).encode()
    ).hexdigest()
    evidence = {**transition, "rejected": failed["id"], "receipt_hash": receipt_hash}
    if staged is None and previous != evidence:
        return None
    return evidence


def _restore_rejected_sdk(service, root, env_file, project, state, *, report):
    """Explicit monitor-only reentry after restoring the exact original file."""
    target = binding(service, root, env_file, project)
    if any(state.get(key) != target[key] for key in ("root", "env_file", "project", "revision")):
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    failed = state["attempt"]

    def inspect():
        status, code = service._launchctl_inspection("launchctl", root, env_file, project)
        proof = unpublished_research_stop(root, state, status, code)
        evidence = rejected_sdk_transition(root, state, failed, proof, target["config_hash"])
        if (
            evidence is None
            or read(root) != state
            or binding(service, root, env_file, project) != target
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_START_UNCONFIRMED")
        return proof, evidence

    proof, evidence = inspect()
    checked = engine_check(service, root, env_file, "--service-recovery-check")
    if (
        not ready_to_start(checked)
        or not clean_monitor_readiness(state, proof, checked, fallback=True)
        or checked.get("migration_head") != state["schema"]
        or checked.get("clean_monitor_stop_hold") != failed.get("clean_monitor_stop_hold")
        or checked.get("clean_monitor_seal") != failed.get("clean_monitor_seal")
        or checked.get("profile_transition") is not None
        or checked.get("clean_synthesis_parent") is not None
        or inspect() != (proof, evidence)
    ):
        raise StartDependencyBlocked("engine_readiness", checked)
    state["config_hash"] = target["config_hash"]
    state["rejected_sdk_transition"] = evidence
    del state["research_profile_transition"]
    write(root, state)
    return recover(service, root, env_file, project, report=report)


def continue_unpublished_monitor(service, root, env_file, project, state, *, report):
    """Use the normal recovery gate while preserving the rejected activation and stop proof."""
    staged = state.get("research_profile_transition")
    if isinstance(staged, dict) and staged.get("sdk_astra") is True:
        return _restore_rejected_sdk(service, root, env_file, project, state, report=report)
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
    sdk_astra = checked.get("sdk_astra_transition") is True
    subscription = checked.get("subscription_dispatch_ready") is True
    renewal = checked.get("renewal_from")
    if renewal is not None and (
        not sdk_astra
        or subscription
        or not isinstance(renewal, str)
        or not re.fullmatch(r"[0-9a-f]{64}", renewal)
        or renewal != state.get("previous_research_config_hash")
        or renewal in (state.get("sdk_astra_config_hash"), target_hash)
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    if sdk_astra and checked.get("profile_transition") is not True:
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    if checked.get("profile_transition") is not True and staged is None:
        if research_only and subscription != (state.get("sdk_astra_config_hash") == target_hash):
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        return
    active = state.get("active_attempt") or {}
    prior_sdk = isinstance(staged, dict) and staged.get("sdk_astra") is True
    if (
        prior_sdk
        and not research_only
        and clean_stop is not None
        and state.get("attempt") is None
        and state.get("desired") == "disabled"
        and state.get("stopped_confirmed") is True
        and staged.get("source") == target_hash
        and staged.get("target") == state.get("config_hash")
        and staged.get("attempt") == active.get("id")
        and staged.get("stop") == clean_stop[0] == checked.get("clean_monitor_stop")
        and checked.get("profile_transition") is None
        and checked.get("migration_head") == state.get("schema")
        and active.get("clean_monitor_seal") == checked.get("clean_monitor_seal")
        and checked.get("clean_monitor_seal") is not None
        and checked.get("status") == "monitor_only"
        and _dispatch_matches(checked, research_only=False)
    ):
        del state["research_profile_transition"]
        return
    if (
        not research_only
        or clean_stop is None
        or state.get("attempt") is not None
        or active.get("runtime_mode") != "research_only"
        and not ((sdk_astra or prior_sdk) and active.get("runtime_mode") == "monitor_only")
        or state.get("stopped_confirmed") is not True
        or checked.get("clean_monitor_stop") != clean_stop[0]
        or checked.get("checked_config_hash") != target_hash
        or (sdk_astra or prior_sdk)
        and (
            checked.get("migration_head") != state.get("schema")
            or not isinstance(state.get("schema"), str)
            or checked.get("clean_monitor_seal") is None
            or active.get("clean_monitor_seal") != checked.get("clean_monitor_seal")
            or not _dispatch_matches(checked, research_only=True)
        )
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
            if (
                sdk_astra != prior_sdk
                or subscription != (staged.get("subscription") is True)
                or renewal != staged.get("renewal_from")
            ):
                raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
            return
        # A failed install can be undone before launch by restoring the exact
        # original file. Never change the previous binding after a pending start.
        if checked.get("profile_transition") is None and target_hash == staged.get("source"):
            del state["research_profile_transition"]
            return
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    if target_hash == state["config_hash"]:
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    if sdk_astra:
        source_is_sdk = state.get("sdk_astra_config_hash") == state["config_hash"]
        if source_is_sdk == subscription or (
            source_is_sdk and (renewal or target_hash) != state.get("previous_research_config_hash")
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    elif subscription or state.get("sdk_astra_config_hash") == state["config_hash"]:
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    state["research_profile_transition"] = {
        "source": state["config_hash"],
        "target": target_hash,
        "stop": clean_stop[0],
        "attempt": active["id"],
        **({"sdk_astra": True, "subscription": subscription} if sdk_astra else {}),
        **({"renewal_from": renewal} if renewal is not None else {}),
    }


def enable(service, root, env_file, project, *, report=True, research_only=False):
    service._private_directory(root)
    previous = read(root)
    if previous is not None and previous.get("attempt") is not None:
        if not research_only:
            return continue_unpublished_monitor(
                service, root, env_file, project, previous, report=report
            )
        pair = _pair_target(service, root, env_file, project, previous)
        return recover(
            service, root, env_file, project, report=report, research_only=True, split_resume=pair
        )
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
        active = previous.get("active_attempt") or {}
        # One manager inspection under the same lock. The child still checks
        # current business facts under its own lifetime lock before publication.
        direct_monitor = (
            not research_only
            and reconciled
            and (status, last_exit) == ("stopped", None)
            and previous["boot"] == current_boot
        )
        sealed_monitor = (
            active.get("runtime_mode") == "monitor_only"
            and active.get("exit_reconciliation_sha256") is None
            and active.get("clean_monitor_seal") is not None
        )
        direct_research = research_only and (
            (
                active.get("runtime_mode") == "research_only"
                and active.get("exit_reconciliation_sha256") is None
            )
            or (
                active.get("runtime_mode") == "monitor_only"
                and active.get("exit_reconciliation_sha256") is not None
            )
            or sealed_monitor
        )
        direct = (
            (direct_monitor or direct_research)
            and active.get("split_recovery_digest") is None
            and previous.get("sdk_astra_config_hash") != previous.get("config_hash")
            and previous.get("research_profile_transition") is None
            and active.get("clean_synthesis_parent") is None
        )
        initial = binding(service, root, env_file, project) if direct else None
        try:
            checked = engine_check(service, root, env_file, check_argument)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            if research_only and not report:
                raise StartInspectionFailed(error) from None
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
        if direct and (initial != target_binding or read(root) != previous):
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        direct = (
            direct
            and (
                not sealed_monitor
                or active["revision"] == previous["revision"] == target_binding["revision"]
            )
            and previous["config_hash"] == target_binding["config_hash"]
            and previous["schema"] == checked["migration_head"]
            and checked.get("paid_dispatch_ready") is research_only
            and checked.get("status") == ("research_only" if research_only else "monitor_only")
            and checked.get("profile_transition") is None
            and checked.get("clean_synthesis_parent") is None
        )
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
        if direct:
            # Never arm automatic monitor recovery between admission and registration.
            return _recover(
                service,
                root,
                env_file,
                project,
                report=report,
                research_only=research_only,
                split_resume=None,
                handoff=(previous, checked),
            )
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
        if "sdk_astra_config_hash" in previous:
            state["sdk_astra_config_hash"] = previous["sdk_astra_config_hash"]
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
    if not history_matches:
        return None
    return _clean_origin(root, state, pending=pending, rejected=rejected, target_boot=target_boot)


def _clean_origin(root, state, *, pending, rejected, target_boot):
    """Verify only the original stop, after proving the precise successor chain."""
    attempt = state.get("active_attempt")
    owner = state.get("instance")
    proof = state.get("stop_proof")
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


# Only the original split release had this exact pre-publication failure pair.
_SPLIT_SOURCE = "4952764e2f26081a46a89b48564cf864ba877fe3"
_PAIR_BLOCK = "AGENT_PAPER_RECOVERY_START_UNCONFIRMED"


def _pair_read(target, limit=4096):
    with os.fdopen(os.open(target, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_nlink != 1
            or not 0 < info.st_size <= limit
        ):
            raise ValueError(_PAIR_BLOCK)
        data = stream.read(limit + 1)
        identity = _receipt_file_identity(info)
        if len(data) != info.st_size or _receipt_file_identity(target.lstat()) != identity:
            raise ValueError(_PAIR_BLOCK)
    return data, identity


def _first_pulse_failure(attempt, exited_ns):
    # This diagnostic has no attempt ID. Require exactly one within the
    # activation window, immediately preceding the bound exit receipt. Database
    # non-publication still has to be proved separately under the send fence.
    from datetime import datetime

    log = Path.home() / "Library/Logs/nexus-agent-paper/service.stderr.log"
    raw, _ = _pair_read(log, 2_000_000)
    end = exited_ns / 1e9
    hits = []
    for line in raw.splitlines():
        if b"agent_paper.monitor_only.first_pulse_failed" not in line:
            continue
        diagnostic = json.loads(line)
        observed = datetime.fromisoformat(diagnostic["observed_at"])
        if observed.tzinfo is None:
            raise ValueError(_PAIR_BLOCK)
        at = observed.timestamp()
        if attempt["at"] <= at <= end:
            hits.append((at, diagnostic))
    if len(hits) != 1:
        raise ValueError(_PAIR_BLOCK)
    at, failure = hits[0]
    if (
        end - at > 1
        or failure["event"] != "agent_paper.monitor_only.first_pulse_failed"
        or failure["commit_status"] != "not_attempted"
        or failure["code"] != "TIMEOUT"
        or failure["phase"] != "account_history"
        or not 29000 <= failure["elapsed_ms"] <= 35000
        or not 0 < failure["phase_elapsed_ms"] <= failure["elapsed_ms"]
    ):
        raise ValueError(_PAIR_BLOCK)
    return failure


def _unpublished_split_files(root, state, failed, receipt, exited):
    from datetime import datetime

    target = path(root).parent / f"research-process-{UUID(failed['id'])}.json"
    original, binding_id = _pair_read(target.with_suffix(".binding"))
    raw, report_id = _pair_read(target)
    bind, report = json.loads(original), json.loads(raw)
    if (
        bind["revision"] != _SPLIT_SOURCE
        or bind["attempt"] != failed["id"]
        or bind["generation"] != failed["generation"]
        or bind["config"] != state["config_hash"]
        or bind["boot"] != state["boot"]
        or bind["parent"] != receipt["pid"]
        or bind["parent_start"] != receipt["process_started"]
        or bind["child"] in (bind["parent"], state["instance"]["pid"])
        or not bind["child_start"]
        or process(bind["child"]) is not None
        or report["child_pid"] != bind["child"]
        or report["parent_pid"] != bind["parent"]
        or report["version"] != 1
        or report["state"] != "unknown"
        or report["attempt_id"] != failed["id"]
        or report["revision"] != _SPLIT_SOURCE
        or not failed["at"] < binding_id[2] / 1e9 < report_id[2] / 1e9 <= exited / 1e9
        or not 0 <= exited / 1e9 - datetime.fromisoformat(report["updated_at"]).timestamp() < 2
    ):
        raise ValueError(_PAIR_BLOCK)
    return bind, binding_id, report, report_id


def _split_lineage(root, state, pending, observed):
    activating = pending is not None
    history = state["attempts"]
    if len(history) < 3 + int(activating):
        return None
    active, research, monitor = history[-4:-1] if activating else history[-3:]
    if (
        state["active_attempt"] != active
        or active.get("runtime_mode") != "research_only"
        or state.get("schema") != "0162_sdk_astra_budget"
        or state.get("desired") != "enabled"
        or state.get("stopped_confirmed") is not False
        or state.get("research_profile_transition") is not None
        or state.get("sdk_astra_config_hash") != state["config_hash"]
        or state["boot"] != boot_id()
        or not re.fullmatch("[0-9a-f]{64}", state["config_hash"])
        or hashlib.sha256(Path(state["env_file"]).read_bytes()).hexdigest() != state["config_hash"]
        or state["attempt"] != history[-1]
        or state.get("last_resolved_attempt") != (monitor if activating else research)
        or state.get("last_attempt_resolution") != "EXIT_CONFIRMED"
        or research.get("runtime_mode") != "research_only"
        or research.get("old_exit") is not None
        or monitor.get("runtime_mode") != "monitor_only"
        or monitor.get("old_exit") != 1
        or any(item["revision"] != _SPLIT_SOURCE for item in (research, monitor))
        or not active["at"] < research["at"] < monitor["at"] <= time.time()
        or any(
            a["generation"] != state["generation"]
            or a["old_instance"] != state["instance"]
            or a["boot"] != state["boot"]
            or a.get("clean_synthesis_parent") is not None
            or a.get("exit_reconciliation_sha256") is not None
            or any(
                a.get(k) != research.get(k) or not re.fullmatch("[0-9a-f]{64}", a[k])
                for k in ("clean_monitor_stop", "clean_monitor_seal", "clean_monitor_stop_hold")
            )
            for a in history[(-3 if activating else -2) :]
        )
    ):
        return None
    if activating:
        if (
            pending != history[-1]
            or pending["runtime_mode"] != "research_only"
            or pending["old_exit"] != 1
            or pending["revision"] != state["revision"]
            or pending["at"] <= monitor["at"]
            or observed is not None
        ):
            return None
    elif observed != ("inactive", 1) or state["revision"] != _SPLIT_SOURCE:
        return None
    a, aid = activation_receipt(root, state, research, include_file_identity=True)
    b, bid = activation_receipt(root, state, monitor, include_file_identity=True)
    if (
        not _research_rejection_proven(a)
        or a["reason"] != "RESEARCH_HANDOFF_NOT_PUBLISHED"
        or a["failed_stage"] != "research_handoff_budget_recheck"
        or a["safe_code"] != "TIMEOUT"
        or b["phase"] != "exited"
        or b["reason"] != "unclassified"
        or b["exit_stage"] != "host_loop"
        or b["exit_code"] != "AGENT_PAPER_LOOP_RESULT_UNKNOWN"
        or type(b["process_started"]) is not str
        or not b["process_started"]
        or process(b["pid"]) is not None
        or len({a["pid"], b["pid"], state["instance"]["pid"]}) != 3
        or not research["at"] < aid[2] / 1e9 < monitor["at"] < bid[2] / 1e9 <= time.time()
    ):
        return None
    split = _unpublished_split_files(root, state, research, a, aid[2])
    if split[0]["child"] == b["pid"]:
        return None
    failure = _first_pulse_failure(monitor, bid[2])
    proof = _clean_origin(
        root, state, pending=history[-1], rejected=research, target_boot=state["boot"]
    )
    if not proof or proof[0] != research["clean_monitor_stop"] or proof[1] / 1e9 >= research["at"]:
        return None
    digest = hashlib.sha256(
        json.dumps(
            [proof, research, monitor, a, aid, b, bid, split, failure], sort_keys=True
        ).encode()
    ).hexdigest()
    uses = [x for x in history if x.get("split_recovery_digest") == digest]
    if uses != ([pending] if activating else []):
        return None
    return proof, research, monitor, digest


def split_unpublished_stop(root, state, *, pending=None, observed=None):
    """Recognize a single exact pair. This never authorizes DB publication."""
    try:
        result = _split_lineage(root, state, pending, observed)
        return result[:3] if result else None
    except (OSError, KeyError, TypeError, ValueError, OverflowError, subprocess.SubprocessError):
        return None


def _pair_target(service, root, env_file, project, state):
    current = binding(service, root, env_file, project)
    observed = service._launchctl_inspection("launchctl", root, env_file, project)
    try:
        pair = _split_lineage(root, state, None, observed)
    except (OSError, KeyError, TypeError, ValueError, OverflowError, subprocess.SubprocessError):
        raise ValueError(_PAIR_BLOCK) from None
    if (
        not pair
        or any(current[k] != state[k] for k in ("root", "project", "env_file", "config_hash"))
        or current["revision"] == _SPLIT_SOURCE
        or subprocess.run(
            [
                "git",
                "-C",
                str(root),
                "merge-base",
                "--is-ancestor",
                _SPLIT_SOURCE,
                current["revision"],
            ],
            capture_output=True,
            timeout=5,
            check=False,
        ).returncode
        != 0
    ):
        raise ValueError(_PAIR_BLOCK)
    return current["revision"], pair[0], pair[3]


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
        and _dispatch_matches(checked, research_only=research_only)
        and isinstance(hold, str)
        and re.fullmatch(r"[0-9a-f]{64}", hold) is not None
        and (
            seal is None
            and not research_only
            or isinstance(seal, str)
            and re.fullmatch(r"[0-9a-f]{64}", seal) is not None
        )
    )


def record_stop(service, root, *, observed_clean_exit, research_source=None):
    state = read(root)
    if research_source is not None:
        if (
            not observed_clean_exit
            or state != research_source
            or state["desired"] != "enabled"
            or state.get("attempt") is not None
            or state["active_attempt"]["runtime_mode"] not in {"monitor_only", "research_only"}
        ):
            raise ValueError("AGENT_PAPER_SERVICE_STOP_UNCONFIRMED")
        state = dict(state, desired="disabled", generation=str(uuid4()))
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
    if research_source is not None and (
        current_boot != state["boot"]
        or clean_monitor_stop(root, state) is None
        or read(root) != research_source
    ):
        raise ValueError("AGENT_PAPER_SERVICE_STOP_UNCONFIRMED")
    write(root, state)


def next_allowed_start(state):
    """The third newest registration must leave the rolling hour, even after a healthy run."""
    latest = heapq.nlargest(3, (item["at"] for item in state["attempts"]))
    return max(state.get("next_start_at", 0), latest[-1] + 3600 if len(latest) == 3 else 0)


def summary(root):
    state = read(root)
    if state is None:
        return {"desired": "disabled", "reason": "NOT_CONFIGURED"}
    result = {key: state.get(key) for key in ("desired", "reason", "checked_at", "attempt")}
    result["next_start_at"] = next_allowed_start(state)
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
    return _research_rejection_proven(activation_receipt(root, state, attempt))


def _research_rejection_proven(receipt):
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


def recover(
    service,
    root,
    env_file,
    project,
    *,
    report=True,
    research_only=False,
    split_resume=None,
    confirm=None,
):
    return _recover(
        service,
        root,
        env_file,
        project,
        report=report,
        research_only=research_only,
        split_resume=split_resume,
        handoff=None,
        confirm=confirm,
    )


def _recover(
    service, root, env_file, project, *, report, research_only, split_resume, handoff, confirm=None
):
    # Reuse only this enable call's successful result, under the same service lock.
    enabling, check = handoff if handoff is not None else (None, None)
    confirm, deadline = confirm if confirm is not None else (None, None)
    state = read(root)
    if confirm is not None and (
        not state
        or state["desired"] != "enabled"
        or state.get("generation") != confirm["generation"]
        or (state.get("attempt") or state.get("active_attempt")) != confirm
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_START_UNCONFIRMED")
    if enabling is not None and (
        state != enabling
        or split_resume is not None
        or (
            not research_only
            and (not state.get("exit_reconciliation") or check.get("status") != "monitor_only")
        )
        or state["desired"] != "disabled"
        or state.get("attempt") is not None
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
    if split_resume is not None and (
        not research_only
        or not state
        or _pair_target(service, root, env_file, project, state) != split_resume
    ):
        raise ValueError(_PAIR_BLOCK)
    if state is None or (enabling is None and state["desired"] != "enabled"):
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
    if split_resume is None:
        bound(service, root, env_file, project, state)
    now = time.time()
    if now < state["checked_at"]:
        raise ValueError("AGENT_PAPER_RECOVERY_CLOCK_REVERSED")
    current_boot = boot_id()
    status, last_exit = service._launchctl_inspection("launchctl", root, env_file, project)

    # Confirmation is observation only. A concurrent exit must never fall into launch.
    if confirm is not None and (
        status != "running" or last_exit == 75 or current_boot != confirm["boot"]
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_START_UNCONFIRMED")
    if enabling is not None and (
        (status, last_exit) != ("stopped", None) or current_boot != state["boot"]
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_EXIT_UNCONFIRMED")

    def finish(reason, *, health_code=None, health_started=None):
        if confirm is not None and reason not in {"HEALTHY", "DEGRADED_INTAKE_BLOCKED"}:
            if health_code in {"HEARTBEAT_MISSING", "HEARTBEAT_STALE"}:
                return 1  # The first heartbeat may still be pending.
            raise ValueError("AGENT_PAPER_RECOVERY_START_UNCONFIRMED")
        if enabling is not None and read(root) != enabling:
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        if split_resume is not None:
            raise ValueError(_PAIR_BLOCK)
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
            inspection="recheck" if research_only and enabling is None else None,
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

    if split_resume is not None and (status, last_exit) != ("inactive", 1):
        raise ValueError(_PAIR_BLOCK)
    if status == "running":
        owner = identity(service, root, env_file, project)
        expected = state.get("attempt") or confirm
        if expected is not None:
            receipt = activation_receipt(root, state, expected)
            if (
                receipt is None
                or receipt.get("phase") != "activated"
                or receipt.get("pid") != owner["pid"]
                or receipt.get("process_started") != owner["started"]
                or owner == expected.get("old_instance")
            ):
                return finish("START_RESULT_UNKNOWN")
        health_started = time.monotonic_ns()

        def unverified(reason, code):
            return finish(reason, health_code=code, health_started=health_started)

        try:
            options = {} if deadline is None else {"deadline": deadline}
            verified, health_code = inspect_health(service, root, env_file, **options)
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
        if confirm is not None:
            bound(service, root, env_file, project, state)
            if (
                read(root) != state
                or identity(service, root, env_file, project) != owner
                or activation_receipt(root, state, confirm) != receipt
                or time.monotonic() >= deadline
                or receipt.get("reason") != "READY"
                or (state.get("attempt") is None and state.get("instance") != owner)
                or verified.get("dispatch_ready")
                is not (confirm.get("runtime_mode") != "monitor_only")
            ):
                raise ValueError("AGENT_PAPER_RECOVERY_START_UNCONFIRMED")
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
                if staged.get("subscription") is True:
                    state["sdk_astra_config_hash"] = staged["target"]
                else:
                    state.pop("sdk_astra_config_hash", None)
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
    # The published V10 successor used the only monitor handoff. A stopped
    # successor can enter research explicitly, but a failed second admission
    # or an unpublished research attempt must never schedule a fresh monitor.
    # Running instances have already taken the observation path above.
    active = state.get("active_attempt") or {}
    pending = state.get("attempt")
    stop_proof = state.get("stop_proof")
    if (
        not research_only
        and active.get("runtime_mode") == "monitor_only"
        and active.get("exit_reconciliation_sha256") is not None
        # A missing or damaged stop proof cannot undo the recorded transition.
        # Before a research attempt, stopped_confirmed still records the stop.
        # Creating that attempt clears the flag but preserves its pending mode.
        and (
            state.get("stopped_confirmed") is True
            or (isinstance(pending, dict) and pending.get("runtime_mode") == "research_only")
            or (
                isinstance(stop_proof, dict) and stop_proof.get("instance") == state.get("instance")
            )
        )
    ):
        helper = service._reconciliation_module()
        archived = helper._archived_monitor_proof(root, state, active, current_boot)
        if archived is None or archived[0]["version"] == helper._IDLE_SUCCESSOR:
            return finish("START_RESULT_UNKNOWN")
    unpublished = (
        split_resume[1]
        if split_resume is not None
        else unpublished_research_stop(root, state, status, last_exit)
    )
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
    if enabling is not None and not research_only:
        if not reconciled:
            raise ValueError("AGENT_PAPER_RECOVERY_EXIT_UNCONFIRMED")
        service._reconciliation_module().validate_target_readiness(service, root, state, check)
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
    if now < next_allowed_start(state):
        return finish("RATE_LIMITED")
    clean_stop = stopped_monitor_proof(root, state, status, last_exit) or unpublished
    if research_only and (clean_stop is None or state.get("boot") != current_boot):
        return start_blocked("clean_stop_proof")
    if enabling is None:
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
                raise StartInspectionFailed(error, recheck=True) from None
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
    staged = state.get("research_profile_transition") or {}
    if staged.get("renewal_from") != check.get("renewal_from"):
        return start_blocked("configuration_binding")
    if (staged.get("sdk_astra") is True) != (check.get("sdk_astra_transition") is True) or (
        research_only
        and (check.get("subscription_dispatch_ready") is True)
        != (
            staged.get("subscription") is True
            if staged
            else state.get("sdk_astra_config_hash") == state.get("config_hash")
        )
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
    if split_resume is not None:
        if (
            read(root) != state
            or _pair_target(service, root, env_file, project, state) != split_resume
        ):
            raise ValueError(_PAIR_BLOCK)
    elif research_only or enabling is not None:
        bound(service, root, env_file, project, state)
    if enabling is not None and research_only and active.get("runtime_mode") == "monitor_only":
        # The seal belongs to the source. The hold is specific to this exit.
        seal = active.get("clean_monitor_seal")
        if active.get("exit_reconciliation_sha256") is not None:
            seal = service._reconciliation_module().archived_monitor_seal(
                root, state, active, current_boot
            )
        if seal != check.get("clean_monitor_seal"):
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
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
        if enabling is not None and observed_state != enabling:
            raise ValueError("AGENT_PAPER_RECOVERY_BINDING_CHANGED")
        observed_clean = stopped_monitor_proof(root, observed_state, observed_status, observed_exit)
        if split_resume is not None:
            # Still under the original manager lock. Commit the digest, new
            # revision and one new attempt together, strictly before kickstart.
            if (
                (observed_status, observed_exit) != ("inactive", 1)
                or observed_state.get("attempt") != pending
                or _pair_target(service, root, env_file, project, observed_state) != split_resume
            ):
                raise ValueError(_PAIR_BLOCK)
            revision, observed_clean, digest = split_resume
            state["revision"] = revision
            attempt.update(revision=revision, split_recovery_digest=digest)
        if observed_clean is None and unpublished is not None:
            observed_clean = unpublished_research_stop(
                root, observed_state, observed_status, observed_exit
            ) or unpublished_monitor_stop(root, observed_state, observed_status, observed_exit)
        if observed_clean != clean_stop:
            return start_blocked("clean_stop_recheck")
        attempt["clean_monitor_stop"] = clean_stop[0]
        attempt["clean_monitor_stop_hold"] = check["clean_monitor_stop_hold"]
        if check.get("clean_synthesis_parent") is not None:
            if check.get("status") != (
                "research_only" if research_only else "monitor_only"
            ) or not _dispatch_matches(check, research_only=research_only):
                return start_blocked("clean_synthesis_mode")
            attempt["clean_synthesis_parent"] = check["clean_synthesis_parent"]
        if check.get("clean_monitor_seal") is not None:
            attempt["clean_monitor_seal"] = check["clean_monitor_seal"]
    if reconciled:
        pointer = state["exit_reconciliation"]
        attempt["exit_reconciliation_sha256"] = pointer["evidence_sha256"]
        pointer["consumed_by"] = attempt["id"]
    state["desired"] = "enabled"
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
    if report:
        service._emit({"status": "observed", "reason": "START_PENDING", "label": LABEL})
    return 0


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
