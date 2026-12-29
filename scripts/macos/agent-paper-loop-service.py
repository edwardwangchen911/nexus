#!/usr/bin/env python3
"""Manage one transient host-side Agent paper loop without copying credentials."""

from __future__ import annotations

import argparse
import errno
import fcntl
import hashlib
import importlib.util
import json
import os
import plistlib
import re
import shutil
import stat
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile

LABEL = "com.nexus.agent-paper-loop"
_RELEASE_REVISION = re.compile(r"[0-9a-f]{40}")


def _recovery_module():
    source = Path(__file__).with_name("agent-paper-recovery.py")
    spec = importlib.util.spec_from_file_location("nexus_recovery_control", source)
    if spec is None or spec.loader is None:
        raise RuntimeError("AGENT_PAPER_RECOVERY_RUNTIME_MISSING")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _reconciliation_module():
    source = Path(__file__).with_name("agent-paper-reconciliation.py")
    spec = importlib.util.spec_from_file_location("nexus_exit_reconciliation", source)
    if spec is None or spec.loader is None:
        raise RuntimeError("AGENT_PAPER_EXIT_RECONCILIATION_UNAVAILABLE")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _has_recovery(root: Path) -> bool:
    path = root / ".secrets/nexus-agent-paper/recovery.json"
    return path.exists() or path.is_symlink()


@contextmanager
def _service_control_lock() -> Iterator[None]:
    """Serialize owner inspection and launchd mutation across all local checkouts."""
    directory = Path.home() / "Library" / "Application Support" / "NEXUS" / "runtime"
    try:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = directory.stat()
        if (
            directory.is_symlink()
            or not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o700
        ):
            raise OSError
        descriptor = os.open(
            directory / "agent-paper-service-control.lock",
            os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW,
            0o600,
        )
    except OSError:
        raise RuntimeError("AGENT_PAPER_SERVICE_CONTROL_LOCK_UNSAFE") from None
    locked = False
    try:
        lock_info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(lock_info.st_mode)
            or lock_info.st_uid != os.getuid()
            or stat.S_IMODE(lock_info.st_mode) != 0o600
            or lock_info.st_nlink != 1
        ):
            raise RuntimeError("AGENT_PAPER_SERVICE_CONTROL_LOCK_UNSAFE")
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            if error.errno in {errno.EACCES, errno.EAGAIN}:
                raise RuntimeError("AGENT_PAPER_SERVICE_CONTROL_BUSY") from None
            raise RuntimeError("AGENT_PAPER_SERVICE_CONTROL_LOCK_UNSAFE") from None
        locked = True
        yield
    finally:
        if locked:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


def _validate_config(root: Path, env_file: Path, project: str) -> tuple[Path, Path]:
    root = root.resolve()
    if not root.is_dir() or not (root / "infra/compose.yaml").is_file():
        raise ValueError("REPOSITORY_ROOT_INVALID")
    if re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", project) is None:
        raise ValueError("PROJECT_NAME_INVALID")
    if not env_file.is_absolute():
        env_file = root / env_file
    if env_file.is_symlink() or not env_file.is_file():
        raise ValueError("LOCAL_ENV_UNSAFE" if env_file.is_symlink() else "LOCAL_ENV_REQUIRED")
    resolved = env_file.resolve()
    try:
        relative = resolved.relative_to(root)
    except ValueError:
        raise ValueError("LOCAL_ENV_UNSAFE") from None
    tracked = subprocess.run(
        ["git", "-C", str(root), "ls-files", "--error-unmatch", "--", str(relative)],
        check=False,
        capture_output=True,
    )
    ignored = subprocess.run(
        ["git", "-C", str(root), "check-ignore", "-q", "--", str(relative)],
        check=False,
        capture_output=True,
    )
    if tracked.returncode == 0 or ignored.returncode != 0:
        raise ValueError("LOCAL_ENV_UNSAFE")
    return root, resolved


def _runtime_environment() -> dict[str, str]:
    allowed = {
        "HOME",
        "PATH",
        "TMPDIR",
        "LANG",
        "LANGUAGE",
        "LC_ALL",
        "LC_CTYPE",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "REQUESTS_CA_BUNDLE",
        "NODE_EXTRA_CA_CERTS",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
    }
    return {name: value for name, value in os.environ.items() if name in allowed}


def _runtime_executable() -> str:
    return str(Path(sys.executable).resolve())


def _service_working_directory() -> str:
    return str(Path(_runtime_executable()).parent)


def _checkout_revision(root: Path) -> str | None:
    completed = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "--verify", "HEAD"],
        check=False,
        capture_output=True,
        text=True,
    )
    revision = completed.stdout.strip()
    return revision if completed.returncode == 0 and _RELEASE_REVISION.fullmatch(revision) else None


def _engine_environment(root: Path) -> dict[str, str]:
    environment = {
        **_runtime_environment(),
        "__PYVENV_LAUNCHER__": str(root / ".venv/bin/python3"),
    }
    release_revision = _checkout_revision(root)
    if release_revision is not None:
        environment["NEXUS_RELEASE_REVISION"] = release_revision
    return environment


def _program_arguments(root: Path, env_file: Path, project: str) -> list[str]:
    return [
        _runtime_executable(),
        str(root / "scripts/macos/agent-paper-loop-service.py"),
        "run",
        "--repo-root",
        str(root),
        "--env-file",
        str(env_file),
        "--project-name",
        project,
    ]


def _engine_arguments(root: Path, env_file: Path) -> list[str]:
    return ["--repo-root", str(root), "--env-file", str(env_file)]


def _emit(payload: dict[str, object]) -> None:
    print(json.dumps(payload, sort_keys=True))


def _private_directory(root: Path) -> Path:
    secrets = root / ".secrets"
    directory = secrets / "nexus-agent-paper"
    for path in (secrets, directory):
        if path.is_symlink():
            raise ValueError("AGENT_PAPER_SERVICE_DIRECTORY_UNSAFE")
        path.mkdir(exist_ok=True, mode=0o700)
        info = path.stat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o700
        ):
            raise ValueError("AGENT_PAPER_SERVICE_DIRECTORY_UNSAFE")
    return directory


def _private_log_directory() -> Path:
    directory = Path.home() / "Library/Logs/nexus-agent-paper"
    if directory.is_symlink():
        raise ValueError("AGENT_PAPER_SERVICE_DIRECTORY_UNSAFE")
    directory.mkdir(exist_ok=True, mode=0o700)
    info = directory.stat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) != 0o700
    ):
        raise ValueError("AGENT_PAPER_SERVICE_DIRECTORY_UNSAFE")
    for name in ("service.stdout.log", "service.stderr.log"):
        descriptor = os.open(
            directory / name,
            os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW,
            0o600,
        )
        try:
            info = os.fstat(descriptor)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_nlink != 1
            ):
                raise ValueError("AGENT_PAPER_SERVICE_DIRECTORY_UNSAFE")
        finally:
            os.close(descriptor)
    return directory


def _write_service_plist(
    root: Path,
    private_directory: Path,
    log_directory: Path,
    env_file: Path,
    project: str,
) -> Path:
    path = private_directory / "service.plist"
    payload = {
        "Label": LABEL,
        "ProgramArguments": _program_arguments(root, env_file, project),
        "WorkingDirectory": _service_working_directory(),
        "StandardOutPath": str(log_directory / "service.stdout.log"),
        "StandardErrorPath": str(log_directory / "service.stderr.log"),
        "RunAtLoad": False,
        "KeepAlive": False,
    }
    release_revision = _checkout_revision(root)
    if release_revision is not None:
        payload["EnvironmentVariables"] = {"NEXUS_RELEASE_REVISION": release_revision}
    temporary_path: Path | None = None
    try:
        with NamedTemporaryFile(
            dir=private_directory, prefix="service.plist.", delete=False
        ) as stream:
            temporary_path = Path(stream.name)
            plistlib.dump(payload, stream)
            stream.flush()
            os.fsync(stream.fileno())
        temporary_path.chmod(0o600)
        os.replace(temporary_path, path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
    return path


def _start_managed(
    root: Path, env_file: Path, project: str, *, research_only: bool = False
) -> int | dict:
    service = sys.modules[__name__]
    recovery = _recovery_module()
    unconfirmed = {"error_code": "AGENT_PAPER_RECOVERY_START_UNCONFIRMED"}
    try:
        before, _ = _launchctl_inspection("launchctl", root, env_file, project)
        recovery.enable(
            service,
            root,
            env_file,
            project,
            report=False,
            **({"research_only": True} if research_only else {}),
        )
        after, last_exit = _launchctl_inspection("launchctl", root, env_file, project)
    except (recovery.StartDependencyBlocked, recovery.StartInspectionFailed) as error:
        _emit({"error_code": str(error), "diagnostic": error.diagnostic})
        return 1
    except (RuntimeError, subprocess.TimeoutExpired) as error:
        if (
            isinstance(error, RuntimeError)
            and str(error) != "AGENT_PAPER_SERVICE_STATUS_UNAVAILABLE"
        ):
            raise
        managed = recovery.read(root)
        if managed is None or managed.get("attempt") is None:
            raise
        recovery.bound(service, root, env_file, project, managed)
        _emit(unconfirmed)
        return 1

    managed = recovery.read(root)
    if managed is None:
        raise ValueError("AGENT_PAPER_RECOVERY_STATE_INVALID")
    if last_exit != 75 and managed.get("attempt") is not None:
        if managed["attempt"].get("runtime_mode") in {"monitor_only", "research_only"} and (
            after == "running" or (after == "inactive" and last_exit is None)
        ):
            return managed["attempt"]
        _emit(unconfirmed)
        return 1
    if after != "running" or last_exit == 75:
        _emit({"error_code": "AGENT_PAPER_SERVICE_START_FAILED"})
        return 1
    _emit({"label": LABEL, "status": "running" if before == "running" else "started"})
    return 0


def _confirm_start(root: Path, env_file: Path, project: str, attempt: dict, deadline: float) -> int:
    """Wait outside the control lock. Only the child can publish READY under it."""
    service = sys.modules[__name__]
    recovery = _recovery_module()
    observed = None
    try:
        while time.monotonic() < deadline:
            state = recovery.read(root)
            if (
                not state
                or state["desired"] != "enabled"
                or (state.get("attempt") or state.get("active_attempt")) != attempt
            ):
                break
            try:
                receipt = recovery.activation_receipt(root, state, attempt)
            except json.JSONDecodeError:
                receipt = None  # Initial checking receipt is still being written.
            except ValueError as error:
                if str(error) != "AGENT_PAPER_RECOVERY_EXIT_WRITE_UNCONFIRMED":
                    raise
                receipt = None
            phase = receipt.get("phase") if receipt else None
            # Checking starts in the child. READY starts a separate first-heartbeat
            # transaction (40s plus 5s readback). Re-reading a phase buys no time.
            if attempt.get("runtime_mode") == "research_only" and (
                (phase == "checking" and observed is None)
                or (phase == "activated" and observed != "activated")
            ):
                observed = phase
                deadline = time.monotonic() + 45
            if receipt and phase != "checking":
                if phase != "activated" or receipt.get("reason") != "READY":
                    break
                try:
                    with _service_control_lock():
                        if (
                            recovery.recover(
                                service,
                                root,
                                env_file,
                                project,
                                report=False,
                                confirm=(attempt, deadline),
                            )
                            == 0
                        ):
                            _emit({"label": LABEL, "status": "started"})
                            return 0
                except RuntimeError as error:
                    if str(error) != "AGENT_PAPER_SERVICE_CONTROL_BUSY":
                        raise
            time.sleep(0.5)
        else:
            # Leave a slow child to the existing supervisor under its original ID.
            if attempt.get("runtime_mode") in {"monitor_only", "research_only"}:
                state = recovery.read(root)
                if (
                    state
                    and state.get("desired") == "enabled"
                    and state.get("generation") == attempt["generation"]
                    and state.get("attempt") == attempt
                    and state.get("reason") in {"START_PENDING", "START_RESULT_UNKNOWN"}
                    and (recovery.activation_receipt(root, state, attempt) or {}).get("phase")
                    in {"checking", "activated"}
                ):
                    _emit(
                        {
                            "error_code": "AGENT_PAPER_RECOVERY_START_UNCONFIRMED",
                            "reason": state["reason"],
                            "attempt_id": attempt["id"],
                        }
                    )
                    return 1
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        pass
    _emit({"error_code": "AGENT_PAPER_RECOVERY_START_UNCONFIRMED"})
    return 1


def _start(root: Path, env_file: Path, project: str) -> int:
    engine = root / ".venv" / "bin" / "nexus-engine-agent-paper-loop"
    launchctl = shutil.which("launchctl")
    if launchctl is None:
        _emit({"error_code": "AGENT_PAPER_SERVICE_RUNTIME_MISSING"})
        return 1
    try:
        state, last_exit_code = _launchctl_inspection(launchctl, root, env_file, project)
    except RuntimeError as error:
        _emit({"error_code": str(error)})
        return 1
    if last_exit_code == 75:
        _emit({"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"})
        return 1
    if state == "running":
        _emit({"label": LABEL, "status": state})
        return 0
    if state == "inactive" and last_exit_code not in {None, 0}:
        _emit({"error_code": "AGENT_PAPER_SERVICE_START_FAILED"})
        return 1
    if state not in {"stopped", "inactive"}:
        _emit({"error_code": "AGENT_PAPER_SERVICE_START_FAILED"})
        return 1
    if not engine.is_file() or not os.access(engine, os.X_OK):
        _emit({"error_code": "AGENT_PAPER_SERVICE_RUNTIME_MISSING"})
        return 1
    try:
        private_directory = _private_directory(root)
        log_directory = _private_log_directory()
    except (OSError, ValueError):
        _emit({"error_code": "AGENT_PAPER_SERVICE_DIRECTORY_UNSAFE"})
        return 1
    environment = _engine_environment(root)
    preflight = subprocess.run(
        [
            _runtime_executable(),
            str(engine),
            "--service-startup-preflight",
            *_engine_arguments(root, env_file),
        ],
        cwd=root,
        env=environment,
        check=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if preflight.returncode != 0:
        _emit({"error_code": "AGENT_PAPER_SERVICE_PREFLIGHT_FAILED"})
        return 1
    domain = f"gui/{os.getuid()}"
    if state == "inactive":
        started = subprocess.run(
            [launchctl, "kickstart", f"{domain}/{LABEL}"],
            cwd=root,
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            state, last_exit_code = _launchctl_inspection(launchctl, root, env_file, project)
        except RuntimeError as error:
            code = (
                str(error)
                if str(error) == "AGENT_PAPER_SERVICE_OWNER_MISMATCH"
                else "AGENT_PAPER_SERVICE_START_FAILED"
            )
            _emit({"error_code": code})
            return 1
        if started.returncode != 0 or state != "running" or last_exit_code == 75:
            _emit({"error_code": "AGENT_PAPER_SERVICE_START_FAILED"})
            return 1
        _emit({"label": LABEL, "status": "started"})
        return 0
    try:
        plist_path = _write_service_plist(
            root,
            private_directory,
            log_directory,
            env_file,
            project,
        )
    except (OSError, ValueError):
        _emit({"error_code": "AGENT_PAPER_SERVICE_DIRECTORY_UNSAFE"})
        return 1
    bootstrapped = subprocess.run(
        [launchctl, "bootstrap", domain, str(plist_path)],
        cwd=root,
        check=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if bootstrapped.returncode != 0:
        _emit({"error_code": "AGENT_PAPER_SERVICE_BOOTSTRAP_FAILED"})
        return 1
    started = subprocess.run(
        [launchctl, "kickstart", f"{domain}/{LABEL}"],
        cwd=root,
        check=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for attempt in range(2):
        try:
            state, last_exit_code = _launchctl_inspection(launchctl, root, env_file, project)
        except RuntimeError as error:
            code = (
                str(error)
                if str(error) == "AGENT_PAPER_SERVICE_OWNER_MISMATCH"
                else "AGENT_PAPER_SERVICE_START_FAILED"
            )
            _emit({"error_code": code})
            return 1
        if last_exit_code == 75:
            _emit({"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"})
            return 1
        if started.returncode != 0 or last_exit_code == 78:
            # Only fresh exact-owner inspection with positive inactivity permits cleanup.
            # Never erase an unknown/live registration or its last-exit evidence.
            if state == "inactive":
                removed = subprocess.run(
                    [launchctl, "bootout", f"{domain}/{LABEL}"],
                    check=False,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                if removed.returncode == 0:
                    plist_path.unlink(missing_ok=True)
            code = (
                "AGENT_PAPER_SERVICE_BACKGROUND_ACCESS_REQUIRED"
                if state == "inactive" and last_exit_code == 78
                else "AGENT_PAPER_SERVICE_START_FAILED"
            )
            _emit({"error_code": code})
            return 1
        if attempt == 0:
            time.sleep(0.25)
    if state != "running":
        _emit({"error_code": "AGENT_PAPER_SERVICE_START_FAILED"})
        return 1
    _emit({"label": LABEL, "status": "started"})
    return 0


def _run(root: Path, env_file: Path) -> int:
    engine = root / ".venv" / "bin" / "nexus-engine-agent-paper-loop"
    if not engine.is_file() or not os.access(engine, os.X_OK):
        _emit({"error_code": "AGENT_PAPER_SERVICE_RUNTIME_MISSING"})
        return 1
    environment = _engine_environment(root)
    preflight = subprocess.run(
        [
            _runtime_executable(),
            str(engine),
            "--service-startup-preflight",
            *_engine_arguments(root, env_file),
        ],
        cwd=root,
        env=environment,
        check=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if preflight.returncode != 0:
        _emit({"error_code": "AGENT_PAPER_SERVICE_PREFLIGHT_FAILED"})
        return 1
    os.chdir(root)
    runtime = _runtime_executable()
    recovery_arguments = (
        _recovery_module().activation_arguments(sys.modules[__name__], root, env_file)
        if _has_recovery(root)
        else []
    )
    os.execve(
        runtime,
        [runtime, str(engine), *_engine_arguments(root, env_file), *recovery_arguments],
        environment,
    )
    return 1


def _launchctl_inspection(
    launchctl: str,
    root: Path,
    env_file: Path,
    project: str,
    *,
    allow_legacy: bool = False,
    label: str = LABEL,
    expected_arguments: list[str] | None = None,
) -> tuple[str, int | None]:
    inspected = subprocess.run(
        [launchctl, "print", f"gui/{os.getuid()}/{label}"],
        check=False,
        capture_output=True,
    )
    if inspected.returncode == 113:
        return "stopped", None
    if inspected.returncode != 0:
        raise RuntimeError("AGENT_PAPER_SERVICE_STATUS_UNAVAILABLE")
    try:
        output = inspected.stdout.decode("utf-8")
    except UnicodeDecodeError:
        raise RuntimeError("AGENT_PAPER_SERVICE_OWNER_MISMATCH") from None
    arguments = list(re.finditer(r"^(\t*)arguments = \{\n", output, re.MULTILINE))
    working_directories = re.findall(r"^\t*working directory = ([^\n]*)$", output, re.MULTILINE)
    if len(arguments) != 1 or len(working_directories) != 1 or "\r" in output:
        raise RuntimeError("AGENT_PAPER_SERVICE_OWNER_MISMATCH")
    indent = arguments[0].group(1)
    argument_prefix = indent + "\t"
    registered = []
    for line in output[arguments[0].end() :].split("\n"):
        if line == indent + "}":
            break
        if not line.startswith(argument_prefix):
            raise RuntimeError("AGENT_PAPER_SERVICE_OWNER_MISMATCH")
        registered.append(line[len(argument_prefix) :])
    else:
        raise RuntimeError("AGENT_PAPER_SERVICE_OWNER_MISMATCH")
    expected = expected_arguments or _program_arguments(root, env_file, project)
    current = working_directories[0] == _service_working_directory() and registered == expected
    legacy_arguments = len(registered) == 3 and registered[1:] == expected[1:3]
    legacy = (
        allow_legacy
        and working_directories[0] == str(root)
        and (registered == expected or legacy_arguments)
    )
    if not current and not legacy:
        raise RuntimeError("AGENT_PAPER_SERVICE_OWNER_MISMATCH")
    match = re.search(r"^\s*last exit code = (\d+)(?::|$)", output, re.MULTILINE)
    last_exit_code = int(match.group(1)) if match is not None else None
    state_match = re.search(r"^\s*state = ([^\n]+)$", output, re.MULTILINE)
    raw_state = state_match.group(1).strip() if state_match else None
    has_pid = re.search(r"^\s*pid = [1-9][0-9]*\s*$", output, re.MULTILINE)
    if raw_state == "running" or has_pid:
        state = "running"
    elif raw_state in {"inactive", "not running", "exited"}:
        state = "inactive"
    else:
        raise RuntimeError("AGENT_PAPER_SERVICE_STATUS_UNAVAILABLE")
    return state, last_exit_code


def _status(root: Path, env_file: Path, project: str) -> int:
    result: dict[str, object] = {}
    if _has_recovery(root):
        try:
            result["recovery"] = _recovery_module().summary(root)
        except (OSError, ValueError, KeyError, TypeError):
            result["recovery"] = {"desired": "unknown", "reason": "STATE_UNAVAILABLE"}
            result["error_code"] = "AGENT_PAPER_RECOVERY_STATE_INVALID"
    launchctl = shutil.which("launchctl")
    if launchctl is None:
        result["error_code"] = "AGENT_PAPER_SERVICE_RUNTIME_MISSING"
    else:
        try:
            status, last_exit_code = _launchctl_inspection(
                launchctl, root, env_file, project, allow_legacy=True
            )
            result.update(label=LABEL, status=status)
            if last_exit_code == 75:
                result["error_code"] = "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"
        except RuntimeError as error:
            result["error_code"] = str(error)
    _emit(result)
    return 1 if "error_code" in result else 0


def _finish_requested_stop(
    root: Path, env_file: Path, project: str, launchctl: str, attempt_id: str
) -> None:
    """Finish a late clean exit under the existing service lock, without a signal."""
    service = sys.modules[__name__]
    recovery = _recovery_module()
    unconfirmed = "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"

    def witness():
        state = recovery.read(root)
        if state is None:
            raise ValueError(unconfirmed)
        recovery.bound(service, root, env_file, project, state)
        owner = state.get("instance")
        active = state.get("active_attempt")
        if (
            project != "nexus-fosun-live"
            or state["desired"] != "disabled"
            or state.get("stopped_confirmed") is not False
            or any(
                state.get(key) is not None
                for key in ("attempt", "rejected_start", "unconfirmed_exit", "exit_reconciliation")
            )
            or not isinstance(active, dict)
            or active["id"] != attempt_id
            or state["attempts"][-1:] != [active]
            or active.get("runtime_mode") not in {"monitor_only", "research_only"}
            or active["generation"] == state["generation"]
            or active.get("revision") != state["revision"]
            or active["boot"] != state["boot"]
            or state["boot"] != recovery.boot_id()
            or owner is None
            or recovery.process(owner["pid"]) is not None
        ):
            raise ValueError(unconfirmed)
        source = recovery.activation_receipt(root, state, active, include_file_identity=True)
        if source is None:
            raise ValueError(unconfirmed)
        receipt, identity = source
        if (
            receipt.get("phase") != "exited"
            or receipt.get("reason") != "stop_requested"
            or type(receipt.get("pid")) is not int
            or receipt["pid"] != owner["pid"]
            or receipt.get("process_started") != owner["started"]
        ):
            raise ValueError(unconfirmed)
        return state, receipt, identity

    original = witness()
    if _launchctl_inspection(launchctl, root, env_file, project) != ("inactive", 0):
        raise ValueError(unconfirmed)
    if witness() != original:
        raise ValueError(unconfirmed)
    # Use the ordinary stop writer only after both reads agree. Never rewrite
    # the original activation receipt or rotate the disabled generation.
    recovery.record_stop(service, root, observed_clean_exit=True)
    saved = recovery.read(root)
    if saved is None or recovery.clean_monitor_stop(root, saved) is None:
        raise ValueError(unconfirmed)
    if _launchctl_inspection(launchctl, root, env_file, project) != ("inactive", 0):
        raise ValueError(unconfirmed)


def _research_stop_source(root: Path, env_file: Path, project: str) -> tuple:
    """Re-read the live owner and immutable activation before any stop mutation."""
    blocked = "AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED"
    if project != "nexus-fosun-live" or not _has_recovery(root) or env_file.is_symlink():
        raise ValueError(blocked)
    service = sys.modules[__name__]
    recovery = _recovery_module()
    state = recovery.read(root)
    if not isinstance(state, dict):
        raise ValueError(blocked)
    recovery.bound(service, root, env_file, project, state)
    active, now = state.get("active_attempt"), time.time()
    if (
        state["desired"] != "enabled"
        or not isinstance(active, dict)
        or active["runtime_mode"] not in {"monitor_only", "research_only"}
        or (
            active["runtime_mode"] == "research_only"
            and (
                state.get("sdk_astra_config_hash") == state["config_hash"]
                or active.get("split_recovery_digest") is not None
            )
        )
        or state["attempts"][-1:] != [active]
        or active["boot"] != state["boot"]
        or state["boot"] != recovery.boot_id()
        or active["revision"] != state["revision"]
        or active["generation"] != state["generation"]
        or any(
            state.get(k) is not None
            for k in (
                "attempt",
                "exit_reconciliation",
                "unconfirmed_exit",
                "rejected_start",
                "research_profile_transition",
            )
        )
        or now < max(state["checked_at"], recovery.next_allowed_start(state))
    ):
        raise ValueError(blocked)
    heartbeat = recovery.healthy(service, root, env_file)
    receipt, stamp = recovery.activation_receipt(root, state, active, include_file_identity=True)
    owner = recovery.identity(service, root, env_file, project)
    if (
        not heartbeat
        or heartbeat["dispatch_ready"] is not (active["runtime_mode"] == "research_only")
        or (
            active["runtime_mode"] == "monitor_only"
            and (
                heartbeat["dispatch_reason"] != "RESEARCH_SETTLEMENT_HOLD"
                or heartbeat["intake_hold_current"] is not True
                or heartbeat["intake_hold_attempt_id"] != active["id"]
            )
        )
        or (
            active["runtime_mode"] == "research_only"
            and (
                heartbeat["research_only_attempt_id"] != active["id"]
                or heartbeat["notifications_allowed"] is not False
                or heartbeat.get("intake_hold_current") is not None
            )
        )
        or heartbeat["migration_head"] != state["schema"]
        or owner != state["instance"]
        or receipt["phase"] != "activated"
        or receipt["reason"] != "READY"
        or receipt["pid"] != owner["pid"]
        or receipt["process_started"] != owner["started"]
    ):
        raise ValueError(blocked)
    return state, receipt, stamp


def _unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("AGENT_PAPER_RECOVERY_INSPECTION_FAILED")
    return fields


def _check_before_research_stop(root: Path, env_file: Path, project: str) -> dict | None:
    # Must run under the same control lock, before disabling recovery or signalling.
    rejection = {"error_code": "AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED"}
    try:
        owner = _research_stop_source(root, env_file, project)
        before = hashlib.sha256(env_file.read_bytes()).hexdigest()
        result = subprocess.run(
            [
                _runtime_executable(),
                str(root / ".venv/bin/nexus-engine-agent-paper-loop"),
                "--service-research-process-check",
                *_engine_arguments(root, env_file),
            ],
            cwd=root,
            env=_engine_environment(root),
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        report = json.loads(result.stdout, object_pairs_hook=_unique_fields)
        if (
            result.returncode == 0
            and isinstance(report, dict)
            and report
            == {
                "status": "processes_checked",
                "execution_locked": True,
                "external_requests": 0,
                "checked_config_hash": before,
            }
            and report["execution_locked"] is True
            and type(report["external_requests"]) is int
            and _research_stop_source(root, env_file, project) == owner
            and not env_file.is_symlink()
            and hashlib.sha256(env_file.read_bytes()).hexdigest()
            == before
            == owner[0]["config_hash"]
        ):
            return owner[0]
        if (
            isinstance(report, dict)
            and report.get("diagnostic_code") in _recovery_module().PROCESS_CODES
        ):
            rejection["diagnostic_code"] = report["diagnostic_code"]
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError):
        pass
    _emit(rejection)
    return None


def _stop(
    root: Path,
    env_file: Path,
    project: str,
    *,
    acknowledge: bool = False,
    finish_attempt_id: str | None = None,
    research_source: dict | None = None,
) -> int:
    finishing = finish_attempt_id is not None
    if research_source is None and not finishing and _has_recovery(root):
        recovery = _recovery_module()
        if acknowledge and _reconciliation_module().held_source(recovery.read(root)):
            _emit({"error_code": "AGENT_PAPER_SERVICE_ACKNOWLEDGEMENT_INVALID"})
            return 1
        recovery.disable(root)
    launchctl = shutil.which("launchctl")
    if launchctl is None:
        _emit({"error_code": "AGENT_PAPER_SERVICE_RUNTIME_MISSING"})
        return 1
    domain_label = f"gui/{os.getuid()}/{LABEL}"
    try:
        state, last_exit_code = _launchctl_inspection(
            launchctl, root, env_file, project, allow_legacy=not (acknowledge or finishing)
        )
    except RuntimeError as error:
        _emit({"error_code": str(error)})
        return 1
    if research_source is not None and (
        finishing
        or acknowledge
        or state != "running"
        or _recovery_module().read(root) != research_source
    ):
        _emit({"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"})
        return 1
    if finishing and (acknowledge or (state, last_exit_code) != ("inactive", 0)):
        _emit({"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"})
        return 1
    if acknowledge and (state != "inactive" or last_exit_code == 0):
        _emit({"error_code": "AGENT_PAPER_SERVICE_ACKNOWLEDGEMENT_INVALID"})
        return 1
    if last_exit_code == 75 and not acknowledge:
        managed = _recovery_module().read(root) if _has_recovery(root) else None
        if (
            state != "inactive"
            or managed is None
            or not _reconciliation_module().held_source(managed)
            or not isinstance(managed.get("exit_reconciliation"), dict)
        ):
            _emit({"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"})
            return 1
    if state == "running":
        # Retire only after the stop has been requested. If inspection failed
        # before this point the existing host still needs its generation.
        try:
            interrupted = subprocess.run(
                [launchctl, "kill", "SIGINT", domain_label],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            if interrupted.returncode != 0:
                _emit({"error_code": "AGENT_PAPER_SERVICE_STOP_FAILED"})
                return 1
            for _ in range(50):
                # Inspect after every wait, including the last 200 ms of the same budget.
                time.sleep(0.2)
                try:
                    state, last_exit_code = _launchctl_inspection(
                        launchctl, root, env_file, project, allow_legacy=True
                    )
                except RuntimeError as error:
                    code = (
                        str(error)
                        if str(error) == "AGENT_PAPER_SERVICE_OWNER_MISMATCH"
                        else ("AGENT_PAPER_SERVICE_STOP_UNCONFIRMED")
                    )
                    _emit({"error_code": code})
                    return 1
                if state != "running" and not (state == "inactive" and last_exit_code is None):
                    break
            if (
                state == "running"
                or last_exit_code == 75
                or (research_source is not None and (state, last_exit_code) != ("inactive", 0))
            ):
                _emit({"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"})
                return 1
            if research_source is not None:
                recovery = _recovery_module()
                recovery.bound(sys.modules[__name__], root, env_file, project, research_source)
                recovery.record_stop(
                    sys.modules[__name__],
                    root,
                    observed_clean_exit=True,
                    research_source=research_source,
                )
        finally:
            if research_source is not None:
                recovery = _recovery_module()
                if recovery.read(root) == research_source:
                    recovery.disable(root)
    reconciled = False
    if research_source is None and not finishing and not acknowledge and _has_recovery(root):
        recovery = _recovery_module()
        managed = recovery.read(root)
        if managed.get("exit_reconciliation") is not None and (
            (state == "inactive" and last_exit_code not in {None, 0})
            or (state == "stopped" and managed["exit_reconciliation"].get("retirement_requested"))
        ):
            reconciled = _reconciliation_module().authorize_retirement(
                sys.modules[__name__], recovery, root, env_file, project, state, last_exit_code
            )
    if (
        not acknowledge
        and not reconciled
        and state != "stopped"
        and (state != "inactive" or last_exit_code != 0)
    ):
        _emit({"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"})
        return 1
    if finish_attempt_id is not None:
        _finish_requested_stop(root, env_file, project, launchctl, finish_attempt_id)
    elif research_source is None and not acknowledge and not reconciled and _has_recovery(root):
        _recovery_module().record_stop(
            sys.modules[__name__],
            root,
            observed_clean_exit=state == "inactive" and last_exit_code == 0,
        )
    if state != "stopped":
        removed = subprocess.run(
            [launchctl, "bootout", domain_label],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if removed.returncode != 0:
            _emit({"error_code": "AGENT_PAPER_SERVICE_STOP_FAILED"})
            return 1
    if (finishing or research_source is not None) and _launchctl_inspection(
        launchctl, root, env_file, project
    ) != ("stopped", None):
        _emit({"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"})
        return 1
    if reconciled:
        _reconciliation_module().confirm_retirement(
            sys.modules[__name__], _recovery_module(), root, env_file, project
        )
    if not acknowledge:
        (root / ".secrets/nexus-agent-paper/service.plist").unlink(missing_ok=True)
    _emit({"label": LABEL, "status": "stopped"})
    return 0


def _relay_recovery_rejection(result: subprocess.CompletedProcess[str]) -> None:
    """Keep the first fixed diagnostic separate from evidence and CLI stdout."""
    if not result.returncode or not result.stderr:
        return
    try:
        reply = json.loads(result.stdout)
        if reply.get("status") != "blocked" or reply.get("blocking_codes") != [
            "AGENT_PAPER_EXIT_RECONCILIATION_BUSINESS_BLOCKED"
        ]:
            return
        recovery = _recovery_module()
        for line in result.stderr.splitlines():
            if len(line) > 4096:
                continue
            try:
                item = json.loads(line)
            except (ValueError, RecursionError):
                continue
            if (
                not isinstance(item, dict)
                or item.get("event") != "agent_paper.recovery_check_rejected"
            ):
                continue
            stage, code = item.get("stage"), item.get("safe_code")
            if stage not in recovery._READINESS_STAGES | {"sdk_subscription"} or code not in (
                recovery._READINESS_DETAIL_CODES
                | {
                    "ASTRA_SUBSCRIPTION_UNCONFIRMED",
                    "ASTRA_NO_RELOAD_UNCONFIRMED",
                    "ROUTINE_BUDGET_SCOPE_INVALID",
                    "ROUTINE_BUDGET_MODEL_CHANGED",
                    "SEC_CAPTURE_CLOSE_BLOCKED",
                }
            ):
                return
            checks = []
            for frame in item.get("checks", [])[:8]:
                if not isinstance(frame, dict):
                    continue
                module, function, number = (
                    frame.get("module"),
                    frame.get("function"),
                    frame.get("line"),
                )
                if (
                    (module, function)
                    in (
                        ("agent_paper_recovery.py", "inspect_recovery_readiness"),
                        ("split_idle.py", "require_idle_split"),
                        ("split_held_observed.py", "verify_tables"),
                        ("split_held_observed.py", "_verify_appended"),
                    )
                    and type(number) is int
                    and 0 < number <= 100_000
                ):
                    checks.append({"module": module, "function": function, "line": number})
            print(
                json.dumps(
                    {"event": item["event"], "stage": stage, "safe_code": code, "checks": checks}
                ),
                file=sys.stderr,
            )
            return
    except Exception:
        # Unusable diagnostics must never replace the engine's status or trigger a retry.
        return


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "action",
        choices=(
            "start",
            "status",
            "stop",
            "run",
            "enable-recovery",
            "disable-recovery",
            "maintenance",
            "recover",
            "reconcile-exit",
        ),
    )
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--project-name", required=True)
    parser.add_argument("--acknowledge-unconfirmed", action="store_true")
    parser.add_argument("--finish-stop-attempt-id")
    parser.add_argument("--resume-research-only", action="store_true")
    parser.add_argument("--for-research", action="store_true")
    parser.add_argument("--check-only", action="store_true")
    parser.add_argument("--target-model-config-id")
    parser.add_argument("--record-original-nvda-proof")
    parser.add_argument("--monitor-research-exit-attempt-id")
    parser.add_argument("--quiesce-sec-capture-id")
    args = parser.parse_args(argv)
    if (
        (
            (args.check_only or args.target_model_config_id is not None)
            and args.action != "reconcile-exit"
        )
        or (
            args.finish_stop_attempt_id is not None
            and (args.action != "stop" or args.acknowledge_unconfirmed)
        )
        or (args.acknowledge_unconfirmed and args.action != "stop")
        or (args.resume_research_only and args.action != "start")
        or (
            args.for_research
            and (
                args.action != "stop"
                or args.acknowledge_unconfirmed
                or args.finish_stop_attempt_id is not None
            )
        )
        or (
            args.quiesce_sec_capture_id is not None
            and args.monitor_research_exit_attempt_id is None
        )
        or (
            args.monitor_research_exit_attempt_id is not None
            and (
                args.action != "reconcile-exit"
                or args.target_model_config_id is not None
                or args.record_original_nvda_proof is not None
            )
        )
        or (
            args.record_original_nvda_proof is not None
            and (
                args.action != "reconcile-exit"
                or args.check_only
                or args.target_model_config_id is not None
            )
        )
    ):
        _emit({"error_code": "AGENT_PAPER_SERVICE_ACTION_INVALID"})
        return 2
    try:
        root, env_file = _validate_config(args.repo_root, args.env_file, args.project_name)
    except ValueError as error:
        _emit({"error_code": str(error)})
        return 1
    except OSError:
        _emit({"error_code": "LOCAL_ENV_UNSAFE"})
        return 1
    if args.action == "reconcile-exit":
        # The engine owns both locks continuously through evidence publication.
        try:
            result = subprocess.run(
                [
                    _runtime_executable(),
                    str(root / ".venv/bin/nexus-engine-agent-paper-loop"),
                    "--service-exit-reconciliation",
                    "check" if args.check_only else "apply",
                    "--service-project-name",
                    args.project_name,
                    *_engine_arguments(root, env_file),
                    *(
                        ["--record-original-nvda-proof", args.record_original_nvda_proof]
                        if args.record_original_nvda_proof is not None
                        else []
                    ),
                    *(
                        ["--target-model-config-id", args.target_model_config_id]
                        if args.target_model_config_id is not None
                        else []
                    ),
                    *(
                        [
                            "--monitor-research-exit-attempt-id",
                            args.monitor_research_exit_attempt_id,
                        ]
                        if args.monitor_research_exit_attempt_id is not None
                        else []
                    ),
                    *(
                        ["--quiesce-sec-capture-id", args.quiesce_sec_capture_id]
                        if args.quiesce_sec_capture_id is not None
                        else []
                    ),
                ],
                cwd=root,
                env=_engine_environment(root),
                timeout=120 if args.monitor_research_exit_attempt_id is not None else 45,
                capture_output=True,
                text=True,
                check=False,
            )
        except subprocess.TimeoutExpired:
            # Publication may have committed before observation timed out. Never retry.
            _emit(
                {
                    "status": "result_unknown",
                    "error_code": "AGENT_PAPER_EXIT_RECONCILIATION_TIMEOUT",
                    "execution_locked": True,
                }
            )
            return 1
        except OSError:
            _emit(
                {
                    "status": "blocked",
                    "error_code": "AGENT_PAPER_EXIT_RECONCILIATION_UNAVAILABLE",
                    "execution_locked": True,
                }
            )
            return 1
        _relay_recovery_rejection(result)
        print(result.stdout, end="")
        return result.returncode
    if args.action in {"enable-recovery", "disable-recovery", "maintenance", "recover"}:
        try:
            with _service_control_lock():
                recovery = _recovery_module()
                if args.action == "enable-recovery":
                    return recovery.enable(sys.modules[__name__], root, env_file, args.project_name)
                if args.action == "recover":
                    return recovery.recover(
                        sys.modules[__name__], root, env_file, args.project_name
                    )
                if args.action == "maintenance":
                    recovery.maintenance(sys.modules[__name__], root, env_file, args.project_name)
                else:
                    recovery.disable(root)
                _emit({"status": "disabled", "label": recovery.LABEL})
                return 0
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            code = str(error)
            if re.fullmatch(r"AGENT_PAPER_[A-Z_]+", code) is None:
                code = "AGENT_PAPER_RECOVERY_INSPECTION_FAILED"
            _emit({"error_code": code})
            return 1
    if args.action == "start":
        try:
            # Ordinary stack start has a 60s outer limit. Explicit research uses
            # the existing research inspection window after launch.
            deadline = time.monotonic() + 55
            with _service_control_lock():
                if _has_recovery(root):
                    result = _start_managed(
                        root,
                        env_file,
                        args.project_name,
                        **({"research_only": True} if args.resume_research_only else {}),
                    )
                elif args.resume_research_only:
                    raise ValueError("AGENT_PAPER_RECOVERY_EXIT_UNCONFIRMED")
                else:
                    return _start(root, env_file, args.project_name)
            if isinstance(result, int):
                return result
            if args.resume_research_only:
                deadline = time.monotonic() + 45
            return _confirm_start(root, env_file, args.project_name, result, deadline)
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            code = str(error)
            _emit(
                {
                    "error_code": code
                    if re.fullmatch(r"AGENT_PAPER_[A-Z_]+", code)
                    else "AGENT_PAPER_RECOVERY_INSPECTION_FAILED"
                }
            )
            return 1
    if args.action == "run":
        try:
            return _run(root, env_file)
        except (OSError, ValueError, RuntimeError):
            _emit({"error_code": "AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"})
            return 1
    if args.action == "status":
        return _status(root, env_file, args.project_name)
    try:
        with _service_control_lock():
            if args.for_research:
                source = _check_before_research_stop(root, env_file, args.project_name)
                if source is None:
                    return 1
                return _stop(root, env_file, args.project_name, research_source=source)
            return _stop(
                root,
                env_file,
                args.project_name,
                acknowledge=args.acknowledge_unconfirmed,
                finish_attempt_id=args.finish_stop_attempt_id,
            )
    except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
        code = str(error)
        _emit(
            {
                "error_code": code
                if re.fullmatch(r"AGENT_PAPER_[A-Z_]+", code)
                else "AGENT_PAPER_RECOVERY_STATE_INVALID"
            }
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
