"""Single-use, generation-bound activation after the host process lock."""

import asyncio
import hashlib
import importlib.util
import json
import os
import re
import stat
import subprocess
import sys
from contextlib import AbstractContextManager
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic_ns
from typing import Any, Literal, cast
from uuid import UUID

from sqlalchemy.exc import DBAPIError, SQLAlchemyError

from nexus.ops.agent_paper_recovery import PublishedMonitorOrigin
from nexus.paper.host_probe_state import MonitorReplacement
from nexus.paper.manual_entry import manual_host_scope
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.settings import EngineSettings

_BLOCKED = "AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"


def _read(path: Path) -> dict[str, Any]:
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "r") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_nlink != 1
            or info.st_size > 2_000_000
        ):
            raise ValueError(_BLOCKED)
        value = json.load(stream)
    if not isinstance(value, dict):
        raise ValueError(_BLOCKED)
    return value


def _service_control_lock(root: Path) -> AbstractContextManager[None]:
    """Share the manager's nonblocking lock only for the activation commit."""
    source = root / "scripts/macos/agent-paper-loop-service.py"
    spec = importlib.util.spec_from_file_location("nexus_activation_service_control", source)
    if spec is None or spec.loader is None:
        raise ValueError(_BLOCKED)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return cast(AbstractContextManager[None], module._service_control_lock())


def _boot_id(timeout: float = 5) -> str:
    return str(
        UUID(
            subprocess.check_output(
                ["sysctl", "-n", "kern.bootsessionuuid"], text=True, timeout=timeout
            ).strip()
        )
    )


class _RuntimeProbe:
    """One local identity proof. Never memoize authority across pulses or dispatches."""

    def __init__(self) -> None:
        self.started = monotonic_ns()
        self.step = "boot"
        self.rechecking = False

    def remaining(self) -> float:
        # Leave time for configuration and heartbeat inside the original 15 s pulse.
        return 12.0 - (monotonic_ns() - self.started) / 1_000_000_000

    def timeout(self, step: str) -> float:
        self.step = step
        if not self.rechecking:
            return 5.0
        left = self.remaining()
        if left <= 0:
            raise subprocess.TimeoutExpired(step, 0)
        return min(5.0, left)

    def boot(self) -> str:
        return _boot_id(self.timeout("boot")) if self.rechecking else _boot_id()

    def report(self, mode: str, event: str) -> None:
        try:
            print(
                json.dumps(
                    {
                        "event": f"agent_paper.activation.{event}",
                        "observed_at": datetime.now(UTC).isoformat(),
                        "mode": mode,
                        "dependency": self.step,
                        "rechecking": self.rechecking,
                        "elapsed_ms": (monotonic_ns() - self.started) // 1_000_000,
                    }
                ),
                file=sys.stderr,
                flush=True,
            )
        except OSError:
            pass


class RecoveryActivation:
    def __init__(
        self,
        settings: EngineSettings,
        *,
        repo_root: Path,
        env_file: Path,
        generation: str,
        attempt_id: str,
        loaded_config_hash: str | None = None,
    ) -> None:
        if str(UUID(generation)) != generation or str(UUID(attempt_id)) != attempt_id:
            raise ValueError(_BLOCKED)
        self.settings = settings
        self.root = repo_root
        self.env_file = env_file
        self.generation = generation
        self.attempt_id = attempt_id
        self.loaded_config_hash = loaded_config_hash
        self.directory = repo_root / ".secrets/nexus-agent-paper"
        self.receipt_path = self.directory / f"recovery-activation-{attempt_id}.json"
        self.receipt: dict[str, object] | None = None
        self._monitor_config_hash: str | None = None
        self._checked_clean_stop: (
            tuple[str, dict[str, object], str, datetime, str, str | None] | None
        ) = None
        self.monitor_replacement: MonitorReplacement | None = None
        self._monitor_synthesis_origin: PublishedMonitorOrigin | None = None
        self._research_only = False

    def verify_monitor_runtime(self) -> None:
        """Keep the running restricted process bound to its exact managed activation."""
        self._verify_runtime("monitor_only")

    def verify_monitor_synthesis_ancestry(self) -> None:
        if (
            self._monitor_synthesis_origin is None
            or self._validate(self.settings) != self._monitor_synthesis_origin
        ):
            raise ValueError(_BLOCKED)

    def verify_research_runtime(self) -> None:
        self._verify_runtime("research_only")

    def _verify_runtime(self, mode: str) -> None:
        # An OS child timeout is indeterminate. Re-read the full proof once,
        # without issuing a heartbeat, scheduling work or replaying a request.
        probe = _RuntimeProbe()
        while True:
            try:
                self._verify_runtime_once(mode, probe)
            except subprocess.TimeoutExpired:
                probe.report(mode, "dependency_timeout")
                if probe.rechecking or probe.remaining() <= 0:
                    raise
                probe.rechecking = True
                continue
            if probe.rechecking:
                if probe.remaining() <= 0:
                    probe.report(mode, "recheck_late")
                    raise subprocess.TimeoutExpired(probe.step, 0)
                probe.report(mode, "reverified")
            return

    def _verify_runtime_once(self, mode: str, probe: _RuntimeProbe) -> None:
        from nexus.agents.research_maintenance import require_research_open

        require_research_open()
        state = _read(self.directory / "recovery.json")
        attempt = state.get("attempt") or state.get("active_attempt")
        receipt = _read(self.receipt_path)
        if (
            self.directory.is_symlink()
            or self.env_file.is_symlink()
            or state.get("version") != 1
            or state.get("desired") != "enabled"
            or state.get("root") != str(self.root)
            or state.get("env_file") != str(self.env_file)
            or state.get("generation") != self.generation
            or state.get("schema") != CURRENT_MIGRATION_HEAD
            or state.get("revision") != self.settings.release_revision
            or self._monitor_config_hash is None
            or state.get("config_hash") != self._monitor_config_hash
            or hashlib.sha256(self.env_file.read_bytes()).hexdigest() != self._monitor_config_hash
            or not isinstance(attempt, dict)
            or attempt.get("id") != self.attempt_id
            or attempt.get("runtime_mode") != mode
            or attempt.get("generation") != self.generation
            or attempt.get("boot") != probe.boot()
            or receipt != self.receipt
            or receipt.get("phase") != "activated"
            or receipt.get("pid") != os.getpid()
            or subprocess.check_output(
                ("git", "-C", str(self.root), "rev-parse", "--verify", "HEAD"),
                text=True,
                timeout=probe.timeout("revision"),
            ).strip()
            != self.settings.release_revision
        ):
            raise ValueError(_BLOCKED)
        checkout = subprocess.run(
            (
                "git",
                "-C",
                str(self.root),
                "diff",
                "--quiet",
                "HEAD",
                "--",
                "engine/src/nexus",
                "scripts/macos/agent-paper-loop-service.py",
                "scripts/macos/agent-paper-recovery.py",
                "scripts/macos/agent-paper-reconciliation.py",
            ),
            capture_output=True,
            timeout=probe.timeout("checkout"),
            check=False,
        )
        if checkout.returncode != 0:
            raise ValueError(_BLOCKED)

    def _validate(
        self, effective: EngineSettings, *, readiness: dict[str, object] | None = None
    ) -> PublishedMonitorOrigin | None:
        if self.directory.is_symlink() or self.env_file.is_symlink():
            raise ValueError(_BLOCKED)
        value = _read(self.directory / "recovery.json")
        config_hash = hashlib.sha256(self.env_file.read_bytes()).hexdigest()
        attempt = value.get("attempt")
        if (
            value.get("version") != 1
            or value.get("desired") != "enabled"
            or value.get("root") != str(self.root)
            or value.get("env_file") != str(self.env_file)
            or value.get("generation") != self.generation
            or value.get("schema") != CURRENT_MIGRATION_HEAD
            or value.get("revision") != effective.release_revision
            or self.settings.release_revision != effective.release_revision
            or value.get("config_hash") != config_hash
            or self.loaded_config_hash is not None
            and self.loaded_config_hash != config_hash
            or not isinstance(attempt, dict)
            or attempt.get("generation") != self.generation
            or attempt.get("id") != self.attempt_id
            or attempt.get("boot") != _boot_id()
            or self.settings.database_url != effective.database_url
            or self.settings.nasdaq_public_proxy_port != effective.nasdaq_public_proxy_port
            or manual_host_scope(self.settings) != manual_host_scope(effective)
        ):
            raise ValueError(_BLOCKED)
        self._checked_clean_stop = None
        clean_stop = attempt.get("clean_monitor_stop")
        seal = attempt.get("clean_monitor_seal")
        self._research_only = attempt.get("runtime_mode") == "research_only"
        if self._research_only and (clean_stop is None or seal is None):
            raise ValueError(_BLOCKED)
        if seal is not None and (
            clean_stop is None
            or not isinstance(seal, str)
            or re.fullmatch(r"[0-9a-f]{64}", seal) is None
        ):
            raise ValueError(_BLOCKED)
        if clean_stop is not None:
            from nexus.ops.managed_exit_reconciliation import read_clean_monitor_stop

            evidence = read_clean_monitor_stop(
                self.root,
                self.env_file,
                pending=attempt,
                same_boot=self._research_only,
                checked_config_hash=config_hash if self._research_only else None,
                profile_settings=effective if self._research_only else None,
            )
            hold = attempt.get("clean_monitor_stop_hold")
            if (
                attempt.get("runtime_mode") not in {"monitor_only", "research_only"}
                or evidence is None
                or evidence[0] != clean_stop
                or not isinstance(hold, str)
            ):
                raise ValueError(_BLOCKED)
            self._checked_clean_stop = (*evidence, hold, seal)
        if readiness is not None:
            mode = attempt.get("runtime_mode")
            if mode not in (None, "monitor_only", "research_only") or readiness.get("status") != (
                mode or "ready"
            ):
                raise ValueError(_BLOCKED)
            if mode == "monitor_only" and readiness.get("paid_dispatch_ready") is not False:
                raise ValueError(_BLOCKED)
            if mode == "research_only" and readiness.get("paid_dispatch_ready") is not True:
                raise ValueError(_BLOCKED)
            if mode in {"monitor_only", "research_only"}:
                self._monitor_config_hash = config_hash
        if (
            attempt.get("exit_reconciliation_sha256") is not None
            or value.get("exit_reconciliation") is not None
        ):
            source = self.root / "scripts/macos/agent-paper-reconciliation.py"
            spec = importlib.util.spec_from_file_location("nexus_activation_reconciliation", source)
            if spec is None or spec.loader is None:
                raise ValueError(_BLOCKED)
            helper = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(helper)
            helper.validate_pending_activation(self.root, value, attempt)
            helper.validate_activation_scope(
                self.root, value, attempt, manual_host_scope(effective), readiness
            )
            origin = helper.monitor_replacement_origin(
                self.root, value, effective.release_revision, attempt=attempt
            )
            return cast("PublishedMonitorOrigin | None", origin)
        return None

    def _save(
        self,
        phase: str,
        reason: str,
        *,
        exit_code: str | None = None,
        diagnostic: dict[str, object] | None = None,
    ) -> None:
        if self.receipt is None:
            raise ValueError(_BLOCKED)
        receipt = {**self.receipt, "phase": phase, "reason": reason}
        if diagnostic is not None:
            receipt.update(diagnostic)
        if exit_code is not None:
            receipt.update(exit_stage="host_loop", exit_code=exit_code)
        # Keep a durable negative witness until every receipt write step has
        # completed. A replace followed by failed directory fsync is unknown,
        # even if a reader can already see the new qualified exit contents.
        pending = self.receipt_path.with_suffix(".write-pending")
        descriptor = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(b"AGENT_PAPER_RECOVERY_EXIT_WRITE_UNCONFIRMED\n")
            stream.flush()
            os.fsync(stream.fileno())
        directory_fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        temporary: Path | None = None
        try:
            with NamedTemporaryFile(
                dir=self.directory, prefix="activation.", delete=False
            ) as stream:
                temporary = Path(stream.name)
                os.fchmod(stream.fileno(), 0o600)
                stream.write((json.dumps(receipt, sort_keys=True) + "\n").encode())
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.receipt_path)
            descriptor = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        # Last fallible operation: no fsync after removing the negative witness.
        # A crash that resurrects it can only block recovery, never authorize it.
        pending.unlink()
        self.receipt = receipt

    async def __call__(
        self, effective: EngineSettings
    ) -> Literal["monitor_only", "research_only"] | None:
        from nexus.ops.agent_paper_recovery import (
            inspect_monitor_replacement,
            inspect_published_monitor_replacement,
            inspect_recovery_readiness,
            require_monitor_replacement_process_quiescence,
            require_recovery_process_quiescence,
            require_research_bark_disabled,
        )
        from nexus.paper.history_seal import require_research_intake_processes_quiescent

        activation_started = monotonic_ns()

        def reject(
            stage: str, code: str, since: int, details: dict[str, object] | None = None
        ) -> None:
            now = monotonic_ns()
            diagnostic: dict[str, object] = {
                "failed_stage": stage,
                "safe_code": code,
                "stage_elapsed_ms": (now - since) // 1_000_000,
                "activation_elapsed_ms": (now - activation_started) // 1_000_000,
            }
            if details is not None:
                for key in ("failed_stage", "safe_code", "stage_elapsed_ms"):
                    if key in details:
                        diagnostic[key] = details[key]
            self._save("rejected", "PRE_ACTIVATION_REJECTED", diagnostic=diagnostic)

        try:
            origin = self._validate(effective)
            clean_stop = self._checked_clean_stop
            research_only = self._research_only
            restricted_synthesis = origin is not None and len(origin) > 2
            require_process_quiet = (
                partial(require_research_intake_processes_quiescent, effective)
                if research_only
                else require_monitor_replacement_process_quiescence
                if origin is not None or clean_stop
                else require_recovery_process_quiescence
            )
            descriptor = os.open(
                self.receipt_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
            )
            self.receipt = {
                "version": 1,
                "attempt_id": self.attempt_id,
                "generation": self.generation,
                "revision": effective.release_revision,
                "boot": _boot_id(),
                "pid": os.getpid(),
                "process_started": subprocess.check_output(
                    ["/bin/ps", "-p", str(os.getpid()), "-o", "lstart="], text=True, timeout=5
                ).strip(),
                "phase": "checking",
            }
            with os.fdopen(descriptor, "w") as stream:
                json.dump(self.receipt, stream)
                stream.flush()
                os.fsync(stream.fileno())
            started = monotonic_ns()
            try:
                if research_only or restricted_synthesis:
                    require_research_bark_disabled(self.env_file)
                require_process_quiet()
            except (OSError, RuntimeError, ValueError):
                reject("process_before_check", "PROCESS_QUIESCENCE_UNCONFIRMED", started)
                raise ValueError(_BLOCKED) from None
            check_started = monotonic_ns()
            replacement = None
            if restricted_synthesis:
                assert origin is not None
                replacement = await inspect_published_monitor_replacement(effective, origin)
                result = await inspect_recovery_readiness(effective, sealed_monitor=replacement)
            elif clean_stop is not None and clean_stop[5] is not None:
                replacement = await inspect_monitor_replacement(
                    effective,
                    clean_stop[1],
                    source_schema=clean_stop[2],
                    exited_at=clean_stop[3],
                    expected=clean_stop[4],
                    clean_stop=clean_stop[0],
                )
                if replacement.sealed_history != clean_stop[5]:
                    raise ValueError(_BLOCKED)
                result = await inspect_recovery_readiness(
                    effective,
                    sealed_monitor=replacement,
                    **({"research_only": True} if research_only else {}),
                )
            else:
                result = await inspect_recovery_readiness(effective)
            if (
                self._validate(effective) != origin
                or self._checked_clean_stop != clean_stop
                or self._research_only != research_only
            ):
                raise ValueError(_BLOCKED)
            if origin is not None or clean_stop is not None:
                if (
                    result.get("status") != ("research_only" if research_only else "monitor_only")
                    or result.get("paid_dispatch_ready") is not research_only
                ):
                    reject("readiness", "AGENT_PAPER_RECOVERY_UNAVAILABLE", check_started, result)
                    raise ValueError(_BLOCKED)
                if origin is not None and replacement is None:
                    replacement = await inspect_published_monitor_replacement(effective, origin)
                elif clean_stop is not None and replacement is None:
                    replacement = await inspect_monitor_replacement(
                        effective,
                        clean_stop[1],
                        source_schema=clean_stop[2],
                        exited_at=clean_stop[3],
                        expected=clean_stop[4],
                    )
            started = monotonic_ns()
            try:
                if research_only or restricted_synthesis:
                    require_research_bark_disabled(self.env_file)
                require_process_quiet()
            except (OSError, RuntimeError, ValueError):
                reject("process_after_check", "PROCESS_QUIESCENCE_UNCONFIRMED", started)
                raise ValueError(_BLOCKED) from None
            if result.get("status") not in {"ready", "monitor_only", "research_only"}:
                reject("readiness", "AGENT_PAPER_RECOVERY_UNAVAILABLE", check_started, result)
                raise ValueError(_BLOCKED)
            stage, started = "control_lock", monotonic_ns()
            try:
                # The engine lifetime lock is already held. Never wait for the
                # manager, which can hold its lock while dispatching this child.
                with _service_control_lock(self.root):
                    stage, started = "identity_recheck", monotonic_ns()
                    if (
                        self._validate(effective, readiness=result) != origin
                        or self._checked_clean_stop != clean_stop
                        or self._research_only != research_only
                    ):
                        raise ValueError(_BLOCKED)
                    stage, started = "activation_receipt", monotonic_ns()
                    self._save("activated", "READY")
                    self.monitor_replacement = replacement
                    if origin is not None and len(origin) in {4, 5, 6}:
                        self._monitor_synthesis_origin = origin
                    stage, started = "control_unlock", monotonic_ns()
            except (OSError, RuntimeError, ValueError) as error:
                code = {
                    "identity_recheck": "ACTIVATION_BINDING_UNCONFIRMED",
                    "activation_receipt": "ACTIVATION_WRITE_UNCONFIRMED",
                }.get(stage, "AGENT_PAPER_SERVICE_CONTROL_LOCK_UNSAFE")
                if stage == "control_lock" and error.args == ("AGENT_PAPER_SERVICE_CONTROL_BUSY",):
                    code = "AGENT_PAPER_SERVICE_CONTROL_BUSY"
                reject(stage, code, started)
                raise ValueError(_BLOCKED) from None
            if research_only:
                return "research_only"
            return "monitor_only" if result.get("status") == "monitor_only" else None
        except (OSError, RuntimeError, ValueError, TypeError, KeyError):
            raise ValueError(_BLOCKED) from None

    def finish_exception(self, error: BaseException) -> None:
        # A rejected/checking activation is not a running host. Preserve its
        # original evidence, and never infer a business result from this exit.
        if self.receipt is None or self.receipt.get("phase") != "activated":
            return
        from nexus.ops.agent_paper_research_only import ResearchHandoffUnpublished

        if self._research_only and isinstance(error, ResearchHandoffUnpublished):
            self._save("rejected", "RESEARCH_HANDOFF_NOT_PUBLISHED", diagnostic=error.diagnostic)
            return
        code = (
            "AGENT_PAPER_LOOP_INTERRUPTED"
            if isinstance(error, KeyboardInterrupt)
            else "AGENT_PAPER_LOOP_CANCELLED"
            if isinstance(error, asyncio.CancelledError)
            else "AGENT_PAPER_LOOP_RESULT_UNKNOWN"
        )
        self._save("exited", "unclassified", exit_code=code)

    def finish_database_error(self, error: SQLAlchemyError) -> None:
        self.finish(
            "database_unavailable"
            if isinstance(error, DBAPIError) and error.connection_invalidated
            else "unclassified"
        )

    def finish(self, reason: str) -> None:
        # Only explicit infrastructure/clean exits are eligible for reinspection.
        allowed = {"stop_requested", "stop_calendar_unavailable", "database_unavailable"}
        self._save("exited", reason if reason in allowed else "unclassified")


def make_recovery_guard(
    settings: EngineSettings,
    *,
    repo_root: Path,
    env_file: Path,
    generation: str,
    attempt_id: str,
    loaded_config_hash: str | None = None,
) -> RecoveryActivation:
    return RecoveryActivation(
        settings,
        repo_root=repo_root,
        env_file=env_file,
        generation=generation,
        attempt_id=attempt_id,
        loaded_config_hash=loaded_config_hash,
    )
