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
from nexus.ops.heartbeat_diagnostics import ActivationStep, activation_step
from nexus.paper.host_probe_state import MonitorReplacement
from nexus.paper.manual_entry import manual_host_scope
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.settings import AgentRuntimeMode, EngineSettings

_BLOCKED = "AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"


def _process_check_fields(error: Exception, *, bark: bool) -> dict[str, str]:
    """No exception text, subprocess arguments, identities or command output."""
    from nexus.paper.history_seal import ResearchProcessDiagnosticError

    if not bark and type(error) is ResearchProcessDiagnosticError:
        fields = ResearchProcessDiagnosticError.safe_diagnostics(error)
        if fields:
            return fields
    fields = {
        "diagnostic_stage": "bark" if bark else "research_processes",
        "diagnostic_code": "BARK_DISABLED_UNCONFIRMED"
        if bark
        else "PROCESS_QUIESCENCE_UNCONFIRMED",
    }
    if isinstance(error, subprocess.TimeoutExpired | TimeoutError):
        fields["diagnostic_issue"] = "timeout"
    elif isinstance(error, subprocess.CalledProcessError):
        fields["diagnostic_issue"] = "nonzero_exit"
    elif isinstance(error, subprocess.SubprocessError):
        fields["diagnostic_issue"] = "command_error"
    if bark and isinstance(error, subprocess.TimeoutExpired | subprocess.CalledProcessError):
        command = error.cmd
        if type(command) is list and len(command) > 1 and type(command[1]) is str:
            if command[1] == "ps":
                fields["diagnostic_command"] = "docker_ps"
            elif command[1] == "inspect":
                fields["diagnostic_command"] = "docker_inspect"
    return fields


def _subscription_configured(effective: EngineSettings) -> bool:
    from nexus.agents.astra_sdk_profile import SDK_ASTRA_MODEL

    return (
        effective.agent_runtime_mode is AgentRuntimeMode.CODEX_SDK
        and effective.openai_reasoning_model == effective.openai_extraction_model == SDK_ASTRA_MODEL
        and isinstance(effective.agent_paper_formal_model_config_id, UUID)
    )


def _dispatch_matches(
    effective: EngineSettings, readiness: dict[str, object], *, research_only: bool
) -> bool:
    """The requested runtime, not just a readiness bit, selects exactly one channel."""
    subscription = research_only and effective.agent_runtime_mode is AgentRuntimeMode.CODEX_SDK
    return (
        readiness.get("paid_dispatch_ready") is (research_only and not subscription)
        and readiness.get("subscription_dispatch_ready", False) is subscription
        and (
            not subscription
            or _subscription_configured(effective)
            and readiness.get("subscription_probe") == "account_limits_only"
            and type(readiness.get("external_requests")) is int
            and readiness.get("external_requests") == 1
        )
    )


class _StatusReplaced(ValueError):
    """An opened rolling status was unlinked. Never trust the retired bytes."""

    def __init__(self, replacement: os.stat_result) -> None:
        super().__init__(_BLOCKED)
        self.expected = replacement


def _private_file(info: os.stat_result) -> bool:
    return (
        stat.S_ISREG(info.st_mode)
        and info.st_uid == os.getuid()
        and stat.S_IMODE(info.st_mode) == 0o600
        and info.st_size <= 2_000_000
    )


def _same_status(info: os.stat_result, expected: os.stat_result) -> bool:
    return (
        _private_file(info)
        and info.st_nlink == 1
        and info.st_dev == expected.st_dev
        and info.st_ino == expected.st_ino
        and info.st_size == expected.st_size
        and info.st_mtime_ns == expected.st_mtime_ns
        and info.st_ctime_ns == expected.st_ctime_ns
    )


def _reject_changed_status(old: os.stat_result, new: os.stat_result) -> None:
    # Only the supervisor's rolling status uses os.replace. An unlinked
    # descriptor and a distinct private successor admit one full recheck.
    if (
        _private_file(old)
        and old.st_nlink == 0
        and _private_file(new)
        and new.st_nlink == 1
        and new.st_dev == old.st_dev
        and new.st_ino != old.st_ino
    ):
        raise _StatusReplaced(new)
    raise ValueError(_BLOCKED)


def _read(
    path: Path, *, rolling: bool = False, expected: os.stat_result | None = None
) -> dict[str, Any]:
    flags = os.O_RDONLY | os.O_NOFOLLOW | (os.O_NONBLOCK if rolling else 0)
    with os.fdopen(os.open(path, flags), "r") as stream:
        info = os.fstat(stream.fileno())
        if expected is not None and not _same_status(info, expected):
            raise ValueError(_BLOCKED)
        if rolling and info.st_nlink == 0:
            _reject_changed_status(info, path.lstat())
        if not _private_file(info) or info.st_nlink != 1:
            raise ValueError(_BLOCKED)
        value = json.load(stream)
        if rolling and not _same_status(current := path.lstat(), info):
            if expected is None:
                _reject_changed_status(os.fstat(stream.fileno()), current)
            raise ValueError(_BLOCKED)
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
        self.expected_status: os.stat_result | None = None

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
        self._clean_selector_fixed = False
        self._selected_clean_parent: dict[str, object] | None = None

    def verify_monitor_runtime(self) -> None:
        """Keep the running restricted process bound to its exact managed activation."""
        self._verify_runtime("monitor_only")

    def verify_monitor_synthesis_ancestry(self, *, split_identity: str | None = None) -> None:
        if split_identity is not None:
            from nexus.ops.split_process import digest

            expected = self._checked_clean_stop
            binding = _read(self.directory / f"research-process-{self.attempt_id}.binding")
            if (
                expected is None
                or self.monitor_replacement is None
                or self.monitor_replacement.unpublished_pair is None
                or not expected[1].get("verified_pair_digest")
                or expected[1].get("verified_unpublished_pair")
                != self.monitor_replacement.unpublished_pair
                or digest(binding) != split_identity
                or binding.get("attempt") != self.attempt_id
                or binding.get("generation") != self.generation
                or binding.get("config") != self.loaded_config_hash
                or binding.get("parent") != os.getpid()
                or binding.get("revision") != self.settings.release_revision
                or binding.get("account") != str(self.settings.agent_paper_account_id)
                or self._validate(self.settings) is not None
                or self._checked_clean_stop != expected
            ):
                raise ValueError(_BLOCKED)
            return
        if (
            self.monitor_replacement is not None
            and self.monitor_replacement.clean_synthesis is not None
        ):
            expected = self._checked_clean_stop
            if (
                expected is None
                or self._validate(self.settings) is not None
                or self._checked_clean_stop != expected
            ):
                raise ValueError(_BLOCKED)
            return
        if (
            self._monitor_synthesis_origin is None
            or self._validate(self.settings) != self._monitor_synthesis_origin
        ):
            raise ValueError(_BLOCKED)

    def verify_witnessed_readback(self) -> None:
        """Recheck a committed witnessed heartbeat across the manager's atomic acknowledgement.

        This read cannot grant activation. Pre-commit validation still requires
        a pending attempt, and runtime identity is checked again by the caller.
        """
        from nexus.ops.split_exit_evidence import HELD_OBSERVED, INTERRUPTED

        source = self.monitor_replacement
        expected = self._monitor_synthesis_origin
        if source is not None and source.idle_successor is not None:
            if (
                expected is None
                or len(expected) != 5
                or source.sdk_loss_source(self.settings) is not source
                or self._validate(self.settings, witnessed_readback=True) != expected
            ):
                raise ValueError(_BLOCKED)
            return
        if (
            source is None
            or not source.sdk_research_exit(self.settings)
            or source.idle_split is None
            or source.idle_split.get("contract") not in (HELD_OBSERVED, INTERRUPTED)
            or expected is None
            or len(expected) != 3
        ):
            raise ValueError(_BLOCKED)
        if self._validate(self.settings, witnessed_readback=True) != expected:
            raise ValueError(_BLOCKED)

    def verify_research_runtime(self) -> None:
        self._verify_runtime("research_only")

    def _verify_runtime(self, mode: str) -> None:
        # A local child timeout and a replaced rolling status share the same
        # single recheck budget. Never replay a heartbeat or business request.
        probe = _RuntimeProbe()
        while True:
            try:
                self._verify_runtime_once(mode, probe)
            except (subprocess.TimeoutExpired, _StatusReplaced) as error:
                if isinstance(error, _StatusReplaced):
                    probe.step = "process_status"
                    probe.expected_status = error.expected
                    probe.report(mode, "status_replaced")
                else:
                    probe.report(mode, "dependency_timeout")
                if probe.rechecking or probe.remaining() <= 0:
                    raise
                probe.rechecking = True
                continue
            if probe.rechecking:
                if probe.remaining() <= 0:
                    probe.report(mode, "recheck_late")
                    with activation_step(ActivationStep.RECHECK):
                        raise subprocess.TimeoutExpired(probe.step, 0)
                probe.report(mode, "reverified")
            return

    def _verify_runtime_once(self, mode: str, probe: _RuntimeProbe) -> None:
        from nexus.agents.research_maintenance import require_research_open
        from nexus.ops.split_process import activation_owner

        with activation_step(ActivationStep.MAINTENANCE):
            require_research_open()
        with activation_step(ActivationStep.SERVICE_STATE):
            state = _read(self.directory / "recovery.json")
            attempt = state.get("attempt") or state.get("active_attempt")
            if (
                self.directory.is_symlink()
                or state.get("version") != 1
                or state.get("desired") != "enabled"
                or state.get("root") != str(self.root)
                or state.get("env_file") != str(self.env_file)
                or state.get("generation") != self.generation
                or state.get("schema") != CURRENT_MIGRATION_HEAD
                or state.get("revision") != self.settings.release_revision
                or not isinstance(attempt, dict)
                or attempt.get("id") != self.attempt_id
                or attempt.get("runtime_mode") != mode
                or attempt.get("generation") != self.generation
            ):
                raise ValueError(_BLOCKED)
        with activation_step(ActivationStep.CONFIGURATION):
            if (
                self.env_file.is_symlink()
                or self._monitor_config_hash is None
                or state.get("config_hash") != self._monitor_config_hash
                or hashlib.sha256(self.env_file.read_bytes()).hexdigest()
                != self._monitor_config_hash
            ):
                raise ValueError(_BLOCKED)
        with activation_step(ActivationStep.RECEIPT):
            receipt = _read(self.receipt_path)
            if receipt != self.receipt or receipt.get("phase") != "activated":
                raise ValueError(_BLOCKED)
        with activation_step(ActivationStep.BOOT):
            if attempt.get("boot") != probe.boot():
                raise ValueError(_BLOCKED)
        with activation_step(ActivationStep.PROCESS_OWNER):
            if receipt.get("pid") != activation_owner(expected_status=probe.expected_status):
                raise ValueError(_BLOCKED)
        with activation_step(ActivationStep.REVISION):
            revision = subprocess.check_output(
                ("git", "-C", str(self.root), "rev-parse", "--verify", "HEAD"),
                text=True,
                timeout=probe.timeout("revision"),
            ).strip()
            if revision != self.settings.release_revision:
                raise ValueError(_BLOCKED)
        with activation_step(ActivationStep.CHECKOUT):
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
        if probe.expected_status is not None:
            # The replacement must also survive the remaining identity probes.
            with activation_step(ActivationStep.PROCESS_STATUS):
                status = self.directory / f"research-process-{self.attempt_id}.json"
                if not _same_status(status.lstat(), probe.expected_status):
                    raise ValueError(_BLOCKED)

    def _validate(
        self,
        effective: EngineSettings,
        *,
        readiness: dict[str, object] | None = None,
        witnessed_readback: bool = False,
    ) -> PublishedMonitorOrigin | None:
        if self.directory.is_symlink() or self.env_file.is_symlink():
            raise ValueError(_BLOCKED)
        value = _read(self.directory / "recovery.json")
        config_hash = hashlib.sha256(self.env_file.read_bytes()).hexdigest()
        attempt = value.get("attempt")
        archived = witnessed_readback and attempt is None
        if archived:
            if readiness is not None or value.get("exit_reconciliation") is not None:
                raise ValueError(_BLOCKED)
            attempt = value.get("active_attempt")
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
        pending_parent = attempt.get("clean_synthesis_parent")
        if pending_parent is not None:
            from nexus.paper.clean_synthesis import clean_payload_fields

            clean_payload_fields(pending_parent, attempt.get("clean_monitor_stop"))
        if self._clean_selector_fixed and pending_parent != self._selected_clean_parent:
            raise ValueError(_BLOCKED)
        self._checked_clean_stop = None
        clean_stop = attempt.get("clean_monitor_stop")
        seal = attempt.get("clean_monitor_seal")
        self._research_only = attempt.get("runtime_mode") == "research_only"
        if self._research_only and (clean_stop is None or seal is None):
            raise ValueError(_BLOCKED)
        if _subscription_configured(effective):
            if attempt.get("runtime_mode") not in {"research_only", "monitor_only"}:
                raise ValueError(_BLOCKED)
            if self._research_only and value.get("sdk_astra_config_hash") != config_hash:
                staged = value.get("research_profile_transition")
                if (
                    not isinstance(staged, dict)
                    or staged.get("sdk_astra") is not True
                    or staged.get("subscription") is not True
                    or staged.get("target") != config_hash
                    or staged.get("stop") != clean_stop
                ):
                    raise ValueError(_BLOCKED)
        if seal is not None and (
            clean_stop is None
            or not isinstance(seal, str)
            or re.fullmatch(r"[0-9a-f]{64}", seal) is None
        ):
            raise ValueError(_BLOCKED)
        if "split_recovery_digest" in attempt and (
            not self._research_only
            or not _subscription_configured(effective)
            or not re.fullmatch("[0-9a-f]{64}", str(attempt["split_recovery_digest"]))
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
                or evidence[1].get("verified_pair_digest") != attempt.get("split_recovery_digest")
                or ("verified_unpublished_pair" in evidence[1])
                != ("split_recovery_digest" in attempt)
                or not isinstance(hold, str)
            ):
                raise ValueError(_BLOCKED)
            lineage = evidence[1].get("verified_clean_synthesis")
            expected_parent = lineage.get("next_parent") if isinstance(lineage, dict) else None
            if (
                attempt.get("clean_synthesis_parent") is not None
                and attempt.get("clean_synthesis_parent") != expected_parent
            ):
                raise ValueError(_BLOCKED)
            self._checked_clean_stop = (*evidence, hold, seal)
        if readiness is not None:
            mode = attempt.get("runtime_mode")
            if mode not in (None, "monitor_only", "research_only") or readiness.get("status") != (
                mode or "ready"
            ):
                raise ValueError(_BLOCKED)
            if mode in {"monitor_only", "research_only"}:
                if not _dispatch_matches(effective, readiness, research_only=self._research_only):
                    raise ValueError(_BLOCKED)
                self._monitor_config_hash = config_hash
            elif readiness.get("subscription_dispatch_ready", False) is not False:
                raise ValueError(_BLOCKED)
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
            if archived:
                if attempt.get("runtime_mode") != "monitor_only":
                    raise ValueError(_BLOCKED)
                if (
                    self.monitor_replacement is not None
                    and self.monitor_replacement.idle_successor is not None
                ):
                    return cast(
                        "PublishedMonitorOrigin",
                        helper.archived_idle_successor_origin(
                            self.root, value, attempt, manual_host_scope(effective)
                        ),
                    )
                parent = helper.sdk_monitor_source(self.root, value, attempt)["verified_sdk_parent"]
                if parent["scope"] != manual_host_scope(effective):
                    raise ValueError(_BLOCKED)
                return (
                    {**parent["attempt"], "verified_exit_hash": parent["exit_hash"]},
                    parent["origin"],
                    parent["exited"],
                )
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
            stage: str,
            code: str,
            since: int,
            details: dict[str, object] | None = None,
            *,
            process_check: dict[str, str] | None = None,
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
            if process_check is not None:
                diagnostic["process_check"] = process_check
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

            def process_check(
                stage: Literal["process_before_check", "process_after_check"], *, bark: bool
            ) -> None:
                started = monotonic_ns()
                try:
                    if bark:
                        require_research_bark_disabled(self.env_file)
                        bark = False
                    require_process_quiet()
                except (OSError, RuntimeError, ValueError) as error:
                    reject(
                        stage,
                        "PROCESS_QUIESCENCE_UNCONFIRMED",
                        started,
                        process_check=_process_check_fields(error, bark=bark),
                    )
                    raise ValueError(_BLOCKED) from None
                except (subprocess.SubprocessError, KeyError, TypeError, AttributeError) as error:
                    # Keep the existing checking receipt. An unconfirmed command
                    # or malformed result cannot become an activation rejection.
                    try:
                        print(
                            json.dumps(
                                {
                                    "event": "agent_paper_activation_check_unconfirmed",
                                    "failed_stage": stage,
                                    "process_check": _process_check_fields(error, bark=bark),
                                },
                                sort_keys=True,
                            ),
                            file=sys.stderr,
                            flush=True,
                        )
                    except Exception:
                        pass
                    raise

            process_check("process_before_check", bark=research_only or restricted_synthesis)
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
                subscription = research_only and (
                    effective.agent_runtime_mode is AgentRuntimeMode.CODEX_SDK
                )
                if subscription:
                    if not _subscription_configured(effective):
                        raise ValueError(_BLOCKED)
                    from nexus.ops.astra_subscription import refresh_subscription

                    try:
                        await refresh_subscription(effective)
                    except (OSError, RuntimeError, ValueError):
                        reject(
                            "subscription_probe", "AGENT_PAPER_RECOVERY_UNAVAILABLE", check_started
                        )
                        raise ValueError(_BLOCKED) from None
                result = await inspect_recovery_readiness(
                    effective,
                    sealed_monitor=replacement,
                    **({"research_only": True} if research_only else {}),
                )
                if subscription:
                    if (
                        type(result.get("external_requests")) is not int
                        or result.get("external_requests") != 0
                        or "subscription_probe" in result
                    ):
                        raise ValueError(_BLOCKED)
                    result = {
                        **result,
                        "external_requests": 1,
                        "subscription_probe": "account_limits_only",
                    }
            else:
                result = await inspect_recovery_readiness(effective)
            expected_parent = (
                replacement.clean_synthesis.source["next_parent"]
                if replacement is not None and replacement.clean_synthesis is not None
                else None
            )
            restricted_clean = expected_parent is not None
            if expected_parent is not None and not isinstance(expected_parent, dict):
                raise ValueError(_BLOCKED)
            if (
                _read(self.directory / "recovery.json")["attempt"].get("clean_synthesis_parent")
                != expected_parent
            ):
                raise ValueError(_BLOCKED)
            self._selected_clean_parent = (
                dict(expected_parent) if expected_parent is not None else None
            )
            self._clean_selector_fixed = True
            if (
                self._validate(effective) != origin
                or self._checked_clean_stop != clean_stop
                or self._research_only != research_only
            ):
                raise ValueError(_BLOCKED)
            if origin is not None or clean_stop is not None:
                if result.get("status") != (
                    "research_only" if research_only else "monitor_only"
                ) or not _dispatch_matches(effective, result, research_only=research_only):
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
            process_check(
                "process_after_check",
                bark=research_only or restricted_synthesis or restricted_clean,
            )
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
                    if origin is not None and (
                        len(origin) in {4, 5, 6}
                        or "verified_pending_monitor" in origin[0]
                        or len(origin) == 3
                        and replacement is not None
                        and replacement.sdk_research_exit(effective)
                    ):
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
