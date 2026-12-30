"""Explicit lifecycle evidence only; never accepts unknown business effects or starts a host."""

import ast
import asyncio
import hashlib
import importlib.util
import os
import re
import stat
import subprocess
import sys
from datetime import UTC, datetime
from io import StringIO
from pathlib import Path
from types import ModuleType
from typing import Any, cast
from uuid import UUID

from dotenv import dotenv_values
from sqlalchemy import text

from nexus.ops import agent_paper_recovery as recovery
from nexus.ops.agent_paper_loop import acquire_agent_paper_lock
from nexus.ops.astra_subscription import sdk_configured
from nexus.ops.price_renewal import require_equivalent_price_renewal
from nexus.paper.manual_entry import manual_host_scope
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.persistence.session import session_factory
from nexus.settings import AgentRuntimeMode, EngineSettings

_PREFIX = "AGENT_PAPER_EXIT_RECONCILIATION_"
_CODES = frozenset(
    _PREFIX + suffix
    for suffix in (
        "UNAVAILABLE",
        "SCOPE_INVALID",
        "BUSINESS_BLOCKED",
        "SCHEMA_MISMATCH",
        "PROCESS_UNCONFIRMED",
        "LOCK_BUSY",
        "PRICE_RENEWAL_INVALID",
    )
)


def _load_service(root: Path) -> ModuleType:
    source = root / "scripts/macos/agent-paper-loop-service.py"
    spec = importlib.util.spec_from_file_location("nexus_managed_exit_service", source)
    if spec is None or spec.loader is None:
        raise ValueError(_PREFIX + "UNAVAILABLE")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def published_monitor_replacement(
    settings: EngineSettings, repo_root: Path, env_file: Path
) -> recovery.PublishedMonitorOrigin | None:
    state_path = repo_root / ".secrets/nexus-agent-paper/recovery.json"
    if not state_path.is_file():
        return None
    service = _load_service(repo_root)
    manager = service._recovery_module()
    helper = service._reconciliation_module()
    state = manager.read(repo_root)
    if state is None or state.get("exit_reconciliation") is None:
        return None
    origin = helper.monitor_replacement_origin(repo_root, state, settings.release_revision)
    if origin is None:
        return None
    project = "nexus-fosun-live"
    status, exit_code = service._launchctl_inspection("launchctl", repo_root, env_file, project)
    if not helper.qualified_exit(
        service,
        manager,
        repo_root,
        env_file,
        project,
        state,
        status,
        exit_code,
        allow_retirement_pending=True,
    ):
        raise ValueError(_PREFIX + "SCOPE_INVALID")
    return cast("recovery.PublishedMonitorOrigin", origin)


def archived_synthesis_maintenance_source(
    repo_root: Path,
    env_file: Path,
) -> tuple[dict[str, object], str, datetime, dict[str, object]] | None:
    """Read a stopped monitor's exact historical synthesis source under the service lock."""
    service = _load_service(repo_root)
    manager = service._recovery_module()
    state = manager.read(repo_root)
    if state is None or not isinstance(attempt := state.get("active_attempt"), dict):
        return None
    if attempt.get("runtime_mode") != "monitor_only":
        return None
    reconciliation = service._reconciliation_module()
    if "exit_reconciliation_sha256" in attempt:
        digest = attempt["exit_reconciliation_sha256"]
        if (
            not isinstance(digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", digest) is None
            or "clean_synthesis_parent" in attempt
        ):
            raise ValueError(_PREFIX + "SCOPE_INVALID")
        ancestry = reconciliation.archived_synthesis_ancestry(repo_root, state, attempt)
    else:
        # A normal clean successor has no new abnormal-exit archive. Reuse its
        # verified chain; the database reader still validates every original edge.
        lineage = reconciliation.clean_synthesis_lineage(repo_root, state, attempt)
        ancestry = {"clean_synthesis": lineage} if lineage is not None else None
    if ancestry is None:
        return None
    if (
        state.get("root") != str(repo_root)
        or state.get("env_file") != str(env_file)
        or state.get("boot") != manager.boot_id()
        or state.get("project") != "nexus-fosun-live"
        or state.get("schema") != CURRENT_MIGRATION_HEAD
        or state.get("config_hash") != hashlib.sha256(env_file.read_bytes()).hexdigest()
        or state.get("desired") not in {"disabled", "maintenance"}
        or (stop := manager.clean_monitor_stop(repo_root, state)) is None
    ):
        raise ValueError(_PREFIX + "SCOPE_INVALID")
    return attempt, stop[0], datetime.fromtimestamp(stop[1] / 1_000_000_000, tz=UTC), ancestry


def _same_config_or_bark_disabled(
    contents: bytes, old_digest: object, *, clean_stopped: bool
) -> bool:
    if hashlib.sha256(contents).hexdigest() == old_digest:
        return True
    assignments = re.findall(rb"(?m)^[ \t]*(?:export[ \t]+)?NEXUS_BARK_ENABLED[ \t]*=", contents)
    if not clean_stopped or len(assignments) != 1:
        return False
    original, count = re.subn(
        rb"(?m)^NEXUS_BARK_ENABLED=false(\r?)$", rb"NEXUS_BARK_ENABLED=true\1", contents
    )
    return count == 1 and hashlib.sha256(original).hexdigest() == old_digest


def _is_first_nasdaq_port_append(contents: bytes, old_digest: object) -> bool:
    from nexus.ops.agent_risk_authority import _nasdaq_proxy

    key = "NEXUS_NASDAQ_PUBLIC_PROXY_PORT"
    suffix = re.search(rb"\nNEXUS_NASDAQ_PUBLIC_PROXY_PORT=([1-9][0-9]{0,4})\n\Z", contents)
    if suffix is None:
        return False
    original = contents[: suffix.start()]
    if hashlib.sha256(original).hexdigest() != old_digest:
        return False
    port = suffix[1].decode("ascii")
    try:
        _nasdaq_proxy(port)
        old_values = dotenv_values(
            stream=StringIO(original.decode(), newline=None), interpolate=False
        )
        new_values = dotenv_values(
            stream=StringIO(contents.decode(), newline=None), interpolate=False
        )
    except ValueError:
        return False
    return key not in old_values and new_values == {**old_values, key: port}


def _split_stop(
    manager: ModuleType,
    root: Path,
    state: dict[str, Any],
    pending: dict[str, object] | None,
    observed: tuple[str, int | None] | None,
    settings: EngineSettings | None,
    checked_hash: str | None,
) -> tuple[tuple[str, int], dict[str, object]] | None:
    """Reconstruct only one clean SDK source followed by the two uncommitted starts."""
    from nexus.ops.monitor_unpublished import validate_pair

    history = state.get("attempts", [])
    n = 4 if pending is not None else 3
    if len(history) < n or history[-n] != state.get("active_attempt"):
        return None
    source, research, monitor = history[-n:][:3]
    if (
        settings is None
        or not sdk_configured(settings)
        or not checked_hash
        or state.get("config_hash") != checked_hash
        or state.get("sdk_astra_config_hash") != checked_hash
        or state.get("schema") != CURRENT_MIGRATION_HEAD
        or any(
            state.get(k) is not None
            for k in (
                "research_profile_transition",
                "exit_reconciliation",
                "unconfirmed_exit",
                "rejected_start",
            )
        )
        or source.get("runtime_mode") != "research_only"
        or research.get("runtime_mode") != "research_only"
        or monitor.get("runtime_mode") != "monitor_only"
        or research.get("revision") != monitor.get("revision")
        or any(item.get("boot") != state["boot"] for item in (source, research, monitor))
        or any(type(item.get("at")) not in (int, float) for item in (research, monitor))
        or any("split_recovery_digest" in row for row in (research, monitor))
    ):
        return None
    if pending is not None and (
        history[-1] != pending
        or pending != state.get("attempt")
        or pending.get("runtime_mode") != "research_only"
        or not re.fullmatch("[0-9a-f]{64}", str(pending.get("split_recovery_digest")))
        or any(
            a.get("split_recovery_digest") == pending["split_recovery_digest"] for a in history[:-1]
        )
    ):
        return None
    result = manager.split_unpublished_stop(root, state, pending=pending, observed=observed)
    if result is None:
        return None
    proof, first, second = result
    if (
        (first, second) != (research, monitor)
        or any(row.get("clean_monitor_stop") != proof[0] for row in (research, monitor))
        or research.get("clean_monitor_stop_hold") != monitor.get("clean_monitor_stop_hold")
        or research.get("clean_monitor_seal") != monitor.get("clean_monitor_seal")
        or not proof[1] / 1_000_000_000
        < research["at"]
        < monitor["at"]
        <= datetime.now(UTC).timestamp()
        or len({row["id"] for row in history[-n:]}) != n
    ):
        return None
    pair = validate_pair(
        tuple(
            (UUID(item["id"]), datetime.fromtimestamp(item["at"], tz=UTC))
            for item in (research, monitor)
        )
    )
    return proof, {
        "verified_unpublished_pair": pair,
        "verified_pair_hold": research["clean_monitor_stop_hold"],
        "verified_pair_seal": research["clean_monitor_seal"],
        "verified_pair_digest": pending["split_recovery_digest"] if pending else None,
    }


def read_clean_monitor_stop(
    repo_root: Path,
    env_file: Path,
    *,
    pending: dict[str, object] | None = None,
    same_boot: bool = False,
    checked_config_hash: str | None = None,
    profile_settings: EngineSettings | None = None,
) -> tuple[str, dict[str, object], str, datetime] | None:
    if not (repo_root / ".secrets/nexus-agent-paper/recovery.json").is_file():
        return None
    if (
        same_boot
        and subprocess.run(
            (
                "git",
                "-C",
                str(repo_root),
                "diff",
                "--quiet",
                "HEAD",
                "--",
                "scripts/macos/agent-paper-loop-service.py",
                "scripts/macos/agent-paper-recovery.py",
            ),
            capture_output=True,
            timeout=5,
            check=False,
        ).returncode
        != 0
    ):
        raise ValueError(_PREFIX + "SCOPE_INVALID")
    service = _load_service(repo_root)
    manager = service._recovery_module()
    state = manager.read(repo_root)
    if (
        state is None
        or state.get("root") != str(repo_root)
        or state.get("env_file") != str(env_file)
        or same_boot
        and state.get("boot") != manager.boot_id()
    ):
        return None
    if any(
        key in (state.get("active_attempt") or {})
        for key in (
            "verified_unpublished_pair",
            "verified_pair_digest",
            "verified_pair_hold",
            "verified_pair_seal",
        )
    ):
        return None
    split = None
    stopped_same_boot = False
    rejected_monitor = None
    rejected_research = None
    if pending is None:
        status, last_exit = service._launchctl_inspection(
            "launchctl", repo_root, env_file, "nexus-fosun-live"
        )
        proof = manager.stopped_monitor_proof(repo_root, state, status, last_exit)
        stopped_same_boot = proof is not None and state.get("boot") == manager.boot_id()
        if proof is None and same_boot:
            split = _split_stop(
                manager,
                repo_root,
                state,
                None,
                (status, last_exit),
                profile_settings,
                checked_config_hash,
            )
            if split is not None:
                proof = split[0]
        if proof is None and not same_boot:
            proof = manager.unpublished_research_stop(repo_root, state, status, last_exit)
            if proof is not None:
                rejected_research = state["attempt"]
            if proof is None:
                proof = manager.unpublished_monitor_stop(repo_root, state, status, last_exit)
                if proof is not None:
                    rejected_monitor = state["attempt"]["id"]
    else:
        if "split_recovery_digest" in pending:
            if not same_boot:
                return None
            split = _split_stop(
                manager, repo_root, state, pending, None, profile_settings, checked_config_hash
            )
            if split is None:
                return None
            proof = split[0]
        else:
            proof = manager.clean_monitor_stop(repo_root, state, pending=pending)
        history = state["attempts"]
        if (
            proof is not None
            and len(history) >= 3
            and history[-3] == state["active_attempt"]
            and history[-1] == pending
            and history[-2].get("runtime_mode") == "monitor_only"
        ):
            if not manager.monitor_attempt_never_published(
                repo_root, state, history[-2], manager.boot_id()
            ):
                return None
            rejected_monitor = history[-2]["id"]
        elif (
            proof is not None
            and len(history) >= 3
            and history[-3] == state["active_attempt"]
            and history[-1] == pending
            and history[-2].get("runtime_mode") == "research_only"
            and pending.get("runtime_mode") == "monitor_only"
        ):
            rejected_research = history[-2]
    if proof is None:
        return None
    contents = env_file.read_bytes()
    source_hash = hashlib.sha256(contents).hexdigest()
    if checked_config_hash is not None and source_hash != checked_config_hash:
        return None
    old_digest = state.get("config_hash")
    attempt = state["active_attempt"]
    staged = state.get("research_profile_transition")
    restored = state.get("rejected_sdk_transition")
    rollback = rejected_research is not None and (
        staged is not None
        or isinstance(restored, dict)
        and restored.get("attempt") == attempt.get("id")
    )
    if rollback and rejected_research is not None:
        if (
            same_boot
            or profile_settings is not None
            or state.get("schema") != CURRENT_MIGRATION_HEAD
            or manager.rejected_sdk_transition(
                repo_root, state, rejected_research, proof, source_hash
            )
            is None
        ):
            return None
        # Forward the rejected identity to the ordinary no-heartbeat/no-publication
        # database check. The old heartbeat is again under the original settings.
        rejected_monitor = rejected_research["id"]
        old_digest = source_hash
        staged = None
    if staged is not None:
        # Failed installation before launch: the operator can restore the exact
        # original source file and resume its sealed monitor without SDK eligibility.
        restored_monitor = (
            isinstance(staged, dict)
            and staged.get("sdk_astra") is True
            and profile_settings is None
            and pending is None
            and not same_boot
            and stopped_same_boot
            and state.get("desired") == "disabled"
            and state.get("schema") == CURRENT_MIGRATION_HEAD
            and source_hash == staged.get("source")
        )
        # The manager has rebound to the target. Reconstruct the original binding
        # on its second inspection and in the child, until the successor is healthy.
        if (
            not isinstance(staged, dict)
            or staged.get("attempt") != attempt.get("id")
            or staged.get("stop") != proof[0]
            or staged.get("target") != old_digest
            or not restored_monitor
            and (profile_settings is None or not same_boot or checked_config_hash is None)
        ):
            return None
        old_digest = staged.get("source")
        if (
            not restored_monitor
            and checked_config_hash != staged["target"]
            and not (
                checked_config_hash == old_digest
                and pending is None
                and stopped_same_boot
                and state.get("desired") == "disabled"
            )
        ):
            return None
    if not _same_config_or_bark_disabled(contents, old_digest, clean_stopped=stopped_same_boot):
        activating = (
            staged is not None
            and pending is not None
            and pending.get("runtime_mode") == "research_only"
            and pending.get("clean_monitor_stop") == proof[0]
            and state.get("desired") == "enabled"
            and state.get("attempt") == pending
        )
        if (
            not same_boot
            or checked_config_hash is None
            or state.get("project") != "nexus-fosun-live"
            or not activating
            and (
                not stopped_same_boot
                or state.get("desired") != "disabled"
                and staged is None
                or state.get("attempt") is not None
            )
            or env_file != repo_root / "infra/.env.local"
            or env_file.resolve() != env_file
        ):
            return None
        identity = env_file.stat(follow_symlinks=False)
        if (
            not stat.S_ISREG(identity.st_mode)
            or stat.S_IMODE(identity.st_mode) != 0o600
            or identity.st_uid != os.getuid()
            or identity.st_nlink != 1
        ):
            return None
        if staged is not None or not _is_first_nasdaq_port_append(contents, old_digest):
            from nexus.ops.research_profile_transition import prepare_profile_transition

            if (
                profile_settings is None
                or not activating
                and state.get("stopped_confirmed") is not True
                or "profile_transition" in attempt
            ):
                return None
            transition = prepare_profile_transition(
                env_file,
                contents,
                old_digest,
                profile_settings,
                stop=proof[0],
                rollback_hash=state.get("previous_research_config_hash"),
                sdk_source_hash=state.get("sdk_astra_config_hash"),
            )
            if transition is None:
                return None
            if transition.sdk_astra:
                seal = attempt.get("clean_monitor_seal")
                if (
                    attempt.get("runtime_mode") not in {"monitor_only", "research_only"}
                    or not isinstance(seal, str)
                    or re.fullmatch(r"[0-9a-f]{64}", seal) is None
                    or state.get("schema") != CURRENT_MIGRATION_HEAD
                    or attempt.get("exit_reconciliation_sha256") is not None
                    or attempt.get("clean_synthesis_parent") is not None
                    or rejected_monitor is not None
                    or staged is not None
                    and (
                        staged.get("sdk_astra") is not True
                        or staged.get("renewal_from") != transition.renewal_from
                        or staged.get("subscription")
                        is not (profile_settings.agent_runtime_mode is AgentRuntimeMode.CODEX_SDK)
                    )
                ):
                    return None
            elif attempt.get("runtime_mode") != "research_only" or (
                staged is not None and "sdk_astra" in staged
            ):
                return None
            # In-memory only. inspect_monitor_replacement verifies the frozen
            # records and original hash before accepting the source heartbeat.
            attempt = {**attempt, "profile_transition": transition}
    current_boot = manager.boot_id()
    if attempt.get("runtime_mode") == "monitor_only":
        helper = service._reconciliation_module()
        if (
            attempt.get("clean_monitor_seal") is None
            and attempt.get("exit_reconciliation_sha256") is not None
            and state.get("boot") == current_boot
            and source_hash == old_digest
        ):
            seal = helper.archived_monitor_seal(repo_root, state, attempt, current_boot)
            if seal is not None:
                attempt = {**attempt, "clean_monitor_seal": seal}
        lineage = helper.clean_synthesis_lineage(repo_root, state, state["active_attempt"])
        if lineage is not None:
            attempt = {**attempt, "verified_clean_synthesis": lineage}
    if rejected_monitor is not None:
        attempt = {**attempt, "unpublished_monitor_attempt": rejected_monitor}
    revision = attempt["revision"]
    if not isinstance(revision, str) or re.fullmatch(r"[0-9a-f]{40}", revision) is None:
        raise ValueError(_PREFIX + "SCOPE_INVALID")
    source = subprocess.check_output(
        (
            "git",
            "-C",
            str(repo_root),
            "show",
            f"{revision}:engine/src/nexus/persistence/migrations.py",
        ),
        text=True,
        timeout=5,
    )
    (schema,) = [
        item.value.value
        for item in ast.parse(source).body
        if isinstance(item, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == "CURRENT_MIGRATION_HEAD"
            for target in item.targets
        )
        and isinstance(item.value, ast.Constant)
        and isinstance(item.value.value, str)
    ]
    if (rollback or getattr(attempt.get("profile_transition"), "sdk_astra", False)) and (
        schema != CURRENT_MIGRATION_HEAD or "verified_clean_synthesis" in attempt
    ):
        return None
    digest, exited_ns = proof
    seconds, nanoseconds = divmod(exited_ns, 1_000_000_000)
    exited_at = datetime.fromtimestamp(seconds, tz=UTC).replace(microsecond=nanoseconds // 1000)
    if split is not None:
        if schema != CURRENT_MIGRATION_HEAD or rollback or staged is not None:
            return None
        attempt = {**attempt, **split[1]}
    return digest, attempt, schema, exited_at


def reconcile_managed_exit(
    settings: EngineSettings,
    *,
    repo_root: Path,
    env_file: Path,
    project: str,
    check_only: bool,
    target_model_config_id: UUID | None = None,
    record_original_nvda_proof: str | None = None,
    monitor_research_exit_attempt_id: UUID | None = None,
    quiesce_sec_capture_id: UUID | None = None,
) -> dict[str, object]:
    """Hold both locks continuously through committed canonical inspection and proof publish."""
    from nexus.monitoring.original_occupancy import BLOCKED as ORIGINAL_OCCUPANCY_BLOCKED
    from nexus.ops.monitor_occupancy_local import DispositionResultUnknown
    from nexus.paper.sec_capture_close import BLOCKED as CAPTURE_CLOSE_BLOCKED

    allowed = (
        _CODES
        | recovery._KNOWN_CODES
        | {
            ORIGINAL_OCCUPANCY_BLOCKED,
            CAPTURE_CLOSE_BLOCKED,
            "SEC_CAPTURE_QUIESCENCE_COMMIT_UNCONFIRMED",
        }
    )
    failure = _PREFIX + "UNAVAILABLE"
    recorded: dict[str, object] | None = None

    def blocked(codes: list[str]) -> dict[str, object]:
        return {
            "status": "blocked",
            "blocking_codes": codes,
            "execution_locked": True,
            "external_requests": 0,
            "check_only": check_only,
            "current_eligible": False,
            **({"original_occupancy": recorded} if recorded is not None else {}),
        }

    try:
        research_exit = monitor_research_exit_attempt_id is not None
        sdk = sdk_configured(settings)
        if (
            type(check_only) is not bool
            or re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", project) is None
            or (
                sdk
                and (
                    project != "nexus-fosun-live"
                    or target_model_config_id is not None
                    or record_original_nvda_proof is not None
                    or CURRENT_MIGRATION_HEAD != "0162_sdk_astra_budget"
                    or quiesce_sec_capture_id is not None
                )
            )
            or quiesce_sec_capture_id is not None
            and (not research_exit or not isinstance(quiesce_sec_capture_id, UUID))
            or (
                research_exit
                and (
                    project != "nexus-fosun-live"
                    or not isinstance(monitor_research_exit_attempt_id, UUID)
                    or target_model_config_id is not None
                    or record_original_nvda_proof is not None
                    or (settings.agent_runtime_mode is not AgentRuntimeMode.RESPONSES and not sdk)
                )
            )
        ):
            raise ValueError(_PREFIX + "SCOPE_INVALID")
        service = _load_service(repo_root)
        helper = service._reconciliation_module()
        helper_codes: object = getattr(helper, "SAFE_CODES", frozenset())
        if isinstance(helper_codes, set | frozenset) and all(
            isinstance(code, str) and re.fullmatch(r"AGENT_PAPER_EXIT_RECONCILIATION_[A-Z_]+", code)
            for code in helper_codes
        ):
            allowed |= helper_codes
        with service._service_control_lock(), acquire_agent_paper_lock():
            manager = service._recovery_module()
            old_attempt = None
            pending_candidate = None
            pending_origin = None
            origin_digest = None
            exited_at = None
            research_exit_at = None
            successor = None
            ancestry = None
            sealed_monitor = None
            sealed_exit = None
            sealed_repeat = None
            if (
                project == "nexus-fosun-live"
                and target_model_config_id is None
                and record_original_nvda_proof is None
                and (settings.agent_runtime_mode is AgentRuntimeMode.RESPONSES or sdk)
            ):
                state = manager.read(repo_root)
                if (
                    state is not None
                    and not research_exit
                    and state.get("schema") == CURRENT_MIGRATION_HEAD == "0158_astra_budget"
                    and isinstance(state.get("attempt"), dict)
                    and state["attempt"].get("runtime_mode") == "monitor_only"
                ):
                    pending_candidate = state["attempt"]
                if state is not None and state.get("attempt") is None:
                    active = state.get("active_attempt")
                    # The manager may have published Q and archived B before
                    # the CLI lost its reply. Reuse the immutable capture.
                    pointer = state.get("exit_reconciliation")
                    if (
                        not research_exit
                        and state.get("schema") == CURRENT_MIGRATION_HEAD == "0158_astra_budget"
                        and isinstance(active, dict)
                        and active.get("runtime_mode") == "research_only"
                        and isinstance(pointer, dict)
                        and pointer.get("consumed_by") is None
                        and state.get("attempts")
                        and state["attempts"][-1].get("runtime_mode") == "monitor_only"
                        and pointer.get("attempt_id") == state["attempts"][-1].get("id")
                        and helper._bound_proof(repo_root, state).get("kind")
                        == "pending_monitor_exit"
                    ):
                        pending_candidate = state["attempts"][-1]
                    if isinstance(active, dict) and (
                        active.get("runtime_mode")
                        == ("research_only" if research_exit else "monitor_only")
                    ):
                        old_attempt = active
            if research_exit:
                if old_attempt is None or old_attempt.get("id") != str(
                    monitor_research_exit_attempt_id
                ):
                    raise ValueError(_PREFIX + "SCOPE_INVALID")
            # Both the v6 producer and its published, monitor-only successor
            # must be the last activated SDK process with exactly this binding.
            if sdk and (
                old_attempt is None
                or state.get("schema") != CURRENT_MIGRATION_HEAD
                or state.get("research_profile_transition") is not None
                or state.get("sdk_astra_config_hash") != state.get("config_hash")
                or state.get("config_hash") != hashlib.sha256(env_file.read_bytes()).hexdigest()
                or state.get("revision") != old_attempt.get("revision")
                or state["attempts"][-1:] != [old_attempt]
                or "profile_transition" in old_attempt
            ):
                raise ValueError(_PREFIX + "SCOPE_INVALID")
            failure = _PREFIX + "PROCESS_UNCONFIRMED"
            if pending_candidate is not None:
                recovery.require_research_bark_disabled(env_file)
                recovery.require_monitor_replacement_process_quiescence()
            elif old_attempt is None:
                recovery.require_recovery_process_quiescence()
            failure = _PREFIX + "UNAVAILABLE"
            if quiesce_sec_capture_id is not None:
                from nexus.ops.quiesced_sec_capture import (
                    quiesce_capture,
                    require_capture_processes_quiescent,
                )

                assert old_attempt is not None
                config = hashlib.sha256(env_file.read_bytes()).hexdigest()
                clean = state.get("stopped_confirmed") is True
                failure = _PREFIX + "PROCESS_UNCONFIRMED"
                recovery.require_monitor_replacement_process_quiescence()

                def capture_binding() -> tuple[str, datetime, object]:
                    require_capture_processes_quiescent()
                    recovery.require_research_bark_disabled(env_file)
                    if hashlib.sha256(env_file.read_bytes()).hexdigest() != config:
                        raise ValueError(CAPTURE_CLOSE_BLOCKED)
                    if clean:
                        service._private_directory(repo_root)
                        proof = read_clean_monitor_stop(
                            repo_root, env_file, same_boot=True, checked_config_hash=config
                        )
                        if (
                            proof is None
                            or proof[1] != old_attempt
                            or proof[2] != CURRENT_MIGRATION_HEAD
                            or manager.read(repo_root) != state
                            or state.get("schema") != CURRENT_MIGRATION_HEAD
                            or state.get("desired") != "disabled"
                            or state.get("project") != project
                            or state.get("config_hash") != config
                            or state.get("revision") != proof[1]["revision"]
                            or state.get("research_profile_transition") is not None
                            or state["stop_proof"]["generation"] != state["generation"]
                            or state["generation"] == proof[1]["generation"]
                            or service._checkout_revision(repo_root) != settings.release_revision
                        ):
                            raise ValueError(CAPTURE_CLOSE_BLOCKED)
                        return proof[0], proof[3], proof

                    old_exit = helper.capture_exit(service, manager, repo_root, env_file, project)
                    producer = old_exit["producer"]
                    if (
                        old_exit.get("exit_code") == 75
                        or producer.get("active_attempt") != old_attempt
                        or producer.get("schema") != CURRENT_MIGRATION_HEAD
                        or old_exit.get("reconciliation_revision") != settings.release_revision
                    ):
                        raise ValueError(CAPTURE_CLOSE_BLOCKED)
                    timestamp = helper.monitor_replacement_exited_at(
                        repo_root, old_exit, research_exit=True
                    )
                    return (
                        str(producer["receipt_sha256"]),
                        datetime.fromtimestamp(timestamp, UTC),
                        (old_exit, timestamp),
                    )

                binding = capture_binding()

                def revalidate_capture() -> None:
                    if capture_binding() != binding:
                        raise ValueError(CAPTURE_CLOSE_BLOCKED)

                failure = _PREFIX + "BUSINESS_BLOCKED"
                disposition = asyncio.run(
                    quiesce_capture(
                        settings,
                        repo_root,
                        quiesce_sec_capture_id,
                        attempt=old_attempt,
                        exited=binding[1],
                        exit_hash=binding[0],
                        revalidate=revalidate_capture,
                        check_only=check_only,
                        clean_stop=clean,
                    )
                )
                return {
                    **disposition,
                    "execution_locked": True,
                    "external_requests": 0,
                    "check_only": check_only,
                    "current_eligible": False,
                }
            request = (
                {"research_attempt": str(monitor_research_exit_attempt_id)}
                if research_exit and sdk and quiesce_sec_capture_id is None
                else {}
            )
            capture = helper.capture_exit(service, manager, repo_root, env_file, project, **request)
            if capture.get("exit_code") == 75 and not request:
                raise ValueError(_PREFIX + "SCOPE_INVALID")
            if pending_candidate is not None:
                producer = capture["producer"]
                if (
                    producer.get("pending_attempt") != pending_candidate
                    or producer.get("schema") != CURRENT_MIGRATION_HEAD
                    or capture.get("reconciliation_revision") != settings.release_revision
                ):
                    raise ValueError(_PREFIX + "SCOPE_INVALID")
                pending_origin = helper.pending_monitor_origin(repo_root, capture)
                if (
                    len(pending_origin) != 3
                    or pending_origin[0].get("verified_pending_monitor") != pending_candidate
                    or pending_origin[0].get("verified_pending_exit_hash")
                    != producer["pending_receipt_sha256"]
                    or pending_origin[0].get("verified_pending_exit_at")
                    != producer["pending_exit_at"]
                ):
                    raise ValueError(_PREFIX + "SCOPE_INVALID")
                _, origin_digest, research_exit_at = pending_origin
                failure = _PREFIX + "BUSINESS_BLOCKED"
                sealed_monitor = asyncio.run(
                    recovery.inspect_published_monitor_replacement(settings, pending_origin)
                )
            elif (
                "pending_attempt" in capture.get("producer", {})
                and capture["producer"].get("schema") == "0158_astra_budget"
            ):
                raise ValueError(_PREFIX + "SCOPE_INVALID")
            elif old_attempt is not None:
                if (
                    capture["producer"].get("active_attempt") != old_attempt
                    or capture["producer"].get("schema") != CURRENT_MIGRATION_HEAD
                    or capture.get("reconciliation_revision") != settings.release_revision
                ):
                    raise ValueError(_PREFIX + "SCOPE_INVALID")
                source_exit_at = helper.monitor_replacement_exited_at(
                    repo_root, capture, **({"research_exit": True} if research_exit else {})
                )
                exited_at = datetime.fromtimestamp(source_exit_at, tz=UTC)
                if research_exit:
                    research_exit_at = source_exit_at
                    failure = _PREFIX + "PROCESS_UNCONFIRMED"
                    recovery.require_research_bark_disabled(env_file)
                    recovery.require_monitor_replacement_process_quiescence()
                    failure = _PREFIX + "BUSINESS_BLOCKED"
                    sealed_monitor = asyncio.run(
                        recovery.inspect_monitor_replacement(
                            settings,
                            old_attempt,
                            source_schema=CURRENT_MIGRATION_HEAD,
                            exited_at=exited_at,
                            research_exit=True,
                            source_exit_hash=str(capture["producer"]["receipt_sha256"]),
                        )
                    )
                    split = getattr(sealed_monitor, "idle_split", None) or {}
                    if (
                        capture.get("exit_code") == 75
                        or "held_stop_sha256" in capture
                        or split.get("exit_status") == 75
                    ):
                        if (
                            capture.get("exit_code") != 75
                            or split.get("exit_status") != 75
                            or not split.get("proof")
                            or capture.get("held_stop_sha256") != split["proof"]
                        ):
                            raise ValueError(_PREFIX + "SCOPE_INVALID")
                    origin_digest = sealed_monitor.digest
                else:
                    if sdk:
                        if capture["exit_code"] != 1:
                            raise ValueError(_PREFIX + "SCOPE_INVALID")
                        old_attempt = helper.sdk_monitor_source(repo_root, state, old_attempt)
                    else:
                        successor, ancestry = helper.synthesis_successor(
                            repo_root,
                            state,
                            old_attempt,
                            source_exit_at,
                        )
                        if (
                            ancestry is None
                            and old_attempt.get("clean_monitor_seal") is None
                            and old_attempt.get("exit_reconciliation_sha256") is not None
                        ):
                            sealed_repeat = helper.sealed_exit_successor(
                                repo_root, state, old_attempt, source_exit_at
                            )
                    inherit_seal = ancestry is None and (
                        old_attempt.get("clean_monitor_seal") is not None
                        or sealed_repeat is not None
                    )
                    failure = _PREFIX + "PROCESS_UNCONFIRMED"
                    if ancestry is not None or inherit_seal:
                        recovery.require_research_bark_disabled(env_file)
                    recovery.require_monitor_replacement_process_quiescence()
                    failure = _PREFIX + "BUSINESS_BLOCKED"
                    replacement = asyncio.run(
                        recovery.inspect_monitor_replacement(
                            settings,
                            old_attempt,
                            exited_at=exited_at,
                            source_schema=CURRENT_MIGRATION_HEAD
                            if ancestry is not None or inherit_seal
                            else None,
                            sealed_monitor_exit=inherit_seal,
                            **(
                                {"sealed_repeat": sealed_repeat}
                                if sealed_repeat is not None
                                else {}
                            ),
                            **({"synthesis_ancestry": ancestry} if ancestry is not None else {}),
                        )
                    )
                    origin_digest = replacement.digest
                    if ancestry is not None or inherit_seal:
                        sealed_monitor = replacement
                    if inherit_seal:
                        if replacement.sealed_history is None:
                            raise ValueError(_PREFIX + "BUSINESS_BLOCKED")
                        if (
                            sealed_repeat is not None
                            and replacement.sealed_history != sealed_repeat["seal"]
                        ):
                            raise ValueError(_PREFIX + "BUSINESS_BLOCKED")
                        sealed_exit = sealed_repeat or {
                            "exit_at": source_exit_at,
                            "seal": replacement.sealed_history,
                            **(
                                {
                                    "sdk_parent": old_attempt["exit_reconciliation_sha256"],
                                    **(
                                        {"idle_successor": old_attempt["verified_idle_successor"]}
                                        if "verified_idle_successor" in old_attempt
                                        else {}
                                    ),
                                }
                                if sdk
                                else {}
                            ),
                        }
            if record_original_nvda_proof is not None:
                from nexus.ops.manual_paper import _require_maintenance_code
                from nexus.ops.monitor_occupancy_local import record_for_managed_exit
                from nexus.paper.manual_preparation_close import (
                    require_preparation_inspector_source,
                )

                revision = settings.release_revision
                if (
                    check_only
                    or target_model_config_id is not None
                    or project != "nexus-fosun-live"
                    or "pending_attempt" in capture["producer"]
                    or capture["producer"]["schema"] != CURRENT_MIGRATION_HEAD
                    or capture["reconciliation_revision"] != revision
                ):
                    raise ValueError(_PREFIX + "SCOPE_INVALID")

                def revalidate() -> None:
                    _require_maintenance_code(repo_root, revision)
                    require_preparation_inspector_source(repo_root, revision)
                    recovery.require_recovery_process_quiescence()
                    if (
                        helper.capture_exit(service, manager, repo_root, env_file, project)
                        != capture
                    ):
                        raise ValueError(_PREFIX + "SCOPE_INVALID")

                revalidate()
                recorded = record_for_managed_exit(
                    settings, expected_hash=record_original_nvda_proof, revalidate=revalidate
                )
            target = None
            source = None
            if target_model_config_id is not None:
                if (
                    "pending_attempt" in capture["producer"]
                    or capture["producer"]["schema"] != CURRENT_MIGRATION_HEAD
                ):
                    raise ValueError(_PREFIX + "SCHEMA_MISMATCH")
                source = helper.price_source_environment(repo_root, env_file)
                settings, target = asyncio.run(
                    _price_target(settings, source, env_file, target_model_config_id, capture)
                )
            if sealed_monitor is None:
                readiness = asyncio.run(recovery.inspect_recovery_readiness(settings))
            else:
                readiness = asyncio.run(
                    recovery.inspect_recovery_readiness(settings, sealed_monitor=sealed_monitor)
                )
            if (old_attempt is not None or pending_origin is not None) and (
                readiness.get("status") != "monitor_only"
                or readiness.get("paid_dispatch_ready") is not False
                or (sdk and readiness.get("subscription_dispatch_ready") is not False)
            ):
                raise ValueError(_PREFIX + "BUSINESS_BLOCKED")
            if readiness.get("status") != "ready" and not (
                readiness.get("status") == "monitor_only"
                and readiness.get("paid_dispatch_ready") is False
            ):
                codes = readiness.get("blocking_codes")
                return blocked(
                    [
                        code
                        if isinstance(code, str) and code in allowed
                        else _PREFIX + "BUSINESS_BLOCKED"
                        for code in codes
                    ]
                    if isinstance(codes, list) and codes
                    else [_PREFIX + "BUSINESS_BLOCKED"]
                )
            if readiness.get("migration_head") != CURRENT_MIGRATION_HEAD:
                raise ValueError(_PREFIX + "SCHEMA_MISMATCH")
            if (
                readiness.get("scope_hash") != manual_host_scope(settings)
                or readiness.get("execution_locked") is not True
                or readiness.get("external_requests") != 0
            ):
                raise ValueError(_PREFIX + "SCOPE_INVALID")
            failure = _PREFIX + "PROCESS_UNCONFIRMED"
            if pending_origin is not None:
                recovery.require_research_bark_disabled(env_file)
                recovery.require_monitor_replacement_process_quiescence()
                current_capture = helper.capture_exit(
                    service, manager, repo_root, env_file, project
                )
                if (
                    current_capture != capture
                    or helper.pending_monitor_origin(repo_root, current_capture) != pending_origin
                ):
                    raise ValueError(_PREFIX + "SCOPE_INVALID")
                if (
                    asyncio.run(
                        recovery.inspect_published_monitor_replacement(settings, pending_origin)
                    )
                    != sealed_monitor
                ):
                    raise ValueError(_PREFIX + "BUSINESS_BLOCKED")
            elif old_attempt is None:
                recovery.require_recovery_process_quiescence()
            else:
                if research_exit or ancestry is not None or sealed_exit is not None:
                    recovery.require_research_bark_disabled(env_file)
                recovery.require_monitor_replacement_process_quiescence()
                if (
                    sdk
                    and not research_exit
                    and old_attempt
                    != helper.sdk_monitor_source(
                        repo_root, manager.read(repo_root), capture["producer"]["active_attempt"]
                    )
                ):
                    raise ValueError(_PREFIX + "SCOPE_INVALID")
                if ancestry is not None and helper.synthesis_successor(
                    repo_root,
                    manager.read(repo_root),
                    old_attempt,
                    source_exit_at,
                ) != (successor, ancestry):
                    raise ValueError(_PREFIX + "SCOPE_INVALID")
                if (
                    sealed_repeat is not None
                    and helper.sealed_exit_successor(
                        repo_root, manager.read(repo_root), old_attempt, source_exit_at
                    )
                    != sealed_repeat
                ):
                    raise ValueError(_PREFIX + "SCOPE_INVALID")
                asyncio.run(
                    recovery.inspect_monitor_replacement(
                        settings,
                        old_attempt,
                        expected=origin_digest,
                        **({"sealed_repeat": sealed_repeat} if sealed_repeat is not None else {}),
                        exited_at=exited_at,
                        research_exit=research_exit,
                        source_exit_hash=str(capture["producer"]["receipt_sha256"])
                        if research_exit
                        else None,
                        source_schema=CURRENT_MIGRATION_HEAD
                        if research_exit or ancestry is not None or sealed_exit is not None
                        else None,
                        **({"synthesis_ancestry": ancestry} if ancestry is not None else {}),
                        sealed_monitor_exit=sealed_exit is not None,
                    )
                )
            failure = _PREFIX + "UNAVAILABLE"

            def publish() -> object:
                if sdk and manager.read(repo_root) != state:
                    raise ValueError(_PREFIX + "SCOPE_INVALID")
                return helper.publish_exit(
                    service,
                    manager,
                    repo_root,
                    env_file,
                    project,
                    capture=capture,
                    readiness=readiness,
                    check_only=check_only,
                    **({"monitor_only_origin": origin_digest} if origin_digest is not None else {}),
                    **({"monitor_synthesis_successor": successor} if successor is not None else {}),
                    **({"monitor_sealed_exit": sealed_exit} if sealed_exit is not None else {}),
                    **(
                        {"monitor_research_exit_at": research_exit_at}
                        if research_exit_at is not None
                        else {}
                    ),
                    **(
                        {"price_target": target, "source_environment": source}
                        if target is not None
                        else {}
                    ),
                )

            if pending_origin is not None:
                # No write can race the negative proof and publication of Q.
                # On a lost acknowledgement only the manager's immutable file
                # and pointer, never this transaction result, prove publication.
                from nexus.ops.monitor_unpublished import require_unpublished_monitor

                identity = recovery._unpublished_identity(pending_origin[0], now=datetime.now(UTC))

                async def publish_guarded(identity: tuple[UUID, datetime]) -> object:
                    factory = session_factory(settings)
                    try:
                        async with asyncio.timeout(5), factory.begin() as session:
                            await require_unpublished_monitor(
                                session, attempt_id=identity[0], started_at=identity[1]
                            )
                            return publish()
                    finally:
                        await factory.kw["bind"].dispose()

                published = asyncio.run(publish_guarded(identity))
            else:
                published = publish()
            statuses = {"eligible_at_check"} if check_only else {"reconciled", "already_reconciled"}
            if not isinstance(published, dict) or published.get("status") not in statuses:
                raise ValueError(_PREFIX + "UNAVAILABLE")
            result: dict[str, object] = {
                "status": published["status"],
                "blocking_codes": [],
                "execution_locked": True,
                "external_requests": 0,
                "check_only": check_only,
                "current_eligible": True,
                **({"original_occupancy": recorded} if recorded is not None else {}),
            }
            if "proof_id" in published:
                value = published["proof_id"]
                if not isinstance(value, str) or str(UUID(value)) != value:
                    raise ValueError(_PREFIX + "UNAVAILABLE")
                result["proof_id"] = value
            if "proof_hash" in published:
                value = published["proof_hash"]
                if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
                    raise ValueError(_PREFIX + "UNAVAILABLE")
                result["proof_hash"] = value
            return result
    except DispositionResultUnknown:
        return {
            **blocked([ORIGINAL_OCCUPANCY_BLOCKED]),
            "status": "result_unknown",
            "read_original_disposition": True,
        }
    except Exception as error:
        code = str(error)
        if code in {"AGENT_PAPER_LOOP_ALREADY_RUNNING", "AGENT_PAPER_SERVICE_CONTROL_BUSY"}:
            code = _PREFIX + "LOCK_BUSY"
        return blocked([code if code in allowed else failure])


async def _price_target(
    settings: EngineSettings, source: bytes, env_file: Path, target_id: UUID, capture: dict
) -> tuple[EngineSettings, dict[str, str]]:
    if (
        not 0 < len(source) <= 1024 * 1024
        or hashlib.sha256(source).hexdigest() != capture["producer"]["config_hash"]
    ):
        raise ValueError(_PREFIX + "SCOPE_INVALID")
    content = source.decode("utf-8")
    if "${" in content:
        raise ValueError(_PREFIX + "SCOPE_INVALID")
    key = "NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID"
    pattern = re.compile(r"(?m)^(NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID=)([^\r\n]*)(\r?)$")
    declarations = re.findall(
        r"(?m)^\s*(?:export\s+)?(?:NEXUS_)?AGENT_PAPER_FORMAL_MODEL_CONFIG_ID\s*=", content
    )
    if len(pattern.findall(content)) != 1 or len(declarations) != 1:
        raise ValueError(_PREFIX + "SCOPE_INVALID")
    parsed = dotenv_values(stream=StringIO(content), interpolate=False)
    old_id = UUID(str(parsed.get(key)))
    target_raw = pattern.sub(lambda m: m[1] + str(target_id) + m[3], content).encode("utf-8")
    # Every other byte, including credentials and authority settings, stays exact.
    if env_file.read_bytes() not in (source, target_raw):
        raise ValueError(_PREFIX + "SCOPE_INVALID")
    if settings.agent_paper_formal_model_config_id not in {old_id, target_id}:
        raise ValueError(_PREFIX + "SCOPE_INVALID")
    factory = session_factory(settings)
    try:
        async with factory.begin() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            await session.execute(text("SET LOCAL statement_timeout='5s'"))
            old = await session.get(AgentModelConfigRecord, old_id)
            new = await session.get(AgentModelConfigRecord, target_id)
            if old is None or new is None:
                raise ValueError(_PREFIX + "PRICE_RENEWAL_INVALID")
            identity = require_equivalent_price_renewal(old, new)
    finally:
        await factory.kw["bind"].dispose()
    target_values = settings.model_dump()
    target_values["agent_paper_formal_model_config_id"] = target_id
    target_settings = type(settings).model_validate(target_values)
    if any(
        getattr(target_settings, name) != value
        for name, value in settings.model_dump().items()
        if name != "agent_paper_formal_model_config_id"
    ):
        raise ValueError(_PREFIX + "SCOPE_INVALID")
    return target_settings, {
        "schema": CURRENT_MIGRATION_HEAD,
        "revision": capture["reconciliation_revision"],
        "policy": "same_schema_price_renewal_v1",
        "config_hash": hashlib.sha256(target_raw).hexdigest(),
        "scope_hash": manual_host_scope(target_settings),
        **identity,
    }
