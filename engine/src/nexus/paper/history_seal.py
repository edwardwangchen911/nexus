"""Explicit legacy failure disposition; usage and budget facts remain unknown."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import StrEnum
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Literal, cast
from uuid import UUID

from pydantic import BaseModel, ConfigDict, ValidationError
from sqlalchemy import String, inspect, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstanceState, aliased

from nexus.agents.astra_sdk_profile import sdk_astra_model_matches
from nexus.agents.codex_formal_stage import formal_preparation_model_matches
from nexus.agents.codex_sdk import MODEL_ID
from nexus.agents.codex_versions import ACTIONABLE_CONFIG_VERSIONS
from nexus.agents.committee import CommitteeRoleOutput, StageFailureDiagnostic, StageInputIdentity
from nexus.agents.research_job_identity import research_run_job_input_hash
from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.paper.agent_cycle_models import CycleStatus, canonical_cycle_event_hash
from nexus.paper.projection import load_paper_projection
from nexus.paper.target_service import (
    lock_portfolio_account,
    require_activation_projection_unoccupied,
)
from nexus.persistence.base import Base
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentModelConfigRecord,
    AgentPortfolioSynthesisRunRecord,
    AgentResearchEventRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.manual_paper import ManualPaperRequest
from nexus.persistence.models.paper import AgentPaperCycleEventRecord, AgentPaperCycleRecord
from nexus.persistence.models.runtime import AuditEvent, Job, JobAttempt, JobLease

if TYPE_CHECKING:
    from nexus.agents.research_stages.proof import TerminalProof
    from nexus.settings import EngineSettings

_ACTION = "paper.legacy_research.sealed"
_SCHEMA = "paper_legacy_seal_v1"
_SAME_DAY_SCHEMA = "paper_same_day_close_v1"
_EXPIRED_SCHEMA = "paper_expired_attempt_close_v1"
_ACTOR = "local-manual-history-seal"
_BLOCKED = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"
_REVIEWED_HISTORY_ACTION = "paper.legacy_research.reviewed_history_bound"
_REVIEWED_HISTORY_SCHEMA = "paper_reviewed_history_bind_v1"
# NEXUS-SCHEDULED-SEAL-HISTORY-20261119-R1. These digests pin one maintenance
# operation without putting the live account or original request IDs in code.
_REVIEWED_SEAL_IDENTITY = "bc14cefcfa06eaf51d38a0773b9194fb226bc355f2294c58f724e0857305f7c2"
_REVIEWED_SEAL_PROOF = "2e558cc92a3d66bf7509e0278aa18c69fa378e0b92365c31ecb91ca021faa78a"
_REVIEWED_INDEPENDENT_PROOFS = frozenset(
    {
        "48e510a8345b00495bf5dbe283ff92dbdbeb363e1ed280980f5493ad3a5b4e7f",
        "c8bd6784d341e8aea0681a28a98441edc937f2b07d65889e1cf013251eeb4c7c",
        "e72bd2a98a12ef6ad86947ff2bc3ff8234fd85eef13885c8b6693185b1092a28",
    }
)
_DESKTOP_CHILD = (
    "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex"
)
_DESKTOP_PARENT = "/Applications/ChatGPT.app/Contents/MacOS/ChatGPT"
_DESKTOP_REPL = "/Applications/ChatGPT.app/Contents/Resources/cua_node/bin/node_repl"
_DESKTOP_NODE = "/Applications/ChatGPT.app/Contents/Resources/cua_node/bin/node"
_DESKTOP_APERITIF_ROOT = (
    "/Applications/ChatGPT.app/Contents/Frameworks/Codex Framework.framework/Versions/"
)
_DESKTOP_APERITIF_SUFFIX = "/Helpers/Codex (Aperitif).app/Contents/MacOS/Codex (Aperitif)"
_DESKTOP_APERITIF = f"{_DESKTOP_APERITIF_ROOT}158.0.8127.37{_DESKTOP_APERITIF_SUFFIX}"
_VERSIONED_DESKTOP_APERITIF = re.compile(
    re.escape(_DESKTOP_APERITIF_ROOT) + r"[0-9]+(?:\.[0-9]+)+" + re.escape(_DESKTOP_APERITIF_SUFFIX)
)
_NATIVE_DESKTOP_APERITIF = re.compile(
    re.escape(_DESKTOP_APERITIF_ROOT)
    + r"(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){3}"
    + re.escape(_DESKTOP_APERITIF_SUFFIX)
)
# NEXUS-APERITIF-RECOVERY-20261121-R1 pins the observed arm64 code objects.
# An application update requires a new review, even if the installation paths match.
_APERITIF_CODE_IDENTITIES = {
    _DESKTOP_CHILD: ("codex", "9aca7e9e8b34af80dec29d17468073b262c26cbb"),
    _DESKTOP_APERITIF: ("com.openai.codex.helper", "bb8eeee22cd0fa7d12768e3817290e4598fd4ef3"),
    _DESKTOP_PARENT: ("com.openai.codex", "b5215002d934d1b51fa2dba60375f702e4789f28"),
}
_AAPL_APERITIF = _DESKTOP_APERITIF.replace(".37/", ".89/")
_AAPL_PROCESSES = {
    _DESKTOP_CHILD: ("codex", "3d11590cfd718a681c3f99ff27e644105407e77c"),
    _AAPL_APERITIF: ("com.openai.codex.helper", "05dfe934a746e8d3aed323c43422eff5ed7329e1"),
    _DESKTOP_PARENT: ("com.openai.codex", "0e026cbe154d7efca1c73333657415106aea67ae"),
}
# Only the two supported native research handoff chains can use these identities.
_NATIVE_INTAKE_IDENTIFIERS = {
    "ancestor_codex": "codex",
    "repl": "node_repl",
    "candidate": "codex",
    "aperitif": "com.openai.codex.helper",
    "desktop": "com.openai.codex",
}
# The exact reviewed original account/cycle/run, without exposing the live identifiers.
_AAPL_SCOPE = "760d7eee7cb0f14b82dca1188d4475502bb3bde02db10d118e4e96e22f62eebc"
_AAPL_RECOVERY_ACTION = "paper.legacy_research.aapl_monitor_recovery"
_AAPL_RECOVERY_SCHEMA = "paper_aapl_monitor_recovery_v1"
_APERITIF_TEAM = "2DC432GLL2"
_FileIdentity = tuple[int, int, int, int, int]
_ProcessMapping = tuple[str, _FileIdentity, _FileIdentity]
_MACOS_DOCKER_CLI = Path("/Applications/Docker.app/Contents/Resources/bin/docker")
terminal_proof_read_session: ContextVar[AsyncSession | None] = ContextVar(
    "terminal_proof_read_session", default=None
)


@contextmanager
def terminal_proof_read_scope(session: AsyncSession) -> Iterator[None]:
    """Reuse the already validated terminal proof for this read-only session."""
    token = terminal_proof_read_session.set(session)
    try:
        yield
    finally:
        terminal_proof_read_session.reset(token)


class _ProcessCheckIssue(StrEnum):
    TIMEOUT = "timeout"
    COMMAND_ERROR = "command_error"
    NONZERO_EXIT = "nonzero_exit"
    CANDIDATES_CHANGED = "candidates_changed"
    PROCESS_CHANGED = "process_identity_changed"
    CWD_CHANGED = "cwd_changed"
    CWD_METADATA_CHANGED = "cwd_metadata_changed"
    EXECUTABLE_CHANGED = "executable_changed"
    RESEARCH_PROCESS = "research_process_present"


class ResearchProcessDiagnosticError(ValueError):
    """Fixed process boundary only; no PID, executable path or command output."""

    SAFE_CODES = frozenset(
        {
            "HOST_SNAPSHOT_UNCONFIRMED",
            "HOST_MAPPING_UNCONFIRMED",
            "HOST_SIGNATURE_UNCONFIRMED",
            "HOST_IDENTITY_UNCONFIRMED",
            "HOST_CHANGED_DURING_CHECK",
            "CONTAINER_LIST_UNCONFIRMED",
            "CONTAINER_PROCESSES_UNCONFIRMED",
        }
    )

    IDENTITY_REASONS = frozenset(
        {"ANCESTOR_MISSING", "ANCESTOR_CYCLE", "OWNER_MISMATCH", "EXECUTABLE_MISMATCH"}
    )

    def __init__(
        self,
        code: str,
        *,
        reason: str | None = None,
        chain: str | None = None,
        hop: str | None = None,
        observed: str | None = None,
        issue: _ProcessCheckIssue | None = None,
        signature: str | None = None,
    ) -> None:
        super().__init__(_BLOCKED)
        self.issue, self.signature = issue, signature
        self.code = code
        self.reason = reason
        self.chain, self.hop, self.observed = chain, hop, observed

    def safe_diagnostics(self) -> dict[str, str]:
        if type(self.code) is str and self.code in ResearchProcessDiagnosticError.SAFE_CODES:
            result = {"diagnostic_stage": "research_processes", "diagnostic_code": self.code}
            if type(self.issue) is _ProcessCheckIssue:
                result["diagnostic_issue"] = self.issue.value
                if self.issue in {
                    _ProcessCheckIssue.TIMEOUT,
                    _ProcessCheckIssue.COMMAND_ERROR,
                    _ProcessCheckIssue.NONZERO_EXIT,
                }:
                    command = {
                        "HOST_SNAPSHOT_UNCONFIRMED": "ps",
                        "HOST_MAPPING_UNCONFIRMED": "lsof",
                        "HOST_SIGNATURE_UNCONFIRMED": "codesign",
                        "CONTAINER_LIST_UNCONFIRMED": "docker_ps",
                        "CONTAINER_PROCESSES_UNCONFIRMED": "docker_top",
                    }.get(self.code)
                    if command is not None:
                        result["diagnostic_command"] = command
            if (
                self.code == "HOST_SIGNATURE_UNCONFIRMED"
                and type(self.signature) is str
                and self.signature in {"running_process", "executable_file"}
            ):
                result["diagnostic_signature"] = self.signature
            if (
                self.code == "HOST_IDENTITY_UNCONFIRMED"
                and type(self.reason) is str
                and self.reason in ResearchProcessDiagnosticError.IDENTITY_REASONS
            ):
                result["diagnostic_reason"] = self.reason
                for key, value, allowed in (
                    ("chain", self.chain, {"direct", "nested"}),
                    (
                        "hop",
                        self.hop,
                        {"candidate", "repl", "node", "ancestor_codex", "desktop", "aperitif"},
                    ),
                    (
                        "observed",
                        self.observed,
                        {"codex", "chatgpt", "repl", "node", "aperitif", "other", "missing"},
                    ),
                ):
                    if type(value) is str and value in allowed:
                        result["diagnostic_" + key] = value
            return result
        return {}


class HistorySealReceipt(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    status: str = "legacy_research_sealed_usage_unknown"
    sealed_research: int
    replayed: bool
    execution_locked: bool = True


def require_research_processes_quiescent() -> None:
    _require_research_processes_quiescent(formal_recovery=False)


def require_formal_recovery_processes_quiescent() -> None:
    """Use the desktop bridge topology reviewed for managed host recovery."""
    _require_research_processes_quiescent(formal_recovery=True)


def require_monitor_replacement_processes_quiescent() -> None:
    """Recognize signed desktop helpers independently of their release."""
    _require_research_processes_quiescent(formal_recovery=True, monitor_replacement=True)


def require_aapl_intake_processes_quiescent() -> None:
    """Recognize only the desktop code objects reviewed for this original Run."""
    _require_research_processes_quiescent(formal_recovery=False, pinned_signatures=_AAPL_PROCESSES)


def require_research_intake_processes_quiescent(settings: EngineSettings) -> None:
    """Verify the current signed desktop objects for managed research recovery."""
    from nexus.agents.platform_native import native_runtime_matches
    from nexus.ops.astra_subscription import sdk_configured

    if not (native_runtime_matches(settings) or sdk_configured(settings)):
        raise ResearchProcessDiagnosticError("HOST_IDENTITY_UNCONFIRMED")
    _require_research_processes_quiescent(formal_recovery=False, native_research_intake=True)


def _aperitif_file_identity(path: Path) -> _FileIdentity:
    if not path.is_absolute() or path.resolve(strict=True) != path:
        raise ValueError("noncanonical process mapping")
    info = path.stat(follow_symlinks=False)
    return info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns, info.st_size


def _aperitif_process_mapping(raw: str, pid: int, executable: str) -> _ProcessMapping:
    header, *records = raw.split("\0\n")
    if header != f"p{pid}" or not records or records[-1] != "":
        raise ResearchProcessDiagnosticError("HOST_MAPPING_UNCONFIRMED")

    mapped = []
    directories = []
    try:
        for record in records[:-1]:
            kind, *fields = record.split("\0")
            names = [field[1:] for field in fields if field.startswith("n")]
            if kind != "fcwd" and (kind != "ftxt" or executable not in names):
                continue
            (name,) = names
            (device,) = [int(field[1:], 16) for field in fields if field.startswith("D")]
            (inode,) = [int(field[1:]) for field in fields if field.startswith("i")]
            path = Path(name)
            identity = _aperitif_file_identity(path)
            if str(path) != name or identity[:2] != (device, inode):
                raise ValueError("process mapping changed")
            if kind == "fcwd":
                if any(part.startswith("nexus-codex-") for part in path.parts):
                    raise ValueError("research working directory")
                directories.append((name, identity))
            else:
                mapped.append(identity)
        (executable_identity,) = mapped
        ((cwd, directory_identity),) = directories
    except (OSError, RuntimeError, ValueError):
        raise ResearchProcessDiagnosticError("HOST_MAPPING_UNCONFIRMED") from None
    return cwd, executable_identity, directory_identity


def _require_stable_mapping(before: _ProcessMapping, after: _ProcessMapping) -> None:
    if before == after:
        return
    if before[1] != after[1]:
        issue = _ProcessCheckIssue.EXECUTABLE_CHANGED
    elif before[0] != after[0] or before[2][:2] != after[2][:2]:
        issue = _ProcessCheckIssue.CWD_CHANGED
    else:
        issue = _ProcessCheckIssue.CWD_METADATA_CHANGED
    raise ResearchProcessDiagnosticError("HOST_CHANGED_DURING_CHECK", issue=issue)


def _verify_aperitif_process(
    output: Callable[[list[str]], str],
    pid: int,
    executable: str,
    *,
    release_independent: bool = False,
    pinned_identity: tuple[str, str] | None = None,
    parallel_signatures: bool = False,
) -> _ProcessMapping:
    command = ["/usr/sbin/lsof", "-nP", "-a", "-p", str(pid), "-d", "txt,cwd", "-F0pfDin"]
    mapping = _aperitif_process_mapping(output(command), pid, executable)
    identifier, cdhash = pinned_identity or _APERITIF_CODE_IDENTITIES.get(
        executable, ("com.openai.codex.helper", "")
    )
    requirement = (
        f'-R=anchor apple generic and identifier "{identifier}" and '
        f'certificate leaf[subject.OU] = "{_APERITIF_TEAM}"'
    )
    if not release_independent:
        requirement += f' and cdhash H"{cdhash}"'
    signatures = [
        ["/usr/bin/codesign", "--verify", "--strict", requirement, subject]
        for subject in (str(pid), executable)
    ]
    if parallel_signatures:
        # These are independent proofs. Both must finish before re-reading
        # the mapping, and each command retains its own deadline.
        with ThreadPoolExecutor(max_workers=2) as workers:
            tuple(workers.map(output, signatures))
    else:
        for signature in signatures:
            output(signature)
    _require_stable_mapping(mapping, _aperitif_process_mapping(output(command), pid, executable))
    return mapping


def _require_research_processes_quiescent(
    *,
    formal_recovery: bool,
    monitor_replacement: bool = False,
    pinned_signatures: Mapping[str, tuple[str, str]] | None = None,
    native_research_intake: bool = False,
) -> None:
    """Inspect process identity and executable mappings; never argv or credentials."""

    def output(command: list[str]) -> str:
        code = (
            "HOST_SNAPSHOT_UNCONFIRMED"
            if command[0] == "/bin/ps"
            else "HOST_MAPPING_UNCONFIRMED"
            if command[0] == "/usr/sbin/lsof"
            else "HOST_SIGNATURE_UNCONFIRMED"
            if command[0] == "/usr/bin/codesign"
            else "CONTAINER_LIST_UNCONFIRMED"
            if command[1] == "ps"
            else "CONTAINER_PROCESSES_UNCONFIRMED"
        )
        signature = None
        if code == "HOST_SIGNATURE_UNCONFIRMED":
            signature = "running_process" if command[-1].isdecimal() else "executable_file"
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=5, check=False)
        except (OSError, subprocess.SubprocessError, UnicodeError) as error:
            issue = (
                _ProcessCheckIssue.TIMEOUT
                if isinstance(error, subprocess.TimeoutExpired | TimeoutError)
                else _ProcessCheckIssue.COMMAND_ERROR
            )
            raise ResearchProcessDiagnosticError(code, issue=issue, signature=signature) from None
        if result.returncode != 0:
            raise ResearchProcessDiagnosticError(
                code, issue=_ProcessCheckIssue.NONZERO_EXIT, signature=signature
            )
        return result.stdout

    def snapshot() -> dict[int, tuple[int, int, str, str]]:
        rows: dict[int, tuple[int, int, str, str]] = {}
        raw = output(["/bin/ps", "-axo", "pid=,ppid=,uid=,lstart=,comm="])
        for line in raw.splitlines():
            parts = line.strip().split(None, 8)
            if len(parts) != 9 or not all(value.isdigit() for value in parts[:3]):
                raise ResearchProcessDiagnosticError("HOST_SNAPSHOT_UNCONFIRMED")
            pid = int(parts[0])
            if pid in rows:
                raise ResearchProcessDiagnosticError("HOST_SNAPSHOT_UNCONFIRMED")
            rows[pid] = (int(parts[1]), int(parts[2]), " ".join(parts[3:8]), parts[8])
        if not rows:
            raise ResearchProcessDiagnosticError("HOST_SNAPSHOT_UNCONFIRMED")
        return rows

    def candidates(rows: dict[int, tuple[int, int, str, str]]) -> set[int]:
        return {
            pid
            for pid, (_, _, _, executable) in rows.items()
            if Path(executable).name == "codex" or "codex_cli_bin" in executable
        }

    def mappings(pid: int) -> dict[str, list[str]]:
        raw = output(["/usr/sbin/lsof", "-nP", "-a", "-p", str(pid), "-d", "txt,cwd", "-Fpfn"])
        fields: dict[str, list[str]] = {"txt": [], "cwd": []}
        descriptor = ""
        identities = []
        for line in raw.splitlines():
            if line.startswith("p"):
                identities.append(line[1:])
            elif line.startswith("f"):
                descriptor = line[1:]
            elif line.startswith("n") and descriptor in fields:
                fields[descriptor].append(line[1:])
        if identities != [str(pid)]:
            raise ResearchProcessDiagnosticError("HOST_MAPPING_UNCONFIRMED")
        return fields

    host = snapshot()
    desktop = candidates(host)
    verified: set[int] = set()
    aperitif: dict[int, tuple[str, _ProcessMapping]] = {}
    signed_processes: dict[int, tuple[str, tuple[str, str]]] = {}

    def signed_mappings() -> dict[int, tuple[str, _ProcessMapping]]:
        def verify(
            item: tuple[int, tuple[str, tuple[str, str]]],
        ) -> tuple[int, tuple[str, _ProcessMapping]]:
            pid, (executable, identity) = item
            return pid, (
                executable,
                _verify_aperitif_process(
                    output,
                    pid,
                    executable,
                    pinned_identity=identity,
                    release_independent=native_research_intake or monitor_replacement,
                    # Research already checks distinct PIDs concurrently. Keep one
                    # signature command per PID in flight, live first, then file.
                    parallel_signatures=monitor_replacement,
                ),
            )

        # Each PID keeps its ordered mapping and signature checks. Independent
        # PIDs share neither proof nor subprocess, and each pass completes before
        # the next observation boundary.
        with ThreadPoolExecutor(max_workers=4) as workers:
            return dict(workers.map(verify, signed_processes.items()))

    for pid in desktop:
        parent = host.get(host[pid][0])
        ancestor = None if parent is None else host.get(parent[0])
        aperitif_path = None if parent is None else parent[3]
        aperitif_chain = aperitif_path is not None and (
            (formal_recovery and aperitif_path == _DESKTOP_APERITIF)
            or (monitor_replacement and _VERSIONED_DESKTOP_APERITIF.fullmatch(aperitif_path))
            or (native_research_intake and _NATIVE_DESKTOP_APERITIF.fullmatch(aperitif_path))
        )
        # The same signed desktop bridge can be present at research intake.
        # Resolve all five hops before the two independent per-PID checks.
        outer_parent = None if ancestor is None else host.get(ancestor[0])
        nested_helper = (
            outer_parent[3]
            if (monitor_replacement or native_research_intake)
            and aperitif_path == _DESKTOP_REPL
            and ancestor is not None
            and ancestor[3] == _DESKTOP_CHILD
            and outer_parent is not None
            and _NATIVE_DESKTOP_APERITIF.fullmatch(outer_parent[3])
            else None
        )
        chain: tuple[str, ...]
        roles: tuple[str, ...]
        if parent is not None and parent[3] == _DESKTOP_PARENT:
            chain = (_DESKTOP_CHILD, _DESKTOP_PARENT)
            roles = ("candidate", "desktop")
        elif nested_helper is not None:
            chain = (_DESKTOP_CHILD, _DESKTOP_REPL, _DESKTOP_CHILD, nested_helper, _DESKTOP_PARENT)
            roles = ("candidate", "repl", "ancestor_codex", "aperitif", "desktop")
        elif aperitif_chain:
            assert aperitif_path is not None
            chain = (_DESKTOP_CHILD, aperitif_path, _DESKTOP_PARENT)
            roles = ("candidate", "aperitif", "desktop")
        elif pinned_signatures is not None and aperitif_path == _AAPL_APERITIF:
            chain = (_DESKTOP_CHILD, _AAPL_APERITIF, _DESKTOP_PARENT)
            roles = ("candidate", "aperitif", "desktop")
        elif pinned_signatures is not None or native_research_intake:
            raise ResearchProcessDiagnosticError("HOST_IDENTITY_UNCONFIRMED")
        elif (
            formal_recovery
            and parent is not None
            and parent[3] == _DESKTOP_REPL
            and ancestor is not None
            and ancestor[3] == _DESKTOP_CHILD
        ):
            chain = (_DESKTOP_CHILD, _DESKTOP_REPL, _DESKTOP_CHILD, _DESKTOP_PARENT)
            roles = ("candidate", "repl", "ancestor_codex", "desktop")
        else:
            chain = (_DESKTOP_CHILD, _DESKTOP_REPL, _DESKTOP_NODE, _DESKTOP_CHILD, _DESKTOP_PARENT)
            roles = ("candidate", "repl", "node", "ancestor_codex", "desktop")
        ancestors: set[int] = set()
        for role, executable in zip(roles, chain, strict=True):
            row = host.get(pid)
            observed = (
                "missing"
                if row is None
                else {
                    _DESKTOP_CHILD: "codex",
                    _DESKTOP_PARENT: "chatgpt",
                    _DESKTOP_REPL: "repl",
                    _DESKTOP_NODE: "node",
                    _DESKTOP_APERITIF: "aperitif",
                }.get(row[3], "other")
            )

            def identity_error(reason: str) -> ResearchProcessDiagnosticError:
                return ResearchProcessDiagnosticError(
                    "HOST_IDENTITY_UNCONFIRMED",
                    reason=reason,
                    chain="direct" if len(chain) == 2 else "nested",
                    hop=role,
                    observed=observed,
                )

            if row is None:
                raise identity_error("ANCESTOR_MISSING")
            if pid in ancestors:
                raise identity_error("ANCESTOR_CYCLE")
            if row[1] != os.getuid():
                raise identity_error("OWNER_MISMATCH")
            if row[3] != executable:
                raise identity_error("EXECUTABLE_MISMATCH")
            ancestors.add(pid)
            if native_research_intake:
                signed_processes[pid] = (executable, (_NATIVE_INTAKE_IDENTIFIERS[role], ""))
                verified.add(pid)
            elif pinned_signatures is not None:
                signed_processes[pid] = (executable, pinned_signatures[executable])
                verified.add(pid)
            elif monitor_replacement and (
                aperitif_chain or nested_helper is not None or len(chain) == 2
            ):
                # Verify every distinct PID twice, bracketing the container scan.
                # No sharing of signatures between the two CLI processes.
                identifier = (
                    "node_repl"
                    if role == "repl"
                    else "codex"
                    if role == "ancestor_codex"
                    else _NATIVE_INTAKE_IDENTIFIERS[role]
                )
                signed_processes[pid] = (executable, (identifier, ""))
                verified.add(pid)
            elif aperitif_chain:
                if pid not in aperitif:
                    aperitif[pid] = (
                        executable,
                        _verify_aperitif_process(
                            output,
                            pid,
                            executable,
                            release_independent=monitor_replacement,
                            parallel_signatures=monitor_replacement,
                        ),
                    )
                verified.add(pid)
            elif pid not in verified:
                files = mappings(pid)
                if (
                    executable not in files["txt"]
                    or len(files["cwd"]) != 1
                    or not Path(files["cwd"][0]).is_absolute()
                    or any(part.startswith("nexus-codex-") for part in Path(files["cwd"][0]).parts)
                ):
                    raise ResearchProcessDiagnosticError("HOST_MAPPING_UNCONFIRMED")
                verified.add(pid)
            pid = row[0]

    def check_snapshot() -> None:
        after = snapshot()
        if candidates(after) != desktop:
            raise ResearchProcessDiagnosticError(
                "HOST_CHANGED_DURING_CHECK", issue=_ProcessCheckIssue.CANDIDATES_CHANGED
            )
        if any(after.get(pid) != host[pid] for pid in verified):
            raise ResearchProcessDiagnosticError(
                "HOST_CHANGED_DURING_CHECK", issue=_ProcessCheckIssue.PROCESS_CHANGED
            )

    if signed_processes:
        aperitif = signed_mappings()
    if desktop and not aperitif:
        check_snapshot()
    docker = "docker"
    # launchd's default PATH excludes Docker Desktop's installed CLI. Resolve
    # this existing dependency without inheriting a shell environment or
    # skipping any container inspection when it is unavailable.
    if (
        shutil.which(docker) is None
        and sys.platform == "darwin"
        and _MACOS_DOCKER_CLI.is_file()
        and os.access(_MACOS_DOCKER_CLI, os.X_OK)
    ):
        docker = str(_MACOS_DOCKER_CLI)
    containers = output(
        [
            docker,
            "ps",
            "--filter",
            "label=com.docker.compose.project=nexus-fosun-live",
            "--format",
            "{{.ID}}",
        ]
    ).splitlines()
    if not containers or any(re.fullmatch(r"[0-9a-f]{6,64}", row) is None for row in containers):
        raise ResearchProcessDiagnosticError("CONTAINER_LIST_UNCONFIRMED")
    for identity in containers:
        names = output([docker, "top", identity, "-eo", "pid,comm"]).splitlines()
        if len(names) < 2 or names[0].split() != ["PID", "COMMAND"]:
            raise ResearchProcessDiagnosticError("CONTAINER_PROCESSES_UNCONFIRMED")
        for line in names[1:]:
            parts = line.strip().split(None, 1)
            if len(parts) != 2 or not parts[0].isdigit():
                raise ResearchProcessDiagnosticError("CONTAINER_PROCESSES_UNCONFIRMED")
            if Path(parts[1]).name == "codex" or "codex_cli_bin" in parts[1]:
                raise ResearchProcessDiagnosticError(
                    "CONTAINER_PROCESSES_UNCONFIRMED", issue=_ProcessCheckIssue.RESEARCH_PROCESS
                )
    if signed_processes:
        after_mappings = signed_mappings()
        if after_mappings != aperitif:
            for pid, (executable, before) in aperitif.items():
                if pid in after_mappings and after_mappings[pid][0] == executable:
                    _require_stable_mapping(before, after_mappings[pid][1])
            raise ResearchProcessDiagnosticError("HOST_CHANGED_DURING_CHECK")
    if aperitif and not signed_processes:
        for pid, (executable, before) in aperitif.items():
            after = _verify_aperitif_process(
                output,
                pid,
                executable,
                release_independent=monitor_replacement,
                parallel_signatures=monitor_replacement,
            )
            _require_stable_mapping(before, after)
    if aperitif:
        check_snapshot()


def _row_hash(row: Base) -> str:
    keys: tuple[str, ...]
    if isinstance(row, ManualPaperRequest) and row.contract_version == 1:
        # v1 audit proofs predate 0084. Keep their exact original column set;
        # new pure-research metadata cannot revoke or broaden historical acceptance.
        if row.research_profile is not None:
            raise ValueError("MANUAL_RESULT_UNKNOWN")
        keys = (
            "id",
            "account_id",
            "candidate_batch_id",
            "model_config_id",
            "mode",
            "key_hash",
            "request_hash",
            "batch_hash",
            "model_hash",
            "requested_at",
            "created_at",
        )
    else:
        keys = tuple(item.key for item in row.__mapper__.column_attrs)
    values = {key: getattr(row, key) for key in keys}
    # The nullable 0113 extension was not part of historical SDK audit rows.
    # A real native profile must participate in the hash in its entirety.
    if isinstance(row, AgentModelConfigRecord) and values.get("platform_profile") is None:
        values.pop("platform_profile", None)
    return job_input_hash(json.loads(json.dumps(values, default=str)))


async def _require_partial_usage_proof(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    outputs: tuple[AgentResearchOutputRecord, ...],
    model: AgentModelConfigRecord,
) -> None:
    await _require_stage_usage_proof(session, run, outputs, model, initial=False)


async def _require_initial_usage_proof(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    outputs: tuple[AgentResearchOutputRecord, ...],
    model: AgentModelConfigRecord,
) -> None:
    try:
        await _require_stage_usage_proof(session, run, outputs, model, initial=True)
    except ValueError:
        raise ValueError(_BLOCKED) from None


async def _require_stage_usage_proof(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    outputs: tuple[AgentResearchOutputRecord, ...],
    model: AgentModelConfigRecord,
    *,
    initial: bool,
) -> None:
    """Verify known earlier stages without settling the unknown later invocation."""
    from nexus.api.research_stages import read_stage_trace

    roles = tuple(output for output in outputs if output.role is not None)
    terminal = tuple(output for output in outputs if output.role is None)
    if (
        run.status != "failed"
        or len(roles) not in ({0} if initial else {5, 7})
        or len(terminal) != 1
        or any(output.intent is not None for output in outputs)
        or any(output.status != "running" for output in roles)
        or terminal[0].status != "failed"
        or [output.sequence for output in outputs] != list(range(1, len(outputs) + 1))
        or outputs[-1] is not terminal[0]
        or terminal[0].payload.get("reason") != "model_usage_uncertain"
    ):
        raise ValueError(_BLOCKED)
    expected_stage: Literal["research", "critique", "synthesis"] = (
        "research" if initial else "critique" if len(roles) == 5 else "synthesis"
    )
    # Reuse the existing observation-only compiler. A current-code rendering
    # without an exact persisted request-hash match is never seal authority.
    from nexus.agents.codex_staged import StagedCodexCommittee
    from nexus.agents.execution_authority import load_frozen_evidence
    from nexus.agents.models import ResearchRequest
    from nexus.agents.synthesis import domain_evidence
    from nexus.ops.research_workload_inspection import (
        _inspection_committee,
        inspect_critique_request,
    )
    from nexus.settings import AgentRuntimeMode, EngineSettings

    committee = await _inspection_committee(
        session, EngineSettings(agent_runtime_mode=AgentRuntimeMode.CODEX_SDK), run, model=model
    )
    if not isinstance(committee, StagedCodexCommittee):
        raise ValueError(_BLOCKED)
    request = ResearchRequest(
        instrument_id=run.instrument_id,
        data_snapshot_id=run.data_snapshot_id,
        decision_time=run.decision_time,
    )
    inputs = await committee._inputs(request)
    evidence = await load_frozen_evidence(session, run, allow_fixture_evidence=False)
    identity = inspect_critique_request(
        committee,
        run=run,
        request=request,
        evidence_refs=tuple(domain_evidence(record) for record in evidence),
        inputs=inputs,
        records=outputs,
        stage=expected_stage,
    )
    if identity.get("status") != "request_hash_verified":
        raise ValueError(_BLOCKED)
    content = {
        "status": terminal[0].status,
        "role": None,
        "payload": terminal[0].payload,
        "intent": None,
    }
    digest = hashlib.sha256(
        json.dumps(content, sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()
    trace = await read_stage_trace(session, run)
    if terminal[0].content_hash != digest or trace is None or trace.status != "verified":
        raise ValueError(_BLOCKED)
    expected_complete = (
        set() if initial else {"research"} if len(roles) == 5 else {"research", "critique"}
    )
    if {stage.stage for stage in trace.stages if stage.status == "complete"} != expected_complete:
        raise ValueError(_BLOCKED)
    try:
        parsed = tuple(CommitteeRoleOutput.model_validate(output.payload) for output in roles)
        diagnostic = StageFailureDiagnostic.model_validate(terminal[0].payload.get("diagnostic"))
        stage_input = StageInputIdentity.model_validate(terminal[0].payload.get("stage_input"))
    except ValidationError:
        raise ValueError(_BLOCKED) from None
    known_input = sum(output.input_tokens for output in parsed)
    known_output = sum(output.output_tokens for output in parsed)
    stored_usage = (run.input_tokens, run.output_tokens)
    if (
        stored_usage != (known_input, known_output)
        and not (stored_usage == (None, None) and (known_input, known_output) == (0, 0))
    ) or (
        diagnostic.stage != expected_stage
        or diagnostic.boundary != "invocation"
        or stage_input.stage != expected_stage
        or (
            bool(parsed)
            and (
                not parsed[0].frozen_inputs_hash
                or stage_input.frozen_inputs_hash != parsed[0].frozen_inputs_hash
            )
        )
    ):
        raise ValueError(_BLOCKED)


async def _seal_manual_scope(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    now: datetime,
    reviewed_history: dict[str, dict[str, object]] | None = None,
) -> ManualPaperRequest | None:
    from nexus.paper.manual_preparation_close import preparation_closed
    from nexus.paper.manual_request import manual_request_for_cycle, read_manual_request

    target = await manual_request_for_cycle(session, cycle_id=cycle_id)
    rows = tuple(
        await session.scalars(
            select(ManualPaperRequest)
            .where(ManualPaperRequest.account_id == account_id)
            .order_by(ManualPaperRequest.id)
        )
    )
    for row in rows:
        view = await read_manual_request(session, row)
        if target is not None and row.id == target.id:
            if view.status not in {"active", "unavailable"} or view.cycle_id != cycle_id:
                raise ValueError(_BLOCKED)
        elif view.status in {"preparing", "active", "unknown"}:
            if view.status == "unknown":
                if await preparation_closed(session, row, now=now):
                    continue
                if (
                    target is None
                    and reviewed_history is not None
                    and row.contract_version in {3, 4}
                ):
                    digest, binding = await _verified_reviewed_history_binding(
                        session, row, now=now
                    )
                    if digest in reviewed_history:
                        raise ValueError(_BLOCKED)
                    reviewed_history[digest] = binding
                    continue
            raise ValueError(_BLOCKED)
    if target is not None and target.account_id != account_id:
        raise ValueError(_BLOCKED)
    if reviewed_history is not None and (
        target is not None or reviewed_history.keys() != _REVIEWED_INDEPENDENT_PROOFS
    ):
        raise ValueError(_BLOCKED)
    return target


async def _verified_reviewed_history_binding(
    session: AsyncSession, row: ManualPaperRequest, *, now: datetime
) -> tuple[str, dict[str, object]]:
    from nexus.paper.independent_unknown_acceptance import _audits, _validate

    audits = await _audits(session, row.id)
    if len(audits) != 1:
        raise ValueError(_BLOCKED)
    audit = audits[0]
    binding = {
        "request_id": str(row.id),
        "contract": row.contract_version,
        "audit_id": str(audit.id),
        "event_hash": audit.event_hash,
        "proof_hash": audit.payload.get("proof_hash"),
    }
    digest = job_input_hash(binding)
    if digest not in _REVIEWED_INDEPENDENT_PROOFS:
        raise ValueError(_BLOCKED)
    # The same validator as account recovery holds the original scope lock
    # through this maintenance transaction and refuses late or changed facts.
    if await _validate(session, row=row, audit=audit, now=now) != binding["proof_hash"]:
        raise ValueError(_BLOCKED)
    return digest, binding


def _reviewed_history_payload(
    seal: AuditEvent, reviewed: dict[str, dict[str, object]]
) -> dict[str, object]:
    return {
        "review": "NEXUS-SCHEDULED-SEAL-HISTORY-20261119-R1",
        "seal_event_id": str(seal.id),
        "seal_event_hash": seal.event_hash,
        "run_id": seal.payload["run_id"],
        "cycle_id": seal.payload["cycle_id"],
        "account_id": seal.payload["account_id"],
        "source_acceptances": [reviewed[digest] for digest in sorted(reviewed)],
    }


async def _require_reviewed_history_receipt(
    session: AsyncSession, run_id: UUID, reviewed: dict[str, dict[str, object]]
) -> None:
    rows = tuple(
        await session.scalars(
            select(AuditEvent).where(
                AuditEvent.action.in_((_ACTION, _REVIEWED_HISTORY_ACTION)),
                AuditEvent.payload["run_id"].as_string() == str(run_id),
            )
        )
    )
    seals = [row for row in rows if row.action == _ACTION]
    bindings = [row for row in rows if row.action == _REVIEWED_HISTORY_ACTION]
    if len(seals) != 1 or len(bindings) != 1:
        raise ValueError(_BLOCKED)
    seal, binding = seals[0], bindings[0]
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=binding.event_seq,
            occurred_at=binding.occurred_at,
            actor_id=binding.actor_id,
            action=binding.action,
            schema_version=binding.schema_version,
            payload=binding.payload,
        )
    )
    if (
        job_input_hash(seal.payload) != _REVIEWED_SEAL_PROOF
        or binding.actor_id != _ACTOR
        or binding.schema_version != _REVIEWED_HISTORY_SCHEMA
        or binding.chain_version != seal.chain_version
        or binding.event_seq != seal.event_seq + 1
        or binding.occurred_at != seal.occurred_at
        or binding.previous_hash != seal.event_hash
        or binding.payload != _reviewed_history_payload(seal, reviewed)
        or binding.canonical_event != canonical
        or binding.event_hash != audit_event_hash(seal.event_hash, canonical)
    ):
        raise ValueError(_BLOCKED)


@dataclass(frozen=True)
class _SealHistory:
    cycle_id: UUID
    events: tuple[AgentPaperCycleEventRecord, ...]
    research_events: tuple[AgentResearchEventRecord, ...]
    has_synthesis: bool
    has_outputs: bool


@dataclass(frozen=True)
class _SealRows:
    audit: AuditEvent
    previous: str | None
    reservation: AgentDailyBudgetReservationRecord
    job: Job
    attempt: JobAttempt
    lease: JobLease
    history: _SealHistory | None = None


_SealLookup = Callable[[AsyncSession, UUID], _SealRows | None]
_seal_rows: ContextVar[_SealLookup | None] = ContextVar("history_seal_rows", default=None)


async def _load_seal_history(
    session: AsyncSession, rows: dict[UUID, _SealRows]
) -> dict[UUID, _SealHistory]:
    # The original receipt supplies lookup keys only. Its payload, every event
    # and the resulting proof hash are still checked by the ordinary readers.
    cycles: dict[UUID, UUID] = {}
    for rid, row in rows.items():
        payload = row.audit.payload
        if not isinstance(payload, dict) or payload.get("run_id") != str(rid):
            continue
        try:
            cid = UUID(str(payload.get("cycle_id")))
        except ValueError:
            continue
        if str(cid) == payload["cycle_id"]:
            cycles[rid] = cid
    if not 2 <= len(cycles) <= 200:
        return {}

    by_cycle: dict[UUID, list[AgentPaperCycleEventRecord]] = {c: [] for c in cycles.values()}
    by_run: dict[UUID, list[AgentResearchEventRecord]] = {r: [] for r in cycles}
    # Bounds limit prefetch only. Never validate a truncated stream, nor
    # exclude events based on status, sequence or time.
    event = AgentPaperCycleEventRecord
    cap = 8 * len(by_cycle)
    events = tuple(
        await session.scalars(
            select(event)
            .where(event.cycle_id.in_(tuple(by_cycle)))
            .order_by(event.cycle_id, event.sequence)
            .limit(cap + 1)
        )
    )
    if len(events) > cap:
        return {}
    for item in events:
        if item.cycle_id not in by_cycle:
            return {}
        by_cycle[item.cycle_id].append(item)

    research = AgentResearchEventRecord
    cap = 8 * len(by_run)
    research_events = tuple(
        await session.scalars(
            select(research)
            .where(research.run_id.in_(tuple(by_run)))
            .order_by(research.run_id, research.sequence)
            .limit(cap + 1)
        )
    )
    if len(research_events) > cap:
        return {}
    for fact in research_events:
        if fact.run_id not in by_run:
            return {}
        by_run[fact.run_id].append(fact)

    # Both membership queries cover all rows. Never fetch large output
    # payloads speculatively: any hit keeps the full ordered output reader.
    synthesis = AgentPortfolioSynthesisRunRecord.cycle_id
    output = AgentResearchOutputRecord.run_id
    synthesis_ids = set(
        await session.scalars(
            select(synthesis)
            .where(synthesis.in_(tuple(by_cycle)))
            .distinct()
            .limit(len(by_cycle) + 1)
        )
    )
    output_ids = set(
        await session.scalars(
            select(output).where(output.in_(tuple(by_run))).distinct().limit(len(by_run) + 1)
        )
    )
    if not synthesis_ids <= by_cycle.keys() or not output_ids <= by_run.keys():
        return {}
    return {
        rid: _SealHistory(
            cid, tuple(by_cycle[cid]), tuple(by_run[rid]), cid in synthesis_ids, rid in output_ids
        )
        for rid, cid in cycles.items()
    }


@asynccontextmanager
async def history_seal_rows(session: AsyncSession, ids: set[UUID]) -> AsyncIterator[None]:
    """Fetch original rows once. Every consumer still replays all proof checks."""
    from nexus.agents.paper_context import current_daily_sec_parses

    scope = current_daily_sec_parses(session)
    if not 2 <= len(ids) <= 200 or scope is None:
        yield
        return
    previous = aliased(AuditEvent)
    run_key = AuditEvent.payload["run_id"].as_string()
    rows = await session.execute(
        select(
            run_key,
            AuditEvent,
            previous.event_hash,
            AgentDailyBudgetReservationRecord,
            Job,
            JobAttempt,
            JobLease,
        )
        .select_from(AuditEvent)
        .outerjoin(previous, previous.event_seq == AuditEvent.event_seq - 1)
        .outerjoin(
            AgentDailyBudgetReservationRecord,
            AgentDailyBudgetReservationRecord.run_id.cast(String) == run_key,
        )
        .outerjoin(
            Job,
            (Job.payload["run_id"].as_string() == run_key)
            & (Job.job_type == "agent.paper.research"),
        )
        .outerjoin(JobAttempt, JobAttempt.job_id == Job.id)
        .outerjoin(JobLease, JobLease.job_id == Job.id)
        .where(AuditEvent.action == _ACTION, run_key.in_([str(rid) for rid in ids]))
        .limit(len(ids) + 1)
    )
    by_run: dict[str, _SealRows | None] = {}
    # Missing rows, duplicates or overflow use the original independent
    # queries. Never collapse extra job/attempt rows with unique() or LIMIT 1.
    if len(loaded := rows.all()) <= len(ids):
        for key, audit, prior, budget, job, attempt, lease in loaded:
            if key in by_run or budget is None or job is None or attempt is None or lease is None:
                by_run[key] = None
            else:
                by_run[key] = _SealRows(audit, prior, budget, job, attempt, lease)

    def lookup(owner: AsyncSession, rid: UUID) -> _SealRows | None:
        if owner is not session or current_daily_sec_parses(session) is not scope:
            return None
        value = by_run.get(str(rid))
        if value is not None:
            history = value.history
            for entity in (
                value.audit,
                value.reservation,
                value.job,
                value.attempt,
                value.lease,
                *(history.events if history else ()),
                *(history.research_events if history else ()),
            ):
                state = inspect(entity)
                if (
                    not isinstance(state, InstanceState)
                    or state.session is not session.sync_session
                    or not state.persistent
                    or state.expired
                    or state.modified
                    or state.expired_attributes
                    or state.unloaded
                ):
                    by_run.pop(str(rid), None)
                    return None
        return value

    usable = {rid: row for rid in ids if (row := lookup(session, rid)) is not None}
    for rid, history in (await _load_seal_history(session, usable)).items():
        by_run[str(rid)] = replace(usable[rid], history=history)

    token = _seal_rows.set(lookup)
    try:
        yield
    finally:
        by_run.clear()
        _seal_rows.reset(token)


def _prefetched(session: AsyncSession, rid: UUID, read_only: bool) -> _SealRows | None:
    get = _seal_rows.get()
    return get(session, rid) if read_only and get is not None else None


def _prefetched_history(
    session: AsyncSession, cycle_id: UUID, run_id: UUID, read_only: bool
) -> _SealHistory | None:
    batch = _prefetched(session, run_id, read_only)
    if batch is None or batch.history is None:
        return None
    history = batch.history
    if (
        history.cycle_id != cycle_id
        or batch.audit.payload.get("cycle_id") != str(cycle_id)
        or batch.audit.payload.get("run_id") != str(run_id)
        or batch.reservation.run_id != run_id
        or not isinstance(batch.job.payload, dict)
        or batch.job.payload.get("run_id") != str(run_id)
        or batch.attempt.job_id != batch.job.id
        or batch.lease.job_id != batch.job.id
        or any(e.cycle_id != cycle_id for e in history.events)
        or any(e.run_id != run_id for e in history.research_events)
    ):
        return None
    return history


async def _legacy_proof(
    session: AsyncSession,
    *,
    cycle_id: UUID,
    run_id: UUID,
    now: datetime,
    same_day: bool = False,
    expired_attempt: bool = False,
    read_only: bool = False,
    _empty_monitor_account: UUID | None = None,
) -> tuple[dict[str, object], TerminalProof | None]:
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    if (
        cycle is None
        or (expired_attempt and not same_day)
        or not cycle.execution_locked
        or cycle.decision_time > now
        or (same_day and cycle.decision_time.date() != now.date())
        or (not same_day and cycle.decision_time.date() >= now.date())
    ):
        raise ValueError(_BLOCKED)
    history = _prefetched_history(session, cycle_id, run_id, read_only)
    events = (
        history.events
        if history is not None
        else tuple(
            await session.scalars(
                select(AgentPaperCycleEventRecord)
                .where(AgentPaperCycleEventRecord.cycle_id == cycle_id)
                .order_by(AgentPaperCycleEventRecord.sequence)
            )
        )
    )
    prior = None
    run_ids: set[UUID] = set()
    for sequence, event in enumerate(events, 1):
        if (
            event.sequence != sequence
            or event.from_status != prior
            or event.occurred_at > now
            or event.to_status not in {"prepared", "researching", "failed", "unavailable"}
            or event.event_hash
            != canonical_cycle_event_hash(
                cycle_id=cycle_id,
                sequence=sequence,
                from_status=cast(CycleStatus | None, prior),
                to_status=cast(CycleStatus, event.to_status),
                result_code=event.result_code,
                fact_ids=event.fact_ids,
                occurred_at=event.occurred_at,
            )
        ):
            raise ValueError(_BLOCKED)
        raw = event.fact_ids.get("research_run_ids", [])
        if not isinstance(raw, list):
            raise ValueError(_BLOCKED)
        try:
            run_ids.update(UUID(str(item)) for item in raw)
        except (ValueError, TypeError):
            raise ValueError(_BLOCKED) from None
        prior = event.to_status
    if (
        prior not in {"failed", "unavailable"}
        or not 1 <= len(run_ids) <= 5
        or run_id not in run_ids
    ):
        raise ValueError(_BLOCKED)
    has_synthesis = (
        history.has_synthesis
        if history is not None
        else await session.scalar(
            select(AgentPortfolioSynthesisRunRecord.id)
            .where(AgentPortfolioSynthesisRunRecord.cycle_id == cycle_id)
            .limit(1)
        )
        is not None
    )
    if has_synthesis:
        raise ValueError(_BLOCKED)
    run = await session.get(AgentResearchRunRecord, run_id, with_for_update=not read_only)
    if run is None or (
        run.status not in {"prepared", "failed"}
        or (same_day and run.status != "failed")
        or run.settled_cost_usd is not None
        or run.retry_count != 0
        or run.actor_id != "local-agent-paper-cycle"
        or run.idempotency_key != f"agent-paper:{cycle_id}:{run.instrument_id}"
        or run.decision_time != cycle.decision_time
    ):
        raise ValueError(_BLOCKED)
    model = await session.get(AgentModelConfigRecord, run.model_config_id)
    reservation_query = select(AgentDailyBudgetReservationRecord).where(
        AgentDailyBudgetReservationRecord.run_id == run_id
    )
    batch = _prefetched(session, run_id, read_only)
    reservation = (
        batch.reservation
        if batch
        else await session.scalar(
            reservation_query if read_only else reservation_query.with_for_update()
        )
    )
    if (
        model is None
        or reservation is None
        or model.config_hash != run.model_hash
        or model.version != run.pricing_version
        or model.max_tool_calls != 0
        or reservation.settled_usd is not None
        or reservation.pricing_version != run.pricing_version
        or reservation.reserved_usd != run.reserved_cost_usd
    ):
        raise ValueError(_BLOCKED)
    from nexus.agents.paper_context import current_daily_sec_parses
    from nexus.agents.platform_native import native_platform_semantics, read_native_allocation
    from nexus.agents.platform_profile import sol_business_model_matches
    from nexus.agents.research_stages.catalog import uses_current_stage_schema

    # A frozen read checks the exact formal owner, job and live route in the
    # mandatory terminal proof below. Writers keep their independent observations.
    native = sol_business_model_matches(model)
    bind_at_terminal = (
        read_only
        and native
        and current_daily_sec_parses(session) is not None
        and await uses_current_stage_schema(session)
    )
    try:
        if bind_at_terminal or (_empty_monitor_account is not None and not read_only):
            if not native:
                raise ValueError(_BLOCKED)
            await read_native_allocation(session, run=run)
            platform = True
        else:
            platform = await native_platform_semantics(session, run, model)
    except ValueError:
        raise ValueError(_BLOCKED) from None
    if platform:
        # The original allocation and immutable price profile are verified above.
        # Disposition never turns unknown usage into zero or releases a paid hold.
        if reservation.state != "reserved" or run.reserved_cost_usd != model.worst_case_cost_usd:
            raise ValueError(_BLOCKED)
    elif (
        getattr(model, "platform_profile", None) is not None
        or (
            run.pricing_version not in ACTIONABLE_CONFIG_VERSIONS
            and not formal_preparation_model_matches(model)
        )
        or (model.model_id != MODEL_ID and not sdk_astra_model_matches(model))
        or model.input_usd_per_million != 0
        or model.output_usd_per_million != 0
        or run.reserved_cost_usd != 0
        or reservation.state not in {"reserved", "released"}
    ):
        raise ValueError(_BLOCKED)
    if run.pricing_version not in ACTIONABLE_CONFIG_VERSIONS:
        from nexus.paper.agent_cycle import _require_cycle_candidate_profile

        try:
            await _require_cycle_candidate_profile(
                session,
                cycle=cycle,
                candidate_stage_capacity=False,
                formal_stage_capacity=True,
                expected_formal_model_id=run.model_config_id,
                now=cycle.decision_time,
            )
        except ValueError:
            raise ValueError(_BLOCKED) from None
    jobs_query = select(Job).where(
        Job.job_type == "agent.paper.research",
        Job.payload["run_id"].as_string() == str(run_id),
    )
    if _empty_monitor_account is not None and not read_only:
        jobs_query = jobs_query.execution_options(populate_existing=True)
    batch = _prefetched(session, run_id, read_only)
    jobs = (
        (batch.job,)
        if batch
        else tuple(await session.scalars(jobs_query if read_only else jobs_query.with_for_update()))
    )
    if len(jobs) != 1:
        raise ValueError(_BLOCKED)
    job = jobs[0]
    expected = research_run_job_input_hash(run)
    if (
        job.status not in {"failed", "dead_letter"}
        or job.finished_at is None
        or job.finished_at > now
        or job.payload != {"run_id": str(run_id)}
        or job.input_hash != expected
        or job.scope_id != str(run.instrument_id)
        or job.effective_at != run.decision_time
        or job.retry_policy != "automatic_safe"
        or job.max_attempts != 1
        or job.attempt_count != 1
        or job.manual_retry_count != 0
    ):
        raise ValueError(_BLOCKED)
    attempts = (
        (batch.attempt,)
        if batch
        else tuple(await session.scalars(select(JobAttempt).where(JobAttempt.job_id == job.id)))
    )
    leases = (
        (batch.lease,)
        if batch
        else tuple(await session.scalars(select(JobLease).where(JobLease.job_id == job.id)))
    )
    history = _prefetched_history(session, cycle_id, run_id, read_only)
    outputs = (
        ()
        if history is not None and not history.has_outputs
        else tuple(
            await session.scalars(
                select(AgentResearchOutputRecord)
                .where(AgentResearchOutputRecord.run_id == run_id)
                .order_by(AgentResearchOutputRecord.sequence)
            )
        )
    )
    if (
        len(attempts) != 1
        or len(leases) != 1
        or attempts[0].outcome not in {"failed", "lost"}
        or attempts[0].finished_at is None
        or attempts[0].finished_at > now
        or leases[0].expires_at > now
        or attempts[0].lease_token != leases[0].lease_token
        or attempts[0].fence_token != leases[0].fence_token
        or attempts[0].attempt_no != job.attempt_count
    ):
        raise ValueError(_BLOCKED)
    history = _prefetched_history(session, cycle_id, run_id, read_only)
    research_events = (
        history.research_events
        if history is not None
        else tuple(
            await session.scalars(
                select(AgentResearchEventRecord)
                .where(AgentResearchEventRecord.run_id == run_id)
                .order_by(AgentResearchEventRecord.sequence)
            )
        )
    )
    from nexus.agents.research_stages.proof import read_terminal_proof
    from nexus.agents.research_stages.protocol import ProtocolRejected

    try:
        if _empty_monitor_account is None and bind_at_terminal:
            stage_proof = await read_terminal_proof(
                session,
                run_id=run.id,
                now=now,
                expected_owner=(cycle_id, "formal"),
                expected_job_id=job.id,
            )
        elif _empty_monitor_account is None:
            stage_proof = await read_terminal_proof(session, run_id=run.id, now=now)
        else:
            from nexus.agents.research_stages.proof import _read_empty_formal_hold

            if not platform or cycle.account_id != _empty_monitor_account:
                raise ValueError(_BLOCKED)
            stage_proof = await _read_empty_formal_hold(
                session,
                run_id=run.id,
                now=now,
                cycle_id=cycle_id,
                job_id=job.id,
                account_id=_empty_monitor_account,
            )
    except ProtocolRejected:
        raise ValueError(_BLOCKED) from None
    if platform and stage_proof is None:
        raise ValueError(_BLOCKED)
    if stage_proof is not None:
        # Selected identities prove their frozen lower bound from stage facts;
        # stopped publication need not have emitted legacy per-role outputs.
        if stage_proof.known or (
            _empty_monitor_account is None and not stage_proof.cleanup_confirmed
        ):
            raise ValueError(_BLOCKED)
        if (expired_attempt and not stage_proof.orphan) or (
            same_day and not expired_attempt and stage_proof.orphan
        ):
            raise ValueError(_BLOCKED)
        if any(output.role is not None for output in outputs):
            await _require_partial_usage_proof(session, run, outputs, model)
        elif any(output.status != "failed" or output.intent is not None for output in outputs):
            raise ValueError(_BLOCKED)
    elif expired_attempt:
        from nexus.paper.research_orphan_proof import require_expired_research_proof

        if not formal_preparation_model_matches(model):
            raise ValueError(_BLOCKED)
        await require_expired_research_proof(
            session,
            run=run,
            reservation=reservation,
            job=job,
            attempt=attempts[0],
            lease=leases[0],
            outputs=outputs,
            events=research_events,
            now=now,
        )
    elif any(output.role is not None for output in outputs):
        await _require_partial_usage_proof(session, run, outputs, model)
    elif same_day:
        await _require_initial_usage_proof(session, run, outputs, model)
    elif (
        run.input_tokens is not None
        or run.output_tokens is not None
        or any(output.status != "failed" or output.intent is not None for output in outputs)
    ):
        raise ValueError(_BLOCKED)
    facts: dict[str, object] = {
        **(
            {"closure_policy": "same_day_expired_attempt_v1"}
            if expired_attempt
            else {"closure_policy": "same_day_terminal_failure_v1"}
            if same_day
            else {}
        ),
        "account_id": str(cycle.account_id),
        "cycle_id": str(cycle_id),
        "run_id": str(run_id),
        "usage": "unknown",
        "disposition": "execution_closed_without_usage_settlement",
        "fact_hash": job_input_hash(
            {
                "rows": [
                    _row_hash(row)
                    for row in (
                        cycle,
                        run,
                        model,
                        reservation,
                        job,
                        *attempts,
                        *leases,
                        *outputs,
                        *research_events,
                    )
                ],
                "cycle_events": [event.event_hash for event in events],
            }
        ),
    }
    return facts, stage_proof


async def legacy_research_sealed(
    session: AsyncSession, *, cycle_id: UUID, run_id: UUID, now: datetime, read_only: bool = False
) -> bool:
    batch = _prefetched(session, run_id, read_only)
    rows = (
        (batch.audit,)
        if batch
        else tuple(
            await session.scalars(
                select(AuditEvent).where(
                    AuditEvent.action == _ACTION,
                    AuditEvent.payload["run_id"].as_string() == str(run_id),
                )
            )
        )
    )
    if not rows:
        return False
    if len(rows) != 1:
        raise ValueError(_BLOCKED)
    row = rows[0]
    if (
        row.schema_version not in {_SCHEMA, _SAME_DAY_SCHEMA, _EXPIRED_SCHEMA}
        or row.occurred_at > now
    ):
        raise ValueError(_BLOCKED)
    from nexus.agents.research_stages.protocol import evidence_digest

    same_day = row.schema_version in {_SAME_DAY_SCHEMA, _EXPIRED_SCHEMA}
    empty = row.payload.get("stage_chain_hash") == evidence_digest([])
    proof = await _proof(
        session,
        cycle_id=cycle_id,
        run_id=run_id,
        now=row.occurred_at if same_day or empty else now,
        verified_terminal=empty,
        same_day=same_day,
        expired_attempt=row.schema_version == _EXPIRED_SCHEMA,
        read_only=read_only,
    )
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=row.event_seq,
            occurred_at=row.occurred_at,
            actor_id=row.actor_id,
            action=row.action,
            schema_version=row.schema_version,
            payload=row.payload,
        )
    )
    batch = _prefetched(session, run_id, read_only)
    previous = (
        batch.previous
        if batch
        else await session.scalar(
            select(AuditEvent.event_hash).where(AuditEvent.event_seq == row.event_seq - 1)
        )
    )
    if (
        row.actor_id != _ACTOR
        or row.payload != proof
        or row.occurred_at > now
        or row.chain_version != "audit_jcs_sha256_v1"
        or row.canonical_event != canonical
        or row.event_hash != audit_event_hash(row.previous_hash, canonical)
        or row.previous_hash != ("0" * 64 if row.event_seq == 1 else previous)
    ):
        raise ValueError(_BLOCKED)
    return True


async def read_verified_terminal_seal(
    session: AsyncSession, *, account_id: UUID, cycle_id: UUID, run_id: UUID, now: datetime
) -> HistorySealReceipt | None:
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    if cycle is None or cycle.account_id != account_id:
        raise ValueError(_BLOCKED)
    if await legacy_research_sealed(
        session, cycle_id=cycle_id, run_id=run_id, now=now, read_only=True
    ):
        return HistorySealReceipt(sealed_research=1, replayed=True)
    return None


def require_aapl_seal_scope(account_id: UUID, cycle_id: UUID, run_id: UUID) -> None:
    if (
        job_input_hash(
            {"account_id": str(account_id), "cycle_id": str(cycle_id), "run_id": str(run_id)}
        )
        != _AAPL_SCOPE
    ):
        raise ValueError(_BLOCKED)


async def _require_aapl_reserved(session: AsyncSession, run_id: UUID) -> None:
    held = await session.scalar(
        select(AgentDailyBudgetReservationRecord)
        .where(AgentDailyBudgetReservationRecord.run_id == run_id)
        .execution_options(populate_existing=True)
    )
    if (
        held is None
        or held.state != "reserved"
        or held.business_date != date(2026, 11, 23)
        or held.reserved_usd != Decimal("2.12192")
        or held.settled_usd is not None
    ):
        raise ValueError(_BLOCKED)


async def read_aapl_monitor_seal(
    session: AsyncSession, *, account_id: UUID, now: datetime, read_only: bool
) -> AuditEvent | None:
    """Recover the exact append-only authorization for a restricted successor."""
    rows = (
        await session.scalars(
            select(AuditEvent).where(
                AuditEvent.action == _AAPL_RECOVERY_ACTION,
                AuditEvent.payload["account_id"].as_string() == str(account_id),
            )
        )
    ).all()
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError(_BLOCKED)
    row = rows[0]
    data = row.payload
    run_id = UUID(str(data["run_id"]))
    cycle_id = UUID(str(data["cycle_id"]))
    require_aapl_seal_scope(account_id, cycle_id, run_id)
    seal = await session.get(AuditEvent, UUID(str(data["seal_event_id"])))
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=row.event_seq,
            occurred_at=row.occurred_at,
            actor_id=row.actor_id,
            action=row.action,
            schema_version=row.schema_version,
            payload=data,
        )
    )
    if (
        seal is None
        or seal.action != _ACTION
        or seal.schema_version != _SCHEMA
        or seal.payload.get("run_id") != str(run_id)
        or seal.payload.get("usage") != "unknown"
        or seal.payload.get("staged_protocol") != "research-stages-v1"
        or seal.event_hash != data.get("seal_event_hash")
        or row.actor_id != _ACTOR
        or row.schema_version != _AAPL_RECOVERY_SCHEMA
        or row.chain_version != seal.chain_version
        or row.event_seq != seal.event_seq + 1
        or row.occurred_at != seal.occurred_at
        or row.occurred_at > now
        or row.previous_hash != seal.event_hash
        or row.canonical_event != canonical
        or row.event_hash != audit_event_hash(seal.event_hash, canonical)
        or not await legacy_research_sealed(
            session, cycle_id=cycle_id, run_id=run_id, now=now, read_only=read_only
        )
    ):
        raise ValueError(_BLOCKED)
    await _require_aapl_reserved(session, run_id)
    return row


async def require_history_seal_day(session: AsyncSession, now: datetime) -> None:
    actual = await session.scalar(text("SELECT clock_timestamp()"))
    if (
        not isinstance(actual, datetime)
        or actual.utcoffset() is None
        or now.utcoffset() is None
        or actual < now
        or actual.astimezone(UTC).date() != now.astimezone(UTC).date()
    ):
        raise ValueError(_BLOCKED)


async def seal_failed_research(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    run_ids: tuple[UUID, ...],
    now: datetime,
    accept_unknown_usage: bool,
    same_day: bool = False,
    expired_attempt: bool = False,
    with_reviewed_independent_history: bool = False,
    verified_terminal_history: bool = False,
    aapl_monitor_origin: tuple[str, str] | None = None,
    native_settings: EngineSettings | None = None,
) -> HistorySealReceipt:
    if (
        accept_unknown_usage is not True
        or type(same_day) is not bool
        or type(expired_attempt) is not bool
        or type(with_reviewed_independent_history) is not bool
        or type(verified_terminal_history) is not bool
        or (
            verified_terminal_history
            and (with_reviewed_independent_history or expired_attempt or len(run_ids) != 1)
        )
        or (expired_attempt and not same_day)
        or (aapl_monitor_origin is not None and (not verified_terminal_history or same_day))
        or not 1 <= len(run_ids) <= 5
        or len(set(run_ids)) != len(run_ids)
    ):
        raise ValueError("MANUAL_REQUEST_INVALID")
    require_processes_quiet: Callable[[], None] = require_research_processes_quiescent
    if native_settings is not None:
        if (
            not verified_terminal_history
            or same_day
            or aapl_monitor_origin is not None
            or native_settings.agent_paper_account_id != account_id
        ):
            raise ValueError(_BLOCKED)
        require_processes_quiet = partial(
            require_research_intake_processes_quiescent, native_settings
        )
    elif aapl_monitor_origin is not None:
        require_aapl_seal_scope(account_id, cycle_id, run_ids[0])
        if any(re.fullmatch(r"[a-f0-9]{64}", value) is None for value in aapl_monitor_origin):
            raise ValueError(_BLOCKED)
        require_processes_quiet = require_aapl_intake_processes_quiescent
    await lock_portfolio_account(session, account_id)
    cycle = await session.get(AgentPaperCycleRecord, cycle_id, with_for_update=True)
    if cycle is None or cycle.account_id != account_id:
        raise ValueError(_BLOCKED)
    if aapl_monitor_origin is not None:
        await _require_aapl_reserved(session, run_ids[0])
    if verified_terminal_history:
        from nexus.agents.research_usage import require_research_accounting_clear
        from nexus.backtest.universe import universe_definition_parse_scope
        from nexus.market.current_identity import identity_parse_scope
        from nexus.paper.manual_request import inspect_recovery_terminal_holds
        from nexus.research.artifact_read_scope import artifact_read_scope
        from nexus.research.identity_sources import identity_source_parse_scope
        from nexus.workbench.evidence_read_scope import evidence_read_scope

        if await legacy_research_sealed(session, cycle_id=cycle_id, run_id=run_ids[0], now=now):
            if (
                aapl_monitor_origin is not None
                and await read_aapl_monitor_seal(
                    session, account_id=account_id, now=now, read_only=False
                )
                is None
            ):
                raise ValueError(_BLOCKED)
            return HistorySealReceipt(sealed_research=1, replayed=True)
        if (
            await session.scalar(text("SHOW transaction_read_only")) != "off"
            or await session.scalar(text("SHOW transaction_isolation")) != "read committed"
        ):
            raise ValueError(_BLOCKED)
        await require_history_seal_day(session, now)
        await _require_stopped_native_cycle_scope(
            session, cycle_id=cycle_id, run_id=run_ids[0], read_only=False
        )
        with (
            identity_parse_scope(),
            identity_source_parse_scope(),
            artifact_read_scope(session),
            evidence_read_scope(session),
            universe_definition_parse_scope(),
        ):
            holds = await inspect_recovery_terminal_holds(
                session,
                account_id=account_id,
                now=now,
                read_only=False,
                _verified_terminal_cycle=cycle_id,
                _batch_research_history=True,
            )
        # Only the exact stopped native cycle may have unsealed siblings.
        for sibling in holds:
            await _require_stopped_native_cycle_scope(
                session, cycle_id=cycle_id, run_id=sibling, read_only=False
            )
        if run_ids[0] not in holds:
            raise ValueError(_BLOCKED)
        await require_research_accounting_clear(session)
    reviewed: dict[str, dict[str, object]] | None = None
    if with_reviewed_independent_history:
        if (
            not same_day
            or expired_attempt
            or len(run_ids) != 1
            or job_input_hash(
                {
                    "account_id": str(account_id),
                    "cycle_id": str(cycle_id),
                    "run_id": str(run_ids[0]),
                }
            )
            != _REVIEWED_SEAL_IDENTITY
            or await session.scalar(text("SHOW transaction_read_only")) != "off"
            or await session.scalar(text("SHOW transaction_isolation")) != "read committed"
        ):
            raise ValueError(_BLOCKED)
        reviewed = {}
    if expired_attempt:
        from nexus.paper.manual_request import manual_request_for_cycle, read_manual_request

        sealed = [
            await legacy_research_sealed(session, cycle_id=cycle_id, run_id=run_id, now=now)
            for run_id in run_ids
        ]
        if all(sealed):
            target = await manual_request_for_cycle(session, cycle_id=cycle_id)
            if target is None or (
                target.account_id == account_id
                and (await read_manual_request(session, target)).status == "unavailable"
            ):
                # A verified historical receipt does not require today's legitimate
                # producer to stop. No closing, cancellation or new audit is done.
                return HistorySealReceipt(sealed_research=len(run_ids), replayed=True)
    manual = None
    if not verified_terminal_history:
        manual = await _seal_manual_scope(
            session, account_id=account_id, cycle_id=cycle_id, now=now, reviewed_history=reviewed
        )
        projection = await load_paper_projection(session, account_id=account_id, as_of=now)
        await require_activation_projection_unoccupied(
            session, account_id=account_id, projection=projection
        )
    require_processes_quiet()
    if reviewed is not None:
        recorded_at = await session.scalar(text("SELECT clock_timestamp()"))
        if not isinstance(recorded_at, datetime) or recorded_at < now:
            raise ValueError(_BLOCKED)
        now = recorded_at
    new = 0
    for run_id in run_ids:
        if await legacy_research_sealed(session, cycle_id=cycle_id, run_id=run_id, now=now):
            if reviewed is not None:
                await _require_reviewed_history_receipt(session, run_id, reviewed)
            continue
        proof = await _proof(
            session,
            cycle_id=cycle_id,
            run_id=run_id,
            now=now,
            same_day=same_day,
            expired_attempt=expired_attempt,
            verified_terminal=verified_terminal_history,
        )
        if reviewed is not None and job_input_hash(proof) != _REVIEWED_SEAL_PROOF:
            raise ValueError(_BLOCKED)
        if verified_terminal_history and (
            proof.get("usage") != "unknown" or proof.get("staged_protocol") != "research-stages-v1"
        ):
            raise ValueError(_BLOCKED)
        seal = await append_audit_event(
            session,
            actor_id=_ACTOR,
            action=_ACTION,
            schema_version=_EXPIRED_SCHEMA
            if expired_attempt
            else _SAME_DAY_SCHEMA
            if same_day
            else _SCHEMA,
            payload=proof,
            occurred_at=now,
        )
        if reviewed is not None:
            await append_audit_event(
                session,
                actor_id=_ACTOR,
                action=_REVIEWED_HISTORY_ACTION,
                schema_version=_REVIEWED_HISTORY_SCHEMA,
                payload=_reviewed_history_payload(seal, reviewed),
                occurred_at=now,
            )
        if aapl_monitor_origin is not None:
            await append_audit_event(
                session,
                actor_id=_ACTOR,
                action=_AAPL_RECOVERY_ACTION,
                schema_version=_AAPL_RECOVERY_SCHEMA,
                payload={
                    "account_id": str(account_id),
                    "cycle_id": str(cycle_id),
                    "run_id": str(run_id),
                    "seal_event_id": str(seal.id),
                    "seal_event_hash": seal.event_hash,
                    "clean_stop": aapl_monitor_origin[0],
                    "monitor_hold": aapl_monitor_origin[1],
                },
                occurred_at=now,
            )
        new += 1
    if manual is not None:
        from nexus.paper.manual_request import close_failed_manual_request

        # Native cancellation proves zero attempts/outputs/leases before writing
        # zero usage for untouched siblings. Any failure rolls back the seal too.
        await close_failed_manual_request(session, request_id=manual.id, cancel_unused=True)
    if same_day or verified_terminal_history:
        # Recheck after proof/audit work, before returning to the CLI's commit fence.
        require_processes_quiet()
    if verified_terminal_history:
        await require_history_seal_day(session, now)
    return HistorySealReceipt(sealed_research=len(run_ids), replayed=new == 0)


async def _proof(
    session: AsyncSession,
    *,
    cycle_id: UUID,
    run_id: UUID,
    now: datetime,
    same_day: bool = False,
    expired_attempt: bool = False,
    read_only: bool = False,
    verified_terminal: bool = False,
) -> dict[str, object]:
    from typing import cast

    from nexus.agents.research_stages.public import _history_proof

    empty_account = None
    if verified_terminal and await _empty_stopped_terminal(
        session, cycle_id=cycle_id, run_id=run_id
    ):
        from nexus.paper.manual_request import manual_request_for_cycle
        from nexus.paper.synthesis_usage_acceptance import _require_original_scheduled_claim

        cycle = await session.get(AgentPaperCycleRecord, cycle_id)
        if (
            cycle is None
            or expired_attempt
            or await manual_request_for_cycle(session, cycle_id=cycle_id) is not None
        ):
            raise ValueError(_BLOCKED)
        await _require_stopped_native_cycle_scope(
            session, cycle_id=cycle_id, run_id=run_id, read_only=read_only
        )
        await _require_original_scheduled_claim(session, cycle, until=now)
        empty_account = cycle.account_id
    from nexus.paper.manual_request import account_history_evidence_scope

    with account_history_evidence_scope(session) if empty_account is not None else nullcontext():
        return cast(
            dict[str, object],
            await _history_proof(
                session,
                cycle_id=cycle_id,
                run_id=run_id,
                now=now,
                same_day=same_day,
                expired_attempt=expired_attempt,
                read_only=read_only,
                _empty_monitor_account=empty_account,
            ),
        )


async def _empty_stopped_terminal(session: AsyncSession, *, cycle_id: UUID, run_id: UUID) -> bool:
    from nexus.agents.research_stages.proof_rows import display_owner, member_rows, unstaged_route

    # An immutable workbench snapshot may already disprove an empty terminal.
    # A possible match still needs the exact stopped scope and inflight check.
    if display_owner(session) is not None:
        member = member_rows(session, run_id)
        if unstaged_route(session, run_id) is not None or (
            member is not None
            and (member.terminal["known"] is True or member.terminal["evidence"] != [])
        ):
            return False
    return bool(
        await session.scalar(
            text("""
                SELECT 1 FROM research_stage_terminal t
                JOIN research_stage_member m USING (run_id)
                JOIN research_stage_scope s ON s.id=m.scope_id
                WHERE t.run_id=:run AND NOT t.known AND t.evidence='[]'::jsonb
                  AND s.id=:cycle AND s.cycle_id=s.id AND s.stopped
                  AND research_stage_inflight(s.id)=0
            """),
            {"run": run_id, "cycle": cycle_id},
        )
    )


async def prove_recovery_terminal_hold(
    session: AsyncSession,
    *,
    cycle_id: UUID,
    run_id: UUID,
    now: datetime,
    read_only: bool,
    _sdk_monitor_account: UUID | None = None,
) -> None:
    """Prove stopped native execution without accepting or settling its usage."""
    from nexus.paper.manual_request import manual_request_for_cycle

    if await manual_request_for_cycle(session, cycle_id=cycle_id) is not None:
        raise ValueError(_BLOCKED)
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    if cycle is None:
        raise ValueError(_BLOCKED)
    run = await session.get(AgentResearchRunRecord, run_id) if _sdk_monitor_account else None
    if run is not None and sdk_astra_model_matches(
        await session.get(AgentModelConfigRecord, run.model_config_id)
    ):
        if cycle.account_id != _sdk_monitor_account:
            raise ValueError(_BLOCKED)
        await _require_stopped_sdk_monitor_scope(
            session, cycle=cycle, run=run, now=now, read_only=read_only
        )
    else:
        await _require_stopped_native_cycle_scope(
            session, cycle_id=cycle_id, run_id=run_id, read_only=read_only
        )
        # The original failed terminal selects this shape before proof validation.
        # Never mint a seal or treat an empty authorization set as cleanup.
        if _sdk_monitor_account == cycle.account_id and await _empty_stopped_terminal(
            session, cycle_id=cycle_id, run_id=run_id
        ):
            from nexus.paper.synthesis_usage_acceptance import _require_original_scheduled_claim

            try:
                await _require_original_scheduled_claim(session, cycle, until=now)
            except ValueError:
                raise ValueError(_BLOCKED) from None
            await _legacy_proof(
                session,
                cycle_id=cycle_id,
                run_id=run_id,
                now=now,
                same_day=cycle.decision_time.date() == now.date(),
                read_only=read_only,
                _empty_monitor_account=cycle.account_id,
            )
            return
    proof = await _proof(
        session,
        cycle_id=cycle_id,
        run_id=run_id,
        now=now,
        same_day=cycle.decision_time.date() == now.date(),
        read_only=read_only,
    )
    if proof.get("usage") != "unknown" or proof.get("staged_protocol") != "research-stages-v1":
        raise ValueError(_BLOCKED)


async def _require_stopped_sdk_monitor_scope(
    session: AsyncSession,
    *,
    cycle: AgentPaperCycleRecord,
    run: AgentResearchRunRecord,
    now: datetime,
    read_only: bool,
) -> None:
    """Observe a stopped scheduled SDK execution. Never a disposition or send permit."""
    from nexus.ops.astra_subscription import sdk_configured
    from nexus.paper.synthesis_usage_acceptance import _require_original_scheduled_claim
    from nexus.settings import EngineSettings

    settings = session.info.get("engine_settings")
    if (
        not isinstance(settings, EngineSettings)
        or not sdk_configured(settings)
        or settings.agent_paper_account_id != cycle.account_id
        or settings.agent_paper_candidate_batch_id != cycle.candidate_batch_id
        or settings.agent_paper_formal_model_config_id != run.model_config_id
    ):
        raise ValueError(_BLOCKED)
    await _require_original_scheduled_claim(session, cycle, until=now)
    # A NULL Platform binding also exists on older SDK routes. Require the
    # precise 0162 owner and its original subscription proof, not live credit.
    statement = """
        SELECT s.id FROM research_stage_scope s
        WHERE s.id=:cycle AND s.cycle_id=s.id AND s.stopped
          AND s.request_id IS NULL AND s.increment_id IS NULL AND s.comparison_id IS NULL
          AND research_stage_inflight(s.id)=0
          AND EXISTS (
              SELECT 1 FROM research_stage_member m
              JOIN research_stage_route rt USING (run_id, job_id, scope_id)
              JOIN research_stage_terminal t ON t.run_id=m.run_id
              JOIN jobs j ON j.id=m.job_id
              JOIN agent_research_runs r ON r.id=m.run_id
              JOIN agent_daily_budget_reservations b ON b.run_id=m.run_id
              JOIN routine_budget_credits c ON c.run_id=r.id AND c.budget_day=b.business_date
              JOIN routine_budget_scopes g ON g.id=c.scope_id AND g.budget_day=c.budget_day
              WHERE m.scope_id=s.id AND m.run_id=:run AND rt.kind='formal'
                AND rt.platform_binding IS NULL AND j.status='failed'
                AND r.status='failed' AND r.model_config_id=:model AND r.settled_cost_usd IS NULL
                AND NOT t.known AND t.closed_at<=:now
                AND EXISTS (SELECT FROM research_stage_authorization a
                            WHERE a.run_id=r.id AND a.stage=1 AND a.authorized_at<=t.closed_at)
                AND b.state='reserved' AND b.reserved_usd=0 AND b.settled_usd IS NULL
                AND g.account_id=:account AND g.batch_id=:batch AND g.model_id=r.model_config_id
                AND g.maximum=0 AND c.maximum=0 AND c.task='research:'||r.instrument_id::text
                AND public.routine_budget_owner_valid(g.id,c.task,r.id,c.maximum) IS TRUE
                AND (SELECT count(*)=1 AND bool_and(
                           a.actor_id='research-monitor'
                       AND a.schema_version='sdk_astra_subscription_v1'
                       AND a.occurred_at=g.created_at AND a.created_at<=:now
                       AND a.payload->>'proof_sha256' ~ '^[0-9a-f]{64}$'
                       AND a.payload=jsonb_build_object('scope_id',g.id::text,
                           'proof_sha256',a.payload->>'proof_sha256'))
                     FROM audit_events a
                     WHERE a.action='research.routine_budget.sdk_subscription'
                       AND a.payload->>'scope_id'=g.id::text)
          )
    """
    try:
        scope = await session.scalar(
            text(statement if read_only else statement + " FOR UPDATE NOWAIT"),
            {
                "cycle": cycle.id,
                "run": run.id,
                "now": now,
                "model": run.model_config_id,
                "account": cycle.account_id,
                "batch": cycle.candidate_batch_id,
            },
        )
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) == "55P03":
            raise ValueError(_BLOCKED) from None
        raise
    if scope != cycle.id:
        raise ValueError(_BLOCKED)


async def _require_stopped_native_cycle_scope(
    session: AsyncSession, *, cycle_id: UUID, run_id: UUID, read_only: bool
) -> None:
    statement = """
        SELECT s.id FROM research_stage_scope s
        WHERE s.id=:cycle AND s.cycle_id=s.id AND s.stopped
          AND s.request_id IS NULL AND s.increment_id IS NULL AND s.comparison_id IS NULL
          AND EXISTS (
              SELECT 1 FROM research_stage_member m
              JOIN research_stage_route r USING (run_id, job_id, scope_id)
              JOIN jobs j ON j.id=m.job_id
              WHERE m.scope_id=s.id AND m.run_id=:run AND r.kind='formal'
                AND jsonb_typeof(r.platform_binding)='object' AND j.status='failed'
          )
    """
    try:
        scope = await session.scalar(
            text(statement if read_only else statement + " FOR UPDATE NOWAIT"),
            {"cycle": cycle_id, "run": run_id},
        )
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) == "55P03":
            raise ValueError(_BLOCKED) from None
        raise
    if scope != cycle_id:
        raise ValueError(_BLOCKED)
