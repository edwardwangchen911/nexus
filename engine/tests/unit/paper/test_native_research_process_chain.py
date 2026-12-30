"""Native intake requires the same two independent proofs for every signed desktop PID."""

import json
import subprocess
from collections import Counter
from decimal import Decimal
from threading import Lock, local
from types import SimpleNamespace
from uuid import UUID

import pytest
from nexus.agents.astra_sdk_profile import SDK_ASTRA_MODEL
from nexus.paper import history_seal as seal
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment

_CLI = "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex"
_REPL = "/Applications/ChatGPT.app/Contents/Resources/cua_node/bin/node_repl"
_HELPER = (
    "/Applications/ChatGPT.app/Contents/Frameworks/Codex Framework.framework/"
    "Versions/158.0.8127.89/Helpers/Codex (Aperitif).app/Contents/MacOS/Codex (Aperitif)"
)
_APP = "/Applications/ChatGPT.app/Contents/MacOS/ChatGPT"
_IDENTIFIERS = {
    _CLI: "codex",
    _REPL: "node_repl",
    _HELPER: "com.openai.codex.helper",
    _APP: "com.openai.codex",
}
_BRIDGE = (_CLI, _REPL, _CLI, _HELPER, _APP)
_BIRTH = "Mon Oct 12 10:00:00 2026"


def _settings():
    # No environment, credential store or service. Exercise the real subscription selector.
    return EngineSettings.model_construct(
        environment=Environment.DEVELOPMENT,
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        database_url=None,
        provider_jobs_enabled=False,
        openai_api_key=None,
        openai_extraction_model=SDK_ASTRA_MODEL,
        openai_reasoning_model=SDK_ASTRA_MODEL,
        agent_paper_formal_model_config_id=UUID(int=1),
        agent_daily_budget_usd=Decimal("43"),
    )


class Desktop:
    def __init__(self, monkeypatch, paths=_BRIDGE, fault=None, hop=0):
        self.paths = dict(enumerate(paths, start=300))
        self.target = 300 + hop
        self.fault = fault
        self.phase = 0
        self.snapshots = 0
        self.calls = Counter()
        self.lock = Lock()
        self.thread = local()
        self.inodes = {path: pid + 100 for pid, path in self.paths.items()}
        self.inodes.update({"/test/work": 701, "/test/other": 702, "/test/nexus-codex-job": 703})
        self.verify = seal._verify_aperitif_process
        monkeypatch.setattr(seal, "os", SimpleNamespace(getuid=lambda: 502))
        monkeypatch.setattr(seal, "shutil", SimpleNamespace(which=lambda _: "/test/docker"))
        monkeypatch.setattr(
            seal,
            "subprocess",
            SimpleNamespace(
                run=self.run,
                SubprocessError=subprocess.SubprocessError,
                TimeoutExpired=subprocess.TimeoutExpired,
            ),
        )
        monkeypatch.setattr(seal, "_aperitif_file_identity", self.identity)
        monkeypatch.setattr(seal, "_verify_aperitif_process", self.verify_pid)

    def identity(self, path):
        changed = self.phase and self.fault == "inode" and str(path) == self.paths[self.target]
        return (17, self.inodes[str(path)] + int(changed), 10, 20, 30)

    def snapshot(self):
        self.snapshots += 1
        rows = []
        for pid, path in self.paths.items():
            parent = pid + 1 if pid + 1 in self.paths else 1
            uid, birth = 502, _BIRTH
            if self.target == pid:
                if self.fault == "owner" or self.phase and self.fault == "changed_owner":
                    uid = 503
                if self.phase and self.fault == "pid_reuse":
                    birth = "Mon Oct 12 10:00:01 2026"
                if self.phase and self.fault == "reparent":
                    parent = 777
                if self.phase and self.fault == "disappeared":
                    continue
                if self.phase and self.fault == "path_changed":
                    path = "/test/other"
            rows.append(f"{pid} {parent} {uid} {birth} {path}")
        if self.fault == "other" or self.phase and self.fault == "late":
            rows.append(f"888 1 502 {_BIRTH} /test/research/codex")
        return "\n".join(rows)

    def mapping(self, pid):
        path = self.paths[pid]
        cwd = "/test/work"
        if pid == self.target:
            if self.fault == "research_cwd":
                cwd = "/test/nexus-codex-job"
            if self.phase and self.fault == "cwd":
                cwd = "/test/other"
        inode = self.identity(path)[1]
        if pid == self.target and self.fault == "wrong_inode":
            inode += 1
        return (
            f"p{pid}\0\nftxt\0D0x11\0i{inode}\0n{path}\0\n"
            f"fcwd\0D0x11\0i{self.inodes[cwd]}\0n{cwd}\0\n"
        )

    def verify_pid(self, output, pid, executable, **kwargs):
        # Both CLI processes map the same file. Attribute each disk call to its own
        # verifier even when the command runs on an independent executor thread.
        assert executable == self.paths[pid]
        phase = self.phase

        def checked(command):
            assert self.phase == phase
            kind = "mapping"
            if command[0] == "/usr/bin/codesign":
                kind = "live" if command[-1].isdecimal() else "disk"
                requirement = (
                    f'-R=anchor apple generic and identifier "{_IDENTIFIERS[executable]}" and '
                    'certificate leaf[subject.OU] = "2DC432GLL2"'
                )
                assert command[1:] == [
                    "--verify",
                    "--strict",
                    requirement,
                    str(pid) if kind == "live" else executable,
                ]
            else:
                assert command[0] == "/usr/sbin/lsof" and command[4] == str(pid)
            with self.lock:
                self.calls[phase, pid, kind] += 1
            self.thread.pid = pid
            return output(command)

        return self.verify(checked, pid, executable, **kwargs)

    def run(self, command, **kwargs):
        assert kwargs == dict(capture_output=True, text=True, timeout=5, check=False)
        if command[0] == "/bin/ps":
            result = self.snapshot()
        elif command[0] == "/usr/sbin/lsof":
            result = self.mapping(int(command[4]))
        elif command[0] == "/usr/bin/codesign":
            if self.fault in ("live", "disk", "late_live", "late_disk"):
                disk = self.fault.endswith("disk")
                target = self.paths[self.target] if disk else str(self.target)
                if (
                    self.thread.pid == self.target
                    and self.phase == self.fault.startswith("late_")
                    and command[-1] == target
                ):
                    return subprocess.CompletedProcess(command, 1, "", "/test/private")
            result = ""
        elif command[:2] == ["docker", "ps"]:
            assert self.phase == 0 and self.snapshots == 1
            result = "abc123\n"
        else:
            assert command == ["docker", "top", "abc123", "-eo", "pid,comm"]
            assert self.phase == 0
            self.phase = 1
            result = "PID COMMAND\n1 python\n"
            if self.fault == "container":
                result += "2 codex\n"
        return subprocess.CompletedProcess(command, 0, result, "")


@pytest.mark.parametrize("paths", [(_CLI, _APP), (_CLI, _HELPER, _APP), _BRIDGE])
def test_native_intake_proves_each_pid_around_container_inspection(monkeypatch, paths):
    host = Desktop(monkeypatch, paths)
    seal.require_research_intake_processes_quiescent(_settings())
    assert host.snapshots == 2 and host.phase == 1
    assert host.calls == {
        (phase, pid, kind): count
        for phase in (0, 1)
        for pid in host.paths
        for kind, count in (("mapping", 2), ("live", 1), ("disk", 1))
    }


@pytest.mark.parametrize("hop", range(5))
@pytest.mark.parametrize(
    "fault,code",
    [
        ("owner", "HOST_IDENTITY_UNCONFIRMED"),
        ("changed_owner", "HOST_CHANGED_DURING_CHECK"),
        ("pid_reuse", "HOST_CHANGED_DURING_CHECK"),
        ("reparent", "HOST_CHANGED_DURING_CHECK"),
        ("path_changed", "HOST_CHANGED_DURING_CHECK"),
        ("disappeared", "HOST_CHANGED_DURING_CHECK"),
        ("research_cwd", "HOST_MAPPING_UNCONFIRMED"),
        ("wrong_inode", "HOST_MAPPING_UNCONFIRMED"),
        ("cwd", "HOST_CHANGED_DURING_CHECK"),
        ("inode", "HOST_CHANGED_DURING_CHECK"),
        ("live", "HOST_SIGNATURE_UNCONFIRMED"),
        ("disk", "HOST_SIGNATURE_UNCONFIRMED"),
        ("late_live", "HOST_SIGNATURE_UNCONFIRMED"),
        ("late_disk", "HOST_SIGNATURE_UNCONFIRMED"),
    ],
)
def test_native_intake_rejects_failure_at_each_bridge_hop(monkeypatch, fault, code, hop):
    Desktop(monkeypatch, fault=fault, hop=hop)
    with pytest.raises(seal.ResearchProcessDiagnosticError) as failure:
        seal.require_research_intake_processes_quiescent(_settings())
    assert failure.value.code == code
    details = failure.value.safe_diagnostics()
    if code == "HOST_SIGNATURE_UNCONFIRMED":
        assert details["diagnostic_signature"] == (
            "executable_file" if fault.endswith("disk") else "running_process"
        )
    assert "/test/" not in json.dumps(details) and "/Applications/" not in json.dumps(details)


@pytest.mark.parametrize(
    "paths",
    [
        (_CLI, _REPL, _CLI, _APP),
        (_CLI, _REPL, _CLI, "/bin/sh", _HELPER, _APP),
        (_CLI, _REPL, _CLI, _HELPER, "/bin/sh", _APP),
        (_CLI, _REPL, _HELPER, _APP),
        (_CLI, "/tmp/node_repl", _CLI, _HELPER, _APP),
        (_CLI, _REPL, _CLI, _HELPER.replace("158.0.", "158.00."), _APP),
        (_CLI, _REPL, _CLI, _HELPER.replace("158.0.", "158."), _APP),
        (_CLI, _REPL, _CLI, _HELPER.replace("158.0.", "158.1.0."), _APP),
        (_CLI, _REPL, _CLI, _HELPER.replace("158.0.8127.89", "Current"), _APP),
        (_CLI, _REPL, _CLI, _HELPER.replace("/Applications/", "/tmp/Applications/"), _APP),
    ],
)
def test_native_intake_requires_exact_signed_bridge_shape(monkeypatch, paths):
    host = Desktop(monkeypatch, paths)
    with pytest.raises(seal.ResearchProcessDiagnosticError) as failure:
        seal.require_research_intake_processes_quiescent(_settings())
    assert failure.value.code == "HOST_IDENTITY_UNCONFIRMED" and not host.calls


@pytest.mark.parametrize(
    "fault,code",
    [
        ("other", "HOST_IDENTITY_UNCONFIRMED"),
        ("late", "HOST_CHANGED_DURING_CHECK"),
        ("container", "CONTAINER_PROCESSES_UNCONFIRMED"),
    ],
)
def test_signed_bridge_cannot_hide_another_research_process(monkeypatch, fault, code):
    Desktop(monkeypatch, fault=fault)
    with pytest.raises(seal.ResearchProcessDiagnosticError) as failure:
        seal.require_research_intake_processes_quiescent(_settings())
    assert failure.value.code == code


@pytest.mark.parametrize(
    "gate",
    [
        seal.require_research_processes_quiescent,
        seal.require_formal_recovery_processes_quiescent,
        seal.require_aapl_intake_processes_quiescent,
    ],
)
def test_bridge_does_not_extend_other_entry_points(monkeypatch, gate):
    Desktop(monkeypatch)
    with pytest.raises(seal.ResearchProcessDiagnosticError):
        gate()


@pytest.mark.parametrize("phase", [0, 1])
def test_live_signature_timeout_never_starts_same_pid_file_or_retries(monkeypatch, phase):
    host = Desktop(monkeypatch)
    original = host.run

    def timeout(command, **kwargs):
        if (
            command[0] == "/usr/bin/codesign"
            and command[-1] == str(host.target)
            and host.phase == phase
        ):
            assert kwargs["timeout"] == 5
            raise subprocess.TimeoutExpired("private", 5)
        return original(command, **kwargs)

    monkeypatch.setattr(seal.subprocess, "run", timeout)
    with pytest.raises(seal.ResearchProcessDiagnosticError) as failure:
        seal.require_research_intake_processes_quiescent(_settings())
    details = failure.value.safe_diagnostics()
    assert failure.value.code == "HOST_SIGNATURE_UNCONFIRMED"
    assert details["diagnostic_signature"] == "running_process"
    assert details["diagnostic_issue"] == "timeout"
    assert host.phase == phase
    assert host.calls[phase, host.target, "live"] == 1
    assert host.calls[phase, host.target, "disk"] == 0
