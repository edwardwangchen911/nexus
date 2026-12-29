"""Exercise the real adapter with an isolated launchctl executable, never launchd."""

import fcntl
import json
import os
import plistlib
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[4]
SOURCE = ROOT / "scripts/macos/agent-paper-loop-service.py"
LABEL = f"gui/{os.getuid()}/com.nexus.agent-paper-loop"
RUNTIME = str(Path(sys.executable).resolve())
SERVICE_WORKING_DIRECTORY = str(Path(RUNTIME).parent)


def _executable(path: Path, source: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!{sys.executable}\n" + source)
    path.chmod(0o755)


def _service_root(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    root = tmp_path / "repo"
    home = tmp_path / "home"
    (home / "Library/Logs").mkdir(parents=True)
    script = root / "scripts/macos" / SOURCE.name
    script.parent.mkdir(parents=True)
    shutil.copy2(SOURCE, script)
    (root / "infra").mkdir()
    (root / "infra/compose.yaml").touch()
    (root / "infra/.env.test").write_text("AGENT_RUNTIME_MODE=codex_sdk\n")
    (root / ".gitignore").write_text("infra/.env*\n.secrets/\n")
    subprocess.run(["git", "init", "-q", str(root)], check=True, capture_output=True)
    control, state, record = [tmp_path / name for name in ("control", "state", "calls")]
    control.write_text("{}")
    state.write_text("{}")
    common = (
        "import json, os, plistlib, sys\nfrom pathlib import Path\n"
        f"record = Path({str(record)!r})\ncontrol = Path({str(control)!r})\n"
        "options = json.loads(control.read_text())\n"
        "def log(kind, args):\n"
        "    with record.open('a') as f: f.write(json.dumps([kind, *args]) + '\\n')\n"
    )
    _executable(
        root / ".venv/bin/nexus-engine-agent-paper-loop",
        common
        + """
log('engine', sys.argv[1:])
if options.get('record_launcher'):
    log('prefix', [sys.prefix])
if '--service-startup-preflight' in sys.argv: sys.exit(options.get('preflight_exit', 0))
log('environment', sorted(os.environ))
sys.exit(options.get('run_exit', 0))
""",
    )
    (root / ".venv/pyvenv.cfg").write_text(
        f"home = {Path(RUNTIME).parent}\ninclude-system-site-packages = false\n"
    )
    _executable(
        tmp_path / "bin/launchctl",
        common
        + f"state = Path({str(state)!r})\n"
        + """
job = json.loads(state.read_text())
action = sys.argv[1]
log('launchctl', sys.argv[1:])
if action == 'bootstrap':
    with open(sys.argv[3], 'rb') as f: job = plistlib.load(f)
    job['state'] = 'inactive'
elif action == 'kickstart':
    job['state'] = options.get('kickstart_state', 'running')
    for field in ('exit', 'pid'):
        if field in options: job[field] = options[field]
    state.write_text(json.dumps(job))
    sys.exit(options.get('kickstart_exit', 0))
elif action == 'print':
    if not job: sys.exit(113)
    if job['state'] == 'error': sys.exit(64)
    display_state = {'delayed_config_error': 'running', 'config_error': 'not running'}
    print('state = ' + display_state.get(job['state'], job['state']))
    if 'pid' in job: print('pid = ' + str(job['pid']))
    indent = options.get('indent', '')
    print(indent + 'working directory = ' + job['WorkingDirectory'])
    print(indent + 'arguments = {')
    for arg in job['ProgramArguments']: print(indent + '\\t' + arg)
    print(indent + '}')
    if options.get('duplicate_owner'):
        print(indent + 'working directory = ' + job['WorkingDirectory'])
    print('environment = {\\n\\tCANARY => private-launchctl-canary\\n}')
    if 'exit' in job and not options.get('stop_exit_unreported'):
        if not job.pop('hide_exit_once', False):
            print('last exit code = ' + str(job['exit']))
    if job['state'] == 'config_error': print('last exit code = 78: EX_CONFIG')
    if job['state'] == 'delayed_config_error': job['state'] = 'config_error'
elif action == 'kill':
    job['state'] = 'inactive'
    job['exit'] = options.get('stop_exit', 0)
    job['hide_exit_once'] = options.get('stop_exit_delayed', False)
elif action == 'bootout': job = {}
state.write_text(json.dumps(job))
""",
    )
    return root, {
        **os.environ,
        "HOME": str(home),
        "PATH": f"{tmp_path / 'bin'}:/usr/bin:/bin",
    }


def _invoke(root, environment, action, *extra):
    return subprocess.run(
        [
            sys.executable,
            str(root / "scripts/macos" / SOURCE.name),
            action,
            "--repo-root",
            str(root),
            "--env-file",
            "infra/.env.test",
            "--project-name",
            "nexus-test",
            *extra,
        ],
        cwd=root,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
    )


def _calls(root):
    path = root.parent / "calls"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


@pytest.mark.parametrize("busy", [False, True])
def test_normal_stopped_service_reaches_preparation_process_guard(tmp_path, monkeypatch, busy):
    from types import SimpleNamespace

    from nexus.paper import manual_preparation_close as close

    root, environment = _service_root(tmp_path)
    assert json.loads(_invoke(root, environment, "stop").stdout)["status"] == "stopped"
    calls = []

    def inspect(command, **kwargs):
        return subprocess.run(command, env=environment, **kwargs)

    def quiescent():
        calls.append(True)
        if busy:
            raise ValueError("research producer still active")

    monkeypatch.setattr(
        close,
        "subprocess",
        SimpleNamespace(
            run=inspect,
            TimeoutExpired=subprocess.TimeoutExpired,
            SubprocessError=subprocess.SubprocessError,
        ),
    )
    monkeypatch.setattr(close, "require_research_processes_quiescent", quiescent)
    if busy:
        with pytest.raises(close.PreparationCloseDiagnosticError) as caught:
            close.require_preparation_producers_stopped(root, root / "infra/.env.test")
        assert caught.value.stage == "research_processes"
        assert caught.value.code == "QUIESCENCE_UNCONFIRMED"
    else:
        close.require_preparation_producers_stopped(root, root / "infra/.env.test")
    assert calls == [True]


def _register(root, *, state="running", legacy=False, exit_code=None):
    args = [RUNTIME, str(root / "scripts/macos" / SOURCE.name), "run"]
    if not legacy:
        args += [
            "--repo-root",
            str(root),
            "--env-file",
            str(root / "infra/.env.test"),
            "--project-name",
            "nexus-test",
        ]
    job = {
        "state": state,
        "ProgramArguments": args,
        "WorkingDirectory": str(root) if legacy else SERVICE_WORKING_DIRECTORY,
    }
    if exit_code is not None:
        job["exit"] = exit_code
    (root.parent / "state").write_text(json.dumps(job))
    return job


def test_start_binds_exact_config_and_repeated_start_is_idempotent(tmp_path):
    root, env = _service_root(tmp_path)
    result = _invoke(root, env, "start")
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["status"] == "started"
    assert _calls(root)[:2] == [
        ["launchctl", "print", LABEL],
        [
            "engine",
            "--service-startup-preflight",
            "--repo-root",
            str(root),
            "--env-file",
            str(root / "infra/.env.test"),
        ],
    ]
    path = root / ".secrets/nexus-agent-paper/service.plist"
    service = plistlib.loads(path.read_bytes())
    assert service["ProgramArguments"] == [
        RUNTIME,
        str(root / "scripts/macos" / SOURCE.name),
        "run",
        "--repo-root",
        str(root),
        "--env-file",
        str(root / "infra/.env.test"),
        "--project-name",
        "nexus-test",
    ]
    assert service["WorkingDirectory"] == SERVICE_WORKING_DIRECTORY
    log_directory = Path(env["HOME"]) / "Library/Logs/nexus-agent-paper"
    assert service["StandardOutPath"] == str(log_directory / "service.stdout.log")
    assert service["StandardErrorPath"] == str(log_directory / "service.stderr.log")
    assert stat.S_IMODE(log_directory.stat().st_mode) == 0o700
    assert stat.S_IMODE((log_directory / "service.stdout.log").stat().st_mode) == 0o600
    assert stat.S_IMODE((log_directory / "service.stderr.log").stat().st_mode) == 0o600
    assert service["KeepAlive"] is False and service["RunAtLoad"] is False
    assert "EnvironmentVariables" not in service
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    before, count = path.stat().st_mtime_ns, len(_calls(root))
    assert _invoke(root, env, "start").returncode == 0
    assert _calls(root)[count:] == [["launchctl", "print", LABEL]]
    assert path.stat().st_mtime_ns == before


def test_start_binds_the_exact_checkout_revision_to_launchd(tmp_path):
    root, env = _service_root(tmp_path)
    subprocess.run(["git", "-C", str(root), "add", "."], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(root),
            "-c",
            "user.name=NEXUS Test",
            "-c",
            "user.email=nexus-test@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "test fixture",
        ],
        check=True,
    )
    revision = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    result = _invoke(root, env, "start")

    assert result.returncode == 0, result.stdout + result.stderr
    service = plistlib.loads((root / ".secrets/nexus-agent-paper/service.plist").read_bytes())
    assert service["EnvironmentVariables"] == {"NEXUS_RELEASE_REVISION": revision}

    run_result = _invoke(root, env, "run")

    assert run_result.returncode == 0, run_result.stdout + run_result.stderr
    assert any(
        call[0] == "environment" and "NEXUS_RELEASE_REVISION" in call[1:] for call in _calls(root)
    )


def test_service_control_lock_serializes_launchd_owner_mutations(tmp_path):
    root, env = _service_root(tmp_path)
    lock_directory = Path(env["HOME"]) / "Library" / "Application Support" / "NEXUS" / "runtime"
    lock_directory.mkdir(mode=0o700, parents=True)
    descriptor = os.open(
        lock_directory / "agent-paper-service-control.lock",
        os.O_RDWR | os.O_CREAT,
        0o600,
    )
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)

        result = _invoke(root, env, "start")

        assert result.returncode == 1
        assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_CONTROL_BUSY"}
        assert _calls(root) == []
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


@pytest.mark.parametrize("action", ["start", "status", "stop"])
@pytest.mark.parametrize("different", ["repo", "env", "project", "script", "cwd"])
def test_owner_mismatch_has_zero_mutation_or_signal(tmp_path, action, different):
    root, env = _service_root(tmp_path)
    job = _register(root)
    if different == "cwd":
        job["WorkingDirectory"] = str(tmp_path / "other")
    else:
        index = {"repo": 4, "env": 6, "project": 8, "script": 1}[different]
        job["ProgramArguments"][index] = str(tmp_path / "other")
    state = root.parent / "state"
    state.write_text(json.dumps(job))
    before = state.read_bytes()
    result = _invoke(root, env, action)
    assert result.returncode == 1
    assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_OWNER_MISMATCH"}
    assert _calls(root) == [["launchctl", "print", LABEL]]
    assert not (root / ".secrets").exists()
    assert state.read_bytes() == before
    assert "private-launchctl-canary" not in result.stdout + result.stderr


@pytest.mark.parametrize("action", ["status", "stop"])
@pytest.mark.parametrize("different", [None, "script", "cwd"])
def test_legacy_requires_both_script_and_cwd_proof(tmp_path, action, different):
    root, env = _service_root(tmp_path)
    job = _register(root, legacy=True)
    if different == "cwd":
        job["WorkingDirectory"] = str(tmp_path / "other")
    elif different == "script":
        job["ProgramArguments"][1] = str(tmp_path / "other/scripts/macos" / SOURCE.name)
    (root.parent / "state").write_text(json.dumps(job))
    result = _invoke(root, env, action)
    assert result.returncode == (0 if different is None else 1)
    if different:
        assert json.loads(result.stdout)["error_code"] == "AGENT_PAPER_SERVICE_OWNER_MISMATCH"
        assert _calls(root) == [["launchctl", "print", LABEL]]
    elif action == "stop":
        assert _calls(root)[-1] == ["launchctl", "bootout", LABEL]
        assert _invoke(root, env, "start").returncode == 0
        assert (
            json.loads((root.parent / "state").read_text())["ProgramArguments"][-1] == "nexus-test"
        )


def test_start_never_replaces_legacy_or_exit_75_registration(tmp_path):
    root, env = _service_root(tmp_path)
    _register(root, legacy=True)
    assert _invoke(root, env, "start").returncode == 1
    _register(root, state="inactive", exit_code=75)
    result = _invoke(root, env, "start")
    assert result.returncode == 1
    assert json.loads(result.stdout)["error_code"] == "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"
    assert _calls(root) == [["launchctl", "print", LABEL]] * 2


def test_start_does_not_report_an_inactive_failed_registration_as_running(tmp_path):
    root, env = _service_root(tmp_path)
    _register(root, state="inactive", exit_code=1)

    result = _invoke(root, env, "start")

    assert result.returncode == 1
    assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_START_FAILED"}
    assert _calls(root) == [["launchctl", "print", LABEL]]


@pytest.mark.parametrize("exit_code", [None, 0])
def test_start_kickstarts_same_owner_after_clean_inactive_exit(tmp_path, exit_code):
    root, env = _service_root(tmp_path)
    _register(root, state="inactive", exit_code=exit_code)

    result = _invoke(root, env, "start")

    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout) == {
        "label": "com.nexus.agent-paper-loop",
        "status": "started",
    }
    assert _calls(root) == [
        ["launchctl", "print", LABEL],
        [
            "engine",
            "--service-startup-preflight",
            "--repo-root",
            str(root),
            "--env-file",
            str(root / "infra/.env.test"),
        ],
        ["launchctl", "kickstart", LABEL],
        ["launchctl", "print", LABEL],
    ]


def test_start_requires_the_kickstarted_registration_to_be_running(tmp_path):
    root, env = _service_root(tmp_path)
    (root.parent / "control").write_text(json.dumps({"kickstart_state": "inactive"}))

    result = _invoke(root, env, "start")

    assert result.returncode == 1
    assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_START_FAILED"}
    assert (root / ".secrets/nexus-agent-paper/service.plist").is_file()
    assert not any(call[1] == "bootout" for call in _calls(root))


@pytest.mark.parametrize("initial", ["running", "inactive"])
def test_exit_75_survives_repeated_stop_until_explicit_acknowledgement(tmp_path, initial):
    root, env = _service_root(tmp_path)
    _register(root, state=initial, exit_code=75 if initial == "inactive" else None)
    (root.parent / "control").write_text(json.dumps({"stop_exit": 75}))
    for _ in range(2):
        result = _invoke(root, env, "stop")
        assert result.returncode == 1
        assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"}
    calls = _calls(root)
    assert not any(call[1] == "bootout" for call in calls)
    assert sum(call[1] == "kill" for call in calls) == (initial == "running")
    result = _invoke(root, env, "stop", "--acknowledge-unconfirmed")
    assert result.returncode == 0, result.stdout + result.stderr
    assert _calls(root)[len(calls) :] == [
        ["launchctl", "print", LABEL],
        ["launchctl", "bootout", LABEL],
    ]


def test_inactive_nonzero_exit_requires_explicit_acknowledgement(tmp_path):
    root, env = _service_root(tmp_path)
    _register(root, state="inactive", exit_code=1)

    result = _invoke(root, env, "stop")

    assert result.returncode == 1
    assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"}
    assert _calls(root) == [["launchctl", "print", LABEL]]

    acknowledged = _invoke(root, env, "stop", "--acknowledge-unconfirmed")
    assert acknowledged.returncode == 0, acknowledged.stdout + acknowledged.stderr
    assert _calls(root)[1:] == [
        ["launchctl", "print", LABEL],
        ["launchctl", "bootout", LABEL],
    ]


def test_stop_waits_for_clean_exit_code_after_process_becomes_inactive(tmp_path):
    root, env = _service_root(tmp_path)
    _register(root)
    (root.parent / "control").write_text(json.dumps({"stop_exit_delayed": True}))

    result = _invoke(root, env, "stop")

    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["status"] == "stopped"
    assert _calls(root) == [
        ["launchctl", "print", LABEL],
        ["launchctl", "kill", "SIGINT", LABEL],
        ["launchctl", "print", LABEL],
        ["launchctl", "print", LABEL],
        ["launchctl", "bootout", LABEL],
    ]


def test_stop_preserves_registration_when_exit_code_never_appears(tmp_path):
    root, env = _service_root(tmp_path)
    _register(root)
    (root.parent / "control").write_text(json.dumps({"stop_exit_unreported": True}))

    result = _invoke(root, env, "stop")

    assert result.returncode == 1
    assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED"}
    assert not any(call[1] == "bootout" for call in _calls(root))


@pytest.mark.parametrize(("state", "exit_code"), [("running", 75), ("inactive", 0)])
def test_acknowledgement_requires_an_inactive_unconfirmed_exit(tmp_path, state, exit_code):
    root, env = _service_root(tmp_path)
    _register(root, state=state, exit_code=exit_code)
    assert _invoke(root, env, "stop", "--acknowledge-unconfirmed").returncode == 1
    assert _calls(root) == [["launchctl", "print", LABEL]]


@pytest.mark.parametrize("ambiguous", ["starting", "pid"])
def test_acknowledgement_never_assumes_an_ambiguous_registration_has_exited(tmp_path, ambiguous):
    root, env = _service_root(tmp_path)
    job = _register(root, state="inactive" if ambiguous == "pid" else "starting", exit_code=75)
    if ambiguous == "pid":
        job["pid"] = 123
    (root.parent / "state").write_text(json.dumps(job))
    result = _invoke(root, env, "stop", "--acknowledge-unconfirmed")
    assert result.returncode == 1
    assert _calls(root) == [["launchctl", "print", LABEL]]


@pytest.mark.parametrize("action", ["status", "stop", "start"])
def test_invoking_from_second_repo_cannot_replace_existing_owner_plist(tmp_path, action):
    owner, env = _service_root(tmp_path / "owner")
    other, _ = _service_root(tmp_path / "other")
    _register(owner)
    private = owner / ".secrets/nexus-agent-paper"
    private.mkdir(parents=True, mode=0o700)
    plist = private / "service.plist"
    plist.write_bytes(b"registered owner plist")
    result = _invoke(other, env, action)
    assert result.returncode == 1
    assert json.loads(result.stdout)["error_code"] == "AGENT_PAPER_SERVICE_OWNER_MISMATCH"
    assert _calls(owner) == [["launchctl", "print", LABEL]]
    assert _calls(other) == []
    assert plist.read_bytes() == b"registered owner plist"
    assert not (other / ".secrets").exists()


def test_start_checks_existing_owner_before_local_runtime_availability(tmp_path):
    root, env = _service_root(tmp_path)
    job = _register(root)
    job["ProgramArguments"][-1] = "another-project"
    (root.parent / "state").write_text(json.dumps(job))
    (root / ".venv/bin/nexus-engine-agent-paper-loop").unlink()
    result = _invoke(root, env, "start")
    assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_OWNER_MISMATCH"}
    assert _calls(root) == [["launchctl", "print", LABEL]]


@pytest.mark.parametrize(
    ("options", "code"),
    [
        ({"preflight_exit": 7}, "AGENT_PAPER_SERVICE_PREFLIGHT_FAILED"),
        (
            {"kickstart_state": "delayed_config_error"},
            "AGENT_PAPER_SERVICE_BACKGROUND_ACCESS_REQUIRED",
        ),
    ],
)
def test_start_fails_closed_without_leaving_failed_plist(tmp_path, options, code):
    root, env = _service_root(tmp_path)
    (root.parent / "control").write_text(json.dumps(options))
    result = _invoke(root, env, "start")
    assert result.returncode == 1
    assert json.loads(result.stdout) == {"error_code": code}
    assert not (root / ".secrets/nexus-agent-paper/service.plist").exists()
    if "preflight_exit" in options:
        assert not any(call[1] == "bootstrap" for call in _calls(root))


@pytest.mark.parametrize(
    "options",
    [
        {"kickstart_state": "error"},
        {"kickstart_state": "starting", "exit": 75},
        {"kickstart_state": "running", "pid": 123, "exit": 78},
        {"kickstart_state": "running", "pid": 123, "exit": 1, "kickstart_exit": 1},
    ],
)
def test_start_retains_registration_and_plist_without_positive_inactive_proof(tmp_path, options):
    root, env = _service_root(tmp_path)
    (root.parent / "control").write_text(json.dumps(options))
    result = _invoke(root, env, "start")
    assert result.returncode == 1
    assert json.loads(result.stdout)["error_code"] in {
        "AGENT_PAPER_SERVICE_START_FAILED",
        "AGENT_PAPER_SERVICE_STOP_UNCONFIRMED",
        "AGENT_PAPER_SERVICE_BACKGROUND_ACCESS_REQUIRED",
    }
    job = json.loads((root.parent / "state").read_text())
    assert job["state"] == options["kickstart_state"]
    if "exit" in options:
        assert job["exit"] == options["exit"]
    assert (root / ".secrets/nexus-agent-paper/service.plist").is_file()
    assert not any(
        call[0] == "launchctl" and call[1] in {"kill", "bootout"} for call in _calls(root)
    )


@pytest.mark.parametrize("action", ["start", "status", "stop"])
@pytest.mark.parametrize("field", ["env", "cwd", "script"])
def test_owner_comparison_preserves_trailing_space_content(tmp_path, action, field):
    root, env = _service_root(tmp_path)
    job = _register(root)
    if field == "cwd":
        job["WorkingDirectory"] += " "
    else:
        job["ProgramArguments"][6 if field == "env" else 1] += " "
    state = root.parent / "state"
    state.write_text(json.dumps(job))
    before = state.read_bytes()
    result = _invoke(root, env, action)
    assert result.returncode == 1
    assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_OWNER_MISMATCH"}
    assert _calls(root) == [["launchctl", "print", LABEL]]
    assert state.read_bytes() == before
    assert not (root / ".secrets").exists()


def test_owner_parser_accepts_only_unambiguous_launchctl_indentation(tmp_path):
    root, env = _service_root(tmp_path)
    _register(root)
    control = root.parent / "control"
    control.write_text(json.dumps({"indent": "\t"}))
    assert _invoke(root, env, "status").returncode == 0
    control.write_text(json.dumps({"indent": "\t", "duplicate_owner": True}))
    result = _invoke(root, env, "stop")
    assert result.returncode == 1
    assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_OWNER_MISMATCH"}
    assert _calls(root) == [["launchctl", "print", LABEL]] * 2


@pytest.mark.parametrize("unsafe", ["parent_symlink", "log_symlink", "log_hardlink", "plist"])
def test_start_rejects_unsafe_private_paths(tmp_path, unsafe):
    root, env = _service_root(tmp_path)
    target = tmp_path / "outside"
    if unsafe == "parent_symlink":
        target.mkdir(mode=0o700)
        (root / ".secrets").symlink_to(target, target_is_directory=True)
    else:
        private = root / ".secrets/nexus-agent-paper"
        private.mkdir(parents=True, mode=0o700)
        private.parent.chmod(0o700)
        if unsafe == "plist":
            (private / "service.plist").mkdir()
        else:
            log_directory = Path(env["HOME"]) / "Library/Logs/nexus-agent-paper"
            log_directory.mkdir(mode=0o700)
            target.write_text("outside")
            target.chmod(0o600)
            if unsafe == "log_symlink":
                (log_directory / "service.stdout.log").symlink_to(target)
            else:
                os.link(target, log_directory / "service.stdout.log")
    result = _invoke(root, env, "start")
    assert result.returncode == 1
    assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_DIRECTORY_UNSAFE"}
    assert result.stderr == ""
    assert not any(call[1] == "bootstrap" for call in _calls(root))


def test_run_uses_exact_config_and_only_runtime_environment(tmp_path):
    root, env = _service_root(tmp_path)
    env.update(
        AGENT_RUNTIME_MODE="responses",
        DATABASE_URL="private-canary",
        OPENAI_API_KEY="secret",
        HTTP_PROXY="http://proxy.invalid:8080",
        HTTPS_PROXY="http://proxy.invalid:8080",
        NO_PROXY="localhost,127.0.0.1",
        http_proxy="http://proxy.invalid:8081",
        https_proxy="http://proxy.invalid:8081",
        no_proxy="localhost,127.0.0.1",
        ALL_PROXY="socks5h://proxy.invalid:1080",
        all_proxy="socks5h://proxy.invalid:1081",
    )
    result = _invoke(root, env, "run")
    assert result.returncode == 0, result.stdout + result.stderr
    explicit = ["--repo-root", str(root), "--env-file", str(root / "infra/.env.test")]
    calls = _calls(root)
    assert calls[:2] == [
        ["engine", "--service-startup-preflight", *explicit],
        ["engine", *explicit],
    ]
    names = set(calls[2][1:])
    assert {
        "PATH",
        "HOME",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
    } <= names
    assert not names & {
        "AGENT_RUNTIME_MODE",
        "DATABASE_URL",
        "OPENAI_API_KEY",
        "ALL_PROXY",
        "all_proxy",
    }


@pytest.mark.parametrize("action", ["start", "run"])
def test_engine_entrypoint_is_always_invoked_through_resolved_python(tmp_path, action):
    root, env = _service_root(tmp_path)
    (root.parent / "control").write_text(json.dumps({"record_launcher": True}))
    engine = root / ".venv/bin/nexus-engine-agent-paper-loop"
    source = engine.read_text()
    engine.write_text("#!/missing/python\n" + source.split("\n", 1)[1])

    result = _invoke(root, env, action)

    assert result.returncode == 0, result.stdout + result.stderr
    assert any(call[0] == "engine" for call in _calls(root))
    assert ["prefix", str(root / ".venv")] in _calls(root)


def test_status_normalizes_without_echoing_launchctl_details(tmp_path):
    root, env = _service_root(tmp_path)
    _register(root)
    result = _invoke(root, env, "status")
    assert result.returncode == 0
    assert json.loads(result.stdout) == {"label": "com.nexus.agent-paper-loop", "status": "running"}
    _register(root, state="error")
    result = _invoke(root, env, "status")
    assert result.returncode == 1
    assert json.loads(result.stdout) == {"error_code": "AGENT_PAPER_SERVICE_STATUS_UNAVAILABLE"}


def test_stop_interrupts_before_removing_registration(tmp_path):
    root, env = _service_root(tmp_path)
    _register(root)
    result = _invoke(root, env, "stop")
    assert result.returncode == 0, result.stdout + result.stderr
    assert _calls(root) == [
        ["launchctl", "print", LABEL],
        ["launchctl", "kill", "SIGINT", LABEL],
        ["launchctl", "print", LABEL],
        ["launchctl", "bootout", LABEL],
    ]


@pytest.mark.parametrize("action", ["start", "status", "stop", "run"])
def test_every_action_requires_explicit_arguments(tmp_path, action):
    root, env = _service_root(tmp_path)
    result = subprocess.run(
        [sys.executable, str(root / "scripts/macos" / SOURCE.name), action],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 2
    assert _calls(root) == []


@pytest.mark.parametrize(
    "invalid", ["missing", "tracked", "symlink", "outside", "not_ignored", "project", "root"]
)
def test_invalid_config_fails_before_launchctl_or_engine(tmp_path, invalid):
    root, environment = _service_root(tmp_path)
    env, extra = root / "infra/.env.test", []
    if invalid == "missing":
        env.unlink()
    elif invalid == "tracked":
        subprocess.run(["git", "-C", str(root), "add", "-f", str(env)], check=True)
    elif invalid == "symlink":
        target = root / "infra/.env.other"
        env.rename(target)
        env.symlink_to(target)
    elif invalid == "outside":
        target = tmp_path / ".env.outside"
        target.write_text("secret=value")
        extra = ["--env-file", str(target)]
    elif invalid == "not_ignored":
        (root / ".gitignore").write_text("")
    elif invalid == "project":
        extra = ["--project-name", "Invalid project"]
    else:
        (root / "infra/compose.yaml").unlink()
    assert _invoke(root, environment, "start", *extra).returncode == 1
    assert _calls(root) == []
    assert not (root / ".secrets").exists()


@pytest.fixture
def stop_controller(monkeypatch):
    """Run only isolated adapters. Never delegate to ps, sysctl, launchctl or the engine."""
    import importlib.util
    from contextlib import contextmanager
    from types import SimpleNamespace
    from unittest.mock import Mock

    spec = importlib.util.spec_from_file_location("nexus_stop_test", SOURCE)
    service = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, service)
    spec.loader.exec_module(service)
    service.held = False
    service.actions = []
    service._emit = Mock()

    @contextmanager
    def lock():
        assert not service.held
        service.held = True
        try:
            yield
        finally:
            service.held = False

    def run(argv, **kwargs):
        assert service.held
        service.actions.append(tuple(argv[1:-1]))
        return SimpleNamespace(returncode=0)

    service._service_control_lock = lock
    service._validate_config = lambda root, env, project: (root, env)
    service.shutil = SimpleNamespace(which=lambda _: "fake-launchctl")
    service.subprocess = SimpleNamespace(run=run, DEVNULL=None)
    service.time = SimpleNamespace(sleep=Mock())
    return service


def _stop_args(root):
    return [
        "stop",
        "--repo-root",
        str(root),
        "--env-file",
        str(root / "fixture"),
        "--project-name",
        "nexus-fosun-live",
    ]


@pytest.mark.parametrize("last,expected", [(0, 0), (None, 1), (75, 1)])
def test_stop_checks_last_wait_once_without_increasing_budget(
    stop_controller, tmp_path, last, expected
):
    service = stop_controller

    def inspect(*args, **kwargs):
        waits = service.time.sleep.call_count
        if not waits:
            return "running", None
        return "inactive", last if waits == 50 else None

    service._launchctl_inspection = inspect
    assert service.main(_stop_args(tmp_path)) == expected
    assert service.time.sleep.call_count == 50
    assert all(call.args == (0.2,) for call in service.time.sleep.call_args_list)
    assert service.actions == [("kill", "SIGINT")] + ([("bootout",)] if last == 0 else [])


@pytest.fixture
def late_stop(stop_controller, tmp_path):
    from uuid import uuid4

    service = stop_controller
    recovery = service._recovery_module()
    service._recovery_module = lambda: recovery
    service._checkout_revision = lambda _: "a" * 40
    recovery.process = lambda _: None
    service.original_disable = recovery.disable
    recovery.disable = lambda *_: pytest.fail("the original stop already disabled recovery")
    boot = str(uuid4())
    recovery.boot_id = lambda: boot
    active = {
        "id": str(uuid4()),
        "generation": str(uuid4()),
        "at": 1,
        "boot": boot,
        "revision": "a" * 40,
        "runtime_mode": "research_only",
    }
    root = tmp_path
    config = root / "fixture"
    config.write_bytes(b"")
    recovery.path(root).parent.mkdir(parents=True)
    state = {
        **recovery.binding(service, root, config, "nexus-fosun-live"),
        "instance": {"pid": 123, "started": "fixture-start"},
        "checked_at": 2,
        "failure_streak": 0,
        "desired": "disabled",
        "version": 1,
        "generation": str(uuid4()),
        "boot": boot,
        "stopped_confirmed": False,
        "active_attempt": active,
        "attempts": [active],
    }
    recovery.write(root, state)
    target = recovery.path(root).parent / f"recovery-activation-{active['id']}.json"
    target.write_text(
        json.dumps(
            {
                "version": 1,
                "attempt_id": active["id"],
                "generation": active["generation"],
                "boot": boot,
                "revision": active["revision"],
                "pid": 123,
                "process_started": "fixture-start",
                "phase": "exited",
                "reason": "stop_requested",
            }
        )
    )
    target.chmod(0o600)
    service.command = _stop_args(root) + ["--finish-stop-attempt-id", active["id"]]
    service.inspections = 0
    service.observed = ("inactive", 0)
    service.on_recheck = lambda: None

    def inspect(*args, allow_legacy=False):
        assert service.held and not allow_legacy
        service.inspections += 1
        if service.inspections == 2:
            service.on_recheck()
        return ("stopped", None) if service.actions else service.observed

    service._launchctl_inspection = inspect
    return service, recovery, root, target, state


@pytest.mark.parametrize(
    "case",
    [
        "clean",
        "pre_signal",
        "signal",
        "timeout",
        "nonzero",
        "unknown",
        "reused",
        "changed",
        "unclassified",
    ],
)
@pytest.mark.parametrize("mode", ["monitor_only", "research_only"])
def test_research_stop_drains_heartbeat_before_revoking_its_generation(late_stop, case, mode):
    from types import SimpleNamespace
    from uuid import uuid4

    service, recovery, root, target, state = late_stop
    recovery.disable = service.original_disable
    active = state["active_attempt"]
    active["runtime_mode"] = mode
    state.update(desired="enabled", generation=active["generation"])
    recovery.write(root, state)
    service._check_before_research_stop = lambda *_: recovery.read(root)
    exit_receipt = json.loads(target.read_bytes())
    target.write_text(json.dumps(dict(exit_receipt, phase="activated", reason="READY")))
    original_run = service.subprocess.run

    def send(args, **kwargs):
        result = original_run(args, **kwargs)
        if args[1] == "kill":
            assert args[2] == "SIGINT" and recovery.read(root) == state
            if case == "signal":
                return SimpleNamespace(returncode=1)
        return result

    def inspect(*args, **kwargs):
        assert service.held
        if case == "pre_signal":
            raise RuntimeError("AGENT_PAPER_SERVICE_OWNER_MISMATCH")
        if not service.actions or case == "timeout":
            return "running", None
        if len(service.actions) > 1:
            return "stopped", None
        # The pulse entered before SIGINT. Its second activation read must
        # still see the original enabled generation, even after the signal.
        assert recovery.read(root) == state
        if case == "changed":
            recovery.write(root, dict(state, generation=str(uuid4())))
        if case == "reused":
            recovery.process = lambda _: "another process"
        if case == "unclassified":
            exit_receipt["reason"] = "unclassified"
        target.write_text(json.dumps(exit_receipt))
        return "inactive", {"nonzero": 1, "unknown": 75}.get(case, 0)

    service.subprocess.run = send
    service._launchctl_inspection = inspect
    assert service.main([*_stop_args(root), "--for-research"]) == int(case != "clean")
    saved = recovery.read(root)
    if case == "pre_signal":
        assert saved == state and not service.actions
        return
    if case == "changed":
        assert saved["desired"] == "enabled" and saved["generation"] != state["generation"]
    else:
        assert saved["desired"] == "disabled" and saved["generation"] != state["generation"]
    assert saved["stopped_confirmed"] is (case == "clean")
    assert bool(recovery.clean_monitor_stop(root, saved)) is (case == "clean")
    assert service.actions == [("kill", "SIGINT")] + ([("bootout",)] if case == "clean" else [])
    if case == "timeout":
        assert service.time.sleep.call_count == 50


def test_late_stop_uses_original_exit_without_renewing_or_signalling(late_stop):
    service, recovery, root, target, state = late_stop
    before = target.read_bytes(), target.stat().st_mtime_ns
    assert service.main(service.command) == 0
    assert service.actions == [("bootout",)]
    assert not service.time.sleep.called
    saved = recovery.read(root)
    assert recovery.stopped_monitor_proof(root, saved, "stopped", None)
    assert saved == {**state, "stopped_confirmed": True, "stop_proof": saved["stop_proof"]}
    assert (target.read_bytes(), target.stat().st_mtime_ns) == before
    assert service.main(service.command) == 1
    assert service.actions == [("bootout",)]


@pytest.mark.parametrize(
    "case",
    [
        "wrong_attempt",
        "generation",
        "different_boot",
        "checkout",
        "configuration",
        "active",
        "pending",
        "reconciliation",
        "unknown_exit",
        "history",
        "reused_pid",
        "owner_changed",
        "receipt_changed",
        "receipt_pending",
        "receipt_missing",
        "wrong_reason",
        "wrong_phase",
        "wrong_pid",
        "wrong_start",
        "wrong_revision",
        "running",
        "absent",
        "missing_code",
        "nonzero",
        "uncertain",
        "acknowledge",
        "start",
    ],
)
def test_late_stop_requires_the_same_clean_exit_twice(late_stop, case):
    from uuid import uuid4

    service, recovery, root, target, state = late_stop
    if case == "wrong_attempt":
        service.command[-1] = str(uuid4())
    elif case == "generation":
        state["generation"] = state["active_attempt"]["generation"]
    elif case == "different_boot":
        recovery.boot_id = lambda: str(uuid4())
    elif case == "checkout":
        service._checkout_revision = lambda _: "b" * 40
    elif case == "configuration":
        (root / "fixture").write_text("changed")
    elif case == "active":
        state["desired"] = "enabled"
    elif case == "pending":
        state["attempt"] = state["active_attempt"]
    elif case == "reconciliation":
        state["exit_reconciliation"] = {}
    elif case == "unknown_exit":
        state["unconfirmed_exit"] = {}
    elif case == "history":
        state["attempts"].append({**state["active_attempt"], "id": str(uuid4())})
    elif case == "reused_pid":
        recovery.process = lambda _: {"pid": 123, "started": "different"}
    elif case == "owner_changed":
        service.on_recheck = lambda: setattr(service, "observed", ("running", None))
    elif case == "receipt_changed":

        def replace():
            duplicate = target.with_suffix(".duplicate")
            duplicate.write_bytes(target.read_bytes())
            duplicate.chmod(0o600)
            duplicate.replace(target)

        service.on_recheck = replace
    elif case == "receipt_pending":
        target.with_suffix(".write-pending").touch()
    elif case == "receipt_missing":
        target.unlink()
    elif case.startswith("wrong_"):
        key = {
            "wrong_reason": "reason",
            "wrong_phase": "phase",
            "wrong_pid": "pid",
            "wrong_start": "process_started",
            "wrong_revision": "revision",
        }[case]
        target.write_text(json.dumps({**json.loads(target.read_text()), key: "other"}))
    elif case == "acknowledge":
        service.command.append("--acknowledge-unconfirmed")
    elif case == "start":
        service.command[0] = "start"
    else:
        service.observed = {
            "running": ("running", None),
            "absent": ("stopped", None),
            "missing_code": ("inactive", None),
            "nonzero": ("inactive", 1),
            "uncertain": ("inactive", 75),
        }[case]
    recovery.write(root, state)
    before = recovery.path(root).read_bytes()
    assert service.main(service.command) != 0
    assert service.actions == [] and not service.time.sleep.called
    assert recovery.path(root).read_bytes() == before


@pytest.mark.parametrize(
    "scenario",
    [
        "blocked",
        "missing",
        "failed",
        "malformed",
        "duplicate",
        "stale",
        "project",
        "config",
        "pending",
        "late_config",
        "transition",
        "other_binding",
        "non_monitor",
        "research",
        "research_changed",
        "research_hold",
        "research_sdk",
        "research_split",
        "research_notify",
        "changed",
        "owner",
        "activation",
        "unmanaged",
        "cooldown",
        "rolling_hour",
        "ok",
    ],
)
def test_research_switch_checks_processes_before_disabling_recovery(
    stop_controller, tmp_path, scenario
):
    import hashlib
    from types import SimpleNamespace
    from unittest.mock import Mock

    service = stop_controller
    path = tmp_path / "fixture"
    path.write_text("synthetic")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    active = dict(id="a", runtime_mode="monitor_only", revision="r", generation="g", boot="b", at=1)
    if scenario == "non_monitor":
        active["runtime_mode"] = "research_only"
    owner = dict(pid=100, started="first")
    state = dict(
        desired="enabled",
        active_attempt=active,
        attempts=[active],
        instance=owner,
        config_hash="0" * 64 if scenario == "other_binding" else digest,
        research_profile_transition={} if scenario == "transition" else None,
        revision="r",
        generation="g",
        boot="b",
        checked_at=1,
        schema="test",
        next_start_at=200 if scenario == "cooldown" else 0,
        attempt={} if scenario == "pending" else None,
    )
    if scenario == "rolling_hour":
        state["attempts"][:0] = [dict(active, id="b", at=0), dict(active, id="c", at=0.5)]
    receipt = dict(pid=100, process_started="first", phase="activated", reason="READY")
    heartbeat = dict(
        dispatch_ready=False,
        dispatch_reason="RESEARCH_SETTLEMENT_HOLD",
        intake_hold_current=True,
        intake_hold_attempt_id="a",
        migration_head="test",
    )
    if scenario.startswith("research"):
        active["runtime_mode"] = "research_only"
        heartbeat = dict(
            dispatch_ready=True,
            research_only_attempt_id="b" if scenario == "research_changed" else "a",
            notifications_allowed=scenario == "research_notify",
            migration_head="test",
        )
        if scenario == "research_hold":
            heartbeat["intake_hold_current"] = True
        if scenario == "research_sdk":
            state["sdk_astra_config_hash"] = digest
        if scenario == "research_split":
            active["split_recovery_digest"] = digest
    recovery = SimpleNamespace(
        PROCESS_CODES=service._recovery_module().PROCESS_CODES,
        next_allowed_start=service._recovery_module().next_allowed_start,
        read=lambda root: state,
        bound=Mock(),
        boot_id=lambda: "b",
        healthy=lambda *a: heartbeat,
        activation_receipt=Mock(return_value=(receipt, "stamp")),
        identity=Mock(return_value=owner),
        disable=Mock(),
    )
    if scenario == "late_config":

        def late_check(*args):
            if recovery.identity.call_count:
                path.write_text("changed while checking")
            return heartbeat

        recovery.healthy = late_check
    if scenario == "owner":
        recovery.identity.side_effect = ValueError("owner mismatch")
    if scenario == "activation":
        recovery.activation_receipt.side_effect = [(receipt, "stamp"), (receipt, "replaced")]
    service._has_recovery = lambda root: scenario != "unmanaged"
    service._recovery_module = lambda: recovery
    service.time.time = lambda: 100
    service._runtime_executable = lambda: "python"
    service._engine_environment = lambda root: {}

    def probe(args, **kwargs):
        assert service.held and "--service-research-process-check" in args
        recovery.disable.assert_not_called()
        response = dict(
            status="processes_checked",
            execution_locked=True,
            external_requests=0,
            checked_config_hash=digest,
        )
        if scenario == "stale":
            response["checked_config_hash"] = "0" * 64
        if scenario == "config":
            path.write_text("changed")
        if scenario == "changed":
            recovery.identity.return_value = {**owner, "started": "reused"}
        if scenario == "blocked":
            response.update(
                status="blocked",
                diagnostic_code="HOST_IDENTITY_UNCONFIRMED",
                debug="private-sentinel",
            )
        raw = json.dumps(response)
        if scenario == "duplicate":
            raw = '{"status":"blocked",' + raw[1:]
        if scenario in ("missing", "malformed"):
            raw = "" if scenario == "missing" else "private-sentinel"
        return SimpleNamespace(stdout=raw, returncode=int(scenario in ("blocked", "failed")))

    service.subprocess = SimpleNamespace(run=probe, SubprocessError=subprocess.SubprocessError)
    service._stop = Mock(return_value=0)
    args = _stop_args(tmp_path)
    if scenario == "project":
        args[-1] = "another-project"
    result = service.main([*args, "--for-research"])
    assert "private-sentinel" not in str(service._emit.mock_calls)
    assert not service.held and state["desired"] == "enabled" and state["attempts"][-1] == active
    assert len(state["attempts"]) == (3 if scenario == "rolling_hour" else 1)
    if scenario in {"ok", "research"}:
        assert result == 0 and recovery.identity.call_count == 2
        service._stop.assert_called_once()
    else:
        assert result == 1
        recovery.disable.assert_not_called()
        service._stop.assert_not_called()
        if scenario == "blocked":
            assert service._emit.call_args.args[0]["diagnostic_code"] == "HOST_IDENTITY_UNCONFIRMED"


@pytest.mark.parametrize(
    "action,extra",
    [
        ("start", []),
        ("stop", ["--acknowledge-unconfirmed"]),
        ("stop", ["--finish-stop-attempt-id", "never"]),
    ],
)
def test_research_switch_cannot_be_combined_with_other_actions(tmp_path, action, extra):
    root, env = _service_root(tmp_path)
    job = _register(root)
    result = _invoke(root, env, action, "--for-research", *extra)
    assert result.returncode != 0
    assert not _calls(root)
    assert json.loads((root.parent / "state").read_text()) == job


def test_research_switch_timeout_does_not_enter_stop(stop_controller, tmp_path, monkeypatch):
    service = stop_controller
    (tmp_path / "fixture").write_text("synthetic")
    service._runtime_executable = lambda: "python"
    service._engine_environment = lambda root: {}

    def timeout(args, **kwargs):
        assert service.held and "--service-research-process-check" in args
        raise subprocess.TimeoutExpired(args, kwargs["timeout"], output=b"sensitive-sentinel")

    service._research_stop_source = lambda *args: ()
    service.subprocess = subprocess
    monkeypatch.setattr(subprocess, "run", timeout)
    service._stop = lambda *a, **kw: pytest.fail("unexpected stop")
    assert service.main([*_stop_args(tmp_path), "--for-research"]) == 1
    service._emit.assert_called_once_with(
        {"error_code": "AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED"}
    )


@pytest.mark.parametrize(
    "case",
    [
        "research",
        "monitor",
        "monitor_pending",
        "research_pending",
        "supervisor_checking",
        "supervisor",
        "slow_heartbeat",
        "failed",
        "replaced",
        "disabled",
        "exited",
        "wrong_owner",
        "wrong_attempt",
        "paused",
        "timeout",
        "late_exit",
        "late_health",
        "delayed_commit",
        "stale_forever",
    ],
)
def test_start_waits_for_the_same_activation_without_relaunch(stop_controller, tmp_path, case):
    from copy import deepcopy
    from types import SimpleNamespace
    from unittest.mock import Mock

    svc = stop_controller
    manager = svc._recovery_module()
    svc._recovery_module = lambda: manager
    svc._has_recovery = lambda _: True
    svc.subprocess = subprocess
    monitor = case in {"monitor", "monitor_pending"}
    pending = case in {"monitor_pending", "research_pending", "supervisor_checking"}
    attempt = dict(
        id="new",
        generation="gen",
        boot="boot",
        runtime_mode="monitor_only" if monitor else "research_only",
    )
    owner = dict(pid=104, started="new")
    state = dict(
        desired="enabled",
        generation="gen",
        boot="boot",
        attempt=attempt,
        checked_at=0,
        schema="head",
        instance={"pid": 100},
        attempts=[attempt],
    )
    now = 0
    checks = 0

    def sleep(_):
        nonlocal now
        assert not svc.held
        now += 5
        if case == "supervisor_checking" and 60 <= now < 65:
            with svc._service_control_lock():
                assert manager.recover(svc, tmp_path, tmp_path, "test", report=False) == 0
            assert state["reason"] == "START_RESULT_UNKNOWN"
        if now == 10:
            if case == "replaced":
                state["attempt"] = dict(attempt, id="other")
            if case == "disabled":
                state["desired"] = "disabled"
            if case == "supervisor":
                state.update(attempt=None, active_attempt=attempt, instance=owner)

    def receipt(*args):
        if pending and now < (75.6 if monitor else 90):
            return {"phase": "checking"}
        if now == 0:
            return None
        if now < (45 if case == "delayed_commit" else 10) or case == "timeout":
            assert not svc.held
            return {"phase": "checking"}
        if case == "failed" or (case == "late_exit" and checks):
            return {"phase": "exited"}
        return dict(
            phase="activated",
            reason="READY",
            pid=105 if case == "wrong_owner" else 104,
            process_started="new",
        )

    def health(*args, deadline=None):
        nonlocal checks, now
        assert svc.held and 10 <= now
        if pending:
            assert deadline is None
        else:
            assert now < deadline
        if case == "late_health":
            now = deadline
        checks += 1
        if case == "stale_forever" or (case == "delayed_commit" and now < 70):
            return None, "HEARTBEAT_STALE"
        if case == "slow_heartbeat" and checks == 1:
            return None, "HEARTBEAT_MISSING"
        if monitor:
            return dict(
                dispatch_ready=False,
                dispatch_reason="RESEARCH_SETTLEMENT_HOLD",
                intake_hold_attempt_id="new",
                migration_head="head",
            ), None
        return dict(
            dispatch_ready=case != "paused",
            notifications_allowed=False,
            migration_head="head",
            research_only_attempt_id="different" if case == "wrong_attempt" else "new",
        ), None

    svc.time = SimpleNamespace(monotonic=lambda: now, sleep=sleep)
    manager.time = SimpleNamespace(time=lambda: 100, monotonic_ns=lambda: 0, monotonic=lambda: now)
    svc._launchctl_inspection = lambda *_: (
        "inactive" if now >= 10 and case == "exited" else "running",
        None,
    )
    manager.enable = Mock()
    manager.bound = lambda *_: None
    manager.read = lambda _: deepcopy(state)
    manager.write = lambda _, s: state.update(deepcopy(s))
    manager.activation_receipt = receipt
    manager.identity = lambda *_: owner
    manager.boot_id = lambda: "boot"
    manager.inspect_health = health
    manager.engine_check = lambda *_: pytest.fail("unexpected re-admission")
    args = ["start", *_stop_args(tmp_path)[1:]]
    if not monitor:
        args.append("--resume-research-only")
    if pending:
        # The original monitor preflight cost 36.6s and READY took another 39s.
        # Exercise the same late observation with the existing research deadline.
        def admitted(*args, **kwargs):
            nonlocal now
            now = 36.6
            state["reason"] = "START_PENDING"

        manager.enable.side_effect = admitted
        assert svc.main(args) == 1
        assert now == (56.6 if monitor else 81.6) and not checks
        assert svc._emit.call_args.args[0] == {
            "error_code": "AGENT_PAPER_RECOVERY_START_UNCONFIRMED",
            "reason": "START_RESULT_UNKNOWN" if case == "supervisor_checking" else "START_PENDING",
            "attempt_id": attempt["id"],
        }
        assert state["attempt"] == attempt and not state.get("active_attempt")
        now = 75.6 if monitor else 90
        with svc._service_control_lock():
            assert manager.recover(svc, tmp_path, tmp_path, "test", report=False) == 0
        assert state["active_attempt"] == attempt and not state["attempt"]
        assert manager.enable.call_count == 1 and state["attempts"] == [attempt]
        assert state["reason"] == ("DEGRADED_INTAKE_BLOCKED" if monitor else "HEALTHY")
        return
    ok = case in {"research", "monitor", "supervisor", "slow_heartbeat", "delayed_commit"}
    assert svc.main(args) == int(not ok)
    assert manager.enable.call_count == 1 and state["attempts"] == [attempt]
    if case in {"timeout", "delayed_commit", "stale_forever"}:
        assert now == {"timeout": 50, "delayed_commit": 70, "stale_forever": 55}[case]
    if ok:
        assert state["active_attempt"] == attempt and not state["attempt"]
        assert svc._emit.call_args.args[0]["status"] == "started"
    else:
        assert state["attempt"] and not state.get("active_attempt")
        assert svc._emit.call_args.args[0]["error_code"] == "AGENT_PAPER_RECOVERY_START_UNCONFIRMED"


def test_start_diagnostics_preserve_only_fixed_process_or_lock_details(stop_controller):
    manager = stop_controller._recovery_module()
    report = dict(
        blocking_codes=["AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED", "private"],
        failed_stage="research_processes",
        stage_elapsed_ms=19,
        diagnostic_stage="research_processes",
        diagnostic_code="HOST_MAPPING_UNCONFIRMED",
        diagnostic_issue="timeout",
        diagnostic_command="lsof",
        diagnostic_hop="private",
        pid=900,
        path="private",
    )
    diagnostic = manager.StartDependencyBlocked("engine_readiness", report).diagnostic
    assert diagnostic["diagnostic_code"] == "HOST_MAPPING_UNCONFIRMED"
    assert (
        diagnostic["diagnostic_issue"] == "timeout" and diagnostic["diagnostic_command"] == "lsof"
    )
    assert (
        diagnostic["stage_elapsed_ms"] == 19 and diagnostic["failed_stage"] == "research_processes"
    )
    assert "private" not in str(diagnostic) and "pid" not in diagnostic
    lock = dict(
        failed_stage="account_occupancy",
        safe_code="RECOVERY_DB_LOCK_UNAVAILABLE",
        stage_elapsed_ms=501,
    )
    assert manager.StartDependencyBlocked("engine_readiness", lock).diagnostic == dict(
        lock, check="engine_readiness"
    )
