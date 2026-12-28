"""The one permitted transition through two distinct, unpublished starts."""

import hashlib
import json
import os
import runpy
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest


@pytest.fixture
def pair(tmp_path, monkeypatch):
    root = tmp_path
    recovery = Path(__file__).resolve().parents[4] / "scripts/macos/agent-paper-recovery.py"
    api = runpy.run_path(str(recovery))["enable"].__globals__
    boot, generation = str(uuid4()), str(uuid4())
    api["boot_id"] = lambda: boot
    api["process"] = lambda pid: None
    source = api["_SPLIT_SOURCE"]
    target = "b" * 40
    env = root / "fake"
    env.write_bytes(b"test")
    config = hashlib.sha256(env.read_bytes()).hexdigest()
    monkeypatch.setenv("HOME", str(root))
    directory = api["path"](root).parent
    directory.mkdir(mode=0o700, parents=True)
    owner = {"pid": 104, "started": "old"}
    now = time.time()

    def attempt(mode, age, exitcode):
        return dict(
            id=str(uuid4()),
            boot=boot,
            generation=generation,
            revision=source,
            old_instance=owner,
            at=now - age,
            runtime_mode=mode,
            old_exit=exitcode,
            clean_monitor_stop_hold="e" * 64,
            clean_monitor_seal="d" * 64,
        )

    original = attempt("research_only", 6500, None)
    a = attempt("research_only", 350, None)
    b = attempt("monitor_only", 120, 1)
    state = dict(
        version=1,
        attempts=[original],
        attempt=None,
        active_attempt=original,
        root=str(root),
        env_file=str(env),
        project="nexus-fosun-live",
        generation=generation,
        boot=boot,
        instance=owner,
        stop_proof=dict(boot=boot, instance=owner, exit=0),
        stopped_confirmed=True,
        checked_at=now - 2,
        desired="enabled",
        failure_streak=2,
        revision=source,
        schema="0162_sdk_astra_budget",
        config_hash=config,
        sdk_astra_config_hash=config,
    )

    def put(path, value, age):
        path.write_text(json.dumps(value) + "\n")
        path.chmod(0o600)
        os.utime(path, (now - age, now - age))
        return path

    def receipt(op, pid, phase, reason, age, **extra):
        return put(
            directory / f"recovery-activation-{op['id']}.json",
            dict(
                attempt_id=op["id"],
                revision=source,
                generation=generation,
                boot=boot,
                version=1,
                phase=phase,
                reason=reason,
                pid=pid,
                process_started=owner["started"],
                **extra,
            ),
            age,
        )

    receipt(original, 104, "exited", "stop_requested", 505)
    stop = api["clean_monitor_stop"](root, state)
    assert stop
    a["clean_monitor_stop"] = b["clean_monitor_stop"] = stop[0]
    state.update(
        stopped_confirmed=False,
        attempts=[original, a, b],
        attempt=b,
        last_resolved_attempt=a,
        last_attempt_resolution="EXIT_CONFIRMED",
    )
    api["write"](root, state)
    first = receipt(
        a,
        105,
        "rejected",
        "RESEARCH_HANDOFF_NOT_PUBLISHED",
        250,
        failed_stage="research_handoff_budget_recheck",
        safe_code="TIMEOUT",
        stage_elapsed_ms=118,
    )
    last = receipt(
        b,
        107,
        "exited",
        "unclassified",
        30,
        exit_stage="host_loop",
        exit_code="AGENT_PAPER_LOOP_RESULT_UNKNOWN",
    )
    report = directory / f"research-process-{a['id']}.json"
    put(
        report.with_suffix(".binding"),
        dict(
            config=config,
            boot=boot,
            attempt=a["id"],
            revision=source,
            generation=generation,
            parent=105,
            parent_start="old",
            child=106,
            child_start="child",
        ),
        291,
    )
    put(
        report,
        dict(
            child_pid=106,
            parent_pid=105,
            revision=source,
            state="unknown",
            version=1,
            attempt_id=a["id"],
            updated_at=datetime.fromtimestamp(now - 250.1, UTC).isoformat(),
        ),
        250.05,
    )
    log = root / "Library/Logs/nexus-agent-paper/service.stderr.log"
    log.parent.mkdir(parents=True)
    put(
        log,
        dict(
            event="agent_paper.monitor_only.first_pulse_failed",
            phase="account_history",
            code="TIMEOUT",
            commit_status="not_attempted",
            elapsed_ms=29201,
            phase_elapsed_ms=28938,
            observed_at=datetime.fromtimestamp(now - 30.1, UTC).isoformat(),
        ),
        30.1,
    )
    admission = dict(
        status="research_only",
        external_requests=1,
        subscription_dispatch_ready=True,
        subscription_probe="account_limits_only",
        paid_dispatch_ready=False,
        execution_locked=True,
        checked_config_hash=config,
        migration_head=state["schema"],
        clean_monitor_stop=stop[0],
        clean_monitor_stop_hold=b["clean_monitor_stop_hold"],
        clean_monitor_seal=b["clean_monitor_seal"],
    )
    api["engine_check"] = lambda *args: admission
    calls = []

    def run(cmd, **kwargs):
        if cmd[0] == "launchctl":
            assert cmd[1] == "kickstart"
            recorded = api["read"](root)
            calls.append(recorded["attempt"]["split_recovery_digest"])
        else:
            assert cmd[0] == "git" and "--is-ancestor" in cmd
        return SimpleNamespace(returncode=0)

    api["subprocess"] = SimpleNamespace(run=run, SubprocessError=RuntimeError)
    service = SimpleNamespace(
        _private_directory=lambda _: directory,
        _checkout_revision=lambda _: target,
        LABEL="fake",
        _launchctl_inspection=lambda *_: ("inactive", 1),
    )

    def resume():
        return api["enable"](service, root, env, state["project"], report=False, research_only=True)

    return SimpleNamespace(
        api=api,
        root=root,
        log=log,
        first=first,
        last=last,
        report=report,
        state=state,
        resume=resume,
        calls=calls,
        service=service,
        admission=admission,
        target=target,
    )


def test_only_one_attempt_can_consume_the_persisted_pair(pair):
    originals = [file.read_bytes() for file in (pair.first, pair.last, pair.report, pair.log)]
    assert pair.resume() == 0
    state = pair.api["read"](pair.root)
    current = state["attempt"]
    assert pair.calls == [current["split_recovery_digest"]]
    assert current["revision"] == pair.target and current["runtime_mode"] == "research_only"
    assert state["attempts"][:-1] == pair.state["attempts"]
    accepted = pair.api["split_unpublished_stop"](pair.root, state, pending=current)
    assert accepted and accepted[1:] == tuple(pair.state["attempts"][-2:])
    with pytest.raises(ValueError):
        pair.resume()
    assert len(pair.calls) == 1 and pair.api["read"](pair.root) == state
    assert originals == [
        file.read_bytes() for file in (pair.first, pair.last, pair.report, pair.log)
    ]
    current["split_recovery_digest"] = "0" * 64
    state["attempts"][-1] = current
    assert pair.api["split_unpublished_stop"](pair.root, state, pending=current) is None


@pytest.mark.parametrize(
    "fault",
    [
        "boot",
        "worker",
        "parent",
        "child",
        "activation",
        "config",
        "digest",
        "commit",
        "log",
        "reused",
        "cooldown",
        "version",
        "sdk",
        "admission",
    ],
)
def test_invalid_pair_never_kickstarts_or_supersedes_evidence(pair, fault):
    api = pair.api
    state = pair.state
    if fault == "boot":
        api["boot_id"] = lambda: str(uuid4())
    elif fault in ("worker", "parent", "child"):
        api["process"] = (
            lambda p: {} if p == {"worker": 107, "parent": 105, "child": 106}[fault] else None
        )
    elif fault == "activation":
        pair.service._launchctl_inspection = lambda *_: ("running", None)
    elif fault == "config":
        Path(state["env_file"]).write_bytes(b"changed")
    elif fault == "digest":
        state["attempt"]["clean_monitor_stop"] = "7" * 64
    elif fault == "commit":
        pair.log.write_bytes(pair.log.read_bytes().replace(b"not_attempted", b"unknown"))
    elif fault == "log":
        pair.log.write_bytes(pair.log.read_bytes() * 2)
    elif fault == "reused":
        state["attempts"][-2]["safe_code"] = "other"
        pair.first.write_bytes(pair.first.read_bytes().replace(b"TIMEOUT", b"UNKNOWN"))
    elif fault == "cooldown":
        state["next_start_at"] = time.time() + 60
    elif fault == "version":
        state["revision"] = "e" * 40
    elif fault == "sdk":
        pair.admission["subscription_dispatch_ready"] = False
    else:

        def change(*args):
            pair.log.write_bytes(pair.log.read_bytes().replace(b"not_attempted", b"unknown"))
            return pair.admission

        api["engine_check"] = change
    api["write"](pair.root, state)
    with pytest.raises(ValueError):
        pair.resume()
    assert not pair.calls and api["read"](pair.root) == state


def test_competing_managers_share_the_real_service_lock(pair):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    source = Path(__file__).resolve().parents[4] / "scripts/macos/agent-paper-loop-service.py"
    guard = runpy.run_path(str(source))["_service_control_lock"]
    checked = Event()
    release = Event()

    def pause(*args):
        checked.set()
        assert release.wait(5)
        return pair.admission

    def locked():
        with guard():
            return pair.resume()

    pair.api["engine_check"] = pause
    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(locked)
        try:
            assert checked.wait(4)
            with pytest.raises(RuntimeError, match="CONTROL_BUSY"):
                locked()
        finally:
            release.set()
        assert first.result(timeout=5) == 0
    with pytest.raises(ValueError):
        locked()
    assert len(pair.calls) == 1


def test_lost_kickstart_confirmation_cannot_reuse_new_attempt(pair):
    def unconfirmed(cmd, **kwargs):
        if cmd[0] == "launchctl":
            raise TimeoutError
        return SimpleNamespace(returncode=0)

    pair.api["subprocess"].run = unconfirmed
    with pytest.raises(TimeoutError):
        pair.resume()
    state = pair.api["read"](pair.root)
    assert state["attempt"]["split_recovery_digest"]
    assert len(state["attempts"]) == 4
    with pytest.raises(ValueError):
        pair.resume()
    assert pair.api["read"](pair.root) == state
