"""A recovery token grants one checked activation, never a business replay."""

import hashlib
import importlib
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path
from threading import Event, Thread
from uuid import uuid4

import pytest
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.settings import EngineSettings


@pytest.fixture(autouse=True)
def isolated_boot(monkeypatch):
    import nexus.ops.agent_paper_recovery_activation as activation

    monkeypatch.setattr(
        activation, "_boot_id", lambda: "11111111-1111-1111-1111-111111111111", raising=False
    )


@pytest.fixture(autouse=True)
def isolated_service_control(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    source = Path(__file__).resolve().parents[4] / "scripts/macos/agent-paper-loop-service.py"
    target = tmp_path / "scripts/macos/agent-paper-loop-service.py"
    target.parent.mkdir(parents=True)
    shutil.copyfile(source, target)
    spec = importlib.util.spec_from_file_location("isolated_service_control", target)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def state(tmp_path, *, enabled_for_main=False):
    env = tmp_path / "service.env"
    env.write_text(
        "NEXUS_AGENT_PAPER_CYCLE_ENABLED=true\n"
        f"NEXUS_AGENT_PAPER_ACCOUNT_ID={uuid4()}\n"
        "AGENT_RUNTIME_MODE=codex_sdk\n"
        if enabled_for_main
        else "local-fixture\n"
    )
    directory = tmp_path / ".secrets/nexus-agent-paper"
    directory.mkdir(parents=True, mode=0o700)
    generation, attempt = str(uuid4()), str(uuid4())
    value = {
        "version": 1,
        "desired": "enabled",
        "root": str(tmp_path),
        "env_file": str(env),
        "revision": "a" * 40,
        "schema": CURRENT_MIGRATION_HEAD,
        "config_hash": hashlib.sha256(env.read_bytes()).hexdigest(),
        "generation": generation,
        "attempt": {
            "id": attempt,
            "generation": generation,
            "boot": "11111111-1111-1111-1111-111111111111",
        },
    }
    target = directory / "recovery.json"
    target.write_text(json.dumps(value))
    target.chmod(0o600)
    return env, generation, attempt, target


@pytest.mark.parametrize("published_origin", [None, ({"runtime_mode": "monitor_only"}, "b" * 64)])
@pytest.mark.parametrize("broken_progress", [False, True])
def test_research_only_preflight_cannot_succeed_without_a_clean_stop(
    tmp_path, monkeypatch, capsys, published_origin, broken_progress
):
    from contextlib import nullcontext
    from unittest.mock import Mock

    from nexus.ops import agent_paper_loop as loop
    from nexus.ops import agent_paper_recovery, managed_exit_reconciliation

    env, _, _, _ = state(tmp_path, enabled_for_main=True)
    (tmp_path / "infra").mkdir()
    (tmp_path / "infra/compose.yaml").touch()
    monkeypatch.setattr(loop, "_validate_local_env", lambda *_: env)
    monkeypatch.setattr(loop, "acquire_agent_paper_lock", nullcontext)
    monkeypatch.setattr(
        managed_exit_reconciliation, "published_monitor_replacement", lambda *_: published_origin
    )
    monkeypatch.setattr(
        managed_exit_reconciliation, "read_clean_monitor_stop", lambda *_, **__: None
    )

    def unexpected_readiness(*_, **__):
        pytest.fail("research-only readiness ran without a proven clean stop")

    monkeypatch.setattr(agent_paper_recovery, "inspect_recovery_readiness", unexpected_readiness)
    args = ["--repo-root", str(tmp_path), "--env-file", str(env), "--service-research-only-check"]
    with monkeypatch.context() as progress:
        if broken_progress:
            stream = Mock()
            stream.write.side_effect = BrokenPipeError()
            progress.setattr(loop.sys, "stderr", stream)
            args.append("--report-readiness-stage")
        assert loop.main(args) == 1
    reply = capsys.readouterr()
    assert not reply.err
    output = json.loads(reply.out)
    assert output["status"] == "blocked"
    assert output["blocking_codes"] == ["AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED"]
    assert "checked_config_hash" not in output
    assert output["failed_stage"] == "clean_stop_proof"
    assert type(output["stage_elapsed_ms"]) is int and output["stage_elapsed_ms"] >= 0
    assert "safe_code" not in output


@pytest.mark.parametrize(
    "stage,code",
    [
        ("research_processes", "HOST_CHANGED_DURING_CHECK"),
        ("research_processes", "CONTAINER_PROCESSES_UNCONFIRMED"),
        ("research_processes", "private-sentinel"),
        ("monitor_replacement", None),
        ("clean_stop_recheck", None),
    ],
)
def test_research_inspection_reports_only_fixed_boundaries(
    tmp_path, monkeypatch, capsys, stage, code
):
    from contextlib import nullcontext
    from unittest.mock import AsyncMock, Mock

    from nexus.ops import agent_paper_loop as loop
    from nexus.ops import agent_paper_recovery as recovery
    from nexus.ops import managed_exit_reconciliation as exits
    from nexus.paper import history_seal

    env, _, _, target = state(tmp_path, enabled_for_main=True)
    before = target.read_bytes()
    (tmp_path / "infra").mkdir()
    (tmp_path / "infra/compose.yaml").touch()
    stop = ("synthetic", {}, CURRENT_MIGRATION_HEAD, datetime.now(UTC))
    monkeypatch.setattr(loop, "_validate_local_env", lambda *_: env)
    monkeypatch.setattr(loop, "acquire_agent_paper_lock", nullcontext)
    monkeypatch.setattr(exits, "published_monitor_replacement", lambda *_: None)
    monkeypatch.setattr(exits, "read_clean_monitor_stop", Mock(side_effect=[stop, None]))
    monkeypatch.setattr(recovery, "require_research_bark_disabled", lambda *_: None)

    def verify_processes(settings):
        if stage == "research_processes":
            raise history_seal.ResearchProcessDiagnosticError(code, reason="private-sentinel")

    async def replacement(*args, **kwargs):
        if stage == "monitor_replacement":
            raise ValueError("private-sentinel")
        return Mock(sealed_history=None)

    readiness = AsyncMock(return_value={"status": "research_only", "paid_dispatch_ready": True})
    monkeypatch.setattr(
        history_seal, "require_research_intake_processes_quiescent", verify_processes
    )
    monkeypatch.setattr(recovery, "inspect_monitor_replacement", replacement)
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", readiness)
    result = loop.main(
        [
            "--repo-root",
            str(tmp_path),
            "--env-file",
            str(env),
            "--service-research-only-check",
            "--report-readiness-stage",
        ]
    )
    reply = capsys.readouterr()
    assert result == 1 and target.read_bytes() == before
    assert "private-sentinel" not in reply.out + reply.err
    assert reply.err.splitlines()[-1] == f"nexus-readiness-stage={stage}"
    output = json.loads(reply.out)
    assert output["status"] == "blocked" and output["external_requests"] == 0
    assert output["execution_locked"] is True
    assert output["blocking_codes"] == ["AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED"]
    assert output["failed_stage"] == stage
    assert type(output["stage_elapsed_ms"]) is int and output["stage_elapsed_ms"] >= 0
    assert output.get("safe_code") == (code if code != "private-sentinel" else None)
    assert "checked_config_hash" not in output
    assert readiness.await_count == int(stage == "clean_stop_recheck")


def test_stage_reporting_is_not_a_start_action(capsys):
    from nexus.ops import agent_paper_loop as loop

    with pytest.raises(SystemExit) as error:
        loop.main(["--report-readiness-stage"])
    assert error.value.code == 2
    assert "requires --service-research-only-check" in capsys.readouterr().err


@pytest.mark.parametrize("outcome", ["monitor_only", "paid", "changed_origin"])
def test_research_exit_preflight_uses_the_verified_monitor_origin(
    tmp_path, monkeypatch, capsys, outcome
):
    from contextlib import nullcontext
    from unittest.mock import AsyncMock, Mock

    from nexus.ops import agent_paper_loop as loop
    from nexus.ops import agent_paper_recovery, managed_exit_reconciliation

    env, _, _, _ = state(tmp_path, enabled_for_main=True)
    (tmp_path / "infra").mkdir()
    (tmp_path / "infra/compose.yaml").touch()
    origin = {"runtime_mode": "research_only"}, "b" * 64, 1796231000.0
    replacement = object()
    origin_reads = Mock(
        side_effect=[
            origin,
            (*origin[:2], origin[2] + 1) if outcome == "changed_origin" else origin,
        ]
    )
    inspected = AsyncMock(return_value=replacement)
    bark = Mock()
    quiescent = Mock()

    async def readiness(_settings, *, sealed_monitor):
        assert sealed_monitor is replacement
        return {
            "status": "ready" if outcome == "paid" else "monitor_only",
            "paid_dispatch_ready": outcome == "paid",
            "blocking_codes": [],
            "execution_locked": True,
            "external_requests": 0,
        }

    monkeypatch.setattr(loop, "_validate_local_env", lambda *_: env)
    monkeypatch.setattr(loop, "acquire_agent_paper_lock", nullcontext)
    monkeypatch.setattr(managed_exit_reconciliation, "published_monitor_replacement", origin_reads)
    monkeypatch.setattr(agent_paper_recovery, "require_research_bark_disabled", bark)
    monkeypatch.setattr(
        agent_paper_recovery, "require_monitor_replacement_process_quiescence", quiescent
    )
    monkeypatch.setattr(agent_paper_recovery, "inspect_published_monitor_replacement", inspected)
    monkeypatch.setattr(agent_paper_recovery, "inspect_recovery_readiness", readiness)
    result = loop.main(
        ["--repo-root", str(tmp_path), "--env-file", str(env), "--service-recovery-check"]
    )
    output = json.loads(capsys.readouterr().out)
    assert inspected.await_count == 1 and inspected.await_args.args[1] == origin
    if outcome == "monitor_only":
        assert result == 0 and output["status"] == "monitor_only"
        assert output["monitor_only_origin"] == origin[1]
        assert output["paid_dispatch_ready"] is False
        assert bark.call_count == quiescent.call_count == 2
    else:
        assert result == 1 and output["status"] == "blocked"
        assert "monitor_only_origin" not in output


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "disabled",
        "generation",
        "config",
        "different_loaded_config",
        "reloaded_nasdaq_port",
        "scope",
        "late_unknown",
        "late_process",
        "late_process_during_check",
        "boot",
        "schema",
        "disabled_during_check",
        "none",
    ],
)
async def test_activation_rechecks_identity_and_late_occupancy_before_business(
    tmp_path, monkeypatch, change
):
    activation = importlib.import_module("nexus.ops.agent_paper_recovery_activation")
    readiness = importlib.import_module("nexus.ops.agent_paper_recovery")
    env, generation, attempt, target = state(tmp_path)
    settings = EngineSettings(release_revision="a" * 40)
    inspected = []

    def quiescent():
        if change == "late_process" or (change == "late_process_during_check" and inspected):
            raise RuntimeError("private-process-details")

    monkeypatch.setattr(readiness, "require_recovery_process_quiescence", quiescent)

    async def inspect(effective):
        inspected.append(effective)
        if change == "disabled_during_check":
            data = json.loads(target.read_text())
            data["desired"] = "disabled"
            target.write_text(json.dumps(data))
        return {
            "status": "blocked" if change == "late_unknown" else "ready",
            "blocking_codes": ["MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"]
            if change == "late_unknown"
            else [],
        }

    monkeypatch.setattr(readiness, "inspect_recovery_readiness", inspect)
    guard = activation.make_recovery_guard(
        settings,
        repo_root=tmp_path,
        env_file=env,
        generation=generation,
        attempt_id=attempt,
        loaded_config_hash=(
            "0" * 64
            if change == "different_loaded_config"
            else hashlib.sha256(env.read_bytes()).hexdigest()
        ),
    )
    if change in {"disabled", "generation"}:
        data = json.loads(target.read_text())
        data["desired" if change == "disabled" else "generation"] = (
            "disabled" if change == "disabled" else str(uuid4())
        )
        target.write_text(json.dumps(data))
    elif change in {"boot", "schema"}:
        data = json.loads(target.read_text())
        if change == "boot":
            data["attempt"]["boot"] = str(uuid4())
        else:
            data["schema"] = "old-schema"
        target.write_text(json.dumps(data))
    elif change == "config":
        env.write_text("changed\n")
    effective = (
        settings.model_copy(update={"agent_paper_account_id": uuid4()})
        if change == "scope"
        else settings
    )
    if change == "reloaded_nasdaq_port":
        effective = settings.model_copy(update={"nasdaq_public_proxy_port": "8080"})
    if change == "none":
        await guard(effective)
        assert len(inspected) == 1
        with pytest.raises(ValueError, match="RECOVERY"):
            await guard(effective)
    else:
        with pytest.raises(ValueError, match="RECOVERY"):
            await guard(effective)
        assert len(inspected) == (
            1
            if change in {"late_unknown", "disabled_during_check", "late_process_during_check"}
            else 0
        )
        if change == "late_process":
            receipt = json.loads(guard.receipt_path.read_text())
            assert receipt["phase"] == "rejected"
            assert "private-process-details" not in json.dumps(receipt)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["disconnected", "integrity", "programming", "other"])
async def test_only_confirmed_database_disconnect_receives_recoverable_exit(
    tmp_path, monkeypatch, kind
):
    from nexus.ops import agent_paper_recovery as readiness
    from nexus.ops.agent_paper_recovery_activation import make_recovery_guard
    from sqlalchemy.exc import DBAPIError, IntegrityError, ProgrammingError, SQLAlchemyError

    env, generation, attempt, _ = state(tmp_path)
    settings = EngineSettings(release_revision="a" * 40)

    async def ready(_):
        return {"status": "ready"}

    monkeypatch.setattr(readiness, "inspect_recovery_readiness", ready)
    monkeypatch.setattr(readiness, "require_recovery_process_quiescence", lambda: None)
    guard = make_recovery_guard(
        settings, repo_root=tmp_path, env_file=env, generation=generation, attempt_id=attempt
    )
    await guard(settings)
    errors = {
        "disconnected": DBAPIError(None, None, Exception("private"), connection_invalidated=True),
        "integrity": IntegrityError(None, None, Exception("private")),
        "programming": ProgrammingError(None, None, Exception("private")),
        "other": SQLAlchemyError("private"),
    }
    guard.finish_database_error(errors[kind])
    receipt = json.loads(guard.receipt_path.read_text())
    assert receipt["phase"] == "exited"
    assert receipt["reason"] == (
        "database_unavailable" if kind == "disconnected" else "unclassified"
    )
    assert "private" not in json.dumps(receipt)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "order", ["disable_first", "disable_after_check", "activation_first", "contended"]
)
async def test_activation_commit_serializes_with_disable(
    tmp_path, monkeypatch, isolated_service_control, order
):
    from nexus.ops import agent_paper_recovery as readiness
    from nexus.ops.agent_paper_recovery_activation import make_recovery_guard

    env, generation, attempt, target = state(tmp_path)
    settings = EngineSettings(release_revision="a" * 40)
    guard = make_recovery_guard(
        settings, repo_root=tmp_path, env_file=env, generation=generation, attempt_id=attempt
    )
    manager = isolated_service_control
    attempted, complete = Event(), Event()
    changes = []

    def disable():
        attempted.wait(5)
        try:
            with manager._service_control_lock():
                data = json.loads(target.read_text())
                data.update(desired="disabled", generation=str(uuid4()))
                target.write_text(json.dumps(data))
                changes.append("disabled")
        except RuntimeError:
            changes.append("busy")
        finally:
            complete.set()

    worker = Thread(target=disable)
    worker.start()

    async def ready(_):
        if order == "disable_first":
            attempted.set()
            assert complete.wait(5)
        return {"status": "ready"}

    checks = []

    def quiescent():
        checks.append("checked")
        if order == "disable_after_check" and len(checks) == 2:
            attempted.set()
            assert complete.wait(5)

    monkeypatch.setattr(readiness, "inspect_recovery_readiness", ready)
    monkeypatch.setattr(readiness, "require_recovery_process_quiescence", quiescent)
    original_save = guard._save

    def save(phase, reason, **kwargs):
        if phase == "activated":
            attempted.set()
            assert complete.wait(5)
        original_save(phase, reason, **kwargs)

    monkeypatch.setattr(guard, "_save", save)
    try:
        if order == "contended":
            with manager._service_control_lock():
                with pytest.raises(ValueError, match="ACTIVATION_BLOCKED"):
                    await guard(settings)
        elif order in {"disable_first", "disable_after_check"}:
            with pytest.raises(ValueError, match="ACTIVATION_BLOCKED"):
                await guard(settings)
        else:
            await guard(settings)
            assert changes == ["busy"]
            assert json.loads(guard.receipt_path.read_text())["phase"] == "activated"
        if order != "activation_first":
            assert json.loads(guard.receipt_path.read_text())["phase"] != "activated"
        if order == "contended":
            rejected = json.loads(guard.receipt_path.read_text())
            assert rejected["reason"] == "PRE_ACTIVATION_REJECTED"
            assert rejected["failed_stage"] == "control_lock"
            assert rejected["safe_code"] == "AGENT_PAPER_SERVICE_CONTROL_BUSY"
            assert 0 <= rejected["stage_elapsed_ms"] <= rejected["activation_elapsed_ms"]
    finally:
        attempted.set()
        worker.join(5)
        assert not worker.is_alive()


def test_main_preserves_database_exception_when_exit_receipt_fails(tmp_path, monkeypatch, capsys):
    from nexus.ops import agent_paper_loop as loop
    from nexus.ops import agent_paper_recovery_activation as activation
    from sqlalchemy.exc import SQLAlchemyError

    env, generation, attempt, _ = state(tmp_path)
    (tmp_path / "infra").mkdir()
    (tmp_path / "infra/compose.yaml").write_text("fixture")
    monkeypatch.setattr(loop, "_validate_local_env", lambda *_: env)
    monkeypatch.setattr(
        loop,
        "load_local_host_environment",
        lambda *_a, **_k: {
            "NEXUS_AGENT_PAPER_CYCLE_ENABLED": "true",
            "NEXUS_AGENT_PAPER_ACCOUNT_ID": str(uuid4()),
            "AGENT_RUNTIME_MODE": "codex_sdk",
        },
    )
    guard = activation.make_recovery_guard(
        EngineSettings(),
        repo_root=tmp_path,
        env_file=env,
        generation=generation,
        attempt_id=attempt,
    )
    guard.receipt = {"phase": "activated"}
    original = SQLAlchemyError("private-database-message")
    observed = []

    def fail_save(*_):
        raise OSError("private-filesystem-message")

    monkeypatch.setattr(guard, "_save", fail_save)
    monkeypatch.setattr(activation, "make_recovery_guard", lambda *_a, **_k: guard)

    async def fail_loop(*_a, **_k):
        raise original

    monkeypatch.setattr(loop, "run_local_agent_paper_loop", fail_loop)

    # str() is called by main's final safe-error projection: retain object identity.
    class ObservedError(SQLAlchemyError):
        def __str__(self):
            observed.append(self)
            return super().__str__()

    original = ObservedError("private-database-message")
    assert (
        loop.main(
            [
                "--repo-root",
                str(tmp_path),
                "--env-file",
                str(env),
                "--recovery-generation",
                generation,
                "--recovery-attempt",
                attempt,
            ]
        )
        == 1
    )
    assert observed == [original]
    assert original.__notes__ == ["AGENT_PAPER_RECOVERY_EXIT_RECEIPT_WRITE_FAILED"]
    output = capsys.readouterr().out
    assert "private" not in output
    assert json.loads(output) == {"error_code": "AGENT_PAPER_LOOP_RESULT_UNKNOWN"}
    assert guard.receipt == {"phase": "activated"}
    with pytest.raises(OSError, match="private-filesystem-message"):
        guard.finish("stop_requested")


@pytest.mark.parametrize("kind", ["generic", "database", "interrupt", "cancelled"])
@pytest.mark.parametrize("write_fails", [False, True, "interrupt", "cancelled"])
def test_main_records_caught_exit_without_granting_recovery(
    tmp_path, monkeypatch, capsys, kind, write_fails
):
    import asyncio

    from nexus.ops import agent_paper_loop as loop
    from nexus.ops import agent_paper_recovery as readiness
    from nexus.ops import agent_paper_recovery_activation as activation

    env, generation, attempt, _ = state(tmp_path)
    (tmp_path / "infra").mkdir()
    (tmp_path / "infra/compose.yaml").write_text("fixture")
    settings = EngineSettings(release_revision="a" * 40)
    guard = activation.make_recovery_guard(
        settings, repo_root=tmp_path, env_file=env, generation=generation, attempt_id=attempt
    )

    async def ready(_):
        return {"status": "ready"}

    monkeypatch.setattr(readiness, "inspect_recovery_readiness", ready)
    monkeypatch.setattr(readiness, "require_recovery_process_quiescence", lambda: None)
    asyncio.run(guard(settings))
    before = guard.receipt_path.read_bytes()
    monkeypatch.setattr(loop, "_validate_local_env", lambda *_: env)
    monkeypatch.setattr(
        loop,
        "load_local_host_environment",
        lambda *_a, **_k: {
            "NEXUS_AGENT_PAPER_CYCLE_ENABLED": "true",
            "NEXUS_AGENT_PAPER_ACCOUNT_ID": str(uuid4()),
            "AGENT_RUNTIME_MODE": "codex_sdk",
        },
    )
    monkeypatch.setattr(activation, "make_recovery_guard", lambda *_a, **_k: guard)
    from sqlalchemy.exc import SQLAlchemyError

    observed = []

    class OriginalError(SQLAlchemyError if kind == "database" else RuntimeError):
        def __str__(self):
            observed.append(self)
            return super().__str__()

    original = OriginalError("private-response")
    error = {
        "generic": original,
        "database": original,
        "interrupt": KeyboardInterrupt("private-response"),
        "cancelled": asyncio.CancelledError("private-response"),
    }[kind]

    async def fail_loop(*_a, **_k):
        raise error

    monkeypatch.setattr(loop, "run_local_agent_paper_loop", fail_loop)
    if write_fails:

        def fail_replace(*_):
            raise OSError("private-filesystem")

        if write_fails is True:
            monkeypatch.setattr(activation.os, "replace", fail_replace)
        else:
            real_fsync = activation.os.fsync
            calls = []

            def interrupt_sync(descriptor):
                calls.append(descriptor)
                if len(calls) == 3:  # Receipt sync, after durable negative witness.
                    if write_fails == "interrupt":
                        raise KeyboardInterrupt("private-second-interrupt")
                    raise asyncio.CancelledError("private-second-cancel")
                real_fsync(descriptor)

            monkeypatch.setattr(activation.os, "fsync", interrupt_sync)
    argv = [
        "--repo-root",
        str(tmp_path),
        "--env-file",
        str(env),
        "--recovery-generation",
        generation,
        "--recovery-attempt",
        attempt,
    ]
    if kind == "cancelled":
        with pytest.raises(asyncio.CancelledError) as caught:
            loop.main(argv)
        assert caught.value is error
    else:
        assert loop.main(argv) == (130 if kind == "interrupt" else 1)
    if kind in {"generic", "database"}:
        assert observed == [error]
    output = capsys.readouterr().out
    assert "private" not in output
    receipt = json.loads(guard.receipt_path.read_text())
    assert receipt["attempt_id"] == attempt
    assert receipt["generation"] == generation
    if write_fails:
        assert guard.receipt_path.read_bytes() == before
        assert guard.receipt == json.loads(before)
        assert guard.receipt_path.with_suffix(".write-pending").exists()
        assert error.__notes__ == ["AGENT_PAPER_RECOVERY_EXIT_RECEIPT_WRITE_FAILED"]
    else:
        assert receipt["phase"] == "exited"
        assert receipt["reason"] == "unclassified"
        if kind == "database":
            assert "exit_stage" not in receipt
            return
        assert receipt["exit_stage"] == "host_loop"
        assert receipt["exit_code"] == (
            "AGENT_PAPER_LOOP_INTERRUPTED"
            if kind == "interrupt"
            else "AGENT_PAPER_LOOP_CANCELLED"
            if kind == "cancelled"
            else "AGENT_PAPER_LOOP_RESULT_UNKNOWN"
        )
        assert "private" not in json.dumps(receipt)


def test_failed_exit_write_keeps_in_memory_activation_unconfirmed(tmp_path, monkeypatch):
    from nexus.ops import agent_paper_recovery_activation as activation

    env, generation, attempt, _ = state(tmp_path)
    guard = activation.make_recovery_guard(
        EngineSettings(),
        repo_root=tmp_path,
        env_file=env,
        generation=generation,
        attempt_id=attempt,
    )
    guard.receipt = {"phase": "activated", "reason": "READY"}
    guard.receipt_path.write_text(json.dumps(guard.receipt))

    def fail_replace(*_):
        raise OSError("private-filesystem")

    monkeypatch.setattr(activation.os, "replace", fail_replace)
    with pytest.raises(OSError):
        guard.finish("stop_requested")
    assert guard.receipt == {"phase": "activated", "reason": "READY"}
    assert json.loads(guard.receipt_path.read_text()) == guard.receipt


@pytest.mark.parametrize("phase", ["checking", "rejected"])
def test_generic_failure_preserves_pre_activation_receipt(tmp_path, phase):
    from nexus.ops.agent_paper_recovery_activation import make_recovery_guard

    env, generation, attempt, _ = state(tmp_path)
    guard = make_recovery_guard(
        EngineSettings(),
        repo_root=tmp_path,
        env_file=env,
        generation=generation,
        attempt_id=attempt,
    )
    guard.receipt = {"phase": phase, "reason": "PRE_ACTIVATION_REJECTED"}
    guard.receipt_path.write_text(json.dumps(guard.receipt))
    before = guard.receipt_path.read_bytes()
    guard.finish_exception(RuntimeError("private"))
    assert guard.receipt_path.read_bytes() == before
    assert guard.receipt == json.loads(before)


@pytest.mark.parametrize("reason", ["stop_requested", "database_unavailable", "unclassified"])
def test_post_replace_failure_leaves_persistent_unconfirmed_write(tmp_path, monkeypatch, reason):
    import stat

    from nexus.ops import agent_paper_recovery_activation as activation

    env, generation, attempt, _ = state(tmp_path)
    guard = activation.make_recovery_guard(
        EngineSettings(),
        repo_root=tmp_path,
        env_file=env,
        generation=generation,
        attempt_id=attempt,
    )
    guard.receipt = {"phase": "activated", "reason": "READY"}
    guard.receipt_path.write_text(json.dumps(guard.receipt))
    real_fsync = activation.os.fsync
    replaced = []
    real_replace = activation.os.replace

    def replace(*args):
        real_replace(*args)
        replaced.append(True)

    def fsync(descriptor):
        if replaced and stat.S_ISDIR(activation.os.fstat(descriptor).st_mode):
            raise OSError("private-directory-sync")
        real_fsync(descriptor)

    monkeypatch.setattr(activation.os, "replace", replace)
    monkeypatch.setattr(activation.os, "fsync", fsync)
    with pytest.raises(OSError):
        guard.finish(reason)
    assert json.loads(guard.receipt_path.read_text())["phase"] == "exited"
    assert guard.receipt == {"phase": "activated", "reason": "READY"}
    assert guard.receipt_path.with_suffix(".write-pending").exists()
    with pytest.raises(FileExistsError):
        guard.finish("stop_requested")


@pytest.mark.asyncio
@pytest.mark.parametrize("outer_deadline", [True, False])
async def test_readiness_timeout_provenance_in_durable_rejection(
    tmp_path, monkeypatch, outer_deadline
):
    import asyncio
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock, Mock

    from nexus.ops import agent_paper_recovery as readiness
    from nexus.ops.agent_paper_recovery_activation import make_recovery_guard

    env, generation, attempt, _ = state(tmp_path)
    settings = EngineSettings(
        database_url="postgresql+asyncpg://local@127.0.0.1/test",
        agent_runtime_mode="codex_sdk",
        agent_paper_cycle_enabled=True,
        agent_paper_account_id=uuid4(),
        agent_paper_candidate_batch_id=uuid4(),
        agent_paper_formal_model_config_id=uuid4(),
        release_revision="a" * 40,
    )
    original_timeout = asyncio.timeout
    deadlines = []

    def deadline(seconds):
        deadlines.append(seconds)
        return original_timeout(0 if outer_deadline else seconds)

    @asynccontextmanager
    async def connect():
        await asyncio.sleep(0)
        raise TimeoutError("private-connect-timeout")
        yield  # pragma: no cover

    factory = Mock(side_effect=connect)
    factory.kw = {"bind": AsyncMock()}
    monkeypatch.setattr(readiness.asyncio, "timeout", deadline)
    monkeypatch.setattr(readiness, "session_factory", lambda _: factory)
    monkeypatch.setattr(readiness, "require_recovery_process_quiescence", lambda: None)
    guard = make_recovery_guard(
        settings, repo_root=tmp_path, env_file=env, generation=generation, attempt_id=attempt
    )
    with pytest.raises(ValueError, match="ACTIVATION_BLOCKED"):
        await guard(settings)
    receipt = json.loads(guard.receipt_path.read_text())
    assert deadlines == [23]
    assert receipt["attempt_id"] == attempt
    assert (receipt["phase"], receipt["reason"]) == ("rejected", "PRE_ACTIVATION_REJECTED")
    assert receipt["failed_stage"] == "database_session"
    assert receipt["safe_code"] == (
        "RECOVERY_CHECK_DEADLINE_EXCEEDED" if outer_deadline else "RECOVERY_DEPENDENCY_TIMEOUT"
    )
    assert 0 <= receipt["stage_elapsed_ms"] <= receipt["activation_elapsed_ms"]
    assert "private-connect-timeout" not in json.dumps(receipt)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "outcome",
    [
        "monitor_only",
        "v6_without_synthesis",
        "paid",
        "changed_stop",
        "sealed",
        "wrong_seal",
        "research_only",
        "research_wrong_seal",
    ],
)
async def test_clean_stop_process_policy_cannot_activate_paid_or_changed_origin(
    tmp_path, monkeypatch, outcome
):
    from nexus.ops import agent_paper_recovery, managed_exit_reconciliation
    from nexus.ops.agent_paper_recovery_activation import make_recovery_guard
    from nexus.paper import history_seal

    env, generation, attempt, target = state(tmp_path)
    settings = EngineSettings(release_revision="a" * 40)
    document = json.loads(target.read_text())
    document["attempt"].update(
        runtime_mode="monitor_only", clean_monitor_stop="b" * 64, clean_monitor_stop_hold="c" * 64
    )
    research = outcome.startswith("research_")
    if research:
        document["attempt"]["runtime_mode"] = "research_only"
    if outcome in {"sealed", "wrong_seal"} or research:
        document["attempt"]["clean_monitor_seal"] = "d" * 64
    target.write_text(json.dumps(document))
    checked = []
    exited_at = datetime(2026, 11, 25, tzinfo=UTC)
    evidence = ("b" * 64, {"runtime_mode": "monitor_only"}, "old-schema", exited_at)
    if outcome == "v6_without_synthesis":
        evidence[1]["verified_clean_synthesis"] = {
            "next_parent": {"candidate": "not-yet-classified"}
        }
    proofs = iter((evidence, None)) if outcome == "changed_stop" else None

    def read_stop(*_args, **options):
        assert options.get("same_boot", False) is research
        return evidence if proofs is None else next(proofs)

    monkeypatch.setattr(managed_exit_reconciliation, "read_clean_monitor_stop", read_stop)

    def forbid_paid_process_check():
        pytest.fail("the clean monitor-only path cannot use the paid process policy")

    monkeypatch.setattr(
        agent_paper_recovery, "require_recovery_process_quiescence", forbid_paid_process_check
    )
    monkeypatch.setattr(
        agent_paper_recovery,
        "require_monitor_replacement_process_quiescence",
        lambda: checked.append("monitor"),
    )

    def bark_disabled(_):
        assert outcome != "v6_without_synthesis", (
            "ordinary v6 must not gain a new Bark configuration gate"
        )

    monkeypatch.setattr(agent_paper_recovery, "require_research_bark_disabled", bark_disabled)
    monkeypatch.setattr(
        history_seal,
        "require_research_intake_processes_quiescent",
        lambda _: checked.append("research"),
    )

    async def inspect(_, *, sealed_monitor=None, research_only=False):
        assert research_only is research
        if outcome in {"sealed", "research_only"}:
            assert sealed_monitor.sealed_history == "d" * 64
        else:
            assert sealed_monitor is None
        return {
            "status": "research_only"
            if research
            else "ready"
            if outcome == "paid"
            else "monitor_only",
            "paid_dispatch_ready": outcome == "paid" or research,
        }

    monkeypatch.setattr(agent_paper_recovery, "inspect_recovery_readiness", inspect)

    async def original(_settings, _attempt, *, source_schema, exited_at, expected, clean_stop=None):
        from types import SimpleNamespace

        assert (source_schema, exited_at, expected) == ("old-schema", evidence[3], "c" * 64)
        if outcome in {"sealed", "wrong_seal"} or research:
            assert clean_stop == evidence[0]
            return SimpleNamespace(
                sealed_history=("d" if outcome in {"sealed", "research_only"} else "e") * 64,
                clean_synthesis=None,
            )

    monkeypatch.setattr(agent_paper_recovery, "inspect_monitor_replacement", original)
    guard = make_recovery_guard(
        settings, repo_root=tmp_path, env_file=env, generation=generation, attempt_id=attempt
    )
    mode = "research" if research else "monitor"
    if outcome in {"monitor_only", "v6_without_synthesis", "sealed", "research_only"}:
        assert await guard(settings) == ("research_only" if research else "monitor_only")
        assert checked == [mode, mode]
    else:
        with pytest.raises(ValueError, match="RECOVERY_ACTIVATION_BLOCKED"):
            await guard(settings)
        assert checked == [mode]
        assert json.loads(guard.receipt_path.read_text())["phase"] != "activated"


@pytest.mark.parametrize("replacement", [None, {"source_receipt": "0" * 64}])
def test_fixed_clean_parent_rejects_late_removal_or_change(tmp_path, replacement):
    activation = importlib.import_module("nexus.ops.agent_paper_recovery_activation")
    env, generation, attempt, target = state(tmp_path)
    settings = EngineSettings(release_revision="a" * 40)
    guard = activation.make_recovery_guard(
        settings, repo_root=tmp_path, env_file=env, generation=generation, attempt_id=attempt
    )
    guard._selected_clean_parent = {
        "source_attempt": str(uuid4()),
        "source_receipt": "a" * 64,
        "root_digest": "b" * 64,
        "source_exit_ns": 1000000,
    }
    guard._clean_selector_fixed = True
    data = json.loads(target.read_text())
    data["attempt"]["clean_monitor_stop"] = "c" * 64
    if replacement is not None:
        data["attempt"]["clean_synthesis_parent"] = {**guard._selected_clean_parent, **replacement}
    target.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="AGENT_PAPER"):
        guard._validate(settings)


@pytest.mark.parametrize("changed", ["receipt", "nanosecond"])
def test_monitor_final_ancestry_rejects_self_consistent_but_changed_source(
    tmp_path, monkeypatch, changed
):
    from copy import deepcopy

    from nexus.ops.agent_paper_recovery_activation import RecoveryActivation

    env, generation, attempt, _ = state(tmp_path)
    guard = RecoveryActivation(
        EngineSettings(),
        repo_root=tmp_path,
        env_file=env,
        generation=generation,
        attempt_id=attempt,
    )
    original = (
        {},
        "origin",
        1.0,
        {
            "clean_source": {
                "next_parent": {
                    "source_receipt": "a" * 64,
                    "source_exit_ns": 1700000000000000000,
                }
            }
        },
    )
    selected = deepcopy(original)
    parent = selected[3]["clean_source"]["next_parent"]
    parent["source_receipt" if changed == "receipt" else "source_exit_ns"] = (
        "b" * 64 if changed == "receipt" else 1700000000000000001
    )
    guard._monitor_synthesis_origin = selected
    monkeypatch.setattr(guard, "_validate", lambda settings: original)
    with pytest.raises(ValueError, match="AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"):
        guard.verify_monitor_synthesis_ancestry()
    guard._monitor_synthesis_origin = original
    guard.verify_monitor_synthesis_ancestry()


def runtime_guard(tmp_path, mode):
    import os

    from nexus.ops import agent_paper_recovery_activation as activation

    env, generation, attempt, target = state(tmp_path)
    doc = json.loads(target.read_text())
    doc["attempt"]["runtime_mode"] = mode
    target.write_text(json.dumps(doc))
    guard = activation.RecoveryActivation(
        EngineSettings(release_revision=doc["revision"]),
        repo_root=tmp_path,
        env_file=env,
        generation=generation,
        attempt_id=attempt,
    )
    guard.receipt = {"phase": "activated", "pid": os.getpid()}
    guard.receipt_path.write_text(json.dumps(guard.receipt))
    guard.receipt_path.chmod(0o600)
    guard._monitor_config_hash = doc["config_hash"]
    return guard, target


@pytest.mark.parametrize("mode", ["monitor_only", "research_only"])
@pytest.mark.parametrize("fault", ["boot", "revision", "checkout"])
@pytest.mark.parametrize("outcome", ["transient", "persistent", "revoked", "changed", "late"])
def test_activation_rechecks_only_transient_local_timeout(
    tmp_path, monkeypatch, capsys, mode, fault, outcome
):
    import subprocess

    from nexus.ops import agent_paper_recovery_activation as activation

    guard, target = runtime_guard(tmp_path, mode)
    calls = []
    now = [0]
    monkeypatch.setattr(activation, "monotonic_ns", lambda: now[0])

    def probe(step, timeout):
        assert 0 < timeout <= 5
        calls.append(step)
        if step != fault or (calls.count(step) > 1 and outcome != "persistent"):
            return
        now[0] += 15_000_000_000 if outcome == "late" else 5_000_000_000
        if outcome == "revoked":
            target.write_text(json.dumps({**json.loads(target.read_text()), "desired": "disabled"}))
        raise subprocess.TimeoutExpired(["private-command", "private-argument"], timeout)

    def boot(timeout=5):
        probe("boot", timeout)
        return "11111111-1111-1111-1111-111111111111"

    def revision(cmd, *, text, timeout):
        probe("revision", timeout)
        return "a" * 40

    def checkout(cmd, *, capture_output, check, timeout):
        probe("checkout", timeout)
        return subprocess.CompletedProcess(cmd, int(outcome == "changed"))

    monkeypatch.setattr(activation, "_boot_id", boot)
    monkeypatch.setattr(activation.subprocess, "check_output", revision)
    monkeypatch.setattr(activation.subprocess, "run", checkout)
    verify = (
        guard.verify_monitor_runtime if mode == "monitor_only" else guard.verify_research_runtime
    )
    if outcome == "transient":
        verify()
        assert calls[-3:] == ["boot", "revision", "checkout"]
        assert calls.count("boot") == 2
    elif outcome in {"persistent", "late"}:
        with pytest.raises(subprocess.TimeoutExpired):
            verify()
        assert calls.count(fault) == (1 if outcome == "late" else 2)
    else:
        with pytest.raises(ValueError, match="AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"):
            verify()
        if outcome == "revoked":
            assert calls.count("boot") == 1
    err = capsys.readouterr().err
    assert "private-" not in err
    assert str(tmp_path) not in err
    event = json.loads(err.splitlines()[0])
    assert event["dependency"] == fault
    assert event["mode"] == mode
    assert event["event"] == "agent_paper.activation.dependency_timeout"


@pytest.mark.parametrize(
    "outcome, expected_step, boots",
    [
        ("running", None, 2),
        ("unknown", "process_status", 2),
        ("disabled", "service_state", 1),
        ("new_generation", "service_state", 1),
        ("changed_config", "configuration", 1),
        ("receipt_closed", "receipt", 1),
        ("stale", "process_status", 2),
        ("wrong_pid", "process_status", 2),
        ("changed_binding", "process_binding", 2),
        ("lost_link", "process_link", 2),
        ("replaced_twice", "process_status", 2),
        ("during_read", "process_status", 2),
        ("in_place", "process_status", 2),
        ("after_checkout", "process_status", 2),
        ("bad_mode", "process_status", 1),
        ("unlinked", "process_status", 1),
        ("hardlink", "process_status", 1),
        ("symlink", "process_status", 1),
        ("late", "process_status", 1),
        ("timeout_on_recheck", "revision", 2),
        ("timeout_then_replace", "process_status", 2),
        ("binding_replaced", "process_binding", 1),
        ("receipt_replaced", "receipt", 0),
        ("state_replaced", "service_state", 0),
    ],
)
def test_activation_rechecks_only_proven_process_status_exchange(
    tmp_path, monkeypatch, capsys, outcome, expected_step, boots
):
    import asyncio
    import os
    import subprocess
    from types import SimpleNamespace

    from nexus.ops import agent_paper_recovery_activation as activation
    from nexus.ops import split_process as pair
    from nexus.ops.heartbeat_diagnostics import (
        HeartbeatPhase,
        heartbeat_failure_fields,
        heartbeat_phase,
    )

    guard, control = runtime_guard(tmp_path, "research_only")
    parent = os.getppid()
    guard.receipt["pid"] = parent
    guard.receipt_path.write_text(json.dumps(guard.receipt))
    status = guard.directory / f"research-process-{guard.attempt_id}.json"
    binding = status.with_suffix(".binding")
    pair._save(binding, {"binding": "test"}, first=True)
    child = pair.ResearchLink.__new__(pair.ResearchLink)
    child.spec = SimpleNamespace(
        parent=parent, path=status, settings=guard.settings, activation=guard
    )
    child.identity = pair.digest({"binding": "test"})
    child.start = asyncio.Event()
    child.start.set()
    child.link = SimpleNamespace(fresh=True)
    monkeypatch.setattr(pair, "_child", child)
    doc = {
        "state": "running",
        "version": 1,
        "attempt_id": guard.attempt_id,
        "revision": guard.settings.release_revision,
        "parent_pid": parent,
        "child_pid": os.getpid(),
        "updated_at": datetime.now(UTC).isoformat(),
    }
    pair._save(status, doc, first=True)
    target = {
        "binding_replaced": binding,
        "receipt_replaced": guard.receipt_path,
        "state_replaced": control,
    }.get(outcome, status)
    staged = target.with_suffix(".stage")
    if outcome == "unknown":
        doc["state"] = "unknown"
    if outcome == "wrong_pid":
        doc["child_pid"] = 1
    if outcome == "stale":
        doc["updated_at"] = "2020-01-01T00:00:00+00:00"
    if target != status:
        doc = json.loads(target.read_text())
    pair._save(staged, doc, first=True)
    if outcome == "bad_mode":
        staged.chmod(0o644)
    now, events, links = [0], [], []
    real_fstat = os.fstat
    monkeypatch.setattr(activation, "monotonic_ns", lambda: now[0])

    def boot(timeout=5):
        events.append("boot")
        assert 0 < timeout <= 5
        if outcome == "timeout_then_replace" and events.count("boot") == 1:
            raise subprocess.TimeoutExpired("private-command", 5)
        if outcome == "replaced_twice" and events.count("boot") == 2:
            pair._save(status, doc)
        return "11111111-1111-1111-1111-111111111111"

    def revision(cmd, *, text, timeout):
        events.append("revision")
        if outcome == "timeout_on_recheck":
            raise subprocess.TimeoutExpired("private-command", 5)
        return guard.settings.release_revision

    def checkout(cmd, **kwargs):
        events.append("checkout")
        if outcome == "after_checkout":
            pair._save(status, doc)
        return subprocess.CompletedProcess(cmd, 0)

    load = json.load

    def read_body(stream):
        value = load(stream)
        if value == doc and target == status:
            if outcome == "during_read":
                pair._save(status, doc)
            if outcome == "in_place":
                status.write_text(json.dumps({**doc, "state": "unknown"}))
        return value

    def exchange(fd):
        opened = real_fstat(fd)
        if not links and opened.st_ino == target.lstat().st_ino:
            if outcome == "hardlink":
                os.link(target, target.with_suffix(".other"))
            elif outcome == "unlinked":
                target.unlink()
            elif outcome == "symlink":
                target.unlink()
                target.symlink_to(staged)
            else:
                os.replace(staged, target)
            if outcome == "changed_binding":
                pair._save(binding, {"binding": "private-details"})
            elif outcome == "lost_link":
                child.link.fresh = False
            elif outcome in {"disabled", "new_generation"}:
                old = json.loads(control.read_text())
                if outcome == "disabled":
                    old["desired"] = "disabled"
                else:
                    old["attempt"]["generation"] = str(uuid4())
                control.write_text(json.dumps(old))
            elif outcome == "changed_config":
                guard.env_file.write_text("private-config")
            elif outcome == "receipt_closed":
                guard.receipt_path.write_text(json.dumps({**guard.receipt, "phase": "exited"}))
            elif outcome == "late":
                now[0] += 12_000_000_000
            opened = real_fstat(fd)
            links.append(opened.st_nlink)
        return opened

    monkeypatch.setattr(activation, "_boot_id", boot)
    monkeypatch.setattr(activation.subprocess, "check_output", revision)
    monkeypatch.setattr(activation.subprocess, "run", checkout)
    monkeypatch.setattr(activation.os, "fstat", exchange)
    monkeypatch.setattr(activation.json, "load", read_body)
    if expected_step is None:
        guard.verify_research_runtime()
        assert events == ["boot", "boot", "revision", "checkout"]
    else:
        with (
            pytest.raises((ValueError, OSError, subprocess.TimeoutExpired)) as caught,
            heartbeat_phase(HeartbeatPhase.ACTIVATION),
        ):
            guard.verify_research_runtime()
        fields = heartbeat_failure_fields(caught.value)
        assert fields["heartbeat_phase"] == "activation"
        assert fields["heartbeat_activation_step"] == expected_step
        assert fields["heartbeat_activation_error"] == {
            "unlinked": "missing",
            "timeout_on_recheck": "dependency_timeout",
        }.get(outcome, "invalid_identity")
        assert not any(s in str(fields) for s in ("private-", str(tmp_path)))
        assert ("checkout" in events) == (outcome == "after_checkout")
    assert events.count("boot") == boots
    assert links == [2 if outcome == "hardlink" else 0]
    err = capsys.readouterr().err
    assert "private-" not in err and str(tmp_path) not in err
    if outcome == "running":
        assert [json.loads(line)["event"] for line in err.splitlines()] == [
            "agent_paper.activation.status_replaced",
            "agent_paper.activation.reverified",
        ]


@pytest.mark.parametrize(
    "defect", ["none", "scope", "digest", "owner", "pending", "unrelated", "dual"]
)
def test_only_committed_witnessed_readback_accepts_the_same_acknowledged_activation(
    tmp_path, monkeypatch, defect
):
    from types import SimpleNamespace

    from nexus.ops import agent_paper_recovery_activation as activation
    from nexus.ops.split_exit_evidence import HELD_OBSERVED

    env, generation, attempt, target = state(tmp_path)
    settings = EngineSettings(release_revision="a" * 40)
    guard = activation.RecoveryActivation(
        settings, repo_root=tmp_path, env_file=env, generation=generation, attempt_id=attempt
    )
    original = {"id": str(uuid4())}
    guard._monitor_synthesis_origin = ({**original, "verified_exit_hash": "b" * 64}, "d" * 64, 1.0)
    guard.monitor_replacement = SimpleNamespace(
        idle_successor=None,
        idle_split={"contract": HELD_OBSERVED if defect != "unrelated" else "published_idle_v1"},
        sdk_research_exit=lambda _: True,
    )
    value = json.loads(target.read_text())
    active = value.pop("attempt")
    active.update(runtime_mode="monitor_only", exit_reconciliation_sha256="f" * 64)
    if defect == "owner":
        active["id"] = str(uuid4())
    value.update(active_attempt=active, attempt=None)
    if defect == "pending":
        value["attempt"] = {**active, "id": str(uuid4())}
    if defect == "dual":
        value["exit_reconciliation"] = {"consumed_by": attempt}
    target.write_text(json.dumps(value))
    monkeypatch.setattr(activation, "manual_host_scope", lambda _: "1" * 64)
    parent = dict(
        scope="2" * 64 if defect == "scope" else "1" * 64,
        attempt=original,
        origin="d" * 64,
        exited=1.0,
        exit_hash="3" * 64 if defect == "digest" else "b" * 64,
    )
    helper = tmp_path / "scripts/macos/agent-paper-reconciliation.py"
    helper.write_text(
        "def sdk_monitor_source(root, state, attempt):\n"
        f"    return {{'verified_sdk_parent':{parent!r}}}\n"
    )
    with pytest.raises(ValueError):
        guard._validate(settings)
    if defect == "none":
        guard.verify_witnessed_readback()
    else:
        with pytest.raises(ValueError):
            guard.verify_witnessed_readback()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault,calls",
    [
        ("before", ["bark", "host"]),
        ("after", ["bark", "host", "bark", "host"]),
        ("bark", ["bark", "host", "bark"]),
        ("bark_timeout", ["bark", "host", "bark"]),
        ("bark_error", ["bark", "host", "bark"]),
        ("bark_incomplete", ["bark", "host", "bark"]),
    ],
)
async def test_restricted_process_diagnostics_preserve_activation_evidence(
    tmp_path, monkeypatch, capsys, fault, calls
):
    import subprocess
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.ops import agent_paper_recovery as readiness
    from nexus.ops import agent_paper_recovery_activation as activation
    from nexus.paper import history_seal

    env, generation, attempt, _ = state(tmp_path)
    settings = EngineSettings(release_revision="a" * 40)
    guard = activation.make_recovery_guard(
        settings, repo_root=tmp_path, env_file=env, generation=generation, attempt_id=attempt
    )
    monkeypatch.setattr(activation.subprocess, "check_output", lambda *_a, **_kw: "fixture-start")
    monkeypatch.setattr(guard, "_validate", lambda *_a, **_kw: ({}, "b" * 64, 1.0))
    monkeypatch.setattr(
        readiness,
        "inspect_published_monitor_replacement",
        AsyncMock(return_value=SimpleNamespace(clean_synthesis=None)),
    )
    monkeypatch.setattr(
        readiness,
        "inspect_recovery_readiness",
        AsyncMock(return_value={"status": "monitor_only", "paid_dispatch_ready": False}),
    )
    events = []

    def bark(_):
        events.append("bark")
        if events.count("bark") == 2:
            if fault == "bark":
                raise ValueError("private-detail")
            if fault == "bark_timeout":
                raise subprocess.TimeoutExpired(
                    ["private-docker", "inspect", "private-id"],
                    5,
                    output="private-output",
                    stderr="private-error",
                )
            if fault == "bark_error":
                raise subprocess.CalledProcessError(
                    1,
                    ["private-docker", "ps", "private-filter"],
                    output="private-output",
                    stderr="private-error",
                )
            if fault == "bark_incomplete":
                raise KeyError("private-detail")

    def quiet():
        events.append("host")
        if fault == "before" or fault == "after" and events.count("host") == 2:
            raise history_seal.ResearchProcessDiagnosticError(
                "HOST_SIGNATURE_UNCONFIRMED",
                issue=history_seal._ProcessCheckIssue.TIMEOUT,
                signature="running_process",
            )

    monkeypatch.setattr(readiness, "require_research_bark_disabled", bark)
    monkeypatch.setattr(readiness, "require_monitor_replacement_process_quiescence", quiet)
    expected_error = {
        "bark_timeout": subprocess.TimeoutExpired,
        "bark_error": subprocess.CalledProcessError,
    }.get(fault, ValueError)
    with pytest.raises(expected_error) as failure:
        await guard(settings)
    guard.finish_exception(failure.value)
    assert events == calls
    receipt = json.loads(guard.receipt_path.read_text())
    captured = capsys.readouterr()
    assert "private-" not in json.dumps(receipt) + captured.err + captured.out
    assert captured.out == ""
    stage = "process_before_check" if fault == "before" else "process_after_check"
    if fault.startswith("bark"):
        diagnostic = {"diagnostic_stage": "bark", "diagnostic_code": "BARK_DISABLED_UNCONFIRMED"}
        if fault == "bark_timeout":
            diagnostic.update(diagnostic_issue="timeout", diagnostic_command="docker_inspect")
        if fault == "bark_error":
            diagnostic.update(diagnostic_issue="nonzero_exit", diagnostic_command="docker_ps")
    else:
        diagnostic = {
            "diagnostic_stage": "research_processes",
            "diagnostic_code": "HOST_SIGNATURE_UNCONFIRMED",
            "diagnostic_command": "codesign",
            "diagnostic_issue": "timeout",
            "diagnostic_signature": "running_process",
        }
    if fault in {"bark_timeout", "bark_error", "bark_incomplete"}:
        assert receipt["phase"] == "checking"
        assert "failed_stage" not in receipt and "process_check" not in receipt
        assert json.loads(captured.err) == {
            "event": "agent_paper_activation_check_unconfirmed",
            "failed_stage": stage,
            "process_check": diagnostic,
        }
    else:
        assert captured.err == ""
        assert receipt["phase"] == "rejected"
        assert receipt["reason"] == "PRE_ACTIVATION_REJECTED"
        assert receipt["safe_code"] == "PROCESS_QUIESCENCE_UNCONFIRMED"
        assert receipt["failed_stage"] == stage
        assert receipt["activation_elapsed_ms"] >= receipt["stage_elapsed_ms"] >= 0
        assert receipt["process_check"] == diagnostic
