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


def state(tmp_path):
    env = tmp_path / "service.env"
    env.write_text("local-fixture\n")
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


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "disabled",
        "generation",
        "config",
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
        settings, repo_root=tmp_path, env_file=env, generation=generation, attempt_id=attempt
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
