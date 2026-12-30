"""Lifecycle reconciliation holds real isolated locks and never starts business work."""

import asyncio
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest
from nexus.ops import agent_paper_loop as loop
from nexus.ops import agent_paper_recovery as recovery
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.settings import AgentRuntimeMode, EngineSettings


def settings():
    return EngineSettings(
        database_url="postgresql+asyncpg://local@127.0.0.1/test",
        agent_runtime_mode="codex_sdk",
        agent_paper_cycle_enabled=True,
        agent_paper_account_id=UUID(int=1),
        agent_paper_candidate_batch_id=UUID(int=2),
        agent_paper_formal_model_config_id=UUID(int=3),
        release_revision="a" * 40,
    )


@pytest.fixture
def boundaries(monkeypatch, tmp_path):
    from nexus.ops import managed_exit_reconciliation as adapter
    from nexus.paper.manual_entry import manual_host_scope

    source = Path(__file__).resolve().parents[4] / "scripts/macos/agent-paper-loop-service.py"
    spec = importlib.util.spec_from_file_location("managed_exit_test_service", source)
    service = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(service)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path / "home"))
    events = []
    config = settings()
    ready = {
        "status": "ready",
        "migration_head": CURRENT_MIGRATION_HEAD,
        "scope_hash": manual_host_scope(config),
        "execution_locked": True,
        "external_requests": 0,
        "checked_at": "2026-10-27T14:00:00+00:00",
        "blocking_codes": [],
    }

    def held():
        with pytest.raises(RuntimeError, match="AGENT_PAPER_SERVICE_CONTROL_BUSY"):
            with service._service_control_lock():
                pytest.fail("manager lock was not held")
        with pytest.raises(RuntimeError, match="AGENT_PAPER_LOOP_ALREADY_RUNNING"):
            with loop.acquire_agent_paper_lock():
                pytest.fail("lifetime lock was not held")

    def quiet():
        held()
        events.append("quiescence")

    def capture(*args):
        held()
        events.append("capture")
        return {"opaque": "old immutable identity"}

    async def inspect(effective):
        held()
        assert effective is config
        events.append("canonical")
        return ready

    def publish(*args, **kwargs):
        held()
        events.append("publish")
        assert kwargs["capture"] == {"opaque": "old immutable identity"}
        assert kwargs["readiness"] is ready
        return {
            "status": "eligible_at_check" if kwargs["check_only"] else "reconciled",
            "proof_id": str(UUID(int=7)),
            "proof_hash": "b" * 64,
            "private": "must-not-leak",
        }

    helper = SimpleNamespace(capture_exit=capture, publish_exit=publish, SAFE_CODES=frozenset())
    monkeypatch.setattr(service, "_recovery_module", lambda: object())
    monkeypatch.setattr(service, "_reconciliation_module", lambda: helper, raising=False)
    monkeypatch.setattr(adapter, "_load_service", lambda _: service)
    monkeypatch.setattr(recovery, "require_recovery_process_quiescence", quiet)
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", inspect)
    return adapter, service, helper, config, ready, events


@pytest.mark.parametrize("check_only", [True, False])
def test_reconciliation_keeps_both_locks_through_capture_canonical_check_and_publish(
    boundaries, tmp_path, check_only
):
    adapter, _, _, config, _, events = boundaries
    result = adapter.reconcile_managed_exit(
        config,
        repo_root=tmp_path,
        env_file=tmp_path / "env",
        project="nexus",
        check_only=check_only,
    )
    assert events == ["quiescence", "capture", "canonical", "quiescence", "publish"]
    assert result["status"] == ("eligible_at_check" if check_only else "reconciled")
    assert result["execution_locked"] is True and result["external_requests"] == 0
    assert "private" not in result


@pytest.mark.parametrize("check_only", [True, False])
def test_capture_quiescence_uses_old_exit_without_publishing_recovery(
    boundaries, monkeypatch, tmp_path, check_only
):
    from nexus.ops import quiesced_sec_capture

    adapter, service, helper, config, _, events = boundaries
    config = config.model_copy(update={"agent_runtime_mode": AgentRuntimeMode.RESPONSES})
    attempt = {"id": str(UUID(int=7)), "runtime_mode": "research_only", "revision": "a" * 40}
    original = UUID(int=8)
    old_receipt = {
        "producer": {
            "active_attempt": attempt,
            "schema": CURRENT_MIGRATION_HEAD,
            "receipt_sha256": "b" * 64,
        },
        "reconciliation_revision": "a" * 40,
    }
    env = tmp_path / "env"
    env.write_text("NEXUS_BARK_ENABLED=false\n")
    manager = SimpleNamespace(read=lambda _: {"attempt": None, "active_attempt": attempt})
    monkeypatch.setattr(service, "_recovery_module", lambda: manager)
    monkeypatch.setattr(helper, "capture_exit", lambda *_: old_receipt)
    monkeypatch.setattr(
        helper, "monitor_replacement_exited_at", lambda *_, **__: 500.0, raising=False
    )
    monkeypatch.setattr(recovery, "require_research_bark_disabled", lambda _: None)
    monkeypatch.setattr(recovery, "require_monitor_replacement_process_quiescence", lambda: None)
    monkeypatch.setattr(quiesced_sec_capture, "require_capture_processes_quiescent", lambda: None)

    async def close(_settings, _root, operation, *, revalidate, **kwargs):
        assert operation == original
        assert kwargs["attempt"] == attempt and kwargs["exit_hash"] == "b" * 64
        assert kwargs["check_only"] is check_only
        revalidate()
        with pytest.raises(RuntimeError, match="AGENT_PAPER_SERVICE_CONTROL_BUSY"):
            with service._service_control_lock():
                pytest.fail("capture was outside the maintenance lock")
        with pytest.raises(RuntimeError, match="AGENT_PAPER_LOOP_ALREADY_RUNNING"):
            with loop.acquire_agent_paper_lock():
                pytest.fail("capture was outside the lifetime lock")
        return {"status": "capture_quiescence_eligible" if check_only else "capture_quiesced"}

    monkeypatch.setattr(quiesced_sec_capture, "quiesce_capture", close)
    result = adapter.reconcile_managed_exit(
        config,
        repo_root=tmp_path,
        env_file=env,
        project="nexus-fosun-live",
        check_only=check_only,
        monitor_research_exit_attempt_id=UUID(attempt["id"]),
        quiesce_sec_capture_id=original,
    )
    assert result["status"] == ("capture_quiescence_eligible" if check_only else "capture_quiesced")
    assert result["current_eligible"] is False
    assert result["external_requests"] == 0
    assert events == []


@pytest.mark.parametrize("fault", [None, "ready", "changed_origin", "unquiet"])
def test_monitor_replacement_requires_the_same_origin_and_denied_readiness(
    boundaries, monkeypatch, tmp_path, fault
):
    from datetime import UTC, datetime

    adapter, service, helper, config, ready, events = boundaries
    config = config.model_copy(update={"agent_runtime_mode": AgentRuntimeMode.RESPONSES})
    attempt = {"id": str(UUID(int=7)), "runtime_mode": "monitor_only", "revision": "a" * 40}
    capture = {
        "producer": {"active_attempt": attempt, "schema": CURRENT_MIGRATION_HEAD},
        "reconciliation_revision": "a" * 40,
    }
    manager = SimpleNamespace(read=lambda _: {"attempt": None, "active_attempt": attempt})
    monkeypatch.setattr(service, "_recovery_module", lambda: manager)
    monkeypatch.setattr(helper, "capture_exit", lambda *_: capture)
    monkeypatch.setattr(helper, "monitor_replacement_exited_at", lambda *_: 500, raising=False)

    def no_successor(root, state, old, exited_at):
        assert root == tmp_path and state["active_attempt"] == old == attempt and exited_at == 500
        return None, None

    monkeypatch.setattr(helper, "synthesis_successor", no_successor, raising=False)

    async def origin(
        _settings,
        prior,
        *,
        expected=None,
        exited_at=None,
        research_exit=False,
        source_exit_hash=None,
        source_schema=None,
        sealed_monitor_exit=False,
    ):
        assert not research_exit and not sealed_monitor_exit
        assert source_exit_hash is None and source_schema is None
        assert prior == attempt and exited_at == datetime.fromtimestamp(500, tz=UTC)
        events.append("old_origin")
        if fault == "changed_origin" and expected is not None:
            raise ValueError("private-origin-detail")
        return SimpleNamespace(digest="b" * 64)

    def quiet():
        events.append("restricted_process_check")
        if fault == "unquiet":
            raise ValueError("private-process-detail")

    async def inspect(_settings):
        events.append("canonical")
        ready.update(
            status="ready" if fault == "ready" else "monitor_only",
            paid_dispatch_ready=fault == "ready",
            scope_hash=adapter.manual_host_scope(config),
        )
        return ready

    def publish(*_args, **kwargs):
        assert kwargs["monitor_only_origin"] == "b" * 64
        events.append("publish")
        return {"status": "eligible_at_check"}

    monkeypatch.setattr(recovery, "inspect_monitor_replacement", origin)
    monkeypatch.setattr(recovery, "require_monitor_replacement_process_quiescence", quiet)
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", inspect)
    monkeypatch.setattr(helper, "publish_exit", publish)
    result = adapter.reconcile_managed_exit(
        config,
        repo_root=tmp_path,
        env_file=tmp_path / "env",
        project="nexus-fosun-live",
        check_only=True,
    )
    assert "quiescence" not in events
    assert ("publish" in events) is (fault is None)
    assert result["status"] == ("eligible_at_check" if fault is None else "blocked")
    assert "private" not in json.dumps(result)


@pytest.mark.parametrize(
    "fault",
    ["blocked", "db_error", "schema", "scope", "first_quiet", "second_quiet", "capture", "publish"],
)
def test_failure_never_publishes_or_exposes_raw_errors(boundaries, monkeypatch, tmp_path, fault):
    adapter, _, helper, config, ready, events = boundaries
    if fault == "blocked":
        ready.update(status="blocked", blocking_codes=["MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"])
    elif fault == "schema":
        ready["migration_head"] = "old-schema"
    elif fault == "scope":
        ready["scope_hash"] = "c" * 64
    elif fault == "db_error":

        async def fail(_):
            events.append("db_error")
            raise RuntimeError("private-canary")

        monkeypatch.setattr(recovery, "inspect_recovery_readiness", fail)
    elif fault in {"first_quiet", "second_quiet"}:
        original = recovery.require_recovery_process_quiescence
        calls = []

        def quiet():
            original()
            calls.append(True)
            if len(calls) == (1 if fault == "first_quiet" else 2):
                raise RuntimeError("private-canary")

        monkeypatch.setattr(recovery, "require_recovery_process_quiescence", quiet)
    else:

        def fail(*a, **kw):
            raise ValueError("private-canary")

        monkeypatch.setattr(helper, "capture_exit" if fault == "capture" else "publish_exit", fail)
    result = adapter.reconcile_managed_exit(
        config, repo_root=tmp_path, env_file=tmp_path / "env", project="nexus", check_only=False
    )
    assert result["status"] == "blocked" and result["current_eligible"] is False
    assert "publish" not in events
    assert "private" not in str(result)
    if fault == "blocked":
        assert result["blocking_codes"] == ["MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"]


@pytest.mark.parametrize("which", ["control", "lifetime"])
def test_contended_real_locks_refuse_without_capture_or_database(boundaries, tmp_path, which):
    adapter, service, _, config, _, events = boundaries
    lock = service._service_control_lock if which == "control" else loop.acquire_agent_paper_lock
    with lock():
        result = adapter.reconcile_managed_exit(
            config, repo_root=tmp_path, env_file=tmp_path / "env", project="nexus", check_only=True
        )
    assert result["blocking_codes"] == ["AGENT_PAPER_EXIT_RECONCILIATION_LOCK_BUSY"]
    assert events == []


@pytest.mark.parametrize("commit_fails", [False, True])
def test_actual_canonical_entry_is_read_only_and_commits_before_publish(
    boundaries, monkeypatch, tmp_path, commit_fails
):
    from contextlib import asynccontextmanager
    from datetime import UTC, datetime

    adapter, _, _, config, ready, events = boundaries
    # Restore the real canonical function; only its database boundary and domain
    # readers use isolated doubles. The adapter cannot substitute a weaker check.
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", _CANONICAL)
    at = datetime(2026, 10, 27, 14, tzinfo=UTC)
    values = iter([at, CURRENT_MIGRATION_HEAD, None, False, None])
    statements = []

    class Session:
        def __init__(self):
            self.info = {}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def execute(self, statement, parameters=None):
            statements.append(str(statement))
            if "FROM single_sol_budget_scopes" in str(statement):
                assert parameters == {"day": at.date()}
                events.append("canonical_budget_scope")
                return SimpleNamespace(mappings=lambda: SimpleNamespace(one_or_none=lambda: None))

        async def scalar(self, statement, parameters=None):
            if "formal_intraday_intents" in str(statement):
                assert parameters["account"] == config.agent_paper_account_id
                assert parameters["model"] == config.agent_paper_formal_model_config_id
                return None  # No live frozen intent.
            if "to_regclass('research_stage_terminal')" in str(statement):
                events.append("canonical_accounting")
                return "research_stage_terminal"
            return next(values)

        async def scalars(self, statement):
            statements.append(str(statement))
            return ()  # No unresolved research reservations in this ready fixture.

        async def get(self, model, record_id):
            assert (
                model is AgentModelConfigRecord
                and record_id == config.agent_paper_formal_model_config_id
            )
            return AgentModelConfigRecord(id=record_id, created_at=at, platform_profile=None)

        @asynccontextmanager
        async def begin(self):
            yield
            events.append("canonical_commit")
            if commit_fails:
                raise RuntimeError("private-commit-canary")

    class Factory:
        def __call__(self):
            return Session()

        kw = {"bind": SimpleNamespace(dispose=lambda: asyncio.sleep(0))}

    class Read:
        def __init__(self, *args):
            pass

        async def account(self):
            return SimpleNamespace(id=config.agent_paper_account_id), None

    async def batch(*a, **kw):
        return SimpleNamespace(account_id=config.agent_paper_account_id, created_at=at)

    async def admit(*a, **kw):
        assert kw["read_only"] is True and kw["account_id"] == config.agent_paper_account_id
        events.append("canonical_account_admission")
        return ()

    monkeypatch.setattr(recovery, "session_factory", lambda _: Factory())
    monkeypatch.setattr(recovery, "PaperReadService", Read)
    monkeypatch.setattr(recovery, "load_agent_paper_candidate_batch", batch)
    monkeypatch.setattr(recovery, "inspect_recovery_terminal_holds", admit)
    # Real canonical returns a newly built result, not the fixture's shared dict.
    helper = boundaries[2]

    def publish(*a, **kw):
        assert "canonical_commit" in events
        events.append("publish")
        return {"status": "eligible_at_check"}

    monkeypatch.setattr(helper, "publish_exit", publish)
    result = adapter.reconcile_managed_exit(
        config, repo_root=tmp_path, env_file=tmp_path / "env", project="nexus", check_only=True
    )
    assert "SET TRANSACTION READ ONLY" in statements
    assert events.index("canonical_budget_scope") < events.index("canonical_account_admission")
    assert events.index("canonical_account_admission") < events.index("canonical_accounting")
    assert result["status"] == ("blocked" if commit_fails else "eligible_at_check")
    assert ("publish" in events) is not commit_fails


_CANONICAL = recovery.inspect_recovery_readiness


@pytest.mark.parametrize("mode", ["check", "apply"])
def test_cli_uses_protected_config_and_adapter_without_starting_loop(
    monkeypatch, tmp_path, capsys, mode
):
    from nexus.ops import managed_exit_reconciliation as adapter

    (tmp_path / "infra").mkdir()
    (tmp_path / "infra/compose.yaml").touch()
    env_file = tmp_path / "infra/.env.test"
    env_file.touch()
    monkeypatch.setattr(loop, "_validate_local_env", lambda *_: env_file)
    environment = {
        "DATABASE_URL": "postgresql+asyncpg://local@127.0.0.1/test",
        "AGENT_RUNTIME_MODE": "codex_sdk",
        "NEXUS_AGENT_PAPER_CYCLE_ENABLED": "true",
        "NEXUS_AGENT_PAPER_ACCOUNT_ID": str(UUID(int=1)),
        "NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID": str(UUID(int=2)),
        "NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID": str(UUID(int=3)),
        "NEXUS_RELEASE_REVISION": "a" * 40,
    }
    monkeypatch.setattr(
        loop, "load_agent_paper_service_environment", lambda *_a, **_kw: environment
    )
    calls = []

    def reconcile(effective, **kwargs):
        assert effective.agent_paper_account_id == UUID(int=1)
        assert kwargs == {
            "repo_root": tmp_path,
            "env_file": env_file,
            "project": "nexus",
            "check_only": mode == "check",
        }
        calls.append(True)
        return {"status": "eligible_at_check" if mode == "check" else "reconciled"}

    monkeypatch.setattr(adapter, "reconcile_managed_exit", reconcile)
    monkeypatch.setattr(
        loop, "run_local_agent_paper_loop", lambda *a, **kw: pytest.fail("started host")
    )
    assert (
        loop.main(
            [
                "--service-exit-reconciliation",
                mode,
                "--service-project-name",
                "nexus",
                "--repo-root",
                str(tmp_path),
                "--env-file",
                str(env_file),
            ]
        )
        == 0
    )
    assert len(calls) == 1
    assert json.loads(capsys.readouterr().out)["status"] in {"eligible_at_check", "reconciled"}


@pytest.mark.parametrize(
    "args,code",
    [
        (
            ["--service-exit-reconciliation", "check"],
            "AGENT_PAPER_EXIT_RECONCILIATION_SCOPE_INVALID",
        ),
        (
            ["--service-exit-reconciliation", "check", "--service-project-name", "nexus"],
            "AGENT_PAPER_SERVICE_CONFIG_REQUIRED",
        ),
        (["--service-project-name", "nexus"], "AGENT_PAPER_EXIT_RECONCILIATION_SCOPE_INVALID"),
        (
            [
                "--service-exit-reconciliation",
                "apply",
                "--service-project-name",
                "nexus",
                "--account-id",
                str(UUID(int=1)),
            ],
            "AGENT_PAPER_EXIT_RECONCILIATION_SCOPE_INVALID",
        ),
        (
            [
                "--service-exit-reconciliation",
                "apply",
                "--service-project-name",
                "nexus",
                "--recovery-generation",
                str(UUID(int=1)),
                "--recovery-attempt",
                str(UUID(int=2)),
            ],
            "AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED",
        ),
    ],
)
def test_cli_rejects_missing_scope_and_activation_combinations(args, code, capsys):
    assert loop.main(args) == 1
    assert json.loads(capsys.readouterr().out)["error_code"] == code


def test_cli_rejects_mixing_diagnostics():
    with pytest.raises(SystemExit) as captured:
        loop.main(["--service-exit-reconciliation", "check", "--service-status"])
    assert captured.value.code == 2


def test_declared_helper_rejection_is_fixed_and_does_not_publish(boundaries, monkeypatch, tmp_path):
    adapter, _, helper, config, _, events = boundaries
    code = "AGENT_PAPER_EXIT_RECONCILIATION_BINDING_CHANGED"
    helper.SAFE_CODES = frozenset({code})

    def reject(*args, **kwargs):
        raise ValueError(code)

    monkeypatch.setattr(helper, "publish_exit", reject)
    result = adapter.reconcile_managed_exit(
        config, repo_root=tmp_path, env_file=tmp_path / "env", project="nexus", check_only=False
    )
    assert result["blocking_codes"] == [code]
    assert "publish" not in events


def test_empty_activation_arguments_cannot_mix_with_reconciliation(capsys):
    assert (
        loop.main(
            [
                "--service-exit-reconciliation",
                "check",
                "--service-project-name",
                "nexus",
                "--recovery-generation",
                "",
                "--recovery-attempt",
                "",
            ]
        )
        == 1
    )
    assert (
        json.loads(capsys.readouterr().out)["error_code"]
        == "AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"
    )


@pytest.mark.parametrize("fault", [None, "scope_changed", "check_only", "changed_exit"])
def test_original_disposition_only_within_the_bound_normal_exit(
    boundaries, monkeypatch, tmp_path, fault
):
    from nexus.ops import manual_paper, monitor_occupancy_local
    from nexus.paper import manual_preparation_close

    adapter, _, helper, config, _, events = boundaries
    base_capture = helper.capture_exit

    def capture(*args):
        return {
            **base_capture(*args),
            "reconciliation_revision": config.release_revision,
            "producer": {"schema": CURRENT_MIGRATION_HEAD},
            "exit_code": 2 if fault == "changed_exit" and events.count("capture") > 2 else 1,
        }

    def record(effective, *, expected_hash, revalidate):
        assert effective is config and expected_hash == "f" * 64
        events.append("record")
        revalidate()
        return {"status": "recorded"}

    def publish(*args, **kwargs):
        events.append("publish")
        return {"status": "reconciled"}

    monkeypatch.setattr(helper, "capture_exit", capture)
    monkeypatch.setattr(helper, "publish_exit", publish)
    monkeypatch.setattr(monitor_occupancy_local, "record_for_managed_exit", record)
    monkeypatch.setattr(manual_paper, "_require_maintenance_code", lambda *_: None)
    monkeypatch.setattr(
        manual_preparation_close, "require_preparation_inspector_source", lambda *_: None
    )
    result = adapter.reconcile_managed_exit(
        config,
        repo_root=tmp_path,
        env_file=tmp_path / "env",
        project="nexus" if fault == "scope_changed" else "nexus-fosun-live",
        check_only=fault == "check_only",
        record_original_nvda_proof="f" * 64,
    )
    if fault is None:
        assert result["status"] == "reconciled" and result["original_occupancy"] == {
            "status": "recorded"
        }
        assert events == [
            "quiescence",
            "capture",
            "quiescence",
            "capture",
            "record",
            "quiescence",
            "capture",
            "canonical",
            "quiescence",
            "publish",
        ]
    else:
        assert result["status"] == "blocked" and "publish" not in events
        if fault != "changed_exit":
            assert "record" not in events


def test_clean_stop_accepts_only_the_exact_durable_bark_disable():
    import hashlib

    from nexus.ops.managed_exit_reconciliation import _same_config_or_bark_disabled

    previous = b"A=old\nNEXUS_BARK_ENABLED=true\nB=value\n"
    disabled = previous.replace(b"=true", b"=false")
    digest = hashlib.sha256(previous).hexdigest()
    assert _same_config_or_bark_disabled(disabled, digest, clean_stopped=True)
    assert not _same_config_or_bark_disabled(disabled, digest, clean_stopped=False)
    assert not _same_config_or_bark_disabled(disabled + b"A=new\n", digest, clean_stopped=True)
    duplicate = previous + b"export NEXUS_BARK_ENABLED=true\n"
    assert not _same_config_or_bark_disabled(
        duplicate.replace(b"=true", b"=false", 1),
        hashlib.sha256(duplicate).hexdigest(),
        clean_stopped=True,
    )
    assert not _same_config_or_bark_disabled(
        previous,
        hashlib.sha256(disabled).hexdigest(),
        clean_stopped=True,
    )


@pytest.mark.parametrize(
    "old_flag,running,restart,allowed",
    [
        ("false", False, "no", True),
        ("true", False, "no", False),
        ("false", True, "no", False),
        ("false", False, "always", False),
    ],
)
def test_clean_research_handoff_checks_existing_bark_container(
    tmp_path, monkeypatch, old_flag, running, restart, allowed
):
    env = tmp_path / "locked.env"
    env.write_text("NEXUS_BARK_ENABLED=false\n")

    def docker(args, **kwargs):
        if args[1] == "ps":
            return "abcdef123456\n"
        return json.dumps(
            [
                {
                    "Config": {"Env": [f"NEXUS_BARK_ENABLED={old_flag}"]},
                    "State": {"Running": running},
                    "HostConfig": {"RestartPolicy": {"Name": restart}},
                }
            ]
        )

    monkeypatch.setattr(recovery.subprocess, "check_output", docker)
    if allowed:
        recovery.require_research_bark_disabled(env)
    else:
        with pytest.raises(ValueError, match="BARK_NOT_DISABLED"):
            recovery.require_research_bark_disabled(env)


@pytest.mark.parametrize("recheck_passes", [True, False])
def test_unpublished_monitor_source_requires_successful_recheck(
    boundaries, monkeypatch, tmp_path, recheck_passes
):
    import hashlib

    adapter, service, _, _, _, _ = boundaries
    env = tmp_path / "env"
    env.write_bytes(b"test")
    registry = tmp_path / ".secrets/nexus-agent-paper/recovery.json"
    registry.parent.mkdir(parents=True)
    registry.touch()
    active = {"id": "active", "revision": "a" * 40, "runtime_mode": "monitor_only"}
    rejected = {"id": "rejected", "runtime_mode": "monitor_only"}
    pending = {"id": "next", "runtime_mode": "monitor_only"}
    state = {
        "root": str(tmp_path),
        "env_file": str(env),
        "config_hash": hashlib.sha256(env.read_bytes()).hexdigest(),
        "boot": "boot",
        "active_attempt": active,
        "attempt": pending,
        "attempts": [active, rejected, pending],
    }
    observations = iter((True, recheck_passes))

    def monitor_never_published(root, actual_state, attempt, boot):
        assert (root, actual_state, attempt, boot) == (tmp_path, state, rejected, "boot")
        return next(observations)

    def clean_stop(root, actual_state, *, pending):
        assert pending is state["attempt"]
        assert monitor_never_published(root, actual_state, rejected, "boot")
        return "d" * 64, 500_000_000_000

    manager = SimpleNamespace(
        read=lambda _: state,
        boot_id=lambda: "boot",
        clean_monitor_stop=clean_stop,
        monitor_attempt_never_published=monitor_never_published,
    )
    monkeypatch.setattr(service, "_recovery_module", lambda: manager)
    monkeypatch.setattr(
        service,
        "_reconciliation_module",
        lambda: SimpleNamespace(clean_synthesis_lineage=lambda *_: None),
    )
    monkeypatch.setattr(
        adapter.subprocess,
        "check_output",
        lambda *args, **kwargs: f"CURRENT_MIGRATION_HEAD = {CURRENT_MIGRATION_HEAD!r}",
    )

    result = adapter.read_clean_monitor_stop(tmp_path, env, pending=pending)

    if recheck_passes:
        assert result is not None and result[1]["unpublished_monitor_attempt"] == rejected["id"]
    else:
        assert result is None
    assert "unpublished_monitor_attempt" not in active


@pytest.mark.parametrize("same_boot", [False, True])
@pytest.mark.parametrize("valid_lineage", [False, True])
def test_clean_monitor_source_keeps_lineage_for_research_handoff(
    monkeypatch, tmp_path, same_boot, valid_lineage
):
    import hashlib

    from nexus.ops import managed_exit_reconciliation as adapter

    env = tmp_path / "env"
    env.write_bytes(b"test")
    registry = tmp_path / ".secrets/nexus-agent-paper/recovery.json"
    registry.parent.mkdir(parents=True)
    registry.touch()
    active = {"id": "active", "revision": "a" * 40, "runtime_mode": "monitor_only"}
    state = {
        "root": str(tmp_path),
        "env_file": str(env),
        "boot": "boot",
        "config_hash": hashlib.sha256(env.read_bytes()).hexdigest(),
        "active_attempt": active,
    }
    lineage = {"original": "verified"}

    def verify_lineage(root, observed, attempt):
        assert (root, observed, attempt) == (tmp_path, state, active)
        if not valid_lineage:
            raise ValueError("ORIGINAL_LINEAGE_INVALID")
        return lineage

    service = SimpleNamespace(
        _recovery_module=lambda: SimpleNamespace(
            read=lambda _: state,
            boot_id=lambda: "boot",
            stopped_monitor_proof=lambda *_: ("d" * 64, 500_000_000_000),
        ),
        _reconciliation_module=lambda: SimpleNamespace(clean_synthesis_lineage=verify_lineage),
        _launchctl_inspection=lambda *_: ("stopped", None),
    )
    monkeypatch.setattr(adapter, "_load_service", lambda _: service)
    monkeypatch.setattr(adapter.subprocess, "run", lambda *_a, **_k: SimpleNamespace(returncode=0))
    monkeypatch.setattr(
        adapter.subprocess,
        "check_output",
        lambda *_a, **_k: f"CURRENT_MIGRATION_HEAD = {CURRENT_MIGRATION_HEAD!r}",
    )
    if valid_lineage:
        result = adapter.read_clean_monitor_stop(tmp_path, env, same_boot=same_boot)
        assert result is not None and result[1]["verified_clean_synthesis"] == lineage
        assert "verified_clean_synthesis" not in active
    else:
        with pytest.raises(ValueError, match="ORIGINAL_LINEAGE_INVALID"):
            adapter.read_clean_monitor_stop(tmp_path, env, same_boot=same_boot)


@pytest.mark.parametrize("verified_seal", [True, False])
def test_abnormal_monitor_exit_inherits_only_its_proven_seal(
    boundaries, monkeypatch, tmp_path, verified_seal
):
    from datetime import UTC, datetime

    adapter, service, helper, config, ready, events = boundaries
    config = config.model_copy(update={"agent_runtime_mode": AgentRuntimeMode.RESPONSES})
    attempt = {
        "id": str(UUID(int=7)),
        "runtime_mode": "monitor_only",
        "revision": "a" * 40,
        "clean_monitor_seal": "c" * 64,
    }
    capture = {
        "producer": {"active_attempt": attempt, "schema": CURRENT_MIGRATION_HEAD},
        "reconciliation_revision": "a" * 40,
        "exit_code": 1,
    }
    manager = SimpleNamespace(read=lambda _: {"attempt": None, "active_attempt": attempt})
    monkeypatch.setattr(service, "_recovery_module", lambda: manager)
    monkeypatch.setattr(helper, "capture_exit", lambda *_: capture)
    monkeypatch.setattr(helper, "monitor_replacement_exited_at", lambda *_: 500, raising=False)
    monkeypatch.setattr(helper, "synthesis_successor", lambda *_: (None, None), raising=False)
    replacement = SimpleNamespace(
        digest="b" * 64,
        sealed_history=attempt["clean_monitor_seal"] if verified_seal else None,
        exited_at=datetime.fromtimestamp(500, tz=UTC),
        clean_stop=None,
        synthesis_hold=None,
        synthesis_ancestry=None,
        source_is_research=False,
    )

    async def origin(_settings, old_attempt, **kwargs):
        assert old_attempt == attempt and kwargs["exited_at"] == replacement.exited_at
        return replacement

    def quiet(*_args):
        events.append("restricted_process_check")

    async def inspect(_settings, *, sealed_monitor=None):
        assert sealed_monitor is None or sealed_monitor is replacement
        events.append("sealed_readiness" if sealed_monitor is not None else "general_readiness")
        return {
            **ready,
            "status": "monitor_only" if sealed_monitor is not None else "ready",
            "paid_dispatch_ready": sealed_monitor is None,
            "scope_hash": adapter.manual_host_scope(config),
        }

    def publish(*_args, **kwargs):
        assert kwargs["check_only"] is True
        assert kwargs["monitor_only_origin"] == replacement.digest
        assert kwargs["readiness"]["paid_dispatch_ready"] is False
        events.append("publish")
        return {"status": "eligible_at_check"}

    monkeypatch.setattr(recovery, "inspect_monitor_replacement", origin)
    monkeypatch.setattr(recovery, "require_monitor_replacement_process_quiescence", quiet)
    monkeypatch.setattr(recovery, "require_research_bark_disabled", quiet)
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", inspect)
    monkeypatch.setattr(helper, "publish_exit", publish)
    result = adapter.reconcile_managed_exit(
        config,
        repo_root=tmp_path,
        env_file=tmp_path / "env",
        project="nexus-fosun-live",
        check_only=True,
    )
    if verified_seal:
        assert result["status"] == "eligible_at_check"
        assert "sealed_readiness" in events and "general_readiness" not in events
    else:
        assert result["status"] == "blocked"
        assert "sealed_readiness" not in events and "publish" not in events


@pytest.mark.parametrize("fault", [None, "missing", "changed_seal", "legacy_version", "paid"])
def test_sealed_monitor_exit_proof_format_rejects_omitted_or_changed_authority(fault):
    source = Path(__file__).resolve().parents[4] / "scripts/macos/agent-paper-reconciliation.py"
    spec = importlib.util.spec_from_file_location("sealed_exit_test_proof", source)
    assert spec and spec.loader
    proof = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(proof)
    evidence = {
        "version": 8,
        "historical_effects": "not_determined",
        "business_disposition": "unchanged",
        "execution_locked": True,
        "replay_authorized": False,
        "capture": {
            "producer": {
                "schema": CURRENT_MIGRATION_HEAD,
                "active_attempt": {
                    "runtime_mode": "monitor_only",
                    "clean_monitor_seal": "a" * 64,
                    "clean_monitor_stop": "b" * 64,
                    "clean_monitor_stop_hold": "c" * 64,
                },
            },
            "exit_code": 1,
            "reconciliation_revision": "d" * 40,
        },
        "monitor_only_origin": "e" * 64,
        "monitor_sealed_exit": {"seal": "a" * 64, "exit_at": 500.0},
        "observed_readiness": {
            "status": "monitor_only",
            "paid_dispatch_ready": False,
            "migration_head": CURRENT_MIGRATION_HEAD,
            "blocking_codes": [],
            "execution_locked": True,
            "external_requests": 0,
        },
    }
    if fault == "missing":
        del evidence["monitor_sealed_exit"]
    elif fault == "changed_seal":
        evidence["monitor_sealed_exit"]["seal"] = "f" * 64
    elif fault == "legacy_version":
        evidence["version"] = 5
    elif fault == "paid":
        evidence["observed_readiness"]["paid_dispatch_ready"] = True
    if fault is None:
        assert proof._target(evidence) is None
    else:
        with pytest.raises(ValueError, match="AGENT_PAPER_EXIT_RECONCILIATION_PROOF_INVALID"):
            proof._target(evidence)


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "after_ack",
        "final_write",
        "late",
        "paid",
        "changed",
        "quiescence",
        "revision",
        "receipt",
    ],
)
def test_pending_monitor_keeps_original_research_seal_and_checks_twice(
    boundaries, monkeypatch, tmp_path, fault
):
    adapter, service, helper, config, ready, events = boundaries
    # This historical recovery path only admitted unconsumed proofs on 0158.
    monkeypatch.setattr(adapter, "CURRENT_MIGRATION_HEAD", "0158_astra_budget")
    ready["migration_head"] = adapter.CURRENT_MIGRATION_HEAD
    config = config.model_copy(update={"agent_runtime_mode": AgentRuntimeMode.RESPONSES})
    active = {"id": str(UUID(int=7)), "runtime_mode": "research_only", "revision": "c" * 40}
    pending = {"id": str(UUID(int=8)), "runtime_mode": "monitor_only", "revision": "c" * 40}
    capture = {
        "producer": {
            "active_attempt": active,
            "schema": adapter.CURRENT_MIGRATION_HEAD,
            "pending_attempt": pending,
            "pending_receipt_sha256": "e" * 64,
            "pending_exit_at": 700.0,
        },
        "reconciliation_revision": "a" * 40 if fault != "revision" else "f" * 40,
    }
    manager = SimpleNamespace(
        read=lambda _: {
            "attempt": pending if fault != "after_ack" else None,
            "attempts": [active, pending],
            "exit_reconciliation": {"attempt_id": pending["id"], "consumed_by": None},
            "active_attempt": active,
            "schema": adapter.CURRENT_MIGRATION_HEAD,
        }
    )
    monkeypatch.setattr(service, "_recovery_module", lambda: manager)
    monkeypatch.setattr(helper, "capture_exit", lambda *_: capture)

    def origin(_root, value):
        assert value == capture
        events.append("origin")
        return (
            {
                **active,
                "verified_pending_monitor": pending,
                "verified_pending_exit_at": 700.0,
                "verified_pending_exit_hash": "f" * 64 if fault == "receipt" else "e" * 64,
            },
            "b" * 64 if fault != "changed" or events.count("origin") == 1 else "f" * 64,
            500.0,
        )

    def quiet():
        events.append("quiet")
        if fault == "quiescence":
            raise ValueError("private-process-detail")

    sealed = object()

    async def inspect_origin(_settings, data):
        assert data[0]["verified_pending_monitor"] == pending
        events.append("checked")
        if events.count("checked") == 2 and fault == "late":
            raise ValueError("private-late-commit")
        return sealed

    async def inspect(_settings, *, sealed_monitor):
        assert sealed_monitor is sealed
        events.append("canonical")
        ready.update(
            status="monitor_only",
            paid_dispatch_ready=fault == "paid",
            scope_hash=adapter.manual_host_scope(config),
        )
        return ready

    def publish(*_args, **kwargs):
        assert kwargs["monitor_only_origin"] == "b" * 64
        assert kwargs["monitor_research_exit_at"] == 500.0
        events.append("publish")
        return {"status": "eligible_at_check"}

    from unittest.mock import AsyncMock, MagicMock

    from nexus.ops import monitor_unpublished

    factory = MagicMock()
    factory.kw = {"bind": SimpleNamespace(dispose=AsyncMock())}

    async def fenced(session, *, attempt_id, started_at):
        events.append("fence")
        if fault == "final_write":
            raise ValueError("private-racing-commit")

    monkeypatch.setattr(adapter, "session_factory", lambda _: factory)
    monkeypatch.setattr(monitor_unpublished, "require_unpublished_monitor", fenced)
    monkeypatch.setattr(recovery, "_unpublished_identity", lambda *_a, **_kw: (UUID(int=8), 0))
    monkeypatch.setattr(
        helper,
        "_bound_proof",
        lambda *_: {"version": 9, "kind": "pending_monitor_exit"},
        raising=False,
    )
    monkeypatch.setattr(helper, "pending_monitor_origin", origin, raising=False)
    monkeypatch.setattr(helper, "publish_exit", publish)
    monkeypatch.setattr(recovery, "require_research_bark_disabled", lambda _: events.append("bark"))
    monkeypatch.setattr(recovery, "require_monitor_replacement_process_quiescence", quiet)
    monkeypatch.setattr(recovery, "inspect_published_monitor_replacement", inspect_origin)
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", inspect)
    result = adapter.reconcile_managed_exit(
        config,
        repo_root=tmp_path,
        env_file=tmp_path / "env",
        project="nexus-fosun-live",
        check_only=True,
    )
    if fault in (None, "after_ack"):
        assert events == [
            "bark",
            "quiet",
            "origin",
            "checked",
            "canonical",
            "bark",
            "quiet",
            "origin",
            "checked",
            "fence",
            "publish",
        ]
        assert result["status"] == "eligible_at_check"
    else:
        assert "publish" not in events and result["current_eligible"] is False
        assert "private" not in str(result)


@pytest.mark.parametrize(
    "fault", [None, "same", "boot", "revision", "mode", "prior_day", "future", "receipt"]
)
def test_pending_monitor_time_and_identity(fault, monkeypatch):
    from datetime import UTC, datetime

    now = datetime(2026, 12, 16, 5, 0, tzinfo=UTC)
    pending = {
        "id": str(UUID(int=1 if fault == "same" else 2)),
        "runtime_mode": "research_only" if fault == "mode" else "monitor_only",
        "at": now.timestamp() - (86400 if fault == "prior_day" else 120),
        "boot": "other" if fault == "boot" else "original",
        "revision": "bad" if fault == "revision" else "source",
    }
    active = {
        "id": str(UUID(int=1)),
        "runtime_mode": "research_only",
        "boot": "original",
        "revision": "source",
        "verified_pending_monitor": pending,
        "verified_pending_exit_at": now.timestamp() + (1 if fault == "future" else -2),
        "verified_pending_exit_hash": None if fault == "receipt" else "e" * 64,
    }
    if fault is None:
        with pytest.raises(ValueError, match="SCOPE_INVALID"):
            recovery._unpublished_identity(active, now=now)
    monkeypatch.setattr(recovery, "CURRENT_MIGRATION_HEAD", "0158_astra_budget")
    if fault is None:
        assert recovery._unpublished_identity(active, now=now) == (
            UUID(int=2),
            datetime.fromtimestamp(pending["at"], tz=UTC),
        )
    else:
        with pytest.raises(ValueError, match="SCOPE_INVALID"):
            recovery._unpublished_identity(active, now=now)


@pytest.mark.parametrize(
    "previous,addition,ok",
    [
        (b"A=old", b"\nNEXUS_NASDAQ_PUBLIC_PROXY_PORT=8080\n", True),
        (b"A=old\n", b"\nNEXUS_NASDAQ_PUBLIC_PROXY_PORT=65535\n", True),
        (b"A=old\n", b"\nNEXUS_NASDAQ_PUBLIC_PROXY_PORT=65536\n", False),
        (b"A=old\n", b"\nNEXUS_NASDAQ_PUBLIC_PROXY_PORT=08080\n", False),
        (b"A=old\n", b"\nNEXUS_NASDAQ_PUBLIC_PROXY_PORT=8080\nB=new\n", False),
        (
            b"export NEXUS_NASDAQ_PUBLIC_PROXY_PORT = \n",
            b"\nNEXUS_NASDAQ_PUBLIC_PROXY_PORT=8080\n",
            False,
        ),
        (
            b"'NEXUS_NASDAQ_PUBLIC_PROXY_PORT'=9090\n",
            b"\nNEXUS_NASDAQ_PUBLIC_PROXY_PORT=8080\n",
            False,
        ),
    ],
)
def test_first_nasdaq_port_append_preserves_the_original_config(previous, addition, ok):
    import hashlib

    from nexus.ops.managed_exit_reconciliation import _is_first_nasdaq_port_append

    digest = hashlib.sha256(previous).hexdigest()
    assert _is_first_nasdaq_port_append(previous + addition, digest) is ok
    assert not _is_first_nasdaq_port_append(previous + addition, "0" * 64)
    bark_old = b"NEXUS_BARK_ENABLED=true\n"
    assert not _is_first_nasdaq_port_append(
        bark_old.replace(b"true", b"false") + addition, hashlib.sha256(bark_old).hexdigest()
    )


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "other_project",
        "pending",
        "active",
        "older_boot",
        "symlink",
        "changed_after_load",
        "unsafe_mode",
        "no_checked_hash",
        "missing_stop",
    ],
)
def test_first_nasdaq_append_requires_the_current_formal_clean_stop(tmp_path, monkeypatch, fault):
    from hashlib import sha256
    from types import SimpleNamespace

    from nexus.ops import managed_exit_reconciliation as adapter

    control = tmp_path / ".secrets/nexus-agent-paper"
    control.mkdir(parents=True)
    (control / "recovery.json").touch()
    env = tmp_path / "infra/.env.local"
    env.parent.mkdir()
    previous = b"OTHER_VALUE=old\n"
    candidate = previous + b"\nNEXUS_NASDAQ_PUBLIC_PROXY_PORT=8080\n"
    data_file = env.with_name("linked") if fault == "symlink" else env
    data_file.write_bytes(candidate)
    data_file.chmod(0o644 if fault == "unsafe_mode" else 0o600)
    if fault == "symlink":
        env.symlink_to(data_file)
    state = {
        "root": str(tmp_path),
        "env_file": str(env),
        "project": "other" if fault == "other_project" else "nexus-fosun-live",
        "desired": "enabled" if fault == "active" else "disabled",
        "boot": "old" if fault == "older_boot" else "current",
        "attempt": {"stale": True} if fault == "pending" else None,
        "active_attempt": {"revision": "e" * 40},
        "config_hash": sha256(previous).hexdigest(),
    }
    proof = None if fault == "missing_stop" else ("b" * 64, 1_000_000_000)
    manager = SimpleNamespace(
        read=lambda root: state,
        boot_id=lambda: "current",
        stopped_monitor_proof=lambda *_: proof,
    )
    service = SimpleNamespace(
        _recovery_module=lambda: manager,
        _launchctl_inspection=lambda *_: ("stopped", None),
    )
    monkeypatch.setattr(adapter, "_load_service", lambda _: service)
    monkeypatch.setattr(adapter.subprocess, "run", lambda *_, **__: SimpleNamespace(returncode=0))
    monkeypatch.setattr(
        adapter.subprocess, "check_output", lambda *_, **__: 'CURRENT_MIGRATION_HEAD = "fixture"'
    )
    checked_hash = "0" * 64 if fault == "changed_after_load" else sha256(candidate).hexdigest()
    result = adapter.read_clean_monitor_stop(
        tmp_path,
        env,
        same_boot=True,
        checked_config_hash=None if fault == "no_checked_hash" else checked_hash,
    )
    assert (result is not None) == (fault is None)
    assert state["config_hash"] == sha256(previous).hexdigest()


@pytest.mark.parametrize("simulated_legacy", [False, True])
def test_research_handoff_recognizes_exact_independent_bark_consumer(
    tmp_path, monkeypatch, simulated_legacy
):
    env = tmp_path / "locked.env"
    env.write_text("NEXUS_BARK_ENABLED=false\n")
    image = "sha256:" + "a" * 64
    server = "b" * 64
    dedicated = {
        "Id": "c" * 64,
        "Image": image,
        "Config": {
            "Image": image,
            "Cmd": (
                ["nexus-engine-bark-notifications"]
                if simulated_legacy
                else ["nexus-engine-bark-sec", "--config", "/run/nexus/bark-sec/worker.json", "run"]
            ),
            "Entrypoint": [],
            "Env": [],
            "User": "501:20",
            "Labels": {
                "com.docker.compose.project": "nexus-fosun-live",
                "com.docker.compose.service": "bark-sec-notifications",
                "org.nexus.bark-sec-contract": "v1",
            },
        },
        "HostConfig": {
            "NetworkMode": "container:" + server,
            "ReadonlyRootfs": True,
            "RestartPolicy": {"Name": "no"},
        },
        "State": {"Running": True},
        "Mounts": [{"Type": "bind", "Destination": "/run/nexus/bark-sec", "RW": False}],
    }

    def docker(args, **kwargs):
        if args[1] == "ps":
            return "c" * 12 if args[-1].endswith("=bark-sec-notifications") else ""
        if args[-1] == server:
            return json.dumps(
                [
                    {
                        "Id": server,
                        "Config": {
                            "Labels": {
                                "com.docker.compose.project": "nexus-fosun-live",
                                "com.docker.compose.service": "bark-server",
                            }
                        },
                    }
                ]
            )
        return json.dumps([dedicated])

    monkeypatch.setattr(recovery.subprocess, "check_output", docker)
    if simulated_legacy:
        with pytest.raises(ValueError, match="BARK_NOT_DISABLED"):
            recovery.require_research_bark_disabled(env)
    else:
        recovery.require_research_bark_disabled(env)


def test_abnormal_exit_of_v8_successor_preserves_restricted_recovery(
    boundaries, monkeypatch, tmp_path
):
    from datetime import UTC, datetime

    adapter, service, helper, config, ready, events = boundaries
    config = config.model_copy(update={"agent_runtime_mode": AgentRuntimeMode.RESPONSES})
    attempt = {
        "id": str(UUID(int=7)),
        "runtime_mode": "monitor_only",
        "revision": "a" * 40,
        "exit_reconciliation_sha256": "b" * 64,
    }
    parent = {
        "attempt_id": str(UUID(int=6)),
        "evidence_sha256": attempt["exit_reconciliation_sha256"],
        "consumed_by": attempt["id"],
        "archive_reason": "SUCCESSOR_ACTIVATED",
        "consumer_attempt": attempt,
    }
    state = {
        "attempt": None,
        "active_attempt": attempt,
        "exit_reconciliation_history": [parent],
    }
    capture = {
        "producer": {"active_attempt": attempt, "schema": CURRENT_MIGRATION_HEAD},
        "reconciliation_revision": attempt["revision"],
        "exit_code": 1,
    }
    old_exit_at = 560.0
    seal = "c" * 64
    proved_lineage = {
        "exit_at": old_exit_at,
        "seal": seal,
        "first_activation": attempt["id"],
        "root_attempt": parent["attempt_id"],
        "root_digest": parent["evidence_sha256"],
    }
    monkeypatch.setattr(service, "_recovery_module", lambda: SimpleNamespace(read=lambda _: state))
    monkeypatch.setattr(helper, "capture_exit", lambda *_: capture)
    monkeypatch.setattr(
        helper, "monitor_replacement_exited_at", lambda *_: old_exit_at, raising=False
    )
    monkeypatch.setattr(helper, "synthesis_successor", lambda *_: (None, None), raising=False)
    monkeypatch.setattr(helper, "sealed_exit_successor", lambda *_: proved_lineage, raising=False)
    replacement = SimpleNamespace(
        digest="d" * 64,
        sealed_history=seal,
        exited_at=datetime.fromtimestamp(old_exit_at, tz=UTC),
        clean_stop=None,
        synthesis_hold=None,
        synthesis_ancestry=None,
        source_is_research=False,
    )

    async def origin(_settings, old_attempt, **kwargs):
        assert old_attempt == attempt and kwargs["exited_at"] == replacement.exited_at
        return replacement

    async def inspect(_settings, *, sealed_monitor=None):
        if sealed_monitor is replacement:
            events.append("sealed_readiness")
        return {
            **ready,
            "status": "ready" if sealed_monitor is None else "monitor_only",
            "paid_dispatch_ready": sealed_monitor is None,
            "scope_hash": adapter.manual_host_scope(config),
        }

    def publish(*_args, **kwargs):
        assert kwargs["check_only"] and not kwargs["readiness"]["paid_dispatch_ready"]
        assert kwargs["monitor_only_origin"] == replacement.digest
        events.append("publish")
        return {"status": "eligible_at_check"}

    monkeypatch.setattr(recovery, "inspect_monitor_replacement", origin)
    monkeypatch.setattr(recovery, "require_monitor_replacement_process_quiescence", lambda: None)
    monkeypatch.setattr(recovery, "require_research_bark_disabled", lambda _: None)
    monkeypatch.setattr(recovery, "inspect_recovery_readiness", inspect)
    monkeypatch.setattr(helper, "publish_exit", publish)
    result = adapter.reconcile_managed_exit(
        config,
        repo_root=tmp_path,
        env_file=tmp_path / "env",
        project="nexus-fosun-live",
        check_only=True,
    )
    assert result["status"] == "eligible_at_check", result
    assert events == ["sealed_readiness", "publish"]


@pytest.mark.parametrize(
    "fault",
    [
        "check",
        "apply",
        "receipt_changed",
        "missing",
        "other_revision",
        "enabled",
        "other_schema",
        "profile_change",
        "wrong_generation",
        "other_attempt",
        "changed_config",
    ],
)
def test_clean_research_stop_quiesces_only_bound_capture(boundaries, monkeypatch, tmp_path, fault):
    from datetime import UTC, datetime
    from hashlib import sha256

    from nexus.ops import quiesced_sec_capture as capture

    adapter, service, _, config, _, events = boundaries
    config = config.model_copy(update={"agent_runtime_mode": AgentRuntimeMode.RESPONSES})
    project = "nexus-fosun-live"
    env = tmp_path / "env"
    env.write_text("NEXUS_BARK_ENABLED=false\n")
    attempt = {
        "id": str(UUID(int=7)),
        "runtime_mode": "research_only",
        "revision": "b" * 40,
        "generation": "active",
    }
    state = dict(
        attempt=None,
        active_attempt=attempt,
        desired="disabled",
        project=project,
        schema=CURRENT_MIGRATION_HEAD,
        revision=attempt["revision"],
        stopped_confirmed=True,
        stop_proof={"generation": "stopped"},
        generation="stopped",
        config_hash=sha256(env.read_bytes()).hexdigest(),
    )
    if fault == "wrong_generation":
        state["stop_proof"]["generation"] = "other"
    if fault == "profile_change":
        state["research_profile_transition"] = {}
    if fault == "enabled":
        state["desired"] = "enabled"
    manager = SimpleNamespace(read=lambda _: state)
    monkeypatch.setattr(service, "_recovery_module", lambda: manager)
    monkeypatch.setattr(
        service,
        "_checkout_revision",
        lambda _: "c" * 40 if fault == "other_revision" else config.release_revision,
    )
    monkeypatch.setattr(recovery, "require_research_bark_disabled", lambda _: None)
    monkeypatch.setattr(recovery, "require_monitor_replacement_process_quiescence", lambda: None)
    monkeypatch.setattr(capture, "require_capture_processes_quiescent", lambda: None)
    exited = datetime(2026, 12, 30, 0, 0, 0, 125139, tzinfo=UTC)
    observations = []

    def proof(root, file, *, same_boot, checked_config_hash):
        assert (root, file) == (tmp_path, env)
        assert same_boot and checked_config_hash == state["config_hash"]
        observations.append(True)
        if fault == "missing":
            return None
        return (
            "e" * 64 if len(observations) > 1 and fault == "receipt_changed" else "d" * 64,
            dict(attempt, id=str(UUID(int=9))) if fault == "other_attempt" else attempt,
            "older" if fault == "other_schema" else CURRENT_MIGRATION_HEAD,
            exited,
        )

    original = UUID(int=11)

    async def close(settings, root, operation, *, revalidate, **kwargs):
        assert settings is config and root == tmp_path and operation == original
        assert kwargs == dict(
            attempt=attempt,
            exited=exited,
            exit_hash="d" * 64,
            clean_stop=True,
            check_only=fault == "check",
        )
        if fault == "changed_config":
            env.write_text("changed")
        revalidate()
        with pytest.raises(RuntimeError, match="AGENT_PAPER_SERVICE_CONTROL_BUSY"):
            with service._service_control_lock():
                pytest.fail("lost service lock")
        with pytest.raises(RuntimeError, match="AGENT_PAPER_LOOP_ALREADY_RUNNING"):
            with loop.acquire_agent_paper_lock():
                pytest.fail("lost lifecycle lock")
        return {"status": "capture_quiescence_eligible" if fault == "check" else "capture_quiesced"}

    monkeypatch.setattr(adapter, "read_clean_monitor_stop", proof)
    monkeypatch.setattr(capture, "quiesce_capture", close)
    response = adapter.reconcile_managed_exit(
        config,
        repo_root=tmp_path,
        env_file=env,
        project=project,
        check_only=fault == "check",
        monitor_research_exit_attempt_id=UUID(attempt["id"]),
        quiesce_sec_capture_id=original,
    )
    expected = {"check": "capture_quiescence_eligible", "apply": "capture_quiesced"}
    assert response["status"] == expected.get(fault, "blocked")
    assert response["execution_locked"] and response["external_requests"] == 0
    assert not response["current_eligible"] and events == []
    if fault in expected:
        assert len(observations) == 2
