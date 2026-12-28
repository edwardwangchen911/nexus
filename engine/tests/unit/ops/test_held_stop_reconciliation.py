"""Only the witnessed held stop may retire through reconciliation after exit 75."""

import importlib.util
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest


def module(name):
    file = Path(__file__).resolve().parents[4] / f"scripts/macos/agent-paper-{name}.py"
    spec = importlib.util.spec_from_file_location(name, file)
    obj = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(obj)
    return obj


def test_launchd_archive_uses_the_checkout_verifier_without_a_virtualenv(tmp_path):
    path = tmp_path / "scripts/macos/agent-paper-reconciliation.py"
    path.parent.mkdir(parents=True)
    path.write_bytes(Path(module("reconciliation").__file__).read_bytes())
    package = tmp_path / "engine/src/nexus/ops"
    package.mkdir(parents=True)
    (package.parent / "__init__.py").touch()
    (package / "__init__.py").touch()
    (package / "split_exit_evidence.py").write_text(
        "def load_held_stop_75(root, producer): return 'a' * 64\n"
    )
    result = subprocess.run(
        [
            sys.executable,
            "-ISB",
            "-c",
            "import sys, runpy; original=list(sys.path); "
            "digest=runpy.run_path(sys.argv[1])['_held_stop_digest']; "
            "assert digest(None, {}) == 'a' * 64 and sys.path == original",
            str(path),
        ],
        cwd=tmp_path,
        timeout=5,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0


@pytest.fixture
def held(tmp_path, monkeypatch):
    h = module("reconciliation")
    boot = str(uuid4())
    a = {
        "id": str(uuid4()),
        "runtime_mode": "research_only",
        "revision": "d" * 40,
        "clean_monitor_seal": "3" * 64,
        "boot": boot,
    }
    env = tmp_path / "env"
    project = "nexus-fosun-live"
    schema = "0162_sdk_astra_budget"
    source = dict(root=str(tmp_path), env_file=str(env), project=project, config_hash="c" * 64)
    owner = {"pid": 12, "started": "previous"}
    state = dict(
        source,
        active_attempt=a,
        attempts=[a],
        desired="maintenance",
        generation=str(uuid4()),
        boot=boot,
        instance=owner,
        schema=schema,
    )
    service = SimpleNamespace(
        _private_directory=Mock(),
        _launchctl_inspection=Mock(return_value=("inactive", 75)),
        _checkout_revision=Mock(return_value="b" * 40),
    )
    receipt = dict(
        phase="exited",
        reason="unclassified",
        pid=12,
        process_started="previous",
        revision=a["revision"],
    )
    path = tmp_path / ".secrets/nexus-agent-paper" / f"recovery-activation-{a['id']}.json"
    path.parent.mkdir(parents=True)
    h._publish(path, receipt)
    readiness = dict(
        status="monitor_only",
        paid_dispatch_ready=False,
        subscription_dispatch_ready=False,
        scope_hash="1" * 64,
        migration_head=schema,
        blocking_codes=[],
        execution_locked=True,
        external_requests=0,
    )
    origin = "d" * 64
    manager = SimpleNamespace(
        read=Mock(return_value=state),
        binding=Mock(return_value=source),
        boot_id=Mock(return_value=boot),
        process=Mock(return_value=None),
        write=Mock(),
        path=Mock(return_value=tmp_path / "state"),
        activation_receipt=Mock(return_value=receipt),
        engine_check=Mock(return_value=dict(readiness, monitor_only_origin=origin)),
    )
    args = (service, manager, tmp_path, env, project)
    stamp = Mock(return_value="a" * 64)
    monkeypatch.setattr(h, "_held_stop_digest", stamp)
    capture = h.capture_exit(*args, research_attempt=a["id"])
    options = dict(
        capture=capture,
        readiness=readiness,
        monitor_only_origin=origin,
        monitor_research_exit_at=h.monitor_replacement_exited_at(
            tmp_path, capture, research_exit=True
        ),
    )
    return SimpleNamespace(h=h, a=a, state=state, args=args, stamp=stamp, options=options)


@pytest.mark.parametrize(
    "defect",
    ["implicit", "wrong", "not_latest", "monitor", "disabled", "unknown", "gone", "exit_fields"],
)
def test_explicit_research_stop_only(held, defect):
    x = held
    service, manager, root, *_ = x.args
    request = x.a["id"]
    if defect == "implicit":
        request = None
    elif defect == "wrong":
        request = str(uuid4())
    elif defect == "not_latest":
        x.state["attempts"].append({"id": str(uuid4())})
    elif defect == "monitor":
        x.a["runtime_mode"] = "monitor_only"
    elif defect == "disabled":
        x.state["desired"] = "disabled"
    elif defect == "unknown":
        x.state["unconfirmed_exit"] = {"exit": 75}
    elif defect == "gone":
        service._launchctl_inspection.return_value = ("stopped", None)
    elif defect == "exit_fields":
        manager.activation_receipt.return_value["exit_stage"] = "host_loop"
    with pytest.raises(ValueError):
        x.h.capture_exit(*x.args, research_attempt=request)


@pytest.mark.parametrize(
    "defect",
    ["changed", "scope", "subscription", "paid", "origin", "version", "missing", "ordinary"],
)
def test_witness_and_restricted_scope_required(held, defect):
    x = held
    opts = x.options
    if defect == "changed":
        x.stamp.return_value = "e" * 64
    elif defect == "scope":
        opts["readiness"]["scope_hash"] = ""
    elif defect in {"subscription", "paid"}:
        opts["readiness"][f"{defect}_dispatch_ready"] = True
    elif defect == "origin":
        del opts["monitor_only_origin"]
    elif defect == "version":
        del opts["monitor_research_exit_at"]
    elif defect == "missing":
        del opts["capture"]["held_stop_sha256"]
    elif defect == "ordinary":
        opts["capture"]["exit_code"] = 1
    with pytest.raises(ValueError):
        x.h.publish_exit(*x.args, **opts, check_only=True)


def test_held_exit_publication_retirement_and_one_restricted_consumer(held, monkeypatch):
    x = held
    h, stamp, options = x.h, x.stamp, x.options
    service, manager, root, *_ = x.args
    revision = service._checkout_revision(root)
    readiness = options["readiness"]
    origin = options["monitor_only_origin"]
    owner = x.state["instance"]
    assert h.publish_exit(*x.args, **options, check_only=True)["status"] == "eligible_at_check"
    manager.write.assert_not_called()
    assert h.publish_exit(*x.args, **options, check_only=False)["status"] == "reconciled"
    assert h.publish_exit(*x.args, **options, check_only=False)["status"] == "already_reconciled"
    with pytest.raises(ValueError):
        h.publish_exit(
            *x.args,
            **dict(options, readiness=dict(readiness, scope_hash="7" * 64)),
            check_only=True,
        )
    ptr = x.state["exit_reconciliation"]
    assert h._bound_proof(root, x.state)["version"] == 6
    x.state["desired"] = "disabled"
    with pytest.raises(ValueError):
        h.qualified_exit(*x.args, x.state, "inactive", 75)
    assert h.authorize_retirement(*x.args, "inactive", 75)
    service._launchctl_inspection.return_value = ("stopped", None)
    with pytest.raises(ValueError):
        h.qualified_exit(*x.args, x.state, "stopped", None)
    stamp.return_value = "b" * 64
    with pytest.raises(ValueError):
        h.confirm_retirement(*x.args)
    assert "registration_retired" not in ptr
    stamp.return_value = "a" * 64
    h.confirm_retirement(*x.args)
    assert h.qualified_exit(*x.args, x.state, "stopped", None)
    consumer = dict(
        id=str(uuid4()),
        boot=x.state["boot"],
        generation=x.state["generation"],
        runtime_mode="monitor_only",
        revision=revision,
        old_instance=owner,
        exit_reconciliation_sha256=ptr["evidence_sha256"],
    )
    ptr.update(consumed_by=consumer["id"], enable_generation=consumer["generation"])
    x.state["attempts"].append(consumer)
    x.state["attempt"] = consumer
    assert not h.qualified_exit(*x.args, x.state, "stopped", None)
    git = Mock(return_value=SimpleNamespace(returncode=0, stdout=revision))
    monkeypatch.setattr(h.subprocess, "run", git)
    h.validate_pending_activation(root, x.state, consumer)
    with pytest.raises(ValueError):
        h.validate_pending_activation(root, x.state, dict(consumer, runtime_mode="research_only"))
    h.validate_activation_scope(root, x.state, consumer, readiness["scope_hash"], readiness)
    assert h.monitor_replacement_origin(root, x.state, revision, attempt=consumer)[1] == origin
    with pytest.raises(ValueError):
        h.validate_activation_scope(root, x.state, consumer, "0" * 64)
    git.return_value.stdout = "e" * 40
    with pytest.raises(ValueError):
        h.validate_pending_activation(root, x.state, consumer)
    git.return_value.stdout = revision
    stamp.return_value = "c" * 64
    with pytest.raises(ValueError):
        h.monitor_replacement_origin(root, x.state, revision, attempt=consumer)
    stamp.return_value = "a" * 64
    h.archive_consumed(
        root,
        x.state,
        consumer,
        reason="SUCCESSOR_ACTIVATED",
        observed_at=4.0,
        confirmed_instance={"pid": 20, "started": "consumer"},
    )
    assert x.state.get("exit_reconciliation") is None
    assert x.state["exit_reconciliation_history"][-1]["consumed_by"] == consumer["id"]
    x.state.update(
        active_attempt=consumer, attempt=None, instance={"pid": 20, "started": "consumer"}
    )
    assert (
        h.archived_monitor_seal(root, x.state, consumer, x.state["boot"])
        == x.a["clean_monitor_seal"]
    )
    stamp.return_value = "0" * 64
    with pytest.raises(ValueError):
        h.archived_monitor_seal(root, x.state, consumer, x.state["boot"])


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("incoming", 1),
        ("registered", 0),
        ("ordinary_one", 0),
        ("wrong_mode", 1),
        ("consumed", 1),
        ("invalid", 1),
        ("ack", 1),
        ("generic_ack", 0),
        ("unexpected_clean", 1),
        ("unregistered_75", 1),
    ],
)
def test_held_service_retirement_has_no_alternative_ack_path(held, monkeypatch, case, expected):
    svc = module("loop-service")
    x = held
    manager = x.args[1]
    manager.disable = Mock()
    manager.record_stop = Mock()
    request = case in {"registered", "wrong_mode", "consumed", "invalid", "ordinary_one"}
    if request:
        x.state["exit_reconciliation"] = {"attempt_id": x.a["id"]}
    if case in {"wrong_mode", "generic_ack"}:
        x.a["runtime_mode"] = "monitor_only"
    if case == "consumed":
        x.state["exit_reconciliation"]["consumed_by"] = "other"
    x.h.authorize_retirement = Mock(return_value=case in {"registered", "ordinary_one"})
    x.h.confirm_retirement = Mock()
    monkeypatch.setitem(sys.modules, svc.__name__, svc)
    monkeypatch.setattr(svc, "_recovery_module", lambda: manager)
    monkeypatch.setattr(svc, "_reconciliation_module", lambda: x.h)
    monkeypatch.setattr(svc, "_has_recovery", lambda root: case != "unregistered_75")
    monkeypatch.setattr(svc, "_emit", Mock())
    monkeypatch.setattr(svc.shutil, "which", lambda name: "launchctl")
    run = Mock(return_value=SimpleNamespace(returncode=0))
    monkeypatch.setattr(svc.subprocess, "run", run)
    result = ("inactive", 1 if case == "ordinary_one" else 75)
    if case == "unexpected_clean":
        result = ("inactive", 0)
    if case == "incoming":
        states = [("running", None), result]
        monkeypatch.setattr(svc.time, "sleep", Mock())
    else:
        states = [result]
    monkeypatch.setattr(svc, "_launchctl_inspection", Mock(side_effect=states))
    assert (
        svc._stop(*x.args[2:], acknowledge=case in {"ack", "generic_ack", "unexpected_clean"})
        == expected
    )
    assert [call.args[0][1] for call in run.call_args_list] == (
        ["bootout"] if expected == 0 else ["kill"] if case == "incoming" else []
    )
    assert x.h.confirm_retirement.call_count == int(case in {"registered", "ordinary_one"})
    manager.record_stop.assert_not_called()
    if case in {"ack", "unexpected_clean"}:
        manager.disable.assert_not_called()
