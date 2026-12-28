"""Owner, receipt and archive controls for the first failed monitor activation on 0158."""

import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

OLD, NEW = "a" * 40, "b" * 40
ORIGIN, SCOPE = "d" * 64, "e" * 64
LIVE = "nexus-fosun-live"
SCHEMA = "0158_astra_budget"


def _module(name):
    file = Path(__file__).resolve().parents[4] / f"scripts/macos/agent-paper-{name}.py"
    spec = importlib.util.spec_from_file_location(name, file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _receipt(root, attempt, pid, at, *, reason="unclassified"):
    file = root / ".secrets/nexus-agent-paper" / f"recovery-activation-{attempt['id']}.json"
    receipt = {
        "version": 1,
        "pid": pid,
        "process_started": f"started-{pid}",
        "phase": "exited",
        "reason": reason,
        "attempt_id": attempt["id"],
        "exit_stage": "host_loop",
        "exit_code": "AGENT_PAPER_LOOP_RESULT_UNKNOWN",
        **{key: attempt[key] for key in ("generation", "boot", "revision")},
    }
    file.write_text(json.dumps(receipt))
    file.chmod(0o600)
    os.utime(file, (at, at))
    return file


def _consume(state, at, revision):
    pointer = state["exit_reconciliation"]
    pointer.update(
        registration_retired=True, retirement_requested=True, enable_generation=str(uuid4())
    )
    attempt = {
        "id": str(uuid4()),
        "boot": state["boot"],
        "revision": revision,
        "at": at,
        "generation": pointer["enable_generation"],
        "runtime_mode": "monitor_only",
        "old_instance": state["instance"],
        "old_exit": None,
        "exit_reconciliation_sha256": pointer["evidence_sha256"],
    }
    state["attempts"].append(attempt)
    pointer["consumed_by"] = attempt["id"]
    state.update(attempt=attempt, revision=revision, generation=attempt["generation"])
    return attempt


@pytest.fixture
def case(tmp_path):
    helper = _module("reconciliation")
    recovery = _module("recovery")
    root = tmp_path
    (root / ".secrets/nexus-agent-paper").mkdir(parents=True)
    env = root / "settings"
    env.write_text("fixture")
    now = 1_790_000_000.0
    helper.time = SimpleNamespace(time=lambda: now)
    boot = str(uuid4())
    recovery.boot_id = lambda: boot
    recovery.process = lambda pid: None
    service = SimpleNamespace(
        _private_directory=lambda root: None,
        _checkout_revision=lambda root: OLD,
        _launchctl_inspection=lambda *args: ("inactive", 1),
    )
    args = (service, recovery, root, env, LIVE)
    active = {
        "id": str(uuid4()),
        "boot": boot,
        "revision": OLD,
        "at": now - 91000,
        "generation": str(uuid4()),
        "runtime_mode": "research_only",
        "clean_monitor_seal": "4" * 64,
    }
    state = {
        **recovery.binding(service, root, env, LIVE),
        "version": 1,
        "desired": "maintenance",
        "boot": boot,
        "schema": SCHEMA,
        "checked_at": now - 2,
        "failure_streak": 1,
        "instance": {"pid": 10, "started": "started-10"},
        "attempts": [active],
        "attempt": None,
        "active_attempt": active,
        "generation": str(uuid4()),
    }
    recovery.write(root, state)
    research = _receipt(root, active, 10, now - 90000)
    checked = {
        "status": "monitor_only",
        "paid_dispatch_ready": False,
        "migration_head": SCHEMA,
        "execution_locked": True,
        "external_requests": 0,
        "blocking_codes": [],
        "scope_hash": SCOPE,
    }
    options = {
        "monitor_only_origin": ORIGIN,
        "monitor_research_exit_at": research.stat().st_mtime,
        "readiness": checked,
        "check_only": False,
    }
    published = helper.publish_exit(*args, capture=helper.capture_exit(*args), **options)
    assert published["status"] == "reconciled"
    state = recovery.read(root)
    parent = helper._proof_path(root, active["id"])
    assert json.loads(parent.read_bytes())["version"] == 6
    pending = _consume(state, now - 45, OLD)
    state["generation"] = str(uuid4())
    monitor = _receipt(root, pending, 11, now - 35)
    recovery.write(root, state)
    service._checkout_revision = lambda root: NEW
    return SimpleNamespace(
        helper=helper,
        recovery=recovery,
        root=root,
        args=args,
        service=service,
        research=research,
        monitor=monitor,
        active=active,
        pending=pending,
        parent=parent,
        options=options,
        now=now,
        env=env,
        target=helper._proof_path(root, pending["id"]),
    )


def _publish(case, **values):
    helper = case.helper
    return helper.publish_exit(
        *case.args, capture=helper.capture_exit(*case.args), **{**case.options, **values}
    )


def test_recovery_is_once_per_pending_id_and_preserves_parent_and_receipts(case):
    h, root = case.helper, case.root
    before = [path.read_bytes() for path in (case.parent, case.research, case.monitor)]
    original = case.recovery.read(root)
    assert _publish(case, check_only=True)["status"] == "eligible_at_check"
    assert not case.target.exists() and case.recovery.read(root) == original
    result = _publish(case)
    assert result["status"] == "reconciled" and result["proof_id"] == case.pending["id"]
    proof = json.loads(case.target.read_bytes())
    assert proof["version"] == 9 and proof["capture"]["reconciliation_revision"] == NEW
    assert proof["capture"]["producer"]["prior_state"]["revision"] == OLD
    assert proof["capture"]["producer"]["pending_attempt"] == case.pending
    assert h._pending_monitor(proof) and not h._sealed_repeat(proof)
    for conflict in (
        {"kind": None},
        {"monitor_sealed_exit": {"seal": "b" * 64}},
        {
            "observed_readiness": {
                **proof["observed_readiness"],
                "subscription_dispatch_ready": True,
            }
        },
    ):
        with pytest.raises(ValueError, match="PROOF_INVALID"):
            h._target({**proof, **conflict})
    state = case.recovery.read(root)
    assert state["active_attempt"] == case.active and state["attempt"] is None
    assert state["exit_reconciliation_history"][0]["consumer_attempt"] == case.pending
    assert state["attempt_resolutions"][0]["proof_hash"] == result["proof_hash"]
    assert _publish(case) == {**result, "status": "already_reconciled"}
    assert state == case.recovery.read(root)
    assert before == [path.read_bytes() for path in (case.parent, case.research, case.monitor)]
    expanded, origin, research_at = h.monitor_replacement_origin(root, state, NEW)
    assert origin == ORIGIN and research_at == case.research.stat().st_mtime
    assert expanded == {
        **case.active,
        "verified_exit_hash": h._read(case.research)[1],
        "verified_pending_monitor": case.pending,
        "verified_pending_exit_hash": h._read(case.monitor)[1],
        "verified_pending_exit_at": case.monitor.stat().st_mtime,
    }
    assert h.qualified_exit(*case.args, state, "inactive", 1)
    with pytest.raises(ValueError):
        h.monitor_replacement_origin(root, state, OLD)
    case.service._checkout_revision = lambda root: OLD
    with pytest.raises(ValueError):
        _publish(case)
    with pytest.raises(ValueError):
        h.qualified_exit(*case.args, state, "inactive", 1)


def test_unconsumed_0158_monitor_proof_cannot_authorize_0159(case):
    _publish(case)
    state = case.recovery.read(case.root)
    checked = {**case.options["readiness"], "monitor_only_origin": ORIGIN}
    case.helper.validate_target_readiness(case.service, case.root, state, checked)
    with pytest.raises(ValueError, match="AGENT_PAPER_EXIT_RECONCILIATION_BUSINESS_BLOCKED"):
        case.helper.validate_target_readiness(
            case.service, case.root, state, {**checked, "migration_head": "0159_pricing_context"}
        )
    assert state["exit_reconciliation"]["consumed_by"] is None
    assert case.recovery.read(case.root) == state


def test_only_monitor_can_consume_and_clean_stop_can_recover_original_seal(case):
    _publish(case)
    h, root = case.helper, case.root
    state = case.recovery.read(root)
    successor = _consume(state, case.now, NEW)
    h.subprocess = SimpleNamespace(run=lambda *a, **kw: SimpleNamespace(returncode=0, stdout=OLD))
    with pytest.raises(ValueError):
        h.validate_pending_activation(root, state, successor)
    h.subprocess.run = lambda *a, **kw: SimpleNamespace(returncode=0, stdout=NEW)
    h.validate_pending_activation(root, state, successor)
    assert h.monitor_replacement_origin(root, state, NEW, attempt=successor)[1] == ORIGIN
    h.validate_activation_scope(root, state, successor, SCOPE, case.options["readiness"])
    for scope, checked in (
        ("7" * 64, case.options["readiness"]),
        (SCOPE, {**case.options["readiness"], "paid_dispatch_ready": True}),
    ):
        with pytest.raises(ValueError):
            h.validate_activation_scope(root, state, successor, scope, checked)
    successor["runtime_mode"] = "research_only"
    with pytest.raises(ValueError):
        h.validate_pending_activation(root, state, successor)
    successor["runtime_mode"] = "monitor_only"
    with pytest.raises(ValueError):
        h.archive_consumed(
            root, state, successor, reason="REVOKED_BEFORE_ACTIVATION", observed_at=case.now
        )
    case.recovery.write(root, state)
    with pytest.raises(ValueError):
        h.capture_exit(*case.args)
    instance = {"pid": 12, "started": "started-12"}
    _receipt(root, successor, 12, case.now, reason="stop_requested")
    h.archive_consumed(
        root,
        state,
        successor,
        reason="SUCCESSOR_ACTIVATED",
        observed_at=case.now,
        confirmed_instance=instance,
    )
    state.update(active_attempt=successor, instance=instance, attempt=None)
    h.time.time = lambda: case.now + 86400
    assert (
        h.archived_monitor_seal(root, state, successor, state["boot"])
        == case.active["clean_monitor_seal"]
    )
    assert h.archived_synthesis_ancestry(root, state, successor) is None
    # After a clean stop, enable updates the target schema before its second
    # check. The archived source and its receipt must still be read as 0158.
    case.recovery.write(root, state)
    case.recovery.record_stop(case.service, root, observed_clean_exit=True)
    state = case.recovery.read(root)
    stopped = case.recovery.stopped_monitor_proof(root, state, "stopped", None)
    assert stopped is not None
    state.update(schema="0159_pricing_context", revision="c" * 40, generation=str(uuid4()))
    assert case.recovery.stopped_monitor_proof(root, state, "stopped", None) == stopped
    child = {
        "id": str(uuid4()),
        "at": case.now + 86400,
        "boot": state["boot"],
        "revision": state["revision"],
        "generation": state["generation"],
        "runtime_mode": "monitor_only",
        "old_instance": instance,
        "old_exit": None,
        "clean_monitor_stop": stopped[0],
        "clean_monitor_stop_hold": "7" * 64,
        "clean_monitor_seal": case.active["clean_monitor_seal"],
    }
    state["attempts"].append(child)
    state.update(attempt=child, desired="enabled", stopped_confirmed=False)
    assert case.recovery.clean_monitor_stop(root, state, pending=child) == stopped
    assert (
        h.archived_monitor_seal(root, state, successor, state["boot"])
        == case.active["clean_monitor_seal"]
    )
    assert h.clean_synthesis_lineage(root, state, successor) is None
    state["exit_reconciliation_history"][0]["consumer_attempt"]["at"] += 1
    with pytest.raises(ValueError):
        h.archived_monitor_seal(root, state, successor, state["boot"])


def test_interrupted_publish_recovers_only_matching_proof(case, monkeypatch):
    h, root = case.helper, case.root
    initial = case.recovery.read(root)
    with monkeypatch.context() as patch:

        def fail(*args):
            raise OSError

        patch.setattr(case.recovery, "write", fail)
        with pytest.raises(OSError):
            _publish(case)
    proof = case.target.read_bytes()
    assert case.recovery.read(root) == initial
    case.service._checkout_revision = lambda root: "1" * 40
    with pytest.raises(ValueError):
        _publish(case)
    case.service._checkout_revision = lambda root: NEW
    assert _publish(case)["status"] == "already_reconciled"
    assert case.target.read_bytes() == proof
    assert h.qualified_exit(*case.args, case.recovery.read(root), "inactive", 1)


@pytest.mark.parametrize(
    "fault",
    [
        "paid",
        "ready",
        "scope",
        "config",
        "schema",
        "boot",
        "day",
        "parent",
        "receipt",
        "time",
        "old_version",
        "pending_version",
        "running",
        "normal",
        "unknown",
        "already_closed",
        "origin",
        "pending_mode",
    ],
)
def test_unverified_pending_exit_cannot_publish(case, fault):
    state = case.recovery.read(case.root)
    opts = case.options
    if fault == "paid":
        opts["readiness"]["paid_dispatch_ready"] = True
    elif fault == "ready":
        opts["readiness"]["status"] = "ready"
    elif fault == "scope":
        opts["readiness"]["scope_hash"] = "3" * 64
    elif fault == "config":
        case.env.write_text("drift")
    elif fault == "schema":
        state["schema"] = "0159_next"
    elif fault == "boot":
        case.recovery.boot_id = lambda: str(uuid4())
    elif fault == "day":
        case.helper.time.time = lambda: case.now + 86400
    elif fault == "parent":
        state["exit_reconciliation"]["consumed_by"] = str(uuid4())
    elif fault == "receipt":
        _receipt(case.root, case.pending, 11, case.now - 35, reason="stop_requested")
    elif fault == "time":
        os.utime(case.monitor, (case.now - 99, case.now - 99))
    elif fault == "old_version":
        state["revision"] = NEW
    elif fault == "pending_version":
        state["attempt"]["revision"] = NEW
    elif fault == "running":
        case.recovery.process = lambda pid: pid
    elif fault in {"normal", "unknown"}:
        case.service._launchctl_inspection = lambda *a: ("inactive", 0 if fault == "normal" else 75)
    elif fault == "already_closed":
        state["attempt_resolutions"] = [{"attempt_id": case.pending["id"]}]
    elif fault == "origin":
        opts["monitor_only_origin"] = "7" * 64
    elif fault == "pending_mode":
        state["attempt"]["runtime_mode"] = "research_only"
    state["attempts"][-1] = state["attempt"]
    case.recovery.write(case.root, state)
    with pytest.raises(ValueError):
        _publish(case)
    assert not case.target.exists() and case.recovery.read(case.root) == state
