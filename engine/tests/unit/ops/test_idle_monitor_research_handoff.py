"""A consumed monitor successor never grants a second automatic handoff."""

import runpy
import subprocess
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

_SCRIPTS = Path(__file__).resolve().parents[4] / "scripts/macos"
_BOOT = str(UUID(int=1))
_ROOT = Path("/synthetic")
_PROJECT = "nexus-fosun-live"


@pytest.fixture
def handoff():
    # Execute the manager's actual enable/recover, rejection and clean-stop logic.
    # Only the registry, OS, engine and external proof reads are synthetic.
    api = runpy.run_path(str(_SCRIPTS / "agent-paper-recovery.py"))["recover"].__globals__
    archive = runpy.run_path(str(_SCRIPTS / "agent-paper-reconciliation.py"))[
        "_archived_monitor_proof"
    ].__globals__
    prior = dict(pid=101, started="prior")
    owner = dict(pid=102, started="monitor")
    env = _ROOT / "synthetic.env"
    config = "a" * 64
    digest = "b" * 64
    original = dict(
        id=str(UUID(int=2)),
        boot=_BOOT,
        generation=str(UUID(int=6)),
        runtime_mode="monitor_only",
        at=10,
    )
    active = dict(
        original,
        id=str(UUID(int=3)),
        generation=str(UUID(int=4)),
        revision="c" * 40,
        at=20,
        old_instance=prior,
        exit_reconciliation_sha256=digest,
    )
    pointer = dict(
        attempt_id=original["id"],
        consumed_by=active["id"],
        consumer_attempt=active,
        archive_reason="SUCCESSOR_ACTIVATED",
        enable_generation=active["generation"],
        confirmed_instance=owner,
        evidence_sha256=digest,
    )
    state = dict(
        version=1,
        project=_PROJECT,
        root=str(_ROOT),
        env_file=str(env),
        desired="disabled",
        boot=_BOOT,
        revision=active["revision"],
        generation=str(UUID(int=5)),
        config_hash=config,
        sdk_astra_config_hash=config,
        schema="synthetic",
        instance=owner,
        attempts=[original, active],
        active_attempt=active,
        attempt=None,
        stop_proof=dict(instance=owner, boot=_BOOT, exit=0),
        stopped_confirmed=True,
        exit_reconciliation_history=[pointer],
        failure_streak=0,
        checked_at=30,
    )
    evidence = dict(
        version=10,
        capture=dict(
            producer=dict(active_attempt=original, instance=prior),
            reconciliation_revision=active["revision"],
        ),
    )
    case = SimpleNamespace(
        state=state,
        evidence=evidence,
        status=("stopped", None),
        now=10000,
        checks=[],
        commands=[],
        lookups=[],
        reject_second=False,
        receipt=None,
    )

    def read_archive(path):
        case.lookups.append(path)
        assert path == archive["_proof_path"](_ROOT, original["id"])
        return deepcopy(evidence), digest

    archive.update(
        _read=read_archive, _target=lambda _: True, _validate_original_evidence=lambda *_: None
    )
    helper = SimpleNamespace(
        _IDLE_SUCCESSOR=archive["_IDLE_SUCCESSOR"],
        _archived_monitor_proof=archive["_archived_monitor_proof"],
    )

    def activation(root, current, attempt, *, include_file_identity=False):
        if attempt != active:
            assert attempt == current["attempt"] and not include_file_identity
            return case.receipt
        stop = dict(phase="exited", reason="stop_requested", pid=102, process_started="monitor")
        return (stop, (1, 2, 3, 4, 5)) if include_file_identity else stop

    def check(service, root, path, argument):
        case.checks.append(argument)
        if case.reject_second and len(case.checks) == 2:
            return {"status": "blocked"}
        research = argument == "--service-research-only-check"
        return dict(
            status="research_only" if research else "monitor_only",
            execution_locked=True,
            external_requests=int(research),
            subscription_dispatch_ready=research,
            subscription_probe="account_limits_only" if research else None,
            paid_dispatch_ready=False,
            checked_config_hash=config,
            migration_head="synthetic",
            clean_monitor_stop=case.stop,
            clean_monitor_stop_hold="d" * 64,
            clean_monitor_seal="e" * 64,
        )

    def launch(cmd, **kwargs):
        assert cmd[0] == "launchctl" and cmd[1] in {"bootstrap", "kickstart"}
        assert case.state["attempt"] == case.state["attempts"][-1]
        case.commands.append((cmd[1], case.state["attempt"]["runtime_mode"]))

    api.update(
        read=lambda _: deepcopy(case.state),
        write=lambda _, value: setattr(case, "state", deepcopy(value)),
        binding=lambda *_: {"config_hash": config, "revision": active["revision"]},
        boot_id=lambda: _BOOT,
        process=lambda _: None,
        install=lambda *_: None,
        os=SimpleNamespace(getuid=lambda: 502),
        subprocess=SimpleNamespace(run=launch, SubprocessError=RuntimeError),
        time=SimpleNamespace(time=lambda: case.now, monotonic_ns=lambda: 1),
        activation_receipt=activation,
        engine_check=check,
    )
    service = SimpleNamespace(
        LABEL="synthetic",
        _private_directory=lambda _: _ROOT,
        _private_log_directory=lambda: _ROOT,
        _write_service_plist=lambda *_: _ROOT / "synthetic.plist",
        _launchctl_inspection=lambda *_: case.status,
        _reconciliation_module=lambda: helper,
        _recovery_module=lambda: api,
    )
    case.stop = api["clean_monitor_stop"](_ROOT, state)[0]
    case.enable = lambda: api["enable"](
        service, _ROOT, env, _PROJECT, report=False, research_only=True
    )
    case.tick = lambda: api["recover"](service, _ROOT, env, _PROJECT, report=False)
    case.api, case.helper, case.service = api, helper, service
    return case


def _rejected(case, reason):
    assert case.enable() == 0
    assert case.commands == [("bootstrap", "research_only"), ("kickstart", "research_only")]
    assert case.state["attempt"]["clean_monitor_stop"] == case.stop
    case.status = ("inactive", 1)
    if reason:
        case.receipt = dict(phase="rejected", reason=reason, pid=103, process_started="research")


@pytest.mark.parametrize(
    "step,fault",
    [
        ("initial", "timeout"),
        ("initial", "invalid_reply"),
        ("initial", "dependency"),
        ("initial", "process"),
        ("recheck", "timeout"),
        ("recheck", "dependency"),
    ],
)
def test_monitor_handoff_rejects_failed_inspection_at_its_own_stage(handoff, step, fault):
    case = handoff
    before = deepcopy(case.state)
    check = case.api["engine_check"]
    case.api["subprocess"].TimeoutExpired = subprocess.TimeoutExpired
    case.api["subprocess"].SubprocessError = subprocess.SubprocessError
    stage, code = (
        ("research_processes", "HOST_CHANGED_DURING_CHECK")
        if fault == "process"
        else ("account_occupancy", "RECOVERY_CHECK_DEADLINE_EXCEEDED")
    )

    def inspect(*args):
        result = check(*args)
        if step == "recheck" and len(case.checks) == 1:
            return result
        if fault == "timeout":
            raise subprocess.TimeoutExpired("private", 45)
        if fault == "invalid_reply":
            raise ValueError("private")
        return dict(
            status="blocked",
            failed_stage=stage,
            safe_code=code,
            stage_elapsed_ms=9017,
            blocking_codes=["AGENT_PAPER_RECOVERY_UNAVAILABLE", "private"],
        )

    case.api["engine_check"] = inspect
    with pytest.raises(ValueError) as failure:
        case.enable()
    assert case.checks == ["--service-research-only-check"] * (1 if step == "initial" else 2)
    assert not case.commands and case.state["attempts"] == before["attempts"]
    assert case.state["attempt"] is None and case.state["stop_proof"] == before["stop_proof"]
    if step == "initial":
        assert case.state == before
    diagnostic = failure.value.diagnostic
    assert diagnostic["inspection"] == step and "private" not in str(diagnostic)
    if fault in {"timeout", "invalid_reply"}:
        assert diagnostic["safe_code"] == (
            "RECOVERY_ENGINE_TIMEOUT" if fault == "timeout" else "RECOVERY_ENGINE_REPLY_INVALID"
        )
        if step == "recheck":
            assert case.state["reason"] == "INSPECTION_UNAVAILABLE"
    else:
        assert diagnostic["failed_stage"] == stage and diagnostic["safe_code"] == code
        assert diagnostic["blocking_codes"] == ["AGENT_PAPER_RECOVERY_UNAVAILABLE"]
        if step == "recheck":
            assert case.api["summary"](_ROOT)["last_start_diagnostic"] == {
                **diagnostic,
                "mode": "research_only",
                "observed_at": case.state["checked_at"],
            }


@pytest.mark.parametrize(
    "reason",
    ["second_check", "PRE_ACTIVATION_REJECTED", "RESEARCH_HANDOFF_NOT_PUBLISHED", None],
)
def test_failed_research_cannot_use_another_monitor_after_cooldown(handoff, reason):
    case = handoff
    if reason == "second_check":
        case.reject_second = True
        with pytest.raises(case.api["StartDependencyBlocked"]):
            case.enable()
        assert case.state["attempt"] is None and not case.commands
        assert case.state["reason"] == "BUSINESS_OR_DEPENDENCY_BLOCKED"
    else:
        _rejected(case, reason)
    assert case.checks == ["--service-research-only-check"] * 2
    assert case.state["desired"] == "enabled"
    state, commands = deepcopy(case.state), list(case.commands)
    for _ in range(3):
        case.now += 3601
        assert case.tick() == 0
        assert case.state == dict(state, checked_at=case.now, reason="START_RESULT_UNKNOWN")
        assert case.commands == commands and len(case.checks) == 2
    assert len(case.lookups) == 3


@pytest.mark.parametrize("fault", ["missing", "changed", "unrecognized"])
def test_unverifiable_monitor_archive_cannot_grant_reentry(handoff, fault):
    case = handoff
    case.state["desired"] = "enabled"
    if fault == "missing":
        case.state["exit_reconciliation_history"] = []
    elif fault == "changed":
        case.state["exit_reconciliation_history"][0]["evidence_sha256"] = "f" * 64
    else:
        case.evidence["version"] = 5
    before = deepcopy(case.state)
    if fault == "unrecognized":
        assert case.tick() == 0
        assert case.state == dict(before, checked_at=case.now, reason="START_RESULT_UNKNOWN")
    else:
        with pytest.raises(ValueError, match="PROOF_INVALID|BINDING_CHANGED"):
            case.tick()
        assert case.state == before
    assert not case.commands and not case.checks


@pytest.mark.parametrize("prior", [False, True])
def test_unconfirmed_exit_precedes_archive_guard(handoff, prior):
    case = handoff
    case.state["desired"] = "enabled"
    case.status = ("inactive", 75)
    if prior:
        case.state["unconfirmed_exit"] = dict(boot=_BOOT, instance=case.state["instance"], exit=75)
        case.status = ("inactive", 1)
    assert case.tick() == 0 and case.state["reason"] == "EXIT_UNCONFIRMED"
    assert case.state["unconfirmed_exit"]["exit"] == 75
    assert not case.commands and not case.lookups and not case.checks


def test_running_research_confirmation_still_promotes_the_exact_pending_owner(handoff):
    case = handoff
    assert case.enable() == 0
    pending = case.state["attempt"]
    case.status = ("running", None)
    case.receipt = dict(phase="activated", pid=103, process_started="research")
    owner = dict(pid=103, started="research")
    case.api["identity"] = lambda *_: owner
    pulse = dict(
        research_only_attempt_id=pending["id"],
        notifications_allowed=False,
        dispatch_ready=True,
        migration_head="synthetic",
    )
    case.api["inspect_health"] = lambda *_: (pulse, None)
    assert case.tick() == 0
    assert case.state["instance"] == owner and case.state["reason"] == "HEALTHY"
    assert case.state["active_attempt"] == pending and case.state["attempt"] is None
    assert not case.lookups and len(case.commands) == 2


def test_earlier_proven_monitor_can_still_recover_from_unpublished_research(handoff):
    case = handoff
    case.evidence["version"] = 8
    _rejected(case, "RESEARCH_HANDOFF_NOT_PUBLISHED")
    pending = case.state["attempt"]
    case.now += 3601
    assert case.tick() == 0
    assert case.state["last_resolved_attempt"] == pending
    assert case.state["attempt"]["runtime_mode"] == "monitor_only"
    assert case.commands[-1] == ("kickstart", "monitor_only")
    assert case.checks[-1] == "--service-recovery-check"


def test_first_monitor_still_consumes_an_unused_reconciliation_once(handoff):
    case = handoff
    state = case.state
    state["desired"] = "enabled"
    state["instance"] = state["active_attempt"]["old_instance"]
    state["active_attempt"] = state["attempts"][0]
    state["attempts"] = [state["active_attempt"]]
    state["exit_reconciliation_history"] = []
    state["exit_reconciliation"] = dict(evidence_sha256="a" * 64, consumed_by=None)
    state.pop("stop_proof")
    state["stopped_confirmed"] = False
    case.stop = None
    case.status = ("inactive", 1)
    case.api["activation_receipt"] = lambda *_: None
    case.helper.qualified_exit = lambda *_, **kwargs: kwargs["require_enable"]
    assert case.tick() == 0
    pending = case.state["attempt"]
    assert case.state["exit_reconciliation"]["consumed_by"] == pending["id"]
    assert pending["exit_reconciliation_sha256"] == "a" * 64
    case.now += 3601
    assert case.tick() == 0 and case.state["reason"] == "START_RESULT_UNKNOWN"
    assert case.state["attempt"] == pending
    assert case.commands == [("kickstart", "monitor_only")] and not case.lookups


@pytest.mark.parametrize("stage", ["second_check", "PRE_ACTIVATION_REJECTED"])
@pytest.mark.parametrize("damage", ["missing", "malformed", "other_instance"])
def test_damaged_stop_cannot_reissue_monitor(handoff, tmp_path, stage, damage):
    case = handoff
    # Exercise the real registry codec under an isolated root, including every
    # read after the persistent transition and every subsequent supervisor tick.
    registry = runpy.run_path(str(_SCRIPTS / "agent-paper-recovery.py"))
    registry["path"](tmp_path).parent.mkdir(mode=0o700, parents=True)

    def write(_, value):
        registry["write"](tmp_path, value)
        case.state = registry["read"](tmp_path)

    write(_ROOT, case.state)
    case.api.update(read=lambda _: registry["read"](tmp_path), write=write)
    if stage == "second_check":
        case.reject_second = True
        with pytest.raises(case.api["StartDependencyBlocked"]):
            case.enable()
        assert case.state["attempt"] is None and not case.commands
    else:
        _rejected(case, stage)
    before = deepcopy(case.state)
    if damage == "missing":
        del before["stop_proof"]
    elif damage == "malformed":
        before["stop_proof"] = None
    else:
        before["stop_proof"]["instance"] = dict(pid=900, started="other")
    write(_ROOT, before)
    assert case.state == before
    commands = list(case.commands)
    case.service._emit = lambda _: None
    for _ in range(3):
        case.now += 3601
        assert case.api["recover"](case.service, _ROOT, _ROOT / "synthetic.env", _PROJECT) == 0
        assert case.state == dict(before, checked_at=case.now, reason="START_RESULT_UNKNOWN")
        assert case.commands == commands and len(case.checks) == 2
    assert len(case.lookups) == 3


@pytest.mark.parametrize("status", ["running", "inactive"])
def test_monitor_without_a_stop_or_research_handoff_keeps_its_own_status(handoff, status):
    case = handoff
    state = case.state
    state.update(desired="enabled", stopped_confirmed=False)
    # A previous owner's stop does not explain the current monitor's exit.
    state["stop_proof"]["instance"] = state["active_attempt"]["old_instance"]
    if status == "running":
        case.status = ("running", None)
        case.api["identity"] = lambda *_: state["instance"]
        pulse = dict(
            dispatch_reason="RESEARCH_SETTLEMENT_HOLD",
            dispatch_ready=False,
            migration_head=state["schema"],
            intake_hold_attempt_id=state["active_attempt"]["id"],
        )
        case.api["inspect_health"] = lambda *_: (pulse, None)
        expected = "DEGRADED_INTAKE_BLOCKED"
    else:
        case.status = ("inactive", 1)
        case.api["activation_receipt"] = lambda *_: dict(
            phase="exited", reason="unclassified", pid=102, process_started="monitor"
        )
        expected = "EXIT_UNCLASSIFIED"
    assert case.tick() == 0 and case.state["reason"] == expected
    assert not case.lookups and not case.checks and not case.commands


def test_matching_stop_still_protects_the_consumed_monitor_without_a_pending_start(handoff):
    case = handoff
    case.state.update(desired="enabled", stopped_confirmed=False)
    case.status = ("inactive", 1)
    assert case.tick() == 0 and case.state["reason"] == "START_RESULT_UNKNOWN"
    assert len(case.lookups) == 1 and not case.checks and not case.commands


@pytest.fixture
def direct(handoff):
    case = handoff
    active = case.state["active_attempt"]
    active.pop("exit_reconciliation_sha256")
    active["runtime_mode"] = "research_only"
    active["clean_monitor_seal"] = "e" * 64
    case.state.pop("sdk_astra_config_hash")
    case.state.pop("exit_reconciliation_history")
    case.stop = case.api["clean_monitor_stop"](_ROOT, case.state)[0]
    check = case.api["engine_check"]
    write = case.api["write"]
    case.writes = []

    def inspect(*args):
        result = check(*args)
        if result["status"] == "research_only":
            result.update(
                subscription_dispatch_ready=False,
                subscription_probe=None,
                paid_dispatch_ready=True,
                external_requests=0,
            )
        return result

    def publish(root, state):
        case.writes.append(deepcopy(state))
        write(root, state)

    case.api.update(engine_check=inspect, write=publish)
    return case


@pytest.mark.parametrize("cooldown,earliest", [(60, 3610), (4000, 4000)])
def test_status_and_registration_share_the_later_start_limit(direct, cooldown, earliest):
    case = direct
    history = case.state["attempts"]
    history[:0] = [dict(history[0], at=15, id=str(UUID(int=8)))]
    case.state["next_start_at"] = cooldown
    case.now = earliest - 0.001
    assert case.api["summary"](_ROOT)["next_start_at"] == earliest
    assert case.enable() == 0 and case.state["reason"] == "RATE_LIMITED"
    assert not case.commands and case.state["next_start_at"] == cooldown
    assert not case.state["attempt"] and case.state["desired"] == "disabled"
    case.now = earliest
    assert case.enable() == 0 and case.state["attempt"]["at"] == earliest
    assert case.commands == [("bootstrap", "research_only"), ("kickstart", "research_only")]


@pytest.mark.parametrize("fault", ["refusal", "backoff", "quota", "changed", None])
def test_direct_research_arms_supervision_only_with_attempt(direct, fault):
    case = direct
    if fault == "refusal":
        case.api["engine_check"] = lambda *_: {"status": "blocked"}
    if fault == "backoff":
        case.state["next_start_at"] = case.now + 60
    if fault == "quota":
        case.now = 300
        case.state["attempts"].insert(0, dict(case.state["attempts"][0], id=str(UUID(int=8))))
    if fault == "changed":
        case.api["install"] = lambda *_: case.state.update(generation=str(UUID(int=9)))
    count = len(case.state["attempts"])
    if fault in ("refusal", "changed"):
        with pytest.raises(ValueError, match="DEPENDENCY_BLOCKED|BINDING_CHANGED"):
            case.enable()
    else:
        assert case.enable() == 0
    assert all(s["desired"] == "disabled" or s["attempt"] for s in case.writes)
    if fault:
        assert case.state["desired"] == "disabled" and not case.state["attempt"]
        if fault == "changed":
            assert case.state["generation"] == str(UUID(int=9))
        case.now += 3601
        assert case.tick() == 0 and not case.commands
        assert len(case.state["attempts"]) == count
        assert case.api["clean_monitor_stop"](_ROOT, case.state)[0] == case.stop
    else:
        assert case.checks == ["--service-research-only-check"]
        assert case.state["desired"] == "enabled"
        assert case.state["attempt"]["runtime_mode"] == "research_only"
        assert len(case.state["attempts"]) == count + 1
        assert case.commands == [("bootstrap", "research_only"), ("kickstart", "research_only")]


@pytest.mark.parametrize("change", ["revision", "config_hash", "generation", "proof", "pid"])
def test_direct_research_rechecks_after_parent_admission(direct, change):
    case = direct
    inspect = case.api["engine_check"]

    def race(*args):
        result = inspect(*args)
        if change in {"revision", "config_hash"}:
            original = case.api["binding"]()
            case.api["binding"] = lambda *_: dict(original, **{change: "changed"})
        elif change == "generation":
            case.state["generation"] = str(UUID(int=11))
        elif change == "pid":
            case.api["process"] = lambda _: case.state["instance"]
        else:
            case.api["install"] = lambda *_: case.state["stop_proof"].update(exit=1)
        return result

    case.api["engine_check"] = race
    try:
        case.enable()
    except ValueError as error:
        assert str(error) in {
            "AGENT_PAPER_RECOVERY_BINDING_CHANGED",
            "AGENT_PAPER_RECOVERY_DEPENDENCY_BLOCKED",
        }
    assert case.state["desired"] == "disabled" and not case.state["attempt"]
    assert case.tick() == 0 and not case.commands
    assert case.checks == ["--service-research-only-check"]


@pytest.mark.parametrize("confirmed", [True, False])
def test_profile_switch_requires_the_same_transition_on_recheck(direct, confirmed):
    case = direct
    source = case.state["config_hash"]
    target = "f" * 64
    check = case.api["engine_check"]

    def inspect(*args):
        result = check(*args)
        return dict(
            result,
            checked_config_hash=target,
            profile_transition=confirmed or len(case.checks) == 1,
        )

    case.api["engine_check"] = inspect
    case.api["binding"] = lambda *_: dict(config_hash=target, revision=case.state["revision"])
    if confirmed:
        assert case.enable() == 0
        assert case.commands == [("bootstrap", "research_only"), ("kickstart", "research_only")]
        assert case.state["attempt"]["clean_monitor_stop"] == case.stop
    else:
        with pytest.raises(case.api["StartDependencyBlocked"]) as failure:
            case.enable()
        assert failure.value.diagnostic["check"] == "configuration_binding"
        assert not case.commands and case.state["attempt"] is None
    assert case.checks == ["--service-research-only-check"] * 2
    assert case.state["research_profile_transition"] == {
        "attempt": case.state["active_attempt"]["id"],
        "source": source,
        "target": target,
        "stop": case.stop,
    }


@pytest.mark.parametrize("change", [None, "receipt", "registry", "exit"])
def test_stopped_reconciled_monitor_admits_once_under_the_manager_lock(direct, change):
    case = direct
    case.state.update(stopped_confirmed=False, exit_reconciliation={"evidence_sha256": "f" * 64})
    case.state.pop("stop_proof")
    initial = len(case.state["attempts"])
    check = case.api["engine_check"]
    exits = []

    def inspect(*args):
        result = check(*args)
        for key in ("clean_monitor_stop", "clean_monitor_stop_hold", "clean_monitor_seal"):
            result.pop(key)
        result["monitor_only_origin"] = "b" * 64
        return result

    def exit_proof(*args, require_enable=False):
        exits.append(require_enable)
        if require_enable:
            assert case.state["desired"] == "disabled"
            assert (
                case.state["exit_reconciliation"]["enable_generation"] == case.state["generation"]
            )
            return change != "exit"
        return True

    def install(*args):
        if change == "registry":
            case.state.update(generation=str(UUID(int=11)))
        if change == "receipt":
            case.status = ("inactive", 1)

    case.api.update(engine_check=inspect, install=install)
    case.helper.qualified_exit = exit_proof
    case.helper.validate_target_readiness = lambda *args: None
    case.helper.bind_enabled_target = lambda *args: None

    def enable():
        return case.api["enable"](
            case.service, _ROOT, _ROOT / "synthetic.env", _PROJECT, report=False
        )

    if change:
        with pytest.raises(ValueError, match="BINDING_CHANGED|EXIT_UNCONFIRMED"):
            enable()
        assert not case.state["attempt"] and not case.commands
        assert case.state["desired"] == "disabled"
    else:
        assert enable() == 0
        assert exits == [False, True, True]
        assert case.commands == [("bootstrap", "monitor_only"), ("kickstart", "monitor_only")]
        assert len(case.state["attempts"]) == initial + 1
        assert case.state["exit_reconciliation"]["consumed_by"] == case.state["attempt"]["id"]
    assert case.checks == ["--service-recovery-check"]


@pytest.mark.parametrize("source", ["archived", "sealed"])
@pytest.mark.parametrize("changed_seal", [False, True])
def test_paid_research_rechecks_consumed_monitor_seal_without_second_preflight(
    direct, changed_seal, source
):
    case = direct
    active = case.state["active_attempt"]
    active["runtime_mode"] = "monitor_only"
    seal = ("f" if changed_seal else "e") * 64
    if source == "archived":
        active.pop("clean_monitor_seal")
        active["exit_reconciliation_sha256"] = "a" * 64
        case.helper.archived_monitor_seal = lambda *_: seal
    else:
        active.update(
            clean_monitor_seal=seal,
            clean_monitor_stop="8" * 64,
            clean_monitor_stop_hold="9" * 64,
        )
    case.stop = case.api["clean_monitor_stop"](_ROOT, case.state)[0]
    if changed_seal:
        with pytest.raises(ValueError, match="BINDING_CHANGED"):
            case.enable()
        assert not case.commands and case.state["desired"] == "disabled"
    else:
        assert case.enable() == 0
        assert case.state["attempt"]["clean_monitor_stop_hold"] == "d" * 64
        assert case.commands == [("bootstrap", "research_only"), ("kickstart", "research_only")]
    assert all(s["desired"] == "disabled" or s["attempt"] for s in case.writes)
    assert case.checks == ["--service-research-only-check"]


@pytest.mark.parametrize("elapsed", [5184, 8648])
def test_running_signature_deadline_stays_before_attempt_registration(handoff, elapsed):
    case = handoff
    before = deepcopy(case.state)
    check = case.api["engine_check"]
    diagnostic = dict(
        failed_stage="research_processes",
        safe_code="HOST_SIGNATURE_UNCONFIRMED",
        stage_elapsed_ms=elapsed,
        diagnostic_stage="research_processes",
        diagnostic_code="HOST_SIGNATURE_UNCONFIRMED",
        diagnostic_command="codesign",
        diagnostic_issue="timeout",
        diagnostic_signature="running_process",
        blocking_codes=["AGENT_PAPER_RECOVERY_PROCESS_UNCONFIRMED"],
    )

    def inspect(*args):
        check(*args)
        return dict(status="blocked", **diagnostic)

    case.api["engine_check"] = inspect
    with pytest.raises(case.api["StartDependencyBlocked"]) as failure:
        case.enable()
    assert failure.value.diagnostic == dict(
        check="engine_readiness", inspection="initial", **diagnostic
    )
    assert case.checks == ["--service-research-only-check"]
    assert not case.commands and case.state == before
