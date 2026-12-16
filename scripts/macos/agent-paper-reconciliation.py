"""Explicit local lifecycle evidence; never resolves historical business effects."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
import subprocess
import time
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID

_PREFIX = "AGENT_PAPER_EXIT_RECONCILIATION_"
_MONITOR_VERSIONS = frozenset({5, 6, 7, 8, 9})
_DURABLE_SEC_POLICY = "sec_durable_0125_to_0133_v1"
_FOUNDATION_POLICY = "sec_foundation_0133_to_0134_v1"
_ROUTINE_BUDGET_POLICY = "routine_budget_0134_to_0135_v1"
_SCOPE_BOUND_POLICIES = frozenset({_DURABLE_SEC_POLICY, _FOUNDATION_POLICY, _ROUTINE_BUDGET_POLICY})
# Exact reviewed edges only. Historical proofs keep their original policy;
# neither numeric order nor migration ancestry confers a transitive permission.
_CROSS_SCHEMA_POLICIES = {
    ("0099_research_stages", "0105_comparison_preclaim"): "research_stages_0099_to_0105_v1",
    (
        "0105_comparison_preclaim",
        "0106_platform_qualification",
    ): "comparison_preclaim_0105_to_0106_v1",
    # Reviewed 0126–0133 preserve the original 0125 business facts. This
    # ordinary-exit edge does not authorize pending consumers or transitivity.
    ("0125_sec_positive_chain", "0133_sec_send_scope"): _DURABLE_SEC_POLICY,
    ("0133_sec_send_scope", "0134_sec_foundation"): _FOUNDATION_POLICY,
    ("0134_sec_foundation", "0135_routine_budget"): _ROUTINE_BUDGET_POLICY,
}
_PENDING_POLICIES = {
    "0105_comparison_preclaim": "pending_consumer_exit_0105_v1",
    "0106_platform_qualification": "pending_consumer_exit_0106_v1",
    "0107_platform_price_renewal": "pending_consumer_exit_0107_v1",
    "0108_platform_restore_lookup": "pending_consumer_exit_0108_v1",
    "0109_platform_third_round": "pending_consumer_exit_0109_v1",
    "0110_platform_structured_schema": "pending_consumer_exit_0110_v1",
    "0111_platform_round_registry": "pending_consumer_exit_0111_v1",
    "0112_platform_medium_profile": "pending_consumer_exit_0112_v1",
    "0113_sol_business_profile": "pending_consumer_exit_0113_v1",
    "0114_formal_intraday_intent": "pending_consumer_exit_0114_v1",
    "0116_single_sol_request": "pending_consumer_exit_0116_v1",
    "0115_single_sol_budget": "pending_consumer_exit_0115_v1",
    "0117_budgeted_single_sol": "pending_consumer_exit_0117_v1",
    "0118_compact_sol_profile": "pending_consumer_exit_0118_v1",
    "0119_compact_budget_obligations": "pending_consumer_exit_0119_v1",
    "0120_sol_formal_output_binding": "pending_consumer_exit_0120_v1",
    "0121_sec_cash_flow_components": "pending_consumer_exit_0121_v1",
}
SAFE_CODES = frozenset(
    _PREFIX + suffix
    for suffix in (
        "BINDING_CHANGED",
        "STATE_INVALID",
        "PROCESS_PRESENT",
        "MAINTENANCE_REQUIRED",
        "PROOF_INVALID",
        "BUSINESS_BLOCKED",
        "SCHEMA_MISMATCH",
        "UNAVAILABLE",
    )
)


def _reject(suffix):
    raise ValueError(_PREFIX + suffix)


def _valid_monitor_successor(value):
    if not isinstance(value, dict) or set(value) != {
        "exit_at",
        "first_activation",
        "root_attempt",
        "root_digest",
    }:
        return False
    try:
        return (
            type(value["exit_at"]) is float
            and math.isfinite(value["exit_at"])
            and value["exit_at"] > 0
            and all(
                str(UUID(value[key])) == value[key] for key in ("first_activation", "root_attempt")
            )
            and value["first_activation"] != value["root_attempt"]
            and re.fullmatch(r"[a-f0-9]{64}", value["root_digest"]) is not None
        )
    except (TypeError, ValueError, AttributeError):
        return False


def _valid_monitor_sealed_exit(value, capture):
    attempt = capture.get("producer", {}).get("active_attempt", {})
    return (
        isinstance(value, dict)
        and set(value) == {"exit_at", "seal"}
        and type(value["exit_at"]) is float
        and math.isfinite(value["exit_at"])
        and value["exit_at"] > 0
        and re.fullmatch(r"[a-f0-9]{64}", str(value["seal"])) is not None
        and value["seal"] == attempt.get("clean_monitor_seal")
        and all(
            re.fullmatch(r"[a-f0-9]{64}", str(attempt.get(key))) is not None
            for key in ("clean_monitor_stop", "clean_monitor_stop_hold")
        )
    )


def _valid_sealed_exit_successor(value, capture):
    attempt = capture.get("producer", {}).get("active_attempt", {})
    if not isinstance(value, dict) or set(value) != {
        "exit_at",
        "seal",
        "first_activation",
        "root_attempt",
        "root_digest",
        "parent_attempt",
        "parent_digest",
    }:
        return False
    try:
        identities = (value["first_activation"], value["root_attempt"], value["parent_attempt"])
        return (
            type(value["exit_at"]) is float
            and math.isfinite(value["exit_at"])
            and value["exit_at"] > 0
            and all(str(UUID(identity)) == identity for identity in (*identities, attempt["id"]))
            and value["parent_attempt"] != attempt["id"]
            and value["root_attempt"] not in {value["first_activation"], attempt["id"]}
            and all(
                re.fullmatch(r"[a-f0-9]{64}", value[key]) is not None
                for key in ("seal", "root_digest", "parent_digest")
            )
            and value["parent_digest"] == attempt.get("exit_reconciliation_sha256")
            and attempt.get("clean_monitor_seal") is None
        )
    except (KeyError, TypeError, ValueError, AttributeError):
        return False


def _target(evidence):
    if (
        type(evidence.get("version")) is not int
        or evidence["version"] not in {1, 2, 3, 4, *_MONITOR_VERSIONS}
        or evidence.get("historical_effects") != "not_determined"
        or evidence.get("business_disposition") != "unchanged"
        or evidence.get("execution_locked") is not True
        or evidence.get("replay_authorized") is not False
    ):
        _reject("PROOF_INVALID")
    if evidence["version"] in _MONITOR_VERSIONS:
        capture = evidence.get("capture", {})
        producer = capture.get("producer", {})
        observed = evidence.get("observed_readiness", {})
        research_exit = evidence["version"] == 6
        if evidence["version"] == 8:
            if not _valid_monitor_sealed_exit(evidence.get("monitor_sealed_exit"), capture):
                _reject("PROOF_INVALID")
        elif evidence["version"] == 9:
            if not _valid_sealed_exit_successor(evidence.get("monitor_sealed_exit"), capture):
                _reject("PROOF_INVALID")
        elif "monitor_sealed_exit" in evidence:
            _reject("PROOF_INVALID")
        successor = evidence.get("monitor_synthesis_successor")
        exited_at = evidence.get("monitor_research_exit_at")
        if (
            "recovery_target" in evidence
            or "pending_attempt" in producer
            or producer.get("active_attempt", {}).get("runtime_mode")
            != ("research_only" if research_exit else "monitor_only")
            or type(capture.get("exit_code")) is not int
            or capture["exit_code"] in {0, 75}
            or (
                research_exit
                and (
                    capture["exit_code"] != 1
                    or type(exited_at) is not float
                    or not math.isfinite(exited_at)
                    or exited_at <= 0
                )
            )
            or (not research_exit and "monitor_research_exit_at" in evidence)
            or (
                not _valid_monitor_successor(successor)
                if evidence["version"] == 7
                else "monitor_synthesis_successor" in evidence
            )
            or not re.fullmatch(r"[0-9a-f]{40}", str(capture.get("reconciliation_revision")))
            or not re.fullmatch(r"[0-9a-f]{64}", str(evidence.get("monitor_only_origin")))
            or observed.get("status") != "monitor_only"
            or observed.get("paid_dispatch_ready") is not False
            or observed.get("migration_head") != producer.get("schema")
            or observed.get("blocking_codes") != []
            or observed.get("execution_locked") is not True
            or observed.get("external_requests") != 0
        ):
            _reject("PROOF_INVALID")
        return None
    if "monitor_synthesis_successor" in evidence or "monitor_sealed_exit" in evidence:
        _reject("PROOF_INVALID")
    if evidence["version"] == 4:
        target = evidence.get("recovery_target")
        capture = evidence.get("capture", {})
        producer = capture.get("producer", {})
        observed = evidence.get("observed_readiness", {})
        fields = {
            "schema",
            "revision",
            "policy",
            "config_hash",
            "scope_hash",
            "old_model_id",
            "new_model_id",
            "old_model_hash",
            "new_model_hash",
            "old_price_hash",
            "new_price_hash",
        }
        if (
            not isinstance(target, dict)
            or set(target) != fields
            or target.get("policy") != "same_schema_price_renewal_v1"
            or target.get("schema") != producer.get("schema")
            or target.get("revision") != capture.get("reconciliation_revision")
            or not isinstance(target.get("revision"), str)
            or re.fullmatch(r"[0-9a-f]{40}", target["revision"]) is None
            or "pending_attempt" in producer
            or target.get("old_model_id") == target.get("new_model_id")
            or target.get("config_hash") == producer.get("config_hash")
            or any(
                not isinstance(target.get(k), str)
                or re.fullmatch(r"[0-9a-f]{64}", target[k]) is None
                for k in fields
                if k.endswith("hash")
            )
            or observed.get("migration_head") != target["schema"]
            or observed.get("scope_hash") != target["scope_hash"]
            or observed.get("status") != "ready"
            or observed.get("blocking_codes") != []
            or observed.get("execution_locked") is not True
            or observed.get("external_requests") != 0
        ):
            _reject("PROOF_INVALID")
        try:
            for k in ("old_model_id", "new_model_id"):
                if str(UUID(target[k])) != target[k]:
                    _reject("PROOF_INVALID")
        except (ValueError, TypeError, KeyError):
            _reject("PROOF_INVALID")
        if (
            evidence.get("source_environment_file")
            != f"recovery-source-env-{producer.get('active_attempt', {}).get('id')}.env"
        ):
            _reject("PROOF_INVALID")
        return target
    if evidence["version"] == 1:
        if "recovery_target" in evidence:
            _reject("PROOF_INVALID")
        return None
    capture = evidence.get("capture", {})
    target = evidence.get("recovery_target")
    observed = evidence.get("observed_readiness", {})
    if (
        not isinstance(capture, dict)
        or not isinstance(capture.get("producer"), dict)
        or not isinstance(observed, dict)
    ):
        _reject("PROOF_INVALID")
    revision = capture.get("reconciliation_revision")
    pending = evidence["version"] == 3
    if pending and (
        evidence.get("kind") != "pending_consumer_exit"
        or evidence.get("parent_health_observed") is not False
        or not isinstance(capture["producer"].get("pending_attempt"), dict)
    ):
        _reject("PROOF_INVALID")
    source_schema = capture["producer"].get("schema")
    target_schema = target.get("schema") if isinstance(target, dict) else None
    if not isinstance(source_schema, str) or not isinstance(target_schema, str):
        _reject("PROOF_INVALID")
    policy = (
        _PENDING_POLICIES.get(source_schema)
        if pending and source_schema == target_schema
        else _CROSS_SCHEMA_POLICIES.get((source_schema, target_schema))
        if not pending
        else None
    )
    expected = {"schema": target_schema, "revision": revision, "policy": policy}
    if policy in _SCOPE_BOUND_POLICIES:
        config_hash = capture["producer"].get("config_hash")
        scope_hash = observed.get("scope_hash")
        if any(
            not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None
            for value in (config_hash, scope_hash)
        ):
            _reject("PROOF_INVALID")
        expected.update(config_hash=config_hash, scope_hash=scope_hash)
    if (
        policy is None
        or not isinstance(revision, str)
        or re.fullmatch(r"[0-9a-f]{40}", revision) is None
        or target != expected
        or observed.get("migration_head") != target_schema
        or observed.get("status") != "ready"
        or observed.get("blocking_codes") != []
        or observed.get("execution_locked") is not True
        or observed.get("external_requests") != 0
    ):
        _reject("PROOF_INVALID")
    return target


def _bound_proof(root, state):
    pointer = state.get("exit_reconciliation")
    if not isinstance(pointer, dict):
        _reject("PROOF_INVALID")
    evidence, digest = _read(_proof_path(root, pointer["attempt_id"]))
    if digest != pointer.get("evidence_sha256"):
        _reject("PROOF_INVALID")
    _target(evidence)
    return evidence


def _check_schema_binding(evidence, state, pointer):
    target = _target(evidence)
    binding = pointer.get("target_binding")
    if target is None or binding is None:
        if binding is not None or state.get("schema") != evidence["capture"]["producer"]["schema"]:
            _reject("BINDING_CHANGED")
        return
    # Only explicit enable records this transition, after current readiness.
    # A later maintenance toggle revokes execution, not this historical witness.
    generation = pointer.get("enable_generation")
    try:
        canonical_generation = isinstance(generation, str) and str(UUID(generation)) == generation
    except ValueError:
        canonical_generation = False
    if (
        not canonical_generation
        or binding
        != {
            "schema": target["schema"],
            "revision": target["revision"],
            "generation": generation,
            **({"config_hash": target["config_hash"]} if "config_hash" in target else {}),
        }
        or state.get("schema") != target["schema"]
        or state.get("revision") != target["revision"]
        or ("config_hash" in target and state.get("config_hash") != target["config_hash"])
    ):
        _reject("BINDING_CHANGED")


def validate_target_readiness(service, root, state, checked):
    proof = _bound_proof(root, state)
    target = _target(proof)
    expected = state["schema"] if target is None else target["schema"]
    original_mode = proof.get("observed_readiness", {}).get("status", "ready")
    if checked.get("status") != original_mode or checked.get("migration_head") != expected:
        _reject("BUSINESS_BLOCKED")
    if original_mode == "monitor_only" and (
        checked.get("paid_dispatch_ready") is not False or target is not None
    ):
        _reject("BUSINESS_BLOCKED")
    if proof["version"] in _MONITOR_VERSIONS and (
        checked.get("monitor_only_origin") != proof["monitor_only_origin"]
        or checked.get("scope_hash") != proof["observed_readiness"].get("scope_hash")
    ):
        _reject("BINDING_CHANGED")
    if target is not None and service._checkout_revision(root) != target["revision"]:
        _reject("BINDING_CHANGED")
    if target is not None and "config_hash" in target:
        if (
            hashlib.sha256(Path(state["env_file"]).read_bytes()).hexdigest()
            != target["config_hash"]
            or checked.get("scope_hash") != target["scope_hash"]
        ):
            _reject("BINDING_CHANGED")


def bind_enabled_target(root, state):
    target = _target(_bound_proof(root, state))
    if target is None:
        return
    pointer = state["exit_reconciliation"]
    if (
        state.get("schema") != target["schema"]
        or state.get("revision") != target["revision"]
        or pointer.get("enable_generation") != state["generation"]
    ):
        _reject("BINDING_CHANGED")
    pointer["target_binding"] = {
        "schema": target["schema"],
        "revision": target["revision"],
        "generation": state["generation"],
        **({"config_hash": target["config_hash"]} if "config_hash" in target else {}),
    }


def _read(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_nlink != 1
            or info.st_size > 2_000_000
        ):
            _reject("PROOF_INVALID")
        raw = stream.read()
    value = json.loads(raw)
    if not isinstance(value, dict):
        _reject("PROOF_INVALID")
    return value, hashlib.sha256(raw).hexdigest()


def _producer(service, recovery, root, env_file, project, state):
    pointer = state.get("exit_reconciliation") if state else None
    if isinstance(pointer, dict):
        evidence = _bound_proof(root, state)
        if evidence["version"] == 4:
            _validate_original(root, state, pointer)
            producer = evidence["capture"]["producer"]
            current = recovery.binding(service, root, env_file, project)
            target = _target(evidence)
            if any(
                producer.get(k) != current[k] for k in ("root", "env_file", "project")
            ) or current["config_hash"] not in (
                {target["config_hash"]}
                if pointer.get("target_binding") is not None
                else {producer["config_hash"], target["config_hash"]}
            ):
                _reject("BINDING_CHANGED")
            if state.get("attempt") is not None or state.get("unconfirmed_exit") is not None:
                _reject("STATE_INVALID")
            if (
                state["boot"] != recovery.boot_id()
                or recovery.process(producer["instance"]["pid"]) is not None
            ):
                _reject("PROCESS_PRESENT")
            return producer
        if evidence["version"] == 3:
            _validate_original(root, state, pointer)
            producer = evidence["capture"]["producer"]
            current = recovery.binding(service, root, env_file, project)
            if any(
                producer.get(k) != current[k]
                for k in ("root", "env_file", "project", "config_hash")
            ):
                _reject("BINDING_CHANGED")
            if state.get("attempt") is not None or state.get("unconfirmed_exit") is not None:
                _reject("STATE_INVALID")
            receipt = producer["pending_receipt"]
            if state["boot"] != recovery.boot_id() or any(
                recovery.process(pid) is not None
                for pid in (receipt["pid"], state["instance"]["pid"])
            ):
                _reject("PROCESS_PRESENT")
            return producer
    if (
        state is None
        or state.get("attempt") is not None
        or state.get("unconfirmed_exit") is not None
    ):
        _reject("STATE_INVALID")
    current = recovery.binding(service, root, env_file, project)
    if any(state.get(k) != current[k] for k in ("root", "env_file", "project", "config_hash")):
        _reject("BINDING_CHANGED")
    attempt = state.get("active_attempt")
    owner = state.get("instance")
    if (
        not isinstance(attempt, dict)
        or not isinstance(owner, dict)
        or state.get("boot") != recovery.boot_id()
        or attempt.get("boot") != state["boot"]
    ):
        _reject("STATE_INVALID")
    receipt_path = root / ".secrets/nexus-agent-paper" / f"recovery-activation-{attempt['id']}.json"
    receipt, receipt_hash = _read(receipt_path)
    if (
        recovery.activation_receipt(root, state, attempt) != receipt
        or receipt.get("phase") not in {"activated", "exited"}
        or (receipt.get("phase"), receipt.get("reason"))
        not in {("activated", "READY"), ("exited", "unclassified")}
        or receipt.get("pid") != owner.get("pid")
        or receipt.get("process_started") != owner.get("started")
        or receipt.get("revision") != attempt.get("revision")
    ):
        _reject("BINDING_CHANGED")
    if recovery.process(owner["pid"]) is not None:
        _reject("PROCESS_PRESENT")
    return {
        "root": str(root),
        "env_file": str(env_file),
        "project": project,
        "config_hash": state["config_hash"],
        "schema": state["schema"],
        "boot": state["boot"],
        "instance": owner,
        "active_attempt": attempt,
        "receipt_sha256": receipt_hash,
    }


def capture_exit(service, recovery, root, env_file, project):
    service._private_directory(root)
    state = recovery.read(root)
    if state is None or state.get("desired") not in {"disabled", "maintenance"}:
        _reject("MAINTENANCE_REQUIRED")
    if state.get("attempt") is not None:
        return _capture_pending_exit(service, recovery, root, env_file, project, state)
    producer = _producer(service, recovery, root, env_file, project, state)
    if state.get("exit_reconciliation") is not None:
        evidence = _bound_proof(root, state)
        target = _target(evidence)
        if target is not None:
            _validate_original(root, state, state["exit_reconciliation"])
            if service._checkout_revision(root) != target["revision"]:
                _reject("BINDING_CHANGED")
            producer["schema"] = evidence["capture"]["producer"]["schema"]
    status, exit_code = service._launchctl_inspection("launchctl", root, env_file, project)
    if status != "inactive" or type(exit_code) is not int or exit_code in {0, 75}:
        _reject("STATE_INVALID")
    return {
        "producer": producer,
        "exit_code": exit_code,
        "reconciliation_revision": service._checkout_revision(root),
    }


def monitor_replacement_exited_at(root, capture, *, research_exit=False):
    producer = capture["producer"]
    attempt = producer["active_attempt"]
    path = root / ".secrets/nexus-agent-paper" / f"recovery-activation-{UUID(attempt['id'])}.json"
    first = path.lstat()
    receipt, digest = _read(path)
    if (
        attempt.get("runtime_mode") != ("research_only" if research_exit else "monitor_only")
        or (
            research_exit
            and (
                capture.get("exit_code") != 1
                or not re.fullmatch(r"[0-9a-f]{64}", str(attempt.get("clean_monitor_seal")))
            )
        )
        or receipt.get("phase") != "exited"
        or receipt.get("reason") != "unclassified"
        or digest != producer["receipt_sha256"]
        or _stable_stat(path.lstat()) != _stable_stat(first)
    ):
        _reject("BINDING_CHANGED")
    return first.st_mtime


def _proof_path(root, attempt_id):
    if str(UUID(attempt_id)) != attempt_id:
        _reject("PROOF_INVALID")
    return root / ".secrets/nexus-agent-paper" / f"recovery-reconciliation-{attempt_id}.json"


def _sync(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _publish(path, value):
    raw = (json.dumps(value, sort_keys=True) + "\n").encode()
    with NamedTemporaryFile(dir=path.parent, prefix="reconciliation.", delete=False) as stream:
        temporary = Path(stream.name)
        os.fchmod(stream.fileno(), 0o600)
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    try:
        # Exclusive link publishes the complete file and cannot replace old evidence.
        os.link(temporary, path, follow_symlinks=False)
    finally:
        temporary.unlink(missing_ok=True)
    _sync(path.parent)


def _check_published_evidence(evidence, capture):
    historical = evidence.get("capture", {})
    target = _target(evidence)
    if (
        historical.get("producer") != capture["producer"]
        or historical.get("exit_code") != capture["exit_code"]
        or target is not None
        and target["revision"] != capture["reconciliation_revision"]
        or evidence.get("historical_effects") != "not_determined"
        or evidence.get("business_disposition") != "unchanged"
        or evidence.get("execution_locked") is not True
        or evidence.get("replay_authorized") is not False
    ):
        _reject("PROOF_INVALID")


def _stable_stat(info):
    return tuple(
        getattr(info, key)
        for key in (
            "st_dev",
            "st_ino",
            "st_mode",
            "st_uid",
            "st_gid",
            "st_nlink",
            "st_size",
            "st_mtime_ns",
            "st_ctime_ns",
        )
    )


def _matching_pointer(state, attempt_id, digest):
    expected = {"attempt_id": attempt_id, "evidence_sha256": digest, "consumed_by": None}
    previous = state.get("exit_reconciliation")
    if previous is not None and (
        not isinstance(previous, dict)
        or any(previous.get(key) != value for key, value in expected.items())
    ):
        _reject("PROOF_INVALID")
    return expected if previous is None else previous


def _read_publication(target, capture, *, repair):
    """Only complete this publisher's exact interrupted link; general reads stay strict."""
    info = target.lstat()
    if info.st_nlink == 1:
        evidence, digest = _read(target)
        _check_published_evidence(evidence, capture)
        return evidence, digest
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) != 0o600
        or info.st_nlink != 2
        or info.st_size > 2_000_000
    ):
        _reject("PROOF_INVALID")
    identity = (info.st_dev, info.st_ino)
    matching = [
        candidate
        for candidate in target.parent.glob("reconciliation.*")
        if (candidate.lstat().st_dev, candidate.lstat().st_ino) == identity
    ]
    if len(matching) != 1:
        _reject("PROOF_INVALID")
    temporary = matching[0]
    with os.fdopen(os.open(target, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
        opened = os.fstat(stream.fileno())
        if _stable_stat(opened) != _stable_stat(info):
            _reject("PROOF_INVALID")
        raw = stream.read()
        evidence = json.loads(raw)
        if not isinstance(evidence, dict):
            _reject("PROOF_INVALID")
        _check_published_evidence(evidence, capture)
        # No other hardlink is accepted, nor an unrelated temporary filename/inode.
        current = temporary.lstat()
        if (
            (current.st_dev, current.st_ino) != identity
            or not stat.S_ISREG(current.st_mode)
            or current.st_nlink != 2
            or current.st_uid != os.getuid()
            or stat.S_IMODE(current.st_mode) != 0o600
            or _stable_stat(target.lstat()) != _stable_stat(opened)
        ):
            _reject("PROOF_INVALID")
        if repair:
            temporary.unlink()
            os.fsync(stream.fileno())
            _sync(target.parent)
    if repair:
        return _read(target)
    return evidence, hashlib.sha256(raw).hexdigest()


def publish_exit(
    service,
    recovery,
    root,
    env_file,
    project,
    *,
    capture,
    readiness,
    check_only,
    price_target=None,
    source_environment=None,
    monitor_only_origin=None,
    monitor_research_exit_at=None,
    monitor_synthesis_successor=None,
    monitor_sealed_exit=None,
):
    monitor_only = readiness.get("status") == "monitor_only"
    if (
        (
            readiness.get("status") != "ready"
            and not (monitor_only and readiness.get("paid_dispatch_ready") is False)
        )
        or readiness.get("blocking_codes") != []
        or readiness.get("execution_locked") is not True
        or readiness.get("external_requests") != 0
    ):
        _reject("BUSINESS_BLOCKED")
    if monitor_only and (
        "pending_attempt" in capture["producer"]
        or price_target is not None
        or capture["producer"]["schema"] != readiness.get("migration_head")
    ):
        _reject("BUSINESS_BLOCKED")
    if monitor_only_origin is not None and not monitor_only:
        _reject("BUSINESS_BLOCKED")
    if monitor_research_exit_at is not None and (
        monitor_only_origin is None
        or monitor_replacement_exited_at(root, capture, research_exit=True)
        != monitor_research_exit_at
    ):
        _reject("BINDING_CHANGED")
    if monitor_synthesis_successor is not None and (
        monitor_only_origin is None
        or monitor_research_exit_at is not None
        or not _valid_monitor_successor(monitor_synthesis_successor)
        or monitor_replacement_exited_at(root, capture) != monitor_synthesis_successor["exit_at"]
        or monitor_synthesis_successor
        != synthesis_successor(
            root,
            recovery.read(root),
            capture["producer"]["active_attempt"],
            monitor_synthesis_successor["exit_at"],
        )[0]
    ):
        _reject("BINDING_CHANGED")
    if monitor_sealed_exit is not None and (
        not isinstance(monitor_sealed_exit, dict)
        or monitor_only_origin is None
        or monitor_research_exit_at is not None
        or monitor_synthesis_successor is not None
        or (
            not _valid_monitor_sealed_exit(monitor_sealed_exit, capture)
            if "parent_digest" not in monitor_sealed_exit
            else not _valid_sealed_exit_successor(monitor_sealed_exit, capture)
            or monitor_sealed_exit
            != sealed_exit_successor(
                root,
                recovery.read(root),
                capture["producer"]["active_attempt"],
                monitor_sealed_exit["exit_at"],
            )
        )
        or monitor_replacement_exited_at(root, capture) != monitor_sealed_exit["exit_at"]
    ):
        _reject("BINDING_CHANGED")
    if "pending_attempt" in capture["producer"]:
        if price_target is not None:
            _reject("STATE_INVALID")
        return _publish_pending_exit(
            service,
            recovery,
            root,
            env_file,
            project,
            capture=capture,
            readiness=readiness,
            check_only=check_only,
        )
    source_schema, current_schema = capture["producer"]["schema"], readiness.get("migration_head")
    if not isinstance(source_schema, str) or not isinstance(current_schema, str):
        _reject("SCHEMA_MISMATCH")
    recovery_target = price_target
    if price_target is not None and (source_schema != current_schema or source_environment is None):
        _reject("SCHEMA_MISMATCH")
    if source_schema != current_schema:
        policy = _CROSS_SCHEMA_POLICIES.get((source_schema, current_schema))
        if policy is None:
            _reject("SCHEMA_MISMATCH")
        recovery_target = {
            "schema": current_schema,
            "revision": capture["reconciliation_revision"],
            "policy": policy,
        }
        if policy in _SCOPE_BOUND_POLICIES:
            recovery_target.update(
                config_hash=capture["producer"]["config_hash"],
                scope_hash=readiness.get("scope_hash"),
            )
    if capture_exit(service, recovery, root, env_file, project) != capture:
        _reject("BINDING_CHANGED")
    attempt_id = capture["producer"]["active_attempt"]["id"]
    target = _proof_path(root, attempt_id)
    if price_target is not None:
        _target(
            {
                "version": 4,
                "capture": capture,
                "observed_readiness": readiness,
                "recovery_target": price_target,
                "source_environment_file": _source_environment_path(root, attempt_id).name,
                "historical_effects": "not_determined",
                "business_disposition": "unchanged",
                "execution_locked": True,
                "replay_authorized": False,
            }
        )
    result = {
        "status": "eligible_at_check",
        "check_only": check_only,
        "current_eligible": True,
        "execution_locked": True,
        "external_requests": 0,
        "blocking_codes": [],
    }
    existing = target.exists() or target.is_symlink()
    state = recovery.read(root)
    if state.get("exit_reconciliation") is not None and not existing:
        _reject("PROOF_INVALID")
    if existing:
        evidence, digest = _read_publication(target, capture, repair=False)
        if (
            _target(evidence) != recovery_target
            or evidence.get("monitor_only_origin") != monitor_only_origin
            or evidence.get("monitor_research_exit_at") != monitor_research_exit_at
            or evidence.get("monitor_synthesis_successor") != monitor_synthesis_successor
            or evidence.get("monitor_sealed_exit") != monitor_sealed_exit
        ):
            _reject("SCHEMA_MISMATCH")
        _matching_pointer(state, attempt_id, digest)
    if price_target is not None:
        if (
            type(source_environment) is not bytes
            or not 0 < len(source_environment) <= 1024 * 1024
            or hashlib.sha256(source_environment).hexdigest() != capture["producer"]["config_hash"]
        ):
            _reject("BINDING_CHANGED")
        snapshot_path = _source_environment_path(root, attempt_id)
        if check_only and (snapshot_path.exists() or snapshot_path.is_symlink()):
            _read_source_environment(root, attempt_id, capture["producer"]["config_hash"])
        if not check_only:
            _preserve_source_environment(root, attempt_id, source_environment)
    if check_only:
        return result
    if existing:
        _read_publication(target, capture, repair=True)
        # A previous interrupted publication is not trusted merely because it exists.
        _sync(target)
        _sync(target.parent)
    else:
        version = 4 if price_target is not None else 1 if recovery_target is None else 2
        if monitor_only_origin is not None:
            version = (
                (9 if "parent_digest" in monitor_sealed_exit else 8)
                if monitor_sealed_exit is not None
                else 7
                if monitor_synthesis_successor is not None
                else 6
                if monitor_research_exit_at is not None
                else 5
            )
        evidence = {
            "version": version,
            "capture": capture,
            "observed_readiness": readiness,
            "historical_effects": "not_determined",
            "business_disposition": "unchanged",
            "execution_locked": True,
            "replay_authorized": False,
        }
        if price_target is not None:
            evidence["source_environment_file"] = _source_environment_path(root, attempt_id).name
        if recovery_target is not None:
            evidence["recovery_target"] = recovery_target
        if monitor_only_origin is not None:
            evidence["monitor_only_origin"] = monitor_only_origin
        if monitor_research_exit_at is not None:
            evidence["monitor_research_exit_at"] = monitor_research_exit_at
        if monitor_synthesis_successor is not None:
            evidence["monitor_synthesis_successor"] = monitor_synthesis_successor
        if monitor_sealed_exit is not None:
            evidence["monitor_sealed_exit"] = monitor_sealed_exit
        _target(evidence)
        _publish(target, evidence)
        _, digest = _read(target)
    if capture_exit(service, recovery, root, env_file, project) != capture:
        _reject("BINDING_CHANGED")
    state = recovery.read(root)
    if monitor_sealed_exit is not None and "parent_digest" in monitor_sealed_exit:
        if monitor_sealed_exit != sealed_exit_successor(
            root, state, capture["producer"]["active_attempt"], monitor_sealed_exit["exit_at"]
        ):
            _reject("BINDING_CHANGED")
    pointer = _matching_pointer(state, attempt_id, digest)
    state["exit_reconciliation"] = pointer
    recovery.write(root, state)
    _sync(recovery.path(root).parent)
    return {
        **result,
        "status": "already_reconciled" if existing else "reconciled",
        "proof_id": attempt_id,
        "proof_hash": digest,
    }


def qualified_exit(
    service,
    recovery,
    root,
    env_file,
    project,
    state,
    status,
    exit_code,
    *,
    require_enable=False,
    allow_retirement_pending=False,
):
    pointer = state.get("exit_reconciliation")
    if pointer is None:
        return False
    if not isinstance(pointer, dict):
        _reject("PROOF_INVALID")
    evidence, digest = _read(_proof_path(root, pointer["attempt_id"]))
    if digest != pointer.get("evidence_sha256"):
        _reject("PROOF_INVALID")
    target = _target(evidence)
    if pointer.get("consumed_by") is not None:
        return False
    _validate_original(root, state, pointer)
    _validate_sealed_exit_successor(root, state, evidence)
    if evidence["version"] in _MONITOR_VERSIONS and (
        service._checkout_revision(root) != evidence["capture"]["reconciliation_revision"]
    ):
        _reject("BINDING_CHANGED")
    if target is not None and service._checkout_revision(root) != target["revision"]:
        _reject("BINDING_CHANGED")
    capture = evidence.get("capture", {})
    producer = _producer(service, recovery, root, env_file, project, state)
    if target is not None:
        # _validate_original requires the explicit management-transition witness;
        # retain the old schema solely for comparison with the frozen source.
        producer["schema"] = capture["producer"]["schema"]
    if (
        capture.get("producer") != producer
        or pointer["attempt_id"] != producer.get("pending_attempt", state["active_attempt"])["id"]
        or evidence.get("historical_effects") != "not_determined"
        or evidence.get("business_disposition") != "unchanged"
        or evidence.get("execution_locked") is not True
        or evidence.get("replay_authorized") is not False
    ):
        _reject("PROOF_INVALID")
    if require_enable and pointer.get("enable_generation") != state["generation"]:
        return False
    if status == "stopped":
        valid = pointer.get("registration_retired") is True or (
            allow_retirement_pending and pointer.get("retirement_requested") is True
        )
    else:
        valid = status == "inactive" and exit_code == capture.get("exit_code")
    if not valid or capture.get("exit_code") in {None, 0, 75}:
        _reject("STATE_INVALID")
    return True


def authorize_retirement(service, recovery, root, env_file, project, status, exit_code):
    state = recovery.read(root)
    if not qualified_exit(
        service,
        recovery,
        root,
        env_file,
        project,
        state,
        status,
        exit_code,
        allow_retirement_pending=True,
    ):
        return False
    checked = recovery.engine_check(service, root, env_file, "--service-recovery-check")
    validate_target_readiness(service, root, state, checked)
    again, observed = service._launchctl_inspection("launchctl", root, env_file, project)
    if (again, observed) != (status, exit_code):
        _reject("BINDING_CHANGED")
    if recovery.read(root) != state:
        _reject("BINDING_CHANGED")
    if not qualified_exit(
        service,
        recovery,
        root,
        env_file,
        project,
        state,
        status,
        exit_code,
        allow_retirement_pending=True,
    ):
        _reject("BINDING_CHANGED")
    state["exit_reconciliation"]["retirement_requested"] = True
    recovery.write(root, state)
    _sync(recovery.path(root).parent)
    return True


def confirm_retirement(service, recovery, root, env_file, project):
    state = recovery.read(root)
    status, exit_code = service._launchctl_inspection("launchctl", root, env_file, project)
    if status != "stopped" or not qualified_exit(
        service,
        recovery,
        root,
        env_file,
        project,
        state,
        status,
        exit_code,
        allow_retirement_pending=True,
    ):
        _reject("STATE_INVALID")
    state["exit_reconciliation"]["registration_retired"] = True
    recovery.write(root, state)
    _sync(recovery.path(root).parent)


def _validate_consumption_binding(root, state, attempt):
    """Historical binding only; never grants current execution authority."""
    expected = attempt.get("exit_reconciliation_sha256")
    pointer = state.get("exit_reconciliation")
    if expected is None:
        if pointer is not None and (
            not isinstance(pointer, dict) or pointer.get("consumed_by") is not None
        ):
            _reject("PROOF_INVALID")
        return
    if (
        not isinstance(pointer, dict)
        or pointer.get("evidence_sha256") != expected
        or pointer.get("consumed_by") != attempt.get("id")
        or pointer.get("enable_generation") != attempt.get("generation")
    ):
        _reject("PROOF_INVALID")
    if attempt.get("old_instance") != state.get("instance"):
        _reject("BINDING_CHANGED")
    evidence = _validate_original(root, state, pointer)
    if evidence["version"] in _MONITOR_VERSIONS and attempt.get("runtime_mode") != "monitor_only":
        _reject("BINDING_CHANGED")
    if evidence["version"] in {6, 7, 8, 9} and (
        attempt.get("revision") != evidence["capture"]["reconciliation_revision"]
    ):
        _reject("BINDING_CHANGED")
    target = _target(evidence)
    if target is not None and (
        attempt.get("revision") != target["revision"] or pointer.get("target_binding") is None
    ):
        _reject("BINDING_CHANGED")
    return target


def monitor_replacement_origin(root, state, revision, *, attempt=None):
    """Return evidence only from the exact same-schema restricted proof."""
    pointer = state.get("exit_reconciliation")
    if pointer is None:
        return None
    evidence = _bound_proof(root, state)
    if evidence["version"] not in _MONITOR_VERSIONS:
        return None
    if attempt is None:
        _validate_original(root, state, pointer)
        if pointer.get("consumed_by") is not None:
            _reject("BINDING_CHANGED")
    else:
        _validate_consumption_binding(root, state, attempt)
    capture = evidence["capture"]
    if capture.get("reconciliation_revision") != revision:
        _reject("BINDING_CHANGED")
    origin = capture["producer"]["active_attempt"], evidence["monitor_only_origin"]
    if evidence["version"] == 6:
        return (*origin, evidence["monitor_research_exit_at"])
    if evidence["version"] == 7:
        successor = evidence["monitor_synthesis_successor"]
        actual, ancestry = synthesis_successor(root, state, origin[0], successor["exit_at"])
        if actual != successor:
            _reject("BINDING_CHANGED")
        return (*origin, successor["exit_at"], ancestry)
    if evidence["version"] in {8, 9}:
        sealed_exit = evidence["monitor_sealed_exit"]
        bound = (*origin, sealed_exit["exit_at"], sealed_exit["seal"], True)
        if evidence["version"] == 9:
            _validate_sealed_exit_successor(root, state, evidence)
            return (*bound, sealed_exit)
        return bound
    return origin


def validate_pending_activation(root, state, attempt):
    """Recheck original evidence and actual code after the child's lifetime lock."""
    target = _validate_consumption_binding(root, state, attempt)
    if target is not None:
        # The child's environment can still contain the old release revision
        # after a checkout changes. Recheck actual code after its lifetime lock.
        try:
            current = subprocess.run(
                ["git", "-C", str(root), "rev-parse", "--verify", "HEAD"],
                check=False,
                capture_output=True,
                text=True,
                timeout=5,
            )
        except (OSError, subprocess.SubprocessError):
            _reject("BINDING_CHANGED")
        if current.returncode != 0 or current.stdout.strip() != target["revision"]:
            _reject("BINDING_CHANGED")


def validate_activation_scope(root, state, attempt, scope_hash, checked=None):
    """Current execution only; historical receipt/retirement readers stay unchanged."""
    target = _validate_consumption_binding(root, state, attempt)
    if target is None or target.get("policy") not in _SCOPE_BOUND_POLICIES:
        return
    if scope_hash != target["scope_hash"]:
        _reject("BINDING_CHANGED")
    if checked is not None and (
        checked.get("scope_hash") != target["scope_hash"]
        or checked.get("migration_head") != target["schema"]
        or checked.get("status") != "ready"
        or checked.get("blocking_codes") != []
        or checked.get("execution_locked") is not True
        or checked.get("external_requests") != 0
    ):
        _reject("BINDING_CHANGED")


def _archived_monitor_proof(root, state, attempt, current_boot):
    """Confirm a successful consumer and read the immutable evidence it consumed."""
    if attempt.get("runtime_mode") != "monitor_only":
        return None
    digest = attempt.get("exit_reconciliation_sha256")
    if digest is None:
        return None
    archives = [
        item
        for item in state.get("exit_reconciliation_history", [])
        if item.get("consumed_by") == attempt.get("id")
    ]
    if len(archives) != 1:
        _reject("PROOF_INVALID")
    pointer = archives[0]
    evidence, observed_digest = _read(_proof_path(root, pointer["attempt_id"]))
    if observed_digest != digest or pointer.get("evidence_sha256") != digest:
        _reject("BINDING_CHANGED")
    target = _target(evidence)
    if evidence["version"] not in {6, 7, 8, 9}:
        return None
    capture = evidence["capture"]
    producer = capture["producer"]
    original = producer["active_attempt"]
    original_instance = attempt.get("old_instance")
    seal = original.get("clean_monitor_seal")
    if (
        state.get("active_attempt") != attempt
        or state.get("boot") != current_boot
        or attempt.get("boot") != current_boot
        or original.get("boot") != current_boot
        or pointer.get("archive_reason") != "SUCCESSOR_ACTIVATED"
        or pointer.get("consumer_attempt") != attempt
        or pointer.get("confirmed_instance") != state.get("instance")
        or pointer.get("enable_generation") != attempt.get("generation")
        or state.get("attempts", []).count(attempt) != 1
        or state.get("attempts", []).count(original) != 1
        or original_instance != producer.get("instance")
        or original.get("id") != pointer.get("attempt_id")
        or original.get("runtime_mode")
        != ("research_only" if evidence["version"] == 6 else "monitor_only")
        or attempt.get("revision") != capture.get("reconciliation_revision")
        or evidence["version"] == 6
        and (not isinstance(seal, str) or re.fullmatch(r"[0-9a-f]{64}", seal) is None)
    ):
        _reject("BINDING_CHANGED")
    # Validate the immutable producer receipt against the original instance.
    # The live management state and archived consumer remain unchanged.
    original_state = {**state, "active_attempt": original, "instance": original_instance}
    # Only these consumed archives retain their producer schema across upgrades.
    # Current readiness and all activation checks still use the current schema.
    if target is None and (producer.get("schema"), state.get("schema")) in (
        ("0154_sec_daily_filing_transport", "0155_sec_manual_unknown_hold"),
        ("0154_sec_daily_filing_transport", "0156_bark_standing_permits"),
        ("0155_sec_manual_unknown_hold", "0156_bark_standing_permits"),
        ("0154_sec_daily_filing_transport", "0158_astra_budget"),
        ("0155_sec_manual_unknown_hold", "0158_astra_budget"),
        ("0156_bark_standing_permits", "0158_astra_budget"),
        ("0158_astra_budget", "0159_pricing_context"),
    ):
        original_state["schema"] = producer["schema"]
    _validate_original(root, original_state, pointer)
    return evidence, observed_digest


def archived_v6_monitor_seal(root, state, attempt, current_boot):
    """Read the original seal behind a cleanly stopped direct v6 monitor successor."""
    archived = _archived_monitor_proof(root, state, attempt, current_boot)
    if archived is None or archived[0]["version"] != 6:
        return None
    return archived[0]["capture"]["producer"]["active_attempt"]["clean_monitor_seal"]


def archived_sealed_exit_monitor_seal(root, state, attempt, current_boot):
    """Carry a consumed seal through a later, independently proven clean stop."""
    archived = _archived_monitor_proof(root, state, attempt, current_boot)
    if archived is None or archived[0]["version"] not in {8, 9}:
        return None
    if archived[0]["version"] == 8:
        _verify_monitor_activation_instance(root, attempt, state.get("instance"), clean_stop=True)
        return archived[0]["monitor_sealed_exit"]["seal"]
    lineage = _sealed_exit_lineage(root, state, attempt, clean_stop=True)
    if lineage is None:
        _reject("BINDING_CHANGED")
    return lineage["seal"]


def sealed_exit_successor(root, state, attempt, exit_at):
    lineage = _sealed_exit_lineage(root, state, attempt, newest_exit=exit_at)
    return {**lineage, "exit_at": exit_at} if lineage is not None else None


def _validate_sealed_exit_successor(root, state, evidence):
    if evidence["version"] != 9:
        return
    expected = evidence["monitor_sealed_exit"]
    source = evidence["capture"]["producer"]["active_attempt"]
    if sealed_exit_successor(root, state, source, expected["exit_at"]) != expected:
        _reject("BINDING_CHANGED")


def _sealed_exit_lineage(root, state, attempt, *, newest_exit=None, clean_stop=False):
    """Follow successful consumption records back to the unchanged v8 root."""
    if state.get("active_attempt") != attempt:
        _reject("BINDING_CHANGED")
    cursor = state
    required_parent = None
    root_claim = None
    head = None
    seen = set()
    successes = {}
    for item in state.get("exit_reconciliation_history", []):
        if not isinstance(item, dict):
            _reject("PROOF_INVALID")
        if item.get("archive_reason") == "SUCCESSOR_ACTIVATED":
            predecessor = item.get("attempt_id")
            successes[predecessor] = None if predecessor in successes else item
    while True:
        consumer = cursor["active_attempt"]
        if consumer["id"] in seen:
            _reject("BINDING_CHANGED")
        seen.add(consumer["id"])
        archived = _archived_monitor_proof(root, cursor, consumer, state["boot"])
        if archived is None or archived[0]["version"] not in {8, 9}:
            if head is not None:
                _reject("BINDING_CHANGED")
            return None
        proof, digest = archived
        producer = proof["capture"]["producer"]
        original = producer["active_attempt"]
        parent = (original["id"], digest)
        sealed_exit = proof["monitor_sealed_exit"]
        consumed = successes.get(original["id"])
        consumed_at = consumed.get("archived_at") if consumed is not None else None
        if (
            type(consumed_at) not in {int, float}
            or not math.isfinite(consumed_at)
            or consumed["consumed_by"] != consumer["id"]
            or consumed["evidence_sha256"] != digest
            or sealed_exit["exit_at"] > consumed_at
            or (required_parent is not None and parent != required_parent)
            or (newest_exit is not None and consumed_at >= newest_exit)
        ):
            _reject("BINDING_CHANGED")
        _verify_monitor_activation_instance(
            root, consumer, cursor.get("instance"), clean_stop=clean_stop and head is None
        )
        if head is None:
            head = parent
        if proof["version"] == 8:
            actual_root = (consumer["id"], original["id"], digest, sealed_exit["seal"])
            if root_claim is not None and root_claim != actual_root:
                _reject("BINDING_CHANGED")
            return {
                "first_activation": actual_root[0],
                "root_attempt": actual_root[1],
                "root_digest": actual_root[2],
                "seal": actual_root[3],
                "parent_attempt": head[0],
                "parent_digest": head[1],
            }
        claimed_root = tuple(
            sealed_exit[key] for key in ("first_activation", "root_attempt", "root_digest", "seal")
        )
        if root_claim is not None and claimed_root != root_claim:
            _reject("BINDING_CHANGED")
        root_claim = claimed_root
        required_parent = (sealed_exit["parent_attempt"], sealed_exit["parent_digest"])
        newest_exit = sealed_exit["exit_at"]
        cursor = {**state, "active_attempt": original, "instance": producer["instance"]}


def _verify_monitor_activation_instance(root, attempt, instance, *, clean_stop=False):
    path = root / ".secrets/nexus-agent-paper" / f"recovery-activation-{UUID(attempt['id'])}.json"
    pending = path.with_suffix(".write-pending")
    if pending.exists() or pending.is_symlink():
        _reject("BINDING_CHANGED")
    receipt, _ = _read(path)
    outcome = (receipt.get("phase"), receipt.get("reason"))
    verified_outcomes = (
        {("activated", "READY"), ("exited", "stop_requested")}
        if clean_stop
        else {("activated", "READY"), ("exited", "unclassified")}
    )
    if (
        pending.exists()
        or pending.is_symlink()
        or receipt.get("version") != 1
        or outcome not in verified_outcomes
        or receipt.get("attempt_id") != attempt["id"]
        or any(receipt.get(key) != attempt.get(key) for key in ("boot", "generation", "revision"))
        or not isinstance(instance, dict)
        or type(receipt.get("pid")) is not int
        or receipt["pid"] <= 0
        or receipt["pid"] != instance.get("pid")
        or not receipt.get("process_started")
        or receipt["process_started"] != instance.get("started")
    ):
        _reject("BINDING_CHANGED")


def synthesis_successor(root, state, attempt, exit_at):
    """Read the predecessor's successful activation and its separately anchored v6 root."""
    if state["active_attempt"] != attempt:
        _reject("BINDING_CHANGED")
    ancestry = archived_synthesis_ancestry(root, state, attempt)
    if ancestry is None:
        return None, None
    _verify_monitor_activation_instance(root, attempt, state.get("instance"))
    return {
        "exit_at": exit_at,
        "first_activation": ancestry["first_activation"],
        "root_attempt": ancestry["root_attempt"]["id"],
        "root_digest": ancestry["root_digest"],
    }, ancestry


def archived_synthesis_ancestry(root, state, attempt):
    """Read historical ancestry only. The caller must independently verify its active instance."""
    archived = _archived_monitor_proof(root, state, attempt, state["boot"])
    if archived is None:
        return None
    parent, parent_digest = archived
    if parent["version"] in {8, 9}:
        return None
    if parent["version"] == 6:
        root_proof, root_digest = parent, parent_digest
        first_activation = attempt["id"]
    else:
        link = parent["monitor_synthesis_successor"]
        first_activation = link["first_activation"]
        if first_activation == attempt["id"]:
            _reject("BINDING_CHANGED")
        first = [
            item
            for item in state["exit_reconciliation_history"]
            if item.get("consumed_by") == first_activation
        ]
        if len(first) != 1 or not isinstance(first[0].get("consumer_attempt"), dict):
            _reject("BINDING_CHANGED")
        first_attempt = first[0]["consumer_attempt"]
        first_state = {
            **state,
            "active_attempt": first_attempt,
            "instance": first[0].get("confirmed_instance"),
        }
        first_archive = _archived_monitor_proof(root, first_state, first_attempt, state["boot"])
        if first_archive is None:
            _reject("BINDING_CHANGED")
        _verify_monitor_activation_instance(root, first_attempt, first_state["instance"])
        root_proof, root_digest = first_archive
        if (
            root_proof["version"] != 6
            or root_digest != link["root_digest"]
            or root_proof["capture"]["producer"]["active_attempt"]["id"] != link["root_attempt"]
        ):
            _reject("BINDING_CHANGED")
    original = root_proof["capture"]["producer"]["active_attempt"]
    return {
        "root_attempt": original,
        "root_digest": root_digest,
        "root_origin": root_proof["monitor_only_origin"],
        "root_exited_at": root_proof["monitor_research_exit_at"],
        "first_activation": first_activation,
        "parent_digest": parent_digest,
        "parent_origin": parent["monitor_only_origin"],
        "parent_source": parent["capture"]["producer"]["active_attempt"]["id"],
    }


def _validate_original(root, state, pointer):
    evidence, digest = _read(_proof_path(root, pointer["attempt_id"]))
    _check_schema_binding(evidence, state, pointer)
    if evidence["version"] == 3:
        _validate_pending_proof(root, state, pointer, evidence, digest)
        return evidence
    producer = evidence.get("capture", {}).get("producer", {})
    expected_config = producer.get("config_hash")
    if evidence["version"] == 4:
        _read_source_environment(root, pointer["attempt_id"], expected_config)
    if evidence["version"] == 4 and pointer.get("target_binding") is not None:
        expected_config = _target(evidence)["config_hash"]
    if state.get("config_hash") != expected_config:
        _reject("BINDING_CHANGED")
    if (
        digest != pointer.get("evidence_sha256")
        or producer.get("active_attempt") != state.get("active_attempt")
        or producer.get("instance") != state.get("instance")
        or any(producer.get(k) != state.get(k) for k in ("root", "env_file", "project", "boot"))
    ):
        _reject("BINDING_CHANGED")
    receipt_path = (
        root
        / ".secrets/nexus-agent-paper"
        / ("recovery-activation-" + pointer["attempt_id"] + ".json")
    )
    pending = receipt_path.with_suffix(".write-pending")
    if pending.exists() or pending.is_symlink():
        _reject("BINDING_CHANGED")
    _, receipt_hash = _read(receipt_path)
    if pending.exists() or pending.is_symlink() or receipt_hash != producer.get("receipt_sha256"):
        _reject("BINDING_CHANGED")
    if evidence["version"] == 6 and (
        monitor_replacement_exited_at(root, evidence["capture"], research_exit=True)
        != evidence["monitor_research_exit_at"]
    ):
        _reject("BINDING_CHANGED")
    if evidence["version"] == 7 and (
        monitor_replacement_exited_at(root, evidence["capture"])
        != evidence["monitor_synthesis_successor"]["exit_at"]
    ):
        _reject("BINDING_CHANGED")
    if evidence["version"] in {8, 9} and (
        monitor_replacement_exited_at(root, evidence["capture"])
        != evidence["monitor_sealed_exit"]["exit_at"]
    ):
        _reject("BINDING_CHANGED")
    return evidence


def _terminal_receipt(root, attempt):
    path = root / ".secrets/nexus-agent-paper" / f"recovery-activation-{attempt['id']}.json"
    pending = path.with_suffix(".write-pending")
    if pending.exists() or pending.is_symlink():
        _reject("BINDING_CHANGED")
    receipt, digest = _read(path)
    if (
        pending.exists()
        or pending.is_symlink()
        or receipt.get("version") != 1
        or any(
            receipt.get(k) != attempt.get(a)
            for k, a in (
                ("attempt_id", "id"),
                ("generation", "generation"),
                ("boot", "boot"),
                ("revision", "revision"),
            )
        )
        or receipt.get("phase") != "exited"
        or receipt.get("reason") != "unclassified"
        or type(receipt.get("pid")) is not int
        or receipt["pid"] <= 0
        or not isinstance(receipt.get("process_started"), str)
        or not receipt["process_started"]
    ):
        _reject("BINDING_CHANGED")
    return receipt, digest


def _capture_pending_exit(service, recovery, root, env_file, project, state):
    attempt = state["attempt"]
    current = recovery.binding(service, root, env_file, project)
    if (
        state.get("unconfirmed_exit") is not None
        or not isinstance(state.get("schema"), str)
        or state["schema"] not in _PENDING_POLICIES
        or state.get("boot") != recovery.boot_id()
        or not isinstance(attempt, dict)
        or state["attempts"].count(attempt) != 1
        or attempt.get("boot") != state["boot"]
        or attempt.get("revision") != state.get("revision")
        or not isinstance(state.get("active_attempt"), dict)
        or not isinstance(state.get("instance"), dict)
        or any(state.get(k) != current[k] for k in ("root", "env_file", "project", "config_hash"))
        or not isinstance(state.get("exit_reconciliation"), dict)
        or state["exit_reconciliation"].get("consumed_by") != attempt.get("id")
    ):
        _reject("STATE_INVALID")
    # Explicit terminal adjudication validates the OLD execution binding. It
    # cannot be used by parent/child activation in place of the HEAD check.
    _validate_consumption_binding(root, state, attempt)
    receipt, digest = _terminal_receipt(root, attempt)
    if recovery.activation_receipt(root, state, attempt) != receipt:
        _reject("BINDING_CHANGED")
    if any(recovery.process(pid) is not None for pid in (receipt["pid"], state["instance"]["pid"])):
        _reject("PROCESS_PRESENT")
    status, exit_code = service._launchctl_inspection("launchctl", root, env_file, project)
    if status != "inactive" or type(exit_code) is not int or exit_code in {0, 75}:
        _reject("STATE_INVALID")
    # Freeze only lifecycle provenance, not changing business/heartbeat tails.
    keys = (
        "root",
        "env_file",
        "project",
        "config_hash",
        "schema",
        "revision",
        "boot",
        "instance",
        "active_attempt",
        "attempt",
        "attempts",
        "exit_reconciliation",
        "exit_reconciliation_history",
        "attempt_resolutions",
    )
    source = {key: state[key] for key in keys if key in state}
    producer = {
        key: state[key]
        for key in (
            "root",
            "env_file",
            "project",
            "config_hash",
            "schema",
            "boot",
            "instance",
            "active_attempt",
        )
    }
    producer.update(
        pending_attempt=attempt,
        pending_receipt=receipt,
        pending_receipt_sha256=digest,
        prior_state=source,
        management_generation=state["generation"],
    )
    return {
        "producer": producer,
        "exit_code": exit_code,
        "reconciliation_revision": service._checkout_revision(root),
    }


def _validate_pending_proof(root, state, pointer, evidence, digest):
    producer = evidence["capture"]["producer"]
    attempt, source = producer["pending_attempt"], producer.get("prior_state")
    if (
        digest != pointer.get("evidence_sha256")
        or pointer.get("attempt_id") != attempt.get("id")
        or not isinstance(source, dict)
        or source.get("attempt") != attempt
        or source.get("schema") != producer.get("schema")
        or source.get("revision") != attempt.get("revision")
        or source.get("attempts", []).count(attempt) != 1
        or any(
            producer.get(k) != source.get(k) or producer.get(k) != state.get(k)
            for k in (
                "root",
                "env_file",
                "project",
                "config_hash",
                "boot",
                "instance",
                "active_attempt",
            )
        )
    ):
        _reject("BINDING_CHANGED")
    _validate_consumption_binding(root, source, attempt)
    receipt, receipt_hash = _terminal_receipt(root, attempt)
    if receipt != producer.get("pending_receipt") or receipt_hash != producer.get(
        "pending_receipt_sha256"
    ):
        _reject("BINDING_CHANGED")
    original = source["exit_reconciliation"]
    archived = [
        item
        for item in state.get("exit_reconciliation_history", [])
        if item.get("attempt_id") == original["attempt_id"]
        and item.get("consumed_by") == original.get("consumed_by")
    ]
    resolutions = [
        item
        for item in state.get("attempt_resolutions", [])
        if item.get("attempt_id") == attempt["id"]
    ]
    if (
        len(archived) != 1
        or any(archived[0].get(k) != v for k, v in original.items())
        or archived[0].get("archive_reason") != "PENDING_CONSUMER_EXIT_CONFIRMED"
        or archived[0].get("consumer_attempt") != attempt
        or len(resolutions) != 1
        or resolutions[0].get("code") != "PENDING_EXIT_RECONCILED"
        or resolutions[0].get("proof_hash") != digest
        or resolutions[0].get("proof_id") != attempt["id"]
        or state.get("attempts", []).count(attempt) != 1
    ):
        _reject("PROOF_INVALID")


def _publish_pending_exit(
    service, recovery, root, env_file, project, *, capture, readiness, check_only
):
    source_schema = capture["producer"].get("schema")
    if (
        not isinstance(source_schema, str)
        or source_schema not in _PENDING_POLICIES
        or readiness.get("migration_head") != source_schema
    ):
        _reject("SCHEMA_MISMATCH")
    if capture_exit(service, recovery, root, env_file, project) != capture:
        _reject("BINDING_CHANGED")
    attempt = capture["producer"]["pending_attempt"]
    target = _proof_path(root, attempt["id"])
    existing = target.exists() or target.is_symlink()
    if existing:
        evidence, digest = _read_publication(target, capture, repair=False)
        if evidence.get("version") != 3:
            _reject("PROOF_INVALID")
    result = {
        "status": "eligible_at_check",
        "check_only": check_only,
        "current_eligible": True,
        "execution_locked": True,
        "external_requests": 0,
        "blocking_codes": [],
    }
    if check_only:
        return result
    if existing:
        _read_publication(target, capture, repair=True)
        _sync(target)
        _sync(target.parent)
    else:
        evidence = {
            "version": 3,
            "kind": "pending_consumer_exit",
            "capture": capture,
            "observed_readiness": readiness,
            "parent_health_observed": False,
            "historical_effects": "not_determined",
            "business_disposition": "unchanged",
            "execution_locked": True,
            "replay_authorized": False,
            "recovery_target": {
                "schema": source_schema,
                "revision": capture["reconciliation_revision"],
                "policy": _PENDING_POLICIES[source_schema],
            },
        }
        _target(evidence)
        _publish(target, evidence)
        _, digest = _read(target)
    if capture_exit(service, recovery, root, env_file, project) != capture:
        _reject("BINDING_CHANGED")
    state = recovery.read(root)
    pointer = {"attempt_id": attempt["id"], "evidence_sha256": digest, "consumed_by": None}
    if state.get("attempt") is None:
        current_pointer = state.get("exit_reconciliation")
        if not isinstance(current_pointer, dict) or any(
            current_pointer.get(k) != v for k, v in pointer.items()
        ):
            _reject("BINDING_CHANGED")
        _validate_original(root, state, current_pointer)
    else:
        if state["attempt"] != attempt:
            _reject("BINDING_CHANGED")
        _validate_consumption_binding(root, state, attempt)
        observed_at = time.time()
        _archive_pointer(
            state,
            state["exit_reconciliation"],
            "PENDING_CONSUMER_EXIT_CONFIRMED",
            observed_at,
            consumer_attempt=attempt,
        )
        if any(
            item.get("attempt_id") == attempt["id"] for item in state.get("attempt_resolutions", [])
        ):
            _reject("PROOF_INVALID")
        state.setdefault("attempt_resolutions", []).append(
            {
                "attempt_id": attempt["id"],
                "code": "PENDING_EXIT_RECONCILED",
                "proof_id": attempt["id"],
                "proof_hash": digest,
                "observed_at": observed_at,
            }
        )
        state["attempt"] = None
        state["last_resolved_attempt"] = attempt
        state["last_attempt_resolution"] = "PENDING_EXIT_RECONCILED"
        state["exit_reconciliation"] = pointer
        _validate_original(root, state, pointer)
        recovery.write(root, state)
        _sync(recovery.path(root).parent)
    return {
        **result,
        "status": "already_reconciled" if existing else "reconciled",
        "proof_id": attempt["id"],
        "proof_hash": digest,
    }


def archive_consumed(root, state, attempt, *, reason, observed_at, confirmed_instance=None):
    """Retire authority with its confirmed consumer; keep the immutable old proof."""
    pointer = state.get("exit_reconciliation")
    if pointer is None or pointer.get("consumed_by") != attempt.get("id"):
        return
    validate_pending_activation(root, state, attempt)
    _validate_sealed_exit_successor(root, state, _bound_proof(root, state))
    repeated = _prior_rejected_consumers(root, state, pointer)
    _archive_pointer(
        state,
        pointer,
        reason,
        observed_at,
        validated_rejected_consumers=repeated,
        consumer_attempt=attempt,
        confirmed_instance=confirmed_instance,
    )


def _prior_rejected_consumers(root, state, pointer):
    """Only a fully bound pre-activation rejection can precede a new consumer."""
    repeated = False
    seen = set()
    for old in state.get("exit_reconciliation_history", []):
        if not isinstance(old, dict):
            _reject("PROOF_INVALID")
        if old.get("attempt_id") != pointer["attempt_id"]:
            continue
        prior = old.get("consumer_attempt")
        if (
            not isinstance(prior, dict)
            or old.get("archive_reason") != "REVOKED_BEFORE_ACTIVATION"
            or old.get("evidence_sha256") != pointer.get("evidence_sha256")
            or old.get("consumed_by") != prior.get("id")
            or prior.get("id") == pointer.get("consumed_by")
            or old.get("enable_generation") != prior.get("generation")
            or prior.get("exit_reconciliation_sha256") != pointer.get("evidence_sha256")
            or state.get("attempts", []).count(prior) != 1
            or prior.get("id") in seen
        ):
            _reject("PROOF_INVALID")
        try:
            if any(str(UUID(prior[key])) != prior[key] for key in ("id", "generation", "boot")):
                _reject("PROOF_INVALID")
        except (ValueError, TypeError, KeyError):
            _reject("PROOF_INVALID")
        seen.add(prior["id"])
        receipt_path = (
            root / ".secrets/nexus-agent-paper" / f"recovery-activation-{prior['id']}.json"
        )
        negative = receipt_path.with_suffix(".write-pending")
        if negative.exists() or negative.is_symlink():
            _reject("PROOF_INVALID")
        receipt, _ = _read(receipt_path)
        if negative.exists() or negative.is_symlink():
            _reject("PROOF_INVALID")
        resolutions = [
            r for r in state.get("attempt_resolutions", []) if r.get("attempt_id") == prior["id"]
        ]
        if (
            receipt.get("version") != 1
            or type(receipt.get("pid")) is not int
            or receipt["pid"] <= 0
            or not isinstance(receipt.get("process_started"), str)
            or not receipt["process_started"]
            or receipt.get("phase") != "rejected"
            or receipt.get("reason") != "PRE_ACTIVATION_REJECTED"
            or any(
                receipt.get(r) != prior.get(a)
                for r, a in (
                    ("attempt_id", "id"),
                    ("generation", "generation"),
                    ("boot", "boot"),
                    ("revision", "revision"),
                )
            )
            or len(resolutions) != 1
            or resolutions[0].get("reason") != "REVOKED_BEFORE_ACTIVATION"
            or type(resolutions[0].get("exit")) is not int
            or resolutions[0]["exit"] == 75
        ):
            _reject("PROOF_INVALID")
        repeated = True
    return repeated


def _archive_pointer(
    state, pointer, reason, observed_at, *, validated_rejected_consumers=False, **facts
):
    history = state.setdefault("exit_reconciliation_history", [])
    if not isinstance(history, list) or any(
        not isinstance(item, dict)
        or item.get("attempt_id") == pointer["attempt_id"]
        and (
            not validated_rejected_consumers
            or not item.get("consumed_by")
            or not pointer.get("consumed_by")
            or item.get("consumed_by") == pointer.get("consumed_by")
            or item.get("evidence_sha256") != pointer.get("evidence_sha256")
        )
        for item in history
    ):
        _reject("PROOF_INVALID")
    history.append({**pointer, "archived_at": observed_at, "archive_reason": reason, **facts})
    del state["exit_reconciliation"]


def validate_unused_prior_boot(root, state, current_boot):
    """Read-only verification leaves authority intact until enable commits."""
    pointer = state.get("exit_reconciliation")
    if pointer is None or pointer.get("consumed_by") is not None:
        return
    if current_boot == state["boot"] or state.get("attempt") is not None:
        _reject("STATE_INVALID")
    if _validate_original(root, state, pointer)["version"] in _MONITOR_VERSIONS:
        _reject("BINDING_CHANGED")
    return pointer


def archive_unused_prior_boot(root, state, current_boot, *, observed_at):
    """Old boot retirement is audit only and never consumes a restart permission."""
    pointer = validate_unused_prior_boot(root, state, current_boot)
    if pointer is None:
        return
    _archive_pointer(
        state,
        pointer,
        "UNUSED_PRIOR_BOOT_ENDED",
        observed_at,
        old_boot=state["boot"],
        observed_boot=current_boot,
    )


def _source_environment_path(root, attempt_id):
    if str(UUID(attempt_id)) != attempt_id:
        _reject("PROOF_INVALID")
    return root / ".secrets/nexus-agent-paper" / f"recovery-source-env-{attempt_id}.env"


def _read_source_environment(root, attempt_id, digest, *, repair=False):
    path = _source_environment_path(root, attempt_id)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_nlink not in {1, 2}
            or not 0 < info.st_size <= 1024 * 1024
        ):
            _reject("PROOF_INVALID")
        raw = stream.read(1024 * 1024 + 1)
        if (
            len(raw) != info.st_size
            or len(raw) > 1024 * 1024
            or _stable_stat(os.fstat(stream.fileno())) != _stable_stat(info)
            or _stable_stat(path.lstat()) != _stable_stat(info)
            or hashlib.sha256(raw).hexdigest() != digest
        ):
            _reject("PROOF_INVALID")
        if info.st_nlink == 2:
            if not repair:
                _reject("PROOF_INVALID")
            candidates = [
                p
                for p in path.parent.glob("source-env.*")
                if (p.lstat().st_dev, p.lstat().st_ino) == (info.st_dev, info.st_ino)
            ]
            if len(candidates) != 1 or _stable_stat(path.lstat()) != _stable_stat(info):
                _reject("PROOF_INVALID")
            candidates[0].unlink()
            os.fsync(stream.fileno())
            _sync(path.parent)
        return raw


def _preserve_source_environment(root, attempt_id, raw):
    path = _source_environment_path(root, attempt_id)
    digest = hashlib.sha256(raw).hexdigest()
    if path.exists() or path.is_symlink():
        _read_source_environment(root, attempt_id, digest, repair=True)
        return
    with NamedTemporaryFile(dir=path.parent, prefix="source-env.", delete=False) as stream:
        temporary = Path(stream.name)
        os.fchmod(stream.fileno(), 0o600)
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    try:
        os.link(temporary, path, follow_symlinks=False)
    finally:
        temporary.unlink(missing_ok=True)
    _sync(path.parent)


def price_source_environment(root, env_file):
    """Read private immutable source bytes after the explicit target switch."""
    state, _ = _read(root / ".secrets/nexus-agent-paper/recovery.json")
    if state.get("exit_reconciliation") is None:
        return env_file.read_bytes()
    evidence = _validate_original(root, state, state["exit_reconciliation"])
    if evidence["version"] != 4:
        _reject("STATE_INVALID")
    return _read_source_environment(
        root,
        state["exit_reconciliation"]["attempt_id"],
        evidence["capture"]["producer"]["config_hash"],
    )
