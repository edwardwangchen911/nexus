"""Explicit local lifecycle evidence; never resolves historical business effects."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
import subprocess
import sys
import time
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID

_PREFIX = "AGENT_PAPER_EXIT_RECONCILIATION_"
# Two existing archives use version 9. Never infer a pending consumer
# from a sealed successor or upgrade the original receipt in place.
_MONITOR_V9 = 9
_IDLE_SUCCESSOR = 10
# One reviewed incident only. The first digest rules out fallback to v8 even
# if the intervening revocation disappears. Neither value grants dispatch.
_IDLE_V6_WITNESS = "098ae3440734f90850f062ca4aac11958c7c2b5528c0d51a0c9c417ca86adc48"
_IDLE_SUCCESSOR_BINDING = "b072732c502e1acf7fcebc0839b54e530b5d2c52e4cb3f91594fda84de95d7e5"
_IDLE_SOURCE_REVISION = "4427b13d588d48db8e2c69967564f6c4fbc04563"
_MONITOR_SCHEMA = "0158_astra_budget"
_MONITOR_VERSIONS = frozenset({5, 6, 7, 8, _MONITOR_V9, _IDLE_SUCCESSOR})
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
    if not isinstance(value, dict):
        return False
    fields = set(value)
    if "clean_root" in fields:
        if value["clean_root"] is not True:
            return False
        fields.remove("clean_root")
    if fields != {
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
    if isinstance(value, dict) and "sdk_parent" in value:
        return (
            set(value) == {"exit_at", "seal", "sdk_parent"}
            and type(value["exit_at"]) is float
            and math.isfinite(value["exit_at"])
            and value["exit_at"] > 0
            and capture.get("exit_code") == 1
            and capture["producer"]["schema"] == "0162_sdk_astra_budget"
            and re.fullmatch(r"[a-f0-9]{64}", str(value["seal"])) is not None
            and re.fullmatch(r"[a-f0-9]{64}", str(value["sdk_parent"])) is not None
            and value["sdk_parent"] == attempt.get("exit_reconciliation_sha256")
            and attempt.get("runtime_mode") == "monitor_only"
            and "clean_monitor_stop" not in attempt
            and "clean_monitor_seal" not in attempt
        )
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


def _idle_v6_hash(digest):
    return hashlib.sha256(("nexus:idle-source:v10:" + str(digest)).encode()).hexdigest()


def _idle_ready(checked, scope):
    return (
        checked.get("status") == "monitor_only"
        and checked.get("paid_dispatch_ready") is False
        and checked.get("subscription_dispatch_ready") is False
        and checked.get("migration_head") == "0162_sdk_astra_budget"
        and checked.get("blocking_codes") == []
        and checked.get("execution_locked") is True
        and type(checked.get("external_requests")) is int
        and checked["external_requests"] == 0
        and re.fullmatch("[0-9a-f]{64}", str(scope)) is not None
        and checked.get("scope_hash") == scope
    )


def _valid_idle_exit(value, capture):
    if not isinstance(value, dict):
        return False
    data = value.get("idle_successor")
    if not isinstance(data, dict) or set(data) != {"binding", "rejected", "exit_hash"}:
        return False
    try:
        return (
            _valid_monitor_sealed_exit(
                {k: v for k, v in value.items() if k != "idle_successor"}, capture
            )
            and data["binding"] == _IDLE_SUCCESSOR_BINDING
            and _idle_v6_hash(value.get("sdk_parent")) == _IDLE_V6_WITNESS
            and str(UUID(data["rejected"])) == data["rejected"]
            and data["exit_hash"] == capture["producer"]["receipt_sha256"]
            and re.fullmatch("[0-9a-f]{64}", data["exit_hash"]) is not None
            and capture["producer"]["active_attempt"]["revision"] == _IDLE_SOURCE_REVISION
            and capture["reconciliation_revision"] != _IDLE_SOURCE_REVISION
        )
    except (KeyError, ValueError, TypeError, AttributeError):
        return False


def held_source(state):
    active = state.get("active_attempt") if isinstance(state, dict) else None
    return (
        isinstance(active, dict)
        and active.get("runtime_mode") == "research_only"
        and state.get("schema") == "0162_sdk_astra_budget"
    )


def _held_stop_digest(root, producer):
    # launchd's resolved interpreter may run outside the venv.
    source = Path(__file__).resolve().parents[2] / "engine/src"
    inserted = "nexus" not in sys.modules
    if inserted:
        sys.path.insert(0, str(source))
    try:
        from nexus.ops import split_exit_evidence

        if (
            Path(split_exit_evidence.__file__).resolve()
            != source / "nexus/ops/split_exit_evidence.py"
        ):
            _reject("BINDING_CHANGED")
        digest = split_exit_evidence.load_held_stop_75(root, producer)
    except Exception:
        _reject("BINDING_CHANGED")
    finally:
        if inserted:
            sys.path.remove(str(source))
    if not isinstance(digest, str) or not re.fullmatch("[a-f0-9]{64}", digest):
        _reject("BINDING_CHANGED")
    return digest


def _held_stop(capture):
    if capture.get("exit_code") != 75 and "held_stop_sha256" not in capture:
        return False
    if (
        type(capture.get("exit_code")) is not int
        or capture["exit_code"] != 75
        or set(capture) != {"producer", "exit_code", "reconciliation_revision", "held_stop_sha256"}
        or not held_source(capture.get("producer"))
        or "pending_attempt" in capture["producer"]
        or not isinstance(capture["reconciliation_revision"], str)
        or not re.fullmatch("[a-f0-9]{40}", capture["reconciliation_revision"])
        or not isinstance(capture.get("held_stop_sha256"), str)
        or not re.fullmatch("[a-f0-9]{64}", capture["held_stop_sha256"])
    ):
        _reject("PROOF_INVALID")
    return True


def _pending_monitor(evidence):
    return evidence["version"] == _MONITOR_V9 and evidence.get("kind") == "pending_monitor_exit"


def _sealed_repeat(evidence):
    return evidence["version"] == _MONITOR_V9 and "monitor_sealed_exit" in evidence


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
        not isinstance(evidence, dict)
        or type(evidence.get("version")) is not int
        or evidence["version"] not in {1, 2, 3, 4, *_MONITOR_VERSIONS}
        or evidence.get("historical_effects") != "not_determined"
        or evidence.get("business_disposition") != "unchanged"
        or evidence.get("execution_locked") is not True
        or evidence.get("replay_authorized") is not False
    ):
        _reject("PROOF_INVALID")
    # All versions inspect the envelope before selecting a schema-specific
    # verifier. Malformed nested JSON must never escape as an attribute error.
    capture = evidence.get("capture")
    observed = evidence.get("observed_readiness")
    if (
        not isinstance(capture, dict)
        or not isinstance(producer := capture.get("producer"), dict)
        or not isinstance(observed, dict)
        or "active_attempt" in producer
        and not isinstance(producer["active_attempt"], dict)
    ):
        _reject("PROOF_INVALID")
    if _held_stop(capture) and (
        evidence["version"] != 6
        or not isinstance(observed.get("scope_hash"), str)
        or not _idle_ready(observed, observed.get("scope_hash"))
    ):
        _reject("PROOF_INVALID")
    source = producer.get("active_attempt", {}).get("exit_reconciliation_sha256")
    if (evidence["version"] == _IDLE_SUCCESSOR) != (_idle_v6_hash(source) == _IDLE_V6_WITNESS):
        _reject("PROOF_INVALID")
    if (
        evidence["version"] == _MONITOR_V9
        and observed.get("subscription_dispatch_ready", False) is not False
    ):
        _reject("PROOF_INVALID")
    if _pending_monitor(evidence):
        _monitor_pending_shape(evidence)
        return None
    if evidence.get("kind") == "pending_monitor_exit" or (
        evidence["version"] != 3 and "pending_attempt" in producer
    ):
        _reject("PROOF_INVALID")
    if evidence["version"] in _MONITOR_VERSIONS:
        research_exit = evidence["version"] == 6
        if evidence["version"] == _IDLE_SUCCESSOR:
            if (
                set(evidence)
                != {
                    "version",
                    "capture",
                    "observed_readiness",
                    "business_disposition",
                    "historical_effects",
                    "execution_locked",
                    "replay_authorized",
                    "monitor_only_origin",
                    "monitor_sealed_exit",
                }
                or not _valid_idle_exit(evidence.get("monitor_sealed_exit"), capture)
                or not _idle_ready(observed, observed.get("scope_hash"))
            ):
                _reject("PROOF_INVALID")
        elif evidence["version"] == 8:
            if not _valid_monitor_sealed_exit(evidence.get("monitor_sealed_exit"), capture):
                _reject("PROOF_INVALID")
        elif evidence["version"] == _MONITOR_V9:
            if set(evidence) != {
                "version",
                "capture",
                "observed_readiness",
                "business_disposition",
                "historical_effects",
                "execution_locked",
                "replay_authorized",
                "monitor_only_origin",
                "monitor_sealed_exit",
            } or not _valid_sealed_exit_successor(evidence.get("monitor_sealed_exit"), capture):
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
            or capture["exit_code"] == 0
            or (
                research_exit
                and (
                    capture["exit_code"] not in {1, 75}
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
    target = evidence.get("recovery_target")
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


def _check_schema_binding(evidence, state, pointer, target):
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
    if proof["version"] == _IDLE_SUCCESSOR:
        _reject("STATE_INVALID")
    if _held_stop(proof["capture"]) and not _idle_ready(
        checked, proof["observed_readiness"]["scope_hash"]
    ):
        _reject("BUSINESS_BLOCKED")
    if _pending_monitor(proof):
        _require_pending_day(proof["capture"])
        if service._checkout_revision(root) != proof["capture"]["reconciliation_revision"]:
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
    proof = _bound_proof(root, state)
    if proof["version"] == _IDLE_SUCCESSOR:
        _reject("STATE_INVALID")
    target = _target(proof)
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
        if evidence["version"] == 3 or _pending_monitor(evidence):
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


def capture_exit(service, recovery, root, env_file, project, *, research_attempt=None):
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
        if _pending_monitor(evidence):
            if service._checkout_revision(root) != evidence["capture"]["reconciliation_revision"]:
                _reject("BINDING_CHANGED")
            _require_pending_day(evidence["capture"])
        if target is not None:
            _validate_original(root, state, state["exit_reconciliation"])
            if service._checkout_revision(root) != target["revision"]:
                _reject("BINDING_CHANGED")
            producer["schema"] = evidence["capture"]["producer"]["schema"]
    status, exit_code = service._launchctl_inspection("launchctl", root, env_file, project)
    if status != "inactive" or type(exit_code) is not int or exit_code == 0:
        _reject("STATE_INVALID")
    capture = {
        "producer": producer,
        "exit_code": exit_code,
        "reconciliation_revision": service._checkout_revision(root),
    }
    if exit_code == 75:
        if (
            not research_attempt
            or not held_source(producer)
            or producer["active_attempt"]["id"] != research_attempt
            or state["desired"] != "maintenance"
            or state["attempts"][-1:] != [producer["active_attempt"]]
        ):
            _reject("STATE_INVALID")
        capture["held_stop_sha256"] = _held_stop_digest(root, producer)
        _held_stop(capture)
    return capture


def monitor_replacement_exited_at(root, capture, *, research_exit=False):
    producer = capture["producer"]
    attempt = producer["active_attempt"]
    path = root / ".secrets/nexus-agent-paper" / f"recovery-activation-{UUID(attempt['id'])}.json"
    first = path.lstat()
    receipt, digest = _read(path)
    held = _held_stop(capture)
    if held and (
        not research_exit
        or "exit_code" in receipt
        or "exit_stage" in receipt
        or _held_stop_digest(root, producer) != capture["held_stop_sha256"]
    ):
        _reject("BINDING_CHANGED")
    if (
        attempt.get("runtime_mode") != ("research_only" if research_exit else "monitor_only")
        or (
            research_exit
            and (
                (capture.get("exit_code") != 1 and not held)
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
        (evidence.get("version") == _IDLE_SUCCESSOR or _held_stop(capture))
        and historical != capture
        or historical.get("producer") != capture["producer"]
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
    recapture = {}
    if _held_stop(capture):
        if (
            monitor_research_exit_at is None
            or source_environment is not None
            or not isinstance(readiness.get("scope_hash"), str)
            or not _idle_ready(readiness, readiness.get("scope_hash"))
        ):
            _reject("BUSINESS_BLOCKED")
        recapture["research_attempt"] = capture["producer"]["active_attempt"]["id"]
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
    if (
        "pending_attempt" in capture["producer"]
        and capture["producer"].get("schema") == _MONITOR_SCHEMA
    ):
        if (
            not monitor_only
            or price_target is not None
            or source_environment is not None
            or monitor_synthesis_successor is not None
            or monitor_sealed_exit is not None
        ):
            _reject("BUSINESS_BLOCKED")
        return _publish_pending_exit(
            service,
            recovery,
            root,
            env_file,
            project,
            capture=capture,
            readiness=readiness,
            check_only=check_only,
            monitor=(monitor_only_origin, monitor_research_exit_at),
        )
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
    active = capture["producer"].get("active_attempt", {})
    # The sole v10 successor (382 -> 383) has already activated. Never
    # reissue, repair or downgrade that source, even from a pre-activation backup.
    if _idle_v6_hash(active.get("exit_reconciliation_sha256")) == _IDLE_V6_WITNESS:
        _reject("STATE_INVALID")
    if monitor_sealed_exit is not None and (
        monitor_only_origin is None
        or monitor_research_exit_at is not None
        or monitor_synthesis_successor is not None
        or not isinstance(monitor_sealed_exit, dict)
        or (
            not _valid_monitor_sealed_exit(monitor_sealed_exit, capture)
            if "parent_digest" not in monitor_sealed_exit
            else not _valid_sealed_exit_successor(monitor_sealed_exit, capture)
            or monitor_sealed_exit
            != sealed_exit_successor(
                root, recovery.read(root), active, monitor_sealed_exit["exit_at"]
            )
        )
        or monitor_replacement_exited_at(root, capture) != monitor_sealed_exit["exit_at"]
        or "sdk_parent" in monitor_sealed_exit
        and (
            readiness.get("subscription_dispatch_ready") is not False
            or sdk_monitor_source(root, recovery.read(root), capture["producer"]["active_attempt"])[
                "clean_monitor_seal"
            ]
            != monitor_sealed_exit["seal"]
        )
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
    if capture_exit(service, recovery, root, env_file, project, **recapture) != capture:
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
            or (
                recapture
                and evidence["observed_readiness"]["scope_hash"] != readiness["scope_hash"]
            )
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
                (_MONITOR_V9 if "parent_digest" in monitor_sealed_exit else 8)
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
    if capture_exit(service, recovery, root, env_file, project, **recapture) != capture:
        _reject("BINDING_CHANGED")
    state = recovery.read(root)
    _validate_sealed_exit_successor(root, state, evidence)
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
    if evidence["version"] == _IDLE_SUCCESSOR:
        _reject("STATE_INVALID")
    if _pending_monitor(evidence):
        _require_pending_day(evidence["capture"])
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
    if _held_stop(capture):
        # 75 remains unconfirmed. Only retirement may inspect an inactive
        # registration. Activation requires an independently confirmed bootout.
        if state["attempts"][-1:] != [producer["active_attempt"]]:
            _reject("STATE_INVALID")
        if status == "stopped":
            valid = valid and exit_code is None and pointer.get("retirement_requested") is True
        elif (
            not allow_retirement_pending
            or require_enable
            or pointer.get("registration_retired") is True
            or state.get("desired") not in {"maintenance", "disabled"}
        ):
            _reject("STATE_INVALID")
    if not valid or capture.get("exit_code") in {None, 0}:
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
    if _held_stop(evidence["capture"]) and (
        pointer.get("retirement_requested") is not True
        or pointer.get("registration_retired") is not True
    ):
        _reject("BINDING_CHANGED")
    if evidence["version"] in _MONITOR_VERSIONS and attempt.get("runtime_mode") != "monitor_only":
        _reject("BINDING_CHANGED")
    if evidence["version"] in {6, 7, 8, _MONITOR_V9, _IDLE_SUCCESSOR} and (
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
    if _pending_monitor(evidence):
        return pending_monitor_origin(root, capture)
    if evidence["version"] == 6:
        # _bound_proof plus original/consumption validation above re-read the
        # exact exit receipt. Carry its digest separately from business seals.
        return (
            {**origin[0], "verified_exit_hash": capture["producer"]["receipt_sha256"]},
            origin[1],
            evidence["monitor_research_exit_at"],
        )
    if evidence["version"] == 7:
        successor = evidence["monitor_synthesis_successor"]
        actual, ancestry = synthesis_successor(root, state, origin[0], successor["exit_at"])
        if actual != successor:
            _reject("BINDING_CHANGED")
        return (*origin, successor["exit_at"], ancestry)
    if evidence["version"] == _IDLE_SUCCESSOR:
        return _idle_origin(root, state, evidence)
    if _sealed_repeat(evidence):
        _validate_sealed_exit_successor(root, state, evidence)
        sealed_exit = evidence["monitor_sealed_exit"]
        return (*origin, sealed_exit["exit_at"], sealed_exit["seal"], True, sealed_exit)
    if evidence["version"] == 8:
        sealed_exit = evidence["monitor_sealed_exit"]
        if "sdk_parent" in sealed_exit:
            source = sdk_monitor_source(root, state, origin[0])
            if (
                source["clean_monitor_seal"] != sealed_exit["seal"]
                or evidence["observed_readiness"].get("subscription_dispatch_ready") is not False
            ):
                _reject("BINDING_CHANGED")
            origin = source, origin[1]
        return (*origin, sealed_exit["exit_at"], sealed_exit["seal"], True)
    return origin


def validate_pending_activation(root, state, attempt):
    """Recheck original evidence and actual code after the child's lifetime lock."""
    target = _validate_consumption_binding(root, state, attempt)
    if attempt.get("exit_reconciliation_sha256") is not None:
        proof = _bound_proof(root, state)
        if _pending_monitor(proof):
            _require_pending_day(proof["capture"])
        if (
            _pending_monitor(proof)
            or proof["version"] == _IDLE_SUCCESSOR
            or _held_stop(proof["capture"])
        ):
            target = {"revision": proof["capture"]["reconciliation_revision"]}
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
    if attempt.get("exit_reconciliation_sha256") is not None:
        proof = _bound_proof(root, state)
        if _pending_monitor(proof):
            _require_pending_day(proof["capture"])
        if (proof["version"] == _IDLE_SUCCESSOR or _held_stop(proof["capture"])) and (
            scope_hash != proof["observed_readiness"]["scope_hash"]
            or checked is not None
            and not _idle_ready(checked, scope_hash)
        ):
            _reject("BINDING_CHANGED")
        if _pending_monitor(proof) and (
            scope_hash != proof["observed_readiness"]["scope_hash"]
            or checked is not None
            and (
                checked.get("status") != "monitor_only"
                or checked.get("paid_dispatch_ready") is not False
                or checked.get("scope_hash") != scope_hash
                or checked.get("migration_head") != _MONITOR_SCHEMA
                or checked.get("blocking_codes") != []
                or checked.get("execution_locked") is not True
                or checked.get("external_requests") != 0
            )
        ):
            _reject("BINDING_CHANGED")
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
    if evidence["version"] not in {6, 7, 8, _MONITOR_V9, _IDLE_SUCCESSOR}:
        return None
    capture = evidence["capture"]
    producer = capture["producer"]
    original = producer["active_attempt"]
    original_instance = attempt.get("old_instance")
    seal = original.get("clean_monitor_seal")
    research_origin = evidence["version"] == 6 or _pending_monitor(evidence)
    proof_owner = producer["pending_attempt"] if _pending_monitor(evidence) else original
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
        or proof_owner.get("id") != pointer.get("attempt_id")
        or original.get("runtime_mode") != ("research_only" if research_origin else "monitor_only")
        or attempt.get("revision") != capture.get("reconciliation_revision")
        or research_origin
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
    _validate_original_evidence(root, original_state, pointer, evidence, observed_digest, target)
    return evidence, observed_digest


def _idle_chain_hash(root, state):
    """Bind the reviewed three owners, disposition and the five immutable originals."""
    rows = state["attempts"][379:382]
    if len(rows) != 3 or not all(isinstance(row, dict) for row in rows):
        _reject("BINDING_CHANGED")
    original, rejected, published = rows
    keys = [row.get("id") for row in rows]
    try:
        if not all(str(UUID(k)) == k for k in keys) or len(set(keys)) != 3:
            _reject("BINDING_CHANGED")
    except (ValueError, AttributeError, TypeError):
        _reject("BINDING_CHANGED")
    if (
        [row for row in state["attempts"] if row.get("id") in keys] != rows
        or any(row.get("revision") != _IDLE_SOURCE_REVISION for row in rows)
        or any(row.get("boot") != state.get("boot") for row in rows)
        or any(
            row.get("runtime_mode") != "monitor_only" or row.get("old_exit") is not None
            for row in (rejected, published)
        )
        or rejected.get("old_instance") != published.get("old_instance")
    ):
        _reject("BINDING_CHANGED")
    history = state.get("exit_reconciliation_history", [])
    archives = [
        row
        for row in history
        if row.get("attempt_id") == keys[0]
        or row.get("consumed_by") in keys[1:]
        or row.get("evidence_sha256") == published.get("exit_reconciliation_sha256")
    ]
    decisions = [r for r in state.get("attempt_resolutions", []) if r.get("attempt_id") in keys]
    if (
        len(archives) != 2
        or history.index(archives[0]) + 1 != history.index(archives[1])
        or archives[0].get("confirmed_instance") is not None
        or archives[0].get("consumer_attempt") != rejected
        or archives[1].get("consumer_attempt") != published
        or archives[1].get("archive_reason") != "SUCCESSOR_ACTIVATED"
        or any(
            r.get("registration_retired") is not True or r.get("retirement_requested") is not True
            for r in archives
        )
        or len(decisions) != 1
        or decisions[0].get("attempt_id") != rejected["id"]
        or decisions[0].get("at") != archives[0].get("archived_at")
        or decisions[0].get("exit") != 1
        or not _prior_rejected_consumers(
            root, {**state, "exit_reconciliation_history": [archives[0]]}, archives[1]
        )
    ):
        _reject("BINDING_CHANGED")
    base = root / ".secrets/nexus-agent-paper"
    files = [
        _proof_path(root, original["id"]),
        base / f"split-idle-{keys[0]}.json",
        *(base / f"recovery-activation-{key}.json" for key in keys),
    ]
    snapshots = [path.lstat() for path in files]
    records = [_read(path) for path in files]
    if (
        records[0][1] != published.get("exit_reconciliation_sha256")
        or records[1][0].get("contract") != "published_held_v2"
        or records[3][0].get("failed_stage") != "process_after_check"
        or records[3][0].get("safe_code") != "PROCESS_QUIESCENCE_UNCONFIRMED"
        or any(
            record.get("exit_stage") != "host_loop"
            or record.get("exit_code") != "AGENT_PAPER_LOOP_RESULT_UNKNOWN"
            or record.get("phase") != "exited"
            or record.get("reason") != "unclassified"
            for record in (records[2][0], records[4][0])
        )
        or any(
            _stable_stat(p.lstat()) != _stable_stat(t)
            or os.path.lexists(p.with_suffix(".write-pending"))
            for p, t in zip(files, snapshots, strict=True)
        )
        or any(
            os.path.lexists(base / f"research-process-{key}.{ext}")
            for key in keys[1:]
            for ext in ("binding", "json")
        )
    ):
        _reject("BINDING_CHANGED")
    identities = [
        [digest, [t.st_dev, t.st_ino, t.st_mtime_ns, t.st_ctime_ns, t.st_size]]
        for (_, digest), t in zip(records, snapshots, strict=True)
    ]
    payload = ["nexus:idle-monitor-exit:v10", rows, archives, decisions[0], identities]
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _idle_cursor(state, original, pointer):
    """An unused proof, its sole pending consumer or its uniquely archived activation."""
    rows = state["attempts"]
    if rows[381:382] != [original]:
        _reject("BINDING_CHANGED")
    entries = [
        row
        for row in state.get("exit_reconciliation_history", [])
        if row.get("attempt_id") == original["id"]
    ]
    used = pointer and pointer.get("consumed_by")
    if not used:
        if entries or len(rows) != 382 or state.get("attempt") is not None:
            _reject("BINDING_CHANGED")
        return
    if (
        len(rows) < 383
        or rows[382].get("id") != used
        or rows[382].get("runtime_mode") != "monitor_only"
        or rows[382].get("exit_reconciliation_sha256") != pointer["evidence_sha256"]
        or pointer.get("registration_retired") is not True
        or pointer.get("retirement_requested") is not True
        or pointer.get("enable_generation") != rows[382].get("generation")
        or rows[382].get("old_exit") is not None
        or any(r.get("id") == used for r in rows[:382] + rows[383:])
        or any(
            r.get("exit_reconciliation_sha256") == pointer["evidence_sha256"] for r in rows[383:]
        )
    ):
        _reject("BINDING_CHANGED")
    if entries:
        if (
            entries != [pointer]
            or pointer.get("archive_reason") != "SUCCESSOR_ACTIVATED"
            or pointer.get("consumer_attempt") != rows[382]
            or state.get("exit_reconciliation") is not None
        ):
            _reject("BINDING_CHANGED")
    elif (
        len(rows) != 383
        or state.get("attempt") != rows[382]
        or state.get("exit_reconciliation") != pointer
        or state.get("generation") != pointer["enable_generation"]
        or state.get("revision") != rows[382].get("revision")
    ):
        _reject("BINDING_CHANGED")


def _verify_idle_source(root, state, capture, sealed_exit, checked):
    active = capture["producer"]["active_attempt"]
    source = sdk_monitor_source(root, state, active)
    if (
        state.get("unconfirmed_exit") is not None
        or state.get("project") != "nexus-fosun-live"
        or source.get("verified_idle_successor") != sealed_exit["idle_successor"]
        or source.get("clean_monitor_seal") != sealed_exit["seal"]
        or not _idle_ready(checked, source["verified_sdk_parent"]["scope"])
        or monitor_replacement_exited_at(root, capture) != sealed_exit["exit_at"]
    ):
        _reject("BINDING_CHANGED")
    return source


def _idle_origin(root, state, proof):
    sealed = proof["monitor_sealed_exit"]
    source = _verify_idle_source(root, state, proof["capture"], sealed, proof["observed_readiness"])
    return source, proof["monitor_only_origin"], sealed["exit_at"], sealed["seal"], True


def archived_idle_successor_origin(root, state, attempt, scope_hash):
    """Read-only recovery of this exact first publication across manager acknowledgement."""
    archived = _archived_monitor_proof(root, state, attempt, state["boot"])
    if (
        archived is None
        or archived[0]["version"] != _IDLE_SUCCESSOR
        or state.get("attempt") is not None
        or state.get("exit_reconciliation") is not None
        or state["attempts"][-1:] != [attempt]
        or state.get("revision") != attempt.get("revision")
        or state.get("generation") != attempt.get("generation")
        or archived[0]["observed_readiness"]["scope_hash"] != scope_hash
    ):
        _reject("BINDING_CHANGED")
    _verify_monitor_activation_instance(root, attempt, state["instance"], active_only=True)
    proof = archived[0]
    previous = {
        **state,
        "active_attempt": proof["capture"]["producer"]["active_attempt"],
        "instance": attempt["old_instance"],
    }
    return _idle_origin(root, previous, proof)


def sdk_monitor_source(root, state, attempt):
    """Recheck the v6 proof consumed by this one published, denied SDK monitor."""
    archived = _archived_monitor_proof(root, state, attempt, state["boot"])
    if (
        archived is None
        or archived[0]["version"] != 6
        or state["schema"] != "0162_sdk_astra_budget"
        or state.get("sdk_astra_config_hash") != state["config_hash"]
        or state.get("research_profile_transition") is not None
        or any(
            key in attempt
            for key in (
                "clean_monitor_seal",
                "clean_monitor_stop",
                "profile_transition",
                "clean_synthesis_parent",
                "verified_sdk_parent",
                "verified_idle_successor",
            )
        )
    ):
        _reject("BINDING_CHANGED")
    evidence, digest = archived
    producer = evidence["capture"]["producer"]
    original = producer["active_attempt"]
    admission = evidence["observed_readiness"]
    idle = _idle_v6_hash(digest) == _IDLE_V6_WITNESS
    if (
        producer["schema"] != state["schema"]
        or admission.get("subscription_dispatch_ready") is not False
        or not re.fullmatch("[a-f0-9]{64}", str(admission.get("scope_hash")))
        or original.get("id") == attempt["id"]
        or original.get("runtime_mode") != "research_only"
        or not idle
        and state["attempts"].index(original) + 1 != state["attempts"].index(attempt)
    ):
        _reject("BINDING_CHANGED")
    _verify_monitor_activation_instance(root, attempt, state["instance"])
    extra = {}
    if idle:
        _, exit_hash = _terminal_receipt(root, attempt)
        binding = _idle_chain_hash(root, state)
        if (
            binding != _IDLE_SUCCESSOR_BINDING
            or state["attempts"][379] != original
            or state["attempts"][381] != attempt
        ):
            _reject("BINDING_CHANGED")
        extra = {
            "verified_idle_successor": {
                "binding": binding,
                "rejected": state["attempts"][380]["id"],
                "exit_hash": exit_hash,
            }
        }
    return {
        **attempt,
        **extra,
        "clean_monitor_seal": original["clean_monitor_seal"],
        "verified_sdk_parent": {
            "attempt": original,
            "scope": admission["scope_hash"],
            "origin": evidence["monitor_only_origin"],
            "exit_hash": producer["receipt_sha256"],
            "exited": evidence["monitor_research_exit_at"],
            "digest": digest,
        },
    }


def archived_monitor_seal(root, state, attempt, current_boot, *, sealed_only=False):
    """Select the seal from a single verified clean-stop archive."""
    archived = _archived_monitor_proof(root, state, attempt, current_boot)
    if archived is None:
        return None
    proof, _ = archived
    if _sealed_repeat(proof):
        lineage = _sealed_exit_lineage(root, state, attempt, clean_stop=True)
        if lineage is None:
            _reject("BINDING_CHANGED")
        return lineage["seal"]
    if proof["version"] in (8, _IDLE_SUCCESSOR):
        _verify_monitor_activation_instance(root, attempt, state.get("instance"), clean_stop=True)
        return proof["monitor_sealed_exit"]["seal"]
    if sealed_only or proof["version"] not in (6, _MONITOR_V9):
        return None
    if _pending_monitor(proof):
        _verify_monitor_activation_instance(root, attempt, state.get("instance"), clean_stop=True)
    return proof["capture"]["producer"]["active_attempt"]["clean_monitor_seal"]


def archived_sealed_exit_monitor_seal(root, state, attempt, current_boot):
    return archived_monitor_seal(root, state, attempt, current_boot, sealed_only=True)


def sealed_exit_successor(root, state, attempt, exit_at):
    lineage = _sealed_exit_lineage(root, state, attempt, newest_exit=exit_at)
    return {**lineage, "exit_at": exit_at} if lineage is not None else None


def _validate_sealed_exit_successor(root, state, evidence):
    if not _sealed_repeat(evidence):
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
        if archived is None or not (
            _sealed_repeat(archived[0])
            or archived[0]["version"] == 8
            and "sdk_parent" not in archived[0]["monitor_sealed_exit"]
        ):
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


def _verify_monitor_activation_instance(
    root, attempt, instance, *, clean_stop=False, active_only=False
):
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
        or active_only
        and outcome != ("activated", "READY")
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
    if attempt.get("clean_synthesis_parent") is not None:
        source = clean_synthesis_lineage(root, state, attempt, abnormal_exit=True)
        if source is None:
            _reject("BINDING_CHANGED")
        ancestry = {**source["ancestry"], "clean_source": source, "clean_root": True}
    else:
        ancestry = archived_synthesis_ancestry(root, state, attempt)
    if ancestry is None:
        return None, None
    _verify_monitor_activation_instance(root, attempt, state.get("instance"))
    return {
        "exit_at": exit_at,
        "first_activation": ancestry["first_activation"],
        "root_attempt": ancestry["root_attempt"]["id"],
        "root_digest": ancestry["root_digest"],
        **({"clean_root": True} if ancestry.get("clean_root") else {}),
    }, ancestry


def clean_synthesis_lineage(root, state, attempt, *, abnormal_exit=False):
    """A clean successor must retain the consumed root and every successful parent."""
    if type(abnormal_exit) is not bool:
        _reject("BINDING_CHANGED")
    current = attempt
    instance = state.get("instance")
    links = []
    seen = set()
    while current.get("clean_synthesis_parent") is not None:
        if current["id"] in seen or len(seen) >= 128:
            _reject("BINDING_CHANGED")
        seen.add(current["id"])
        _verify_monitor_activation_instance(
            root,
            current,
            instance,
            clean_stop=not (abnormal_exit and current["id"] == attempt["id"]),
        )
        parent = current["clean_synthesis_parent"]
        if not isinstance(parent, dict) or set(parent) != {
            "source_attempt",
            "source_receipt",
            "root_digest",
            "source_exit_ns",
        }:
            _reject("BINDING_CHANGED")
        if type(parent["source_exit_ns"]) is not int or parent["source_exit_ns"] <= 0:
            _reject("BINDING_CHANGED")
        matches = [a for a in state["attempts"] if a["id"] == parent["source_attempt"]]
        if len(matches) != 1:
            _reject("BINDING_CHANGED")
        previous = matches[0]
        history = state["attempts"]
        start, end = history.index(previous), history.index(current)
        if start >= end:
            _reject("BINDING_CHANGED")
        skipped = []
        for gap in history[start + 1 : end]:
            if any(
                gap.get(key) != current.get(key)
                for key in (
                    "clean_monitor_stop",
                    "clean_monitor_stop_hold",
                    "clean_monitor_seal",
                    "old_instance",
                )
            ):
                _reject("BINDING_CHANGED")
            import importlib.util

            spec = importlib.util.spec_from_file_location(
                "clean_gap_recovery", Path(__file__).with_name("agent-paper-recovery.py")
            )
            manager = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(manager)
            if not manager.monitor_attempt_never_published(
                root, {**state, "instance": current.get("old_instance")}, gap, state["boot"]
            ):
                _reject("BINDING_CHANGED")
            gap_path = (
                root / ".secrets/nexus-agent-paper" / f"recovery-activation-{UUID(gap['id'])}.json"
            )
            _, gap_hash = _read(gap_path)
            skipped.append(
                {
                    "attempt": gap["id"],
                    "receipt_hash": gap_hash,
                    "receipt_ns": gap_path.stat().st_mtime_ns,
                }
            )
        path = (
            root / ".secrets/nexus-agent-paper" / f"recovery-activation-{UUID(previous['id'])}.json"
        )
        _, digest = _read(path)
        if (
            digest != parent["source_receipt"]
            or path.stat().st_mtime_ns != parent["source_exit_ns"]
            or current.get("runtime_mode") != "monitor_only"
        ):
            _reject("BINDING_CHANGED")
        current_path = (
            root / ".secrets/nexus-agent-paper" / f"recovery-activation-{UUID(current['id'])}.json"
        )
        links.append(
            {
                "attempt": current,
                "parent": parent,
                "exit_ns": current_path.stat().st_mtime_ns,
                "skipped": skipped,
            }
        )
        instance = current.get("old_instance")
        current = previous
    base_state = {**state, "active_attempt": current, "instance": instance}
    archived = _archived_monitor_proof(root, base_state, current, state["boot"])
    if archived is None or archived[0]["version"] not in (6, 7):
        if links:
            _reject("BINDING_CHANGED")
        return None
    _verify_monitor_activation_instance(root, current, instance, clean_stop=True)
    ancestry = archived_synthesis_ancestry(root, base_state, current)
    if archived[0]["version"] == 6:
        ancestry["root_exit_hash"] = archived[0]["capture"]["producer"]["receipt_sha256"]
    if any(link["parent"]["root_digest"] != ancestry["root_digest"] for link in links):
        _reject("BINDING_CHANGED")
    path = root / ".secrets/nexus-agent-paper" / f"recovery-activation-{UUID(current['id'])}.json"
    base_exit_ns = path.stat().st_mtime_ns
    source = root / ".secrets/nexus-agent-paper" / f"recovery-activation-{UUID(attempt['id'])}.json"
    _, source_hash = _read(source)
    return {
        "ancestry": ancestry,
        "base_attempt": current,
        "base_exit_ns": base_exit_ns,
        "links": list(reversed(links)),
        "next_parent": {
            "source_attempt": attempt["id"],
            "source_receipt": source_hash,
            "source_exit_ns": source.stat().st_mtime_ns,
            "root_digest": ancestry["root_digest"],
        },
    }


def archived_synthesis_ancestry(root, state, attempt):
    """Read historical ancestry only. The caller must independently verify its active instance."""
    archived = _archived_monitor_proof(root, state, attempt, state["boot"])
    if archived is None:
        return None
    parent, parent_digest = archived
    if parent["version"] in (8, _MONITOR_V9, _IDLE_SUCCESSOR):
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
        _verify_monitor_activation_instance(
            root,
            first_attempt,
            first_state["instance"],
            clean_stop=link.get("clean_root") is True,
        )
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
        **(
            {"root_exit_hash": root_proof["capture"]["producer"]["receipt_sha256"]}
            if parent.get("monitor_synthesis_successor", {}).get("clean_root")
            else {}
        ),
        **(
            {"clean_root": True}
            if parent.get("monitor_synthesis_successor", {}).get("clean_root")
            else {}
        ),
    }


def _validate_original(root, state, pointer):
    evidence, digest = _read(_proof_path(root, pointer["attempt_id"]))
    return _validate_original_evidence(root, state, pointer, evidence, digest, _target(evidence))


def _validate_original_evidence(root, state, pointer, evidence, digest, target):
    _check_schema_binding(evidence, state, pointer, target)
    if evidence["version"] == 3 or _pending_monitor(evidence):
        _validate_pending_proof(root, state, pointer, evidence, digest)
        return evidence
    producer = evidence.get("capture", {}).get("producer", {})
    expected_config = producer.get("config_hash")
    if evidence["version"] == 4:
        _read_source_environment(root, pointer["attempt_id"], expected_config)
    if evidence["version"] == 4 and pointer.get("target_binding") is not None:
        expected_config = target["config_hash"]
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
    if evidence["version"] == _IDLE_SUCCESSOR:
        _idle_cursor(state, producer["active_attempt"], pointer)
        _idle_origin(root, state, evidence)
    if (evidence["version"] == 8 or _sealed_repeat(evidence)) and (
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


def _monitor_pending_shape(evidence):
    """The pending variant is only the first unconfirmed monitor consumer of a v6 exit."""
    capture = evidence["capture"]
    producer = capture["producer"]
    observed = evidence["observed_readiness"]
    if (
        set(evidence)
        != {
            "version",
            "kind",
            "capture",
            "observed_readiness",
            "parent_health_observed",
            "historical_effects",
            "business_disposition",
            "execution_locked",
            "replay_authorized",
            "monitor_only_origin",
            "monitor_research_exit_at",
        }
        or evidence.get("kind") != "pending_monitor_exit"
        or not isinstance(producer.get("pending_attempt"), dict)
        or producer.get("active_attempt", {}).get("runtime_mode") != "research_only"
        or evidence.get("parent_health_observed") is not False
        or set(capture) != {"producer", "exit_code", "reconciliation_revision"}
        or producer.get("schema") != _MONITOR_SCHEMA
        or producer.get("project") != "nexus-fosun-live"
        or type(capture.get("exit_code")) is not int
        or capture["exit_code"] != 1
        or not re.fullmatch(r"[a-f0-9]{40}", str(capture.get("reconciliation_revision")))
        or not re.fullmatch(r"[a-f0-9]{64}", str(observed.get("scope_hash")))
        or observed.get("status") != "monitor_only"
        or observed.get("paid_dispatch_ready") is not False
        or observed.get("migration_head") != _MONITOR_SCHEMA
        or observed.get("blocking_codes") != []
        or observed.get("execution_locked") is not True
        or observed.get("external_requests") != 0
    ):
        _reject("PROOF_INVALID")


def _pending_exit_at(root, producer):
    attempt = producer["pending_attempt"]
    path = root / ".secrets/nexus-agent-paper" / f"recovery-activation-{UUID(attempt['id'])}.json"
    first = path.lstat()
    receipt, digest = _terminal_receipt(root, attempt)
    if (
        receipt != producer["pending_receipt"]
        or digest != producer["pending_receipt_sha256"]
        or receipt.get("exit_stage") != "host_loop"
        or receipt.get("exit_code") != "AGENT_PAPER_LOOP_RESULT_UNKNOWN"
        or _stable_stat(path.lstat()) != _stable_stat(first)
    ):
        _reject("BINDING_CHANGED")
    return first.st_mtime


def _require_pending_day(capture):
    producer = capture["producer"]
    started, ended, now = (
        producer["pending_attempt"]["at"],
        producer["pending_exit_at"],
        time.time(),
    )
    if not (0 < started <= ended <= now and started // 86400 == now // 86400):
        _reject("BINDING_CHANGED")


def _verified_monitor_parent(root, capture, evidence=None):
    """Check A and B against the original release. Only Q pins the successor HEAD."""
    producer = capture["producer"]
    source, pending = producer["prior_state"], producer["pending_attempt"]
    active, pointer = source["active_attempt"], source["exit_reconciliation"]
    parent = _bound_proof(root, source)
    if (
        parent["version"] != 6
        or source["project"] != "nexus-fosun-live"
        or source["schema"] != _MONITOR_SCHEMA
        or any(
            producer[k] != source[k]
            for k in (
                "root",
                "env_file",
                "project",
                "schema",
                "config_hash",
                "boot",
                "instance",
                "active_attempt",
            )
        )
        or source.get("attempt") != pending
        or active["id"] == pending["id"]
        or source["attempts"][-2:] != [active, pending]
        or source["attempts"].count(active) != 1
        or source["attempts"].count(pending) != 1
        or set(pending)
        != {
            "id",
            "at",
            "boot",
            "exit_reconciliation_sha256",
            "generation",
            "old_exit",
            "old_instance",
            "revision",
            "runtime_mode",
        }
        or active.get("runtime_mode") != "research_only"
        or pending.get("runtime_mode") != "monitor_only"
        or active["boot"] != source["boot"]
        or pending["boot"] != source["boot"]
        or not (
            active["revision"]
            == source["revision"]
            == pending["revision"]
            == parent["capture"]["reconciliation_revision"]
        )
        or pointer.get("attempt_id") != active["id"]
        or pointer.get("consumed_by") != pending["id"]
        or pointer.get("registration_retired") is not True
        or pointer.get("retirement_requested") is not True
        or pending.get("old_exit") is not None
        or any(
            item.get("attempt_id") in (active["id"], pending["id"])
            or item.get("consumed_by") == pending["id"]
            for item in source.get("exit_reconciliation_history", [])
        )
        or any(
            item.get("attempt_id") == pending["id"]
            for item in source.get("attempt_resolutions", [])
        )
        or type(capture.get("exit_code")) is not int
        or capture["exit_code"] != 1
        or not re.fullmatch(r"[a-f0-9]{40}", str(capture.get("reconciliation_revision")))
    ):
        _reject("BINDING_CHANGED")
    _validate_consumption_binding(root, source, pending)
    original_receipt, original_hash = _terminal_receipt(root, active)
    if (
        original_hash != parent["capture"]["producer"]["receipt_sha256"]
        or original_receipt["pid"] != source["instance"]["pid"]
        or original_receipt["process_started"] != source["instance"]["started"]
        or _pending_exit_at(root, producer) != producer["pending_exit_at"]
        or not (
            active["at"]
            <= parent["monitor_research_exit_at"]
            <= pending["at"]
            <= producer["pending_exit_at"]
        )
        or pending["at"] // 86400 != producer["pending_exit_at"] // 86400
        or evidence is not None
        and (
            evidence["monitor_only_origin"] != parent["monitor_only_origin"]
            or evidence["monitor_research_exit_at"] != parent["monitor_research_exit_at"]
            or evidence["observed_readiness"]["scope_hash"]
            != parent["observed_readiness"].get("scope_hash")
        )
    ):
        _reject("BINDING_CHANGED")
    return parent


def pending_monitor_origin(root, capture):
    """Pass separately verified A/B facts to the engine without changing either attempt."""
    parent = _verified_monitor_parent(root, capture)
    _require_pending_day(capture)
    producer = capture["producer"]
    return (
        {
            **producer["active_attempt"],
            "verified_exit_hash": parent["capture"]["producer"]["receipt_sha256"],
            "verified_pending_monitor": dict(producer["pending_attempt"]),
            "verified_pending_exit_hash": producer["pending_receipt_sha256"],
            "verified_pending_exit_at": producer["pending_exit_at"],
        },
        parent["monitor_only_origin"],
        parent["monitor_research_exit_at"],
    )


def _check_monitor_history(state, pointer, source, capture):
    """Q resolution is append-only. One C may consume it, with no further retries."""
    attempts, previous = state["attempts"], source["attempts"]
    history, prior = (
        state.get("exit_reconciliation_history", []),
        source.get("exit_reconciliation_history", []),
    )
    resolutions, old = state.get("attempt_resolutions", []), source.get("attempt_resolutions", [])
    pending, consumed_by = source["attempt"], pointer.get("consumed_by")
    if (
        attempts[: len(previous)] != previous
        or history[: len(prior)] != prior
        or len(history) <= len(prior)
        or resolutions[: len(old)] != old
        or len(resolutions) <= len(old)
        or history[len(prior)].get("consumed_by") != pending["id"]
        or "confirmed_instance" in history[len(prior)]
        or resolutions[len(old)].get("attempt_id") != pending["id"]
        or history[len(prior)].get("archived_at") != resolutions[len(old)].get("observed_at")
        or not capture["producer"]["pending_exit_at"] <= resolutions[len(old)]["observed_at"]
        or any(item.get("consumed_by") == pending["id"] for item in history[len(prior) + 1 :])
    ):
        _reject("PROOF_INVALID")
    successors = attempts[len(previous) :]
    recorded = [item for item in history if item.get("attempt_id") == pending["id"]]
    if consumed_by is None:
        if successors or recorded or state.get("attempt") is not None:
            _reject("PROOF_INVALID")
        return
    if not successors:
        _reject("PROOF_INVALID")
    successor = successors[0]
    if (
        successor["id"] != consumed_by
        or successor.get("runtime_mode") != "monitor_only"
        or set(successor) != set(pending)
        or successor["boot"] != source["boot"]
        or successor["revision"] != capture["reconciliation_revision"]
        or successor["generation"] != pointer.get("enable_generation")
        or successor.get("old_instance") != source["instance"]
        or successor.get("old_exit") not in (None, capture["exit_code"])
        or successor.get("exit_reconciliation_sha256") != pointer["evidence_sha256"]
        or successor["at"] < resolutions[len(old)]["observed_at"]
        or successor["at"] // 86400 != pending["at"] // 86400
        or (
            recorded != [pointer]
            if recorded
            else (len(successors) != 1 or state.get("attempt") != successor)
        )
    ):
        _reject("BINDING_CHANGED")


def _capture_pending_exit(service, recovery, root, env_file, project, state):
    attempt = state["attempt"]
    current = recovery.binding(service, root, env_file, project)
    if (
        state.get("unconfirmed_exit") is not None
        or not isinstance(state.get("schema"), str)
        or (
            state["schema"] not in _PENDING_POLICIES
            and not (
                state["schema"] == _MONITOR_SCHEMA
                and project == "nexus-fosun-live"
                and isinstance(attempt, dict)
                and attempt.get("runtime_mode") == "monitor_only"
                and isinstance(state.get("active_attempt"), dict)
                and state["active_attempt"].get("runtime_mode") == "research_only"
                and state.get("rejected_start") is None
                and not state.get("stopped_confirmed")
            )
        )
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
    if state["schema"] == _MONITOR_SCHEMA and _bound_proof(root, state)["version"] != 6:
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
    capture = {
        "producer": producer,
        "exit_code": exit_code,
        "reconciliation_revision": service._checkout_revision(root),
    }
    if state["schema"] == _MONITOR_SCHEMA:
        producer["pending_exit_at"] = _pending_exit_at(root, producer)
        pending_monitor_origin(root, capture)
    return capture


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
    if _pending_monitor(evidence):
        _verified_monitor_parent(root, evidence["capture"], evidence)
        _check_monitor_history(state, pointer, source, evidence["capture"])
    else:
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
    service, recovery, root, env_file, project, *, capture, readiness, check_only, monitor=None
):
    source_schema = capture["producer"].get("schema")
    if (
        not isinstance(source_schema, str)
        or (
            source_schema not in _PENDING_POLICIES
            if monitor is None
            else source_schema != _MONITOR_SCHEMA
        )
        or readiness.get("migration_head") != source_schema
    ):
        _reject("SCHEMA_MISMATCH")
    if capture_exit(service, recovery, root, env_file, project) != capture:
        _reject("BINDING_CHANGED")
    version = 3 if monitor is None else _MONITOR_V9
    if monitor is not None:
        _, origin, exited_at = pending_monitor_origin(root, capture)
        if monitor != (origin, exited_at):
            _reject("BINDING_CHANGED")
        candidate = {
            "version": version,
            "kind": "pending_monitor_exit",
            "capture": capture,
            "observed_readiness": readiness,
            "parent_health_observed": False,
            "historical_effects": "not_determined",
            "business_disposition": "unchanged",
            "execution_locked": True,
            "replay_authorized": False,
            "monitor_only_origin": origin,
            "monitor_research_exit_at": exited_at,
        }
        _target(candidate)
        _verified_monitor_parent(root, capture, candidate)
    attempt = capture["producer"]["pending_attempt"]
    target = _proof_path(root, attempt["id"])
    existing = target.exists() or target.is_symlink()
    if existing:
        evidence, digest = _read_publication(target, capture, repair=False)
        if evidence.get("version") != version:
            _reject("PROOF_INVALID")
        if monitor is not None:
            if evidence["capture"] != capture:
                _reject("BINDING_CHANGED")
            _verified_monitor_parent(root, capture, evidence)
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
        if _read_publication(target, capture, repair=True) != (evidence, digest):
            _reject("PROOF_INVALID")
        _sync(target)
        _sync(target.parent)
    elif monitor is not None:
        _publish(target, candidate)
        evidence, digest = _read(target)
        if evidence != candidate:
            _reject("PROOF_INVALID")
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
    if monitor is not None:
        _require_pending_day(capture)
        if state.get("attempt") is not None and (
            _capture_pending_exit(service, recovery, root, env_file, project, state) != capture
        ):
            _reject("BINDING_CHANGED")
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
    if monitor is not None:
        if (
            recovery.read(root) != state
            or capture_exit(service, recovery, root, env_file, project) != capture
        ):
            _reject("BINDING_CHANGED")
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
    proof = _bound_proof(root, state)
    version = proof["version"]
    if (_pending_monitor(proof) or version == _IDLE_SUCCESSOR) and (
        reason != "SUCCESSOR_ACTIVATED" or confirmed_instance is None
    ):
        _reject("STATE_INVALID")
    validate_pending_activation(root, state, attempt)
    _validate_sealed_exit_successor(root, state, proof)
    if version == _IDLE_SUCCESSOR:
        _verify_monitor_activation_instance(root, attempt, confirmed_instance, active_only=True)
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
