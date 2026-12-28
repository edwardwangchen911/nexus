"""Bind a published, idle split exit to the original receipts and restored snapshots.

This supplements the managed v6 exit. It cannot manufacture a clean stop or
grant a research startup. The manager owns the boot, process and launch checks.
"""

import hashlib
import json
import os
import re
import stat
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

_HELD = "published_held_v2"
OBSERVED = "published_observed_exit_v3"
HELD_OBSERVED = "published_held_observed_v4"
INTERRUPTED = "published_interrupted_observed_v5"
_POST_375 = "research_only_375_exit1_post_only"

_INVALID = "AGENT_PAPER_RECOVERY_SCOPE_INVALID"


def _read(path: Path) -> tuple[dict[str, Any], str]:
    info = path.lstat()
    if (
        path.resolve(strict=True) != path
        or not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.getuid()
        or info.st_nlink != 1
        or info.st_mode & 0o077
        or not 0 < info.st_size <= 1_000_000
    ):
        raise ValueError(_INVALID)
    data = path.read_bytes()
    doc = json.loads(data)
    after = path.lstat()
    if (
        not isinstance(doc, dict)
        or info[:7] != after[:7]
        or info.st_ctime_ns != after.st_ctime_ns
        or info.st_mtime_ns != after.st_mtime_ns
    ):
        raise ValueError(_INVALID)
    return doc, hashlib.sha256(data).hexdigest()


def _snapshot(root: Path, item: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    name = item["directory"]
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{1,100}", name):
        raise ValueError(_INVALID)
    folder = root / "outputs/backups" / name
    manifest, digest = _read(folder / "deployment-manifest.json")
    tables, fingerprint = _read(folder / "table-digests.json")
    receipt = json.loads(item["readback"])
    verified = hashlib.sha256(item["readback"].encode()).hexdigest()
    if (
        manifest["schema"] != "0162_sdk_astra_budget"
        or manifest["table_count"] != len(tables)
        or manifest["table_digests_sha256"] != fingerprint
        or receipt["table_content_exact"] is not True
        or receipt["object_references_exact"] is not True
        or receipt["snapshot_utc"] != manifest["snapshot_utc"]
        or receipt["manifest_sha256"] != digest
        or item["manifest"] != digest
        or item["restore"] != verified
    ):
        raise ValueError(_INVALID)
    return manifest, tables


def _held_witness(
    token: dict[str, Any],
    frozen: dict[str, Any],
    after: dict[str, Any],
    binding: dict[str, Any],
    identity: str,
    child: dict[str, Any],
    child_hash: str,
) -> dict[str, Any]:
    """Keep the two live observations distinct from a post-crash recovery."""
    interrupted = token["contract"] == INTERRUPTED
    if interrupted:
        if (
            frozen["source_receipt_kind"] != _POST_375
            or after["source_receipt_kind"] != _POST_375
            or "held_after" in token
        ):
            raise ValueError(_INVALID)
    elif (
        frozen["source_receipt_kind"] != "research_only_held_before_stop"
        or after["source_receipt_kind"] != "research_only_held_after_stop"
    ):
        raise ValueError(_INVALID)
    if (
        after["child_exit_sha256"] != child_hash
        or type(after["exit_status"]) is not int
        or after["exit_status"] not in ((1, 75) if token["contract"] == _HELD else (1,))
        or len({token[k]["directory"] for k in ("before", "frozen", "stopped")}) != 3
    ):
        raise ValueError(_INVALID)
    documents = {}
    witnesses = ("held_process",) if interrupted else ("held_process", "held_after")
    for name in ("held", *witnesses):
        raw = token[name]
        key = name + "_sha256"
        if not (
            type(raw) is str
            and 0 < len(raw) <= 16384
            and frozen[key] == after[key] == hashlib.sha256(raw.encode()).hexdigest()
        ):
            raise ValueError(_INVALID)
        document = json.loads(raw)
        if type(document) is not dict:
            raise ValueError(_INVALID)
        documents[name] = document
    hold = documents["held"]
    prior = hold["prior"]
    if (
        type(prior) is not dict
        or prior["stage"] != "research_only_startup"
        or prior["reason"] != "RESEARCH_ONLY_ACTIVE"
        or prior["consecutive"] != 0
        or prior["total"] != 0
        or prior["pause_outcome"] is not None
        or prior["notifications_allowed"] is not False
        or prior["split_identity"] != identity
        or prior["operation_id"] != binding["attempt"]
        or prior["sealed_history"] != token["prior_seal"]
        or prior["started"] != binding["started"]
        or not prior["version"].endswith(binding["revision"])
        or hold["next_slot_only"] is not False
        or hold
        != dict(
            prior,
            stage="astra_admission",
            reason="RESEARCH_PROCESS_UNAVAILABLE",
            held_at=hold["held_at"],
            next_slot_only=False,
            total=1,
            consecutive=1,
            prior=prior,
        )
    ):
        raise ValueError(_INVALID)

    def stamp(raw: str) -> datetime:
        value = datetime.fromisoformat(raw)
        if value.tzinfo != UTC:
            raise ValueError(_INVALID)
        return value

    held = stamp(hold["held_at"])
    snapshot = stamp(frozen["snapshot_utc"])
    if not stamp(binding["started"]) <= stamp(prior["recorded_at"]) <= held < snapshot:
        raise ValueError(_INVALID)
    first = documents["held_process"]["first_pulse"]
    if type(first) is not str or not re.fullmatch("[a-f0-9]{64}", first):
        raise ValueError(_INVALID)
    for key in witnesses:
        doc = documents[key]
        pulse = doc["receipt"]
        checked = stamp(doc["checked_at"])
        seen = stamp(pulse["updated_at"])
        if (
            pulse
            != dict(
                version=1,
                attempt_id=binding["attempt"],
                revision=binding["revision"],
                parent_pid=binding["parent"],
                child_pid=binding["child"],
                state="held",
                updated_at=pulse["updated_at"],
            )
            or doc["identity"] != identity
            or doc["first_pulse"] != first
            or doc["observed"] != [binding["child"], binding["parent"], os.getuid(), "Z"]
            or type(doc["direct_descendants"]) is not int
            or doc["direct_descendants"] != 0
            or not 0 <= (checked - seen).total_seconds() < 20
            or not held <= seen <= checked <= stamp(child["updated_at"])
            or (checked >= snapshot if key == "held_process" else seen <= snapshot)
        ):
            raise ValueError(_INVALID)
    return {"contract": _HELD, "held": hold}


def _observed_exit(
    token: dict[str, Any],
    root: Path,
    binding: dict[str, Any],
    identity: str,
    child: dict[str, Any],
    exited_at: datetime,
    before: dict[str, Any],
    initial: dict[str, Any],
    stamp: str,
) -> dict[str, object]:
    """Post-exit evidence only. Never infer a live witness or a clean stop."""
    after, stopped = _snapshot(root, token["stopped"])

    def document(name: str, key: str) -> dict[str, Any]:
        raw = token[name]
        if type(raw) is not str or hashlib.sha256(raw.encode()).hexdigest() != after[key]:
            raise ValueError(_INVALID)
        result = json.loads(raw)
        if type(result) is not dict:
            raise ValueError(_INVALID)
        return result

    baseline = document("manager", "source_receipt_sha256")
    hold = document("held", "held_sha256")
    exit_record = document("capture", "exit_capture_sha256")
    acceptance = document("accepted", "accepted_readback_sha256")
    monitor = document("monitor", "consumed_monitor_exit_sha256")
    prior = hold["prior"]
    active = baseline["active_attempt"]
    attempts = baseline["attempts"]
    if len(attempts) != 373 or not baseline["exit_reconciliation_history"]:
        raise ValueError(_INVALID)
    previous = attempts[-2]
    predecessor = baseline["exit_reconciliation_history"][-1]

    def at(st: str) -> datetime:
        value = datetime.fromisoformat(st)
        if value.tzinfo != UTC:
            raise ValueError(_INVALID)
        return value

    if (
        "frozen" in token
        or after["source_receipt_kind"] != "research_only_373_exit1_post_only"
        or after["post_only"] is not True
        or after["explicit_prestop_snapshot"] is not False
        or after["source_backup_sha256"] != token["before"]["manifest"]
        or after["source_restore_receipt_sha256"] != token["before"]["restore"]
        or after["authority_digest"] != before["authority_digest"]
        or not after["source_revision"]
        == binding["revision"]
        == acceptance["revision"]
        == baseline["revision"]
        or not after["split_binding_sha256"] == identity == exit_record["binding"]
        or not after["activation_receipt_sha256"] == token["exit"] == exit_record["activation"]
        or not after["child_exit_sha256"] == token["child"] == exit_record["child"]
        or not after["exit_status"] == exit_record["exit_status"] == 1
        or type(after["exit_status"]) is not int
        or type(exit_record["exit_status"]) is not int
        or after["manager_original_sha256"] != exit_record["manager"]
        or at(exit_record["observed_at"]) != exited_at
        or not baseline["desired"] == after["source_desired"] == exit_record["desired"] == "enabled"
        or baseline["reason"] != "EXIT_UNCLASSIFIED"
        or baseline["stopped_confirmed"] is not False
        or any(baseline.get(k) for k in ("attempt", "unconfirmed_exit", "exit_reconciliation"))
        or acceptance["advanced"] is not True
        or acceptance["child_report_advanced"] is not True
        or acceptance["distinct_research_child"] is not True
        or active != attempts[-1]
        or active["id"] != binding["attempt"]
        or not baseline["boot"]
        == active["boot"]
        == binding["boot"]
        == previous["boot"]
        == monitor["boot"]
        or not baseline["generation"] == active["generation"] == binding["generation"]
        or not active["revision"]
        == previous["revision"]
        == monitor["revision"]
        == binding["revision"]
        or active["runtime_mode"] != "research_only"
        or previous["runtime_mode"] != "monitor_only"
        or previous["generation"] != monitor["generation"]
        or not previous["id"] == monitor["attempt_id"] == predecessor["consumed_by"]
        or predecessor["attempt_id"] != attempts[-3]["id"]
        or predecessor["archive_reason"] != "SUCCESSOR_ACTIVATED"
        or not after["source_proof_v6_sha256"]
        == previous["exit_reconciliation_sha256"]
        == predecessor["evidence_sha256"]
        or monitor["phase"] != "exited"
        or monitor["reason"] != "stop_requested"
        or prior["stage"] != "research_only_startup"
        or prior["reason"] != "RESEARCH_ONLY_ACTIVE"
        or prior["operation_id"] != active["id"]
        or prior["split_identity"] != identity
        or prior["started"] != binding["started"]
        or prior["notifications_allowed"] is not False
        or prior["pause_outcome"] is not None
        or prior["consecutive"] != 0
        or prior["total"] != 0
        or prior["source_hold"] != active["clean_monitor_stop_hold"]
        or prior["clean_stop"] != active["clean_monitor_stop"]
        or not prior["sealed_history"] == active["clean_monitor_seal"] == token["prior_seal"]
        or hold
        != dict(
            prior,
            stage="astra_admission",
            reason="RESEARCH_PROCESS_UNAVAILABLE",
            held_at=hold["held_at"],
            next_slot_only=False,
            prior=prior,
            total=1,
            consecutive=1,
        )
        or not at(before["snapshot_utc"])
        < at(binding["started"])
        <= at(prior["recorded_at"])
        <= at(hold["held_at"])
        <= at(child["updated_at"])
        <= exited_at
        < at(after["snapshot_utc"])
        <= datetime.now(UTC)
        or initial.keys() != stopped.keys()
    ):
        raise ValueError(_INVALID)
    return dict(
        contract=OBSERVED,
        proof=stamp,
        split_identity=identity,
        started_at=binding["started"],
        before_tables=initial,
        frozen_tables=stopped,
        snapshot_at=after["snapshot_utc"],
        before_at=before["snapshot_utc"],
        held=hold,
        previous=previous["id"],
    )


def load_idle_exit(
    *,
    account: UUID,
    attempt: UUID,
    revision: str,
    exit_hash: str | None,
    exited_at: datetime,
    binding_seal: str | None,
    root: Path | None = None,
) -> dict[str, object] | None:
    """Absence preserves the existing execution-loss procedure. Invalid is a hard stop."""
    root = root or Path.cwd()
    folder = root / ".secrets/nexus-agent-paper"
    proof = folder / f"split-idle-{attempt}.json"
    if not os.path.lexists(proof):
        return None
    try:
        token, stamp = _read(proof)
        receipt = folder / f"recovery-activation-{attempt}.json"
        original, original_hash = _read(receipt)
        binding, identity = _read(folder / f"research-process-{attempt}.binding")
        child, child_hash = _read(folder / f"research-process-{attempt}.json")
        # finish(stop_unconfirmed) records no exception diagnostic. Its real
        # status must also match launchd and the independent post-stop restore.
        unconfirmed = (
            token["contract"] == _HELD
            and "exit_stage" not in original
            and "exit_code" not in original
        )
        if (
            token["contract"]
            not in ("published_idle_v1", _HELD, OBSERVED, HELD_OBSERVED, INTERRUPTED)
            or not original_hash == token["exit"] == exit_hash
            or token["prior_seal"] != binding_seal
            or datetime.fromtimestamp(receipt.stat().st_mtime, UTC) != exited_at
            or original["phase"] != "exited"
            or original["reason"] != "unclassified"
            or (
                not unconfirmed
                and (
                    original["exit_stage"] != "host_loop"
                    or original["exit_code"] != "AGENT_PAPER_LOOP_RESULT_UNKNOWN"
                )
            )
            or (unconfirmed and os.path.lexists(receipt.with_suffix(".write-pending")))
            or not original["attempt_id"]
            == binding["attempt"]
            == child["attempt_id"]
            == str(attempt)
            or not original["revision"] == binding["revision"] == child["revision"] == revision
            or original["generation"] != binding["generation"]
            or original["boot"] != binding["boot"]
            or binding["account"] != str(account)
            or not original["pid"] == binding["parent"] == child["parent_pid"]
            or original["process_started"] != binding["parent_start"]
            or not child["child_pid"] == binding["child"] != binding["parent"]
            or child["state"] != "unknown"
            or child_hash != token["child"]
            or identity != token["binding"]
            or hashlib.sha256((root / "infra/.env.local").read_bytes()).hexdigest()
            != binding["config"]
        ):
            raise ValueError(_INVALID)
        for pid in (binding["parent"], binding["child"]):
            if type(pid) is not int or pid <= 1:
                raise ValueError(_INVALID)
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                continue
            raise ValueError(_INVALID)
        before, initial = _snapshot(root, token["before"])
        if token["contract"] == OBSERVED:
            return _observed_exit(
                token, root, binding, identity, child, exited_at, before, initial, stamp
            )
        frozen, snapshot = _snapshot(root, token["frozen"])
        after, stopped = _snapshot(root, token["stopped"])
        interrupted = token["contract"] == INTERRUPTED
        if interrupted != (frozen.get("source_receipt_kind") == _POST_375) or "exit_kind" in token:
            raise ValueError(_INVALID)
        # V4 uses the v2 witness shape but also verifies the full succession.
        # Relabelling the token cannot remove the extra signed obligations.
        if (
            "monitor_file_identity" in frozen
            and "activation_file_identity" in frozen
            and token["contract"] != HELD_OBSERVED
        ):
            raise ValueError(_INVALID)
        if (
            frozen["source_backup_sha256"] != token["before"]["manifest"]
            or frozen["source_restore_receipt_sha256"] != token["before"]["restore"]
            or not frozen["source_revision"] == after["source_revision"] == revision
            or frozen["activation_receipt_sha256"]
            != (original_hash if interrupted else token["active_receipt"])
            or json.loads(token["active"])
            != {
                **{
                    key: value
                    for key, value in original.items()
                    if key not in ("exit_code", "exit_stage")
                },
                "phase": "activated",
                "reason": "READY",
            }
            or hashlib.sha256(token["active"].encode()).hexdigest() != token["active_receipt"]
            or not frozen["split_binding_sha256"] == after["split_binding_sha256"] == identity
            or after["activation_receipt_sha256"] != original_hash
            or (
                token["contract"] == "published_idle_v1"
                and frozen["healthy_sha256"] != after["healthy_sha256"]
            )
            or not initial.keys() == snapshot.keys() == stopped.keys()
            or any(
                snapshot[t] != stopped[t]
                for t in snapshot
                if t not in {"worker_heartbeats", "used_nonces"}
            )
            or not datetime.fromisoformat(before["snapshot_utc"])
            < datetime.fromisoformat(binding["started"])
            <= datetime.fromisoformat(child["updated_at"])
            <= exited_at
            < datetime.fromisoformat(after["snapshot_utc"])
            <= datetime.now(UTC)
        ):
            raise ValueError(_INVALID)
        point = datetime.fromisoformat(frozen["snapshot_utc"])
        if interrupted:
            if not exited_at < point < datetime.fromisoformat(after["snapshot_utc"]):
                raise ValueError(_INVALID)
        elif (
            not datetime.fromisoformat(binding["started"])
            <= point
            <= datetime.fromisoformat(child["updated_at"])
        ):
            raise ValueError(_INVALID)
        extra = (
            _held_witness(token, frozen, after, binding, identity, child, child_hash)
            if token["contract"] in (_HELD, HELD_OBSERVED, INTERRUPTED)
            else {}
        )
        if token["contract"] == _HELD:
            if (after["exit_status"] == 75) != unconfirmed:
                raise ValueError(_INVALID)
            if unconfirmed:
                extra.update(exit_status=75, calendar=binding["calendar"])
        if token["contract"] in (HELD_OBSERVED, INTERRUPTED):
            from nexus.ops.split_held_observed import verify_held_observed

            if os.path.lexists(receipt.with_suffix(".write-pending")):
                raise ValueError(_INVALID)
            extra.update(
                verify_held_observed(
                    token=token,
                    binding=binding,
                    original=original,
                    held=extra["held"],
                    before=before,
                    frozen=frozen,
                    stopped=after,
                    exited_at=exited_at,
                )
            )
            extra["contract"] = token["contract"]
        return dict(
            **extra,
            proof=stamp,
            split_identity=identity,
            started_at=binding["started"],
            before_tables=initial,
            frozen_tables=snapshot,
            snapshot_at=frozen["snapshot_utc"],
            before_at=before["snapshot_utc"],
        )
    except (ValueError, TypeError, KeyError, OSError, OverflowError, AttributeError, IndexError):
        raise ValueError(_INVALID) from None


def load_held_stop_75(root: Path, producer: dict[str, Any]) -> str:
    """Verify the original held pair after shutdown. Never grants a clean stop."""
    attempt = producer["active_attempt"]
    key = UUID(attempt["id"])
    folder = root / ".secrets/nexus-agent-paper"
    binding, _ = _read(folder / f"research-process-{key}.binding")
    receipt = folder / f"recovery-activation-{key}.json"
    if (
        attempt["runtime_mode"] != "research_only"
        or not binding["boot"] == attempt["boot"] == producer["boot"]
        or binding["generation"] != attempt["generation"]
        or producer["instance"] != dict(pid=binding["parent"], started=binding["parent_start"])
    ):
        raise ValueError(_INVALID)
    proof = load_idle_exit(
        account=UUID(binding["account"]),
        attempt=key,
        revision=attempt["revision"],
        exit_hash=producer["receipt_sha256"],
        binding_seal=attempt["clean_monitor_seal"],
        exited_at=datetime.fromtimestamp(receipt.stat().st_mtime, UTC),
        root=root,
    )
    if proof is None or proof.get("exit_status") != 75:
        raise ValueError(_INVALID)
    return str(proof["proof"])


def idle_origin(direct: str, proof: dict[str, object]) -> str:
    from nexus.jobs.models import job_input_hash

    contract = proof.get("contract", "published_idle_v1")
    if contract not in ("published_idle_v1", _HELD, OBSERVED, HELD_OBSERVED, INTERRUPTED):
        raise ValueError(_INVALID)
    return job_input_hash({"contract": contract, "origin": direct, "proof": proof["proof"]})
