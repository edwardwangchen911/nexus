"""Read the 373 → 374 → 375 originals. This neither retires nor consumes a receipt."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

_INVALID = "AGENT_PAPER_RECOVERY_SCOPE_INVALID"
type Document = dict[str, Any]


def _same(actual: object, *expected: object) -> None:
    # JSON treats booleans and integers as different evidence.
    encoded = _canonical(actual)
    if any(_canonical(other) != encoded for other in expected):
        raise ValueError(_INVALID)


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def _digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _sha(value: str) -> str:
    if not re.fullmatch(r"[a-f0-9]{64}", value):
        raise ValueError(_INVALID)
    return value


def _manager_hash(doc: Document) -> str:
    # The manager's source file includes spaces and a newline. A backup
    # baseline is compact JSON and has a distinct, independently checked hash.
    return _digest((json.dumps(doc, sort_keys=True) + "\n").encode())


def _utc(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo != UTC:
        raise ValueError(_INVALID)
    return stamp


def _epoch(value: float) -> datetime:
    if type(value) not in (float, int) or value <= 0:
        raise ValueError(_INVALID)
    return datetime.fromtimestamp(value, UTC)


def _mtime(value: int) -> datetime:
    if type(value) is not int:
        raise ValueError(_INVALID)
    seconds, ns = divmod(value, 1_000_000_000)
    return _epoch(seconds + ns / 1_000_000_000)


def _file_stamp(identity: list[int], raw: str) -> datetime:
    if (
        type(identity) is not list
        or len(identity) != 5
        or any(type(n) is not int or n <= 0 for n in identity)
        or identity[4] != len(raw.encode())
    ):
        raise ValueError(_INVALID)
    return _mtime(identity[2])


def _unique(items: list[tuple[str, Any]]) -> Document:
    doc = dict(items)
    if len(doc) != len(items):
        raise ValueError(_INVALID)
    return doc


def _document(raw: str, *stamps: str) -> Document:
    if type(raw) is not str or not raw:
        raise ValueError(_INVALID)
    _same(_digest(raw.encode()), *stamps)
    doc = json.loads(raw, object_pairs_hook=_unique)
    if type(doc) is not dict:
        raise ValueError(_INVALID)
    return doc


def _receipt(doc: Document, attempt: Document, *, monitor: bool) -> Document:
    owner = {"pid": doc["pid"], "started": doc["process_started"]}
    if type(owner["pid"]) is not int or owner["pid"] <= 1 or not owner["started"]:
        raise ValueError(_INVALID)
    _same(1, doc["version"])
    _same(attempt["id"], doc["attempt_id"])
    for key in ("boot", "revision", "generation"):
        _same(attempt[key], doc[key])
    _same("exited", doc["phase"])
    if monitor:
        _same("stop_requested", doc["reason"])
        if "exit_stage" in doc or "exit_code" in doc:
            raise ValueError(_INVALID)
    else:
        _same("unclassified", doc["reason"])
        _same("host_loop", doc["exit_stage"])
        _same("AGENT_PAPER_LOOP_RESULT_UNKNOWN", doc["exit_code"])
    return owner


def _history(
    previous: Document,
    live: Document,
    binding: Document,
    before: Document,
    source: Document,
    monitor: Document,
    proof: str,
) -> tuple[Document, Document, Document, Document]:
    attempts = live["attempts"]
    history = live["exit_reconciliation_history"]
    if (
        len(attempts) != 375
        or not history
        or len({str(UUID(item["id"])) for item in attempts}) != len(attempts)
    ):
        raise ValueError(_INVALID)
    origin, limited, active = attempts[-3:]
    archive = history[-1]
    _same(previous["attempts"], attempts[:-2])
    _same(previous.get("exit_reconciliation_history", []), history[:-1])
    _same(previous.get("attempt_resolutions", []), live.get("attempt_resolutions", []))
    _same("research_only_373_exit1_post_only", before["source_receipt_kind"])
    _same(True, before["post_only"])
    _same(False, before["explicit_prestop_snapshot"])
    _same(1, before["exit_status"])
    _same("EXIT_UNCLASSIFIED", previous["reason"])
    _same("DEGRADED_INTAKE_BLOCKED", live["reason"])
    for state in (previous, live):
        _same("enabled", state["desired"])
        _same(False, state["stopped_confirmed"])
        _same("0162_sdk_astra_budget", state["schema"])
        _same("nexus-fosun-live", state["project"])
        _same(binding["config"], state["config_hash"], state["sdk_astra_config_hash"])
        if any(
            state.get(k) is not None
            for k in (
                "attempt",
                "unconfirmed_exit",
                "exit_reconciliation",
                "rejected_start",
                "research_profile_transition",
            )
        ):
            raise ValueError(_INVALID)
    for key in ("root", "env_file"):
        _same(live[key], previous[key])
    _same(origin, previous["active_attempt"])
    _same(previous["revision"], origin["revision"], before["source_revision"])
    _same(previous["generation"], origin["generation"])
    _same(binding["boot"], live["boot"], previous["boot"], limited["boot"])
    _same(binding["revision"], live["revision"], limited["revision"], active["revision"])
    _same(binding["generation"], live["generation"], active["generation"])
    _same(binding["attempt"], active["id"])
    _same(active, live["active_attempt"])
    _same("research_only", origin["runtime_mode"], active["runtime_mode"])
    _same("monitor_only", limited["runtime_mode"])
    _same(previous["instance"], _receipt(source, origin, monitor=False), limited["old_instance"])
    owner = _receipt(monitor, limited, monitor=True)
    _same(owner, active["old_instance"], archive["confirmed_instance"])
    _same(live["instance"], dict(pid=binding["parent"], started=binding["parent_start"]))
    _same("SUCCESSOR_ACTIVATED", archive["archive_reason"])
    _same(origin["id"], archive["attempt_id"])
    _same(limited["id"], archive["consumed_by"])
    _same(limited["generation"], archive["enable_generation"])
    _same(limited, archive["consumer_attempt"])
    _same(_sha(proof), limited["exit_reconciliation_sha256"], archive["evidence_sha256"])
    if active.get("exit_reconciliation_sha256") is not None or any(
        entry.get("attempt_id") == origin["id"] or entry.get("consumed_by") == limited["id"]
        for entry in history[:-1]
    ):
        raise ValueError(_INVALID)
    return origin, limited, active, owner


def _exit(
    token: Document,
    live: Document,
    stopped: Document,
    binding: Document,
    original: Document,
    exited_at: datetime,
) -> None:
    closed = _document(token["manager"], stopped["source_receipt_sha256"])
    capture = _document(token["capture"], stopped["exit_capture_sha256"])
    disabled = dict(
        live,
        desired="disabled",
        generation=token["disabled_generation"],
        checked_at=stopped["disabled_checked_at"],
    )
    _same(_manager_hash(disabled), stopped["disabled_manager_sha256"])
    _same(closed, dict(disabled, desired="maintenance", generation=closed["generation"]))
    _same("maintenance", stopped["source_desired"], capture["desired"])
    generations = {state["generation"] for state in (live, disabled, closed)}
    if len(generations) != 3 or any(str(UUID(g)) != g for g in generations):
        raise ValueError(_INVALID)
    _same(_manager_hash(closed), stopped["manager_original_sha256"], capture["manager"])
    _same(token["binding"], capture["binding"])
    _same(token["child"], capture["child"])
    _same(token["exit"], capture["activation"], _manager_hash(original))
    _same(1, capture["exit_status"])
    _same(
        dict.fromkeys(
            (
                "parent_absent",
                "child_absent",
                "descendants_absent",
                "service_inactive",
                "no_runner",
                "no_loaded_agent_work",
            ),
            True,
        ),
        capture["quiescence"],
    )
    # Live Z witnesses never substitute for a post-exit process inspection.
    raw = json.dumps(original, sort_keys=True) + "\n"
    if (
        _file_stamp(capture["receipt_identity"], raw) != exited_at
        or _utc(capture["observed_at"]) != exited_at
        or not _epoch(live["checked_at"]) <= _epoch(disabled["checked_at"]) < exited_at
        or not exited_at + timedelta(seconds=30)
        <= _utc(capture["checked_at"])
        < _utc(stopped["snapshot_utc"])
        or token["activation_file_identity"][:2] == capture["receipt_identity"][:2]
    ):
        raise ValueError(_INVALID)
    _same(closed["instance"], _receipt(original, closed["active_attempt"], monitor=False))
    _same(binding["parent"], original["pid"])


_SOURCE_375 = "2eee0a36c4876186173ae2e2881804052ce6dd58"
_INCIDENT = "62eb3d55e4131f837c2d166b2cb2a01a808a31353910588b3f326a0c269836b8"
_SOURCE_FILES = "dc058dfe26a7ac0842ae91e7acdbf5ddfcc0ef69afc3260d1954ffd20d765747"


def _interrupted(
    token: Document,
    live: Document,
    frozen: Document,
    stopped: Document,
    binding: Document,
    original: Document,
    exited_at: datetime,
) -> None:
    """Two independent post-exit reads, never a fabricated pre-stop observation."""
    if any(
        k in token
        for k in (
            "manager",
            "activation_file_identity",
            "disabled_generation",
            "held_after",
            "exit_kind",
            "stop_intent",
            "stop_reply",
        )
    ):
        raise ValueError(_INVALID)
    _same(_SOURCE_375, binding["revision"])
    _same(2, live["failure_streak"])
    _same(live["instance"], _receipt(original, live["active_attempt"], monitor=False))
    _same(token["exit"], _manager_hash(original))
    held = _document(token["held_process"])
    if not _epoch(live["checked_at"]) <= _utc(held["checked_at"]) < exited_at:
        raise ValueError(_INVALID)
    previous = exited_at + timedelta(seconds=30)
    last_manager = exited_at
    identity = None
    # Both post-exit manager reads bind the same generation. Only the
    # check timestamp can advance. Recreate the second compact file and
    # separately verify its original spaced representation below.
    first = _document(token["frozen_manager"], frozen["source_receipt_sha256"])
    _same(token["frozen_manager"], _canonical(first).decode())
    second = dict(first, checked_at=token["manager_checked_at"])
    _same(_digest(_canonical(second)), stopped["source_receipt_sha256"])
    for index, (closed, meta, proof) in enumerate(
        ((first, frozen, "first_capture"), (second, stopped, "capture")), 1
    ):
        if any(
            k in meta
            for k in (
                "activation_file_identity",
                "disabled_manager_sha256",
                "held_after_sha256",
                "source_exit_kind",
            )
        ):
            raise ValueError(_INVALID)
        capture = _document(token[proof], meta["exit_capture_sha256"])
        _same(
            closed,
            dict(
                live, reason="EXIT_UNCLASSIFIED", failure_streak=0, checked_at=closed["checked_at"]
            ),
        )
        _same(_manager_hash(closed), meta["manager_original_sha256"], capture["manager"])
        _same("enabled", meta["source_desired"], capture["desired"])
        _same("research_only_375_exit1_post_only", meta["source_receipt_kind"])
        _same(index, meta["post_index"])
        _same(True, meta["post_only"], capture["managed_clean"])
        _same(False, meta["explicit_prestop_snapshot"])
        _same(1, meta["exit_status"], capture["exit_status"])
        _same(_SOURCE_375, meta["source_revision"], capture["source_revision"])
        _same(_INCIDENT, token["incident_sha256"], meta["incident_sha256"])
        _same(1, capture["job_last_exit_code"])
        _same("inactive", capture["status"])
        _same(None, capture["job_pid"])
        _same(binding["boot"], capture["boot"])
        _same(live["instance"], capture["instance"])
        _same("com.nexus.agent-paper-loop", capture["label"])
        _same(_SOURCE_FILES, meta["source_code_sha256"], capture["source_code_sha256"])
        _same(token["binding"], capture["binding"])
        _same(token["child"], capture["child"], meta["child_exit_sha256"])
        _same(token["exit"], capture["activation"], meta["activation_receipt_sha256"])
        _same(
            token["active_receipt"], capture["active_receipt_sha256"], meta["active_receipt_sha256"]
        )
        _same(
            dict.fromkeys(
                (
                    "parent_absent",
                    "child_absent",
                    "descendants_absent",
                    "service_inactive",
                    "no_runner",
                    "no_loaded_agent_work",
                ),
                True,
            ),
            capture["quiescence"],
        )
        raw = json.dumps(original, sort_keys=True) + "\n"
        current = capture["receipt_identity"]
        if identity is not None:
            _same(identity, current)
        identity = current
        checked = _utc(capture["checked_at"])
        snapshot = _utc(meta["snapshot_utc"])
        if (
            _file_stamp(current, raw) != exited_at
            or _utc(capture["observed_at"]) != exited_at
            or not previous <= checked < snapshot
            or not last_manager <= _epoch(closed["checked_at"]) <= checked
        ):
            raise ValueError(_INVALID)
        last_manager = _epoch(closed["checked_at"])
        previous = snapshot


def verify_held_observed(
    *,
    token: Document,
    binding: Document,
    original: Document,
    held: Document,
    before: Document,
    frozen: Document,
    stopped: Document,
    exited_at: datetime,
) -> Document:
    """Verify historical evidence without looking up a new authority."""
    from nexus.ops.split_exit_evidence import INTERRUPTED

    interrupted = token["contract"] == INTERRUPTED

    def shared(key: str) -> Any:
        _same(frozen[key], stopped[key])
        return frozen[key]

    def document(name: str, key: str | None = None) -> Document:
        return _document(token[name], shared(key or name + "_sha256"))

    _same(token["frozen"]["manifest"], stopped["source_backup_sha256"])
    _same(token["frozen"]["restore"], stopped["source_restore_receipt_sha256"])
    _same(_sha(before["authority_digest"]), shared("authority_digest"))
    _same("enabled", frozen["source_desired"])
    activation_key = "activation_confirmed_by" if interrupted else "activation_file_identity"
    for field in ("monitor_started_at", "monitor_file_identity", activation_key):
        _same(token[field], shared(field))
    live = (
        document("initial_manager")
        if interrupted
        else _document(token["frozen_manager"], frozen["source_receipt_sha256"])
    )
    previous = _document(token["previous_manager"], before["source_receipt_sha256"])
    source = document("previous", "previous_research_exit_sha256")
    _same(before["activation_receipt_sha256"], shared("previous_research_exit_sha256"))
    monitor = document("monitor", "consumed_monitor_exit_sha256")
    proof = shared("source_proof_v6_sha256")
    origin, limited, active, owner = _history(
        previous, live, binding, before, source, monitor, proof
    )
    if interrupted:
        _interrupted(token, live, frozen, stopped, binding, original, exited_at)
    else:
        _exit(token, live, stopped, binding, original, exited_at)
    clean = live["stop_proof"]
    _same(clean, dict(boot=binding["boot"], instance=owner, generation=clean["generation"], exit=0))
    # Exactly the historical manager's _clean_origin input, including file identity.
    stop = _digest(
        json.dumps(
            [limited, clean, monitor, token["monitor_file_identity"], binding["boot"]],
            sort_keys=True,
        ).encode()
    )
    _same(held, document("held"))
    prior = held["prior"]
    _same(0, prior["total"], prior["consecutive"])
    _same(1, held["total"], held["consecutive"])
    admitted = document("admitted")
    _same(stop, admitted["stop"], prior["clean_stop"], active["clean_monitor_stop"])
    _same(_sha(active["clean_monitor_seal"]), admitted["seal"], prior["sealed_history"])
    _same(_sha(active["clean_monitor_stop_hold"]), prior["source_hold"])
    _same(str(UUID(binding["calendar"])), binding["calendar"])
    first = document("first_pulse")
    accepted = document("accepted", "accepted_readback_sha256")
    observed = document("observed_monitor")
    drain, drained, resume = document("drain"), document("drained"), document("resume")
    _same(
        _sha(shared("plan_sha256")), accepted["pin"], admitted["pin"], drain["pin"], resume["pin"]
    )
    _same("stop", drain["op"])
    _same("stopped", drained["status"])
    _same(0, drained["exit"])
    _same("start", resume["op"])
    _same(_sha(drain["script"]), resume["script"])
    _same(_sha(admitted["manager"]), resume["manager"])
    _same(proof, accepted["proof"])
    _same(binding["revision"], accepted["revision"])
    _same(
        True,
        accepted["advanced"],
        accepted["distinct_research_child"],
        accepted["child_report_advanced"],
    )
    _same(None, observed["child"])
    _same(
        _digest(_canonical([limited, owner, token["monitor_started_at"], None])),
        observed["process"],
    )
    pair = _digest(
        _canonical(
            [
                [active["id"], active["revision"], binding["parent"], binding["child"], "running"],
                dict(pid=binding["child"], started=binding["child_start"]),
                live["instance"],
            ]
        )
    )
    _same(
        _digest(_canonical([active, live["instance"], binding["started"], pair])),
        first["process"],
        accepted["process"],
    )
    for name in ("held_process",) if interrupted else ("held_process", "held_after"):
        _same(shared("first_pulse_sha256"), document(name)["first_pulse"])
    monitor_exit = _file_stamp(token["monitor_file_identity"], token["monitor"])
    if interrupted:
        # The first persisted research state proves an upper bound only.
        _same(token["activation_confirmed_by"], prior["recorded_at"])
        activated = _utc(prior["recorded_at"])
    else:
        activated = _file_stamp(token["activation_file_identity"], token["active"])
    if not (
        _mtime(before["activation_mtime_ns"])
        < _utc(before["snapshot_utc"])
        <= _epoch(limited["at"])
        <= _utc(token["monitor_started_at"])
        <= _epoch(live["exit_reconciliation_history"][-1]["archived_at"])
        <= _epoch(observed["at"])
        and _utc(token["monitor_started_at"]) <= _utc(observed["seen"]) <= _epoch(observed["at"])
        and _epoch(observed["at"]) + timedelta(seconds=30)
        <= _epoch(drain["time"])
        <= monitor_exit
        <= _epoch(admitted["at"])
        <= _epoch(resume["time"])
        <= _epoch(active["at"])
        <= _utc(binding["started"])
        <= activated
        <= _utc(prior["recorded_at"])
        <= _epoch(first["at"])
        and activated <= _utc(first["seen"]) <= _epoch(first["at"])
        and activated <= _utc(first["child"]) <= _epoch(first["at"])
        and _epoch(first["at"]) + timedelta(seconds=30)
        <= _mtime(shared("accepted_mtime_ns"))
        <= _utc(held["held_at"])
        <= _epoch(live["checked_at"])
        and _epoch(live["checked_at"]) <= _utc(frozen["snapshot_utc"])
    ):
        raise ValueError(_INVALID)
    return dict(
        previous=limited["id"],
        predecessor=origin["id"],
        calendar=binding["calendar"],
        monitor_revision=limited["revision"],
        monitor_started_at=token["monitor_started_at"],
        monitor_exited_at=monitor_exit.isoformat(),
        **(
            {"activation_confirmed_by": activated.isoformat()}
            if interrupted
            else {"activated_at": activated.isoformat()}
        ),
        stopped_at=stopped["snapshot_utc"],
    )
