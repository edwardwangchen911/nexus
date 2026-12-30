"""A signed close cannot supply untyped or guessed source evidence."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from nexus.paper.sec_capture_quiescence import POLICY, validate_evidence


@pytest.fixture
def source():
    at = datetime(2026, 12, 10, 15, 0, tzinfo=UTC)
    claim = SimpleNamespace(occurred_at=at, payload={})
    evidence = {
        "source_attempt": str(uuid4()),
        "source_seal": "a" * 64,
        "exit_at": (at + timedelta(minutes=10)).isoformat(),
        "exit_hash": "b" * 64,
        "producer": "unattributed",
        "snapshot_id": str(uuid4()),
        "snapshot_revision": "c" * 64,
        "check_id": str(uuid4()),
        "check_hash": "d" * 64,
        "policy": POLICY,
        "originals": {
            name: "e" * 64
            for name in (
                "directory.json",
                "directory-receipt.json",
                "TEST-submissions.json",
                "TEST-submissions-receipt.json",
                "result.json",
            )
        },
    }
    return claim, evidence, at + timedelta(hours=1)


def test_no_owner_stays_unattributed(source):
    claim, evidence, now = source
    assert validate_evidence(claim, evidence, now) == evidence
    evidence["producer"] = "guessed-owner"
    with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
        validate_evidence(claim, evidence, now)


def test_unprojected_proof_explicitly_preserves_missing_check(source):
    claim, evidence, now = source
    evidence.pop("check_id")
    evidence.pop("check_hash")
    evidence["projection"] = "absent"
    assert validate_evidence(claim, evidence, now) == evidence
    for field in ("check_id", "check_hash"):
        bad = {**evidence, field: None}
        with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
            validate_evidence(claim, bad, now)
    for value in (None, "unknown", "present"):
        with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
            validate_evidence(claim, {**evidence, "projection": value}, now)


@pytest.mark.parametrize(
    "field",
    [
        "source_attempt",
        "source_seal",
        "exit_hash",
        "snapshot_revision",
        "check_hash",
        "snapshot_id",
        "check_id",
        "policy",
        "producer",
        "originals",
        "exit_at",
    ],
)
@pytest.mark.parametrize("change", ["missing", "invalid"])
def test_reject_incomplete_or_invalid_evidence(source, field, change):
    claim, evidence, now = source
    bad = deepcopy(evidence)
    if change == "missing":
        del bad[field]
    else:
        bad[field] = None
    with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
        validate_evidence(claim, bad, now)


@pytest.mark.parametrize(
    "change",
    [
        "unknown_policy",
        "unknown_field",
        "other_filename",
        "extra_original",
        "timezone",
        "exit_before_claim",
        "exit_after_close",
    ],
)
def test_reject_drifted_evidence(source, change):
    claim, evidence, now = source
    if change == "unknown_policy":
        evidence["policy"] += "-future"
    elif change == "unknown_field":
        evidence["allow_retry"] = True
    elif change == "other_filename":
        evidence["originals"]["WRONG-submissions-receipt.json"] = evidence["originals"].pop(
            "TEST-submissions-receipt.json"
        )
    elif change == "extra_original":
        evidence["originals"]["extra"] = "e" * 64
    elif change == "timezone":
        evidence["exit_at"] = "2026-12-10T23:10:00+08:00"
    elif change == "exit_before_claim":
        evidence["exit_at"] = (claim.occurred_at - timedelta(seconds=1)).isoformat()
    else:
        evidence["exit_at"] = (now + timedelta(seconds=1)).isoformat()
    with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
        validate_evidence(claim, evidence, now)


def test_managed_producer_must_be_exact_original(source):
    claim, evidence, now = source
    producer = {
        "activation": evidence["source_attempt"],
        "worker": "agent-paper-loop-" + evidence["source_attempt"],
        "started_at": (claim.occurred_at - timedelta(minutes=1)).isoformat(),
        "process_version": "source-version",
    }
    claim.payload["managed_capture"] = deepcopy(producer)
    evidence["producer"] = producer
    assert validate_evidence(claim, evidence, now) == evidence
    evidence["producer"]["activation"] = str(uuid4())
    with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
        validate_evidence(claim, evidence, now)


@pytest.mark.parametrize("suffix", ["", ":manual:" + "a" * 64])
def test_managed_worker_uses_normal_host_identity_format(source, suffix):
    claim, evidence, now = source
    producer = {
        "activation": evidence["source_attempt"],
        "worker": "agent-paper-loop-" + evidence["source_attempt"] + suffix,
        "started_at": (claim.occurred_at - timedelta(minutes=1)).isoformat(),
        "process_version": "source-version",
    }
    claim.payload["managed_capture"] = deepcopy(producer)
    evidence["producer"] = producer
    assert validate_evidence(claim, evidence, now) == evidence
    for worker in (producer["worker"] + "x", "agent-paper-loop-" + str(uuid4())):
        invalid = deepcopy(evidence)
        invalid["producer"]["worker"] = worker
        claim.payload["managed_capture"] = deepcopy(invalid["producer"])
        with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
            validate_evidence(claim, invalid, now)


def test_explicit_invalid_owner_cannot_become_historical_unattributed(source):
    claim, evidence, now = source
    claim.payload["managed_capture"] = "unattributed"
    with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
        validate_evidence(claim, evidence, now)


def test_noncanonical_managed_start_rejected(source):
    claim, evidence, now = source
    producer = {
        "activation": evidence["source_attempt"],
        "worker": "agent-paper-loop-" + evidence["source_attempt"],
        "started_at": "2026-12-10T14:59:00Z",
        "process_version": "source-version",
    }
    claim.payload["managed_capture"] = deepcopy(producer)
    evidence["producer"] = producer
    with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
        validate_evidence(claim, evidence, now)


@pytest.mark.parametrize(
    "received_offset,recorded_offset,allowed",
    [(40, 120, False), (40, 339, False), (40, 340, True), (-10, 299, False), (-10, 300, True)],
)
def test_quiescence_wait_covers_both_bucket_and_last_original(
    received_offset, recorded_offset, allowed
):
    from nexus.paper.sec_capture_quiescence import require_quiescent_time

    slot = datetime(2026, 12, 10, 15, 0, tzinfo=UTC)
    if allowed:
        require_quiescent_time(
            slot,
            slot + timedelta(seconds=received_offset),
            slot + timedelta(seconds=recorded_offset),
        )
    else:
        with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
            require_quiescent_time(
                slot,
                slot + timedelta(seconds=received_offset),
                slot + timedelta(seconds=recorded_offset),
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_offset", [180, 600])
async def test_unprojected_snapshot_rejects_exact_upper_boundary(source, monkeypatch, exit_offset):
    from unittest.mock import AsyncMock
    from uuid import UUID

    from nexus.paper import sec_capture_quiescence as module
    from nexus.research.durable_sec_index_storage import SCHEMA, SOURCE

    claim, evidence, now = source
    slot = claim.occurred_at
    account, instrument, rule_id = uuid4(), uuid4(), uuid4()
    claim.payload.update(
        account_id=str(account),
        instrument_id=str(instrument),
        rule_id=str(rule_id),
        issuer_cik="0001730168",
    )
    evidence.pop("check_id")
    evidence.pop("check_hash")
    evidence["projection"] = "absent"
    evidence["exit_at"] = (slot + timedelta(seconds=exit_offset)).isoformat()
    boundary = slot + timedelta(seconds=min(300, exit_offset))
    snapshot = SimpleNamespace(
        id=UUID(evidence["snapshot_id"]),
        source=SOURCE,
        schema_version=SCHEMA,
        revision=evidence["snapshot_revision"],
        created_at=slot,
        observed_at=slot,
        available_at=slot,
        received_at=boundary,
    )
    rule = SimpleNamespace(
        id=rule_id, account_id=account, instrument_id=instrument, issuer_cik="0001730168"
    )
    db = SimpleNamespace(
        get=AsyncMock(side_effect=[snapshot, rule]), scalar=AsyncMock(return_value=None)
    )
    monkeypatch.setattr(module, "ordinary_capture_bucket", lambda *_: slot)
    monkeypatch.setattr(module, "unique_unprojected_snapshot", AsyncMock(return_value=snapshot))
    with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
        await module.require_evidence_bindings(db, claim, evidence, now)


@pytest.mark.asyncio
async def test_discovery_rejects_stale_transaction_snapshot():
    from unittest.mock import AsyncMock

    from nexus.paper.sec_capture_quiescence import require_discovery_can_finish

    db = SimpleNamespace(scalar=AsyncMock(return_value="repeatable read"))
    with pytest.raises(ValueError, match="SEC_CAPTURE_CLOSE_BLOCKED"):
        await require_discovery_can_finish(db, rule_id=uuid4(), scheduled_at=datetime.now(UTC))
    assert db.scalar.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "wrong_stop",
        "other_owner",
        "no_owner",
        "absent",
        "unmatched",
        "mixed",
        "late_claim",
        "paused",
        "changed_time",
    ],
)
async def test_clean_stop_binds_both_projected_captures_to_original_worker(monkeypatch, fault):
    from unittest.mock import AsyncMock

    from nexus.paper import host_probe_state as host
    from nexus.paper import sec_capture_close as close
    from nexus.paper import sec_capture_quiescence as quiet
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    started = datetime(2026, 12, 29, 7, tzinfo=UTC)
    exited = started + timedelta(hours=14, microseconds=123456)
    attempt = uuid4()
    state = host.ResearchOnlyState(
        worker=f"agent-paper-loop-{attempt}",
        started=started.isoformat(),
        version="test",
        consecutive=0,
        total=0,
        stage="research_only_startup",
        stage_ms=0,
        elapsed_ms=0,
        reason="RESEARCH_ONLY_ACTIVE",
        operation_id=str(attempt),
        recorded_at=started.isoformat(),
        clean_stop="a" * 64,
        source_hold="b" * 64,
        sealed_history="c" * 64,
        notifications_allowed=False,
        pause_outcome="rejected" if fault == "paused" else None,
    )
    heartbeat = SimpleNamespace(
        started_at=started,
        seen_at=exited - timedelta(seconds=1),
        process_version=state.version,
        migration_head=CURRENT_MIGRATION_HEAD,
    )
    db = SimpleNamespace(
        scalar=AsyncMock(
            side_effect=[CURRENT_MIGRATION_HEAD, heartbeat, exited + timedelta(minutes=5), False]
        )
    )
    pairs = []
    for n in (1, 2):
        evidence = {
            "exit_hash": "f" * 64,
            "exit_at": exited.isoformat(),
            "source_seal": state.sealed_history,
            "source_attempt": str(attempt),
            "check_id": str(uuid4()),
            "producer": {
                "activation": str(attempt),
                "worker": state.worker,
                "started_at": state.started,
                "process_version": state.version,
            },
        }
        pairs.append(
            (
                SimpleNamespace(
                    event_hash=str(n) * 64, occurred_at=started + timedelta(minutes=5 * n)
                ),
                SimpleNamespace(
                    event_hash=str(2 + n) * 64,
                    occurred_at=exited + timedelta(seconds=n),
                    payload={"evidence": evidence},
                ),
            )
        )
    if fault == "wrong_stop":
        evidence["exit_hash"] = "e" * 64
    if fault == "other_owner":
        evidence["producer"]["worker"] = "different"
    if fault == "no_owner":
        evidence["producer"] = "unattributed"
    if fault == "absent":
        evidence.pop("check_id")
        evidence["projection"] = "absent"
    if fault == "changed_time":
        evidence["exit_at"] = (exited + timedelta(microseconds=1)).isoformat()
    if fault == "unmatched":
        pairs.pop()
    monkeypatch.setattr(close, "exact_claim", AsyncMock(return_value=None))
    monkeypatch.setattr(quiet, "quiescences_for_origin", AsyncMock(return_value=pairs))
    monkeypatch.setattr(
        quiet,
        "require_no_capture_after_owner_exits",
        AsyncMock(side_effect=ValueError(quiet.BLOCKED) if fault == "late_claim" else None),
    )
    pending = AsyncMock(return_value=fault == "unmatched")
    monkeypatch.setattr(close, "has_pending_capture", pending)
    origin = host._monitor_only_origin_hash(
        db,
        account_id=uuid4(),
        state=state,
        operation_id=attempt,
        worker=state.worker,
        version=state.version,
        exited_at=exited,
        source_is_research=True,
        source_seal=state.sealed_history,
        clean_stop_hash="f" * 64,
        source_exit_hash="f" * 64 if fault == "mixed" else None,
    )
    if fault == "none":
        assert len(await origin) == 64
    else:
        with pytest.raises(
            ValueError, match="HOST_READ_PROBE_STATE_INVALID|SEC_CAPTURE_CLOSE_BLOCKED"
        ):
            await origin
    if fault in {"none", "unmatched"}:
        assert pending.await_args.kwargs["quiesced"] == tuple(a.event_hash for a, _ in pairs)
    else:
        pending.assert_not_awaited()
