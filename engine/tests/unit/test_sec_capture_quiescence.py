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
