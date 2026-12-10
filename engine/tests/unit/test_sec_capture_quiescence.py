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
