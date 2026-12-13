"""Reject malformed parent bindings before they can become an activation audit."""

from uuid import uuid4

import pytest
from nexus.paper.clean_synthesis import clean_payload_fields


def test_clean_edge_preserves_exact_parent_and_does_not_grant_dispatch():
    parent = {
        "source_attempt": str(uuid4()),
        "source_receipt": "a" * 64,
        "root_digest": "b" * 64,
        "source_exit_ns": 1000000,
    }
    assert clean_payload_fields(parent, "c" * 64) == {
        "synthesis_root": "b" * 64,
        "clean_stop": "c" * 64,
        "parent_receipt": "a" * 64,
        "parent_exit_ns": "1000000",
    }
    assert set(parent) == {"source_attempt", "source_receipt", "root_digest", "source_exit_ns"}


@pytest.mark.parametrize(
    "field,value",
    [
        ("source_receipt", "x" * 64),
        ("source_receipt", None),
        ("root_digest", "b" * 63),
        ("root_digest", True),
        ("source_attempt", "not-an-activation"),
        ("source_exit_ns", 1000000.0),
        ("source_exit_ns", True),
        ("paid_dispatch_allowed", True),
    ],
)
def test_clean_edge_rejects_invalid_or_expanded_binding(field, value):
    parent = {
        "source_attempt": str(uuid4()),
        "source_receipt": "a" * 64,
        "root_digest": "b" * 64,
        "source_exit_ns": 1000000,
    }
    parent[field] = value
    with pytest.raises((ValueError, TypeError)):
        clean_payload_fields(parent, "c" * 64)


@pytest.mark.parametrize("stop", [None, "", "c" * 63, "C" * 64])
def test_clean_edge_requires_exact_clean_stop(stop):
    parent = {
        "source_attempt": str(uuid4()),
        "source_receipt": "a" * 64,
        "root_digest": "b" * 64,
        "source_exit_ns": 1000000,
    }
    with pytest.raises(ValueError):
        clean_payload_fields(parent, stop)


def _abnormal_endpoint():
    from datetime import UTC, datetime

    attempt = uuid4()
    parent = {
        "source_attempt": str(attempt),
        "source_receipt": "a" * 64,
        "root_digest": "b" * 64,
        "source_exit_ns": 1700000000000000000,
    }
    return parent, dict(
        attempt=attempt,
        worker=f"agent-paper-loop-{attempt}:manual:qualified",
        version="original-runtime",
        exited_at=datetime.fromtimestamp(1700000000, tz=UTC),
        exit_hash="a" * 64,
        clean_stop=None,
    )


def test_abnormal_endpoint_binds_actual_receipt_without_clean_stop():
    from nexus.paper.clean_synthesis import abnormal_payload_fields

    parent, values = _abnormal_endpoint()
    fields = abnormal_payload_fields(parent, **values)
    assert "clean_stop" not in fields
    assert fields["abnormal_exit_receipt"] == parent["source_receipt"]
    assert fields["source_attempt"] == parent["source_attempt"]
    assert fields["source_worker"] == values["worker"]
    assert fields["source_version"] == values["version"]


@pytest.mark.parametrize("changed", ["receipt", "attempt", "worker", "time", "clean", "version"])
def test_abnormal_endpoint_rejects_mismatched_or_fabricated_source(changed):
    from datetime import timedelta

    from nexus.paper.clean_synthesis import abnormal_payload_fields

    parent, values = _abnormal_endpoint()
    if changed == "receipt":
        values["exit_hash"] = "c" * 64
    elif changed == "attempt":
        values["attempt"] = uuid4()
    elif changed == "worker":
        values["worker"] = "another-worker"
    elif changed == "time":
        values["exited_at"] += timedelta(microseconds=1)
    elif changed == "clean":
        values["clean_stop"] = "d" * 64
    else:
        values["version"] = ""
    with pytest.raises(ValueError):
        abnormal_payload_fields(parent, **values)
