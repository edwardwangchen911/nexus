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
