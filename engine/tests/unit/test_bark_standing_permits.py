"""Explicit subscription selection never interprets an omitted flag as permission."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from nexus.notifications.bark_sec_permits import permit_live_at
from nexus.ops.bark_sec import _parser


def issue_args():
    return [
        "--config",
        "/synthetic/operator.json",
        "issue",
        "--operation-id",
        str(uuid4()),
        "--rule-id",
        str(uuid4()),
        "--cover-hold",
        str(uuid4()),
    ]


def test_explicit_standing_or_finite_choice_required():
    with pytest.raises(SystemExit):
        _parser().parse_args(issue_args())
    with pytest.raises(SystemExit):
        _parser().parse_args(
            issue_args() + ["--until-revoked", "--expires-at", "2026-12-12T21:00Z"]
        )
    assert _parser().parse_args(issue_args() + ["--until-revoked"]).until_revoked
    finite = _parser().parse_args(issue_args() + ["--expires-at", "2026-12-12T21:00Z"])
    assert not finite.until_revoked and finite.expires_at is not None


def test_finite_boundary_is_exclusive_and_standing_crosses_days():
    expiry = datetime(2026, 12, 12, 21, tzinfo=UTC)
    assert permit_live_at(expiry, expiry - timedelta(seconds=1))
    assert not permit_live_at(expiry, expiry)
    assert not permit_live_at(expiry, expiry + timedelta(days=1))
    assert permit_live_at(None, expiry + timedelta(days=100))
