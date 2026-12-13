"""Read-only worker diagnosis cannot substitute a restart or replay for evidence."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from nexus.jobs.daily_pipeline import _GENERAL_STAGE_TYPES
from nexus.jobs.models import JobType
from nexus.ops.general_worker_status import Daily, Pulse, continuity, main

_NOW = datetime(2026, 12, 11, 21, 30, tzinfo=UTC)
_START = Pulse(_NOW, "fresh", (UUID(int=1), "agent-general-test", _NOW), _NOW)
_END = replace(_START, at=_NOW + timedelta(seconds=31), seen=_NOW + timedelta(seconds=30))


@pytest.mark.parametrize(
    ("after", "expected"),
    [
        (_END, "advancing"),
        (replace(_END, state="duplicate"), "duplicate"),
        (replace(_END, state="incompatible"), "incompatible"),
        (replace(_END, state="missing_or_stale"), "missing_or_stale"),
        (replace(_END, at=_NOW + timedelta(seconds=30)), "short_window"),
        (replace(_END, seen=_NOW), "not_advancing"),
        (replace(_END, identity=(UUID(int=2), "agent-general-test", _NOW)), "replaced"),
    ],
)
def test_same_worker_must_advance_across_full_freshness_window(after, expected):
    assert continuity(_START, after) == expected
    assert continuity(replace(_START, state="duplicate"), _END) == "duplicate"


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({}, "completed"),
        ({"roots": 2}, "duplicate"),
        ({"roots": 0, "root_state": None}, "missing"),
        ({"roots": 0, "has_next": False}, "calendar_incomplete"),
        ({"root_state": "failed"}, "failed"),
        ({"root_state": "dead_letter"}, "failed"),
        ({"root_state": "skipped"}, "skipped"),
        ({"root_state": "queued"}, "pending"),
        ({"failed": 1, "pending": 1}, "failed"),
        ({"skipped": 1}, "completed_with_skips"),
        ({"scheduled": 1}, "scheduled"),
        ({"pending": 1}, "pending"),
        ({"manifest": False}, "audit_incomplete"),
        ({"stages": ["audit.manifest"]}, "stages_incomplete"),
        ({"mismatched": 1}, "stages_incomplete"),
        ({"audits": 2}, "audit_incomplete"),
        ({"published": 0}, "audit_incomplete"),
    ],
)
def test_daily_completeness_requires_a_successful_root_children_and_audit(change, expected):
    day = Daily(
        session=_NOW.date(),
        due_at=_NOW,
        has_next=True,
        roots=1,
        root_state="succeeded",
        children=13,
        weekly=True,
        stages=[*_GENERAL_STAGE_TYPES, JobType.BROKER_SYNC],
        mismatched=0,
        skipped=0,
        failed=0,
        pending=0,
        scheduled=0,
        audits=1,
        published=1,
        manifest=True,
    )
    assert replace(day, **change).status(_NOW) == expected


def test_diagnostic_rejects_nonlocal_connection_without_disclosing_it(monkeypatch, capsys):
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://external.invalid/example")
    assert main(["--from-session", "2026-12-11", "--market-source", "fosun"]) == 2
    captured = capsys.readouterr()
    assert "GENERAL_WORKER_READBACK_UNAVAILABLE" in captured.out
    assert "external.invalid" not in captured.out + captured.err
