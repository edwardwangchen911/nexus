from datetime import UTC, datetime

import pytest
from nexus.api import research_monitoring
from nexus.api.schemas import research_monitoring as schemas
from nexus.main import create_engine_app
from nexus.settings import EngineSettings


@pytest.mark.parametrize(
    "code,reason",
    [
        ("MONITOR_KIND_EVENTS_UNRESOLVED", "events_unresolved"),
        ("MONITOR_DAILY_EVENT_REVIEW_UNVERIFIED", "review_unverified"),
        ("MONITOR_DAILY_REPLACEMENT_REJECTED", "replacement_rejected"),
    ],
)
def test_coverage_reasons_are_specific_and_not_audit_inference(code, reason):
    assert research_monitoring._REASONS[code] == reason


def test_disclosure_view_is_separate_readonly_contract():
    view = schemas.ResearchDisclosureMonitoringView(observed_at=datetime.now(UTC), state="unknown")
    assert view.execution_locked and view.trigger_count == 0 and view.triggers == ()
    schema = create_engine_app(EngineSettings.for_test()).openapi()["components"]["schemas"]
    assert "disclosure_monitoring" in schema["ResearchRunResponse"]["properties"]
    assert "baseline_as_of" in schema["ResearchDisclosureMonitoringView"]["properties"]
    assert schema["ResearchDisclosureMonitorTrigger"]["properties"]["event_review"]["enum"] == [
        "addressed",
        "unresolved",
        "unverified",
        "not_performed",
    ]


def test_disclosure_reader_only_declared_by_sec_prompt_version():
    from types import SimpleNamespace

    from nexus.agents.committee import DISCLOSURE_SCOPE_PROMPT_VERSION
    from nexus.api.routes.research import _declares_disclosure_monitoring

    for manifest in (
        {},
        {"portfolio": None},
        {"portfolio": {"version": "local-portfolio-synthesis-v7"}},
    ):
        assert not _declares_disclosure_monitoring(SimpleNamespace(prompt_manifest=manifest))
    assert _declares_disclosure_monitoring(
        SimpleNamespace(prompt_manifest={"portfolio": {"version": DISCLOSURE_SCOPE_PROMPT_VERSION}})
    )


@pytest.mark.asyncio
async def test_future_native_settlement_cannot_be_shown_as_known_at_old_read_time():
    from datetime import timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from nexus.api.research_disclosure_monitoring import _usage

    now = datetime(2026, 10, 9, 14, tzinfo=UTC)
    run = SimpleNamespace(
        id=uuid4(),
        created_at=now,
        status="completed",
        settled_cost_usd=0,
        input_tokens=10,
        output_tokens=5,
    )
    session = SimpleNamespace(
        scalar=AsyncMock(return_value=SimpleNamespace(finished_at=now + timedelta(seconds=1)))
    )
    assert await _usage(session, run, now) == "unknown"


def test_once_consumption_has_a_specific_readonly_blocked_reason():
    from pydantic import TypeAdapter

    assert TypeAdapter(schemas.BlockedReason).validate_python("one_time_limit") == "one_time_limit"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("finished_after_read", "matches_run", "terminal", "verified"),
    [
        (False, True, "failed", True),
        (False, True, "running", False),
        (False, True, None, False),
        (False, False, "failed", False),
        (True, True, "failed", False),
    ],
)
async def test_increment_failure_requires_the_matching_job_and_visible_terminal_event(
    finished_after_read, matches_run, terminal, verified
):
    from datetime import timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from nexus.api.research_failure import read_failed_increment_terminal

    now = datetime(2026, 10, 9, 14, tzinfo=UTC)
    bound = now - timedelta(seconds=8)
    run = SimpleNamespace(id=uuid4(), created_at=bound, status="failed")
    job = SimpleNamespace(
        job_type="agent.paper.research",
        payload={"run_id": str(run.id if matches_run else uuid4())},
        status="failed",
        created_at=bound,
        finished_at=now + timedelta(seconds=1 if finished_after_read else -1),
    )
    session = SimpleNamespace(scalar=AsyncMock(return_value=terminal))

    assert (
        await read_failed_increment_terminal(session, run=run, job=job, bound_at=bound, now=now)
        is verified
    )
    assert session.scalar.await_count == int(matches_run and not finished_after_read)
