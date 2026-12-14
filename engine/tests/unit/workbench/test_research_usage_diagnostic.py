"""Only verified terminal summaries may explain a missing usage receipt."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.workbench.research_summary import _project, canonical_hash


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "research",
        "critique",
        "synthesis",
        "missing",
        "http_error",
        "other_failure",
        "malformed",
        "unexpected_field",
        "different_deadline",
        "terminal_seen",
        "unproven_terminal",
        "wrong_phase",
        "different_kind",
        "unbound_hash",
        "late",
        "duplicate",
    ],
)
async def test_usage_summary_only_names_a_verified_stream_deadline(case):
    at = datetime(2026, 12, 11, 15, tzinfo=UTC)
    run = SimpleNamespace(
        id=UUID(int=1),
        instrument_id=UUID(int=2),
        data_snapshot_id=UUID(int=3),
        decision_time=at,
        status="failed",
    )
    job = SimpleNamespace(
        payload={"run_id": str(run.id)},
        scope_id=str(run.instrument_id),
        effective_at=at,
        job_type="agent.paper.research",
        created_at=at,
        started_at=at,
        finished_at=at,
        status="failed",
    )
    labels = {"research": "初步研究", "critique": "交叉审查", "synthesis": "综合研判"}
    http = {
        "send_started": True,
        "phase": "stream",
        "error_kind": "timeout",
        "headers_received": True,
        "http_status": 200,
        "terminal_seen": False,
        "protocol_code": "RESPONSES_WORK_DEADLINE",
        "cleanup_confirmed": True,
    }
    http.update(
        {
            "http_error": {"http_status": 503},
            "other_failure": {"error_kind": "connection"},
            "malformed": {"terminal_seen": 0},
            "unexpected_field": {"message": "untrusted fixture text"},
            "different_deadline": {"protocol_code": None},
            "terminal_seen": {"terminal_seen": True},
            "unproven_terminal": {"terminal_seen": None},
            "wrong_phase": {"phase": "headers"},
        }.get(case, {})
    )
    diagnostic = {
        "stage": case if case in labels else "critique",
        "boundary": "invocation",
        "response_hash": None,
        "invocation_phase": "response_check",
        "invocation_kind": "usage_invalid" if case == "different_kind" else "response_incomplete",
        "http_failure_facts": http,
    }
    payload = {"reason": "model_usage_uncertain"}
    if case != "missing":
        payload["diagnostic"] = diagnostic
    content = {"status": run.status, "role": None, "intent": None, "payload": payload}
    output = SimpleNamespace(
        **content,
        created_at=at + timedelta(seconds=int(case == "late")),
        content_hash="0" * 64 if case == "unbound_hash" else canonical_hash(content),
    )
    session = SimpleNamespace(
        scalars=AsyncMock(return_value=[output] * (2 if case == "duplicate" else 1))
    )
    summary = await _project(
        session,
        instrument_id=run.instrument_id,
        symbol="TEST",
        run=run,
        jobs=(job,),
        reader=None,
        read_at=at,
    )
    session.scalars.assert_awaited_once()
    if case in {"unbound_hash", "late", "duplicate"}:
        assert summary.reason_code == "RESEARCH_FAILURE_DETAIL_UNVERIFIED"
        assert not summary.limitations
        return
    assert summary.reason_code == "model_usage_uncertain"
    assert summary.read_status == "verified"
    assert len(summary.limitations) == 1
    message = summary.limitations[0].text
    assert "untrusted" not in message
    if case in labels:
        assert labels[case] in message and "超时" in message
        assert "费用未知" in message and "预算预留" in message
    else:
        assert "超时" not in message
        assert "未知费用" in message
