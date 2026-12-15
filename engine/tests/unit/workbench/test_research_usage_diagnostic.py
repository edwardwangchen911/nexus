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
        "usage_rejected",
        "usage_without_terminal",
        "usage_wrong_kind",
        "wrong_phase",
        "different_kind",
        "unbound_hash",
        "late",
        "duplicate",
    ],
)
async def test_usage_summary_distinguishes_verified_terminal_and_deadline(case):
    at = datetime(2026, 12, 11, 15, tzinfo=UTC)
    run = SimpleNamespace(
        id=UUID(int=1),
        instrument_id=UUID(int=2),
        data_snapshot_id=UUID(int=3),
        decision_time=at,
        status="failed",
    )
    job = SimpleNamespace(
        id=None,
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
    if case.startswith("usage_"):
        http.update(
            terminal_seen=case != "usage_without_terminal",
            error_kind="timeout" if case == "usage_wrong_kind" else "stream_protocol",
            protocol_code="RESPONSES_USAGE_UNKNOWN",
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
    elif case == "usage_rejected":
        assert "交叉审查阶段已收到响应结束标记" in message
        assert "无法核实本次用量" in message and "预算预留不变" in message
        assert "超时" not in message
    else:
        assert "已收到响应结束标记" not in message
        assert "超时" not in message
        assert "未知费用" in message


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["legacy", "duplicate", "hash", "canonical", "contradiction", "absent", "redacted"]
)
async def test_failed_terminal_requires_one_canonical_event_and_fixed_text(case):
    from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
    from nexus.workbench.research_terminal import terminal_description

    at = datetime(2026, 12, 15, 15, tzinfo=UTC)
    terminal = {
        "status": "failed",
        "usage_field": "null",
        "error_code": None,
        "event_usage_present": False,
    }
    payload = {
        "failure_code": "RESPONSES_USAGE_UNKNOWN",
        "response_terminal": terminal,
        "response_usage_rejection": "missing",
    }
    if case in ("absent", "redacted", "contradiction"):
        payload.update(
            failure_code="RESPONSES_PROVIDER_FAILED", usage_failure_code="RESPONSES_USAGE_UNKNOWN"
        )
        terminal["error_state"] = {
            "absent": "code_absent",
            "redacted": "unknown_code",
            "contradiction": "known",
        }[case]
    chain = AuditChainInput(
        event_seq=1,
        occurred_at=at,
        actor_id="research-stage-worker",
        action="research.stage_failure",
        schema_version="research_stage_failure_v1",
        payload=payload,
    )
    body = canonical_audit_event(chain)
    event = SimpleNamespace(
        **chain.model_dump(),
        previous_hash="0" * 64,
        canonical_event="PRIVATE" if case == "canonical" else body,
        event_hash="0" * 64 if case == "hash" else audit_event_hash("0" * 64, body),
    )
    session = SimpleNamespace(
        scalars=AsyncMock(return_value=[event] * (2 if case == "duplicate" else 1))
    )
    result = await terminal_description(
        session,
        run_id=UUID(int=1),
        job=SimpleNamespace(id=UUID(int=2), finished_at=at),
        stage=1,
        read_at=at,
    )
    expected = {"legacy": "具体原因无法确认", "absent": "未提供错误码", "redacted": "错误码未收录"}
    if case in expected:
        assert expected[case] in result and "费用未知" in result
    else:
        assert result is None
