import asyncio
import json

import httpx
import pytest
from nexus.agents.responses_stage_stream import collect_response_stage, provider_request_id
from unit.agents.test_responses_stream import event


class Body(httpx.AsyncByteStream):
    def __init__(self, payload, error=None):
        self.payload, self.error, self.closes = payload, error, 0

    async def __aiter__(self):
        for offset in range(0, len(self.payload), 7):
            yield self.payload[offset : offset + 7]
        if self.error:
            raise self.error

    async def aclose(self):
        self.closes += 1


def response(body):
    return httpx.Response(
        200,
        stream=body,
        headers={"content-type": "text/event-stream"},
        request=httpx.Request("POST", "https://example.invalid/responses"),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["completed", "failed", "incomplete"])
async def test_actual_http_stream_retains_terminal_usage_and_closes_once(status):
    body = Body(("data: " + json.dumps(event("response." + status)) + "\n\n").encode())
    now = asyncio.get_running_loop().time()
    result = await collect_response_stage(
        response(body), work_deadline=now + 5, cleanup_deadline=now + 10
    )
    assert result.facts.usage == (7, 3)
    assert result.facts.terminal_status == status
    assert result.cleanup.confirmed and body.closes == 1
    assert result.error is None
    assert result.terminal["status"] == status


@pytest.mark.asyncio
async def test_disconnect_retains_original_error_without_inventing_terminal_or_usage():
    original = RuntimeError("private diagnostic")
    body = Body(b": keepalive\n\n", original)
    now = asyncio.get_running_loop().time()
    result = await collect_response_stage(
        response(body), work_deadline=now + 5, cleanup_deadline=now + 10
    )
    assert result.error is original
    assert result.facts.usage is None and result.terminal is None
    assert result.cleanup.confirmed and body.closes == 1


@pytest.mark.asyncio
async def test_post_terminal_disconnect_preserves_usage_but_is_not_success():
    original = RuntimeError("lost stream completion")
    body = Body(("data: " + json.dumps(event()) + "\n\n").encode(), original)
    now = asyncio.get_running_loop().time()
    result = await collect_response_stage(
        response(body), work_deadline=now + 5, cleanup_deadline=now + 10
    )
    assert result.error is original
    assert result.facts.usage == (7, 3)
    assert result.cleanup.confirmed


@pytest.mark.asyncio
async def test_expired_work_deadline_does_not_start_stream_or_extend_it():
    class NeverRead(Body):
        async def __aiter__(self):
            pytest.fail("expired work cannot read provider data")
            yield b""  # pragma: no cover

    body = NeverRead(b"")
    now = asyncio.get_running_loop().time()
    result = await collect_response_stage(
        response(body), work_deadline=now - 1, cleanup_deadline=now + 5
    )
    assert isinstance(result.error, TimeoutError)
    assert result.facts.usage is None and result.cleanup.confirmed and body.closes == 1


@pytest.mark.asyncio
async def test_eof_close_failure_cannot_be_hidden_by_second_httpx_close():
    close_error = RuntimeError("private close diagnostic")

    class FailingClose(Body):
        async def aclose(self):
            self.closes += 1
            raise close_error

    body = FailingClose(("data: " + json.dumps(event()) + "\n\n").encode())
    stream = response(body)
    now = asyncio.get_running_loop().time()
    result = await collect_response_stage(stream, work_deadline=now + 5, cleanup_deadline=now + 10)
    assert result.facts.usage == (7, 3)
    assert result.error is None
    assert stream.is_closed and not result.cleanup.confirmed
    assert result.cleanup.error is close_error and body.closes == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,field,code,reason",
    [
        ("failed", "absent", "server_error", None),
        ("failed", "null", "invalid_prompt", None),
        ("failed", "null", "unsupported_parameter", None),
        ("failed", "null", "data_residency_mismatch", None),
        ("failed", "null", "bio_policy", None),
        ("failed", "null", "misalignment_policy_violation", None),
        ("failed", "null", "vector_store_timeout", None),
        ("incomplete", "null", None, "max_output_tokens"),
        ("incomplete", "absent", None, "content_filter"),
        ("completed", "absent", None, None),
        ("completed", "null", None, None),
        ("completed", "present", None, None),
    ],
)
async def test_rejected_terminal_is_diagnosed_without_publishing_usage(status, field, code, reason):
    from dataclasses import asdict

    from nexus.agents.research_timing import native_timeline, observe_claim, observe_stage
    from nexus.agents.responses_stream import ResponseUsageRejected

    item = event("response." + status, usage=False)
    item["response"].update(
        error={"code": code or "PRIVATE", "message": "PRIVATE"},
        incomplete_details={"reason": reason or "PRIVATE"},
    )
    if field != "absent":
        item["response"]["usage"] = None if field == "null" else "PRIVATE"
    # An unrelated envelope counter and a second terminal are not usage receipts.
    item["usage"] = event()["response"]["usage"]
    wire = "event: response." + status + "\r\ndata: " + json.dumps(item) + "\r\n\r\n"
    body = Body((wire + "data: " + json.dumps(event()) + "\n\n").encode())
    now = asyncio.get_running_loop().time()
    published = []
    with observe_claim(now):
        with observe_stage(1):
            result = await collect_response_stage(
                response(body),
                work_deadline=now + 5,
                cleanup_deadline=now + 10,
                on_terminal=lambda *args: published.append(args),
            )
        timeline = native_timeline().root["research"]
    assert isinstance(result.error, ResponseUsageRejected)
    assert result.error.reason == ("shape" if field == "present" else "missing")
    assert result.terminal is None and result.facts.usage is None and not published
    assert result.cleanup.confirmed and body.closes == 1
    assert timeline["first_event"] <= timeline["terminal_seen"] <= timeline["stream_wait_ended"]
    assert asdict(result.rejected_terminal) == {
        "status": status,
        "usage_field": field,
        "event_usage_present": True,
        "error_code": code,
        "error_type": None,
        "stream_error_type": None,
        "error_state": "known" if status == "failed" else "not_applicable",
        "stream_error_state": None,
        "stream_error_code": None,
        "incomplete_reason": reason,
    }
    assert "PRIVATE" not in repr(result.rejected_terminal)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["failed", "incomplete"])
async def test_rejected_terminal_omits_untrusted_values(status):
    item = event("response." + status, usage=False)
    item["response"].update(error={"code": ["PRIVATE"]}, incomplete_details={"reason": "PRIVATE"})
    body = Body(("data: " + json.dumps(item) + "\n\n").encode())
    now = asyncio.get_running_loop().time()
    result = await collect_response_stage(
        response(body), work_deadline=now + 5, cleanup_deadline=now + 10
    )
    assert result.rejected_terminal.status == status
    assert result.rejected_terminal.error_code is result.rejected_terminal.incomplete_reason is None
    assert result.rejected_terminal.event_usage_present is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields, state",
    [
        ({}, "absent"),
        ({"error": None}, "null"),
        ({"error": "PRIVATE"}, "invalid_object"),
        ({"error": {"message": "PRIVATE"}}, "code_absent"),
        ({"error": {"code": None}}, "code_null"),
        ({"error": {"code": ["PRIVATE"]}}, "invalid_code"),
        ({"error": {"code": "PRIVATE"}}, "unknown_code"),
    ],
)
async def test_failed_null_does_not_conflate_missing_and_redacted_codes(fields, state):
    item = event("response.failed", usage=False)
    item["response"].update(usage=None, **fields)
    earlier = {"type": "error", "code": "server_error", "message": "PRIVATE"}
    body = Body("".join(f"data: {json.dumps(e)}\n\n" for e in (earlier, item)).encode())
    now = asyncio.get_running_loop().time()
    result = await collect_response_stage(
        response(body), work_deadline=now + 5, cleanup_deadline=now + 10
    )
    rejected = result.rejected_terminal
    assert rejected.error_state == state and rejected.error_code is None
    assert rejected.stream_error_state == "known" and rejected.stream_error_code == "server_error"
    assert "PRIVATE" not in repr(rejected)
    assert result.terminal is result.facts.usage is None and result.cleanup.confirmed


def test_provider_trace_never_copies_arbitrary_headers():
    token = "req_" + "a" * 32
    assert provider_request_id(None) is None
    for value in (token, token[4:], "PRIVATE", "req_PRIVATE", token + ", " + token, token + "00"):
        received = httpx.Response(200, headers={"X-Request-Id": value})
        assert provider_request_id(received) == (value if value in (token, token[4:]) else None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code,label",
    [
        ("credit_balance_exhausted", "预付余额"),
        ("organization_usage_limit_exceeded", "获批上限"),
        ("organization_spend_limit_exceeded", "组织支出"),
        ("project_spend_limit_exceeded", "项目支出"),
        ("api_key_spend_limit_exceeded", "密钥支出"),
        ("PRIVATE", "服务商余额和限额"),
    ],
)
async def test_streamed_quota_error_preserves_cause_without_disclosing_text(code, label):
    from dataclasses import asdict

    from nexus.workbench.research_terminal import _description

    billing = {"type": "insufficient_quota", "code": code, "message": "PRIVATE"}
    item = event("response.failed", usage=False)
    item["response"].update(usage=None, error=billing)
    events = [
        event("response.created", usage=False),
        event("response.in_progress", usage=False),
        {"type": "error", "error": billing},
        item,
    ]
    body = Body("".join(f"data: {json.dumps(e)}\n\n" for e in events).encode())
    now = asyncio.get_running_loop().time()
    result = await collect_response_stage(
        response(body), work_deadline=now + 5, cleanup_deadline=now + 10
    )
    r = result.rejected_terminal
    assert r.error_type == r.stream_error_type == "insufficient_quota"
    assert r.error_code == r.stream_error_code == (None if code == "PRIVATE" else code)
    assert result.cleanup.confirmed and result.facts.usage is None and result.terminal is None
    assert "PRIVATE" not in repr(r)
    detail = _description(
        {
            "failure_code": "RESPONSES_PROVIDER_FAILED",
            "usage_failure_code": "RESPONSES_USAGE_UNKNOWN",
            "response_usage_rejection": "missing",
            "response_terminal": asdict(r),
        }
    )
    assert label in detail and "费用未知" in detail and "PRIVATE" not in detail


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "last", [b"null", b'{"input_tokens":7,"output_tokens":3,"total_tokens":10}']
)
async def test_duplicate_usage_cannot_silently_replace_the_original_field(last):
    wire = json.dumps(event()).encode()[:-2] + b',"usage":' + last + b"}}"
    body = Body(b"data: " + wire + b"\n\n")
    now = asyncio.get_running_loop().time()
    result = await collect_response_stage(
        response(body), work_deadline=now + 5, cleanup_deadline=now + 10
    )
    assert str(result.error) == "RESPONSES_EVENT_INVALID"
    assert result.terminal is result.facts.usage is result.rejected_terminal is None
    assert result.cleanup.confirmed and body.closes == 1
