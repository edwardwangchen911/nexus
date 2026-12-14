"""Post-header HTTP observation and owned cleanup; no request/authorization is created.

The native lifecycle must persist these facts before propagating the original
error. A local close never supplies missing provider completion or usage.
Pre-header transport ownership and native experiment-stage routing remain separate.
"""

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any, cast, get_args

import httpx

from nexus.agents.http_failure import HttpResponseRejected, ProviderErrorCode
from nexus.agents.research_timing import mark
from nexus.agents.responses_stream import (
    HttpCleanupResult,
    ResponsesStreamFacts,
    ResponseUsageRejected,
    StreamProtocolError,
    close_owned_stream,
)

# The response envelope includes instructions, schema and usage in addition to
# business output. Bound encoded SSE separately from the validated output text.
_MAX_EVENT_WIRE_BYTES = 1024 * 1024
_MAX_STREAM_WIRE_BYTES = 16 * _MAX_EVENT_WIRE_BYTES


async def _sse_lines(stream: httpx.AsyncByteStream, deadline: float) -> AsyncIterator[str]:
    """Count wire bytes in order, including comments, delimiters and split lines."""
    loop = asyncio.get_running_loop()
    pending = bytearray()
    event_remaining = _MAX_EVENT_WIRE_BYTES
    stream_remaining = _MAX_STREAM_WIRE_BYTES
    async for chunk in stream:
        if chunk:
            mark("first_body_chunk")
        if not chunk and loop.time() >= deadline:
            raise TimeoutError("RESPONSES_WORK_DEADLINE")
        offset = 0
        while offset < len(chunk):
            if loop.time() >= deadline:
                raise TimeoutError("RESPONSES_WORK_DEADLINE")
            # Search and copy a bounded slice even for one oversized transport chunk.
            end = min(offset + 65536, len(chunk))
            lf = chunk.find(b"\n", offset, end)
            stop = end if lf < 0 else lf + 1
            size = stop - offset
            if size > min(event_remaining, stream_remaining):
                if event_remaining < stream_remaining:
                    raise StreamProtocolError("RESPONSES_EVENT_TOO_LARGE")
                raise StreamProtocolError("RESPONSES_STREAM_TOO_LARGE")
            event_remaining -= size
            stream_remaining -= size
            line_end = end if lf < 0 else lf
            pending.extend(chunk[offset:line_end])
            offset = stop
            if lf >= 0:
                if pending.endswith(b"\r"):
                    pending.pop()
                line = pending.decode("utf-8")
                pending.clear()
                if not line:
                    event_remaining = _MAX_EVENT_WIRE_BYTES
                yield line
    if loop.time() >= deadline:
        raise TimeoutError("RESPONSES_WORK_DEADLINE")
    if pending:
        raise StreamProtocolError("RESPONSES_STREAM_TRUNCATED")


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    # Reject ambiguous wire evidence before a last-wins decoder can replace usage.
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise StreamProtocolError("RESPONSES_EVENT_INVALID")
        result[key] = value
    return result


@dataclass(frozen=True)
class RejectedTerminal:
    """Only fixed transport diagnostics. Never an output or a billing receipt."""

    status: str
    usage_field: str
    event_usage_present: bool
    error_code: str | None
    incomplete_reason: str | None

    @classmethod
    def from_event(cls, event: dict[str, Any]) -> "RejectedTerminal":
        # Called only after observe has checked the event type, identity and status.
        response = event["response"]
        status = response["status"]
        field = (
            "absent"
            if "usage" not in response
            else "null"
            if response["usage"] is None
            else "present"
        )
        error = response.get("error")
        code = error.get("code") if status == "failed" and isinstance(error, dict) else None
        details = response.get("incomplete_details")
        reason = (
            details.get("reason") if status == "incomplete" and isinstance(details, dict) else None
        )
        return cls(
            status=status,
            usage_field=field,
            event_usage_present="usage" in event,
            error_code=code
            if isinstance(code, str)
            and (code == "invalid_prompt" or code in get_args(ProviderErrorCode.__value__))
            else None,
            incomplete_reason=reason if reason in ("max_output_tokens", "content_filter") else None,
        )


@dataclass(frozen=True)
class HttpStageObservation:
    facts: ResponsesStreamFacts
    terminal: dict[str, Any] | None
    error: BaseException | None
    cleanup: HttpCleanupResult
    rejected_terminal: RejectedTerminal | None = None


async def _read_rejection_code(
    response: httpx.Response, rejection: HttpResponseRejected, *, work_deadline: float
) -> None:
    """At most 8 KiB/one second of this existing response, inside the original deadline.

    This diagnostic is not a usage receipt. Never read a second response, decode
    arbitrary compression, retain message text, or let an error-body failure
    overwrite the already observed HTTP rejection.
    """
    if (
        response.headers.get("content-type", "").split(";")[0].strip() != "application/json"
        or response.headers.get("content-encoding", "identity") != "identity"
        or response.is_stream_consumed
        or response.is_closed
        or not isinstance(response.stream, httpx.AsyncByteStream)
    ):
        return
    try:
        async with asyncio.timeout_at(min(work_deadline, asyncio.get_running_loop().time() + 1)):
            response.is_stream_consumed = True
            body = bytearray()
            async for chunk in response.stream:
                if len(body) + len(chunk) > 8192:
                    rejection.body_state = "too_large"
                    return
                body.extend(chunk)
            value = json.loads(body)
            error = value.get("error") if isinstance(value, dict) else None
            if not isinstance(error, dict):
                rejection.body_state = "malformed"
                return
            code = error.get("code")
            if isinstance(code, str) and code in get_args(ProviderErrorCode.__value__):
                rejection.provider_error_code = cast(ProviderErrorCode, code)
            rejection.body_state = "parsed"
    except (ValueError, UnicodeError):
        rejection.body_state = "malformed"
    except Exception:
        rejection.body_state = "unavailable"


async def collect_response_stage(
    response: httpx.Response,
    *,
    work_deadline: float,
    cleanup_deadline: float,
    on_terminal: Callable[[dict[str, Any], ResponsesStreamFacts], None] | None = None,
) -> HttpStageObservation:
    """Read this exact response once, then close it within the original cleanup bound.

    This returns observations, not a successful product result. In particular,
    failed/incomplete can have known usage, and a completed event can be followed
    by a stream error. Both the primary error and cleanup failure are retained.
    """
    loop = asyncio.get_running_loop()
    facts, terminal = ResponsesStreamFacts(), None
    rejection: HttpResponseRejected | None = None
    rejected_terminal: RejectedTerminal | None = None

    async def receive() -> object:
        nonlocal terminal, rejection, rejected_terminal
        if loop.time() >= work_deadline:
            raise TimeoutError("RESPONSES_WORK_DEADLINE")
        if work_deadline >= cleanup_deadline:
            raise StreamProtocolError("RESPONSES_DEADLINE_INVALID")
        if response.status_code != 200:
            rejection = HttpResponseRejected()
            await _read_rejection_code(response, rejection, work_deadline=work_deadline)
            raise rejection
        if response.headers.get("content-type", "").split(";")[0].strip() != "text/event-stream":
            raise StreamProtocolError("RESPONSES_STREAM_UNAVAILABLE")
        if (
            response.is_stream_consumed
            or response.is_closed
            or not isinstance(response.stream, httpx.AsyncByteStream)
            or response.headers.get("content-encoding", "identity") != "identity"
        ):
            raise StreamProtocolError("RESPONSES_STREAM_UNAVAILABLE")
        response.is_stream_consumed = True

        data: list[str] = []
        event_name: str | None = None
        ended = False
        async for line in _sse_lines(response.stream, work_deadline):
            if line == "":
                if not data:
                    event_name = None
                    continue
                value = "\n".join(data)
                data = []
                if value == "[DONE]":
                    if ended or terminal is None:
                        raise StreamProtocolError("RESPONSES_TERMINAL_MISSING")
                    ended = True
                    event_name = None
                    continue
                if ended:
                    raise StreamProtocolError("RESPONSES_EVENT_AFTER_TERMINAL")
                event = json.loads(value, object_pairs_hook=_unique_fields)
                if not isinstance(event, dict) or (
                    event_name is not None and event.get("type") != event_name
                ):
                    raise StreamProtocolError("RESPONSES_EVENT_INVALID")
                if terminal is not None:
                    raise StreamProtocolError("RESPONSES_EVENT_AFTER_TERMINAL")
                if loop.time() >= work_deadline:
                    raise TimeoutError("RESPONSES_WORK_DEADLINE")
                try:
                    facts.observe(event)
                except ResponseUsageRejected:
                    # A terminal was seen, but it cannot enter the publication callback.
                    mark("first_event")
                    mark("terminal_seen")
                    rejected_terminal = RejectedTerminal.from_event(event)
                    raise
                mark("first_event")
                if facts.terminal_status is not None:
                    mark("terminal_seen")
                    terminal = event["response"]
                    if on_terminal is not None:
                        on_terminal(terminal, facts)
                event_name = None
            elif line.startswith(":"):
                continue
            elif line.startswith("data:"):
                data.append(line[5:].removeprefix(" "))
            elif line.startswith("event:"):
                if event_name is not None:
                    raise StreamProtocolError("RESPONSES_EVENT_INVALID")
                event_name = line[6:].removeprefix(" ")
        if data or event_name is not None:
            raise StreamProtocolError("RESPONSES_STREAM_TRUNCATED")
        if terminal is None:
            raise StreamProtocolError("RESPONSES_TERMINAL_MISSING")
        return None

    task = asyncio.create_task(receive())
    primary: BaseException | None = None
    try:
        done, _ = await asyncio.wait({task}, timeout=max(0, work_deadline - loop.time()))
        if not done:
            raise TimeoutError("RESPONSES_WORK_DEADLINE")
        await task
    except BaseException as error:
        # A diagnostic body read must not replace an already observed rejection
        # when the original work deadline wins the race. Cancellation remains
        # cancellation, and neither branch supplies a remote usage receipt.
        if isinstance(error, TimeoutError) and rejection is not None:
            if rejection.body_state == "not_read":
                rejection.body_state = "unavailable"
            primary = rejection
        else:
            primary = error
    mark("stream_wait_ended")
    cleanup = await close_owned_stream(response, task, deadline=cleanup_deadline)
    if cleanup.confirmed:
        facts.confirm_local_cleanup(stream_closed=response.is_closed, request_task_done=task.done())
    return HttpStageObservation(facts, terminal, primary, cleanup, rejected_terminal)
