"""Bounded, read-only explanation of a Responses terminal with unverifiable usage."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.persistence.models.runtime import AuditEvent, Job

# Only query a failed job with a validated output. The writer appends the event
# in the closing transaction with a UUIDv7. Clock skew outside the narrow index
# range costs specificity, never a fallback scan over the entire audit history.
_FAILURE = text("""
    SELECT e.* FROM audit_events e
    JOIN research_stage_authorization a ON a.run_id=:run AND a.job_id=:job AND a.stage=:stage
    JOIN research_stage_route r ON r.run_id=a.run_id
    JOIN research_stage_terminal t ON t.run_id=a.run_id
    WHERE e.id>=:lo AND e.id<:hi
      AND e.action='research.stage_failure' AND e.actor_id='research-stage-worker'
      AND e.schema_version='research_stage_failure_v1' AND e.chain_version='audit_jcs_sha256_v1'
      AND e.created_at<=:read_at AND e.occurred_at=t.closed_at AND t.closed_at=:finished
      AND NOT t.known AND a.authorized_at<=t.closed_at
      AND e.payload @> jsonb_build_object(
          'run_id',a.run_id::text, 'job_id',a.job_id::text, 'scope_id',r.scope_id::text,
          'stage',a.stage, 'attempt_no',a.attempt_no, 'fence_token',a.fence_token,
          'failure_phase','transport', 'exception_kind','protocol_rejected')
      AND e.previous_hash=CASE WHEN e.event_seq=1 THEN repeat('0',64)
          ELSE (SELECT p.event_hash FROM audit_events p WHERE p.event_seq=e.event_seq-1) END
    LIMIT 2
""")


_BILLING = {
    "credit_balance_exhausted": "模型服务预付余额已用完",
    "organization_usage_limit_exceeded": "模型服务组织月度用量已达获批上限",
    "organization_spend_limit_exceeded": "模型服务组织支出已达上限",
    "project_spend_limit_exceeded": "模型服务项目支出已达上限",
    "api_key_spend_limit_exceeded": "模型服务密钥支出已达上限",
    "billing_hard_limit_reached": "模型服务支出已达上限",
    "insufficient_quota": "模型服务额度不足，请核对服务商余额和限额",
}


def _description(payload: dict[str, object], *, http_rejection: bool = False) -> str | None:
    if http_rejection:
        code = payload.get("billing_code")
        if (
            payload.get("failure_code") == "RESPONSES_BILLING_REJECTED"
            and isinstance(code, str)
            and code in _BILLING
        ):
            return f"{_BILLING[code]}。费用未知，原预算预留不变。"
        return None
    terminal = payload.get("response_terminal")
    if not isinstance(terminal, dict):
        return None
    status = terminal.get("status")
    if (
        status not in ("failed", "incomplete")
        or type(terminal.get("event_usage_present")) is not bool
    ):
        return None
    # Old writers stored the usage error only. Do not infer a provider code
    # from their null field, or use an earlier stream error as the final cause.
    if payload.get("failure_code") == "RESPONSES_USAGE_UNKNOWN":
        if "usage_failure_code" in payload or "error_state" in terminal:
            return None
    elif (
        payload.get("failure_code") != f"RESPONSES_PROVIDER_{status.upper()}"
        or payload.get("usage_failure_code") != "RESPONSES_USAGE_UNKNOWN"
    ):
        return None
    field = terminal.get("usage_field")
    rejection = payload.get("response_usage_rejection")
    if field in ("absent", "null") and rejection == "missing":
        usage = "用量为空" if field == "null" else "缺少用量字段"
        if terminal["event_usage_present"]:
            usage = "响应内的用量无法核实"
    elif field == "present" and rejection in ("shape", "counters", "total"):
        usage = "用量校验未通过"
    else:
        return None
    if status == "failed":
        cause = "模型服务返回失败"
        code, state = terminal.get("error_code"), terminal.get("error_state")
        if state == "known" and not isinstance(code, str):
            return None
        if code is not None:
            if not isinstance(code, str) or state not in (None, "known"):
                return None
            if code in _BILLING:
                cause = _BILLING[code]
            elif code == "server_error":
                cause += "（服务端错误）"
            elif code == "rate_limit_exceeded":
                cause += "（请求限流）"
            elif code == "invalid_prompt":
                cause += "（输入被拒绝）"
            elif code == "data_residency_mismatch":
                cause += "（数据驻留要求不匹配）"
            elif code in ("bio_policy", "misalignment_policy_violation"):
                cause += "（服务策略限制）"
        elif terminal.get("error_type") == "insufficient_quota":
            cause = _BILLING["insufficient_quota"]
        elif state == "unknown_code":
            cause += "（错误码未收录）"
        elif state in ("absent", "null", "code_absent", "code_null"):
            cause += "（未提供错误码）"
        else:
            cause += "（具体原因无法确认）"
    else:
        cause = "模型响应未完成"
        if terminal.get("incomplete_reason") == "max_output_tokens":
            cause += "（达到输出上限）"
        elif terminal.get("incomplete_reason") == "content_filter":
            cause += "（内容过滤）"
    return f"{cause}，{usage}。费用未知，原预算预留不变。"


async def terminal_description(
    session: AsyncSession,
    *,
    run_id: UUID,
    job: Job,
    stage: int,
    read_at: datetime,
    http_rejection: bool = False,
) -> str | None:
    if not isinstance(job.id, UUID) or job.finished_at is None or job.finished_at > read_at:
        return None
    ms = int(job.finished_at.timestamp() * 1000)
    events = tuple(
        await session.scalars(
            select(AuditEvent).from_statement(_FAILURE),
            {
                "run": run_id,
                "job": job.id,
                "stage": stage,
                "read_at": read_at,
                "finished": job.finished_at,
                "lo": UUID(int=(ms - 5000) << 80),
                "hi": UUID(int=(ms + 5001) << 80),
            },
        )
    )
    if len(events) != 1:
        return None
    event = events[0]
    try:
        canonical = canonical_audit_event(
            AuditChainInput(
                event_seq=event.event_seq,
                occurred_at=event.occurred_at,
                actor_id=event.actor_id,
                action=event.action,
                schema_version=event.schema_version,
                payload=event.payload,
            )
        )
        if (
            canonical != event.canonical_event
            or audit_event_hash(event.previous_hash, canonical) != event.event_hash
        ):
            return None
    except (ValueError, TypeError):
        return None
    return _description(event.payload, http_rejection=http_rejection)
