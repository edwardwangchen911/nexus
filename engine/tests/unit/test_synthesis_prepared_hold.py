"""Prepared-only monitor proof rejects uncertain execution without changing paid proof."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.portfolio_synthesis_diagnostics import FailureObservation
from nexus.paper import synthesis_prepared_hold as subject


@pytest.fixture
def case(monkeypatch):
    at = datetime(2026, 12, 10, tzinfo=UTC)
    run_id, job_id, model_id, prompt_id, attempt_id, token = (uuid4() for _ in range(6))
    attempt = NS(
        id=attempt_id,
        job_id=job_id,
        outcome="lost",
        error_code="LEASE_EXPIRED",
        attempt_no=1,
        worker_id="old",
        lease_token=token,
        fence_token=1,
        started_at=at,
        finished_at=at + timedelta(seconds=200),
    )
    lease = NS(
        job_id=job_id,
        worker_id="old",
        lease_token=token,
        fence_token=1,
        heartbeat_at=at,
        expires_at=at + timedelta(seconds=120),
    )
    job = NS(
        id=job_id,
        status="dead_letter",
        last_error_code="LEASE_EXPIRED",
        result_code=None,
        retry_policy="never",
        max_attempts=1,
        attempt_count=1,
        manual_retry_count=0,
        started_at=at,
        finished_at=attempt.finished_at,
        payload={"run_id": str(run_id)},
        input_hash="a" * 64,
    )
    run = NS(
        id=run_id,
        created_at=at,
        completed_at=job.finished_at,
        status="failed",
        input_tokens=None,
        output_tokens=None,
        settled_cost_usd=None,
        model_config_id=model_id,
        model_hash="b" * 64,
        prompt_version_id=prompt_id,
        input_hash=job.input_hash,
        pricing_version="fixture",
        frozen_input={},
        research_output_ids=[uuid4()],
    )
    model = NS(id=model_id, config_hash=run.model_hash)
    prompt = NS(id=prompt_id, content="fixture")
    payload = dict(
        job_id=str(job_id),
        run_id=str(run_id),
        input_hash=run.input_hash,
        model_hash=run.model_hash,
        pricing_version=run.pricing_version,
        price_hash="c" * 64,
        body_hash=subject.wire_digest(b"fixture-wire"),
        credential_binding_hash="d" * 64,
    )
    receipt = NS(
        action="portfolio.responses.prepared",
        schema_version="sol_portfolio_responses_v1",
        actor_id=f"sol-portfolio:{job_id}",
        occurred_at=at,
        payload=payload,
        event_hash="e" * 64,
    )
    detail = NS(
        job_id=job_id,
        attempt_id=attempt_id,
        attempt_no=1,
        fence_token=1,
        observation=FailureObservation(local="orphan_prepared"),
        model_dump=lambda **kw: {"local": "orphan_prepared"},
    )
    diagnostic = NS(state="valid", diagnostic=detail)
    monkeypatch.setattr(subject, "read_synthesis_failure", AsyncMock(return_value=diagnostic))
    monkeypatch.setattr(subject, "sol_business_model_matches", lambda _: True)
    monkeypatch.setattr(subject, "compile_request", lambda *a: b"fixture-wire")
    monkeypatch.setattr(subject, "original_price", lambda _: NS(content_hash="c" * 64))
    from nexus.paper import synthesis_usage_acceptance

    monkeypatch.setattr(synthesis_usage_acceptance, "_require_canonical_audit_event", AsyncMock())
    from nexus.agents import platform_native

    monkeypatch.setattr(
        platform_native,
        "read_native_allocation",
        AsyncMock(return_value=({"credential_binding_hash": "d" * 64}, None)),
    )
    session = NS(get=AsyncMock(side_effect=[NS(run_id=uuid4()), NS(model_config_id=model_id)]))
    args = dict(
        session=session,
        job=job,
        attempt=attempt,
        lease=lease,
        run=run,
        model=model,
        prompt=prompt,
        receipts=[receipt],
        source_started=at - timedelta(seconds=1),
        exited_at=at + timedelta(seconds=50),
        now=at + timedelta(seconds=300),
    )
    return args, diagnostic


@pytest.mark.asyncio
async def test_exact_prepared_orphan_proves_monitoring_only(case):
    args, _ = case
    assert len(await subject.require_closed_prepared_orphan(**args)) == 64
    assert args["run"].settled_cost_usd is None
    assert args["job"].status == "dead_letter"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad",
    [
        "running_origin",
        "missing_diagnostic",
        "wrong_attempt",
        "extra_event",
        "other_schema",
        "authorized",
        "late_prepared",
        "live_lease",
        "renewed_after_exit",
        "claim_before_host",
        "wrong_worker",
        "wrong_fence",
        "retry",
        "known_cost",
        "wrong_body",
        "wrong_credential",
        "wrong_price",
        "extra_payload",
        "future_close",
        "not_closed",
    ],
)
async def test_prepared_monitor_proof_rejects_conflict(case, bad):
    args, diagnostic = case
    receipt = args["receipts"][0]
    if bad == "running_origin":
        diagnostic.diagnostic.observation = FailureObservation(local="orphan_running")
    elif bad == "missing_diagnostic":
        diagnostic.state = "missing"
    elif bad == "wrong_attempt":
        diagnostic.diagnostic.attempt_id = uuid4()
    elif bad == "extra_event":
        args["receipts"].append(receipt)
    elif bad == "other_schema":
        receipt.schema_version = "future"
    elif bad == "authorized":
        receipt.action = "portfolio.responses.authorized"
    elif bad == "late_prepared":
        receipt.occurred_at = args["now"]
    elif bad == "live_lease":
        args["lease"].expires_at = args["now"] + timedelta(seconds=1)
    elif bad == "renewed_after_exit":
        args["lease"].heartbeat_at = args["exited_at"] + timedelta(seconds=1)
    elif bad == "claim_before_host":
        args["source_started"] = args["job"].started_at + timedelta(seconds=1)
    elif bad == "wrong_worker":
        args["attempt"].worker_id = "different"
    elif bad == "wrong_fence":
        args["attempt"].fence_token = 2
    elif bad == "retry":
        args["job"].manual_retry_count = 1
    elif bad == "known_cost":
        args["run"].settled_cost_usd = 0
    elif bad == "wrong_body":
        receipt.payload["body_hash"] = "f" * 64
    elif bad == "wrong_credential":
        receipt.payload["credential_binding_hash"] = "f" * 64
    elif bad == "wrong_price":
        receipt.payload["price_hash"] = "f" * 64
    elif bad == "extra_payload":
        receipt.payload["extra"] = True
    elif bad == "future_close":
        args["job"].finished_at = args["now"] + timedelta(seconds=1)
    elif bad == "not_closed":
        args["job"].status = "running"
    with pytest.raises(ValueError, match=subject.BLOCKED):
        await subject.require_closed_prepared_orphan(**args)
