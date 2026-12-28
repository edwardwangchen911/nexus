"""The final subscription gate has no authority outside its original bounded synthesis."""

import asyncio
from datetime import UTC, datetime, timedelta
from functools import partial
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from nexus.agents import astra_sdk_runtime as runtime
from nexus.agents import astra_sdk_synthesis as gate
from nexus.agents import portfolio_synthesis_worker as worker
from nexus.agents.codex_sdk import MODEL_ID
from nexus.agents.portfolio_synthesis_persistence import _sdk_synthesis_usage_cost
from nexus.agents.synthesis_lifecycle import BOUNDED_SYNTHESIS_JOB, SynthesisDeadline
from nexus.settings import AgentRuntimeMode, EngineSettings
from sqlalchemy.ext.asyncio import AsyncSession
from unit.agents.test_astra_sdk_profile import _row


def _fixture(monkeypatch, invalid=None):
    now = datetime(2026, 12, 18, 15, tzinfo=UTC)
    model = _row(id=uuid4())
    account, batch = uuid4(), uuid4()
    settings = EngineSettings.model_construct(
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        agent_paper_account_id=account,
        agent_paper_candidate_batch_id=batch,
        agent_paper_formal_model_config_id=model.id,
        openai_reasoning_model=model.model_id,
        openai_extraction_model=model.model_id,
    )
    prompt = SimpleNamespace(
        role="portfolio_decision",
        version=next(iter(gate.ORDINARY_SYNTHESIS_PROMPT_VERSIONS)),
        created_at=now - timedelta(days=2),
        content="synthetic",
        content_hash=sha256(b"synthetic").hexdigest(),
    )
    run = SimpleNamespace(
        id=uuid4(),
        model_config_id=model.id,
        model_hash=model.config_hash,
        pricing_version=model.version,
        input_hash="a" * 64,
        status="running",
        prompt_version_id=uuid4(),
        prompt_hash=prompt.content_hash,
    )
    frozen = SimpleNamespace(
        account_id=account,
        candidate_batch_id=batch,
        prompt_version=prompt.version,
        admitted_at=now - timedelta(minutes=5),
        expires_at=now + timedelta(minutes=20),
        model_dump=Mock(return_value={"source": "approved"}),
    )
    hold = SimpleNamespace(
        state="reserved",
        pricing_version=run.pricing_version,
        settled_usd=None,
        reserved_usd=0,
        business_date=now.date(),
    )
    claim = SimpleNamespace(
        payload={"run_id": str(run.id)},
        schema_version=BOUNDED_SYNTHESIS_JOB,
        expires_at=now + timedelta(seconds=120),
    )
    job = SimpleNamespace(
        payload=dict(claim.payload), schema_version=claim.schema_version, input_hash=run.input_hash
    )
    lease = SimpleNamespace(expires_at=claim.expires_at)
    payload = dict(
        instructions=prompt.content,
        input_hash=run.input_hash,
        frozen_input=frozen.model_dump(mode="json"),
    )
    transport = worker.CodexSynthesisTransport(formal_stage_capacity=True, sdk_profile=model)
    if invalid == "lease":
        lease.expires_at += timedelta(seconds=30)
    if invalid == "model":
        model.platform_profile = {"model": model.model_id}
    if invalid == "account":
        frozen.account_id = uuid4()
    if invalid == "batch":
        frozen.candidate_batch_id = uuid4()
    if invalid == "claim":
        job.payload["run_id"] = str(uuid4())
    if invalid == "prompt":
        prompt.content = "changed"
    if invalid == "payload":
        payload["frozen_input"] = {"source": "changed"}
    if invalid == "day":
        hold.business_date -= timedelta(days=1)
    if invalid == "released":
        hold.state = "released"
    if invalid == "expired":
        frozen.expires_at = now
    if invalid == "terra":
        transport = worker.CodexSynthesisTransport(formal_stage_capacity=True)
    if invalid == "v1":
        claim.schema_version = "portfolio_synthesis_job_v1"
    session = AsyncMock(spec=AsyncSession)
    session.begin = AsyncMock()
    session.__aenter__.return_value = session
    session.info = {"engine_settings": settings}
    session.scalar.side_effect = [now, hold, now]
    session.get.side_effect = [run, model, prompt]
    monkeypatch.setattr(gate, "_lock_active_claim", AsyncMock(return_value=(job, lease, object())))
    monkeypatch.setattr(gate, "load_frozen_synthesis_authority", AsyncMock(return_value=frozen))
    monkeypatch.setattr(
        worker, "formal_synthesis_job_qualified", AsyncMock(return_value=invalid != "source")
    )
    for name in (
        "require_synthesis_not_accepted",
        "require_single_sol_successor_history",
        "require_for_account_send",
        "require_native_new_send",
        "require_host_send",
        "recheck_sdk_dispatch",
    ):
        monkeypatch.setattr(
            gate, name, AsyncMock(side_effect=ValueError("blocked") if invalid == name else None)
        )
    monkeypatch.setattr(
        runtime,
        "require_included_subscription",
        Mock(side_effect=ValueError("blocked") if invalid == "quota" else None),
    )
    return (
        session,
        partial(
            gate.astra_synthesis_fence,
            Mock(return_value=session),
            claim=claim,
            transport=transport,
            run_id=run.id,
            payload=payload,
            lifecycle=SynthesisDeadline(asyncio.get_running_loop().time()),
        ),
        account,
        run,
    )


@pytest.mark.asyncio
async def test_claim_and_original_fences_are_held_through_the_turn_even_on_cancellation(
    monkeypatch,
):
    session, fence, account, run = _fixture(monkeypatch)
    with pytest.raises(asyncio.CancelledError):
        async with fence():
            gate.require_for_account_send.assert_awaited_once_with(
                session, account, fenced_transport=True
            )
            gate.require_host_send.assert_awaited_once_with(session, account, native_research=True)
            gate.require_native_new_send.assert_awaited_once_with(
                session, kind="synthesis", run_id=run.id
            )
            gate.require_synthesis_not_accepted.assert_awaited_once_with(session, run.id)
            gate.require_single_sol_successor_history.assert_awaited_once()
            gate.recheck_sdk_dispatch.assert_awaited_once_with(session, account=account)
            runtime.require_included_subscription.assert_called_once()
            session.__aexit__.assert_not_awaited()
            raise asyncio.CancelledError
    session.__aexit__.assert_awaited_once()
    session.commit.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid",
    [
        "lease",
        "model",
        "account",
        "batch",
        "claim",
        "prompt",
        "payload",
        "day",
        "released",
        "expired",
        "terra",
        "v1",
        "source",
        "quota",
        "require_synthesis_not_accepted",
        "require_single_sol_successor_history",
        "require_for_account_send",
        "require_native_new_send",
        "require_host_send",
        "recheck_sdk_dispatch",
    ],
)
async def test_drift_after_claim_never_reaches_submission(monkeypatch, invalid):
    session, fence, *_ = _fixture(monkeypatch, invalid)
    with pytest.raises(ValueError):
        async with fence():
            pytest.fail("unexpected authorization")
    if invalid not in {"terra", "v1"}:
        session.__aexit__.assert_awaited_once()
    session.commit.assert_not_called()


@pytest.mark.parametrize("tokens", [(64001, 20), (30, 8193)])
def test_overrun_retains_verified_counts_only_on_failed_astra_synthesis(tokens):
    model = _row()
    assert _sdk_synthesis_usage_cost(model, "failed", *tokens) == 0
    for status in ("abstained", "completed"):
        with pytest.raises(ValueError, match="PORTFOLIO_SYNTHESIS_USAGE_INVALID"):
            _sdk_synthesis_usage_cost(model, status, *tokens)
        assert _sdk_synthesis_usage_cost(model, status, 64000, 8192) == 0
    old = _row(model_id=MODEL_ID, max_input_tokens=96000)
    with pytest.raises(ValueError, match="exceeded immutable model limits"):
        _sdk_synthesis_usage_cost(old, "failed", 100, 8193)


@pytest.mark.asyncio
async def test_submission_waits_without_db_and_yields_account_during_inference(monkeypatch):
    from nexus.paper.account_transaction_turn import account_transaction_turn

    session, fence, *_ = _fixture(monkeypatch)
    settings = session.info["engine_settings"].model_copy(
        update={"database_url": "postgresql+asyncpg://127.0.0.1/nexus_test_scan"}
    )
    session.info["engine_settings"] = settings
    waiting = asyncio.Event()

    async def scan():
        async with account_transaction_turn(settings):
            session.__aexit__.assert_not_awaited()

    async def send():
        waiting.set()
        async with fence():
            await asyncio.wait_for(asyncio.create_task(scan()), 1)

    async with account_transaction_turn(settings):
        task = asyncio.create_task(send())
        await waiting.wait()
        assert not task.done()
        session.begin.assert_not_called()
    await asyncio.wait_for(task, 2)
    session.__aexit__.assert_awaited_once()
