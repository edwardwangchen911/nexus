"""Replay the first locked claim through the actual research-only host policy."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus import worker
from nexus.agents import codex_formal_stage
from nexus.agents.research_stages import routes
from nexus.paper import host_probe_state as host
from nexus.paper import independent_unknown_acceptance, synthesis_prepared_disposition
from nexus.persistence.models.agents import AgentModelConfigRecord, AgentResearchRunRecord
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment
from sqlalchemy.ext.asyncio import AsyncSession
from unit.agents.test_astra_sdk_profile import _TERRA_HASH, _row


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("case", "result"),
    [
        ("formal", True),
        ("increment", True),
        ("terra", False),
        ("paused", False),
        ("invalid_activation", False),
        ("history", False),
        ("qualification", False),
        ("missing_account", "STAGED_ROUTE_BINDING_INVALID"),
        ("different_account", "STAGED_ROUTE_BINDING_INVALID"),
        ("drift_hash", "STAGED_ROUTE_BINDING_INVALID"),
        ("drift_settings", "STAGED_ROUTE_BINDING_INVALID"),
        ("drift_run", "STAGED_ROUTE_BINDING_INVALID"),
        ("drift_route", "STAGED_ROUTE_BINDING_INVALID"),
        ("independent", "CODEX_FORMAL_AUTHORITY_INVALID"),
        ("comparison", "CODEX_FORMAL_AUTHORITY_INVALID"),
        ("different_job", "CODEX_FORMAL_AUTHORITY_INVALID"),
        ("different_run", "CODEX_FORMAL_AUTHORITY_INVALID"),
        ("different_version", "CODEX_FORMAL_AUTHORITY_INVALID"),
        ("platform", "CODEX_FORMAL_AUTHORITY_INVALID"),
    ],
)
async def test_subscription_claim_requires_the_locked_formal_owner(monkeypatch, case, result):
    now = datetime.now(UTC)
    account = uuid4()
    model = _row(id=uuid4())
    if case == "terra":
        model = _row(
            id=uuid4(), model_id="gpt-5.6-terra", config_hash=_TERRA_HASH, max_input_tokens=96_000
        )
    settings = EngineSettings.model_construct(
        environment=Environment.TEST,
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        database_url="postgresql+asyncpg://127.0.0.1/nexus_test_claim",
        agent_paper_account_id=account,
        agent_paper_formal_model_config_id=model.id,
        openai_reasoning_model=model.model_id,
        openai_extraction_model=model.model_id,
    )
    run = SimpleNamespace(
        id=uuid4(),
        model_config_id=model.id,
        model_hash=model.config_hash,
        pricing_version="unknown" if case == "different_version" else model.version,
    )
    job = SimpleNamespace(
        id=uuid4(),
        job_type=worker.JobType.AGENT_PAPER_RESEARCH.value,
        payload={"run_id": str(run.id)},
    )
    route = {
        "kind": case if case in {"increment", "independent", "comparison"} else "formal",
        "scope_id": uuid4(),
        "job_id": uuid4() if case == "different_job" else job.id,
        "run_id": uuid4() if case == "different_run" else run.id,
        "version": routes.VERSION,
    }
    if case == "platform":
        route["platform_binding"] = "other"
    session = AsyncMock(spec=AsyncSession)
    session.__aenter__.return_value = session
    session.scalar.side_effect = ["nexus_test_claim", now]
    rows = {worker.Job: job, AgentResearchRunRecord: run, AgentModelConfigRecord: model}
    session.get.side_effect = lambda cls, key, **kw: rows[cls] if rows[cls].id == key else None
    monkeypatch.setattr(worker, "session_factory", lambda _: lambda: session)
    monkeypatch.setattr(
        codex_formal_stage,
        "formal_stage_job_qualified",
        AsyncMock(return_value=case != "qualification"),
    )
    monkeypatch.setattr(routes, "selected_route", AsyncMock(side_effect=lambda *_: dict(route)))
    owner = {"missing_account": None, "different_account": uuid4()}.get(case, account)
    monkeypatch.setattr(routes, "stage_send_account", AsyncMock(return_value=owner))
    state = host.ResearchOnlyState(
        worker="test",
        started=now.isoformat(),
        version="test",
        consecutive=int(case == "paused"),
        total=1,
        reason="RESEARCH_ONLY_ACTIVE",
        stage="research_only_startup",
        stage_ms=0,
        elapsed_ms=0,
        operation_id=str(uuid4()),
        recorded_at=now.isoformat(),
        clean_stop="1" * 64,
        source_hold="2" * 64,
        sealed_history="3" * 64,
        notifications_allowed=False,
    )
    monkeypatch.setattr(host, "_host_send_fence", AsyncMock())
    monkeypatch.setattr(host, "latest_probe_state", AsyncMock(return_value=state))
    verify = AsyncMock(side_effect=ValueError("invalid") if case == "invalid_activation" else None)
    monkeypatch.setattr(host, "verify_research_only_binding", verify)
    dispositions = AsyncMock()
    monkeypatch.setattr(
        synthesis_prepared_disposition, "require_prepared_dispositions_for_send", dispositions
    )
    history = AsyncMock(side_effect=ValueError("blocked") if case == "history" else None)
    monkeypatch.setattr(
        independent_unknown_acceptance, "require_shared_single_sol_send_history", history
    )

    async def claim(factory, *, locked_job_guard, **kwargs):
        if case == "drift_hash":
            run.model_hash = "f" * 64
        if case == "drift_settings":
            settings.agent_paper_formal_model_config_id = uuid4()
        if case == "drift_run":
            job.payload = {"run_id": str(uuid4())}
        if case == "drift_route":
            route["scope_id"] = uuid4()
        return await locked_job_guard(session, job)

    monkeypatch.setattr(worker, "run_job_worker_once", claim)
    call = worker.run_agent_worker_once(settings, job_ids=(job.id,), formal_stage_capacity=True)
    if isinstance(result, str):
        with pytest.raises(ValueError, match=result):
            await call
    else:
        assert await call is result
    if case in {"formal", "increment", "history"}:
        verify.assert_awaited_once_with(session, state)
        dispositions.assert_awaited_once_with(session, account, now=now)
        history.assert_awaited_once_with(session, account_id=account, now=now)
    else:
        history.assert_not_awaited()
