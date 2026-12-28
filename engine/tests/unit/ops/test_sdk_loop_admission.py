"""Only a new SDK dispatch or reservation requires a fresh subscription probe."""

import asyncio
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents import astra_sdk_runtime as runtime
from nexus.agents import codex_sdk, portfolio_synthesis_worker
from nexus.ops import agent_paper_loop as loop
from nexus.ops import astra_subscription as gate
from nexus.paper.agent_cycle_authority import ServiceCalendarAuthority
from nexus.settings import EngineSettings


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["succeeded", "queued", "failed", "dead_letter"])
async def test_only_completed_security_set_can_need_synthesis(
    monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    now = datetime.now(UTC)
    cycle = SimpleNamespace(
        id=uuid4(), account_id=uuid4(), candidate_batch_id=uuid4(), decision_slot_at=now
    )
    event = SimpleNamespace(to_status="researching")
    session = AsyncMock()
    session.scalar.side_effect = [event]
    calendar = ServiceCalendarAuthority.model_construct(
        calendar_authority_id=uuid4(),
        market_open_at=now,
        market_close_at=now,
        decision_window_start_at=now,
        next_decision_window_start_at=now + timedelta(days=1),
    )
    monkeypatch.setattr(
        portfolio_synthesis_worker, "read_synthesis_job", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(
        loop,
        "_read_portfolio_security_job",
        AsyncMock(return_value=(SimpleNamespace(id=uuid4(), status=status), None, False)),
    )
    snapshot = await loop._inspect_portfolio_batch(
        session, cycle=cycle, now=now, calendar=calendar, performance_due_at=None
    )
    session.scalar.assert_awaited_once()
    assert snapshot is not None
    assert snapshot.synthesis_admission_pending is (status == "succeeded")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("cycle", "job", "pending", "available"),
    [
        ("researching", "queued", False, True),
        ("researching", "queued", False, False),
        ("researching", "succeeded", True, True),
        ("researching", "succeeded", True, False),
        ("researching", "succeeded", False, False),  # existing synthesis
        ("researching", "failed", False, False),
        ("researching", "running_expired", False, False),
        ("decision_recorded", None, False, False),
        ("risk_evaluated", None, False, False),
    ],
)
async def test_action_refreshes_expired_launch_proof_only_for_new_work(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cycle: str,
    job: str | None,
    pending: bool,
    available: bool,
) -> None:
    account = uuid4()
    env = {
        "NEXUS_ENV": "development",
        "AGENT_RUNTIME_MODE": "codex_sdk",
        "DATABASE_URL": "postgresql+asyncpg://127.0.0.1/demo",
        "OPENAI_REASONING_MODEL": runtime.ASTRA_MODEL,
        "OPENAI_EXTRACTION_MODEL": runtime.ASTRA_MODEL,
        "NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID": str(uuid4()),
        "AGENT_DAILY_BUDGET_USD": "43.00",
        "NEXUS_PROVIDER_JOBS_ENABLED": "false",
        "NEXUS_AGENT_PAPER_CYCLE_ENABLED": "true",
        "NEXUS_AGENT_PAPER_ACCOUNT_ID": str(account),
        "NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID": str(uuid4()),
    }
    source = tmp_path / "host.env"
    source.write_text("\n".join(f"{k}={v}" for k, v in env.items()))
    settings = loop._FileEngineSettings.model_validate(env)
    now = datetime.now(UTC)
    snapshot = loop.AgentPaperLoopSnapshot(
        now=now,
        cycle_id=uuid4(),
        cycle_status=cycle,
        research_job_id=uuid4(),
        research_job_status=job,
        synthesis_admission_pending=pending,
    )
    action = loop.choose_loop_action(snapshot)
    dispatch = job == "queued"
    assert action == (
        loop.AgentPaperLoopAction.RUN_RESEARCH_JOB if dispatch else loop.AgentPaperLoopAction.RESUME
    )
    need_probe = pending or dispatch
    confirmation = runtime.NoReloadConfirmation(
        now - timedelta(hours=1),
        now + timedelta(hours=1),
        True,
        account_fingerprint="a" * 64,
    )
    start = time.time()
    old = runtime._Allowance(start - 310, start - 10, time.monotonic() - 10)
    fresh = runtime._Allowance(start, start + 300, time.monotonic() + 300)
    probe = AsyncMock(return_value=fresh)
    if not available:
        probe.side_effect = ValueError("ASTRA_SUBSCRIPTION_UNCONFIRMED")
    monkeypatch.setattr(gate, "_confirmation", lambda: (confirmation, (1, 2, 3, 4)))
    monkeypatch.setattr(gate, "_inspect", probe)
    monkeypatch.setattr(codex_sdk, "AsyncCodex", lambda _: pytest.fail("live SDK"))
    monkeypatch.setattr(loop, "_codex_sdk_preflight_blocker_async", lambda: pytest.fail("Terra"))
    monkeypatch.setattr(loop, "resolve_formal_host_cycle_profile", AsyncMock(return_value=True))
    work = []

    async def consume(current: EngineSettings, *args: object, **kwargs: object) -> bool | None:
        assert gate.sdk_configured(current)
        assert runtime._ALLOWANCE.get() is (fresh if need_probe else None)
        if need_probe:
            runtime.require_included_subscription(current, datetime.now(UTC))
        work.append("worker" if "job_id" in kwargs else "resume")
        return True if dispatch else None

    monkeypatch.setattr(loop, "run_cycle_job_once", consume)
    monkeypatch.setattr(loop, "resume_once", consume)
    with runtime.no_reload_scope(confirmation), runtime.subscription_scope(old):
        result = await asyncio.ensure_future(
            loop.execute_agent_paper_loop_action(
                settings,
                account_id=account,
                repo_root=tmp_path,
                action=action,
                snapshot=snapshot,
                env_file=source,
                managed_attempt=uuid4(),
            )
        )
        assert runtime._ALLOWANCE.get() is old
    assert probe.await_count == int(need_probe)
    if need_probe and not available:
        assert result == loop.AgentPaperLoopAction.STOP_PREREQUISITE_UNAVAILABLE
        assert work == []
    else:
        assert result is None
        assert work == ["worker" if dispatch else "resume"]
