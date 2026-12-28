"""An execution close is never enough to authorize a new SDK stage."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest
from nexus.api.settings import _ResponsesAdmissionSettings
from nexus.jobs.models import job_input_hash
from nexus.paper import sdk_crossday as gate
from nexus.paper import sdk_execution_loss as loss
from nexus.paper.sdk_execution_loss import SourceExit
from nexus.settings import AgentRuntimeMode, EngineSettings

AT = datetime(2026, 1, 4, 15, tzinfo=UTC)
ACCT, CYCLE, RUN, HOST, PARENT, MONITOR = (UUID(int=i) for i in range(1, 7))
EXIT = SourceExit(HOST, "a" * 40, "b" * 64, AT)
STOP = gate.Handoff(EXIT, MONITOR, PARENT, "c" * 64, "d" * 64, AT + timedelta(hours=2), "e" * 64)
LOSS = SimpleNamespace(
    action=gate.LOSS,
    payload={"cycle": str(CYCLE), "run": str(RUN)},
    occurred_at=AT + timedelta(minutes=20),
    event_hash="a" * 64,
    event_seq=10,
)


@pytest.mark.parametrize(
    "change",
    [
        {"source": replace(EXIT, receipt="bad")},
        {"stop": "bad"},
        {"lineage": "bad"},
        {"seal": "bad"},
        {"monitor": HOST},
        {"parent": MONITOR},
        {"stopped_at": AT},
        {"stopped_at": AT.replace(tzinfo=None)},
    ],
)
def test_incomplete_or_inconsistent_chain(change):
    with pytest.raises(ValueError):
        replace(STOP, **change).fields()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "actions", [(gate.ACTION,), (gate.LOSS, gate.LOSS), (gate.LOSS, gate.ACTION, gate.ACTION)]
)
async def test_no_orphan_or_ambiguous_release(actions):
    rows = Mock()
    rows.all.return_value = [SimpleNamespace(action=a) for a in actions]
    db = SimpleNamespace(scalars=AsyncMock(return_value=rows))
    with pytest.raises(ValueError):
        await gate.require_dispatch_clear(db, account=ACCT)


@pytest.mark.asyncio
async def test_missing_release_does_not_suppress_the_historical_block(monkeypatch):
    events = AsyncMock(return_value=(None, None))
    monkeypatch.setattr(gate, "_events", events)
    await gate.require_dispatch_clear(None, account=ACCT)
    events.return_value = (LOSS, None)
    assert await gate.disposed_cycle(None, account=ACCT, read_only=True) is None
    with pytest.raises(ValueError):
        await gate.require_dispatch_clear(None, account=ACCT)


@pytest.mark.asyncio
@pytest.mark.parametrize("day", [None, AT.date(), (AT + timedelta(days=1)).date()])
async def test_missing_or_current_budget_day_is_rejected(day):
    db = SimpleNamespace(
        execute=AsyncMock(return_value=Mock(one_or_none=Mock(return_value=(day, HOST, RUN))))
    )
    with pytest.raises(ValueError):
        await gate._facts(db, ACCT, CYCLE, STOP, LOSS, AT.replace(hour=23, minute=59), write=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["portfolio", "budget", "audit", "scope", "original", "lineage"])
async def test_every_dispatch_rechecks_live_fences_and_original_evidence(monkeypatch, where):
    db = SimpleNamespace(
        execute=AsyncMock(return_value=Mock(one_or_none=Mock(return_value=(AT.date(), HOST, RUN))))
    )
    for k in (
        "try_lock_portfolio_account",
        "try_lock_budget_day",
        "fence_loss",
        "lock_closed_scope",
        "_require_canonical_audit_event",
    ):
        monkeypatch.setattr(gate, k, AsyncMock(return_value=True))
    monkeypatch.setattr(gate, "_read_loss", AsyncMock(return_value=RUN))
    monkeypatch.setattr(gate, "_chain", AsyncMock(return_value="e" * 64))
    now = AT + timedelta(days=1)
    monkeypatch.setattr(gate, "_now", AsyncMock(return_value=now))
    facts = await gate._facts(db, ACCT, CYCLE, STOP, LOSS, now, write=False)
    event = SimpleNamespace(
        actor_id="local-research-maintenance",
        schema_version=gate.SCHEMA,
        payload={**facts, "precondition": job_input_hash(facts)},
        occurred_at=now,
        created_at=now,
        event_seq=12,
    )
    monkeypatch.setattr(gate, "_events", AsyncMock(return_value=(LOSS, event)))
    assert await gate.disposed_cycle(db, account=ACCT, read_only=True) == CYCLE
    gate.lock_closed_scope.assert_not_awaited()
    await gate.require_dispatch_clear(db, account=ACCT)
    gate.lock_closed_scope.assert_awaited_once_with(db, CYCLE)
    if where == "portfolio":
        gate.try_lock_portfolio_account.return_value = False
    elif where == "budget":
        gate.try_lock_budget_day.return_value = False
    elif where == "audit":
        gate.fence_loss.side_effect = ValueError()
    elif where == "scope":
        gate.lock_closed_scope.side_effect = ValueError()
    elif where == "original":
        gate._read_loss.return_value = HOST
    else:
        gate._chain.return_value = "0" * 64
    with pytest.raises(ValueError):
        await gate.require_dispatch_clear(db, account=ACCT)


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["sdk", "api", "http"])
async def test_history_uses_original_host_key_without_granting_a_new_signature(monkeypatch, route):
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.paper import host_probe_state

    original = EngineSettings.model_construct(
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        agent_paper_account_id=ACCT,
        agent_paper_candidate_batch_id=CYCLE,
        agent_paper_formal_model_config_id=RUN,
        agent_paper_cycle_enabled=True,
        agent_paper_manual_enabled=True,
        formal_budget_protection_enabled=False,
        release_revision=EXIT.revision,
    )
    current = original.model_copy(
        update={
            "release_revision": None,
            "agent_paper_candidate_batch_id": UUID(int=77),
            "agent_paper_formal_model_config_id": UUID(int=78),
        }
    )
    if route == "http":
        current = _ResponsesAdmissionSettings.model_construct(
            **{**vars(current), "agent_runtime_mode": AgentRuntimeMode.FIXTURE}
        )
    elif route == "api":
        current = current.model_copy(update={"agent_runtime_mode": AgentRuntimeMode.RESPONSES})
    db = SimpleNamespace(info={"engine_settings": current})
    expected, _ = agent_paper_host_identity(
        original, worker_id=f"agent-paper-loop-{PARENT}", account_id=ACCT
    )
    archived = AsyncMock(return_value=None)
    monkeypatch.setattr(host_probe_state, "_archived_probe_state", archived)
    # Even the correct key may not substitute for a missing original.
    with pytest.raises(ValueError, match=gate.BLOCKED):
        await gate._chain(db, ACCT, STOP, batch=CYCLE, model=RUN, signing=False)
    archived.assert_awaited_once_with(db, ACCT, expected)
    assert ":manual:" in expected and db.info["engine_settings"] is current
    with pytest.raises(ValueError, match=gate.BLOCKED):
        await gate._chain(db, ACCT, STOP, batch=CYCLE, model=RUN, signing=True)
    assert archived.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("http", [False, True])
async def test_signed_history_never_authorizes_a_new_loss(monkeypatch, http):
    from nexus.agents.platform_pricing import ASTRA_MODEL
    from pydantic import SecretStr

    cfg = (_ResponsesAdmissionSettings if http else EngineSettings).model_construct(
        agent_runtime_mode=AgentRuntimeMode.FIXTURE if http else AgentRuntimeMode.RESPONSES,
        openai_api_key=None if http else SecretStr("sk-proj-" + "a" * 64),
        openai_extraction_model=ASTRA_MODEL,
        openai_reasoning_model=ASTRA_MODEL,
        agent_paper_account_id=ACCT,
        agent_paper_candidate_batch_id=CYCLE,
        agent_paper_formal_model_config_id=RUN,
        agent_paper_manual_enabled=True,
        agent_paper_cycle_enabled=True,
        formal_budget_protection_enabled=False,
        agent_daily_budget_usd=43,
        provider_jobs_enabled=False,
    )
    data = {**EXIT.fields(), **LOSS.payload}
    event = SimpleNamespace(
        actor_id="local-research-maintenance",
        schema_version=loss.SCHEMA,
        created_at=LOSS.occurred_at,
        occurred_at=LOSS.occurred_at,
        payload={**data, "precondition": "c" * 64},
    )
    db = SimpleNamespace(info={"engine_settings": cfg}, scalars=AsyncMock(return_value=[event]))
    monkeypatch.setattr(loss, "_require_canonical_audit_event", AsyncMock())
    reader = AsyncMock(return_value=data)
    monkeypatch.setattr(loss, "_execution_facts", reader)
    args = dict(account=ACCT, cycle_id=CYCLE, expected_source=EXIT, now=AT + timedelta(days=1))
    with pytest.raises(ValueError, match=gate.BLOCKED):
        await loss.read_execution_loss(db, **args)
    reader.assert_not_awaited()
    assert await loss._read_loss(db, **args, display_at=None, disposition=True) == RUN
    assert reader.await_args.kwargs["closed"] is True
    reader.return_value = {**data, "run": str(HOST)}
    with pytest.raises(ValueError, match=gate.BLOCKED):
        await loss._read_loss(db, **args, display_at=None, disposition=True)
