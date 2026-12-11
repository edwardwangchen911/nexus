"""A historical snapshot is a precheck, never a replacement for writable admission."""

from contextlib import asynccontextmanager, nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.ops import agent_paper_recovery as recovery
from nexus.settings import EngineSettings


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "research,hold,clean,ancestry,snapshot",
    [
        (True, True, True, False, True),
        (True, True, False, True, True),
        (True, True, False, False, False),
        (True, True, True, True, False),
        (True, False, False, False, False),
        (True, False, True, False, False),
        (False, True, True, False, False),
        (False, False, False, False, False),
    ],
)
async def test_only_exact_disposition_precheck_uses_snapshot_before_business_reads(
    monkeypatch, research, hold, clean, ancestry, snapshot
):
    from nexus.agents import paper_context
    from nexus.monitoring import source_qualification

    commands, scopes = [], []

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        def begin(self):
            return self

        async def execute(self, statement):
            commands.append(str(statement))

        async def scalar(self, _):
            # Stop at the real business clock. This tests routing, not eligibility.
            raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")

    class Factory:
        kw = {"bind": SimpleNamespace(dispose=AsyncMock())}

        def __call__(self):
            return Session()

    @asynccontextmanager
    async def paper_scope(session, *, reuse_native_semantics):
        assert reuse_native_semantics is True
        scopes.append("paper")
        try:
            yield
        finally:
            scopes.append("paper_closed")

    @asynccontextmanager
    async def qualified_scope(session):
        scopes.append("qualified")
        try:
            yield
        finally:
            scopes.append("qualified_closed")

    monkeypatch.setattr(recovery, "native_runtime_matches", lambda _: True)
    monkeypatch.setattr(recovery, "session_factory", lambda _: Factory())
    monkeypatch.setattr(recovery, "account_history_evidence_scope", lambda _: nullcontext())
    monkeypatch.setattr(paper_context, "verified_paper_context_scope", paper_scope)
    monkeypatch.setattr(source_qualification, "verified_qualified_source_scope", qualified_scope)
    settings = EngineSettings(
        database_url="postgresql+asyncpg://fixture:fixture@127.0.0.1/test",
        release_revision="a" * 40,
        agent_paper_cycle_enabled=True,
        agent_paper_manual_enabled=True,
        agent_daily_budget_usd=13,
        agent_paper_account_id=uuid4(),
        agent_paper_candidate_batch_id=uuid4(),
        agent_paper_formal_model_config_id=uuid4(),
    )
    source = SimpleNamespace(
        clean_stop="stop",
        synthesis_hold=object() if hold else None,
        clean_synthesis=object() if clean else None,
        synthesis_ancestry=object() if ancestry else None,
    )
    result = await recovery.inspect_recovery_readiness(
        settings, sealed_monitor=source, research_only=research
    )
    assert result["status"] == "blocked" and not result["paid_dispatch_ready"]
    assert commands == [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
        if snapshot
        else "SET TRANSACTION READ ONLY",
        "SET LOCAL statement_timeout='5s'",
        "SET LOCAL lock_timeout='1s'",
    ]
    assert scopes == (
        ["paper", "qualified", "qualified_closed", "paper_closed"]
        if snapshot
        else []
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("read_only,monitor_root", [(False, None), (True, uuid4())])
async def test_snapshot_observation_cannot_mix_with_writes_or_sec_only_exception(
    read_only, monitor_root
):
    from nexus.paper.manual_request import inspect_recovery_terminal_holds

    session = SimpleNamespace(scalar=AsyncMock(), execute=AsyncMock())
    with pytest.raises(ValueError, match="INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"):
        await inspect_recovery_terminal_holds(
            session,
            account_id=uuid4(),
            now=None,
            read_only=read_only,
            _monitor_synthesis_run=monitor_root,
            _snapshot_observation=True,
        )
    session.scalar.assert_not_awaited()
    session.execute.assert_not_awaited()

