"""The original research exception must survive a redacted host diagnostic."""

import json
from uuid import uuid4

import pytest
from nexus.agents.budget import ResearchAccountingBusy
from nexus.agents.research_stages.executor import StagedCommitUnconfirmed, StagedFinalizationFailed
from nexus.agents.research_stages.formal_defer import FormalGrantLockBusy
from nexus.jobs.repository import LeaseLostError
from nexus.ops import agent_paper_loop as loop
from sqlalchemy.exc import SQLAlchemyError
from unit.ops.test_agent_paper_loop import snapshot


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error,code,kind",
    [
        (FormalGrantLockBusy("account"), "FORMAL_GRANT_ACCOUNT_BUSY", "lock_busy"),
        (FormalGrantLockBusy("budget"), "FORMAL_GRANT_BUDGET_BUSY", "lock_busy"),
        (ResearchAccountingBusy(), "RESEARCH_ACCOUNTING_BUSY", "lock_busy"),
        (LeaseLostError("private-canary"), "RESEARCH_LEASE_LOST", "lease_lost"),
        (SQLAlchemyError("private-canary"), "RESEARCH_DATABASE_ERROR", "database"),
        (TimeoutError("private-canary"), "RESEARCH_ACTION_TIMEOUT", "timeout"),
        (StagedFinalizationFailed("private-canary"), "TERMINAL_TRANSACTION_FAILED", "lease_lost"),
        (
            StagedCommitUnconfirmed("AUTHORIZATION_COMMIT_UNCONFIRMED"),
            "AUTHORIZATION_COMMIT_UNCONFIRMED",
            "lease_lost",
        ),
        (StagedCommitUnconfirmed("private-canary"), None, "lease_lost"),
        (RuntimeError("private-canary"), None, None),
    ],
)
async def test_formal_action_reports_fixed_categories_and_reraises(error, code, kind, capsys):
    state = snapshot(
        cycle_id=uuid4(),
        cycle_status="researching",
        research_job_id=uuid4(),
        research_job_status="queued",
    )

    async def inspect():
        return state

    async def execute(action, current):
        assert action == loop.AgentPaperLoopAction.RUN_RESEARCH_JOB
        raise error from LeaseLostError("private-canary")

    async def noop(_):
        pass

    with pytest.raises(type(error)) as failure:
        await loop.run_foreground_loop(inspect=inspect, execute=execute, sleep=noop, heartbeat=noop)
    assert failure.value is error
    raw = capsys.readouterr().err
    assert "private-canary" not in raw and str(state.research_job_id) not in raw
    diagnostic = json.loads(raw)
    assert diagnostic["failure_action"] == "run_research_job"
    assert diagnostic["error_code"] == "AGENT_PAPER_LOOP_RESULT_UNKNOWN"
    assert diagnostic.get("failure_code") == code
    assert diagnostic.get("failure_kind") == kind
