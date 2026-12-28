"""A read-only wake signal checks both v5 policies on one fresh terminal."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.research_stages import proof, public, routes
from nexus.agents.research_stages.protocol import ProtocolRejected
from nexus.jobs.models import job_input_hash
from nexus.paper import independent_unknown_acceptance as acceptance
from nexus.paper import independent_unknown_proof as historical
from nexus.paper import manual_request

NOW = datetime(2026, 12, 14, tzinfo=UTC)


@pytest.fixture
def observation(monkeypatch):
    row = SimpleNamespace(
        id=uuid4(),
        account_id=uuid4(),
        contract_version=5,
        mode="research_only",
        research_profile={"runtime_mode": "responses"},
    )
    member = SimpleNamespace(run_id=uuid4(), job_id=uuid4(), usage_known=False)
    view = SimpleNamespace(
        cycle_id=None,
        status="unknown",
        code="MANUAL_RESULT_UNKNOWN",
        research=SimpleNamespace(members=[member]),
    )
    route = dict(
        run_id=member.run_id,
        job_id=member.job_id,
        scope_id=row.id,
        kind="independent",
        version=routes.VERSION,
        platform_binding={"bound": True},
    )
    terminal = SimpleNamespace(
        known=False,
        budget_settled=False,
        cleanup_confirmed=True,
        empty_authorizations=False,
        orphan=False,
    )
    probe = SimpleNamespace(
        row=row,
        view=view,
        member=member,
        route=route,
        terminal=terminal,
        staged=1,
        stopped=True,
        read_only=True,
        isolation="read committed",
        route_read=AsyncMock(return_value=route),
        proof_read=AsyncMock(return_value=terminal),
        history=AsyncMock(return_value={"policy": "original"}),
        facts=[],
        locks=[],
    )

    async def scalar(query, params=None):
        sql = str(query)
        if sql == "SHOW transaction_isolation":
            return probe.isolation
        if sql == "SHOW transaction_read_only":
            return "on" if probe.read_only else "off"
        if "current_setting('transaction_read_only')" in sql:
            assert "current_setting('transaction_isolation') = 'read committed'" in sql
            return probe.read_only and probe.isolation == "read committed"
        if "SELECT 1 FROM research_stage_member" in sql:
            assert params == {"run": member.run_id}
            return probe.staged
        if "SELECT stopped FROM research_stage_scope" in sql:
            assert params == {"scope": row.id}
            return probe.stopped
        if "event_hash" in sql:
            return None
        raise AssertionError(sql)

    async def execute(query, params):
        if "FOR SHARE NOWAIT" in str(query):
            assert params == {"id": row.id} and not probe.read_only
            probe.locks.append(row.id)
            return
        assert query is historical._FACT_ROWS
        assert params["runs"] == [member.run_id] and params["jobs"] == [member.job_id]
        return list(probe.facts)

    probe.session = SimpleNamespace(
        scalar=scalar,
        execute=execute,
        scalars=AsyncMock(return_value=["queued", "preparing", "active", "unknown"]),
    )
    monkeypatch.setattr(historical, "read_manual_request", AsyncMock(return_value=view))
    monkeypatch.setattr(historical, "_shared_single_sol_history", probe.history)
    monkeypatch.setattr(routes, "_selected_route_row", probe.route_read)
    monkeypatch.setattr(proof, "read_terminal_proof", probe.proof_read)
    monkeypatch.setattr(public, "read_terminal_proof", probe.proof_read)
    return probe


@pytest.mark.asyncio
async def test_writable_receipt_matches_single_read_observation_and_rejects_late_cleanup(
    observation,
):
    obs = observation
    obs.read_only = False
    original = await historical.independent_unknown_proof(
        obs.session, row=obs.row, now=NOW, shared_receipt=True
    )
    payload = {**original, "proof_hash": job_input_hash(original)}
    event = acceptance.AuditChainInput(
        event_seq=1,
        occurred_at=NOW,
        actor_id=acceptance.ACTOR,
        action=acceptance.ACTION,
        schema_version=acceptance.SHARED_SINGLE_SOL_SCHEMA,
        payload=payload,
    )
    canonical = acceptance.canonical_audit_event(event)
    audit = SimpleNamespace(
        **event.model_dump(),
        canonical_event=canonical,
        chain_version="audit_jcs_sha256_v1",
        previous_hash="0" * 64,
        event_hash=acceptance.audit_event_hash("0" * 64, canonical),
    )
    obs.proof_read.reset_mock()
    assert (
        await acceptance._validate(obs.session, row=obs.row, audit=audit, now=NOW)
        == payload["proof_hash"]
    )
    assert obs.locks == [obs.row.id] and obs.proof_read.await_count == 2
    obs.read_only = True
    obs.proof_read.reset_mock()
    later = NOW + timedelta(seconds=1)
    assert (
        await acceptance._validate(obs.session, row=obs.row, audit=audit, now=later)
        == payload["proof_hash"]
    )
    obs.proof_read.assert_awaited_once_with(
        obs.session,
        run_id=obs.member.run_id,
        now=later,
        close_empty_unknown=False,
        expected_owner=(obs.row.id, "independent"),
        expected_job_id=obs.member.job_id,
    )

    def late_cleanup(*args, **kwargs):
        # The late fact lands after this observation has started. The final
        # digest still has to read it even though the terminal is unchanged.
        obs.facts.append(("research_stage_cleanup", '{"confirmed": false}'))
        return obs.terminal

    obs.proof_read.side_effect = late_cleanup
    with pytest.raises(ValueError, match=acceptance.BLOCKED):
        await acceptance._validate(obs.session, row=obs.row, audit=audit, now=later)
    assert obs.proof_read.await_count == 2
    assert obs.history.await_count == 4
    assert obs.locks == [obs.row.id]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault",
    [
        "missing_route",
        "wrong_run",
        "unstaged",
        "lost_binding",
        "missing_proof",
        "rejected",
        "known",
        "budget_settled",
        "cleanup_confirmed",
        "empty_authorizations",
        "orphan",
        "unstopped",
    ],
)
async def test_single_read_preserves_both_guard_sets(observation, fault):
    obs = observation
    if fault == "missing_route":
        obs.route_read.return_value = None
    elif fault == "wrong_run":
        obs.route["run_id"] = uuid4()
    elif fault == "unstaged":
        obs.staged = None
    elif fault == "lost_binding":
        obs.route_read.side_effect = [obs.route, {**obs.route, "platform_binding": None}]
    elif fault == "missing_proof":
        obs.proof_read.return_value = None
    elif fault == "rejected":
        obs.proof_read.side_effect = ProtocolRejected("STAGED_TERMINAL_PROOF_INVALID")
    elif fault == "unstopped":
        obs.stopped = False
    else:
        setattr(obs.terminal, fault, not getattr(obs.terminal, fault))
    with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
        await historical.independent_unknown_proof(
            obs.session, row=obs.row, now=NOW, shared_receipt=True
        )
    assert obs.proof_read.await_count <= 1
    obs.history.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shared, isolation", [(False, "read committed"), (True, "repeatable read")]
)
async def test_other_observations_keep_both_reads(observation, shared, isolation):
    obs = observation
    obs.isolation = isolation
    await manual_request._require_stopped_manual_monitor_execution(
        obs.session, obs.row, obs.view, now=NOW, shared_receipt=shared
    )
    assert obs.proof_read.await_count == 2
