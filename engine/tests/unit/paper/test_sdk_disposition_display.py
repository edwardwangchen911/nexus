"""Historical display verifies the original disposition without assuming dispatch rights."""

import sqlite3
from collections import Counter
from contextlib import closing
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.ops.astra_subscription import sdk_configured
from nexus.paper import sdk_crossday as gate
from nexus.paper import sdk_execution_loss as loss
from nexus.paper.history_seal import terminal_proof_read_scope
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment

NOW = datetime(2026, 1, 6, tzinfo=UTC)
ACCOUNT, BATCH, MODEL, CYCLE = (UUID(int=i) for i in range(1, 5))


def _db():
    settings = EngineSettings.model_construct(
        environment=Environment.DEVELOPMENT,
        database_url="postgresql+asyncpg://postgres/demo",
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        provider_jobs_enabled=False,
        agent_paper_account_id=ACCOUNT,
        agent_paper_candidate_batch_id=BATCH,
        agent_paper_formal_model_config_id=MODEL,
        agent_paper_cycle_enabled=True,
        agent_paper_manual_enabled=True,
        formal_budget_protection_enabled=False,
        agent_daily_budget_usd=Decimal("43"),
    )
    assert not sdk_configured(settings)
    return SimpleNamespace(info={"engine_settings": settings}, scalar=AsyncMock(return_value=True))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["missing", "unsigned", "later_loss", "later_release", "not_visible", "match"]
)
async def test_only_visible_release_can_be_checked(monkeypatch, case):
    db = _db()
    original = SimpleNamespace(occurred_at=NOW, created_at=NOW)
    release = SimpleNamespace(occurred_at=NOW, created_at=NOW)
    if case == "later_loss":
        original.created_at = NOW + timedelta(seconds=1)
    if case == "later_release":
        release.created_at = NOW + timedelta(seconds=1)
    if case == "not_visible":
        release.occurred_at = NOW + timedelta(seconds=1)
    proof = AsyncMock(return_value=(CYCLE, "proof"))
    monkeypatch.setattr(
        gate,
        "_events",
        AsyncMock(
            return_value=(
                None if case == "missing" else original,
                None if case in {"missing", "unsigned"} else release,
            )
        ),
    )
    monkeypatch.setattr(gate, "_verify", proof)
    with terminal_proof_read_scope(db):
        result = await gate.display_disposed_cycle(db, account=ACCOUNT, read_at=NOW)
    assert result == (CYCLE if case == "match" else None)
    assert proof.await_count == int(case == "match")
    if case == "match":
        assert proof.await_args.kwargs["write"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["wrong_session", "writable", "account", "runtime", "budget", "batch", "model", "naive"]
)
async def test_display_never_grants_authority(monkeypatch, case):
    db = _db()
    updates = {
        "account": {"agent_paper_account_id": MODEL},
        "runtime": {"agent_runtime_mode": AgentRuntimeMode.RESPONSES},
        "budget": {"agent_daily_budget_usd": Decimal("44")},
        "batch": {"agent_paper_candidate_batch_id": None},
        "model": {"agent_paper_formal_model_config_id": None},
    }
    db.info["engine_settings"] = db.info["engine_settings"].model_copy(update=updates.get(case, {}))
    if case == "writable":
        db.scalar.return_value = False
    events = AsyncMock(side_effect=AssertionError("out of scope"))
    monkeypatch.setattr(gate, "_events", events)
    with (
        terminal_proof_read_scope(_db() if case == "wrong_session" else db),
        pytest.raises(ValueError),
    ):
        await gate.display_disposed_cycle(
            db, account=ACCOUNT, read_at=NOW.replace(tzinfo=None) if case == "naive" else NOW
        )
    events.assert_not_awaited()


@pytest.mark.asyncio
async def test_keyless_responses_view_verifies_only_the_archived_disposition(monkeypatch):
    from nexus.api.settings import _ResponsesAdmissionSettings

    db = _db()
    cfg = _ResponsesAdmissionSettings.model_construct(
        **{**vars(db.info["engine_settings"]), "agent_runtime_mode": AgentRuntimeMode.FIXTURE}
    )
    db.info["engine_settings"] = cfg
    monkeypatch.setattr(gate, "_events", AsyncMock(return_value=(None, None)))
    with terminal_proof_read_scope(db):
        assert await gate.display_disposed_cycle(db, account=ACCOUNT, read_at=NOW) is None
    assert cfg.openai_api_key is None


@pytest.mark.asyncio
async def test_display_configuration_cannot_attest_to_loss_for_the_host():
    db = _db()
    with terminal_proof_read_scope(db):
        with pytest.raises(ValueError, match=loss.BLOCKED):
            await loss.evidence(
                db,
                account=ACCOUNT,
                cycle_id=CYCLE,
                source=SimpleNamespace(exited_at=NOW - timedelta(days=1)),
                now=NOW,
                closed=True,
            )


def test_display_audit_scan_preserves_all_candidates_and_original_predicates():
    original = loss._ROWS.text
    display = loss._DISPLAY_ROWS.text
    assert original.count("FROM audit_events ") == 2
    assert display.count("FROM audit_events") == 1
    body = original.replace("FROM audit_events ", "FROM loss_audits ")
    assert display.endswith(body)
    cte = display.removesuffix(body)
    assert "WITH loss_audits AS MATERIALIZED" in cte

    # Exercise only the portable candidate projection. The PostgreSQL body
    # above retains all of the original correlated checks, including count(*).
    subscription = "research.routine_budget.sdk_subscription"
    failure = "research.stage_failure"
    candidates = [
        (subscription, "research-monitor", "sdk_astra_subscription_v1", 1, 1, "{}"),
        (subscription, "other", "other", 0, 9, '{"unexpected":1}'),
        (failure, "other", "other", 8, 9, '{"job_id":"late"}'),
        (failure, "other", "other", 9, 9, '{"run_id":"late"}'),
    ]
    candidates.append(candidates[0])
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute(
            "CREATE TABLE audit_events(action,actor_id,schema_version,"
            "occurred_at,created_at,payload)"
        )
        db.executemany(
            "INSERT INTO audit_events VALUES(?,?,?,?,?,?)",
            [*candidates, ("other", "other", "other", 0, 0, "{}")],
        )
        assert Counter(db.execute(cte + "SELECT * FROM loss_audits")) == Counter(candidates)


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["display", "writable", "host", "registration"])
async def test_loss_rereads_each_time_and_shares_scan_only_in_verified_display(monkeypatch, path):
    from nexus.paper import agent_cycle
    from nexus.paper.agent_cycle_models import canonical_cycle_event_hash

    db = _db()
    db.info["engine_settings"] = db.info["engine_settings"].model_copy(
        update={
            "agent_paper_candidate_batch_id": UUID(int=50),
            "agent_paper_formal_model_config_id": UUID(int=51),
        }
    )
    when = NOW - timedelta(hours=1)
    exit_at = when - timedelta(hours=1)
    source = loss.SourceExit(UUID(int=5), "a" * 40, "b" * 64, exit_at)
    db.scalars = AsyncMock(
        return_value=[
            SimpleNamespace(
                schema_version=loss.SCHEMA,
                actor_id="local-research-maintenance",
                payload={**source.fields(), "precondition": "c" * 64},
                created_at=when,
                occurred_at=when,
            )
        ]
    )
    db.scalar.return_value = path != "writable"
    db.get = AsyncMock(
        return_value=SimpleNamespace(
            account_id=ACCOUNT, candidate_batch_id=BATCH, decision_time=exit_at - timedelta(hours=1)
        )
    )
    db.execute = AsyncMock(return_value=SimpleNamespace(all=lambda: []))
    monkeypatch.setattr(loss, "sdk_configured", lambda _: path == "host")
    monkeypatch.setattr(loss, "_require_canonical_audit_event", AsyncMock())
    monkeypatch.setattr(
        loss, "_require_original_scheduled_claim", AsyncMock(return_value=SimpleNamespace(id=MODEL))
    )
    events = []
    for status, code in [
        ("prepared", "CYCLE_PREPARED"),
        ("researching", "RESEARCH_JOBS_PREPARED"),
        ("unavailable", "RESEARCH_OUTPUT_NOT_ACTIONABLE"),
    ]:
        fields = dict(
            cycle_id=CYCLE,
            sequence=len(events) + 1,
            from_status=events[-1].to_status if events else None,
            to_status=status,
            result_code=code,
            fact_ids={
                "unused_research_cancelled": 2,
                "unused_research_cleanup_code": "UNUSED_RESEARCH_CLEANUP_CHECKED",
            }
            if status == "unavailable"
            else {"formal_model_config_id": str(MODEL)}
            if status == "prepared"
            else {},
            occurred_at=exit_at,
        )
        events.append(
            SimpleNamespace(
                **fields, created_at=exit_at, event_hash=canonical_cycle_event_hash(**fields)
            )
        )
    monkeypatch.setattr(agent_cycle, "_events", AsyncMock(return_value=tuple(events)))
    registration = SimpleNamespace(checked_at=NOW, require=AsyncMock())
    with terminal_proof_read_scope(db):
        for _ in range(2):
            # Missing execution rows must never pass, regardless of the query plan.
            with pytest.raises(ValueError, match=loss.BLOCKED):
                await loss._read_loss(
                    db,
                    account=ACCOUNT,
                    cycle_id=CYCLE,
                    now=NOW,
                    expected_source=source,
                    display_at=NOW if path in {"display", "writable"} else None,
                    registration=registration if path == "registration" else None,
                )
    assert db.scalars.await_count == 2
    assert all(
        call.args[0].get_execution_options()["populate_existing"]
        for call in db.scalars.await_args_list
    )
    if path == "writable":
        db.execute.assert_not_awaited()
        return
    assert db.get.await_count == 2
    assert all(call.kwargs["populate_existing"] for call in db.get.await_args_list)
    statement = loss._DISPLAY_ROWS if path == "display" else loss._ROWS
    rows = [call for call in db.execute.await_args_list if len(call.args) == 2]
    assert len(rows) == 2
    assert all(call.args[1]["batch"] == BATCH and call.args[1]["model"] == MODEL for call in rows)
    assert all(call.args[0] is statement and call.args[1]["until"] == exit_at for call in rows)
