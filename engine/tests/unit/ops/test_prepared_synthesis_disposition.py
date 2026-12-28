"""Prepared orphan disposition is explicit and separate from usage acceptance."""

from uuid import uuid4

import pytest
from nexus.ops.manual_paper import parser


@pytest.mark.asyncio
@pytest.mark.parametrize("historical", [False, True])
async def test_mixed_exit_preserves_disposition_proof_scope(monkeypatch, historical):
    from datetime import UTC, datetime
    from unittest.mock import AsyncMock

    from nexus.paper import clean_synthesis, host_probe_state

    now = datetime(2026, 12, 11, tzinfo=UTC)
    source = {"next_parent": {"source_receipt": "a" * 64}}
    ancestry = host_probe_state.MonitorSynthesisAncestry(
        root_attempt=uuid4(),
        root_worker="root",
        root_version="version",
        root_exited_at=now,
        root_digest="b" * 64,
        root_origin="c" * 64,
        first_activation=uuid4(),
        parent_digest="d" * 64,
        parent_origin="e" * 64,
        parent_source=uuid4(),
        root_exit_hash="f" * 64,
        clean_source=source,
    )
    complete = AsyncMock(return_value=("digest", "seal", "hold", "parent"))
    monkeypatch.setattr(clean_synthesis, "inspect_clean_lineage", complete)
    args = dict(
        account_id=uuid4(),
        worker="worker",
        attempt=uuid4(),
        source_schema="schema",
        ancestry=ancestry,
        direct_origin="origin",
        exited_at=now,
        historical=historical,
        proof_at=now,
    )
    result = await host_probe_state.inspect_monitor_synthesis_successor(None, **args)
    assert result == ("digest", "seal", "hold")
    forwarded = complete.await_args.kwargs
    assert forwarded["historical"] is historical
    assert forwarded["proof_at"] == now
    assert forwarded["lineage"].source is source
    assert forwarded["lineage"].ancestry.clean_source is None
    assert forwarded["clean_stop"] is None
    assert forwarded["abnormal_exit_hash"] == "a" * 64

    complete.side_effect = ValueError("HOST_READ_PROBE_STATE_INVALID")
    with pytest.raises(ValueError, match="HOST_READ_PROBE_STATE_INVALID"):
        await host_probe_state.inspect_monitor_synthesis_successor(None, **args)


def test_normal_cli_exposes_separate_check_and_explicit_disposition():
    ids = ["--cycle-id", str(uuid4()), "--run-id", str(uuid4())]
    checked = parser().parse_args(["check-prepared-synthesis-disposition", *ids])
    assert checked.action == "check-prepared-synthesis-disposition"
    with pytest.raises(SystemExit):
        parser().parse_args(["dispose-prepared-synthesis", *ids])
    written = parser().parse_args(
        ["dispose-prepared-synthesis", *ids, "--preserve-unknown-reserve"]
    )
    assert written.preserve_unknown_reserve is True


@pytest.mark.asyncio
async def test_disposition_requires_explicit_confirmation_before_database_access():
    from nexus.paper.synthesis_prepared_disposition import dispose_prepared_synthesis

    with pytest.raises(ValueError, match="MANUAL_REQUEST_INVALID"):
        await dispose_prepared_synthesis(None, preserve_unknown_reserve=False)


@pytest.mark.asyncio
async def test_ancestral_research_handoff_requires_final_source_verifier(monkeypatch):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import Mock

    from nexus.agents.platform_pricing import SOL_MODEL
    from nexus.ops import agent_paper_research_only as handoff

    account, attempt = uuid4(), uuid4()
    settings = SimpleNamespace(
        agent_paper_formal_model_config_id=uuid4(),
        agent_paper_account_id=account,
        agent_daily_budget_usd=13,
        openai_extraction_model=SOL_MODEL,
        openai_reasoning_model=SOL_MODEL,
    )
    monkeypatch.setattr(handoff, "native_runtime_matches", lambda _: True)
    factory = Mock(side_effect=AssertionError("must reject before database"))
    monkeypatch.setattr(handoff, "session_factory", factory)
    now = datetime.now(UTC)
    with pytest.raises(ValueError, match="AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"):
        await handoff.start_research_only(
            settings,
            account_id=account,
            worker_id=f"agent-paper-loop-{attempt}",
            started_at=now,
            seen_at=now,
            attempt=attempt,
            source=SimpleNamespace(clean_synthesis=object(), synthesis_ancestry=None),
            verify_activation=lambda: None,
        )
    factory.assert_not_called()


def test_new_audit_header_obeys_existing_storage_contract():
    from datetime import UTC, datetime

    from nexus.audit.canonical import AuditChainInput, canonical_audit_event
    from nexus.paper.synthesis_prepared_disposition import ACTION, ACTOR, SCHEMA

    assert canonical_audit_event(
        AuditChainInput(
            event_seq=1,
            occurred_at=datetime.now(UTC),
            actor_id=ACTOR,
            action=ACTION,
            schema_version=SCHEMA,
            payload={"usage": "unknown"},
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("both", [False, True])
async def test_research_publication_rejects_ambiguous_or_missing_hold_ancestry(monkeypatch, both):
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.ops import monitor_probe_idle
    from nexus.paper import host_probe_state as host

    now = datetime.now(UTC)
    monkeypatch.setattr(host, "lock_portfolio_account", AsyncMock())
    monkeypatch.setattr(host, "_verified_host", AsyncMock(return_value=now))
    monkeypatch.setattr(monitor_probe_idle, "require_held_disclosure_closed", AsyncMock())
    monkeypatch.setattr(
        host,
        "latest_probe_state",
        AsyncMock(return_value=SimpleNamespace(started=(now - timedelta(minutes=1)).isoformat())),
    )
    source = SimpleNamespace(
        clean_stop="stop",
        sealed_history="seal",
        exited_at=now,
        attempt=uuid4(),
        synthesis_hold=object(),
        clean_synthesis=object() if both else None,
        synthesis_ancestry=object() if both else None,
    )
    session = SimpleNamespace(scalar=AsyncMock())
    with pytest.raises(ValueError, match=host.INVALID):
        await host._publish_research_only_start(
            session,
            account_id=uuid4(),
            worker="fixture",
            started=now,
            version="fixture",
            operation_id=uuid4(),
            source=source,
            model_id=uuid4(),
        )
    session.scalar.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("allowed", [True, False])
async def test_native_final_send_rechecks_prepared_dispositions(monkeypatch, allowed):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.paper import host_probe_state as host
    from nexus.paper import independent_unknown_acceptance
    from nexus.paper import synthesis_prepared_disposition as disposition

    now = datetime.now(UTC)
    account = uuid4()
    monkeypatch.setattr(host, "_host_send_fence", AsyncMock())
    monkeypatch.setattr(host, "latest_probe_state", AsyncMock(return_value=None))
    recheck = AsyncMock(
        side_effect=None if allowed else ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
    )
    monkeypatch.setattr(disposition, "require_prepared_dispositions_for_send", recheck)
    monkeypatch.setattr(
        independent_unknown_acceptance, "require_shared_single_sol_send_history", AsyncMock()
    )
    session = SimpleNamespace(scalar=AsyncMock(return_value=now))
    if allowed:
        await host.require_host_send(session, account, native_research=True)
    else:
        with pytest.raises(host.HostSendBlocked):
            await host.require_host_send(session, account, native_research=True)
    recheck.assert_awaited_once_with(session, account, now=now)


def test_source_preserves_original_float_types_without_relaxing_audit_json():
    from datetime import UTC, datetime

    from nexus.audit.canonical import canonical_json
    from nexus.paper.host_probe_state import MonitorSynthesisAncestry
    from nexus.paper.synthesis_prepared_disposition import DispositionSource, _source_json

    now = datetime(2026, 12, 11, tzinfo=UTC)
    source = DispositionSource(
        attempt=uuid4(),
        worker="test-monitor",
        version="test-version",
        source_schema="0154",
        exited_at=now,
        clean_stop="a" * 64,
        maintenance_binding="e" * 64,
        ancestry=MonitorSynthesisAncestry(
            uuid4(),
            "test-root",
            "test-version",
            now,
            "a" * 64,
            "b" * 64,
            uuid4(),
            "c" * 64,
            "d" * 64,
            uuid4(),
        ),
        clean={"ancestry": {"root_exited_at": 1796930000.123456}},
    )
    with pytest.raises(TypeError, match="binary floats"):
        canonical_json(source.model_dump(mode="json"))
    encoded = _source_json(source)
    import json

    legacy = source.model_dump(mode="json")
    legacy["ancestry"] = legacy["ancestry"][:-1]
    assert encoded == json.dumps(legacy, sort_keys=True, separators=(",", ":"), allow_nan=False)
    assert len(json.loads(encoded)["ancestry"]) == 11
    mixed = source.model_copy(
        update={"ancestry": source.ancestry._replace(clean_source={"proof": "original"})}
    )
    mixed_encoded = _source_json(mixed)
    assert mixed_encoded != encoded
    assert json.loads(mixed_encoded)["ancestry"][-1] == {"proof": "original"}
    assert DispositionSource.model_validate_json(mixed_encoded) == mixed
    assert canonical_json({"source_json": encoded})
    assert DispositionSource.model_validate_json(encoded) == source
    assert (
        type(DispositionSource.model_validate_json(encoded).clean["ancestry"]["root_exited_at"])
        is float
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "valid",
        "duplicate",
        "wrong_action",
        "wrong_actor",
        "wrong_schema",
        "future",
        "wrong_cycle",
        "old_acceptance",
    ],
)
async def test_conflicting_disposition_never_reaches_occupancy_proof(monkeypatch, case):
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.paper import synthesis_prepared_disposition as disposition
    from nexus.paper.host_probe_state import MonitorSynthesisAncestry

    account, cycle, run = uuid4(), uuid4(), uuid4()
    now = datetime(2026, 12, 11, tzinfo=UTC)
    source = disposition.DispositionSource(
        attempt=uuid4(),
        worker="test-source",
        version="test-version",
        source_schema="0154",
        exited_at=now - timedelta(minutes=1),
        clean_stop="a" * 64,
        maintenance_binding="e" * 64,
        ancestry=MonitorSynthesisAncestry(
            uuid4(),
            "test-root",
            "test-version",
            now - timedelta(hours=1),
            "a" * 64,
            "b" * 64,
            uuid4(),
            "c" * 64,
            "d" * 64,
            uuid4(),
            "f" * 64,
        ),
    )
    payload = {
        "account_id": str(account),
        "cycle_id": str(cycle),
        "run_id": str(run),
        "budget_preserved": True,
        "old_execution_allowed": False,
        "output_accepted": False,
        "source_json": disposition._source_json(source),
    }
    row = SimpleNamespace(
        action=disposition.ACTION,
        actor_id=disposition.ACTOR,
        schema_version=disposition.SCHEMA,
        occurred_at=now,
        payload=payload.copy(),
    )
    if case == "wrong_action":
        row.action = "other"
    if case == "wrong_actor":
        row.actor_id = "other"
    if case == "wrong_schema":
        row.schema_version = "future-schema"
    if case == "future":
        row.occurred_at += timedelta(seconds=1)
    if case == "wrong_cycle":
        row.payload["cycle_id"] = str(uuid4())
    monkeypatch.setattr(
        disposition,
        "_records",
        AsyncMock(return_value=[row, row] if case == "duplicate" else [row]),
    )
    monkeypatch.setattr(
        disposition.usage,
        "_audits",
        AsyncMock(return_value=[object()] if case == "old_acceptance" else []),
    )
    canonical = AsyncMock()
    monkeypatch.setattr(disposition.usage, "_require_canonical_audit_event", canonical)
    facts = AsyncMock(return_value=payload)
    monkeypatch.setattr(disposition, "_facts", facts)
    if case == "valid":
        assert await disposition.prepared_synthesis_disposed(
            None, cycle_id=cycle, run_id=run, now=now
        )
        canonical.assert_awaited_once_with(None, row)
        facts.assert_awaited_once_with(
            None, account_id=account, cycle_id=cycle, run_id=run, source=source, now=now
        )
    else:
        with pytest.raises(ValueError, match=disposition.BLOCKED):
            await disposition.prepared_synthesis_disposed(None, cycle_id=cycle, run_id=run, now=now)
        canonical.assert_not_awaited()
        facts.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["valid", "absent", "wrong_account", "wrong_hold"])
async def test_research_handoff_requires_same_fully_verified_disposition(monkeypatch, case):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.paper import synthesis_prepared_disposition as disposition
    from nexus.paper.synthesis_usage_acceptance import MonitorSynthesisHold

    account, cycle, run = uuid4(), uuid4(), uuid4()
    hold = MonitorSynthesisHold(cycle, run, "a" * 64)
    now = datetime.now(UTC)
    reader = AsyncMock(return_value=case != "absent")
    monkeypatch.setattr(disposition, "prepared_synthesis_disposed", reader)
    monkeypatch.setattr(
        disposition,
        "_records",
        AsyncMock(
            return_value=[
                SimpleNamespace(
                    payload={
                        "account_id": str(uuid4() if case == "wrong_account" else account),
                        "hold_hash": "b" * 64 if case == "wrong_hold" else hold.fact_hash,
                    }
                )
            ]
        ),
    )
    if case == "valid":
        await disposition.require_disposed_synthesis_hold(
            None, account_id=account, hold=hold, now=now
        )
    else:
        with pytest.raises(ValueError, match=disposition.BLOCKED):
            await disposition.require_disposed_synthesis_hold(
                None, account_id=account, hold=hold, now=now
            )
    reader.assert_awaited_once_with(None, cycle_id=cycle, run_id=run, now=now)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["valid", "wrong_hold", "wrong_seal", "wrong_parent", "wrong_digest"]
)
async def test_current_handoff_rebuilds_complete_clean_source(monkeypatch, case):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.paper import host_probe_state as host
    from nexus.paper.synthesis_usage_acceptance import MonitorSynthesisHold

    account = uuid4()
    hold = MonitorSynthesisHold(uuid4(), uuid4(), "a" * 64)
    source = host.MonitorReplacement(
        attempt=uuid4(),
        worker="current-stopped",
        version="version",
        source_schema="schema",
        exited_at=datetime.now(UTC),
        source_is_research=False,
        sealed_history="seal",
        clean_stop="stop",
        source_exit_hash=None,
        synthesis_hold=hold,
        synthesis_ancestry=None,
        clean_synthesis=SimpleNamespace(parent_hash="parent"),
        idle_split=None,
        interrupted=None,
        sealed_monitor_exit=False,
        digest="bound",
    )
    current = AsyncMock(return_value="raw")
    monkeypatch.setattr(host, "monitor_only_origin_hash", current)
    complete = AsyncMock(
        return_value=(
            "wrong" if case == "wrong_digest" else "bound",
            "wrong" if case == "wrong_seal" else "seal",
            MonitorSynthesisHold(hold.cycle_id, uuid4(), hold.fact_hash)
            if case == "wrong_hold"
            else hold,
            "wrong" if case == "wrong_parent" else "parent",
        )
    )
    monkeypatch.setattr(host, "inspect_clean_monitor_synthesis", complete)
    if case == "valid":
        await host._require_replacement_origin(None, account, source)
    else:
        with pytest.raises(ValueError, match=host.INVALID):
            await host._require_replacement_origin(None, account, source)
    assert "historical" not in current.await_args.kwargs
    assert "historical" not in complete.await_args.kwargs
    assert complete.await_args.kwargs["direct_origin"] == "raw"


@pytest.mark.asyncio
@pytest.mark.parametrize("offset", [-2, -1, 1])
async def test_disposition_proof_cutoff_does_not_relax_root_exit_or_current_clock(
    monkeypatch, offset
):
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.paper import host_probe_state as host
    from nexus.paper import synthesis_usage_acceptance as usage

    now = datetime.now(UTC)
    exited = now - timedelta(hours=1)
    cutoff = now + timedelta(hours=offset)
    session = SimpleNamespace(scalar=AsyncMock(side_effect=[now - timedelta(hours=3), now]))
    inspect = AsyncMock(return_value=None)
    monkeypatch.setattr(usage, "inspect_monitor_synthesis_hold", inspect)
    if offset == -1:
        await host.inspect_research_exit_synthesis_hold(
            session, account_id=uuid4(), worker="root", exited_at=exited, proof_at=cutoff
        )
        assert inspect.await_args.kwargs["now"] == cutoff
    else:
        with pytest.raises(ValueError, match=host.INVALID):
            await host.inspect_research_exit_synthesis_hold(
                session, account_id=uuid4(), worker="root", exited_at=exited, proof_at=cutoff
            )
        inspect.assert_not_awaited()


@pytest.mark.asyncio
async def test_required_disposition_cannot_fall_back_to_usage_acceptance(monkeypatch):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.paper import manual_request as history
    from nexus.paper import synthesis_prepared_disposition as disposition
    from nexus.paper import synthesis_usage_acceptance as usage
    from nexus.persistence.models.agents import AgentPortfolioSynthesisRunRecord

    cycle_id, run_id = uuid4(), uuid4()
    hold = usage.MonitorSynthesisHold(cycle_id, run_id, "a" * 64)
    required = history._RequiredDisposition(uuid4(), hold)
    accepted = AsyncMock(return_value=True)
    disposed = AsyncMock(return_value=False)
    monkeypatch.setattr(disposition, "prepared_synthesis_disposed", disposed)
    monkeypatch.setattr(usage, "synthesis_usage_accepted", accepted)
    prefetched = SimpleNamespace(
        research_ids=set(),
        research=[],
        synthesis=[AgentPortfolioSynthesisRunRecord(id=run_id)],
        plain_synthesis=False,
    )
    with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
        await history._legacy_require_cycle_jobs_settled(
            None,
            cycle_id=cycle_id,
            now=datetime.now(UTC),
            allow_accepted_synthesis=True,
            _terminal_runs=prefetched,
            _required_disposition=required,
        )
    assert not required.consumed
    accepted.assert_not_awaited()
    assert disposed.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("live", [False, True])
async def test_disposed_research_publication_rechecks_global_execution(monkeypatch, live):
    from contextlib import nullcontext
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.agents import research_usage, sol_price_authority
    from nexus.ops import monitor_probe_idle
    from nexus.paper import history_seal, manual_request
    from nexus.paper import host_probe_state as host
    from nexus.paper import synthesis_usage_acceptance as usage

    now = datetime.now(UTC)
    account, operation = uuid4(), uuid4()
    source = SimpleNamespace(
        clean_stop="a" * 64,
        sealed_history="b" * 64,
        exited_at=now,
        attempt=uuid4(),
        synthesis_hold=object(),
        clean_synthesis=object(),
        synthesis_ancestry=None,
        digest="c" * 64,
    )
    monkeypatch.setattr(host, "lock_portfolio_account", AsyncMock())
    monkeypatch.setattr(host, "_verified_host", AsyncMock(return_value=now))
    monkeypatch.setattr(monitor_probe_idle, "require_held_disclosure_closed", AsyncMock())
    monkeypatch.setattr(
        host,
        "latest_probe_state",
        AsyncMock(return_value=SimpleNamespace(started=(now - timedelta(minutes=1)).isoformat())),
    )
    monkeypatch.setattr(host, "_require_replacement_origin", AsyncMock())
    monkeypatch.setattr(history_seal, "terminal_proof_read_scope", lambda _: nullcontext())
    monkeypatch.setattr(manual_request, "account_history_evidence_scope", lambda _: nullcontext())
    monkeypatch.setattr(
        history_seal,
        "read_aapl_monitor_seal",
        AsyncMock(return_value=SimpleNamespace(event_hash=source.sealed_history)),
    )
    history = AsyncMock(return_value=[])
    monkeypatch.setattr(manual_request, "inspect_recovery_terminal_holds", history)
    monkeypatch.setattr(research_usage, "require_research_accounting_clear", AsyncMock())

    async def current_execution(session, *, now):
        assert history.await_count == 1
        if live:
            raise usage.SynthesisUsageDiagnosticError("synthesis_occupancy", "ACCOUNT_NOT_IDLE")

    quiescent = AsyncMock(side_effect=current_execution)
    monkeypatch.setattr(usage, "require_synthesis_execution_quiescent", quiescent)
    price = AsyncMock()
    monkeypatch.setattr(sol_price_authority, "require_sol_paid_price", price)
    monkeypatch.setattr(host, "_require_bark_publication_fence", AsyncMock())
    publish = AsyncMock()
    monkeypatch.setattr(host, "_store_state", publish)
    session = SimpleNamespace(info={}, scalar=AsyncMock(return_value=True))
    kwargs = dict(
        account_id=account,
        worker="fixture",
        started=now,
        version="fixture",
        operation_id=operation,
        source=source,
        model_id=uuid4(),
    )
    if live:
        with pytest.raises(usage.SynthesisUsageDiagnosticError):
            await host._publish_research_only_start(session, **kwargs)
        publish.assert_not_awaited()
        price.assert_not_awaited()
    else:
        state = await host._publish_research_only_start(session, **kwargs)
        assert state.notifications_allowed is False
        assert publish.await_count == 1
    quiescent.assert_awaited_once_with(session, now=now)
