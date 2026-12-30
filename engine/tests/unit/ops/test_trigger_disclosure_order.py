"""Root admission must leave an already claimed disclosure free to record its receipt."""

import asyncio
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from nexus.ops import agent_paper_once as once
from nexus.ops import monitor_disclosure_refresh as refresh
from nexus.paper.account_transaction_turn import account_transaction_turn, begin_disclosure_receipt
from nexus.settings import EngineSettings


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["ok", "failed", "unknown_commit", "cancelled", "timeout"])
@pytest.mark.parametrize("ordinary", [True, False])
async def test_root_cannot_overtake_third_disclosure_receipt(
    tmp_path, monkeypatch, outcome, ordinary
):
    account, identity, snapshot, model = (uuid4() for _ in range(4))
    issuers = tuple(uuid4() for _ in range(3))
    now = datetime(2026, 12, 14, 15, tzinfo=UTC)
    settings = EngineSettings(
        agent_paper_cycle_enabled=True,
        agent_paper_account_id=account,
        agent_paper_formal_model_config_id=model,
        database_url="postgresql+asyncpg://localhost/nexus_test_monitor",
        object_store_endpoint="http://127.0.0.1:9000",
    )
    collecting, release, reserved = asyncio.Event(), asyncio.Event(), asyncio.Event()
    timeline = []
    deadline = asyncio.timeout(None)

    @asynccontextmanager
    async def transaction():
        yield
        if timeline and timeline[-1] == "receipt":
            timeline.append("commit")
            if outcome == "unknown_commit":
                raise RuntimeError("commit acknowledgement lost")

    class Factory:
        kw = {"bind": SimpleNamespace(dispose=AsyncMock())}

        def __call__(self):
            return nullcontext(
                SimpleNamespace(begin=transaction, scalar=AsyncMock(return_value=now))
            )

    async def collect(*args, **kwargs):
        collecting.set()
        await release.wait()
        if outcome == "failed":
            raise OSError("fixture")
        return {"snapshot_id": str(snapshot), "provider_requests": 1}

    async def receipt(*args, **kwargs):
        timeline.append("receipt")
        return SimpleNamespace(id=uuid4())

    claim = {
        "archive_dir": str(tmp_path),
        "operation_id": str(uuid4()),
        "identity_snapshot_id": str(identity),
        "issuer_cik": "0000320193",
        "durable_sec": True,
    }
    if ordinary:
        claim["listed_history"] = False
    index = SimpleNamespace(
        instrument_id=issuers[-1],
        issuer_cik=claim["issuer_cik"],
        identity_snapshot_id=identity,
        received_at=now,
    )
    captures = AsyncMock(side_effect=collect)
    claims = AsyncMock(side_effect=[None, None, claim])
    append = AsyncMock(side_effect=receipt)
    monkeypatch.setattr(refresh, "session_factory", lambda _: Factory())
    monkeypatch.setattr(refresh, "_scope", AsyncMock(return_value=(now, issuers)))
    monkeypatch.setattr(refresh, "_claim", claims)
    monkeypatch.setattr(refresh, "_client", nullcontext)
    monkeypatch.setattr(refresh, "configured_exhibit_store", lambda _: None)
    monkeypatch.setattr(refresh, "append_audit_event", append)
    monkeypatch.setattr("nexus.ops.durable_sec_index_local.collect_durable_index", captures)
    monkeypatch.setattr(
        "nexus.research.durable_sec_index_storage.read_durable_index_capture",
        AsyncMock(
            return_value=(
                SimpleNamespace(id=snapshot, revision="hash"),
                SimpleNamespace(index=index),
            )
        ),
    )
    if outcome == "timeout":
        monkeypatch.setattr(refresh, "asyncio", SimpleNamespace(timeout=lambda _: deadline))

    async def reserve(*args, **kwargs):
        reserved.set()
        return SimpleNamespace(replay=None)

    async def trigger(*args, **kwargs):
        timeline.append("trigger")
        return "done"

    root_factory = Mock(side_effect=Factory())
    monkeypatch.setattr(once, "_validate_trigger_dependencies", lambda _: None)
    monkeypatch.setattr(once, "create_async_engine", lambda _: SimpleNamespace(dispose=AsyncMock()))
    monkeypatch.setattr(once, "async_sessionmaker", lambda *a, **kw: root_factory)
    monkeypatch.setattr(once, "reserve_schwab_agent_paper_trigger", reserve)
    monkeypatch.setattr(once, "S3ProviderEvidenceStore", lambda *a, **kw: object())
    monkeypatch.setattr(once, "schwab_http_client", lambda **kw: nullcontext())
    monkeypatch.setattr(once, "trigger_in_session", trigger)
    monkeypatch.setattr(once, "finish_schwab_agent_paper_trigger", AsyncMock())
    request = once.AgentPaperTriggerRequest(
        action="trigger", account_id=account, candidate_batch_id=uuid4(), idempotency_key="root"
    )
    monitor = asyncio.create_task(
        refresh.refresh_disclosure_observations(
            settings,
            account_id=account,
            calendar_authority_id=uuid4(),
            scheduled_at=now,
            environment={},
            repo_root=tmp_path,
        )
    )
    root = None
    try:
        async with asyncio.timeout(3):
            await collecting.wait()
            root = asyncio.create_task(once.trigger_once(settings, request, repo_root=tmp_path))
            await reserved.wait()
            # Neither provider I/O nor the waiting root may occupy the account.
            async with account_transaction_turn(settings):
                assert root_factory.call_count == 1
                assert not timeline
            if outcome == "cancelled":
                monitor.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await monitor
            else:
                if outcome == "timeout":
                    deadline.reschedule(asyncio.get_running_loop().time())
                else:
                    release.set()
                # An unrelated account turn must not block an ordinary durable
                # result. The root must still wait for the actual receipt exit.
                async with account_transaction_turn(settings) if ordinary else nullcontext():
                    result = await monitor
                    if ordinary:
                        assert "trigger" not in timeline
                assert (
                    result["status"]
                    == {
                        "ok": "refreshed",
                        "failed": "blocked",
                        "unknown_commit": "unknown",
                        "timeout": "unknown",
                    }[outcome]
                )
            assert await root == "done"
            assert claims.await_count == 3 and captures.await_count == 1
            if outcome in {"cancelled", "timeout"}:
                assert timeline == ["trigger"]
                append.assert_not_awaited()
            else:
                assert timeline == ["receipt", "commit", "trigger"]
                assert append.await_count == 1
                assert append.await_args.kwargs["payload"]["status"] == (
                    "failed" if outcome == "failed" else "refreshed"
                )
    finally:
        for task in [monitor, root]:
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("resumed", "first_request", "allowed"),
    [(310, 310, False), (295, 300, False), (295, 299, True)],
)
async def test_formal_trigger_rechecks_claimed_slot_after_disclosure(
    monkeypatch, tmp_path, resumed, first_request, allowed
):
    slot = datetime(2026, 12, 14, 15, tzinfo=UTC)
    account, model, batch_id, universe, calendar, instrument = (uuid4() for _ in range(6))
    settings = once.AgentPaperTriggerSettings(
        alpaca_key="fixture",
        alpaca_secret="fixture",
        database_url="postgresql+asyncpg://localhost/nexus_test_monitor",
        agent_paper_account_id=account,
    )
    request = once.AgentPaperTriggerRequest(
        action="trigger",
        account_id=account,
        idempotency_key="root",
        candidate_batch_id=batch_id,
        formal_stage_capacity=True,
        formal_model_config_id=model,
    )
    claim = once.AgentPaperTriggerReservation(
        claim_id=uuid4(),
        decision_session=slot.date(),
        decision_slot_at=slot,
        candidate_batch_id=batch_id,
        candidate_batch_hash="a" * 64,
        formal_stage_capacity=True,
        formal_model_config_id=model,
        formal_model_hash="c" * 64,
    )
    prepared = asyncio.Event()
    # Claim at 10:04:50 NY. The existing target read returns None. If the
    # first request starts in time, collection may finish after 10:05.
    times = [slot + timedelta(seconds=290), slot + timedelta(seconds=resumed)]
    times.extend([None, slot + timedelta(seconds=first_request), slot + timedelta(seconds=310)])
    clock = AsyncMock(side_effect=times)
    session = SimpleNamespace(begin=nullcontext, scalar=clock, get=AsyncMock())
    monkeypatch.setattr(once, "_validate_trigger_dependencies", lambda _: None)
    monkeypatch.setattr(once, "create_async_engine", lambda _: SimpleNamespace(dispose=AsyncMock()))
    monkeypatch.setattr(once, "async_sessionmaker", lambda *a, **kw: lambda: nullcontext(session))
    monkeypatch.setattr(once, "reserve_schwab_agent_paper_trigger", AsyncMock(return_value=claim))
    monkeypatch.setattr(
        "nexus.ops.formal_research_preparation.prepare_formal_trigger_inputs",
        AsyncMock(side_effect=lambda *a, **kw: prepared.set()),
    )
    monkeypatch.setattr(once, "S3ProviderEvidenceStore", lambda *a, **kw: object())
    monkeypatch.setattr(once, "schwab_http_client", lambda **kw: nullcontext())
    monkeypatch.setattr(
        "nexus.agents.codex_formal_stage.require_formal_stage_model_profile",
        AsyncMock(return_value=SimpleNamespace(config_hash=claim.formal_model_hash)),
    )
    batch = SimpleNamespace(
        batch_id=batch_id,
        batch_hash=claim.candidate_batch_hash,
        universe_snapshot_id=universe,
        instrument_ids=(instrument,),
    )
    identity = SimpleNamespace(instrument_id=instrument, symbol="TEST")
    monkeypatch.setattr(
        once, "validate_agent_paper_candidate_batch", AsyncMock(return_value=(batch, (identity,)))
    )
    authority = SimpleNamespace(
        calendar_authority_id=calendar,
        universe_snapshot_id=universe,
        session=slot.date(),
        decision_window_start_at=slot,
        market_close_at=slot + timedelta(hours=6),
    )
    for reader in (
        "load_agent_paper_service_calendar_authority",
        "load_quasi_realtime_cycle_authority",
    ):
        monkeypatch.setattr(once, reader, AsyncMock(return_value=authority))
    monkeypatch.setattr(
        "nexus.paper.projection.load_paper_projection",
        AsyncMock(return_value=SimpleNamespace(positions=(), open_orders=())),
    )
    monkeypatch.setattr(once, "inspect_query_authority_scope", AsyncMock(return_value=identity))
    risk = AsyncMock(return_value={instrument: ()})
    quotes = AsyncMock(
        return_value=SimpleNamespace(artifact_id=uuid4(), quote_ids={"TEST": uuid4()})
    )
    start, finish = AsyncMock(return_value="done"), AsyncMock()
    monkeypatch.setattr(once, "collect_source_proofs_batch", risk)
    monkeypatch.setattr(once, "capture_and_import_schwab_level_one_batch", quotes)
    monkeypatch.setattr(once, "_validate_trigger_quote", Mock())
    monkeypatch.setattr(once, "persist_query_authorities", AsyncMock())
    monkeypatch.setattr(once, "start_schwab_agent_paper_cycle", start)
    monkeypatch.setattr(once, "finish_schwab_agent_paper_trigger", finish)

    release = begin_disclosure_receipt(settings)
    async with asyncio.timeout(3):
        task = asyncio.create_task(
            once.trigger_once(
                settings,
                request,
                repo_root=tmp_path,
                expected_calendar_authority_id=calendar,
                process_environment={},
            )
        )
        try:
            await prepared.wait()
            assert clock.await_count == 1
        finally:
            release()
        if allowed:
            assert await task == "done"
            risk.assert_awaited_once()
            quotes.assert_awaited_once()
            start.assert_awaited_once()
            assert start.await_args.kwargs["decision_slot_at"] == slot
            finish.assert_awaited_once_with(session, reservation=claim, result="done")
        else:
            code = "AGENT_PAPER_SCHEDULED_SLOT_MISSED"
            with pytest.raises(ValueError, match=f"^{code}$"):
                await task
            assert clock.await_count == (2 if resumed >= 300 else 4)
            risk.assert_not_awaited()
            quotes.assert_not_awaited()
            start.assert_not_awaited()
            finish.assert_awaited_once_with(session, reservation=claim, error_code=code)
