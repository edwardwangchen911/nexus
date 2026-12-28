import asyncio
from datetime import timedelta
from uuid import uuid4

import pytest
from nexus.ops.agent_paper_loop import read_agent_paper_service_heartbeat
from nexus.ops.manual_paper_host import claim_configured_manual_request
from nexus.ops.pending_probe import ReadProbeDeadline
from nexus.paper.host_probe_state import latest_probe_state, publish_probe_state
from nexus.paper.manual_entry import (
    MANUAL_HOST_PROTOCOL,
    manual_host_scope,
    require_configured_manual_host,
)
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.runtime import WorkerHeartbeat
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from nexus.workbench.read_service import WorkbenchReadService
from sqlalchemy import func, select, text


@pytest.mark.asyncio
async def test_disposed_research_handoff_rejects_late_unrelated_queued_execution(
    migrated_database_url, monkeypatch
):
    """A fresh RC publication must see work committed after the earlier idle check."""
    from contextlib import nullcontext
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.agents import research_usage, sol_price_authority
    from nexus.ops import monitor_probe_idle
    from nexus.paper import history_seal, manual_request
    from nexus.paper import host_probe_state as host
    from nexus.paper import synthesis_usage_acceptance as usage
    from nexus.persistence.models.runtime import Job

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            await usage.require_synthesis_execution_quiescent(session, now=now)
        async with factory.begin() as writer:
            writer.add(
                Job(
                    job_key=f"late-execution:{uuid4()}",
                    input_hash="d" * 64,
                    status="queued",
                    schema_version="isolated_v1",
                    payload={"run_id": str(uuid4())},
                    job_type="agent.research",
                    queue="strategy_rnd",
                    scope_kind="portfolio",
                    scope_id=str(uuid4()),
                    effective_at=now,
                    priority=0,
                    retry_policy="never",
                    max_attempts=1,
                    available_at=now,
                )
            )
        source = SimpleNamespace(
            clean_stop="a" * 64,
            sealed_history="b" * 64,
            exited_at=now,
            attempt=uuid4(),
            synthesis_hold=object(),
            clean_synthesis=object(),
            synthesis_ancestry=None,
        )
        monkeypatch.setattr(host, "lock_portfolio_account", AsyncMock())
        monkeypatch.setattr(host, "_verified_host", AsyncMock(return_value=now))
        monkeypatch.setattr(monitor_probe_idle, "require_held_disclosure_closed", AsyncMock())
        monkeypatch.setattr(
            host,
            "latest_probe_state",
            AsyncMock(
                return_value=SimpleNamespace(
                    started=(now - timedelta(minutes=1)).isoformat(),
                )
            ),
        )
        monkeypatch.setattr(host, "_require_replacement_origin", AsyncMock())
        monkeypatch.setattr(history_seal, "terminal_proof_read_scope", lambda _: nullcontext())
        monkeypatch.setattr(
            manual_request, "account_history_evidence_scope", lambda _: nullcontext()
        )
        monkeypatch.setattr(
            history_seal,
            "read_aapl_monitor_seal",
            AsyncMock(
                return_value=SimpleNamespace(event_hash=source.sealed_history),
            ),
        )
        monkeypatch.setattr(
            manual_request, "inspect_recovery_terminal_holds", AsyncMock(return_value=[])
        )
        monkeypatch.setattr(research_usage, "require_research_accounting_clear", AsyncMock())
        price, publish = AsyncMock(), AsyncMock()
        monkeypatch.setattr(sol_price_authority, "require_sol_paid_price", price)
        monkeypatch.setattr(host, "_store_state", publish)
        async with factory.begin() as session:
            with pytest.raises(usage.SynthesisUsageDiagnosticError):
                await host._publish_research_only_start(
                    session,
                    account_id=uuid4(),
                    worker="isolated",
                    started=now,
                    version="isolated",
                    operation_id=uuid4(),
                    source=source,
                    model_id=uuid4(),
                )
        price.assert_not_awaited()
        publish.assert_not_awaited()
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["source", "deadline"])
async def test_research_handoff_final_source_failure_rolls_back_first_heartbeat(
    migrated_database_url, monkeypatch, failure
):
    """Exercise the real transaction boundary; ancestry data is verified separately."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.ops import agent_paper_research_only as handoff
    from nexus.paper import history_seal
    from pydantic import SecretStr

    account, attempt = uuid4(), uuid4()
    settings = EngineSettings(
        database_url=migrated_database_url,
        release_revision="a" * 40,
        agent_paper_account_id=account,
        agent_paper_formal_model_config_id=await _handoff_model_id(migrated_database_url),
        agent_paper_candidate_batch_id=uuid4(),
        agent_paper_cycle_enabled=True,
        agent_paper_manual_enabled=True,
        agent_runtime_mode="responses",
        agent_daily_budget_usd=13,
        openai_api_key=SecretStr("sk-proj-" + "synthetic-only" * 5),
        openai_extraction_model="gpt-6.1-sol",
        openai_reasoning_model="gpt-6.1-sol",
    )
    factory = session_factory(settings)
    source = SimpleNamespace(clean_synthesis=object(), synthesis_ancestry=None)
    callbacks = []

    def verify_parent():
        callbacks.append(source)
        if len(callbacks) == 2:
            raise ValueError("AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED")

    if failure == "deadline":
        import asyncio
        from contextlib import asynccontextmanager

        native_timeout = asyncio.timeout
        deadlines = []

        @asynccontextmanager
        async def controlled_deadline(seconds):
            async with native_timeout(seconds) as deadline:
                deadlines.append(deadline)
                yield deadline

        async def expire_after_heartbeat(*args, **kwargs):
            deadlines[-1].reschedule(asyncio.get_running_loop().time() - 1)
            await asyncio.sleep(0)
            raise AssertionError("expired handoff was not cancelled")

        monkeypatch.setattr(asyncio, "timeout", controlled_deadline)
        monkeypatch.setattr(handoff, "publish_research_only_start", expire_after_heartbeat)
    else:
        monkeypatch.setattr(
            handoff, "publish_research_only_start", AsyncMock(return_value=object())
        )
    monkeypatch.setattr(history_seal, "require_research_intake_processes_quiescent", lambda _: None)
    readback = AsyncMock()
    monkeypatch.setattr(handoff, "latest_probe_state", readback)
    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
        with pytest.raises(handoff.ResearchHandoffUnpublished) as failed:
            await handoff.start_research_only(
                settings,
                account_id=account,
                worker_id=f"agent-paper-loop-{attempt}",
                started_at=now,
                seen_at=now,
                attempt=attempt,
                source=source,
                verify_activation=lambda: None,
                verify_synthesis_ancestry=verify_parent,
            )
        assert failed.value.diagnostic["failed_stage"] == (
            "research_handoff_source_recheck"
            if failure == "source"
            else "research_handoff_database_proof"
        )
        assert callbacks == ([source, source] if failure == "source" else [source])
        readback.assert_not_awaited()
        async with factory.begin() as session:
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(WorkerHeartbeat)
                    .where(WorkerHeartbeat.worker_id.like(f"agent-paper-loop-{attempt}%"))
                )
                == 0
            )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_existing_reader_rechecks_pause_at_claim_and_new_instance_cannot_erase_it(
    migrated_database_url,
):
    account = uuid4()
    settings = EngineSettings(
        database_url=migrated_database_url,
        release_revision="a" * 40,
        agent_paper_account_id=account,
    )
    factory = session_factory(settings)
    ident = f"agent-paper-loop-{uuid4()}:manual:{manual_host_scope(settings)}"
    version = MANUAL_HOST_PROTOCOL + "+" + "a" * 40
    try:
        async with factory.begin() as s:
            now = await s.scalar(select(func.clock_timestamp()))
            started = now - timedelta(seconds=5)
            s.add(
                WorkerHeartbeat(
                    queue="agent_paper",
                    worker_id=ident,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    started_at=started,
                    seen_at=now,
                )
            )
        binding = dict(account_id=account, worker=ident, started=started, version=version)
        deadline = ReadProbeDeadline("independent_proof", 14500, 15000)
        async with factory.begin() as consumer:
            assert await latest_probe_state(consumer, account) is None
            async with factory.begin() as writer:
                await publish_probe_state(writer, **binding, deadline=deadline)
                await writer.flush()
                consumer_pid = await consumer.scalar(text("select pg_backend_pid()"))
                claim = asyncio.create_task(
                    claim_configured_manual_request(
                        consumer, settings, request_id=uuid4(), calendar_authority_id=None
                    )
                )
                async with asyncio.timeout(5):
                    while not await writer.scalar(
                        text("select pg_backend_pid()=any(pg_blocking_pids(:pid))"),
                        {"pid": consumer_pid},
                    ):
                        await asyncio.sleep(0.01)
            with pytest.raises(ValueError, match="MANUAL_HOST_NOT_READY"):
                await claim
        async with factory.begin() as writer:
            await publish_probe_state(writer, **binding, deadline=deadline)
        async with factory.begin() as consumer:
            from nexus.monitoring.admission import require_monitor_account_available

            await require_monitor_account_available(consumer, account_id=account, now=now)
            with pytest.raises(ValueError, match="MANUAL_HOST_NOT_READY"):
                await claim_configured_manual_request(
                    consumer, settings, request_id=uuid4(), calendar_authority_id=None
                )
            with pytest.raises(ValueError, match="MANUAL_HOST_NOT_READY"):
                await require_configured_manual_host(consumer, settings, now=now)
            state = await latest_probe_state(consumer, account)
            assert state.consecutive == state.total == 2
            loop, _ = await WorkbenchReadService(
                consumer, now, expected_release_revision="a" * 40
            )._loop_status(account)
            assert (loop.status, loop.reason_code) == ("degraded", "READ_PROBE_DEADLINE")
        heartbeat = await read_agent_paper_service_heartbeat(
            migrated_database_url, account_id=account
        )
        assert heartbeat["status"] == "fresh" and heartbeat["dispatch_ready"] is False
        fresh_ident = f"agent-paper-loop-{uuid4()}:manual:{manual_host_scope(settings)}"
        async with factory.begin() as writer:
            from nexus.paper.manual_host_exit import record_host_exit

            await record_host_exit(
                writer, worker_id=ident, started_at=started, process_version=version
            )
            writer.add(
                WorkerHeartbeat(
                    queue="agent_paper",
                    worker_id=fresh_ident,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    started_at=now,
                    seen_at=now,
                )
            )
        async with factory.begin() as writer:
            with pytest.raises(ValueError, match="HOST_READ_PROBE_STATE_INVALID"):
                await publish_probe_state(writer, **binding, deadline=None)
            assert (await latest_probe_state(writer, account)).consecutive == 2
            await publish_probe_state(
                writer,
                account_id=account,
                worker=fresh_ident,
                started=now,
                version=version,
                deadline=None,
            )
        async with factory.begin() as reader:
            state = await latest_probe_state(reader, account)
            assert state.worker == fresh_ident and state.consecutive == state.total == 0
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["price", "market", "material", "disclosure"])
@pytest.mark.parametrize("terminal", ["known", "unknown"])
async def test_monitor_claim_without_known_closure_blocks_pause(
    migrated_database_url, monkeypatch, tmp_path, kind, terminal
):
    from integration.test_monitor_batch_prepare_pg import setup
    from nexus.audit.service import append_audit_event
    from nexus.ops import monitor_batch_prepare as material
    from nexus.ops import monitor_disclosure_refresh as disclosure
    from nexus.ops import monitor_market_prepare as market
    from nexus.ops import monitor_price_refresh as price
    from nexus.ops.monitor_probe_idle import require_monitor_probe_idle
    from nexus.persistence.models.monitoring import MonitorObservationBatch

    factory, _, _, _, batch_id, _ = await setup(migrated_database_url, monkeypatch, tmp_path)
    try:
        async with factory.begin() as s:
            batch = await s.get(MonitorObservationBatch, batch_id)
            account = batch.account_id
            now = await s.scalar(select(func.clock_timestamp()))
            action, result_action, schema = {
                "price": (price._ACTION, price._ACTION, price._SCHEMA),
                "market": (market._ACTION, market._ACTION, market._SCHEMA),
                "material": (material.CLAIM, material.RESULT, material.SCHEMA),
                "disclosure": (disclosure.CLAIM, disclosure.RESULT, disclosure.SCHEMA),
            }[kind]
            payload = dict(
                account_id=str(account),
                batch_id=str(batch_id),
                instrument_id=str(batch.instrument_id),
                operation_id=str(uuid4()),
                scheduled_at=now.isoformat(),
            )
            if kind in {"price", "market"}:
                payload["phase"] = "claimed"
            claim = await append_audit_event(
                s,
                actor_id="research-monitor",
                action=action,
                schema_version=schema,
                payload=payload,
                occurred_at=now,
            )
        async with factory.begin() as s:
            with pytest.raises(ValueError, match="HOST_READ_PROBE_STATE_INVALID"):
                await require_monitor_probe_idle(s, account)
            status = (
                ("refreshed" if kind == "disclosure" else "prepared")
                if terminal == "known"
                else "unknown"
            )
            if kind in {"price", "market"}:
                settled = {
                    **payload,
                    "phase": "result",
                    "claim_id": str(claim.id),
                    "claim_hash": claim.event_hash,
                    "result": {"status": status, "provider_requests": 1},
                }
            else:
                settled = {**payload, "status": status, "provider_requests": 1}
            await append_audit_event(
                s,
                actor_id="research-monitor",
                action=result_action,
                schema_version=schema,
                payload=settled,
                occurred_at=now,
            )
        async with factory.begin() as s:
            if terminal == "known":
                await require_monitor_probe_idle(s, account)
            else:
                with pytest.raises(ValueError, match="HOST_READ_PROBE_STATE_INVALID"):
                    await require_monitor_probe_idle(s, account)
    finally:
        await factory.kw["bind"].dispose()


async def _handoff_model_id(database_url):
    # Match the Sol/$13 selection with a registered synthetic profile before
    # deriving the worker identity and simulating handoff transaction failures.
    from integration.test_sol_profile_pg import current_record, register

    factory = session_factory(EngineSettings(database_url=database_url))
    try:
        return await register(factory, await current_record(factory))
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("monitor_commit", ["confirmed", "lost_ack", "rolled_back"])
async def test_research_handoff_requires_and_preserves_independent_bark_hold(
    migrated_database_url, monkeypatch, tmp_path, monitor_commit
):
    from contextlib import asynccontextmanager
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nexus.agents import research_usage, sol_price_authority
    from nexus.jobs.models import job_input_hash
    from nexus.notifications.durable_sec_gate import DurableSecPublisher, notice_claim_guard
    from nexus.ops import agent_paper_monitor_only, agent_paper_research_only, research_monitor
    from nexus.ops.agent_paper_loop import AgentPaperLoopAction, agent_paper_host_identity
    from nexus.paper import history_seal, host_probe_state, manual_request
    from nexus.paper.host_probe_state import (
        BARK_HOLD_ROUTE,
        MONITOR_SCHEMA,
        ROUTE,
        HostSendBlocked,
        MonitorOnlyState,
        MonitorReplacement,
        ResearchOnlyState,
        monitor_only_origin_hash,
        require_bark_send,
        require_host_admitting,
        require_host_send,
    )
    from nexus.paper.manual_host_exit import record_host_exit
    from nexus.persistence.models.runtime import IdempotencyRecord
    from pydantic import SecretStr

    account, old_attempt, attempt = uuid4(), uuid4(), uuid4()
    settings = EngineSettings(
        database_url=migrated_database_url,
        release_revision="a" * 40,
        agent_paper_account_id=account,
        agent_paper_formal_model_config_id=await _handoff_model_id(migrated_database_url),
        agent_paper_candidate_batch_id=uuid4(),
        agent_paper_cycle_enabled=True,
        agent_paper_manual_enabled=True,
        agent_runtime_mode="responses",
        agent_daily_budget_usd=13,
        openai_api_key=SecretStr("sk-proj-" + "synthetic-only" * 5),
        openai_extraction_model="gpt-6.1-sol",
        openai_reasoning_model="gpt-6.1-sol",
    )
    factory = session_factory(settings)
    old_worker, version = agent_paper_host_identity(
        settings, worker_id=f"agent-paper-loop-{old_attempt}", account_id=account
    )
    worker = f"agent-paper-loop-{attempt}"
    seal = "c" * 64
    monkeypatch.setattr(
        history_seal, "require_research_intake_processes_quiescent", lambda _settings: None
    )
    monkeypatch.setattr(
        history_seal,
        "read_aapl_monitor_seal",
        AsyncMock(return_value=SimpleNamespace(event_hash=seal)),
    )
    monkeypatch.setattr(
        manual_request, "inspect_recovery_terminal_holds", AsyncMock(return_value=[])
    )
    monkeypatch.setattr(research_usage, "require_research_accounting_clear", AsyncMock())
    monkeypatch.setattr(sol_price_authority, "require_sol_paid_price", AsyncMock())

    class Factory:
        kw = factory.kw
        calls = 0

        @asynccontextmanager
        async def begin(self):
            self.calls += 1
            lose_this_commit = monitor_commit == "lost_ack" and self.calls == 1
            async with factory.begin() as session:
                yield session
            if lose_this_commit:
                raise OSError("synthetic lost acknowledgment after commit")

    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            started = now - timedelta(minutes=2)
            session.add(
                WorkerHeartbeat(
                    queue="agent_paper",
                    worker_id=old_worker,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    started_at=started,
                    seen_at=started,
                )
            )
            old = MonitorOnlyState(
                worker=old_worker,
                version=version,
                started=started.isoformat(),
                total=1,
                consecutive=1,
                reason="RESEARCH_SETTLEMENT_HOLD",
                stage="monitor_only_startup",
                stage_ms=0,
                elapsed_ms=0,
                operation_id=str(old_attempt),
                recorded_at=started.isoformat(),
                admitting=False,
            )
            actor = f"host-read-probe:{account}"
            session.add(
                IdempotencyRecord(
                    actor_id=actor,
                    route=ROUTE,
                    idempotency_key=old_worker,
                    request_hash=job_input_hash(
                        {
                            "actor": actor,
                            "worker": old_worker,
                            "version": version,
                            "started": old.started,
                        }
                    ),
                    schema_version=MONITOR_SCHEMA,
                    response_payload=old.model_dump(),
                )
            )
            await session.flush()
            await record_host_exit(
                session, worker_id=old_worker, started_at=started, process_version=version
            )
            digest = await monitor_only_origin_hash(
                session,
                account_id=account,
                operation_id=old_attempt,
                worker=old_worker,
                version=version,
                exited_at=now,
            )
        source = MonitorReplacement(
            old_attempt, old_worker, version, digest, CURRENT_MIGRATION_HEAD, now, seal, "d" * 64
        )
        monkeypatch.setattr(agent_paper_research_only, "session_factory", lambda _: Factory())

        def unrelated_ancestry_check():
            raise AssertionError("ordinary source must not consume synthesis ancestry")

        await agent_paper_research_only.start_research_only(
            settings,
            account_id=account,
            worker_id=worker,
            started_at=now,
            seen_at=now,
            attempt=attempt,
            source=source,
            verify_activation=lambda: None,
            verify_synthesis_ancestry=unrelated_ancestry_check,
        )
        async with factory.begin() as session:
            state = await latest_probe_state(session, account)
            assert isinstance(state, ResearchOnlyState) and state.operation_id == str(attempt)
            beat = await session.scalar(
                select(WorkerHeartbeat).where(WorkerHeartbeat.worker_id == state.worker)
            )
            assert beat.started_at == now and beat.seen_at > now
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(IdempotencyRecord)
                    .where(IdempotencyRecord.route == BARK_HOLD_ROUTE)
                )
                == 1
            )
            await require_host_admitting(session, account)
            await require_host_send(session, account, native_research=True)
            with pytest.raises(HostSendBlocked):
                await require_host_send(session, account)
            with pytest.raises(HostSendBlocked):
                await require_bark_send(session)
            assert await notice_claim_guard(session, SimpleNamespace()) is False
        publish_notice = AsyncMock()
        with pytest.raises(HostSendBlocked):
            await DurableSecPublisher(factory, publish_notice)(SimpleNamespace())
        publish_notice.assert_not_awaited()
        identity = dict(
            account_id=account,
            worker=state.worker,
            version=state.version,
            started=datetime.fromisoformat(state.started).astimezone(UTC),
        )
        async with factory.begin() as session:
            await publish_probe_state(
                session, **identity, deadline=ReadProbeDeadline("independent_proof", 900, 1000)
            )
        async with factory.begin() as session:
            with pytest.raises(HostSendBlocked):
                await require_host_send(session, account, native_research=True)
            resumed = await publish_probe_state(session, **identity, deadline=None)
            assert isinstance(resumed, ResearchOnlyState) and resumed.operation_id == str(attempt)
            await require_host_send(session, account, native_research=True)
            with pytest.raises(HostSendBlocked):
                await require_bark_send(session)

        if monitor_commit == "confirmed":
            # Cancel after the ordinary writer has prepared its update, but
            # before commit. The real transaction must unwind before readback.
            for deny_available in (False, True):
                overall = asyncio.timeout(None)
                writes = []

                def write_deadline(seconds):
                    assert 0 < seconds < 15
                    deadline = asyncio.timeout(None)
                    writes.append(deadline)
                    return deadline

                async def pause_times_out(session, **kwargs):
                    await publish_probe_state(session, **kwargs)
                    target = writes[0] if writes else overall
                    target.reschedule(asyncio.get_running_loop().time())
                    await asyncio.Event().wait()

                with monkeypatch.context() as fault:
                    fault.setattr(
                        host_probe_state,
                        "asyncio",
                        SimpleNamespace(timeout=write_deadline),
                        raising=False,
                    )
                    fault.setattr(host_probe_state, "publish_probe_state", pause_times_out)
                    if not deny_available:
                        fault.setattr(
                            host_probe_state,
                            "publish_probe_denial",
                            AsyncMock(side_effect=OSError("deny unavailable")),
                        )
                    async with overall:
                        pending = host_probe_state.publish_and_confirm_probe_state(
                            factory,
                            **identity,
                            allow_denial=True,
                            deadline=ReadProbeDeadline("independent_proof", 10029, 15626),
                        )
                        if deny_available:
                            denial = await pending
                        else:
                            with pytest.raises(OSError, match="deny unavailable"):
                                await pending
                async with factory.begin() as session:
                    persisted = await latest_probe_state(session, account)
                    if deny_available:
                        assert isinstance(denial, ResearchOnlyState) and persisted == denial
                        assert denial.pause_outcome == "commit_unknown"
                        assert denial.operation_id == str(attempt)
                        with pytest.raises(HostSendBlocked):
                            await require_host_send(session, account, native_research=True)
                    else:
                        assert persisted == resumed
                    with pytest.raises(HostSendBlocked):
                        await require_bark_send(session)

        async with factory.begin() as session:
            exited_at = await session.scalar(select(func.clock_timestamp()))
            await record_host_exit(
                session,
                worker_id=resumed.worker,
                started_at=identity["started"],
                process_version=resumed.version,
            )
            digest = await monitor_only_origin_hash(
                session,
                account_id=account,
                operation_id=attempt,
                worker=resumed.worker,
                version=resumed.version,
                exited_at=exited_at,
                source_is_research=True,
                source_seal=seal,
            )
        successor = uuid4()
        successor_worker, _ = agent_paper_host_identity(
            settings, worker_id=f"agent-paper-loop-{successor}", account_id=account
        )
        replacement = MonitorReplacement(
            attempt,
            resumed.worker,
            resumed.version,
            digest,
            CURRENT_MIGRATION_HEAD,
            exited_at,
            seal,
            source_is_research=True,
        )
        shutdown = asyncio.Event()
        pulses: list[datetime] = []
        capture = AsyncMock(return_value={"status": "archived"})
        monkeypatch.setattr(
            research_monitor, "load_host_settings", AsyncMock(return_value=settings)
        )
        monkeypatch.setattr(agent_paper_monitor_only, "refresh_disclosure_observations", capture)

        class MonitorFactory(Factory):
            @asynccontextmanager
            async def begin(self):
                if monitor_commit != "rolled_back":
                    async with super().begin() as session:
                        yield session
                    return
                self.calls += 1
                async with factory.begin() as session:
                    yield session
                    if self.calls == 1:
                        raise OSError("synthetic uncommitted monitor activation")

        monkeypatch.setattr(agent_paper_monitor_only, "session_factory", lambda _: MonitorFactory())

        async def wait_for_pulse(_seconds):
            async with factory.begin() as session:
                live = await session.scalar(
                    select(WorkerHeartbeat).where(WorkerHeartbeat.worker_id == successor_worker)
                )
                current = await latest_probe_state(session, account)
                assert isinstance(current, MonitorOnlyState)
                assert current.operation_id == str(successor)
                assert live is not None and live.started_at == datetime.fromisoformat(
                    current.started
                )
                pulses.append(live.seen_at)
                with pytest.raises(HostSendBlocked):
                    await require_host_send(session, account, native_research=True)
                with pytest.raises(HostSendBlocked):
                    await require_bark_send(session)
            if len(pulses) == 3:
                shutdown.set()

        # Start this synthetic successor on the database clock. A host ahead
        # of the isolated database must not mask the injected commit failure.
        async with factory.begin() as session:
            database_start = await session.scalar(select(func.clock_timestamp()))
            loop = asyncio.get_running_loop()
            anchor = loop.time()
        run = agent_paper_monitor_only.run_monitor_only(
            settings,
            account_id=account,
            calendar_authority_id=uuid4(),
            repo_root=tmp_path,
            env_file=tmp_path / ".env.test",
            operation_id=successor,
            verify_activation=lambda: None,
            started_at=database_start,
            clock=lambda: database_start + timedelta(seconds=loop.time() - anchor),
            shutdown=shutdown,
            wait_sleep=wait_for_pulse,
            replacement=replacement,
        )
        if monitor_commit == "rolled_back":
            with pytest.raises(ValueError, match="AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"):
                await run
            assert not pulses
            capture.assert_not_awaited()
            async with factory.begin() as session:
                assert await latest_probe_state(session, account) == resumed
                assert (
                    await session.scalar(
                        select(WorkerHeartbeat).where(WorkerHeartbeat.worker_id == successor_worker)
                    )
                    is None
                )
        else:
            assert await run is AgentPaperLoopAction.STOP_REQUESTED
            assert len(pulses) == 3 and pulses == sorted(set(pulses))
            capture.assert_awaited_once()
            assert capture.await_args.kwargs["restricted_worker"] == successor_worker
            with pytest.raises(HostSendBlocked):
                await DurableSecPublisher(factory, publish_notice)(SimpleNamespace())
            publish_notice.assert_not_awaited()
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "commit_fault",
    [
        "none",
        "wait_lost_ack",
        "wait_rollback",
        "release_lost_ack",
        "release_rollback",
        "release_readback_failure",
    ],
)
async def test_settled_synthesis_lease_hold_fences_all_dispatch_on_same_host(
    migrated_database_url,
    monkeypatch,
    tmp_path,
    commit_fault,
):
    from contextlib import asynccontextmanager
    from dataclasses import replace
    from datetime import datetime
    from unittest.mock import AsyncMock

    from nexus.audit.service import append_audit_event
    from nexus.paper import settled_synthesis_hold as settled
    from nexus.paper.host_probe_state import (
        RESEARCH_SCHEMA,
        HostSendBlocked,
        ResearchOnlyState,
        SettledSynthesisResearchHold,
        _append_bark_hold,
        _store_state,
        require_bark_sec_host_send,
        require_bark_send,
        require_host_send,
        require_monitor_only_capture,
    )
    from nexus.paper.synthesis_usage_acceptance import SettledSynthesisOutputFailure

    account, attempt = uuid4(), uuid4()
    settings = EngineSettings(
        database_url=migrated_database_url,
        release_revision="a" * 40,
        agent_paper_account_id=account,
    )
    worker = f"agent-paper-loop-{attempt}:manual:{manual_host_scope(settings)}"
    version = MANUAL_HOST_PROTOCOL + "+" + "a" * 40
    factory = session_factory(settings)
    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            session.add(
                WorkerHeartbeat(
                    queue="agent_paper",
                    worker_id=worker,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    started_at=now,
                    seen_at=now,
                )
            )
            source = ResearchOnlyState(
                worker=worker,
                started=now.isoformat(),
                version=version,
                consecutive=0,
                total=0,
                reason="RESEARCH_ONLY_ACTIVE",
                stage="research_only_startup",
                stage_ms=0,
                elapsed_ms=0,
                operation_id=str(attempt),
                recorded_at=now.isoformat(),
                clean_stop="a" * 64,
                source_hold="b" * 64,
                sealed_history="c" * 64,
                notifications_allowed=False,
            )
            await session.flush()
            _append_bark_hold(session, account, attempt, source.sealed_history)
            await _store_state(session, account, source, RESEARCH_SCHEMA, same=False)

        class FaultedWrite:
            def __init__(self, phase):
                self.failure = commit_fault.removeprefix(phase + "_")
                self.first = True

            @asynccontextmanager
            async def begin(self):
                injecting, self.first = self.first, False
                if not injecting and self.failure == "readback_failure":
                    raise OSError("synthetic independent readback failure")
                async with factory.begin() as session:
                    yield session
                    if injecting and self.failure == "rollback":
                        raise OSError("synthetic failure before commit")
                if injecting and self.failure == "lost_ack":
                    raise OSError("synthetic lost acknowledgment after commit")

        observed = now + timedelta(seconds=2)
        expiry = observed + timedelta(seconds=40)
        proof = SettledSynthesisOutputFailure(uuid4(), uuid4(), uuid4(), expiry, "e" * 64, observed)
        with monkeypatch.context() as fault:
            # The formal affected cycle is verified separately. Retain the actual
            # SQL state, locks, heartbeat, audits and send gates in this test.
            proof_reader = AsyncMock(return_value=proof)
            fault.setattr(settled, "inspect_settled_synthesis_output_failure", proof_reader)

            async def verified_time(session, state):
                await settled._verified_host(
                    session,
                    worker=state.worker,
                    started=datetime.fromisoformat(state.started),
                    version=state.version,
                )
                return observed

            fault.setattr(settled, "_verified_at", verified_time)
            if commit_fault == "none":
                async with factory.begin() as sending:
                    await require_host_send(sending, account, native_research=True)
                    with pytest.raises(ValueError, match="HOST_READ_PROBE"):
                        await settled.publish_settled_synthesis_wait(
                            factory,
                            account_id=account,
                            operation_id=attempt,
                            worker=worker,
                            proof=proof,
                        )
                    proof_reader.assert_not_awaited()
            publish = settled.publish_settled_synthesis_wait(
                FaultedWrite("wait"),
                account_id=account,
                operation_id=attempt,
                worker=worker,
                proof=proof,
            )
            if commit_fault == "wait_rollback":
                with pytest.raises(ValueError, match="HOST_READ_PROBE"):
                    await publish
                async with factory.begin() as session:
                    assert await latest_probe_state(session, account) == source
                return
            waiting = await publish
            assert isinstance(waiting, SettledSynthesisResearchHold)
            transport = AsyncMock()
            async with factory.begin() as session:
                assert await latest_probe_state(session, account) == waiting
                for guard in (
                    lambda: require_host_send(session, account, native_research=True),
                    lambda: require_bark_send(session),
                    lambda: require_bark_sec_host_send(
                        session, account, research_operation_id=str(attempt)
                    ),
                ):
                    with pytest.raises(HostSendBlocked):
                        await guard()
                        await transport()
                with pytest.raises(ValueError, match="MANUAL_HOST_NOT_READY"):
                    await require_monitor_only_capture(
                        session, account, worker, expected_probe=waiting
                    )
            transport.assert_not_awaited()
            assert not await settled.release_settled_synthesis_wait(
                factory,
                account_id=account,
                waiting=waiting,
                repo_root=tmp_path,
            )
            with pytest.raises(ValueError, match="HOST_READ_PROBE"):
                await settled.publish_settled_synthesis_wait(
                    factory,
                    account_id=account,
                    operation_id=attempt,
                    worker=worker,
                    proof=proof,
                )
            observed = expiry
            proof_reader.return_value = replace(proof, observed_at=observed, fact_hash="f" * 64)
            with pytest.raises(ValueError, match="HOST_READ_PROBE"):
                await settled.release_settled_synthesis_wait(
                    factory,
                    account_id=account,
                    waiting=waiting,
                    repo_root=tmp_path,
                )
            proof_reader.return_value = replace(proof, observed_at=observed)
            if commit_fault == "none":
                async with factory.begin() as writing_receipt:
                    await append_audit_event(
                        writing_receipt,
                        actor_id="integration-test",
                        action="test.late_audit",
                        schema_version="synthetic_test_v1",
                        payload={},
                        occurred_at=observed,
                    )
                    proof_reader.reset_mock()
                    with pytest.raises(ValueError, match="HOST_READ_PROBE"):
                        await settled.release_settled_synthesis_wait(
                            factory,
                            account_id=account,
                            waiting=waiting,
                            repo_root=tmp_path,
                        )
                    proof_reader.assert_not_awaited()
            release = settled.release_settled_synthesis_wait(
                FaultedWrite("release"),
                account_id=account,
                waiting=waiting,
                repo_root=tmp_path,
            )
            if commit_fault == "release_rollback":
                with pytest.raises(ValueError, match="HOST_READ_PROBE"):
                    await release
                async with factory.begin() as session:
                    assert await latest_probe_state(session, account) == waiting
                    with pytest.raises(HostSendBlocked):
                        await require_host_send(session, account, native_research=True)
                return
            if commit_fault == "release_readback_failure":
                with pytest.raises(OSError, match="synthetic independent readback failure"):
                    await release
            else:
                assert await release
            async with factory.begin() as session:
                continued = await latest_probe_state(session, account)
                assert type(continued) is ResearchOnlyState
                assert continued.operation_id == str(attempt)
                assert continued.sealed_history == waiting.sealed_history
                assert continued.total == waiting.total + 1 and not continued.consecutive
                await require_host_send(session, account, native_research=True)
                await require_bark_sec_host_send(
                    session, account, research_operation_id=str(attempt)
                )
                with pytest.raises(HostSendBlocked):
                    await require_bark_send(session)

    finally:
        await factory.kw["bind"].dispose()
