"""Durable manual-failure hold: commit uncertainty and final-send isolation."""

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from nexus.agents.responses_request import send_response_stage
from nexus.monitoring.durable_sec_permission import SecRequestFence
from nexus.ops.agent_paper_loop import heartbeat_agent_paper_loop
from nexus.paper import manual_unknown_hold as hold
from nexus.paper.host_probe_state import (
    RESEARCH_SCHEMA,
    ResearchOnlyState,
    _append_bark_hold,
    _store_state,
    latest_probe_state,
    publish_probe_state,
    require_bark_sec_host_send,
    require_bark_send,
    require_host_admitting,
    require_host_send,
    require_monitor_only_capture,
)
from nexus.paper.manual_entry import MANUAL_HOST_PROTOCOL, manual_host_scope
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.runtime import WorkerHeartbeat
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from pydantic import SecretStr
from sqlalchemy import func, select


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["none", "lost_ack", "rollback", "readback_failure", "bad_proof"])
async def test_manual_hold_commit_facts_control_continuation(
    migrated_database_url, monkeypatch, tmp_path, fault
):
    account, operation, request = uuid4(), uuid4(), uuid4()
    settings = EngineSettings(
        database_url=migrated_database_url,
        release_revision="a" * 40,
        agent_paper_account_id=account,
        agent_paper_formal_model_config_id=uuid4(),
        agent_paper_candidate_batch_id=uuid4(),
        agent_paper_cycle_enabled=True,
        agent_paper_manual_enabled=True,
        agent_runtime_mode="responses",
        agent_daily_budget_usd=13,
        openai_api_key=SecretStr("sk-proj-" + "synthetic-only" * 5),
        openai_extraction_model="gpt-6.1-sol",
        openai_reasoning_model="gpt-6.1-sol",
    )
    base_worker = f"agent-paper-loop-{operation}"
    worker = f"{base_worker}:manual:{manual_host_scope(settings)}"
    factory = session_factory(settings)
    try:
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            source = ResearchOnlyState(
                worker=worker,
                started=now.isoformat(),
                version=MANUAL_HOST_PROTOCOL + "+" + "a" * 40,
                consecutive=0,
                total=0,
                reason="RESEARCH_ONLY_ACTIVE",
                stage="research_only_startup",
                stage_ms=0,
                elapsed_ms=0,
                operation_id=str(operation),
                recorded_at=now.isoformat(),
                clean_stop="a" * 64,
                source_hold="b" * 64,
                sealed_history="c" * 64,
                notifications_allowed=False,
            )
            session.add(
                WorkerHeartbeat(
                    queue="agent_paper",
                    worker_id=worker,
                    process_version=source.version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    started_at=now,
                    seen_at=now,
                )
            )
            await session.flush()
            _append_bark_hold(session, account, operation, source.sealed_history)
            await _store_state(session, account, source, RESEARCH_SCHEMA, same=False)
        # Exact full native proof is independently tested using the saved actual request.
        proof = AsyncMock(return_value="d" * 64)
        if fault == "bad_proof":
            proof.side_effect = ValueError("STAGED_TERMINAL_PROOF_INVALID")
        monkeypatch.setattr(hold, "closed_manual_proof", proof)
        monkeypatch.setattr(SecRequestFence, "_validate", AsyncMock(return_value=True))

        class WriteFault:
            first = True

            def __call__(self):
                return factory()

            @asynccontextmanager
            async def begin(self):
                first, self.first = self.first, False
                if not first and fault == "readback_failure":
                    raise OSError("isolated readback unavailable")
                async with factory.begin() as session:
                    yield session
                    if first and fault == "rollback":
                        raise OSError("isolated precommit failure")
                if first and fault == "lost_ack":
                    raise OSError("isolated commit acknowledgment lost")

        if fault == "none":
            sending = SecRequestFence(factory, None, account_id=account, native_research=True)
            await sending.acquire(httpx.Request("POST", "http://127.0.0.1/responses"))
            try:
                with pytest.raises(TimeoutError):
                    await hold.publish_manual_unknown_hold(
                        factory,
                        account_id=account,
                        request_id=request,
                        operation_id=operation,
                        worker=worker,
                        repo_root=tmp_path,
                    )
                async with factory.begin() as reader:
                    assert await latest_probe_state(reader, account) == source
            finally:
                await sending.release()
        call = hold.publish_manual_unknown_hold(
            WriteFault(),
            account_id=account,
            request_id=request,
            operation_id=operation,
            worker=worker,
            repo_root=tmp_path,
        )
        if fault in {"rollback", "readback_failure", "bad_proof"}:
            with pytest.raises((ValueError, OSError)):
                await call
        else:
            expected = await call
            transports = []

            async def transport(request):
                transports.append(request)
                raise AssertionError("held research reached HTTP transport")

            import asyncio

            async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
                deadline = asyncio.get_running_loop().time()
                result = await send_response_stage(
                    client,
                    httpx.Request("POST", "http://127.0.0.1/responses"),
                    work_deadline=deadline + 5,
                    cleanup_deadline=deadline + 10,
                    request_fence=SecRequestFence(
                        factory, None, account_id=account, native_research=True
                    ),
                )
                assert result.error is not None
                assert transports == []
            seen = []
            for _ in range(3):
                async with factory.begin() as session:
                    current = await session.scalar(select(func.clock_timestamp()))
                await heartbeat_agent_paper_loop(
                    settings,
                    account_id=account,
                    worker_id=base_worker,
                    started_at=now,
                    seen_at=current,
                    expected_hold=expected,
                )
                async with factory.begin() as session:
                    await require_monitor_only_capture(
                        session, account, worker, expected_probe=expected
                    )
                    assert await latest_probe_state(session, account) == expected
                    from nexus.workbench.read_service import WorkbenchReadService

                    loop, compatibility = await WorkbenchReadService(
                        session, current, expected_release_revision="a" * 40
                    )._loop_status(account)
                    assert loop.status == "degraded"
                    assert loop.reason_code == "RESEARCH_SETTLEMENT_HOLD"
                    assert compatibility.status == "compatible"
                    seen.append(
                        await session.scalar(
                            select(WorkerHeartbeat.seen_at).where(
                                WorkerHeartbeat.worker_id == worker
                            )
                        )
                    )
                    # Already-claimed work must still pass these final send boundaries.
                    sends = []
                    for gate in (
                        lambda: require_host_send(session, account, native_research=True),
                        lambda: require_bark_send(session),
                        lambda: require_bark_sec_host_send(
                            session, account, research_operation_id=str(operation)
                        ),
                    ):
                        with pytest.raises(ValueError):
                            await gate()
                            sends.append("external_submit")
                    assert sends == []
                    with pytest.raises(ValueError):
                        await require_host_admitting(session, account)
                    with pytest.raises(ValueError):
                        await publish_probe_state(
                            session,
                            account_id=account,
                            worker=worker,
                            started=now,
                            version=source.version,
                            deadline=None,
                        )
            assert seen[0] < seen[1] < seen[2]
            proof.return_value = "e" * 64
            async with factory.begin() as session:
                with pytest.raises(ValueError):
                    await require_monitor_only_capture(
                        session, account, worker, expected_probe=expected
                    )
                with pytest.raises(ValueError):
                    await require_host_send(session, account, native_research=True)
            proof.return_value = "d" * 64
        async with factory.begin() as session:
            persisted = await latest_probe_state(session, account)
            assert bool(persisted.consecutive) == (fault not in {"rollback", "bad_proof"})
            if fault == "readback_failure":
                with pytest.raises(ValueError):
                    await require_host_send(session, account, native_research=True)
    finally:
        await factory.kw["bind"].dispose()
