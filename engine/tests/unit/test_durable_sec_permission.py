from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.monitoring import durable_sec_permission as permission


@pytest.fixture
def session(monkeypatch):
    from nexus.agents.research_stages import routes

    # These transport trace cases do not exercise native stage owner resolution.
    monkeypatch.setattr(routes, "stage_send_account", AsyncMock(return_value=None))
    return SimpleNamespace(
        scalar=AsyncMock(return_value=None),
        execute=AsyncMock(return_value=SimpleNamespace(one_or_none=lambda: None)),
        begin=AsyncMock(),
        rollback=AsyncMock(),
        close=AsyncMock(),
    )


@pytest.mark.asyncio
async def test_send_fence_releases_on_real_headers_before_response_verification(
    monkeypatch, session
):
    monkeypatch.setattr(permission, "require_new_send", AsyncMock(return_value=True))
    fence = permission.SecRequestFence(lambda: session, UUID(int=1))
    request = SimpleNamespace(extensions={})
    await fence.acquire(request)
    session.rollback.assert_not_awaited()
    await request.extensions["trace"]("http11.send_request_headers.complete", {})
    session.rollback.assert_awaited_once()
    session.close.assert_awaited_once()
    await fence.release()
    session.rollback.assert_awaited_once()


@pytest.mark.asyncio
async def test_refused_permission_cleans_up_before_any_headers(monkeypatch, session):
    monkeypatch.setattr(
        permission,
        "require_new_send",
        AsyncMock(side_effect=ValueError("SEC_RESEARCH_PERMISSION_INVALID")),
    )
    request = SimpleNamespace(extensions={})
    with pytest.raises(ValueError, match="PERMISSION_INVALID"):
        await permission.SecRequestFence(lambda: session, UUID(int=1)).acquire(request)
    assert request.extensions == {}
    session.rollback.assert_awaited_once()
    session.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_no_durable_batch_never_holds_request_transaction(monkeypatch, session):
    monkeypatch.setattr(permission, "require_new_send", AsyncMock(return_value=False))
    request = SimpleNamespace(extensions={})
    await permission.SecRequestFence(lambda: session, UUID(int=1)).acquire(request)
    assert request.extensions == {}
    session.rollback.assert_awaited_once()


@pytest.mark.asyncio
async def test_legacy_sec_dependency_is_not_skipped_by_new_routing_probe(monkeypatch):
    monkeypatch.setattr(permission, "durable_batch", AsyncMock(return_value=None))
    monkeypatch.setattr(
        permission, "has_sec_dependencies", AsyncMock(return_value=True), raising=False
    )
    monkeypatch.setattr(permission, "verify_send_inputs", AsyncMock(), raising=False)
    session = SimpleNamespace(execute=AsyncMock())
    assert await permission.require_new_send(session, UUID(int=1)) is True
    session.execute.assert_awaited_once()


@pytest.mark.asyncio
async def test_current_capture_raw_custody_is_required_after_sql_gate(monkeypatch):
    monkeypatch.setattr(permission, "has_sec_dependencies", AsyncMock(return_value=True))
    raw = AsyncMock(side_effect=ValueError("SEC_RESEARCH_PERMISSION_INVALID"))
    monkeypatch.setattr(permission, "verify_send_inputs", raw, raising=False)
    session = SimpleNamespace(execute=AsyncMock())
    with pytest.raises(ValueError, match="SEC_RESEARCH_PERMISSION_INVALID"):
        await permission.require_new_send(session, UUID(int=1))
    raw.assert_awaited_once_with(session, UUID(int=1))


@pytest.mark.asyncio
async def test_headers_start_rechecks_permission_after_pool_or_tls_wait(monkeypatch, session):
    gate = AsyncMock(side_effect=[True, ValueError("SEC_RESEARCH_PERMISSION_INVALID")])
    monkeypatch.setattr(permission, "require_new_send", gate)
    fence = permission.SecRequestFence(lambda: session, UUID(int=1))
    request = SimpleNamespace(extensions={})
    await fence.acquire(request)
    with pytest.raises(ValueError, match="PERMISSION_INVALID"):
        await request.extensions["trace"]("http11.send_request_headers.started", {})
    await fence.release()
    assert gate.await_count == 2


@pytest.mark.asyncio
async def test_expired_work_cannot_start_headers(monkeypatch, session):
    from asyncio import get_running_loop

    monkeypatch.setattr(permission, "require_new_send", AsyncMock(return_value=True))
    fence = permission.SecRequestFence(lambda: session, UUID(int=1))
    request = SimpleNamespace(extensions={})
    await fence.acquire(request)
    fence.work_deadline = get_running_loop().time() - 1
    with pytest.raises(TimeoutError):
        await request.extensions["trace"]("http2.send_request_headers.started", {})
    await fence.release()


@pytest.mark.asyncio
async def test_transport_cannot_start_second_headers_after_fence_release(monkeypatch, session):
    monkeypatch.setattr(permission, "require_new_send", AsyncMock(return_value=True))
    fence = permission.SecRequestFence(lambda: session, UUID(int=1))
    request = SimpleNamespace(extensions={})
    await fence.acquire(request)
    await request.extensions["trace"]("http11.send_request_headers.complete", {})
    with pytest.raises(ValueError, match="PERMISSION_INVALID"):
        await request.extensions["trace"]("http11.send_request_headers.started", {})


@pytest.mark.asyncio
async def test_prior_trace_callback_cannot_cross_final_work_deadline(monkeypatch, session):
    from asyncio import get_running_loop

    gate = AsyncMock(return_value=True)
    monkeypatch.setattr(permission, "require_new_send", gate)
    fence = permission.SecRequestFence(lambda: session, UUID(int=1))

    async def original(name, info):
        if name.endswith("send_request_headers.started"):
            fence.work_deadline = get_running_loop().time() - 1

    request = SimpleNamespace(extensions={"trace": original})
    await fence.acquire(request)
    with pytest.raises(TimeoutError, match="RESPONSES_WORK_DEADLINE"):
        await request.extensions["trace"]("http11.send_request_headers.started", {})
    assert gate.await_count == 1
    await fence.release()


@pytest.mark.asyncio
async def test_native_request_rejects_stopped_scope_after_wait(session):
    session.execute.return_value = SimpleNamespace(one_or_none=lambda: (UUID(int=2), True))
    request = SimpleNamespace(extensions={})
    fence = permission.SecRequestFence(lambda: session, UUID(int=1), native_research=True)
    with pytest.raises(ValueError, match="PLATFORM_NATIVE_ROUTE_INVALID"):
        await fence.acquire(request)
    assert request.extensions == {}
    session.rollback.assert_awaited_once()
    session.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_native_request_checks_research_permission_again_at_headers(monkeypatch, session):
    from nexus.agents.research_stages import routes
    from nexus.paper import host_probe_state

    account = UUID(int=2)
    acquire = AsyncMock()
    headers = AsyncMock(side_effect=host_probe_state.HostSendBlocked("MANUAL_HOST_NOT_READY"))
    monkeypatch.setattr(permission, "require_new_send", AsyncMock(return_value=True))
    monkeypatch.setattr(routes, "stage_send_account", AsyncMock(return_value=account))
    monkeypatch.setattr(host_probe_state, "require_host_send", acquire)
    monkeypatch.setattr(host_probe_state, "check_host_send_state", headers)
    fence = permission.SecRequestFence(lambda: session, UUID(int=1), native_research=True)
    request = SimpleNamespace(extensions={})
    await fence.acquire(request)
    acquire.assert_awaited_once_with(session, account, native_research=True)
    with pytest.raises(host_probe_state.HostSendBlocked):
        await request.extensions["trace"]("http11.send_request_headers.started", {})
    headers.assert_awaited_once_with(session, account, native_research=True)
    await fence.release()


@pytest.mark.asyncio
async def test_native_headers_reject_invalidated_v5_acceptance(monkeypatch, session):
    from datetime import UTC, datetime

    from nexus.monitoring import original_occupancy
    from nexus.paper import (
        host_probe_state,
        independent_unknown_acceptance,
        synthesis_prepared_disposition,
    )

    session.scalar.return_value = datetime.now(UTC)
    monkeypatch.setattr(host_probe_state, "_host_send_fence", AsyncMock())
    monkeypatch.setattr(host_probe_state, "latest_probe_state", AsyncMock(return_value=None))
    monkeypatch.setattr(
        synthesis_prepared_disposition, "require_prepared_dispositions_for_send", AsyncMock()
    )
    history = AsyncMock(side_effect=[None, ValueError("INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED")])
    monkeypatch.setattr(
        independent_unknown_acceptance, "require_shared_single_sol_send_history", history
    )
    monkeypatch.setattr(
        original_occupancy, "require_for_account_send", AsyncMock(return_value=True)
    )
    fence = permission.SecRequestFence(
        lambda: session, None, account_id=UUID(int=2), native_research=True
    )
    request = SimpleNamespace(extensions={})
    await fence.acquire(request)
    with pytest.raises(host_probe_state.HostSendBlocked):
        await request.extensions["trace"]("http2.send_request_headers.started", {})
    assert history.await_count == 2
    await fence.release()


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["complete", "failed", "cancel"])
async def test_formal_turn_queues_before_db_and_releases_at_send_headers(monkeypatch, session, end):
    import asyncio

    from nexus.paper.account_transaction_turn import account_transaction_turn

    cfg = SimpleNamespace(
        database_url="postgresql://localhost/check", agent_paper_account_id=UUID(int=7)
    )
    monkeypatch.setattr(permission, "require_new_send", AsyncMock(return_value=True))
    request = SimpleNamespace(extensions={})
    fence = permission.SecRequestFence(lambda: session, UUID(int=1), turn_settings=cfg)
    ready, finish = asyncio.Event(), asyncio.Event()

    async def sender():
        await fence.acquire(request)
        try:
            ready.set()
            await finish.wait()
            await request.extensions["trace"](f"http11.send_request_headers.{end}", {})
            session.close.assert_awaited_once()
        finally:
            await fence.release()

    async def other():
        async with account_transaction_turn(cfg):
            session.close.assert_awaited_once()

    async with asyncio.timeout(3):
        async with account_transaction_turn(cfg):
            task = asyncio.create_task(sender())
            await asyncio.sleep(0)
            session.begin.assert_not_awaited()
        await ready.wait()
        peer = asyncio.create_task(other())
        await asyncio.sleep(0)
        assert not peer.done()
        if end == "cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            finish.set()
            await task
        await peer
