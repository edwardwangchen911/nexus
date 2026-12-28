"""Same-host scheduling happens before DB transactions; it grants no send authority."""

import asyncio
from importlib import import_module
from uuid import UUID

import pytest
from nexus.settings import EngineSettings


def settings(*, account=1, database="one"):
    return EngineSettings.for_test().model_copy(
        update={
            "database_url": f"postgresql+asyncpg://fixture:fixture@127.0.0.1:5432/{database}",
            "agent_paper_account_id": UUID(int=account),
        }
    )


@pytest.mark.asyncio
async def test_waiter_cancellation_does_not_release_active_account_turn():
    turn = import_module("nexus.paper.account_transaction_turn").account_transaction_turn
    entered = asyncio.Event()
    release = asyncio.Event()
    order = []

    async def owner():
        async with turn(settings()):
            order.append("scan")
            entered.set()
            await release.wait()
            order.append("scan_closed")

    async def grant(name):
        async with turn(settings()):
            order.append(name)

    task = asyncio.create_task(owner())
    await entered.wait()
    canceled = asyncio.create_task(grant("canceled"))
    await asyncio.sleep(0)
    canceled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await canceled
    successor = asyncio.create_task(grant("grant"))
    await asyncio.sleep(0)
    assert order == ["scan"]
    release.set()
    await asyncio.gather(task, successor)
    assert order == ["scan", "scan_closed", "grant"]


@pytest.mark.asyncio
async def test_accounts_and_databases_do_not_exclude_each_other():
    turn = import_module("nexus.paper.account_transaction_turn").account_transaction_turn
    async with turn(settings()):
        for other in (settings(account=2), settings(database="two")):
            async with turn(other):
                pass


@pytest.mark.asyncio
async def test_failure_releases_turn_for_original_next_operation():
    turn = import_module("nexus.paper.account_transaction_turn").account_transaction_turn
    with pytest.raises(RuntimeError, match="original failure"):
        async with turn(settings()):
            raise RuntimeError("original failure")
    async with turn(settings()):
        pass


@pytest.mark.asyncio
async def test_stopped_origin_is_rechecked_after_wait_without_opening_database():
    from types import SimpleNamespace

    from nexus.agents.research_stages.protocol import ProtocolRejected, StagedProtocol

    turn = import_module("nexus.paper.account_transaction_turn").account_transaction_turn

    def no_database():
        raise AssertionError("stopped origin must not open a DB session")

    protocol = StagedProtocol(no_database, native_settings=settings())
    claim = SimpleNamespace(job_id=UUID(int=7))
    protocol.claims[claim.job_id] = claim
    async with turn(settings()):
        task = asyncio.create_task(
            protocol.authorize(
                claim,
                stage=2,
                now=__import__("datetime").datetime.now(__import__("datetime").UTC),
                wire=b"x",
            )
        )
        await asyncio.sleep(0)
        protocol.local_stopped = True
    with pytest.raises(ProtocolRejected, match="ORIGIN_STOPPED_OR_UNAVAILABLE"):
        await task


@pytest.mark.asyncio
async def test_explicit_request_owner_shares_monitor_turn_without_configured_owner():
    turn = import_module("nexus.paper.account_transaction_turn").account_transaction_turn
    from types import SimpleNamespace

    entered = asyncio.Event()
    request_settings = SimpleNamespace(database_url=settings().database_url)

    async def root():
        async with turn(request_settings, account_id=UUID(int=1)):
            entered.set()

    async with turn(settings()):
        task = asyncio.create_task(root())
        await asyncio.sleep(0)
        assert not entered.is_set()
    await task
    assert entered.is_set()


@pytest.mark.asyncio
async def test_nested_turn_is_owned_by_exact_task_and_child_still_waits():
    turn = import_module("nexus.paper.account_transaction_turn").account_transaction_turn
    entered = asyncio.Event()

    async def child():
        async with turn(settings()):
            entered.set()

    async with turn(settings()):
        async with turn(settings()):
            task = asyncio.create_task(child())
            await asyncio.sleep(0)
            assert not entered.is_set()
        await asyncio.sleep(0)
        assert not entered.is_set()
    await task
    assert entered.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stage,outcome",
    [(stage, mode) for stage in (1, 2, 3) for mode in ("open", "stop")] + [(1, "install_failed")],
)
async def test_sdk_authorization_queues_before_transaction_and_rechecks_origin(
    monkeypatch, stage, outcome
):
    from contextlib import asynccontextmanager
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from nexus.agents.research_stages import protocol as stages
    from nexus.paper.account_transaction_turn import account_transaction_turn

    now = datetime.now(UTC)
    claim = SimpleNamespace(job_id=UUID(int=7), payload={"run_id": str(UUID(int=8))})
    job = SimpleNamespace(id=claim.job_id, payload=claim.payload)
    lease = SimpleNamespace(expires_at=now + timedelta(seconds=330))
    monkeypatch.setattr(stages, "_lock_active_claim", AsyncMock(return_value=(job, lease, None)))

    @asynccontextmanager
    async def install_session():
        yield SimpleNamespace(
            info={"engine_settings": settings()},
            scalar=AsyncMock(return_value=True),
            execute=AsyncMock(),
        )
        if outcome == "install_failed":
            raise RuntimeError("install commit failed")

    class TransactionOpened(Exception):
        pass

    factory = Mock(side_effect=TransactionOpened)
    factory.begin = install_session
    protocol = stages.StagedProtocol(factory, sdk_astra=True)
    install = protocol.install(
        scope_id=UUID(int=9),
        claims=(claim,),
        now=now,
        work_deadline=now + timedelta(seconds=295),
        cleanup_deadline=now + timedelta(seconds=302),
    )
    if outcome == "install_failed":
        with pytest.raises(RuntimeError, match="install commit failed"):
            await install
        assert not protocol.claims
        with pytest.raises(stages.ProtocolRejected, match="ORIGIN_STOPPED_OR_UNAVAILABLE"):
            await protocol.authorize(claim, stage=stage, now=now, wire=b"x")
        factory.assert_not_called()
        return
    await install
    stop = outcome == "stop"
    assert protocol.native_settings is None
    async with account_transaction_turn(settings()):
        task = asyncio.create_task(protocol.authorize(claim, stage=stage, now=now, wire=b"x"))
        await asyncio.sleep(0)
        queued = not task.done() and not factory.called
        if stop:
            protocol.local_stopped = True
    with pytest.raises(stages.ProtocolRejected if stop else TransactionOpened) as error:
        await task
    assert queued
    if stop:
        assert str(error.value) == "ORIGIN_STOPPED_OR_UNAVAILABLE"
        factory.assert_not_called()
    else:
        factory.assert_called_once()


@pytest.fixture
def bridge():
    turns = import_module("nexus.paper.account_transaction_turn")
    try:
        yield turns
    finally:
        turns.set_disclosure_publisher(None)
        turns.set_remote_disclosure(False)


@pytest.mark.asyncio
async def test_publisher_reports_only_claimed_interval_edges(bridge):
    events = []
    cfg = settings()
    bridge.set_disclosure_publisher(events.append)
    bridge.begin_disclosure_scan(cfg)()
    assert events == []
    finish_scan = bridge.begin_disclosure_scan(cfg)
    try:
        first = bridge.begin_disclosure_receipt(cfg)
        assert events == [True]
        first()
        first()
        for _ in range(2):
            bridge.begin_disclosure_receipt(cfg)()
        assert events == [True]
    finally:
        finish_scan()
    finish_scan()
    assert events == [True, False]
    first = bridge.begin_disclosure_receipt(cfg)
    second = bridge.begin_disclosure_receipt(cfg)
    first()
    assert events == [True, False, True]
    second()
    assert events == [True, False, True, False]


@pytest.mark.asyncio
async def test_replacement_publisher_synchronizes_a_claim_without_a_false_release(bridge):
    first, second = [], []
    claim = bridge.begin_disclosure_receipt(settings())
    callback = first.append
    bridge.set_disclosure_publisher(callback)
    bridge.set_disclosure_publisher(callback)
    assert first == [True]
    bridge.set_disclosure_publisher(None)
    bridge.set_disclosure_publisher(second.append)
    assert second == [True]
    claim()
    assert first == [True]
    assert second == [True, False]


@pytest.mark.asyncio
async def test_remote_disclosure_rechecks_without_holding_a_turn_or_connection(bridge):
    from contextlib import asynccontextmanager

    order = []
    cfg = settings()

    @asynccontextmanager
    async def transaction():
        order.append("opened")
        yield

    async def trigger():
        async with (
            bridge.account_transaction_turn(cfg, after_disclosure=True),
            transaction(),
        ):
            order.append("trigger")

    async with asyncio.timeout(2):
        async with bridge.account_transaction_turn(cfg):
            task = asyncio.create_task(trigger())
            await asyncio.sleep(0)
            # A claim can arrive while the trigger is queued for its own account turn.
            bridge.set_remote_disclosure(True)
            bridge.set_remote_disclosure(True)
        await asyncio.sleep(0)
        assert order == []
        with pytest.raises(ValueError, match="INVALID_DISCLOSURE_SIGNAL"):
            bridge.set_remote_disclosure(0)
        async with bridge.account_transaction_turn(cfg):
            order.append("heartbeat")
        bridge.set_remote_disclosure(False)
        bridge.set_remote_disclosure(True)
        await asyncio.sleep(0)
        assert order == ["heartbeat"]
        # An overlapping local receipt must also clear before the transaction opens.
        release = bridge.begin_disclosure_receipt(cfg)
        bridge.set_remote_disclosure(False)
        bridge.set_remote_disclosure(False)
        await asyncio.sleep(0)
        assert order == ["heartbeat"]
        release()
        await task
    assert order == ["heartbeat", "opened", "trigger"]


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout", [False, True])
async def test_remote_waiter_honors_cancellation_without_releasing_the_next_waiter(bridge, timeout):
    cfg = settings()
    bridge.set_remote_disclosure(True)
    opened = []

    async def trigger(name):
        async with bridge.account_transaction_turn(cfg, after_disclosure=True):
            opened.append(name)

    async with asyncio.timeout(2):
        if timeout:
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0):
                    await trigger("timed out")
        else:
            canceled = asyncio.create_task(trigger("canceled"))
            await asyncio.sleep(0)
            canceled.cancel()
            with pytest.raises(asyncio.CancelledError):
                await canceled
        second = asyncio.create_task(trigger("second"))
        await asyncio.sleep(0)
        assert not opened
        bridge.set_remote_disclosure(False)
        await second
    assert opened == ["second"]


@pytest.mark.asyncio
@pytest.mark.parametrize("blocked_on", ["remote", "local", "turn", "idle"])
async def test_link_loss_rejects_pending_and_later_triggers_without_unlocking_other_roles(
    bridge, blocked_on
):
    cfg = settings()
    entered = []

    async def trigger(config):
        async with bridge.account_transaction_turn(config, after_disclosure=True):
            entered.append("transaction")

    async with asyncio.timeout(2):
        receipt = bridge.begin_disclosure_receipt(cfg) if blocked_on == "local" else None
        if blocked_on == "remote":
            bridge.set_remote_disclosure(True)
        if blocked_on == "turn":
            async with bridge.account_transaction_turn(cfg):
                pending = asyncio.create_task(trigger(cfg))
                await asyncio.sleep(0)
                bridge.revoke_remote_disclosure()
        elif blocked_on != "idle":
            pending = asyncio.create_task(trigger(cfg))
            await asyncio.sleep(0)
        bridge.revoke_remote_disclosure()
        # Neither an old release nor a subsequent busy signal can reauthorize the link.
        bridge.set_remote_disclosure(False)
        bridge.set_remote_disclosure(True)
        bridge.set_remote_disclosure(False)
        if blocked_on != "idle":
            with pytest.raises(ValueError, match="RESEARCH_PROCESS_UNAVAILABLE"):
                await pending
        if receipt:
            receipt()
        async with bridge.account_transaction_turn(cfg):
            entered.append("heartbeat")
            with pytest.raises(ValueError, match="RESEARCH_PROCESS_UNAVAILABLE"):
                await trigger(cfg)
        for config in (cfg, None):
            with pytest.raises(ValueError, match="RESEARCH_PROCESS_UNAVAILABLE"):
                await trigger(config)
        assert entered == ["heartbeat"]


@pytest.mark.asyncio
async def test_single_process_loop_has_no_revocation_from_another_host(bridge):
    async with asyncio.timeout(2):
        async with bridge.account_transaction_turn(settings(), after_disclosure=True):
            pass
