"""A formal stage waits for a receipt without granting or replaying a send."""

import asyncio
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest
from nexus.agents.research_dispatch import ResearchDispatch, dispatch_member
from nexus.agents.research_stages import protocol as stages
from nexus.monitoring import formal_sec_refresh as refresh
from nexus.paper.account_transaction_turn import account_transaction_turn, owns_account_turn
from nexus.settings import EngineSettings

AT = datetime(2026, 12, 30, 15, 7, 19, 787000, tzinfo=UTC)
ACCOUNT, INSTRUMENT, RUN, JOB, CYCLE = (UUID(int=n) for n in range(1, 6))
INDEX = refresh.ExpiredIndex(ACCOUNT, INSTRUMENT, AT)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "outcome",
    (
        "ready",
        "sdk",
        "no_dependency",
        "increment",
        "independent",
        "failed",
        "stopped",
        "sibling_stopped",
        "cancelled",
        "stage_expired",
        "work_expired",
        "gate_rejected",
    ),
)
async def test_receipt_only_wakes_original_authorization(monkeypatch, outcome):
    settings = EngineSettings.for_test().model_copy(
        update={
            "agent_paper_account_id": ACCOUNT,
            "database_url": "postgresql+asyncpg://fixture:fixture@127.0.0.1:5432/isolated",
        }
    )
    claim = SimpleNamespace(job_id=JOB, payload={"run_id": str(RUN)})
    lease = SimpleNamespace(expires_at=AT + timedelta(seconds=330))
    job = SimpleNamespace(id=JOB, payload=claim.payload)
    monkeypatch.setattr(stages, "_lock_active_claim", AsyncMock(return_value=(job, lease, None)))
    db_active = False

    @asynccontextmanager
    async def transaction():
        nonlocal db_active
        assert not db_active
        db_active = True
        try:
            yield SimpleNamespace(
                info={"engine_settings": settings},
                scalar=AsyncMock(return_value=True),
                execute=AsyncMock(),
            )
        finally:
            db_active = False

    now = AT
    sdk = outcome == "sdk"
    protocol = stages.StagedProtocol(
        SimpleNamespace(begin=transaction),
        clock=lambda: now,
        sdk_astra=sdk,
        native_settings=None if sdk else settings,
    )
    await protocol.install(
        scope_id=CYCLE,
        claims=(claim,),
        now=AT,
        work_deadline=AT + timedelta(seconds=135),
        cleanup_deadline=AT + timedelta(seconds=142),
        increment=outcome == "increment",
        independent=outcome == "independent",
    )
    stage_deadline = AT + timedelta(seconds=180 if outcome == "work_expired" else 30)
    pending, result = asyncio.Event(), asyncio.Event()

    async def receive(factory, index, *, remaining):
        assert index == INDEX and not db_active
        assert not owns_account_turn(settings, asyncio.current_task())
        assert remaining() == (135 if outcome == "work_expired" else 30)
        pending.set()
        await result.wait()
        return outcome != "failed"

    async def gate(*args, **kwargs):
        assert owns_account_turn(settings, asyncio.current_task())
        assert kwargs["wire"] == b"original" and kwargs["not_after"] == stage_deadline
        if outcome == "gate_rejected":
            raise stages.ProtocolRejected("SEC_RESEARCH_PERMISSION_INVALID")
        return stages.Ticket(RUN, 1, claim)

    probe = AsyncMock(return_value=None if outcome == "no_dependency" else INDEX)
    wait = AsyncMock(side_effect=receive)
    authorize = AsyncMock(side_effect=gate)
    monkeypatch.setattr(refresh, "expired_formal_index", probe)
    monkeypatch.setattr(refresh, "wait_for_refresh", wait)
    monkeypatch.setattr(protocol, "_authorize", authorize)
    sibling = UUID(int=6)
    dispatch = ResearchDispatch(
        CYCLE, Mock(members=[Mock(run_id=RUN), Mock(run_id=sibling)]), formal=True
    )
    if outcome == "sibling_stopped":
        dispatch.start(RUN)
        dispatch.start(sibling)
    with dispatch_member(dispatch, RUN) if outcome == "sibling_stopped" else nullcontext():
        task = asyncio.create_task(
            protocol.authorize(claim, stage=1, now=AT, wire=b"original", not_after=stage_deadline)
        )
    if outcome in ("no_dependency", "increment", "independent"):
        assert (await task).run_id == RUN
        assert probe.await_count == int(outcome == "no_dependency")
        wait.assert_not_awaited()
        return
    await asyncio.wait_for(pending.wait(), 2)
    async with account_transaction_turn(settings):
        authorize.assert_not_awaited()
        if outcome == "cancelled":
            task.cancel()
        if outcome == "stopped":
            protocol.local_stopped = True
        if outcome == "sibling_stopped":
            dispatch.stop(sibling)
        now += timedelta(seconds={"stage_expired": 30, "work_expired": 135}.get(outcome, 8))
        result.set()
        await asyncio.sleep(0)
        authorize.assert_not_awaited()
    if outcome == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            await task
    elif outcome in ("ready", "sdk"):
        assert (await task).run_id == RUN
    elif outcome == "sibling_stopped":
        with pytest.raises(stages.ProtocolRejected, match="STOPPED_OR_DEADLINE"):
            await task
        assert dispatch.first_failure_run == sibling
    else:
        with pytest.raises(stages.ProtocolRejected):
            await task
    wait.assert_awaited_once()
    assert authorize.await_count == int(outcome in ("ready", "sdk", "gate_rejected"))


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["refreshed", "failed", "unknown"])
async def test_poll_waits_through_another_issuers_claim_without_holding_resources(
    monkeypatch, status
):
    reads, sleeping = [], []

    @asynccontextmanager
    async def transaction():
        def execute(statement, params):
            assert statement is refresh._RECEIPT
            assert params["scheduled"] == AT.replace(minute=5, second=0, microsecond=0).isoformat()
            assert params["account"] == str(ACCOUNT)
            assert params["instrument"] == str(INSTRUMENT)
            reads.append(params["after"])
            return Mock(one=lambda: (AT, 42, None) if len(reads) == 1 else (AT, 45, status))

        sleeping.append(False)
        try:
            yield SimpleNamespace(execute=AsyncMock(side_effect=execute))
        finally:
            sleeping[-1] = True

    async def sleep(_):
        assert sleeping == [True]

    monkeypatch.setattr(refresh, "asyncio", SimpleNamespace(timeout=asyncio.timeout, sleep=sleep))
    assert await refresh.wait_for_refresh(
        SimpleNamespace(begin=transaction), INDEX, remaining=lambda: 135
    ) == (status == "refreshed")
    assert reads == [0, 42] and sleeping == [True, True]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    ["stale", "boundary", "observation", "foreign_account", "invalid_original", "changed_entry"],
)
async def test_only_intact_expired_latest_original_can_yield(monkeypatch, case):
    snapshot = UUID(int=7)
    account = UUID(int=8) if case == "foreign_account" else ACCOUNT
    scope = SimpleNamespace(
        account_id=account, instrument_id=INSTRUMENT, observation_only=case == "observation"
    )
    received = AT - timedelta(seconds=300 if case == "boundary" else 387.368)
    row = SimpleNamespace(source=refresh.SOURCE, observed_at=received)
    captured = SimpleNamespace(index=SimpleNamespace(received_at=received))
    session = SimpleNamespace(
        execute=AsyncMock(return_value=(scope,)),
        scalar=AsyncMock(side_effect=(AT, snapshot)),
        get=AsyncMock(return_value=row),
    )
    read = AsyncMock(return_value=(row, captured))
    verify = Mock()
    if case == "invalid_original":
        read.side_effect = ValueError("SEC_INDEX_CAPTURE_INVALID")
    if case == "changed_entry":
        verify.side_effect = ValueError("SEC_RESEARCH_PERMISSION_INVALID")
    monkeypatch.setattr(refresh, "has_sec_dependencies", AsyncMock(return_value=True))
    monkeypatch.setattr(refresh, "read_durable_index_capture", read)
    monkeypatch.setattr(refresh, "configured_exhibit_store", Mock(return_value="test"))
    monkeypatch.setattr(refresh, "verify_event_evidence", verify)
    result = await refresh.expired_formal_index(session, run_id=RUN, account_id=ACCOUNT)
    assert result == (INDEX if case == "stale" else None)
    if case in ("stale", "invalid_original", "changed_entry"):
        read.assert_awaited_once_with(session, "test", snapshot_id=snapshot, as_of=AT)
    else:
        read.assert_not_awaited()
    if case in ("stale", "changed_entry"):
        verify.assert_called_once_with(scope, captured, now=received)


@pytest.mark.asyncio
async def test_poll_cannot_advance_to_next_bucket_or_ignore_a_deadline():
    async def never():
        pytest.fail("an expired stage cannot query the receipt")

    assert not await refresh.wait_for_refresh(
        SimpleNamespace(begin=never), INDEX, remaining=lambda: 0
    )
    end = AT.replace(minute=10, second=0, microsecond=0)

    @asynccontextmanager
    async def transaction():
        yield SimpleNamespace(
            execute=AsyncMock(return_value=Mock(one=lambda: (end, 42, "refreshed")))
        )

    assert not await refresh.wait_for_refresh(
        SimpleNamespace(begin=transaction), INDEX, remaining=lambda: 135
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "at,remaining,expected",
    [
        (AT, 135, 90),
        (AT, 8, 8),
        (AT.replace(minute=9, second=55, microsecond=0), 135, 5),
    ],
)
async def test_no_receipt_uses_shortest_existing_window(monkeypatch, at, remaining, expected):
    @asynccontextmanager
    async def timeout(limit):
        assert limit == expected
        yield

    @asynccontextmanager
    async def transaction():
        yield SimpleNamespace(execute=AsyncMock(return_value=Mock(one=lambda: (at, 5, None))))

    async def expire(seconds):
        assert seconds == 1
        raise TimeoutError

    monkeypatch.setattr(refresh, "asyncio", SimpleNamespace(timeout=timeout, sleep=expire))
    with pytest.raises(TimeoutError):
        await refresh.wait_for_refresh(
            SimpleNamespace(begin=transaction),
            refresh.ExpiredIndex(ACCOUNT, INSTRUMENT, at),
            remaining=lambda: remaining,
        )
