"""Idle polling is not admission. Only a full check can arm a hint."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.ops import manual_paper_host as host
from nexus.paper import formal_intraday_intent


@pytest.mark.asyncio
async def test_changed_request_late_unknown_due_intent_and_restart_recheck(monkeypatch):
    account = uuid4()
    settings = SimpleNamespace(agent_paper_account_id=account, agent_paper_manual_enabled=True)
    first = (account, 1, ("event1", "unknown"))
    changed = (account, 1, ("event2", "unknown"))
    signal = AsyncMock(side_effect=[first, changed, None])
    full = AsyncMock(side_effect=AssertionError("passive poll started history proof"))
    monkeypatch.setattr(host, "_wake_signal", signal)
    monkeypatch.setattr(host, "manual_work_pending", full)
    wake = host.ManualWake()
    assert await wake.poll(settings, account)
    assert not wake.idle
    wake.remember_idle(first, start=host.monotonic())
    assert not await wake.poll(settings, account)
    assert await wake.poll(settings, account) and not wake.idle
    wake.remember_idle(changed, start=host.monotonic())
    assert await wake.poll(settings, account) and not wake.idle
    assert await host.ManualWake().poll(settings, account)
    assert signal.await_count == 3
    full.assert_not_awaited()


@pytest.mark.asyncio
async def test_changed_signal_must_wake_inspection_without_authorizing(monkeypatch):
    account = uuid4()
    settings = SimpleNamespace(agent_paper_account_id=account, agent_paper_manual_enabled=True)
    wake = host.ManualWake()
    wake.remember_idle((account,), start=host.monotonic())
    monkeypatch.setattr(host, "_wake_signal", AsyncMock(return_value=(account, 2)))
    assert await wake.poll(settings, account) and not wake.idle
    with pytest.raises(ValueError, match="MANUAL_RESULT_UNKNOWN"):
        await wake.poll(settings, uuid4())


@pytest.mark.asyncio
async def test_idle_poll_across_slots_rechecks_due_intents_without_rereading_history(monkeypatch):
    account = uuid4()
    settings = SimpleNamespace(agent_paper_account_id=account, agent_paper_manual_enabled=True)
    before = datetime(2026, 12, 22, 15, 4, 55, tzinfo=UTC)
    after = before + timedelta(seconds=310)
    request = uuid4()
    session = SimpleNamespace(
        scalar=AsyncMock(side_effect=[before, before, after, after, after]),
        execute=AsyncMock(return_value=SimpleNamespace(all=lambda: [(request, "unknown")])),
    )
    tick = [0.0]
    monkeypatch.setattr(host, "monotonic", lambda: tick[0])
    monkeypatch.setattr(host, "_wake_signal", lambda _, a: host._read_wake_signal(session, a))
    due = AsyncMock(side_effect=[None, None, uuid4()])
    monkeypatch.setattr(formal_intraday_intent, "due_intent", due)
    full = AsyncMock(side_effect=AssertionError("passive proof"))
    monkeypatch.setattr(host, "manual_work_pending", full)
    wake = host.ManualWake()
    wake.remember_idle(await host._read_wake_signal(session, account), start=tick[0])
    tick[0] += 310
    assert not await wake.poll(settings, account)
    assert await wake.poll(settings, account)
    full.assert_not_awaited()
    assert due.await_count == 3
    assert wake._idle is None


@pytest.mark.asyncio
@pytest.mark.parametrize("seconds", [-1, 1])
async def test_inconsistent_clock_during_hint_cannot_skip_full_read(monkeypatch, seconds):
    start = datetime(2026, 12, 22, 15, 4, 59, tzinfo=UTC)
    session = SimpleNamespace(
        scalar=AsyncMock(side_effect=[start, start + timedelta(seconds=seconds)]),
        execute=AsyncMock(return_value=SimpleNamespace(all=lambda: [])),
    )
    monkeypatch.setattr(formal_intraday_intent, "due_intent", AsyncMock(return_value=None))
    assert await host._read_wake_signal(session, uuid4()) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["audit_events", "idempotency_records"])
async def test_changed_disposition_or_claim_never_inherits_idle(monkeypatch, source):
    account = uuid4()
    settings = SimpleNamespace(agent_paper_account_id=account, agent_paper_manual_enabled=True)
    request = uuid4()
    revision = [1]

    async def query(statement, *args):
        if source in str(statement):
            return SimpleNamespace(all=lambda: list(revision))
        return SimpleNamespace(all=lambda: [(request, "unknown")])

    session = SimpleNamespace(scalar=AsyncMock(return_value=datetime.now(UTC)), execute=query)
    monkeypatch.setattr(formal_intraday_intent, "due_intent", AsyncMock(return_value=None))
    monkeypatch.setattr(host, "_wake_signal", lambda _, a: host._read_wake_signal(session, a))
    full = AsyncMock(side_effect=[False, ValueError("PROOF_INVALID")])
    monkeypatch.setattr(host, "manual_work_pending", full)
    wake = host.ManualWake()
    wake.remember_idle(await host._read_wake_signal(session, account), start=host.monotonic())
    assert not await wake.poll(settings, account)
    revision.clear()
    assert await wake.poll(settings, account)
    full.assert_not_awaited()
    assert wake._idle is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status", ["queued", "preparing", "active", "unknown", "completed", None, "due"]
)
async def test_only_terminal_queue_may_supply_an_idle_hint(monkeypatch, status):
    from contextlib import asynccontextmanager

    now = datetime.now(UTC)
    row = (
        uuid4(),
        "tid",
        "xid",
        uuid4(),
        "tid",
        "xid",
        1,
        "unknown" if status == "due" else status,
    )
    session = SimpleNamespace(
        scalar=AsyncMock(return_value=now),
        execute=AsyncMock(return_value=SimpleNamespace(all=lambda: [row])),
    )

    @asynccontextmanager
    async def begin():
        yield session

    factory = SimpleNamespace(
        begin=begin,
        kw={
            "bind": SimpleNamespace(dispose=AsyncMock(), pool=SimpleNamespace(checkedout=lambda: 0))
        },
    )
    monkeypatch.setattr(host, "session_factory", lambda _: factory)
    monkeypatch.setattr(
        formal_intraday_intent,
        "due_intent",
        AsyncMock(return_value=uuid4() if status == "due" else None),
    )
    signal = await host._wake_signal(SimpleNamespace(), uuid4())
    wake = host.ManualWake()
    if signal is not None:
        wake.remember_idle(signal, start=host.monotonic())
    assert wake.idle == (status in {"unknown", "completed"})
    assert (signal is host._QUEUED) == (status == "queued")
    if status not in {"unknown", "completed", "queued"}:
        assert signal is None
    factory.kw["bind"].dispose.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        "query",
        "rollback",
        "dispose",
        "active",
        "reset_count",
        "reset_success",
        "reset_cancel",
        "reset_disconnect",
        "external_cancel",
        "permission",
        "disconnect",
        "schema",
        "sql_cancel",
        "socket",
    ],
)
async def test_signal_must_confirm_close_before_fallback(monkeypatch, failure):
    import asyncio
    from contextlib import asynccontextmanager

    account = uuid4()
    settings = SimpleNamespace(agent_paper_account_id=account, agent_paper_manual_enabled=True)
    # QueuePool disposal may hide an outstanding checkout in the old statistics.
    reset = failure.startswith("reset_")
    pool = SimpleNamespace(checkedout=lambda: int(failure == "active" or reset))
    engine = SimpleNamespace(pool=pool, dispose=AsyncMock())
    if reset:
        engine.dispose.side_effect = lambda: setattr(pool, "checkedout", lambda: 0)

    @asynccontextmanager
    async def begin():
        try:
            yield object()
        finally:
            if failure == "rollback":
                raise OSError("rollback")

    factory = SimpleNamespace(begin=begin, kw={"bind": engine})
    monkeypatch.setattr(host, "session_factory", lambda _: factory)
    from sqlalchemy.exc import DBAPIError

    class DatabaseFailure(Exception):
        sqlstate = {"permission": "42501", "schema": "42P01"}.get(failure, "57014")

    query_error: BaseException
    if failure in {"external_cancel", "reset_cancel"}:
        query_error = asyncio.CancelledError()
    elif failure == "socket":
        query_error = TimeoutError()
    else:
        orig = DatabaseFailure(
            "user request"
            if failure == "sql_cancel"
            else "canceling statement due to statement timeout"
        )
        query_error = DBAPIError(
            None, None, orig, connection_invalidated=failure in {"disconnect", "reset_disconnect"}
        )
    read = (
        AsyncMock(return_value=(account,))
        if failure == "reset_success"
        else AsyncMock(side_effect=query_error)
    )
    monkeypatch.setattr(host, "_read_wake_signal", read)
    if failure == "dispose":
        engine.dispose.side_effect = TimeoutError("dispose")
    full = AsyncMock(return_value=False)
    monkeypatch.setattr(host, "manual_work_pending", full)
    wake = host.ManualWake()
    wake.remember_idle((account,), start=host.monotonic())
    if failure == "query":
        assert await wake.poll(settings, account)
        full.assert_not_awaited()
    else:
        with pytest.raises(
            {
                "rollback": OSError,
                "dispose": TimeoutError,
                "active": RuntimeError,
                "reset_count": RuntimeError,
                "reset_success": RuntimeError,
                "reset_cancel": asyncio.CancelledError,
                "reset_disconnect": DBAPIError,
                "external_cancel": asyncio.CancelledError,
                "permission": DBAPIError,
                "disconnect": DBAPIError,
                "schema": DBAPIError,
                "sql_cancel": DBAPIError,
                "socket": TimeoutError,
            }[failure]
        ) as raised:
            await wake.poll(settings, account)
        if failure in {"reset_cancel", "reset_disconnect"}:
            assert raised.value is query_error
        if failure in {"reset_count", "reset_success", "active"}:
            assert raised.value._nexus_pending_work_kind == "pool_release_unconfirmed"
            assert raised.value._nexus_pending_work_phase == "engine_dispose"
        full.assert_not_awaited()
    assert wake._idle is None
    engine.dispose.assert_awaited_once()


@pytest.mark.asyncio
async def test_local_deadline_closes_signal_before_full_check(monkeypatch):
    import asyncio
    from contextlib import asynccontextmanager

    account = uuid4()
    settings = SimpleNamespace(agent_paper_account_id=account, agent_paper_manual_enabled=True)
    observed = []
    engine = SimpleNamespace(
        pool=SimpleNamespace(checkedout=lambda: 0),
        dispose=AsyncMock(side_effect=lambda: observed.append("disposed")),
    )

    @asynccontextmanager
    async def begin():
        try:
            yield object()
        finally:
            observed.append("closed")

    async def query(*args):
        await asyncio.sleep(0)
        pytest.fail("pending signal survived its local deadline")

    async def full(*args, **kwargs):
        assert observed == ["closed", "disposed"]
        observed.append("full")
        return False

    timeout = asyncio.timeout
    monkeypatch.setattr(
        host, "session_factory", lambda _: SimpleNamespace(begin=begin, kw={"bind": engine})
    )
    monkeypatch.setattr(host, "_read_wake_signal", query)
    monkeypatch.setattr(host, "manual_work_pending", full)
    monkeypatch.setattr(asyncio, "timeout", lambda delay: timeout(0))
    wake = host.ManualWake()
    wake.remember_idle((account,), start=host.monotonic())
    assert await wake.poll(settings, account)
    assert observed == ["closed", "disposed"] and not wake.idle


@pytest.mark.asyncio
@pytest.mark.parametrize("managed", [True, False])
async def test_responses_idle_hint_only_in_activated_research_loop(monkeypatch, tmp_path, managed):
    import asyncio
    from time import monotonic

    from nexus.ops import agent_paper_loop as loop
    from nexus.settings import AgentRuntimeMode, EngineSettings

    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={
            "agent_runtime_mode": AgentRuntimeMode.RESPONSES,
            "agent_paper_manual_enabled": True,
            "agent_paper_account_id": account,
        }
    )
    signal = AsyncMock(return_value=(account, "unchanged"))
    full = AsyncMock(return_value=False)
    monkeypatch.setattr(host, "_wake_signal", signal)
    monkeypatch.setattr(host, "manual_work_pending", full)

    async def run(**kwargs):
        assert kwargs["intake"] is None
        for _ in range(2):
            assert await kwargs["wake_for_pending_work"]() is managed
        assert full.await_count == (0 if managed else 2)
        assert not await kwargs["recheck_paused_work"]()

    monkeypatch.setattr(loop, "run_foreground_loop", run)
    await loop._run_activated(
        settings,
        account_id=account,
        calendar_authority_id=uuid4(),
        repo_root=tmp_path,
        env_file=None,
        worker_id="worker",
        started_at=datetime.now(UTC),
        runtime_mode="research_only" if managed else None,
        research_operation_id=uuid4() if managed else None,
        shutdown=asyncio.Event(),
        sleep=asyncio.sleep,
        wait_sleep=asyncio.sleep,
        clock=lambda: datetime.now(UTC),
        monotonic=monotonic,
        verify_research_activation=None,
    )
    assert (full.await_count, signal.await_count) == ((1, 0) if managed else (3, 0))


@pytest.mark.asyncio
async def test_queued_hint_only_wakes_previously_idle_loop_for_authoritative_inspection(
    monkeypatch,
):
    account = uuid4()
    settings = SimpleNamespace(agent_paper_account_id=account, agent_paper_manual_enabled=True)
    session = SimpleNamespace(
        scalar=AsyncMock(return_value=datetime.now(UTC)),
        execute=AsyncMock(return_value=SimpleNamespace(all=lambda: [(uuid4(), 1, "queued")])),
    )
    monkeypatch.setattr(formal_intraday_intent, "due_intent", AsyncMock(return_value=None))
    monkeypatch.setattr(host, "_wake_signal", lambda _, a: host._read_wake_signal(session, a))
    full = AsyncMock(side_effect=ValueError("PROOF_INVALID"))
    monkeypatch.setattr(host, "manual_work_pending", full)
    wake = host.ManualWake()
    wake.remember_idle((account,), start=host.monotonic())
    assert wake.idle and await wake.poll(settings, account)
    assert not wake.idle
    full.assert_not_awaited()
    assert await wake.poll(settings, account)
    full.assert_not_awaited()


@pytest.mark.asyncio
async def test_inconclusive_hint_cannot_dispatch_before_fresh_inspection(monkeypatch):
    from nexus.ops import agent_paper_loop as loop

    account = uuid4()
    settings = SimpleNamespace(agent_paper_account_id=account, agent_paper_manual_enabled=True)
    wake = host.ManualWake()
    wake.remember_idle((account,), start=host.monotonic())
    hint = AsyncMock(return_value=None)
    monkeypatch.setattr(host, "_wake_signal", hint)
    now = datetime(2026, 12, 10, 14, 58, tzinfo=UTC)
    waiting = loop.AgentPaperLoopSnapshot(
        now=now,
        calendar_authority_id=uuid4(),
        decision_window_start_at=now + timedelta(minutes=2),
        decision_window_end_at=now + timedelta(hours=6),
        next_decision_window_start_at=now + timedelta(days=1),
    )
    inspect = AsyncMock(side_effect=[waiting, ValueError("PROOF_INVALID")])
    execute = AsyncMock()
    with pytest.raises(ValueError, match="PROOF_INVALID"):
        await loop.run_foreground_loop(
            inspect=inspect,
            execute=execute,
            sleep=AsyncMock(),
            heartbeat=AsyncMock(),
            wake_for_pending_work=lambda: wake.poll(settings, account),
            clock=lambda: now,
        )
    hint.assert_awaited_once()
    assert inspect.await_count == 2 and not wake.idle
    execute.assert_not_awaited()
