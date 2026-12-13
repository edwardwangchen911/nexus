"""The locked history check stays complete and cancellable between audit pages and groups."""

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.ops import monitor_probe_idle as idle

NOW = datetime(2026, 11, 16, tzinfo=UTC)
PAIRS = 145


def disclosure_pair(n):
    claim = {"operation_id": str(n)}
    result = {**claim, "status": "refreshed", "provider_requests": 1}
    for offset, (action, payload) in enumerate(
        ((idle.disclosure.CLAIM, claim), (idle.disclosure.RESULT, result))
    ):
        event = idle.AuditChainInput(
            event_seq=n + 1 + offset * PAIRS,
            occurred_at=NOW,
            actor_id="research-monitor",
            action=action,
            schema_version=idle.disclosure.SCHEMA,
            payload=payload,
        )
        canonical = idle.canonical_audit_event(event)
        yield SimpleNamespace(
            **event.model_dump(),
            canonical_event=canonical,
            previous_hash="0" * 64,
            event_hash=idle.audit_event_hash("0" * 64, canonical),
        )


@pytest.fixture
def history(monkeypatch):
    # One ordered history with each pair split across different pages.
    rows = [row for n in range(PAIRS) for row in disclosure_pair(n)]
    rows.sort(key=lambda row: row.event_seq)
    state = SimpleNamespace(rows=rows, pages=[], yielded=[], cancel=False, close=AsyncMock())

    async def partitions(size):
        assert 0 < size < len(rows)
        for offset in range(0, len(rows), size):
            state.pages.append(offset)
            loop = asyncio.get_running_loop()
            if state.cancel:
                loop.call_soon(asyncio.current_task().cancel)
            loop.call_soon(state.yielded.append, offset)
            yield rows[offset : offset + size]
            assert state.yielded == state.pages

    state.partitions = partitions
    state.session = SimpleNamespace(
        scalar=AsyncMock(side_effect=[NOW, False, False]),
        scalars=AsyncMock(side_effect=lambda _: [] if state.pages else rows),
        stream_scalars=AsyncMock(return_value=state),
    )
    monkeypatch.setattr(idle, "active_monitor_runs", AsyncMock(return_value=False))
    return state


@pytest.mark.asyncio
async def test_one_ordered_statement_verifies_every_event_and_yields_during_hashing(
    history, monkeypatch
):
    checked = []
    progress = []
    native = idle.canonical_audit_event

    def observing(event):
        checked.append(event.event_seq)
        if len(checked) == 1:
            asyncio.get_running_loop().call_soon(lambda: progress.append(len(checked)))
        return native(event)

    monkeypatch.setattr(idle, "canonical_audit_event", observing)
    assert await idle.require_monitor_probe_idle(history.session, uuid4()) is None
    assert checked == [value for n in range(1, PAIRS + 1) for value in (n, n + PAIRS)]
    assert len(progress) == 1 and progress[0] < len(history.rows)
    assert len(history.pages) > 1 and history.pages == history.yielded
    history.session.stream_scalars.assert_awaited_once()
    statement = history.session.stream_scalars.await_args.args[0]
    assert statement.get_execution_options()["yield_per"] == history.pages[1]
    assert statement._limit_clause is None and statement._offset_clause is None
    assert tuple(statement._order_by_clauses)[0].key == "event_seq"
    history.close.assert_awaited_once()
    assert history.session.scalar.await_count == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("active", [True, False])
async def test_null_disclosure_rejects_before_opening_history_but_after_activity(history, active):
    idle.active_monitor_runs.return_value = active
    history.session.scalar.side_effect = [NOW, True]
    with pytest.raises(ValueError, match=idle.INVALID) as caught:
        await idle.require_monitor_probe_idle(history.session, uuid4())
    assert caught.value._nexus_monitor_idle_check == (
        idle.PauseCheck.MONITOR_ACTIVITY if active else idle.PauseCheck.DISCLOSURE_PROVIDER_REQUESTS
    )
    history.session.stream_scalars.assert_not_awaited()
    assert history.session.scalar.await_count == (1 if active else 2)


@pytest.mark.asyncio
async def test_cancel_during_null_check_never_turns_into_denial(history):
    history.session.scalar.side_effect = [NOW, asyncio.CancelledError()]
    with pytest.raises(asyncio.CancelledError):
        await idle.require_monitor_probe_idle(history.session, uuid4())
    history.session.stream_scalars.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("continuation", [True, False])
async def test_special_closure_paths_still_check_every_page(history, continuation, tmp_path):
    # With no historical approval, both pinned audit lookups return no row.
    history.session.scalar.side_effect = [NOW, False] if continuation else [None, None, NOW, False]
    assert (
        await idle.require_monitor_probe_idle(
            history.session,
            uuid4(),
            continuation_repo_root=tmp_path if continuation else None,
            accept_historical_capture_close=not continuation,
        )
        is None
    )
    assert len(history.pages) > 1
    history.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", ["last_hash", "last_missing", "unknown_material"])
async def test_history_tail_cannot_be_skipped(history, damage):
    if damage == "last_hash":
        history.rows[-1].event_hash = "0" * 64
    elif damage == "last_missing":
        history.rows.pop()
    else:
        history.rows.append(
            SimpleNamespace(action=idle.material.RESULT, payload={"status": "unknown"})
        )
    with pytest.raises(ValueError, match=idle.INVALID):
        await idle.require_monitor_probe_idle(history.session, uuid4())
    history.close.assert_awaited_once()
    assert len(history.pages) > 1 and history.session.scalar.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("close_fails", [False, True])
async def test_external_cancel_closes_stream_and_never_becomes_a_denial(history, close_fails):
    history.cancel = True
    if close_fails:
        history.close.side_effect = OSError("synthetic close failure")
    task = asyncio.create_task(idle.require_monitor_probe_idle(history.session, uuid4()))
    with pytest.raises(asyncio.CancelledError):
        await task
    history.close.assert_awaited_once()
    assert history.pages == [0] and history.session.scalar.await_count == 2


@pytest.mark.asyncio
async def test_overlapping_pause_deadlines_never_authorize_denial(history, monkeypatch):
    from contextlib import asynccontextmanager

    from nexus.ops.pending_probe import ReadProbeDeadline
    from nexus.paper import host_probe_state as state

    primary, outer = asyncio.timeout(None), asyncio.timeout(None)
    monkeypatch.setattr(state, "asyncio", SimpleNamespace(timeout=lambda _: primary))
    monkeypatch.setattr(state, "lock_portfolio_account", AsyncMock())
    monkeypatch.setattr(state, "latest_probe_state", AsyncMock(return_value=None))
    monkeypatch.setattr(state, "publish_probe_denial", AsyncMock())
    monkeypatch.setattr(state, "_store_state", AsyncMock())

    @asynccontextmanager
    async def begin():
        yield history.session

    async def interrupted(_size):
        now = asyncio.get_running_loop().time()
        primary.reschedule(now)
        outer.reschedule(now)
        yield history.rows[:2]

    history.partitions = interrupted
    with pytest.raises(TimeoutError):
        async with outer:
            await state.publish_and_confirm_probe_state(
                SimpleNamespace(begin=begin),
                account_id=uuid4(),
                worker="synthetic",
                started=NOW,
                version="synthetic",
                deadline=ReadProbeDeadline("independent_proof", 12806, 15783),
                allow_denial=True,
            )
    assert primary.expired() and outer.expired()
    history.close.assert_awaited_once()
    state.latest_probe_state.assert_awaited_once()
    state.publish_probe_denial.assert_not_awaited()
    state._store_state.assert_not_awaited()
