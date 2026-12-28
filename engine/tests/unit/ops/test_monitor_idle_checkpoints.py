"""The locked history check stays complete and cancellable between audit pages and groups."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.ops import monitor_probe_idle as idle
from nexus.ops.pending_probe import ReadProbeDeadline
from nexus.paper import host_probe_state as state
from nexus.paper import sec_capture_close, sec_capture_quiescence
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

NOW = datetime(2026, 11, 16, tzinfo=UTC)
PAIRS = 145


def disclosure_pair(n, requests=1, *, directory_failure=None):
    claim = directory_failure or {"operation_id": str(n)}
    result = {**claim, "status": "refreshed", "provider_requests": requests}
    if directory_failure:
        result.update(status="failed", reason="SEC_INDEX_REFRESH_FAILED")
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
            id=uuid4(),
            chain_version="audit_jcs_sha256_v1",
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


@pytest.fixture
def reviewed_history(history, tmp_path, monkeypatch):
    # Substitute only synthetic pins. Keep the production event, archive and chain checks.
    receipt = b'{"stage":"directory","attempts":1}'.ljust(157)
    digest = sha256(receipt).hexdigest()
    monkeypatch.setattr(idle, "_DIRECTORY_FAILURE_RECEIPT_SHA256", digest)
    base = tmp_path / ".secrets" / "research-monitor-collections"
    base.parent.mkdir(mode=0o700)
    base.mkdir(mode=0o700)
    history.account = uuid4()
    history.bindings = {}
    indices = (1, PAIRS - 1)
    for n in indices:
        operation = str(uuid4())
        directory = base / f"index-0001045810-{operation}"
        directory.mkdir(mode=0o700)
        history.receipt = directory / "result.json"
        history.receipt.write_bytes(receipt)
        history.receipt.chmod(0o600)
        claim, result = disclosure_pair(
            n,
            requests=None,
            directory_failure={
                "operation_id": operation,
                "account_id": str(history.account),
                "archive_dir": str(directory),
                "listed_history": True,
                "issuer_cik": "0001045810",
            },
        )
        history.rows[n], history.rows[n + PAIRS] = claim, result
    previous = "0" * 64
    for row in history.rows:
        row.previous_hash = previous
        previous = row.event_hash = idle.audit_event_hash(previous, row.canonical_event)
    history.predecessors = []
    for n in indices:
        claim, result = history.rows[n], history.rows[n + PAIRS]
        history.predecessors.extend([claim.previous_hash, result.previous_hash])
        binding = idle.job_input_hash(
            {
                "claim_id": str(claim.id),
                "claim_hash": claim.event_hash,
                "result_id": str(result.id),
                "result_hash": result.event_hash,
                "original_receipt_sha256": digest,
            }
        )
        history.bindings[binding] = str(result.id)
    monkeypatch.setattr(idle, "_REVIEWED_DIRECTORY_FAILURES", frozenset(history.bindings))
    history.session.scalar.side_effect = [NOW, *history.predecessors, False]
    return history


@pytest.mark.asyncio
async def test_reviewed_directory_failures_require_both_originals_and_full_history(
    reviewed_history, tmp_path
):
    history = reviewed_history
    proof = await idle.require_monitor_probe_idle(
        history.session, history.account, continuation_repo_root=tmp_path
    )
    assert proof["result_bindings"] == history.bindings
    assert len(history.pages) > 1
    assert history.session.scalar.await_count == 6
    assert history.rows[-1].payload["provider_requests"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        "only_one",
        "third_null",
        "receipt",
        "result_id",
        "predecessor",
        "pending",
        "quiesced",
        "conflict",
        "active",
        "held",
    ],
)
async def test_reviewed_directory_failures_cannot_clear_other_blocks(
    reviewed_history, tmp_path, damage
):
    history = reviewed_history
    if damage == "only_one":
        history.rows.pop()
        history.rows.pop(PAIRS - 1)
        history.session.scalar.side_effect = [NOW, *history.predecessors[:2], False]
    elif damage == "third_null":
        history.rows[PAIRS + 2] = tuple(disclosure_pair(2, requests=None))[1]
    elif damage == "receipt":
        history.receipt.write_bytes(b"x" * 157)
    elif damage == "result_id":
        history.rows[-1].id = uuid4()
    elif damage == "predecessor":
        history.session.scalar.side_effect = [NOW, "a" * 64]
    elif damage == "pending":
        history.rows.pop(PAIRS + 2)
    elif damage == "quiesced":
        history.rows.pop(PAIRS + 2)
        history.session.scalars.side_effect = [["2"]]
    elif damage == "conflict":
        history.rows.append(history.rows[-1])
    elif damage == "active":
        idle.active_monitor_runs.return_value = True
    elif damage == "held":
        history.session.scalar.side_effect = [NOW, *history.predecessors, True]
    with pytest.raises(ValueError, match=idle.INVALID):
        await idle.require_monitor_probe_idle(
            history.session, history.account, continuation_repo_root=tmp_path
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "blocker",
    [
        "receipt",
        "other_host",
        "rejected",
        "commit_unknown",
        "loss",
        "unsealed",
        "late",
        "no_close",
        "no_evidence",
        "lock",
        "stale_host",
        "changed",
    ],
)
async def test_managed_pause_and_resume_recheck_originals(
    reviewed_history, tmp_path, monkeypatch, blocker
):
    history = reviewed_history
    attempt = str(uuid4())
    worker = f"agent-paper-loop-{attempt}:manual:test"
    identity = state._identity(worker, NOW, "synthetic")
    actor = state._actor(history.account)
    record = SimpleNamespace(
        actor_id=actor,
        idempotency_key=worker,
        request_hash=idle.job_input_hash({"actor": actor, **identity}),
        schema_version=state.RESEARCH_SCHEMA,
        response_payload={
            **identity,
            "stage": "research_only_startup",
            "reason": "RESEARCH_ONLY_ACTIVE",
            "consecutive": 0,
            "total": 0,
            "elapsed_ms": 0,
            "stage_ms": 0,
            "operation_id": attempt,
            "split_identity": "d" * 64,
            "recorded_at": NOW.isoformat(),
            "clean_stop": "a" * 64,
            "source_hold": "b" * 64,
            "sealed_history": "c" * 64,
            "notifications_allowed": False,
        },
    )

    closed, retired = (
        SimpleNamespace(
            id=uuid4(), action=idle.disclosure.CLAIM, payload={"operation_id": str(uuid4())}
        )
        for _ in range(2)
    )
    history.rows.extend([closed, retired])
    history.session.scalars.side_effect = lambda _: [retired.payload["operation_id"]]
    approval = AsyncMock(return_value=closed)
    evidence = AsyncMock(return_value=SimpleNamespace(occurred_at=NOW))
    monkeypatch.setattr(sec_capture_close, "read_approved_capture_close", approval)
    monkeypatch.setattr(sec_capture_quiescence, "read_quiescence", evidence)
    sealed = available = True

    async def scalar(statement, *_):
        sql = str(statement)
        if "pg_try_advisory_xact_lock" in sql:
            state.lock_portfolio_account.assert_awaited_with(history.session, history.account)
            assert "hashtextextended('nexus:audit-chain',2020)" in sql
            return available
        if "alembic_version" in sql:
            return CURRENT_MIGRATION_HEAD
        if "EXISTS" in sql and "idempotency_records" in sql:
            return sealed
        if "idempotency_records" in sql:
            return record
        if "jsonb_typeof" in sql and "sec_discovery_checks" not in sql:
            return True
        if "clock_timestamp()" in sql:
            return NOW
        if "audit_events.event_hash" in sql:
            return history.rows[statement.compile().params["event_seq_1"] - 1].event_hash
        assert "sec_discovery_checks" in sql
        return False

    @asynccontextmanager
    async def begin():
        yield history.session

    history.session.scalar.side_effect = scalar
    history.session.execute = AsyncMock()
    monkeypatch.setattr(state, "lock_portfolio_account", AsyncMock())
    monkeypatch.setattr(state, "_verified_host", AsyncMock(return_value=NOW))

    async def publish(deadline):
        return await state.publish_and_confirm_probe_state(
            SimpleNamespace(begin=begin),
            account_id=history.account,
            worker=worker,
            started=NOW,
            version="synthetic",
            deadline=deadline,
            allow_denial=True,
            repo_root=tmp_path,
        )

    active = state._validated(record)
    assert await publish(ReadProbeDeadline("manual_requests", 15000, 15000)) is None
    approval.assert_awaited_once_with(history.session, history.account, writing=True)
    evidence.assert_awaited_once_with(history.session, retired)
    paused = state._validated(record)
    assert paused.consecutive == paused.total == 1
    assert paused.pause_outcome is None and not paused.notifications_allowed
    original = history.receipt.read_bytes()
    if blocker == "receipt":
        history.receipt.write_bytes(b"x" * len(original))
    elif blocker == "other_host":
        worker += "-other"
    elif blocker in {"rejected", "commit_unknown"}:
        record.response_payload.update(reason=state.DENY_REASON, pause_outcome=blocker)
    elif blocker == "loss":
        record.schema_version = state.ASTRA_SCHEMA
        record.response_payload.update(
            stage="astra_admission",
            reason="RESEARCH_PROCESS_UNAVAILABLE",
            stage_ms=active.stage_ms,
            elapsed_ms=active.elapsed_ms,
            held_at=NOW.isoformat(),
            next_slot_only=False,
            prior=active.model_dump(),
        )
    elif blocker == "unsealed":
        sealed = False
    elif blocker == "late":
        history.rows.append(SimpleNamespace(action=idle.disclosure.RESULT, payload=retired.payload))
    elif blocker == "no_close":
        approval.return_value = None
    elif blocker == "no_evidence":
        evidence.return_value = None
    elif blocker == "lock":
        available = False
    elif blocker == "stale_host":
        state._verified_host.side_effect = ValueError(state.INVALID)
    elif blocker == "changed":
        evidence.side_effect = (
            lambda *_: record.response_payload.update(total=2) or evidence.return_value
        )
    blocked = state._validated(record)
    with pytest.raises(ValueError, match=idle.INVALID):
        await publish(None)
    if blocker == "lock":
        assert approval.await_count == 1
    assert state._validated(record) == (
        blocked.model_copy(update={"total": 2}) if blocker == "changed" else blocked
    )
    if blocker != "receipt":
        return
    history.receipt.write_bytes(original)
    assert await publish(None) is None
    assert state._validated(record) == paused.model_copy(update={"consecutive": 0})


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
@pytest.mark.parametrize("count", [True, False, -1, "1", None])
async def test_reviewed_closures_never_cover_invalid_receipt_counts(
    history, tmp_path, monkeypatch, count
):
    checked = []

    def no_binding(*_):
        checked.append(count)
        return None

    monkeypatch.setattr(idle, "_original_directory_failure_binding", no_binding)
    history.rows[-1] = tuple(disclosure_pair(PAIRS - 1, requests=count))[1]
    history.session.scalar.side_effect = [None, None, NOW]
    with pytest.raises(ValueError, match=idle.INVALID):
        await idle.require_monitor_probe_idle(
            history.session,
            uuid4(),
            continuation_repo_root=tmp_path,
            accept_historical_capture_close=True,
            accept_quiesced_captures=True,
        )
    # Only an explicit null is even eligible for pinned directory evidence.
    assert checked == ([None] if count is None else [])


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [True, False, -1, None])
async def test_invalid_price_receipt_counts_are_never_idle(history, count, monkeypatch):
    monkeypatch.setattr(
        idle.price, "_prior", lambda _: {"status": "prepared", "provider_requests": count}
    )
    history.rows.append(
        SimpleNamespace(action=idle.price._ACTION, payload={"scheduled_at": "slot"})
    )
    with pytest.raises(ValueError, match=idle.INVALID) as caught:
        await idle.require_monitor_probe_idle(history.session, uuid4())
    assert caught.value._nexus_monitor_idle_check == idle.PauseCheck.PRICE_HISTORY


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
