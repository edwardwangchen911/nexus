"""Pending-read cancellation identifies its phase without leaking payloads."""

import asyncio
import json
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from helpers.current_identity import filing, profile
from nexus.market import current_identity as identity
from nexus.ops import agent_paper_loop as loop
from nexus.ops import manual_paper_host as host
from nexus.ops.pending_probe import probe_independent_proof_step, probe_terminal_proof_step
from nexus.paper import formal_intraday_intent
from nexus.settings import EngineSettings


@pytest.fixture
def pending_read(monkeypatch):
    transaction = SimpleNamespace(is_active=True)
    session = SimpleNamespace(
        info={},
        sync_session=SimpleNamespace(get_transaction=lambda: transaction),
        in_nested_transaction=lambda: False,
        is_active=True,
        execute=AsyncMock(),
        scalar=AsyncMock(),
    )

    @asynccontextmanager
    async def begin():
        yield session

    engine = SimpleNamespace(dispose=AsyncMock(), pool=SimpleNamespace(checkedout=lambda: 0))
    factory = SimpleNamespace(begin=begin, kw={"bind": engine})
    monkeypatch.setattr(host, "session_factory", lambda _: factory)
    monkeypatch.setattr(formal_intraday_intent, "due_intent", AsyncMock(return_value=None))
    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={"agent_paper_manual_enabled": True, "agent_paper_account_id": account}
    )

    async def read(peek):
        monkeypatch.setattr(host, "peek_manual_request", peek)
        return await host.manual_work_pending(settings, account_id=account)

    return session, read


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["bounded", "direct", "saturation"])
@pytest.mark.parametrize("counts", [(0, 0), (1, 0), (0, 1), (None, 0)])
async def test_only_original_idle_pool_can_release_a_pending_result(
    monkeypatch, pending_read, mode, counts, capsys
):
    from nexus.market.object_store import ObjectIOSlotUnavailable
    from nexus.ops import pending_probe

    _, read = pending_read
    engine = host.session_factory(None).kw["bind"]
    original = SimpleNamespace(checkedout=Mock(side_effect=counts))
    engine.pool = original
    replacement = SimpleNamespace(checkedout=Mock(return_value=0))
    engine.dispose.side_effect = lambda: setattr(engine, "pool", replacement)
    refusal = ObjectIOSlotUnavailable()

    async def peek(*args, **kwargs):
        if mode == "saturation":
            host.probe_stage("independent_proof")
            probe_independent_proof_step("terminal_proof")
            assert pending_probe.record_baseline_slot_refusal(refusal)
            raise refusal
        return None

    async def run():
        if mode == "direct":
            return await read(peek)
        return await pending_probe.bounded_probe(lambda: read(peek), asyncio.timeout(None))

    if counts == (0, 0):
        result = await run()
        if mode == "saturation":
            assert isinstance(result, pending_probe.ReadProbeSaturation)
        else:
            assert result is False
    elif mode == "saturation":
        with pytest.raises(ObjectIOSlotUnavailable) as raised:
            await run()
        assert raised.value is refusal
    else:
        with pytest.raises(RuntimeError, match="MANUAL_QUEUE_CLOSE_UNCONFIRMED") as raised:
            await run()
        assert raised.value._nexus_pending_work_phase == "engine_dispose"
        loop._emit_agent_paper_unknown_failure(
            "inspect", datetime.now(UTC), error=raised.value, inspection_site="pending_work"
        )
        diagnostic = json.loads(capsys.readouterr().err)
        assert diagnostic["pending_work_kind"] == "pool_release_unconfirmed"
        assert diagnostic["pending_work_phase"] == "engine_dispose"
    engine.dispose.assert_awaited_once()
    replacement.checkedout.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("current", [True, False])
async def test_pending_reuses_schema_only_and_rechecks_route_binding(pending_read, current):
    from nexus.agents.research_stages import catalog, routes
    from nexus.agents.research_stages.protocol import ProtocolRejected

    session, read = pending_read
    job = uuid4()
    row = {"job_id": job, "platform_binding": {"version": 1}}
    valid = True

    def scalar(statement, *_):
        if statement is catalog._CHECK:
            return current
        if "to_regclass" in str(statement):
            return "research_stage_route"
        assert "nexus_sol_native_route_valid" in str(statement)
        return valid

    def execute(statement, *_):
        if str(statement) == "SET TRANSACTION READ ONLY":
            return None
        result = Mock()
        result.mappings.return_value.one_or_none.return_value = (
            dict(row, binding_valid=valid) if statement is routes._CURRENT_ROUTE else row
        )
        return result

    session.scalar.side_effect = scalar
    session.execute.side_effect = execute

    async def peek(session, *, account_id, read_only):
        nonlocal valid
        assert read_only
        assert await routes._selected_route_row(session, job) == row
        valid = False
        await routes._selected_route_row(session, job)

    with pytest.raises(ProtocolRejected, match="PLATFORM_NATIVE_ROUTE_INVALID"):
        await read(peek)
    assert not await catalog.uses_current_stage_schema(session)
    assert sum(c.args[0] is catalog._CHECK for c in session.scalar.await_args_list) == 1
    query = routes._CURRENT_ROUTE if current else routes._LEGACY_ROUTE
    assert sum(c.args[0] is query for c in session.execute.await_args_list) == 2


@pytest.mark.asyncio
async def test_pending_reuses_sec_rows_but_checks_original_and_receipt_on_every_read(
    monkeypatch, pending_read
):
    from nexus.research import durable_sec_index as sec
    from unit.test_durable_sec_index import arguments, originals

    _, read = pending_read
    raw, receipt = originals()
    parse = Mock(wraps=sec._parse_durable_rows)
    monkeypatch.setattr(sec, "_parse_durable_rows", parse)
    now = datetime(2026, 1, 1, 15, 2, tzinfo=UTC)

    async def peek(session, *, account_id, read_only):
        first = sec.build_durable_index(raw, receipt, **arguments(), now=now)
        assert sec.build_durable_index(raw, receipt, **arguments(), now=now) == first
        with pytest.raises(ValueError, match="SEC_INDEX_ARCHIVE_INVALID"):
            sec.build_durable_index(
                raw.replace(b"new.htm", b"bad.htm"), receipt, **arguments(), now=now
            )
        with pytest.raises(ValueError, match="SEC_INDEX_ARCHIVE_INVALID"):
            sec.build_durable_index(raw, receipt, **arguments(), now=now.replace(minute=0))

    assert not await read(peek)
    assert parse.call_count == 1
    assert not await read(peek)
    assert parse.call_count == 2


@pytest.mark.asyncio
async def test_pending_probe_reuses_cover_syntax_and_rechecks_identity(monkeypatch, pending_read):
    session, read = pending_read
    sec_raw = filing().replace(b"<html ", f'<html data-cache-case="{uuid4()}" '.encode())
    fmp_raw = profile()
    feed = identity._Cover.feed
    parsed = []

    def count_feed(parser, raw):
        parsed.append(raw)
        feed(parser, raw)

    monkeypatch.setattr(identity._Cover, "feed", count_feed)

    async def peek(*args, **kwargs):
        identity.parse_current_common_stock(symbol="AAPL", fmp_raw=fmp_raw, sec_raw=sec_raw)

    assert not await read(peek)
    assert not await read(peek)
    assert len(parsed) == 1
    fmp_raw = fmp_raw.replace(b"USD", b"EUR")
    with pytest.raises(ValueError, match="CURRENT_IDENTITY_INVALID"):
        await read(peek)
    assert len(parsed) == 1
    assert [str(call.args[0]) for call in session.execute.await_args_list] == [
        "SET TRANSACTION READ ONLY"
    ] * 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "phase",
    [
        "session_open",
        "read_setup",
        "manual_requests",
        "intraday_intents",
        "session_close",
        "engine_dispose",
    ],
)
async def test_pending_cancellation_retains_phase_through_timeout(monkeypatch, capsys, phase):
    entered = asyncio.Event()

    async def pause(at):
        if phase == at:
            entered.set()
            await asyncio.Event().wait()

    async def execute(*args):
        await pause("read_setup")

    session = SimpleNamespace(execute=execute, info={})

    @asynccontextmanager
    async def begin():
        await pause("session_open")
        yield session
        await pause("session_close")

    async def dispose():
        await pause("engine_dispose")

    factory = SimpleNamespace(begin=begin, kw={"bind": SimpleNamespace(dispose=dispose)})
    monkeypatch.setattr(host, "session_factory", lambda _: factory)

    monkeypatch.setattr(host, "artifact_read_scope", lambda _: nullcontext())
    monkeypatch.setattr(host, "evidence_read_scope", lambda _: nullcontext())

    async def peek(*args, **kwargs):
        await pause("manual_requests")

    async def due(*args, **kwargs):
        await pause("intraday_intents")

    monkeypatch.setattr(host, "peek_manual_request", peek)
    monkeypatch.setattr(formal_intraday_intent, "due_intent", due)
    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={"agent_paper_manual_enabled": True, "agent_paper_account_id": account}
    )

    async def probe():
        async with asyncio.timeout(None) as deadline:

            async def expire():
                await entered.wait()
                deadline.reschedule(asyncio.get_running_loop().time())

            timer = asyncio.create_task(expire())
            try:
                await host.manual_work_pending(settings, account_id=account)
            finally:
                timer.cancel()
                await asyncio.gather(timer, return_exceptions=True)

    with pytest.raises(TimeoutError) as raised:
        await probe()
    loop._emit_agent_paper_unknown_failure(
        "inspect", datetime.now(UTC), error=raised.value, inspection_site="pending_work"
    )
    payload = json.loads(capsys.readouterr().err)
    assert payload["pending_work_phase"] == phase
    assert payload["failure_kind"] == "timeout"


@pytest.mark.parametrize("phase", ["private-canary", ["private-canary"], None])
def test_pending_diagnostic_rejects_non_allowlisted_phase(capsys, phase):
    error = TimeoutError("private-canary")
    error._nexus_pending_work_phase = phase
    error.__context__ = error
    loop._emit_agent_paper_unknown_failure(
        "inspect", datetime.now(UTC), error=error, inspection_site="pending_work"
    )
    captured = capsys.readouterr().err
    assert "private-canary" not in captured
    assert "pending_work_phase" not in json.loads(captured)


@pytest.mark.parametrize(
    ("parent", "detail"),
    [("private-step", "lease_attempt"), ("terminal_proof", "private-detail")],
)
def test_pending_diagnostic_rejects_non_allowlisted_proof_step(capsys, parent, detail):
    error = ValueError("private-code")
    error._nexus_pending_work_phase = "manual_requests"
    error._nexus_pending_read_stage = "independent_proof"
    error._nexus_pending_independent_proof_step = parent
    error._nexus_pending_terminal_proof_step = detail
    loop._emit_agent_paper_unknown_failure(
        "inspect", datetime.now(UTC), error=error, inspection_site="pending_work"
    )
    captured = capsys.readouterr().err
    assert "private-" not in captured
    diagnostic = json.loads(captured)
    assert diagnostic.get("pending_independent_proof_step") == (
        None if parent == "private-step" else parent
    )
    assert "pending_terminal_proof_step" not in diagnostic


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["audit_records", "read_scope", "audit_chain"])
async def test_pending_independent_rejection_keeps_its_safe_step(monkeypatch, capsys, step):
    from nexus.ops.pending_probe import bounded_probe
    from nexus.paper import independent_unknown_acceptance as acceptance

    row = SimpleNamespace(id=uuid4(), contract_version=3)
    audit = SimpleNamespace(
        schema_version=acceptance.SCHEMA,
        event_seq=1,
        occurred_at=datetime.now(UTC),
        actor_id="private-audit-actor",
    )
    monkeypatch.setattr(
        acceptance,
        "_audits",
        AsyncMock(return_value=[audit, audit] if step == "audit_records" else [audit]),
    )
    monkeypatch.setattr(acceptance, "independent_unknown_proof", AsyncMock(return_value={}))
    isolation = "repeatable read" if step == "read_scope" else "read committed"
    session = SimpleNamespace(
        execute=AsyncMock(),
        info={},
        scalar=AsyncMock(side_effect=[isolation, "on", None]),
    )

    @asynccontextmanager
    async def begin():
        yield session

    monkeypatch.setattr(
        host,
        "session_factory",
        lambda _: SimpleNamespace(begin=begin, kw={"bind": SimpleNamespace(dispose=AsyncMock())}),
    )
    monkeypatch.setattr(host, "artifact_read_scope", lambda _: nullcontext())
    monkeypatch.setattr(host, "evidence_read_scope", lambda _: nullcontext())

    async def peek(session, **kwargs):
        host.probe_stage("independent_proof")
        return await acceptance.independent_unknown_accepted(session, row, now=datetime.now(UTC))

    monkeypatch.setattr(host, "peek_manual_request", peek)
    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={"agent_paper_manual_enabled": True, "agent_paper_account_id": account}
    )
    with pytest.raises(ValueError, match=acceptance.BLOCKED) as raised:
        await bounded_probe(
            lambda: host.manual_work_pending(settings, account_id=account), asyncio.timeout(None)
        )
    loop._emit_agent_paper_unknown_failure(
        "inspect", datetime.now(UTC), error=raised.value, inspection_site="pending_work"
    )
    captured = capsys.readouterr().err
    diagnostic = json.loads(captured)
    assert diagnostic["pending_read_stage"] == "independent_proof"
    assert diagnostic["pending_independent_proof_step"] == step
    assert diagnostic["pending_work_code"] == acceptance.BLOCKED
    assert "private-audit-actor" not in captured


@pytest.mark.asyncio
async def test_pending_cleanup_failure_records_cleanup_not_original_read(monkeypatch):
    original = ValueError("private-original")
    cleanup = RuntimeError("private-cleanup")

    @asynccontextmanager
    async def begin():
        try:
            yield SimpleNamespace(execute=AsyncMock(), info={})
        finally:
            raise cleanup

    factory = SimpleNamespace(begin=begin, kw={"bind": SimpleNamespace(dispose=AsyncMock())})
    monkeypatch.setattr(host, "session_factory", lambda _: factory)
    monkeypatch.setattr(host, "artifact_read_scope", lambda _: nullcontext())
    monkeypatch.setattr(host, "evidence_read_scope", lambda _: nullcontext())
    monkeypatch.setattr(host, "peek_manual_request", AsyncMock(side_effect=original))
    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={"agent_paper_manual_enabled": True, "agent_paper_account_id": account}
    )
    with pytest.raises(RuntimeError) as raised:
        await host.manual_work_pending(settings, account_id=account)
    assert raised.value is cleanup
    assert cleanup._nexus_pending_work_phase == "session_close"
    assert original._nexus_pending_work_phase == "manual_requests"


@pytest.mark.asyncio
async def test_deadline_retains_time_spent_before_the_last_pending_stage(monkeypatch):
    from nexus.ops import pending_probe

    entered = asyncio.Event()
    elapsed = 0.0
    cutoff = asyncio.timeout(None)
    monkeypatch.setattr(pending_probe, "monotonic", lambda: elapsed)
    monkeypatch.setattr(host, "monotonic", lambda: elapsed)

    @asynccontextmanager
    async def begin():
        nonlocal elapsed
        elapsed = 2.0
        yield SimpleNamespace(execute=AsyncMock(), info={})

    async def peek(*args, **kwargs):
        nonlocal elapsed
        elapsed = 3.0
        pending_probe.probe_stage("preparation")
        elapsed = 4.0
        pending_probe.probe_stage("independent_proof")
        elapsed = 9.0
        pending_probe.probe_stage("preparation")
        elapsed = 10.0
        pending_probe.probe_stage("independent_proof")
        elapsed = 14.0
        pending_probe.probe_stage("native_claims")
        entered.set()
        await asyncio.Event().wait()

    def factory(_settings):
        return SimpleNamespace(
            begin=begin,
            kw={
                "bind": SimpleNamespace(
                    dispose=AsyncMock(), pool=SimpleNamespace(checkedout=lambda: 0)
                )
            },
        )

    monkeypatch.setattr(host, "session_factory", factory)
    monkeypatch.setattr(host, "artifact_read_scope", lambda _: nullcontext())
    monkeypatch.setattr(host, "evidence_read_scope", lambda _: nullcontext())
    monkeypatch.setattr(host, "peek_manual_request", peek)
    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={"agent_paper_manual_enabled": True, "agent_paper_account_id": account}
    )
    task = asyncio.create_task(
        pending_probe.bounded_probe(
            lambda: host.manual_work_pending(settings, account_id=account), cutoff
        )
    )
    await entered.wait()
    elapsed = 15.0
    cutoff.reschedule(asyncio.get_running_loop().time())
    result = await task
    assert isinstance(result, pending_probe.ReadProbeDeadline)
    assert (result.stage, result.stage_ms, result.elapsed_ms) == ("native_claims", 1_000, 15_000)
    assert dict(result.read_phase_ms) == {
        "before_manual_requests": 2_000,
        "manual_requests": 1_000,
        "preparation": 2_000,
        "independent_proof": 9_000,
        "native_claims": 1_000,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure", ["own", "inner", "close", "dispose", "external", "object_reader"]
)
async def test_only_ended_owned_read_is_a_safe_deadline(monkeypatch, capsys, failure):
    from nexus.ops.pending_probe import ReadProbeDeadline, bounded_probe

    deadline = asyncio.timeout(None)
    import threading

    entered = asyncio.Event()
    release = threading.Event()
    drained = asyncio.Event()
    event_loop = asyncio.get_running_loop()

    @asynccontextmanager
    async def begin():
        try:
            yield SimpleNamespace(execute=AsyncMock(), info={})
        finally:
            if failure == "close":
                raise OSError("close")

    async def dispose():
        if failure == "dispose":
            raise OSError("dispose")

    async def peek(*args, **kwargs):
        if failure == "object_reader":
            from nexus.market.object_store import _run_object_io

            def block():
                event_loop.call_soon_threadsafe(entered.set)
                try:
                    release.wait(10)
                finally:
                    event_loop.call_soon_threadsafe(drained.set)

            return await _run_object_io(block)
        entered.set()
        if failure == "inner":
            raise TimeoutError("driver")
        await asyncio.Event().wait()

    monkeypatch.setattr(host, "peek_manual_request", peek)
    monkeypatch.setattr(
        host,
        "session_factory",
        lambda _: SimpleNamespace(
            begin=begin,
            kw={
                "bind": SimpleNamespace(
                    dispose=dispose,
                    pool=SimpleNamespace(checkedout=lambda: 0) if failure == "own" else None,
                )
            },
        ),
    )
    monkeypatch.setattr(host, "artifact_read_scope", lambda _: nullcontext())
    monkeypatch.setattr(host, "evidence_read_scope", lambda _: nullcontext())
    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={"agent_paper_manual_enabled": True, "agent_paper_account_id": account}
    )
    task = asyncio.create_task(
        bounded_probe(lambda: host.manual_work_pending(settings, account_id=account), deadline)
    )
    await entered.wait()
    if failure != "inner":
        deadline.reschedule(asyncio.get_running_loop().time())
    if failure == "external":
        task.cancel()
    if failure == "own":
        assert isinstance(await task, ReadProbeDeadline)
    else:
        with pytest.raises(
            {
                "inner": TimeoutError,
                "object_reader": TimeoutError,
                "external": asyncio.CancelledError,
                "close": OSError,
                "dispose": OSError,
            }[failure]
        ) as raised:
            await task
        if failure != "external":
            if failure == "object_reader":
                release.set()
                await asyncio.wait_for(drained.wait(), 3)
            detail = _timeout_fields(raised.value, capsys)
            assert detail["timer_expired"] is (failure != "inner")
            assert detail["interrupted"] is (failure != "inner")
            assert detail["cleanup_confirmed"] is (failure == "object_reader")
            assert detail["same_cancel"] is (failure == "object_reader")
            assert detail["active_readers"] is (failure == "object_reader")
            assert detail["pool_idle"] is detail["drain_ms"] is None


def _timeout_fields(error, capsys):
    loop._emit_agent_paper_unknown_failure(
        "inspect", datetime.now(UTC), error=error, inspection_site="pending_work"
    )
    captured = capsys.readouterr().err
    assert "private-" not in captured
    return json.loads(captured)["pending_probe_timeout"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "closed",
        "busy",
        "late_borrower",
        "unavailable",
        "invalid",
        "late",
        "second_cancel",
        "idle_reader_busy_pool",
        "idle_reader_unknown_pool",
        "idle_reader_closed_pool",
    ],
)
async def test_reader_drain_requires_proven_pool_and_never_reuses_a_result(
    monkeypatch, pending_read, capsys, case
):
    from nexus.ops import pending_probe

    session, read = pending_read
    timer = asyncio.timeout(None)
    started = asyncio.Event()
    active = not case.startswith("idle_reader")
    reads = 0
    reader = SimpleNamespace(is_alive=lambda: active)
    monkeypatch.setattr(pending_probe, "track_object_readers", lambda: nullcontext([reader]))

    @asynccontextmanager
    async def begin():
        yield session

    def checkedout():
        if case in {"unavailable", "idle_reader_unknown_pool"}:
            raise OSError("private-pool")
        if case == "invalid":
            return False
        # Simulate disposal clearing an outstanding checkout from the old statistics.
        if engine.pool is old_pool:
            return int(case in {"busy", "idle_reader_busy_pool"})
        return int(case == "late_borrower")

    old_pool = SimpleNamespace(checkedout=Mock(side_effect=checkedout))

    async def dispose():
        engine.pool = SimpleNamespace(checkedout=Mock(return_value=0))

    engine = SimpleNamespace(pool=old_pool, dispose=AsyncMock(side_effect=dispose))
    factory = SimpleNamespace(begin=begin, kw={"bind": engine})
    monkeypatch.setattr(host, "session_factory", lambda _: factory)

    async def peek(*args, **kwargs):
        nonlocal reads
        reads += 1
        host.probe_stage("independent_proof")
        probe_independent_proof_step("terminal_proof")
        probe_terminal_proof_step("member_route")
        started.set()
        await asyncio.Event().wait()

    def finish():
        nonlocal active
        active = False

    if case == "late":
        monkeypatch.setattr(pending_probe, "_READER_DRAIN_SECONDS", 0.0)
    original = pending_probe._drain_readers

    async def drain(readers, deadline):
        assert deadline == timer.when()
        if case == "closed":
            asyncio.get_running_loop().call_soon(finish)
        if case == "second_cancel":
            asyncio.get_running_loop().call_soon(task.cancel)
        return await original(readers, deadline)

    observe = AsyncMock(side_effect=drain)
    monkeypatch.setattr(pending_probe, "_drain_readers", observe)
    task = asyncio.create_task(pending_probe.bounded_probe(lambda: read(peek), timer))
    await asyncio.wait_for(started.wait(), 2)
    timer.reschedule(asyncio.get_running_loop().time())
    if case == "idle_reader_closed_pool":
        result = await task
        assert isinstance(result, pending_probe.ReadProbeDeadline)
        assert result.reader_drain_ms is None
    elif case == "closed":
        result = await task
        assert isinstance(result, pending_probe.ReadProbeDeadline)
        assert result.cleanup_ms >= 0
        assert not active and 0 <= result.reader_drain_ms <= 500
        assert result.terminal_proof_step == "member_route"
        loop._emit_pending_read_deadline(result)
        assert json.loads(capsys.readouterr().err)["reader_drain_ms"] == result.reader_drain_ms
    elif case == "second_cancel":
        with pytest.raises(asyncio.CancelledError):
            await task
    else:
        with pytest.raises(TimeoutError) as raised:
            await task
        detail = _timeout_fields(raised.value, capsys)
        assert detail["timer_expired"] and detail["same_cancel"]
        assert detail["active_readers"] is active
        expected = {
            "busy": False,
            "idle_reader_busy_pool": False,
            "late_borrower": False,
            "late": True,
        }
        assert detail["pool_idle"] is expected.get(case)
        assert detail["cleanup_ms"] >= 0
        assert (detail["drain_ms"] is not None) is (case == "late")
        assert "independent_proof" in detail["read_phase_ms"]
    assert reads == 1
    engine.dispose.assert_awaited_once()
    assert old_pool.checkedout.call_count == (
        1
        if case
        in {"busy", "unavailable", "invalid", "idle_reader_busy_pool", "idle_reader_unknown_pool"}
        else 2
    )
    engine.pool.checkedout.assert_not_called()
    assert observe.await_count == int(case in {"closed", "second_cancel", "late"})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "normal",
        "idle",
        "queued",
        "external",
        "second_cancel",
        "replaced_cancel",
        "read_failed",
        "session_failed",
        "dispose_failed",
        "driver_timeout",
        "drain_timeout",
        "swallowed_cancel",
        "borrowed_connection",
        "borrowed_before_disposal",
        "unknown_pool",
    ],
)
async def test_only_own_deadline_after_a_confirmed_dispose_can_pause(
    monkeypatch, pending_read, case, capsys
):
    from nexus.ops.pending_probe import ReadProbeDeadline, bounded_probe

    session, read = pending_read
    timer = asyncio.timeout(None)
    entered, release = asyncio.Event(), asyncio.Event()
    closes = []

    @asynccontextmanager
    async def begin():
        yield session
        if case == "session_failed":
            raise OSError("session close")

    async def peek(*args, **kwargs):
        host.probe_stage("native_claims")
        if case == "read_failed":
            raise ValueError("read failed")
        return None if case == "idle" else object()

    async def dispose():
        closes.append(asyncio.current_task())
        entered.set()
        try:
            await release.wait()
        except asyncio.CancelledError:
            if case != "swallowed_cancel":
                raise
        if case == "dispose_failed":
            raise OSError("dispose")
        if case == "driver_timeout":
            raise TimeoutError("driver")

    async def probe():
        try:
            return await read(peek)
        except asyncio.CancelledError:
            if case == "replaced_cancel":
                raise asyncio.CancelledError from None
            raise

    pool = (
        None
        if case == "unknown_pool"
        else SimpleNamespace(
            checkedout=lambda: int(
                case == "borrowed_connection" or (case == "borrowed_before_disposal" and not closes)
            )
        )
    )
    factory = SimpleNamespace(begin=begin, kw={"bind": SimpleNamespace(dispose=dispose, pool=pool)})
    monkeypatch.setattr(host, "session_factory", lambda _: factory)
    if case in {"drain_timeout", "swallowed_cancel"}:
        monkeypatch.setattr(host, "_DISPOSE_DRAIN_SECONDS", 0.0)
    task = asyncio.create_task(bounded_probe(probe, timer))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        if case == "external":
            task.cancel()
        elif case != "normal":
            timer.reschedule(asyncio.get_running_loop().time())
            while not timer.expired():
                await asyncio.sleep(0)
            await asyncio.sleep(0)  # Deliver the first cancellation before any second one.
            if case == "second_cancel":
                task.cancel()
        if case not in {"drain_timeout", "swallowed_cancel"}:
            release.set()
        if case == "normal":
            assert await task is True
        elif case in {"idle", "queued"}:
            result = await task
            assert isinstance(result, ReadProbeDeadline)
            assert result.stage == "native_claims"
            assert "engine_dispose" in dict(result.read_phase_ms)
        else:
            with pytest.raises(
                {
                    "external": asyncio.CancelledError,
                    "second_cancel": asyncio.CancelledError,
                    "dispose_failed": OSError,
                }.get(case, TimeoutError)
            ) as raised:
                await task
            if case == "replaced_cancel":
                detail = _timeout_fields(raised.value, capsys)
                assert detail["timer_expired"] and detail["cleanup_confirmed"]
                assert not detail["same_cancel"]
                assert detail["drain_ms"] is None
        assert len(closes) == 1 and closes[0].done()
    finally:
        release.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "finish",
    [
        "queued",
        "unknown",
        "due_failed",
        "publish_failed",
        "pause_guard_rejected",
        "monitor_unknown",
        "deferred_wrong_job",
        "callbacks_missing",
        "pause_heartbeat_failed",
        "resume_monitor_unknown",
        "resume_heartbeat_failed",
        "resume_publish_failed",
    ],
)
async def test_recovery_reinspects_new_day_before_one_dispatch(monkeypatch, capsys, finish):
    from datetime import timedelta

    from unit.ops.test_agent_paper_loop import snapshot

    account, request = uuid4(), uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={"agent_paper_manual_enabled": True, "agent_paper_account_id": account}
    )
    from nexus.agents.research_stages.formal_defer import FormalStageGrantBusy

    job, other, scope = uuid4(), uuid4(), uuid4()
    notice = FormalStageGrantBusy(
        scope_id=scope, run_id=uuid4(), stage=2, claim=SimpleNamespace(job_id=job)
    )
    base = datetime(2026, 10, 12, 15, tzinfo=UTC)
    logs, heartbeats, actions = [], [], []
    elapsed = 0
    clock_shift = timedelta()
    cycles = 0
    attempts = 0
    busy = True
    timer = None
    real_bounded = loop.bounded_probe

    @asynccontextmanager
    async def begin():
        try:
            yield SimpleNamespace(execute=AsyncMock(), info={})
        finally:
            logs.append("closed")

    monkeypatch.setattr(
        host,
        "session_factory",
        lambda _: SimpleNamespace(
            begin=begin,
            kw={
                "bind": SimpleNamespace(
                    dispose=AsyncMock(), pool=SimpleNamespace(checkedout=lambda: 0)
                )
            },
        ),
    )
    monkeypatch.setattr(host, "artifact_read_scope", lambda _: nullcontext())
    monkeypatch.setattr(host, "evidence_read_scope", lambda _: nullcontext())

    async def owned_probe(read, owned):
        nonlocal timer
        timer = owned
        return await real_bounded(read, owned)

    monkeypatch.setattr(loop, "bounded_probe", owned_probe)

    async def peek(*args, **kwargs):
        nonlocal attempts, elapsed, clock_shift
        attempts += 1
        logs.append("peek")
        if attempts <= 2:
            host.probe_stage("independent_proof")
            probe_independent_proof_step("terminal_proof")
            probe_terminal_proof_step(
                "sec_baseline_storage_read_timeout"
                if finish == "pause_guard_rejected"
                else "private-deadline-field"
            )
            elapsed += 15
            timer.reschedule(asyncio.get_running_loop().time())
            await asyncio.Event().wait()
        clock_shift = timedelta(days=1)
        return object()

    monkeypatch.setattr(host, "peek_manual_request", peek)

    async def due(*args):
        logs.append("due")
        if finish == "due_failed":
            raise ValueError("MANUAL_RESULT_UNKNOWN")

    monkeypatch.setattr(formal_intraday_intent, "due_intent", due)

    async def inspect():
        nonlocal cycles
        logs.append("inspect")
        cycles += 1
        now = base + timedelta(seconds=elapsed) + clock_shift
        if finish == "deferred_wrong_job":
            return snapshot(
                now=now,
                cycle_id=scope,
                cycle_status="researching",
                research_job_status="running" if cycles == 2 else "queued",
                research_job_id=other if cycles > 2 else job,
            )
        if cycles == 1:
            return snapshot(now=now, cycle_status="completed", cycle_slot_at=base.replace(hour=14))
        return snapshot(
            now=now,
            manual_research_only=True,
            manual_pending_request_id=request,
            manual_pending_status="unknown" if finish == "unknown" else "queued",
        )

    async def sleep(seconds):
        nonlocal elapsed
        elapsed += seconds

    async def heartbeat(_):
        heartbeats.append(elapsed)
        if (finish, attempts) in {("pause_heartbeat_failed", 1), ("resume_heartbeat_failed", 3)}:
            raise OSError("private heartbeat failure")

    async def record(notice):
        logs.append("pause" if notice else "ready")
        if notice and finish == "pause_guard_rejected":
            raise ValueError("HOST_READ_PROBE_STATE_INVALID")
        if (notice and finish == "publish_failed") or (
            notice is None and finish == "resume_publish_failed"
        ):
            raise OSError("commit unconfirmed")

    async def execute(action, state):
        if finish == "deferred_wrong_job":
            actions.append((action, state.research_job_id))
            raise notice
        actions.append((action, state.manual_pending_request_id, state.now.date()))
        return loop.AgentPaperLoopAction.STOP_REQUESTED

    def monitor_busy():
        nonlocal busy
        if busy:
            logs.append("busy")
            busy = False
            return True
        return False

    async def check_work(*, paused):
        assert paused is ("pause" in logs)
        return await host.manual_work_pending(settings, account_id=account)

    result = await loop.run_foreground_loop(
        inspect=inspect,
        execute=execute,
        heartbeat=heartbeat,
        sleep=sleep,
        wake_for_pending_work=lambda: check_work(paused=False),
        recheck_paused_work=lambda: check_work(paused=True),
        kick_monitor=lambda _: logs.append("kick"),
        monitor_busy=monitor_busy,
        note_busy_monitor=lambda _: logs.append("noted"),
        monitor_confirmed=lambda: finish != "monitor_unknown"
        and not (finish == "resume_monitor_unknown" and attempts > 2),
        record_probe=None if finish == "callbacks_missing" else record,
        deferred_lease_remaining=AsyncMock(return_value=15),
        clock=lambda: base + timedelta(seconds=elapsed) + clock_shift,
        monotonic=lambda: elapsed,
    )
    assert logs.index("busy") < logs.index("noted") < logs.index("peek")
    assert "kick" not in logs[logs.index("busy") + 1 : logs.index("peek")]
    assert max(b - a for a, b in zip(heartbeats, heartbeats[1:], strict=False)) <= 15
    if finish == "queued":
        assert logs.count("pause") == 2 and logs.index("ready") > logs.index("due")
        assert logs[logs.index("ready") - 1] == "inspect"
        assert actions == [
            (loop.AgentPaperLoopAction.TRIGGER_MANUAL, request, (base + timedelta(days=1)).date())
        ]
        assert result == loop.AgentPaperLoopAction.STOP_REQUESTED
    elif finish == "deferred_wrong_job":
        assert actions == [(loop.AgentPaperLoopAction.RUN_RESEARCH_JOB, job)]
        assert logs.count("pause") == 2 and "ready" not in logs
        assert result == loop.AgentPaperLoopAction.STOP_RESULT_UNKNOWN
    else:
        assert not actions and logs.count("ready") == int(finish == "resume_publish_failed")
        assert result == loop.AgentPaperLoopAction.STOP_RESULT_UNKNOWN

    failure_steps = {
        "callbacks_missing": "callbacks_unavailable",
        "monitor_unknown": "pause_monitor_confirmation",
        "pause_heartbeat_failed": "pause_heartbeat",
        "publish_failed": "pause_record",
        "pause_guard_rejected": "pause_record",
        "resume_monitor_unknown": "resume_monitor_confirmation",
        "resume_heartbeat_failed": "resume_heartbeat",
        "resume_publish_failed": "resume_record",
    }
    if finish in failure_steps:
        stderr = capsys.readouterr().err
        diagnostics = [json.loads(line) for line in stderr.splitlines()]
        (diagnostic,) = [
            event for event in diagnostics if event["event"] == "agent_paper_loop_failure"
        ]
        assert "private-deadline-field" not in stderr
        assert diagnostic["inspection_site"] == "pending_work"
        assert diagnostic.get("pending_probe_step") == failure_steps[finish], diagnostic
        if finish in {
            "callbacks_missing",
            "monitor_unknown",
            "pause_heartbeat_failed",
            "publish_failed",
            "pause_guard_rejected",
        }:
            deadline = diagnostic["pending_read_deadline"]
            assert deadline["stage"] == "independent_proof"
            assert 0 <= deadline["stage_ms"] <= deadline["elapsed_ms"]
            assert deadline["independent_proof_step"] == "terminal_proof"
            if finish == "pause_guard_rejected":
                assert deadline["terminal_proof_step"] == "sec_baseline_storage_read_timeout"
            else:
                assert "terminal_proof_step" not in deadline
        else:
            assert "pending_read_deadline" not in diagnostic
        if finish == "pause_guard_rejected":
            assert diagnostic["pending_probe_code"] == "HOST_READ_PROBE_STATE_INVALID"
        else:
            assert "pending_probe_code" not in diagnostic
        assert "commit unconfirmed" not in json.dumps(diagnostic)
        assert "private heartbeat failure" not in json.dumps(diagnostic)
        assert "private-deadline-field" not in json.dumps(diagnostic)


@pytest.mark.asyncio
async def test_wake_then_failed_snapshot_never_dispatches_or_logs_inputs(
    pending_read, monkeypatch, capsys
):
    from nexus.ops.pending_probe import trace

    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={"agent_paper_manual_enabled": True, "agent_paper_account_id": account}
    )
    wake = host.ManualWake()
    wake.remember_idle((account,), start=host.monotonic())
    monkeypatch.setattr(
        host, "_wake_signal", AsyncMock(side_effect=[host._LOCAL_TIMEOUT, (account,)])
    )
    assert await wake.poll(settings, account)

    async def fail(*args, **kwargs):
        assert trace.get() is None
        raise ValueError("private-input")

    monkeypatch.setattr(host, "peek_manual_request", fail)

    async def inspect():
        return await host.inspect_manual_queue(
            settings,
            account_id=account,
            snapshot=loop.AgentPaperLoopSnapshot(now=datetime.now(UTC)),
            wake=wake,
        )

    execute = AsyncMock()
    with pytest.raises(ValueError, match="private-input"):
        await loop.run_foreground_loop(
            inspect=inspect, execute=execute, sleep=AsyncMock(), heartbeat=AsyncMock()
        )
    execute.assert_not_awaited()
    assert not wake.idle
    logs = capsys.readouterr().err
    assert "private-input" not in logs and str(account) not in logs
    event = json.loads(logs)
    assert event["inspection_site"] == "snapshot" and "attempt_tag" not in event
    assert event["pending_work_phase"] == "manual_requests"
    assert event["wake_reason"] == "local_timeout"
    assert set(event["queue_ms"]) == {"wake_signal", "history_transaction", "engine_dispose"}
    assert all(ms >= 0 for ms in event["queue_ms"].values())
