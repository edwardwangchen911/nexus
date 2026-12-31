import asyncio
import json
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from nexus.market.object_store import ObjectIOSlotUnavailable, ProviderObjectIOUnavailable
from nexus.monitoring import durable_sec_host
from nexus.ops import monitor_disclosure_refresh as refresh
from nexus.ops.monitor_disclosure_refresh import refresh_disclosure_observations
from nexus.settings import EngineSettings


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled,formal", [(False, True), (True, False)])
async def test_disabled_or_legacy_has_no_database_or_provider_io(tmp_path, enabled, formal):
    account = uuid4()
    settings = EngineSettings().model_copy(
        update={
            "agent_paper_cycle_enabled": enabled,
            "agent_paper_account_id": account,
            "agent_paper_formal_model_config_id": uuid4() if formal else None,
        }
    )
    result = await refresh_disclosure_observations(
        settings,
        account_id=account,
        calendar_authority_id=uuid4(),
        scheduled_at=datetime(2026, 10, 9, 14, tzinfo=UTC),
        environment={},
        repo_root=tmp_path,
    )
    assert result["status"] == "disabled"
    assert result["provider_requests"] == result["model_requests"] == 0
    assert result["execution_locked"] is True
    assert not tuple(tmp_path.iterdir())


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["account", "bucket", "store"])
async def test_invalid_scope_rejected_before_io(tmp_path, fault):
    account = uuid4()
    settings = EngineSettings().model_copy(
        update={
            "agent_paper_cycle_enabled": True,
            "agent_paper_account_id": account,
            "agent_paper_formal_model_config_id": uuid4(),
            "database_url": "postgresql+asyncpg://synthetic:synthetic@127.0.0.1:55440/unused",
            "object_store_endpoint": "https://unapproved.invalid",
        }
    )
    result = await refresh_disclosure_observations(
        settings,
        account_id=uuid4() if fault == "account" else account,
        calendar_authority_id=uuid4(),
        scheduled_at=datetime(2026, 10, 9, 14, 1 if fault == "bucket" else 0, tzinfo=UTC),
        environment={"SEC_CONTACT": "test@example.invalid"},
        repo_root=tmp_path,
    )
    assert result["status"] == "blocked"
    assert result["provider_requests"] == result["model_requests"] == 0
    assert (
        result["reason"]
        == {
            "account": "MONITOR_SCOPE_INVALID",
            "bucket": "MONITOR_REFRESH_BUCKET_UNAVAILABLE",
            "store": "SEC_INDEX_LOCAL_STORE_REQUIRED",
        }[fault]
    )
    assert not tuple(tmp_path.iterdir())


@pytest.mark.parametrize(
    "receipt,extra,expected",
    [
        (None, None, None),
        ("history-result.json", 2, 4),
        ("history-failure.json", 1, 3),
        ("history-failure.json", 3, None),
    ],
)
def test_listed_request_count_requires_exact_separate_attempt_receipt(
    tmp_path, receipt, extra, expected
):
    import json

    from nexus.ops.monitor_disclosure_refresh import _request_count

    (tmp_path / "result.json").write_text(json.dumps({"requests": 2}))
    if receipt:
        (tmp_path / receipt).write_text(json.dumps({"requests": extra}))
    assert _request_count(tmp_path, listed_history=True) == expected
    assert _request_count(tmp_path) == 2


def test_reuse_budget_covers_default_host_preparation_and_scan():
    from inspect import signature

    from nexus.monitoring.host import MONITOR_WORK_BUDGET_SECONDS, PriceMonitorCoordinator
    from nexus.ops.monitor_disclosure_refresh import REUSE_MAX_AGE_SECONDS, TOTAL_TIMEOUT_SECONDS

    parameters = signature(PriceMonitorCoordinator).parameters
    preparation = parameters["preparation_timeout_seconds"].default
    scan = parameters["timeout_seconds"].default
    assert TOTAL_TIMEOUT_SECONDS <= preparation
    assert (preparation, scan) == (240.0, 90.0)
    assert 0 < REUSE_MAX_AGE_SECONDS <= 15
    assert MONITOR_WORK_BUDGET_SECONDS == 285.0
    assert REUSE_MAX_AGE_SECONDS + MONITOR_WORK_BUDGET_SECONDS <= 300


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure_point,failure_code",
    [
        ("scope", "TIMEOUT"),
        ("claim", "VALIDATION_REJECTED"),
        ("collect", "TIMEOUT"),
        ("receipt", "TIMEOUT"),
        ("receipt", "OBJECT_IO_SATURATED"),
        ("receipt", "OBJECT_IO_DEADLINE_EXCEEDED"),
        ("receipt", "UNEXPECTED_EXCEPTION"),
        ("cleanup", "OS_ERROR"),
    ],
)
async def test_refresh_reports_the_fixed_failure_point(
    tmp_path, monkeypatch, capsys, failure_point, failure_code
):
    account = uuid4()
    bucket = datetime(2026, 10, 9, 14, tzinfo=UTC)
    settings = EngineSettings(
        agent_paper_cycle_enabled=True,
        agent_paper_account_id=account,
        agent_paper_formal_model_config_id=uuid4(),
        database_url="postgresql+asyncpg://localhost/nexus_test_monitor",
        object_store_endpoint="http://127.0.0.1:9000",
    )
    secret = "private-provider-canary"
    instrument, identity, capture, operation = uuid4(), uuid4(), uuid4(), uuid4()
    receipts = []

    async def dispose():
        if failure_point == "cleanup":
            raise OSError(secret)

    async def clock(_statement):
        return bucket

    class Factory:
        kw = {"bind": SimpleNamespace(dispose=dispose)}

        def __call__(self):
            return nullcontext(SimpleNamespace(begin=nullcontext, scalar=clock))

    async def scope(*_args, **_kwargs):
        if failure_point == "scope":
            raise TimeoutError(secret)
        return bucket, (instrument,)

    async def claim(*_args, **_kwargs):
        if failure_point == "claim":
            raise ValueError(secret)
        return {
            "archive_dir": str(tmp_path / "archive"),
            "operation_id": str(operation),
            "identity_snapshot_id": str(identity),
            "durable_sec": failure_point == "collect",
            "issuer_cik": "0000320193",
        }

    async def collect(*_args, **_kwargs):
        if failure_point == "receipt" and failure_code != "TIMEOUT":
            archive = tmp_path / "archive"
            archive.mkdir()
            (archive / "result.json").write_text(json.dumps({"requests": 2}))
        return {"snapshot_id": str(capture), "provider_requests": 2}

    pending_deadlines = []

    def capture_deadline(seconds):
        deadline = asyncio.timeout(seconds)
        pending_deadlines.append(deadline)
        return deadline

    async def collect_durable(*_args, **kwargs):
        progress = kwargs.get("on_phase")
        if progress is not None:
            progress("archive_sources")
            progress("issuer_lock")
        pending_deadlines[-1].reschedule(asyncio.get_running_loop().time())
        await asyncio.Event().wait()

    if failure_point == "collect":
        monkeypatch.setattr(refresh, "asyncio", SimpleNamespace(timeout=capture_deadline))
        monkeypatch.setattr(
            "nexus.ops.durable_sec_index_local.collect_durable_index", collect_durable
        )

    async def read_capture(*_args, **_kwargs):
        if failure_point == "receipt":
            if failure_code == "TIMEOUT":
                raise TimeoutError(secret)
            if failure_code == "UNEXPECTED_EXCEPTION":
                raise RuntimeError(secret)
            raise ProviderObjectIOUnavailable(failure_code)
        return (
            SimpleNamespace(id=capture, revision="test-hash"),
            SimpleNamespace(
                instrument_id=instrument,
                issuer_cik="0000320193",
                identity_snapshot_id=identity,
                received_at=bucket,
            ),
        )

    async def append_receipt(_session, *, action, payload, **_kwargs):
        receipts.append((action, payload["status"], payload["provider_requests"]))

    monkeypatch.setattr(refresh, "session_factory", lambda _settings: Factory())
    monkeypatch.setattr(refresh, "account_transaction_turn", lambda _settings: nullcontext())
    monkeypatch.setattr(refresh, "_scope", scope)
    monkeypatch.setattr(refresh, "_claim", claim)
    monkeypatch.setattr(refresh, "collect_index", collect)
    monkeypatch.setattr(refresh, "_capture", read_capture)
    monkeypatch.setattr(refresh, "configured_exhibit_store", lambda _session: None)
    monkeypatch.setattr(refresh, "append_audit_event", append_receipt)
    action = refresh_disclosure_observations(
        settings,
        account_id=account,
        calendar_authority_id=uuid4(),
        scheduled_at=bucket,
        environment={},
        repo_root=tmp_path,
    )
    if failure_point == "cleanup":
        with pytest.raises(OSError, match=secret):
            await action
        assert receipts == [(refresh.RESULT, "refreshed", 2)]
    else:
        result = await action
        assert result["status"] == ("blocked" if failure_point == "receipt" else "unknown")
        if failure_point == "receipt":
            expected_count = None if failure_code == "TIMEOUT" else 2
            assert result["provider_requests"] == expected_count
            assert result["items"][0]["reason"] == "SEC_INDEX_REFRESH_FAILED"
            assert receipts == [(refresh.RESULT, "failed", expected_count)]
        else:
            assert result["provider_requests"] == (0 if failure_point == "claim" else None)
        if failure_point == "collect":
            assert result["reason"] == "SEC_INDEX_REFRESH_TIMEOUT"
            assert receipts == []
        assert result["model_requests"] == 0 and result["job_created"] is False
        assert result["execution_locked"] is True
    observed = capsys.readouterr()
    assert secret not in observed.out + observed.err
    failure, *committed = (json.loads(line) for line in observed.err.splitlines())
    if failure_point == "receipt":
        (receipt,) = committed
        assert receipt.pop("account_turn_wait_ms") >= 0
        assert receipt.pop("receipt_transaction_ms") >= 0
        assert receipt == {
            "event": "research.monitor.disclosure_failure_receipt_committed",
            "operation_id": str(operation),
            "scheduled_at": bucket.isoformat(),
        }
        assert failure.pop("operation_id") == str(operation)
        assert failure.pop("receipt_phase") == "originals"
        for field in ("receipt_account_turn_ms", "receipt_db_clock_ms", "receipt_phase_elapsed_ms"):
            assert failure.pop(field) >= 0
    else:
        assert not committed
        if failure_point == "collect":
            assert failure.pop("operation_id") == str(operation)
            assert failure.pop("collection_phase") == "issuer_lock"
            assert failure.pop("collection_phase_elapsed_ms") >= 0
            assert failure.pop("collection_elapsed_ms") >= 0
    assert failure == {
        "event": "research.monitor.disclosure_refresh_failed",
        "scheduled_at": bucket.isoformat(),
        "failure_point": failure_point,
        "failure_code": failure_code,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault,restricted,exit_fails,continue_bucket",
    [
        (ObjectIOSlotUnavailable(), False, False, True),
        (ProviderObjectIOUnavailable("OBJECT_IO_DEADLINE_EXCEEDED"), False, False, True),
        (ObjectIOSlotUnavailable(), True, False, True),
        (ObjectIOSlotUnavailable(), True, True, False),
        (ProviderObjectIOUnavailable("OBJECT_IO_SATURATED"), True, False, False),
        (ProviderObjectIOUnavailable("OBJECT_IO_DEADLINE_EXCEEDED"), True, False, False),
    ],
    ids=[
        "ordinary-no-slot",
        "ordinary-deadline",
        "restricted-no-slot",
        "restricted-transaction-exit-failed",
        "restricted-unproven-no-slot",
        "restricted-deadline",
    ],
)
async def test_issuer_identity_unavailable_at_claim(
    tmp_path, monkeypatch, fault, restricted, exit_fails, continue_bucket
):
    account, unavailable, next_issuer, identity, capture_id = (uuid4() for _ in range(5))
    bucket = datetime(2026, 10, 9, 14, tzinfo=UTC)
    rule = SimpleNamespace(instrument_id=unavailable, effective_at=bucket, created_at=bucket)
    settings = EngineSettings(
        agent_paper_cycle_enabled=True,
        agent_paper_account_id=account,
        agent_paper_formal_model_config_id=uuid4(),
        database_url="postgresql+asyncpg://localhost/nexus_test_monitor",
        object_store_endpoint="http://127.0.0.1:9000",
    )
    calendar = uuid4()
    worker = "restricted-worker" if restricted else None
    expected_probe = SimpleNamespace(worker=worker) if restricted else None
    collected = []
    receipts = []
    discoveries = []
    reached_fault = False

    async def noop(*args, **kwargs):
        return None

    async def clock(_statement):
        return bucket

    async def active(*_args):
        return "active"

    async def unavailable_identity(*_args):
        nonlocal reached_fault
        reached_fault = True
        raise fault

    @asynccontextmanager
    async def begin():
        yield
        if reached_fault and exit_fails:
            raise ValueError("synthetic transaction close failure")

    class Factory:
        kw = {"bind": SimpleNamespace(dispose=noop)}

        def __call__(self):
            return nullcontext(SimpleNamespace(begin=begin, scalar=clock))

    async def scope(*_args, **_kwargs):
        return bucket, (unavailable, next_issuer)

    async def claim(session, instrument_id, **_kwargs):
        if instrument_id == unavailable:
            return await durable_sec_host.claim_refresh(
                session,
                rule=rule,
                now=bucket,
                scheduled=bucket,
                repo_root=tmp_path,
                contact="example@example.invalid",
                restricted_scope=(worker, calendar) if restricted else None,
            )
        return {
            "archive_dir": str(tmp_path / "next"),
            "operation_id": str(uuid4()),
            "identity_snapshot_id": str(identity),
            "issuer_cik": "0001730168",
        }

    async def collect(_settings, **kwargs):
        collected.append(kwargs["archive_dir"])
        return {"snapshot_id": str(capture_id), "provider_requests": 1}

    async def read_capture(*_args, **_kwargs):
        return (
            SimpleNamespace(id=capture_id, revision="hash"),
            SimpleNamespace(
                instrument_id=next_issuer,
                issuer_cik="0001730168",
                identity_snapshot_id=identity,
                received_at=bucket,
            ),
        )

    async def receipt(_session, *, action, payload, **_kwargs):
        receipts.append((action, payload["issuer_cik"]))

    async def discovery(_session, *, instrument_id, expected_probe, **_kwargs):
        assert expected_probe is not None and expected_probe.worker == worker
        discoveries.append(instrument_id)
        return SimpleNamespace(id=uuid4())

    monkeypatch.setattr(durable_sec_host, "_lock", noop)
    monkeypatch.setattr(durable_sec_host, "rule_state", active)
    monkeypatch.setattr(durable_sec_host, "current_identity", unavailable_identity)
    monkeypatch.setattr(durable_sec_host, "record_restricted_discovery", discovery)
    monkeypatch.setattr(refresh, "session_factory", lambda _: Factory())
    monkeypatch.setattr(refresh, "account_transaction_turn", lambda _: nullcontext())
    monkeypatch.setattr(refresh, "_scope", scope)
    monkeypatch.setattr(refresh, "_claim", claim)
    monkeypatch.setattr(refresh, "collect_index", collect)
    monkeypatch.setattr(refresh, "_capture", read_capture)
    monkeypatch.setattr(refresh, "configured_exhibit_store", lambda _: None)
    monkeypatch.setattr(refresh, "append_audit_event", receipt)

    result = await refresh_disclosure_observations(
        settings,
        account_id=account,
        calendar_authority_id=calendar,
        scheduled_at=bucket,
        repo_root=tmp_path,
        environment={},
        restricted_worker=worker,
        expected_probe=expected_probe,
    )
    if not continue_bucket:
        assert result["reason"] == "SEC_INDEX_REFRESH_UNAVAILABLE"
        assert result["provider_requests"] == result["model_requests"] == 0
        assert collected == receipts == discoveries == []
        return
    assert [item["status"] for item in result["items"]] == ["unknown", "refreshed"]
    assert result["provider_requests"] == 1 and result["model_requests"] == 0
    assert collected == [tmp_path / "next"]
    assert receipts == [(refresh.RESULT, "0001730168")]
    assert discoveries == ([next_issuer] if restricted else [])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    ["turn_entry", "session_entry", "transaction_entry", "rollback", "busy_cleanup", "operation"],
)
async def test_refresh_transaction_distinguishes_operation_from_boundary_errors(
    monkeypatch, failure
):
    operation_error = ValueError("same error text")
    boundary_error = ValueError("same error text")
    called = []

    @asynccontextmanager
    async def boundary(name):
        if failure == f"{name}_entry":
            raise boundary_error
        try:
            yield SimpleNamespace(begin=lambda: boundary("transaction"))
        except (ValueError, refresh._RefreshAccountLockBusy):
            if name == "transaction" and failure in {"rollback", "busy_cleanup"}:
                raise boundary_error from None
            raise

    async def operation(_session):
        called.append(True)
        if failure == "busy_cleanup":
            raise refresh._RefreshAccountLockBusy
        raise operation_error

    async def unexpected_retry(_delay):
        pytest.fail("unconfirmed transaction exit must not retry")

    monkeypatch.setattr(refresh, "account_transaction_turn", lambda _settings: boundary("turn"))
    monkeypatch.setattr(refresh.asyncio, "sleep", unexpected_retry)
    if failure == "operation":
        with pytest.raises(ValueError) as raised:
            await refresh._refresh_transaction(
                lambda: boundary("session"), EngineSettings(), operation
            )
        assert raised.value is operation_error
    else:
        with pytest.raises(RuntimeError, match="SEC_REFRESH_TRANSACTION_UNCONFIRMED") as raised:
            await refresh._refresh_transaction(
                lambda: boundary("session"), EngineSettings(), operation
            )
        assert raised.value.__cause__ is boundary_error
    assert bool(called) is (not failure.endswith("_entry"))


@pytest.mark.asyncio
@pytest.mark.parametrize("age_us,reuse", [(15_000_000, True), (15_000_001, False), (-1, False)])
async def test_sec_reuse_boundary_never_reclaims_existing_bucket(
    tmp_path, monkeypatch, age_us, reuse
):
    from unittest.mock import AsyncMock

    from nexus.research import durable_sec_index_storage

    scheduled = datetime(2026, 10, 9, 14, tzinfo=UTC)
    now = scheduled + timedelta(seconds=30)
    identity = uuid4()
    rule = SimpleNamespace(
        id=uuid4(),
        account_id=uuid4(),
        instrument_id=uuid4(),
        issuer_cik="0000000001",
        created_at=scheduled,
        effective_at=scheduled,
    )
    index = SimpleNamespace(
        instrument_id=rule.instrument_id,
        issuer_cik=rule.issuer_cik,
        identity_snapshot_id=identity,
        received_at=now - timedelta(microseconds=age_us),
        entries=(),
    )
    monkeypatch.setattr(durable_sec_host, "_lock", AsyncMock())
    monkeypatch.setattr(durable_sec_host, "rule_state", AsyncMock(return_value="active"))
    monkeypatch.setattr(durable_sec_host, "current_identity", AsyncMock(return_value=identity))
    monkeypatch.setattr(
        durable_sec_host, "latest_capture", AsyncMock(return_value=SimpleNamespace(id=uuid4()))
    )
    monkeypatch.setattr(durable_sec_host, "configured_exhibit_store", lambda _: object())
    monkeypatch.setattr(
        durable_sec_index_storage,
        "read_durable_index_capture",
        AsyncMock(return_value=(None, SimpleNamespace(index=index))),
    )
    # Only the existing claim lookup is available. No new capture can be written.
    session = SimpleNamespace(scalar=AsyncMock(return_value=uuid4()))
    result = await durable_sec_host.claim_refresh(
        session, rule=rule, now=now, scheduled=scheduled, repo_root=tmp_path, contact=None
    )
    assert result == (None if reuse else {"status": "already_claimed"})
    assert session.scalar.await_count == (0 if reuse else 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "claim,worker",
    [
        ({}, None),
        ({"durable_sec": True}, None),
        ({"durable_sec": True, "listed_history": True}, None),
        ({"durable_sec": True, "listed_history": False}, "restricted"),
        ({"durable_sec": True, "listed_history": False, "restricted_worker": "held"}, None),
    ],
)
async def test_other_receipts_keep_the_account_turn(claim, worker):
    from nexus.paper.account_transaction_turn import owns_account_turn

    settings = EngineSettings(
        database_url="postgresql+asyncpg://localhost/nexus_test_monitor",
        agent_paper_account_id=uuid4(),
    )
    async with refresh._timed_receipt_turn(settings, refresh._ReceiptTiming(), claim, worker):
        assert owns_account_turn(settings, asyncio.current_task())


@pytest.mark.asyncio
@pytest.mark.parametrize("busy", [False, True])
async def test_no_account_turn_for_a_claim_without_its_minimum_window(monkeypatch, busy):
    clock = [79 if busy else 80]
    deadline = SimpleNamespace(when=lambda: 90)
    turns = []
    timing = refresh._ClaimTiming(refresh.monotonic_ns(), ordinal=3)

    @asynccontextmanager
    async def turn(_):
        turns.append("enter")
        try:
            yield
        finally:
            turns.append("exit")

    async def miss(_):
        raise refresh._RefreshAccountLockBusy

    async def pause(seconds):
        assert seconds == 1 and turns == ["enter", "exit"]
        clock[0] += seconds

    monkeypatch.setattr(refresh, "account_transaction_turn", turn)
    monkeypatch.setattr(refresh, "get_running_loop", lambda: SimpleNamespace(time=lambda: clock[0]))
    monkeypatch.setattr(refresh, "asyncio", SimpleNamespace(sleep=pause))
    with pytest.raises(TimeoutError):
        await refresh._refresh_transaction(
            lambda: nullcontext(SimpleNamespace(begin=nullcontext)),
            EngineSettings.for_test(),
            miss,
            claim_deadline=deadline,
            timing=timing,
        )
    assert turns == (["enter", "exit"] if busy else [])
    report = timing.diagnostic()
    assert report["account_lock_misses"] == int(busy)
    assert report["claim_ordinal"] == 3 and report["claim_phase"] == "before_queue"
    assert report["batch_elapsed_ms"] >= report["claim_elapsed_ms"] >= 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "preclaim",
        "skipped",
        "candidate_unknown",
        "restricted",
        "claim",
        "commit",
        "no_receipt",
        "other_gap",
        "next_bucket",
        "scan_exit",
    ],
)
async def test_formal_hold_checks_only_quiet_disclosure_gap(tmp_path, monkeypatch, case):
    """Dec 30 15:05 UTC: two receipts, then a timeout at issuer three."""
    from unittest.mock import AsyncMock

    from nexus.monitoring.host import PriceMonitorCoordinator

    restricted = case == "restricted"
    bucket = (
        datetime(2026, 12, 30, 16, 50, tzinfo=UTC)
        if restricted
        else datetime(2026, 12, 30, 15, 5, tzinfo=UTC)
    )
    account, calendar, identity = uuid4(), uuid4(), uuid4()
    issuers = (uuid4(), uuid4(), uuid4())
    claims, receipts = [], []
    settings = EngineSettings(
        agent_paper_cycle_enabled=True,
        agent_paper_account_id=account,
        agent_paper_formal_model_config_id=uuid4(),
        database_url="postgresql+asyncpg://localhost/nexus_test_monitor",
        object_store_endpoint="http://127.0.0.1:9000",
    )

    @asynccontextmanager
    async def begin():
        yield
        if len(claims) == 3 and case == "commit":
            raise TimeoutError

    class Factory:
        kw = {"bind": SimpleNamespace(dispose=AsyncMock())}

        def __call__(self):
            return nullcontext(SimpleNamespace(begin=begin, scalar=AsyncMock(return_value=bucket)))

    def require_time(_deadline):
        if len(receipts) == 2 and case not in ("claim", "commit"):
            raise TimeoutError

    async def claim(_session, *, instrument_id, **kwargs):
        claims.append(instrument_id)
        if len(claims) == 3 and case == "claim":
            raise TimeoutError
        return {
            "operation_id": str(uuid4()),
            "identity_snapshot_id": str(identity),
            "archive_dir": str(tmp_path),
            "issuer_cik": "0000000001",
            "durable_sec": True,
            "listed_history": False,
        }

    async def read_capture(*args, snapshot_id, **kwargs):
        index = SimpleNamespace(
            instrument_id=claims[-1],
            issuer_cik="0000000001",
            identity_snapshot_id=identity,
            received_at=bucket,
        )
        return SimpleNamespace(id=snapshot_id, revision="hash"), SimpleNamespace(index=index)

    async def receipt(*args, **kwargs):
        receipts.append(uuid4())
        return SimpleNamespace(id=receipts[-1])

    monkeypatch.setattr(refresh, "session_factory", lambda _: Factory())
    monkeypatch.setattr(refresh, "account_transaction_turn", lambda _: nullcontext())
    monkeypatch.setattr(refresh, "_scope", AsyncMock(return_value=(bucket, issuers)))
    monkeypatch.setattr(refresh, "_require_claim_time", require_time)
    monkeypatch.setattr(refresh, "_claim", claim)
    monkeypatch.setattr(refresh, "_client", nullcontext)
    monkeypatch.setattr(refresh, "configured_exhibit_store", lambda _: None)
    monkeypatch.setattr(refresh, "append_audit_event", receipt)
    monkeypatch.setattr(
        "nexus.ops.durable_sec_index_local.collect_durable_index",
        AsyncMock(return_value={"snapshot_id": str(uuid4()), "provider_requests": 1}),
    )
    monkeypatch.setattr(
        "nexus.research.durable_sec_index_storage.read_durable_index_capture", read_capture
    )
    discoveries = AsyncMock(return_value=SimpleNamespace(id=uuid4()))
    monkeypatch.setattr(
        "nexus.monitoring.durable_sec_host.record_restricted_discovery", discoveries
    )
    disclosure = await refresh_disclosure_observations(
        settings,
        account_id=account,
        calendar_authority_id=calendar,
        scheduled_at=bucket,
        environment={},
        repo_root=tmp_path,
        managed_attempt=None if restricted else uuid4(),
        restricted_worker="monitor" if restricted else None,
    )
    assert disclosure["reason"] == "SEC_INDEX_REFRESH_TIMEOUT"
    assert len(receipts) == 2
    if restricted:
        assert disclosure["status"] == "unknown" and discoveries.await_count == 2
        assert claims == list(issuers[:2])
        assert all(
            item.get("check_id") and "receipt_id" not in item for item in disclosure["items"]
        )
        return
    discoveries.assert_not_awaited()
    from nexus.ops.research_monitor import _confirmed_sec_refreshes

    if case in ("claim", "commit"):
        assert disclosure["status"] == "unknown"
    else:
        assert disclosure["status"] == "partial"
        proofs = _confirmed_sec_refreshes(disclosure)
        assert [proof.instrument_id for proof in proofs] == list(issuers[:2])
        assert [proof.receipt_id for proof in proofs] == receipts
    assert [item["receipt_id"] for item in disclosure["items"]] == list(map(str, receipts))
    if case in ("claim", "commit"):
        assert claims == list(issuers)
        assert "claim_phase" not in disclosure and disclosure["provider_requests"] is None
    else:
        assert claims == list(issuers[:2])
        assert disclosure["claim_phase"] == "before_queue" and disclosure["provider_requests"] == 2
    if case == "no_receipt":
        del disclosure["items"][1]["receipt_id"]

    async def prepare(at):
        return refresh._result(
            "partial",
            scheduled_at=at.isoformat(),
            sources={"disclosure": disclosure, "price": {"status": "prepared"}},
            incomplete_sources=("disclosure", "price") if case == "other_gap" else ("disclosure",),
            official_candidates={
                "status": {"skipped": "skipped", "candidate_unknown": "unknown"}.get(
                    case, "observed"
                )
            },
            provider_requests=None
            if case == "candidate_unknown"
            else disclosure["provider_requests"],
        )

    @asynccontextmanager
    async def turn():
        yield
        if case == "scan_exit":
            raise TimeoutError

    async def scan():
        assert monitor.busy and not monitor.can_verify_formal_hold
        observed = bucket + timedelta(seconds=300 if case == "next_bucket" else 174)
        return refresh._result("scanned", observed_at=observed.isoformat())

    monitor = PriceMonitorCoordinator(scan, prepare=prepare, scan_turn=turn)
    assert monitor.kick(bucket)
    await monitor.close()
    assert not monitor.pause_confirmed
    assert monitor.can_verify_formal_hold is (case in ("preclaim", "skipped"))
    assert monitor.last_diagnostic == (
        "MONITOR_SCAN_TIMEOUT" if case == "scan_exit" else "MONITOR_OBSERVATIONS_INCOMPLETE"
    )
