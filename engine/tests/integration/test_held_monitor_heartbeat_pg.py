"""A held monitor's liveness must not depend on a concurrent account scan."""

import asyncio
import os
import socket
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from nexus.ops import agent_paper_loop as loop
from nexus.ops import astra_intake
from nexus.ops import split_process as split
from nexus.ops.astra_intake import NO_RELOAD, SUBSCRIPTION, Intake
from nexus.ops.heartbeat_diagnostics import heartbeat_failure_fields
from nexus.ops.split_observation import seal_loss
from nexus.paper import host_probe_state as gate
from nexus.paper.manual_host_exit import record_host_exit
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.runtime import WorkerHeartbeat
from nexus.persistence.session import session_factory
from nexus.settings import AgentRuntimeMode, EngineSettings
from sqlalchemy import func, select, text, update

LOST = "RESEARCH_PROCESS_UNAVAILABLE"


@asynccontextmanager
async def _host(url, *, mode=LOST, age=1, published=True, identity="d" * 64):
    account, operation = uuid4(), uuid4()
    settings = EngineSettings(
        database_url=url,
        release_revision="a" * 40,
        agent_paper_account_id=account,
        agent_paper_manual_enabled=True,
        agent_paper_cycle_enabled=True,
        agent_paper_formal_model_config_id=uuid4(),
        agent_paper_candidate_batch_id=uuid4(),
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        openai_reasoning_model=loop.SDK_ASTRA_MODEL,
        openai_extraction_model=loop.SDK_ASTRA_MODEL,
        agent_daily_budget_usd=Decimal("43"),
        provider_jobs_enabled=False,
    )
    bare = f"agent-paper-loop-{operation}"
    worker, version = loop.agent_paper_host_identity(settings, worker_id=bare, account_id=account)
    factory = session_factory(settings)
    try:
        async with factory.begin() as db:
            started = await db.scalar(select(func.clock_timestamp())) - timedelta(seconds=age)
            shared = dict(
                worker=worker,
                started=started.isoformat(),
                version=version,
                stage_ms=0,
                elapsed_ms=0,
                operation_id=str(operation),
                recorded_at=started.isoformat(),
            )
            if mode == "monitor":
                state = gate.MonitorOnlyState(
                    **shared,
                    consecutive=1,
                    total=1,
                    stage="monitor_only_startup",
                    reason=gate.MONITOR_REASON,
                    admitting=False,
                )
                await gate._store_state(db, account, state, gate.MONITOR_SCHEMA, same=False)
            else:
                state = gate.ResearchOnlyState(
                    **shared,
                    consecutive=0,
                    total=0,
                    stage="research_only_startup",
                    reason="RESEARCH_ONLY_ACTIVE",
                    clean_stop="a" * 64,
                    source_hold="b" * 64,
                    sealed_history="c" * 64,
                    notifications_allowed=False,
                    split_identity=identity,
                )
                gate._append_bark_hold(db, account, operation, state.sealed_history)
                await gate._store_state(db, account, state, gate.RESEARCH_SCHEMA, same=False)
        args = dict(
            settings=settings,
            worker_id=bare,
            started_at=started,
            account_id=account,
            seen_at=started,
        )
        if published:
            await loop.heartbeat_agent_paper_loop(**args)
        if mode not in {"monitor", "active"}:
            intake = Intake(account, worker, started, version, settings)
            await intake.change(reason=mode)
            state = intake.held
        async with factory.begin() as db:
            assert await gate.latest_probe_state(db, account) == state
            args.update(
                expected_hold=state,
                verify_held_activation=lambda: None,
                seen_at=await db.scalar(select(func.clock_timestamp())),
            )
        yield factory, args
    finally:
        await factory.kw["bind"].dispose()


async def _snapshot(factory, args):
    async with factory.begin() as db:
        h = args["expected_hold"]
        return (
            await db.execute(
                select(WorkerHeartbeat.__table__).where(WorkerHeartbeat.worker_id == h.worker)
            )
        ).one()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [LOST, "monitor"])
async def test_held_heartbeat_advances_under_scan_lock(migrated_database_url, mode):
    async with _host(migrated_database_url, mode=mode) as (factory, args):
        account = args["account_id"]
        initial = await _snapshot(factory, args)
        async with factory.begin() as scan:
            await lock_portfolio_account(scan, account)
            async with asyncio.timeout(2):
                await loop.heartbeat_agent_paper_loop(**args)
            assert await gate.latest_probe_state(scan, account) == args["expected_hold"]
            with pytest.raises(gate.HostSendHeld):
                await gate.require_host_send(scan, account, native_research=True)
        actual = await _snapshot(factory, args)
        assert actual.seen_at > initial.seen_at
        assert dict(actual._mapping) == dict(initial._mapping, seen_at=args["seen_at"])


@pytest.mark.asyncio
async def test_restricted_monitor_observes_the_database_clock_under_scan_lock(
    migrated_database_url,
):
    async with _host(migrated_database_url, mode="monitor", age=15) as (factory, args):
        initial = await _snapshot(factory, args)
        async with factory.begin() as scan:
            await lock_portfolio_account(scan, args["account_id"])
            before = await scan.scalar(select(func.clock_timestamp()))
            async with asyncio.timeout(2):
                await loop.heartbeat_agent_paper_loop(**{**args, "seen_at": None})
            after = await scan.scalar(select(func.clock_timestamp()))
            assert await gate.latest_probe_state(scan, args["account_id"]) == args["expected_hold"]
        actual = await _snapshot(factory, args)
        assert initial.seen_at < before <= actual.seen_at <= after
        assert dict(actual._mapping) == dict(initial._mapping, seen_at=actual.seen_at)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode", ["active", LOST, "missing", "no_activation", "unpublished", "stale"]
)
async def test_database_clock_never_creates_or_reactivates_a_monitor(migrated_database_url, mode):
    async with _host(
        migrated_database_url,
        mode=mode if mode in {"active", LOST} else "monitor",
        age=45 if mode == "stale" else 1,
        published=mode != "unpublished",
    ) as (factory, args):
        if mode == "missing":
            args["expected_hold"] = None
        if mode == "no_activation":
            args["verify_held_activation"] = None
        args["seen_at"] = None
        async with factory.begin() as db:
            previous = (await db.execute(select(WorkerHeartbeat.__table__))).all()
        with pytest.raises(ValueError, match=gate.INVALID):
            await loop.heartbeat_agent_paper_loop(**args)
        async with factory.begin() as db:
            assert (await db.execute(select(WorkerHeartbeat.__table__))).all() == previous


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad",
    [
        "ended",
        "no_activation",
        "activation_rejected",
        "other_live",
        "stale",
        "wrong_head",
        "changed",
        "hold_writer",
        "wrong_start",
        "future",
        "equal",
        "backwards",
    ],
)
async def test_held_heartbeat_does_not_revive_or_repair_invalid_scope(migrated_database_url, bad):
    async with _host(migrated_database_url, mode="monitor", age=45 if bad == "stale" else 1) as (
        factory,
        args,
    ):
        account = args["account_id"]
        held = args["expected_hold"]
        async with factory.begin() as db:
            if bad == "ended":
                await record_host_exit(
                    db,
                    worker_id=held.worker,
                    started_at=args["started_at"],
                    process_version=held.version,
                )
            if bad == "wrong_head":
                await db.execute(
                    update(WorkerHeartbeat)
                    .where(WorkerHeartbeat.worker_id == held.worker)
                    .values(migration_head="wrong")
                )
            if bad == "changed":
                await gate._store_state(
                    db,
                    account,
                    held.model_copy(update={"elapsed_ms": 1}),
                    gate.MONITOR_SCHEMA,
                    same=True,
                    expected=held,
                )
        if bad == "other_live":
            await loop.heartbeat_agent_paper_loop(
                **{**args, "worker_id": f"agent-paper-loop-{uuid4()}", "expected_hold": None}
            )
        if bad == "no_activation":
            args["verify_held_activation"] = None
        if bad == "activation_rejected":

            def reject():
                raise ValueError("ACTIVATION_REJECTED")

            args["verify_held_activation"] = reject
        if bad == "wrong_start":
            args["started_at"] -= timedelta(milliseconds=1)
        if bad == "future":
            args["seen_at"] += timedelta(minutes=2)
        if bad == "equal":
            args["seen_at"] = args["started_at"]
        if bad == "backwards":
            args["seen_at"] = args["started_at"] - timedelta(milliseconds=1)
        prior = await _snapshot(factory, args)
        async with factory.begin() as blocker:
            if bad == "hold_writer":
                await blocker.execute(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:scope,0))"),
                    {"scope": gate._SEND_SCOPE + str(account)},
                )
            async with asyncio.timeout(2):
                with pytest.raises(ValueError):
                    await loop.heartbeat_agent_paper_loop(**args)
        assert await _snapshot(factory, args) == prior


@pytest.mark.asyncio
async def test_non_split_astra_holds_still_serialize_with_the_account(
    migrated_database_url, monkeypatch
):
    from unittest.mock import AsyncMock

    from nexus.paper import target_service

    async with _host(migrated_database_url, mode=NO_RELOAD, identity=None) as (_, args):
        lock = AsyncMock(wraps=target_service.lock_portfolio_account)
        monkeypatch.setattr(target_service, "lock_portfolio_account", lock)
        await loop.heartbeat_agent_paper_loop(**args)
        lock.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [LOST, "monitor"])
async def test_held_monitor_fence_rejects_a_concurrent_close(migrated_database_url, mode):
    from sqlalchemy.exc import DBAPIError

    async with _host(migrated_database_url, mode=mode) as (factory, args):
        if mode == "monitor":
            args["seen_at"] = None
        before = await _snapshot(factory, args)
        held = args["expected_hold"]
        async with factory.begin() as closing:
            await record_host_exit(
                closing,
                worker_id=held.worker,
                started_at=before.started_at,
                process_version=before.process_version,
            )
            async with asyncio.timeout(2):
                with pytest.raises(DBAPIError) as raised:
                    await loop.heartbeat_agent_paper_loop(**args)
                assert raised.value.orig.sqlstate == "55P03"
        assert await _snapshot(factory, args) == before


@pytest.mark.asyncio
async def test_held_heartbeat_rechecks_the_live_set_and_excludes_pause_changes(
    migrated_database_url, monkeypatch
):
    async with _host(migrated_database_url) as (factory, args):
        initial = await _snapshot(factory, args)
        verified = gate.verify_research_only_binding
        observed = False

        async def inject(db, state):
            nonlocal observed
            await verified(db, state)
            async with factory.begin() as other:
                # _store_state must be excluded even without the account lock.
                assert (
                    await other.scalar(
                        text("SELECT pg_try_advisory_xact_lock(hashtextextended(:scope,0))"),
                        {"scope": gate._SEND_SCOPE + str(args["account_id"])},
                    )
                    is False
                )
            await loop.heartbeat_agent_paper_loop(
                **{**args, "worker_id": f"agent-paper-loop-{uuid4()}", "expected_hold": None}
            )
            observed = True

        monkeypatch.setattr(gate, "verify_research_only_binding", inject)
        with pytest.raises(ValueError):
            await loop.heartbeat_agent_paper_loop(**args)
        assert observed and await _snapshot(factory, args) == initial


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [LOST, "monitor"])
async def test_competing_pulse_cannot_replace_the_read_heartbeat(migrated_database_url, mode):
    from threading import Event

    reached, release = Event(), Event()

    def first_activation():
        reached.set()
        assert release.wait(5)

    async with _host(migrated_database_url, mode=mode) as (factory, args):
        async with factory.begin() as db:
            newer = None if mode == "monitor" else await db.scalar(select(func.clock_timestamp()))
        delayed = asyncio.create_task(
            loop.heartbeat_agent_paper_loop(
                **{**args, "seen_at": newer, "verify_held_activation": first_activation}
            )
        )
        try:
            assert await asyncio.to_thread(reached.wait, 3)
            await loop.heartbeat_agent_paper_loop(**args)
        finally:
            release.set()
        # Even a later timestamp cannot overwrite work based on a stale row.
        with pytest.raises(ValueError, match=gate.INVALID) as error:
            await delayed
        assert heartbeat_failure_fields(error.value)["heartbeat_refusal"] == "row_changed"
        assert (await _snapshot(factory, args)).seen_at == args["seen_at"]


@pytest.mark.asyncio
async def test_read_committed_binding_uses_current_row_and_clock(migrated_database_url):
    async with _host(migrated_database_url) as (factory, args):
        hold = args["expected_hold"]
        async with factory.begin() as reader:
            cached = await reader.scalar(select(WorkerHeartbeat))
            assert cached.seen_at < args["seen_at"]
            await loop.heartbeat_agent_paper_loop(**args)
            await gate.verify_research_only_binding(reader, hold)
            assert cached.seen_at == args["seen_at"]
            async with factory.begin() as writer:
                await writer.execute(
                    update(WorkerHeartbeat).values(
                        seen_at=func.clock_timestamp() + timedelta(minutes=1)
                    )
                )
            with pytest.raises(ValueError, match=gate.INVALID):
                await gate.verify_research_only_binding(reader, hold)


@pytest.mark.asyncio
async def test_monitor_pulse_cannot_publish_a_missing_host(migrated_database_url):
    async with _host(migrated_database_url, mode="monitor", published=False) as (factory, args):
        with pytest.raises(ValueError, match=gate.INVALID):
            await loop.heartbeat_agent_paper_loop(**args)
        async with factory.begin() as db:
            assert await db.scalar(select(WorkerHeartbeat)) is None


@pytest.mark.performance
@pytest.mark.asyncio
async def test_disclosure_transaction_spans_the_heartbeat_deadline(migrated_database_url):
    """Keep the account busy for longer than the reported 18.58 s capture."""
    async with _host(migrated_database_url) as (factory, args):
        loop_clock = asyncio.get_running_loop().time
        async with factory.begin() as scan:
            await lock_portfolio_account(scan, args["account_id"])
            start = loop_clock()
            for step in (0, 10, 20):
                await asyncio.sleep(max(0, start + step - loop_clock()))
                args["seen_at"] = await scan.scalar(select(func.clock_timestamp()))
                async with asyncio.timeout(2):
                    await loop.heartbeat_agent_paper_loop(**args)
                assert (await _snapshot(factory, args)).seen_at == args["seen_at"]
                assert (
                    await gate.latest_probe_state(scan, args["account_id"]) == args["expected_hold"]
                )
            assert loop_clock() - start >= 20


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,db_clock", [("monitor", True), ("monitor", False), (LOST, False)])
@pytest.mark.parametrize("timing", ["BEFORE", "AFTER"])
async def test_pulse_rolls_back_if_old_heartbeat_expires_inside_update(
    migrated_database_url, timing, mode, db_clock
):
    """Statement start and even RETURNING can predate the end of a slow write."""
    async with _host(migrated_database_url, mode=mode, age=27) as (factory, args):
        if db_clock:
            args["seen_at"] = None
        initial = await _snapshot(factory, args)
        async with factory.begin() as db:
            # Sequence advances survive rollback and prove the actual UPDATE
            # started while fresh, then crossed the boundary in PostgreSQL.
            await db.execute(text("CREATE SEQUENCE pulse_crossed"))
            await db.execute(
                text("""
                CREATE FUNCTION delay_pulse() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF clock_timestamp() >= OLD.seen_at + interval '30 seconds' THEN
                        RAISE EXCEPTION 'test did not enter trigger in time';
                    END IF;
                    PERFORM pg_sleep_until(OLD.seen_at + interval '30.05 seconds');
                    PERFORM nextval('pulse_crossed');
                    RETURN NEW;
                END $$""")
            )
            await db.execute(
                text(
                    f"CREATE TRIGGER pause_pulse {timing} UPDATE ON worker_heartbeats "
                    "FOR EACH ROW EXECUTE FUNCTION delay_pulse()"
                )
            )
        with pytest.raises(ValueError, match=gate.INVALID) as error:
            await loop.heartbeat_agent_paper_loop(**args)
        assert heartbeat_failure_fields(error.value)["heartbeat_refusal"] == "previous_expired"
        assert (await _snapshot(factory, args)) == initial
        async with factory.begin() as db:
            assert await db.scalar(text("SELECT is_called FROM pulse_crossed")) is True


@asynccontextmanager
async def _managed(url, tmp_path, monkeypatch, *, reason=NO_RELOAD, new_slot=True, age=1):
    # Two process identities sharing real status files, a private socket and
    # the PostgreSQL marker. No process launch or external activation required.
    parent, pid = os.getpid(), os.getpid() + 1
    process = SimpleNamespace(**vars(os))
    process.getppid = lambda: parent
    monkeypatch.setattr(split, "os", process)
    binding = {"nonce": str(uuid4())}
    monkeypatch.setattr(split.Spec, "binding", lambda *_: binding)
    async with _host(url, mode="active", identity=split.digest(binding), age=age) as (
        factory,
        args,
    ):
        state = args["expected_hold"]
        intake = Intake(
            args["account_id"], state.worker, args["started_at"], state.version, args["settings"]
        )
        activation = SimpleNamespace(
            attempt_id=state.operation_id,
            directory=tmp_path,
            verify_research_runtime=split.activation_owner,
        )
        spec = split.Spec(
            activation, intake.settings, intake.account, uuid4(), intake.started, parent
        )
        owner = split.Supervisor(spec)
        owner.pid = pid
        owner.identity = state.split_identity
        owner.proc = SimpleNamespace(exitcode=None)
        owner.ready.set()
        ours, theirs = socket.socketpair()
        owner.link = split.Link(ours, owner.receive)
        split._save(spec.path.with_suffix(".binding"), binding, first=True)
        owner.report("running")
        owner.active = True
        process.getpid = lambda: pid
        child = split.ResearchLink(spec, theirs)
        child.start.set()

        def use_child(enabled):
            process.getpid = lambda: pid if enabled else parent
            monkeypatch.setattr(split, "_child", child if enabled else None)

        try:
            use_child(True)
            if reason:
                await intake.change(reason=reason, new_slot=new_slot)
                args["expected_hold"] = intake.held
            args["verify_held_activation"] = activation.verify_research_runtime
            yield factory, args, intake, owner, use_child
        finally:
            child.link.close()
            owner.link.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(("reason", "slot"), [(NO_RELOAD, True), (SUBSCRIPTION, False)])
async def test_admission_pulse_under_scan_lock_across_handoff(
    migrated_database_url, tmp_path, monkeypatch, reason, slot
):
    async with _managed(
        migrated_database_url, tmp_path, monkeypatch, reason=reason, new_slot=slot
    ) as (factory, args, intake, owner, use_child):
        before = await _snapshot(factory, args)
        async with factory.begin() as scan:
            await lock_portfolio_account(scan, intake.account)
            async with asyncio.timeout(3):
                use_child(False)
                with pytest.raises(ValueError, match=LOST):
                    await loop.heartbeat_agent_paper_loop(**args, held_supervisor=owner)
                use_child(True)
                await loop.heartbeat_agent_paper_loop(**args)
                now = await _snapshot(factory, args)
                assert dict(now._mapping) == dict(before._mapping, seen_at=args["seen_at"])
                args["seen_at"] = await scan.scalar(select(func.clock_timestamp()))
                use_child(False)
                owner.revoke()
                assert await seal_loss(intake, owner.identity) == intake.held
                with pytest.raises(ValueError, match=LOST):
                    await loop.heartbeat_agent_paper_loop(**args, held_supervisor=owner)
                owner.report("held")
                use_child(True)
                with pytest.raises(ValueError, match=LOST):
                    await loop.heartbeat_agent_paper_loop(**args)
                assert await _snapshot(factory, args) == now
                use_child(False)
                await loop.heartbeat_agent_paper_loop(**args, held_supervisor=owner)
                assert dict((await _snapshot(factory, args))._mapping) == dict(
                    before._mapping, seen_at=args["seen_at"]
                )
                assert await gate.latest_probe_state(scan, intake.account) == intake.held
                assert intake.held.next_slot_only is slot
                with pytest.raises(gate.HostSendHeld):
                    await gate.require_host_send(scan, intake.account, native_research=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad", ["ended", "expired", "changed", "wrong_activation", "no_child", "binding"]
)
async def test_admission_pulse_rejects_bad_binding(
    migrated_database_url, tmp_path, monkeypatch, bad
):
    async with _managed(
        migrated_database_url, tmp_path, monkeypatch, age=27 if bad == "expired" else 1
    ) as (factory, args, intake, owner, use_child):
        async with factory.begin() as db:
            if bad == "ended":
                await record_host_exit(
                    db,
                    worker_id=intake.worker,
                    started_at=intake.started,
                    process_version=intake.version,
                )
            elif bad == "expired":
                await db.execute(
                    text("SELECT pg_sleep_until(:deadline)"),
                    {"deadline": intake.started + timedelta(seconds=30.05)},
                )
                args["seen_at"] = await db.scalar(select(func.clock_timestamp()))
            elif bad == "changed":
                await gate._store_state(
                    db,
                    intake.account,
                    intake.held.model_copy(update={"next_slot_only": False}),
                    gate.ASTRA_SCHEMA,
                    same=True,
                    expected=intake.held,
                )
            elif bad == "wrong_activation":
                args["verify_held_activation"] = lambda: None
            elif bad == "no_child":
                use_child(False)
            elif bad == "binding":
                split._save(owner.spec.path.with_suffix(".binding"), {"nonce": "changed"})
        before = await _snapshot(factory, args)
        async with factory.begin() as scan:
            await lock_portfolio_account(scan, intake.account)
            async with asyncio.timeout(2):
                with pytest.raises(ValueError):
                    await loop.heartbeat_agent_paper_loop(**args)
        assert await _snapshot(factory, args) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("release", [True, False])
async def test_revoked_child_cannot_finish_queued_admission_change(
    migrated_database_url, tmp_path, monkeypatch, release
):
    async with _managed(
        migrated_database_url, tmp_path, monkeypatch, reason=SUBSCRIPTION if release else None
    ) as (factory, args, intake, owner, use_child):
        async with factory.begin() as fence:
            await gate._host_send_fence(fence, intake.account)
            at = await fence.scalar(select(func.clock_timestamp()))
            proof = astra_intake.runtime.NoReloadConfirmation(at, at + timedelta(minutes=5), True)
            monkeypatch.setattr(astra_intake, "local_confirmation", lambda: proof)
            intake.attempted = at
            storing = asyncio.Event()

            async def waiting(*args, **kwargs):
                storing.set()
                return await gate._store_state(*args, **kwargs)

            monkeypatch.setattr(astra_intake, "_store_state", waiting)
            task = asyncio.create_task(
                intake.publish(factory, reason=None if release else NO_RELOAD, verified=proof)
            )
            await asyncio.wait_for(storing.wait(), timeout=2)
            assert not task.done()
            use_child(False)
            owner.revoke()
            use_child(True)
        with pytest.raises(ValueError, match=LOST):
            await asyncio.wait_for(task, timeout=2)
        async with factory.begin() as db:
            assert await gate.latest_probe_state(db, intake.account) == args["expected_hold"]


@pytest.mark.asyncio
async def test_reusing_intake_hold_drains_earlier_child_pulse(
    migrated_database_url, tmp_path, monkeypatch
):
    async with _managed(migrated_database_url, tmp_path, monkeypatch) as (
        factory,
        _,
        intake,
        owner,
        use_child,
    ):
        async with asyncio.timeout(4):
            async with factory.begin() as earlier:
                await gate._host_send_fence(earlier, intake.account)
                use_child(False)
                owner.revoke()
                handoff = asyncio.create_task(seal_loss(intake, owner.identity))
                while not await earlier.scalar(
                    text("""
                    SELECT EXISTS (
                        SELECT 1 FROM pg_locks WHERE locktype='advisory'
                          AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
                    )
                """)
                ):
                    if handoff.done():
                        pytest.fail("handoff returned before child drained")
                    await asyncio.sleep(0.02)
            assert await handoff == intake.held


async def _restricted_marker(factory, args, kind, fault):
    from nexus.audit.service import append_audit_event
    from nexus.paper.manual_unknown_hold import ACTION
    from nexus.paper.synthesis_live_hold import HOLD_ACTION, READY_ACTION

    source = args["expected_hold"]
    account = args["account_id"]
    common = dict(source.model_dump(), total=1, consecutive=1)
    started = args["started_at"]
    events = []
    if kind == "rejected":
        marker = gate.ResearchOnlyState(
            **common
            | dict(reason=gate.DENY_REASON, stage="manual_requests", pause_outcome="rejected")
        )
        schema = gate.RESEARCH_SCHEMA
    elif kind == "manual":
        marker = gate.ManualUnknownResearchHold(
            **common
            | dict(
                reason="MANUAL_RESEARCH_CLOSED_UNKNOWN",
                stage="manual_unknown",
                request_id=str(uuid4()),
                proof_hash="5" * 64,
            )
        )
        schema = gate.MANUAL_UNKNOWN_SCHEMA
        events.append((ACTION, marker))
    elif kind == "saturation":
        marker = gate.SaturatedResearchOnlyState(
            **common
            | dict(
                reason=gate.SATURATION_REASON,
                stage="independent_proof",
                saturation_probe_id=str(uuid4()),
            )
        )
        schema = gate.RESEARCH_SCHEMA
        events.append((gate._SATURATION_AUDIT, marker))
    else:
        waiting = gate.SynthesisTimeoutResearchHold(
            **common
            | dict(
                reason="PORTFOLIO_SYNTHESIS_CLOSED_TIMEOUT",
                stage="synthesis_timeout",
                phase="waiting",
                cycle_id=str(uuid4()),
                run_id=str(uuid4()),
                job_id=str(uuid4()),
                proof_hash="7" * 64,
                transport_finished_at=started.isoformat(),
                lease_expires_at=started.isoformat(),
            )
        )
        marker = waiting.model_copy(
            update=dict(
                phase="sec_ready",
                total=2,
                recorded_at=(started + timedelta(milliseconds=2)).isoformat(),
            )
        )
        schema = gate.SYNTHESIS_TIMEOUT_SCHEMA
        events.extend([(HOLD_ACTION, waiting), (READY_ACTION, marker)])
    async with factory.begin() as db:
        await gate._store_state(
            db,
            account,
            marker if fault != "changed" else marker.model_copy(update={"elapsed_ms": 42}),
            schema,
            same=True,
            expected=source,
        )
        if fault == "missing":
            events = events[1:]
        if fault == "duplicate":
            events.append(events[-1])
        for action, event in events:
            await append_audit_event(
                db,
                actor_id=gate._actor(account),
                action=action,
                schema_version=schema,
                occurred_at=datetime.fromisoformat(event.recorded_at)
                + timedelta(seconds=int(fault == "late")),
                payload={"state": event.model_dump(mode="json")},
            )
    args["expected_hold"] = marker


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "fault"),
    [
        (kind, fault)
        for kind in ("rejected", "manual", "saturation", "sec_ready")
        for fault in ("good", "changed", "stale", "missing", "duplicate", "late")
        if kind != "rejected" or fault in ("good", "changed", "stale")
    ],
)
async def test_restricted_pause_under_scan_lock(
    migrated_database_url, tmp_path, monkeypatch, kind, fault
):
    async with _managed(
        migrated_database_url, tmp_path, monkeypatch, reason=None, age=40 if fault == "stale" else 1
    ) as (factory, args, intake, _, _):
        await _restricted_marker(factory, args, kind, fault)
        before = await _snapshot(factory, args)
        checked = False
        verify = gate._verify_scanning_pause

        async def check_fence(db, account, state):
            nonlocal checked
            async with factory.begin() as publisher:
                assert not await publisher.scalar(
                    text("SELECT pg_try_advisory_xact_lock(hashtextextended(:scope,0))"),
                    {"scope": gate._SEND_SCOPE + str(account)},
                )
            checked = True
            await verify(db, account, state)

        monkeypatch.setattr(gate, "_verify_scanning_pause", check_fence)
        async with factory.begin() as scan:
            await lock_portfolio_account(scan, intake.account)
            marker = await gate.latest_probe_state(scan, intake.account)
            rows = select(gate.AuditEvent.__table__).order_by(gate.AuditEvent.event_seq)
            audits = (await scan.execute(rows)).all()
            async with asyncio.timeout(2):
                if fault == "good":
                    await loop.heartbeat_agent_paper_loop(**args)
                    assert checked
                    assert dict((await _snapshot(factory, args))._mapping) == dict(
                        before._mapping, seen_at=args["seen_at"]
                    )
                else:
                    with pytest.raises(ValueError):
                        await loop.heartbeat_agent_paper_loop(**args)
                    assert await _snapshot(factory, args) == before
            assert await gate.latest_probe_state(scan, intake.account) == marker
            assert (await scan.execute(rows)).all() == audits
            with pytest.raises(gate.HostSendHeld):
                await gate.require_host_send(scan, intake.account, native_research=True)
