"""Normal v5 lifecycle with isolated HTTP and durable native fault boundaries."""

import json
from datetime import timedelta
from decimal import Decimal

import httpx
import pytest
from integration import test_single_sol_request_pg as legacy
from nexus import worker
from nexus.ops import manual_paper
from nexus.ops.manual_paper_host import claim_configured_manual_request
from nexus.paper.manual_request import read_manual_request, require_manual_account_available
from nexus.paper.research_request import finish_research_request, prepare_research_request
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.manual_paper import ManualPaperRequest
from sqlalchemy import text


async def prepared_owner(url, tmp_path, monkeypatch, *, routine=False):
    factory, settings, store, ids, calendar, _ = await legacy.single_scope(
        url, tmp_path, monkeypatch
    )

    if routine:
        from nexus.monitoring.auto_increment_policy import enable_scope
        from sqlalchemy.ext.asyncio import AsyncSession

        async with factory.begin() as db:
            await db.execute(
                text("""
                CREATE FUNCTION fixture_clock.transaction_timestamp() RETURNS timestamptz
                LANGUAGE sql STABLE AS $$ SELECT fixture_clock.now() $$
            """)
            )
            for guard in ("auto_increment_scope_guard", "routine_budget_scope_guard"):
                await db.execute(
                    text(
                        f"ALTER FUNCTION public.{guard}() "
                        "SET search_path TO fixture_clock,pg_catalog,public"
                    )
                )

            scalar = AsyncSession.scalar

            async def fixture_scope_clock(session, statement, *args, **kwargs):
                if str(statement) == "SELECT pg_catalog.clock_timestamp()":
                    statement = text("SELECT clock_timestamp()")
                return await scalar(session, statement, *args, **kwargs)

            with monkeypatch.context() as clock:
                clock.setattr(AsyncSession, "scalar", fixture_scope_clock)
                await enable_scope(
                    db,
                    account_id=settings.agent_paper_account_id,
                    candidate_batch_id=settings.agent_paper_candidate_batch_id,
                )

    async def call(*args):
        return await manual_paper.run(settings, manual_paper.parser().parse_args(list(args)))

    policy = ("--admission-policy", "shared-budget")
    offer = await call("inspect-single-sol-intent", "--instrument-id", str(ids[0]), *policy)
    receipt = await call(
        "start-single-sol",
        "--instrument-id",
        str(ids[0]),
        "--idempotency-key",
        "lifecycle-v5",
        "--expected-intent-hash",
        offer.intent_hash,
        *policy,
    )
    async with factory.begin() as db:
        _, claimed = await claim_configured_manual_request(
            db, settings, request_id=receipt.request_id, calendar_authority_id=calendar
        )
        assert claimed
    async with factory.begin() as db:
        db.info["sec_exhibit_store"] = store
        if routine:
            db.info["engine_settings"] = settings
        view = await prepare_research_request(db, settings, request_id=receipt.request_id)
        assert view.status == "active" and len(view.research.members) == 1
    return factory, settings, store, receipt.request_id, view.research.members[0], call, offer


async def hold(db, run_id):
    return (
        await db.execute(
            text(
                "SELECT state,reserved_usd,settled_usd FROM agent_daily_budget_reservations "
                "WHERE run_id=:run"
            ),
            {"run": run_id},
        )
    ).one()


@pytest.mark.asyncio
async def test_new_shared_budget_owner_reuses_the_first_native_routine_scope(
    migrated_database_url, tmp_path, monkeypatch
):
    from nexus.agents.persistence import _shared_daily_budget_used
    from nexus.paper.research_request import database_now
    from nexus.paper.routine_budget import remaining, scope

    factory, settings, store, request_id, member, call, offer = await prepared_owner(
        migrated_database_url, tmp_path, monkeypatch, routine=True
    )
    sent, _ = legacy.install_sol_http(monkeypatch, store)
    try:
        async with factory.begin() as db:
            now = await database_now(db)
            guard = await scope(db, now.date())
            assert guard is not None
            assert await db.scalar(text("SELECT count(*) FROM single_sol_budget_scopes")) == 0
            left, credits = await remaining(db, guard, now=now)
            assert len(left) == 5 and not credits
            assert await hold(db, member.run_id) == ("reserved", Decimal("2.12192"), None)
            assert await _shared_daily_budget_used(db, business_date=now.date()) == Decimal(
                "2.12192"
            )
        assert await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        assert sent == ["research", "critique", "synthesis"]
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, request_id)
            view = await finish_research_request(db, row=row)
            assert view.status == "completed"
            now = await database_now(db)
            left, credits = await remaining(db, guard, now=now)
            assert len(left) == 5 and not credits
            state, reserved, settled = await hold(db, member.run_id)
            assert state == "settled" and 0 < settled <= reserved

        same_request = await call(
            "start-single-sol",
            "--instrument-id",
            str(member.instrument_id),
            "--idempotency-key",
            "lifecycle-v5",
            "--expected-intent-hash",
            offer.intent_hash,
            "--admission-policy",
            "shared-budget",
        )
        assert same_request.request_id == request_id and same_request.status == "completed"
        assert sent == ["research", "critique", "synthesis"]
        async with factory.begin() as db:
            assert (
                await db.scalar(text("SELECT count(*) FROM agent_daily_budget_reservations")) == 1
            )

        import asyncio

        from alembic import command
        from alembic.config import Config
        from sqlalchemy.exc import DBAPIError

        with pytest.raises(DBAPIError, match="ROUTINE_SHARED_SOL_DOWNGRADE_FORBIDDEN"):
            await asyncio.to_thread(
                command.downgrade, Config("engine/alembic.ini"), "0152_sec_saved_bucket_index"
            )
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, request_id)
            assert (await read_manual_request(db, row)).status == "completed"
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_unused_cancellation_releases_only_own_reserve_and_allows_new_intent(
    migrated_database_url, tmp_path, monkeypatch
):
    factory, settings, store, request_id, member, call, offer = await prepared_owner(
        migrated_database_url, tmp_path, monkeypatch
    )
    sent, _ = legacy.install_sol_http(monkeypatch, store)
    try:
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, request_id)
            view = await finish_research_request(db, row=row, cancel_unused=True)
            assert view.status == "unavailable" and view.research.members[0].usage_known
            assert await hold(db, member.run_id) == ("released", Decimal("2.12192"), None)
            assert await db.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 0
            assert await db.scalar(text("SELECT count(*) FROM single_sol_budget_credits")) == 0
            await require_manual_account_available(
                db,
                account_id=settings.agent_paper_account_id,
                now=await db.scalar(text("SELECT clock_timestamp()")),
            )
        from uuid import uuid4

        from nexus.api.auth import VerifiedServiceActor
        from nexus.api.routes.research import get_research_run

        async with factory() as db:
            await db.execute(text("SET TRANSACTION READ ONLY"))
            detail = await get_research_run(
                member.run_id,
                actor=VerifiedServiceActor(actor_id="test", request_id=uuid4(), key_id="test"),
                session=db,
            )
            data = json.loads(bytes(detail.body))["data"]
            assert data["run_id"] == str(member.run_id)
            assert data["status"] == "abstained" and data["intent"] is None
            assert data["abstention_reason"] == "manual_unused_research_cancelled"
            assert data["billing_mode"] == "platform_responses"
            trace = data["stage_trace"]
            assert trace["status"] == "verified"
            assert [stage["stage"] for stage in trace["stages"]] == [
                "research",
                "critique",
                "synthesis",
            ]
            for stage in trace["stages"]:
                assert stage["status"] == "unavailable" and stage["roles"] == []
                assert stage["input_tokens"] == stage["output_tokens"] == 0
                assert stage["input_hash"] is None and stage["frozen_inputs_hash"] is None
            assert await hold(db, member.run_id) == ("released", Decimal("2.12192"), None)
        next_offer = await call(
            "inspect-single-sol-intent",
            "--instrument-id",
            str(member.instrument_id),
            "--admission-policy",
            "shared-budget",
        )
        assert next_offer.intent_hash == offer.intent_hash
        assert not await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        assert sent == []
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("committed", [False, True])
async def test_authorization_ack_unknown_never_sends_or_releases_on_lease_expiry(
    migrated_database_url, tmp_path, monkeypatch, committed
):
    from nexus.agents.research_stages.executor import StagedCommitUnconfirmed
    from nexus.agents.research_stages.protocol import StagedProtocol
    from nexus.paper import research_request

    factory, settings, store, request_id, member, _, _ = await prepared_owner(
        migrated_database_url, tmp_path, monkeypatch
    )
    sent, _ = legacy.install_sol_http(monkeypatch, store)
    commit = StagedProtocol._commit
    injected = False
    original_error = RuntimeError("controlled authorization acknowledgement unavailable")

    async def lost(self, session, scope):
        nonlocal injected
        target = (
            not injected
            and await session.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 1
        )
        if target:
            injected = True
            if committed:
                await commit(self, session, scope)
            raise original_error
        await commit(self, session, scope)

    try:
        with monkeypatch.context() as fault:
            fault.setattr(StagedProtocol, "_commit", lost)
            with pytest.raises(
                StagedCommitUnconfirmed, match="AUTHORIZATION_COMMIT_UNCONFIRMED"
            ) as raised:
                await worker.run_agent_worker_once(
                    settings, job_ids=(member.job_id,), formal_stage_capacity=True
                )
        assert raised.value.__cause__ is original_error
        assert sent == [] and injected
        async with factory() as db:
            assert await hold(db, member.run_id) == ("reserved", Decimal("2.12192"), None)
            assert await db.scalar(
                text("SELECT count(*) FROM research_stage_authorization")
            ) == int(committed)
            assert await db.scalar(text("SELECT count(*) FROM research_stage_terminal")) == 0
            end = await db.scalar(text("SELECT expires_at FROM job_leases")) + timedelta(seconds=1)

        # Expiry alone cannot manufacture a zero-send or cleanup proof.
        async def expired(_db):
            return end

        monkeypatch.setattr(research_request, "database_now", expired)
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN|NO_ZERO_CALL_PROOF"):
            async with factory.begin() as db:
                row = await db.get(ManualPaperRequest, request_id)
                await finish_research_request(db, row=row, cancel_unused=True)
        async with factory() as db:
            row = await db.get(ManualPaperRequest, request_id)
            assert (await read_manual_request(db, row)).status == "active"
            assert await hold(db, member.run_id) == ("reserved", Decimal("2.12192"), None)
            assert await db.scalar(text("SELECT count(*) FROM research_stage_terminal")) == 0
            with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                await require_manual_account_available(db, account_id=row.account_id, now=end)
        assert sent == []
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("known", [True, False])
async def test_orphan_closes_original_stage_only_after_lease_and_keeps_unknown(
    migrated_database_url, tmp_path, monkeypatch, known
):
    from nexus.agents import platform_native
    from nexus.agents.research_stages import executor
    from nexus.agents.research_stages.proof import read_terminal_proof
    from nexus.paper import research_request
    from unit.agents.test_http_stage_lifecycle import Body, terminal
    from unit.agents.test_platform_usage import usage

    factory, settings, store, request_id, member, _, _ = await prepared_owner(
        migrated_database_url, tmp_path, monkeypatch
    )
    legacy.install_sol_http(monkeypatch, store)
    sends, clients = [], []

    def handle(request):
        sends.append(request)
        if not known:
            raise httpx.ReadTimeout("controlled timeout before terminal")
        value = terminal("incomplete")
        value["response"].update(model="gpt-6.1-sol", service_tier="default", usage=usage())
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            stream=Body(("data: " + json.dumps(value) + "\n\n").encode()),
        )

    def client():
        value = httpx.AsyncClient(transport=httpx.MockTransport(handle))
        clients.append(value)
        return value

    class VanishedWorker(BaseException):
        pass

    finalize = executor.execute_and_finalize_job

    async def vanished(session, **kwargs):
        if await session.scalar(text("SELECT count(*) FROM research_stage_cleanup")):
            raise VanishedWorker
        return await finalize(session, **kwargs)

    monkeypatch.setattr(platform_native, "native_http_client", client)
    try:
        with monkeypatch.context() as fault:
            fault.setattr(executor, "execute_and_finalize_job", vanished)
            with pytest.raises(VanishedWorker):
                await worker.run_agent_worker_once(
                    settings, job_ids=(member.job_id,), formal_stage_capacity=True
                )
        assert len(sends) == 1 and all(c.is_closed for c in clients)
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            async with factory.begin() as db:
                row = await db.get(ManualPaperRequest, request_id)
                await finish_research_request(db, row=row, cancel_unused=True)
        async with factory() as db:
            assert await hold(db, member.run_id) == ("reserved", Decimal("2.12192"), None)
            assert await db.scalar(text("SELECT count(*) FROM research_stage_terminal")) == 0
            end = await db.scalar(text("SELECT expires_at FROM job_leases")) + timedelta(seconds=1)

        async def expired(_db):
            return end

        monkeypatch.setattr(research_request, "database_now", expired)
        async with factory.begin() as db:
            row = await db.get(ManualPaperRequest, request_id)
            view = await finish_research_request(db, row=row, cancel_unused=True)
            assert view.status == ("unavailable" if known else "unknown")
            proof = await read_terminal_proof(db, run_id=member.run_id, now=end)
            assert proof.known is known and proof.orphan and proof.cleanup_confirmed
            assert await hold(db, member.run_id) == (
                ("settled", Decimal("2.12192"), Decimal("0.0299"))
                if known
                else ("reserved", Decimal("2.12192"), None)
            )
            assert (await finish_research_request(db, row=row, cancel_unused=True)) == view
            assert await db.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 1
            assert await db.scalar(text("SELECT count(*) FROM research_stage_terminal")) == 1
            if known:
                await require_manual_account_available(db, account_id=row.account_id, now=end)
            else:
                with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                    await require_manual_account_available(db, account_id=row.account_id, now=end)
        assert len(sends) == 1
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_late_history_refuses_next_stage_but_retains_observation_and_cleanup(
    migrated_database_url, tmp_path, monkeypatch
):
    from nexus.audit.service import append_audit_event
    from nexus.paper import preparation_unknown_ack

    factory, settings, store, request_id, member, call, _ = await prepared_owner(
        migrated_database_url, tmp_path, monkeypatch
    )

    async def late_history(payload):
        assert payload["stage"] == "research"
        async with factory.begin() as db:
            await append_audit_event(
                db,
                actor_id=preparation_unknown_ack.ACTOR,
                action=preparation_unknown_ack.ACTION,
                schema_version=preparation_unknown_ack.SCHEMA,
                payload={"account_id": str(settings.agent_paper_account_id)},
                occurred_at=await db.scalar(text("SELECT clock_timestamp()")),
            )

    sent, clients = legacy.install_sol_http(monkeypatch, store, on_request=late_history)
    try:
        assert await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        assert sent == ["research"] and all(c.is_closed for c in clients)
        async with factory.begin() as db:
            for table in ("authorization", "observation", "verification", "cleanup"):
                assert await db.scalar(text(f"SELECT count(*) FROM research_stage_{table}")) == 1
            assert await hold(db, member.run_id) == (
                "settled",
                Decimal("2.12192"),
                Decimal("0.0299"),
            )
            row = await db.get(ManualPaperRequest, request_id)
            assert (await finish_research_request(db, row=row)).status == "unavailable"
        with pytest.raises(ValueError, match="MANUAL_PREPARATION_ACK_BLOCKED"):
            await call(
                "inspect-single-sol-intent",
                "--instrument-id",
                str(member.instrument_id),
                "--admission-policy",
                "shared-budget",
            )
        assert sent == ["research"]
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stage_index", "fault"), [(0, "wrong_run"), (1, "utc_rollover"), (2, "wrong_run")]
)
async def test_routine_dispatch_rechecks_original_owner_at_each_stage(
    migrated_database_url, tmp_path, monkeypatch, stage_index, fault
):
    from uuid import uuid4

    from nexus.agents.research_stages.protocol import StagedProtocol
    from nexus.paper import manual_entry, single_sol_research

    factory, settings, store, _, member, _, _ = await prepared_owner(
        migrated_database_url, tmp_path, monkeypatch, routine=True
    )
    sent, _ = legacy.install_sol_http(monkeypatch, store)
    authorize = StagedProtocol._authorize
    recheck = single_sol_research.recheck_single_sol
    database_now = single_sol_research.database_now
    require_host = manual_entry.require_configured_manual_host
    refusal = []

    async def corrupt_stage_binding(protocol, claim, **kwargs):
        if len(sent) != stage_index:
            return await authorize(protocol, claim, **kwargs)

        async def recheck_fault(db, settings, row, *, run_id, cleanup_deadline):
            rolled_over = False

            async def check_host_then_roll_over(session, host_settings, *, now):
                nonlocal rolled_over
                result = await require_host(session, host_settings, now=now)
                rolled_over = True
                return result

            async def stage_clock(session):
                now = await database_now(session)
                if rolled_over:
                    return now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(
                        days=1
                    )
                return now

            with monkeypatch.context() as scoped:
                if fault == "utc_rollover":
                    # The host and natural window were valid before the UTC budget rolled over.
                    scoped.setattr(
                        manual_entry, "require_configured_manual_host", check_host_then_roll_over
                    )
                    scoped.setattr(single_sol_research, "database_now", stage_clock)
                try:
                    return await recheck(
                        db,
                        settings,
                        row,
                        run_id=uuid4() if fault == "wrong_run" else run_id,
                        cleanup_deadline=cleanup_deadline,
                    )
                except ValueError as error:
                    refusal.append(str(error))
                    raise

        with monkeypatch.context() as scoped:
            scoped.setattr(single_sol_research, "recheck_single_sol", recheck_fault)
            return await authorize(protocol, claim, **kwargs)

    monkeypatch.setattr(StagedProtocol, "_authorize", corrupt_stage_binding)
    try:
        assert await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        assert sent == ["research", "critique"][:stage_index]
        assert refusal == [
            "SINGLE_SOL_BUDGET_WINDOW_CLOSED"
            if fault == "utc_rollover"
            else "SINGLE_SOL_REQUEST_BINDING_INVALID"
        ]
        async with factory.begin() as db:
            assert (
                await db.scalar(text("SELECT count(*) FROM research_stage_authorization"))
                == stage_index
            )
            assert await db.scalar(text("SELECT count(*) FROM routine_budget_credits")) == 0
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_routine_v5_owner_migration_preserves_the_rest_of_the_manifest_guard(
    temporary_database_url,
    monkeypatch,
):
    import asyncio
    from importlib import import_module

    from alembic import command
    from alembic.config import Config
    from sqlalchemy.ext.asyncio import create_async_engine

    migration = import_module("engine.alembic.versions.0153_routine_shared_sol_owner")
    config = Config("engine/alembic.ini")
    monkeypatch.setenv("DATABASE_URL", temporary_database_url)
    engine = create_async_engine(temporary_database_url)

    async def definition():
        async with engine.connect() as db:
            return await db.scalar(
                text(
                    "SELECT pg_get_functiondef("
                    "'public.nexus_research_manifest_complete()'::regprocedure)"
                )
            )

    try:
        await asyncio.to_thread(command.upgrade, config, "0152_sec_saved_bucket_index")
        previous = await definition()
        await asyncio.to_thread(command.upgrade, config, "head")
        assert previous.count(migration._V5_OWNER) == 1
        assert await definition() == previous.replace(
            migration._V5_OWNER, migration._ROUTINE_OWNER, 1
        )
        await asyncio.to_thread(command.downgrade, config, "0152_sec_saved_bucket_index")
        assert await definition() == previous
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ["admission", "preparation", "migration"])
async def test_real_v5_admission_serializes_with_downgrade(
    migrated_database_url, tmp_path, monkeypatch, first
):
    import asyncio
    from threading import Event

    from alembic import command
    from alembic.config import Config
    from nexus.paper import manual_request
    from nexus.persistence.migrations import SCHEMA_ADMISSION_LOCK_KEY
    from sqlalchemy import event
    from sqlalchemy.engine import Engine
    from sqlalchemy.exc import DBAPIError

    factory, settings, store, ids, calendar, _ = await legacy.single_scope(
        migrated_database_url, tmp_path, monkeypatch
    )

    async def call(*args):
        return await manual_paper.run(settings, manual_paper.parser().parse_args(list(args)))

    policy = ("--admission-policy", "shared-budget")
    selected = str(ids[0])
    offer = await call("inspect-single-sol-intent", "--instrument-id", selected, *policy)

    async def start():
        return await call(
            "start-single-sol",
            "--instrument-id",
            selected,
            "--idempotency-key",
            "concurrent-v5-admission",
            "--expected-intent-hash",
            offer.intent_hash,
            *policy,
        )

    async def downgrade():
        await asyncio.to_thread(
            command.downgrade, Config("engine/alembic.ini"), "0152_sec_saved_bucket_index"
        )

    async def wait_for_blocked_lock(mode, *, relation=None):
        async with asyncio.timeout(4):
            async with factory() as db:
                while not await db.scalar(
                    text("""
                        SELECT EXISTS (SELECT FROM pg_locks WHERE
                          locktype=CASE WHEN CAST(:relation AS text) IS NULL
                            THEN 'advisory' ELSE 'relation' END
                          AND (CAST(:relation AS text) IS NULL OR relation=to_regclass(:relation))
                          AND database=(SELECT oid FROM pg_database
                            WHERE datname=current_database())
                          AND mode=:mode AND NOT granted)
                    """),
                    {"mode": mode, "relation": relation},
                ):
                    await asyncio.sleep(0.025)

    append_ready = asyncio.Event()
    allow_writer_commit = asyncio.Event()
    migration_ready, allow_migration_commit = Event(), Event()
    admit = manual_request.admit_manual_request

    async def delayed_admit(*args, **kwargs):
        receipt = await admit(*args, **kwargs)
        append_ready.set()
        await allow_writer_commit.wait()
        return receipt

    def before_sql(_connection, _cursor, statement, _params, _context, _many):
        if statement.strip() == "DROP VIEW public.nexus_shared_v5_budget_scopes":
            migration_ready.set()
            if not allow_migration_commit.wait(timeout=10):
                raise TimeoutError("isolated migration commit was not released")

    writer = migration = None
    try:
        if first != "migration":
            if first == "admission":
                monkeypatch.setattr(manual_request, "admit_manual_request", delayed_admit)
                writer = asyncio.create_task(start())
            else:
                receipt = await start()
                async with factory.begin() as db:
                    _, claimed = await claim_configured_manual_request(
                        db, settings, request_id=receipt.request_id, calendar_authority_id=calendar
                    )
                    assert claimed

                async def prepare_with_open_transaction():
                    async with factory.begin() as db:
                        db.info["sec_exhibit_store"] = store
                        view = await prepare_research_request(
                            db, settings, request_id=receipt.request_id
                        )
                        append_ready.set()
                        await allow_writer_commit.wait()
                        return view

                writer = asyncio.create_task(prepare_with_open_transaction())
            await asyncio.wait_for(append_ready.wait(), 12)
            async with factory() as db:
                assert (
                    await db.scalar(
                        text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
                        {"key": SCHEMA_ADMISSION_LOCK_KEY},
                    )
                    is False
                )
            migration = asyncio.create_task(downgrade())
            if first == "preparation":
                # 0154 takes its snapshot-table lock before downgrading 0153.
                await wait_for_blocked_lock("ShareLock", relation="public.data_snapshots")
            else:
                await wait_for_blocked_lock("ExclusiveLock")
            allow_writer_commit.set()
            assert (await writer).status == ("queued" if first == "admission" else "active")
            with pytest.raises(DBAPIError, match="ROUTINE_SHARED_SOL_DOWNGRADE_PENDING"):
                await migration
            expected_head, expected_keys = CURRENT_MIGRATION_HEAD, 1
        else:
            event.listen(Engine, "before_cursor_execute", before_sql)
            migration = asyncio.create_task(downgrade())
            assert await asyncio.to_thread(migration_ready.wait, 5)
            writer = asyncio.create_task(start())
            await wait_for_blocked_lock("ShareLock")
            allow_migration_commit.set()
            await migration
            with pytest.raises(ValueError, match="MANUAL_CONFIGURATION_UNAVAILABLE"):
                await writer
            expected_head, expected_keys = "0152_sec_saved_bucket_index", 0
        async with factory() as db:
            assert await db.scalar(text("SELECT version_num FROM alembic_version")) == expected_head
            requests = await db.scalar(text("SELECT count(*) FROM manual_paper_requests"))
            reservations = await db.scalar(
                text("SELECT count(*) FROM agent_daily_budget_reservations")
            )
            assert requests == expected_keys
            assert reservations == int(first == "preparation")
    finally:
        allow_writer_commit.set()
        allow_migration_commit.set()
        await asyncio.gather(
            *(task for task in (writer, migration) if task is not None), return_exceptions=True
        )
        if first == "migration":
            event.remove(Engine, "before_cursor_execute", before_sql)
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["admission", "downgrade"])
async def test_v5_rollout_reads_committed_result_when_commit_ack_is_lost(
    migrated_database_url, tmp_path, monkeypatch, operation
):
    import asyncio

    from alembic import command
    from alembic.config import Config
    from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg

    factory, settings, _, ids, _, _ = await legacy.single_scope(
        migrated_database_url, tmp_path, monkeypatch
    )

    async def call(*args):
        return await manual_paper.run(settings, manual_paper.parser().parse_args(list(args)))

    policy = ("--admission-policy", "shared-budget")
    selected = str(ids[0])
    offer = await call("inspect-single-sol-intent", "--instrument-id", selected, *policy)
    commit = PGDialect_asyncpg.do_commit

    def lose_commit_ack(dialect, connection):
        commit(dialect, connection)
        raise OSError("isolated connection lost after commit")

    config = Config("engine/alembic.ini")
    key = "v5-original-ack-unknown"
    try:
        with monkeypatch.context() as fault:
            fault.setattr(PGDialect_asyncpg, "do_commit", lose_commit_ack)
            with pytest.raises(OSError, match="isolated connection lost after commit"):
                if operation == "admission":
                    await call(
                        "start-single-sol",
                        "--instrument-id",
                        selected,
                        "--idempotency-key",
                        key,
                        "--expected-intent-hash",
                        offer.intent_hash,
                        *policy,
                    )
                else:
                    await asyncio.to_thread(
                        command.downgrade, config, "0152_sec_saved_bucket_index"
                    )

        async with factory() as db:
            head = await db.scalar(text("SELECT version_num FROM alembic_version"))
            identities = (await db.execute(text("SELECT id FROM manual_paper_requests"))).scalars()
            ids_read_back = list(identities)
            reservations = await db.scalar(
                text("SELECT count(*) FROM agent_daily_budget_reservations")
            )
        assert reservations == 0
        if operation == "admission":
            from sqlalchemy.exc import DBAPIError

            assert head == CURRENT_MIGRATION_HEAD
            assert len(ids_read_back) == 1
            original = await call("read", "--request-id", str(ids_read_back[0]))
            assert original.request_id == ids_read_back[0] and original.status == "queued"
            with pytest.raises(DBAPIError, match="ROUTINE_SHARED_SOL_DOWNGRADE_PENDING"):
                await asyncio.to_thread(command.downgrade, config, "0152_sec_saved_bucket_index")
        else:
            assert head == "0152_sec_saved_bucket_index"
            assert ids_read_back == []
            async with factory() as db:
                assert (
                    await db.scalar(
                        text("SELECT to_regclass('public.nexus_shared_v5_budget_scopes')")
                    )
                    is None
                )
    finally:
        await factory.kw["bind"].dispose()
