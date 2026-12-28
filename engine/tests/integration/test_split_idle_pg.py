"""Exercise both publication fences on a real, isolated PostgreSQL database."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.astra_sdk_profile import SDK_ASTRA_MODEL
from nexus.audit.service import append_audit_event
from nexus.jobs.models import QueueName
from nexus.jobs.repository import upsert_worker_heartbeat
from nexus.ops.agent_paper_loop import agent_paper_host_identity
from nexus.paper import split_idle as gate
from nexus.paper.host_probe_state import MonitorReplacement
from nexus.persistence.models.runtime import IdempotencyRecord, Job, WorkerHeartbeat
from nexus.persistence.session import session_factory
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

SHA = "a" * 64


def _settings(url):
    settings = EngineSettings(
        database_url=url,
        environment=Environment.DEVELOPMENT,
        openai_api_key=None,
        provider_jobs_enabled=False,
    ).model_copy(
        update=dict(
            openai_extraction_model=SDK_ASTRA_MODEL,
            openai_reasoning_model=SDK_ASTRA_MODEL,
            agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
            agent_daily_budget_usd=Decimal("43"),
            agent_paper_manual_enabled=True,
            agent_paper_cycle_enabled=True,
            formal_budget_protection_enabled=False,
            agent_paper_account_id=uuid4(),
            agent_paper_candidate_batch_id=uuid4(),
            agent_paper_formal_model_config_id=uuid4(),
            release_revision="b" * 40,
        )
    )
    # Negative cases must reach the publication fences, not fail at SDK mode selection.
    assert gate.sdk_configured(settings)
    return settings


async def _seed(factory, cfg, monkeypatch):
    now = datetime.now(UTC)
    old = now - timedelta(days=1)
    start = now - timedelta(hours=1)
    frozen = now - timedelta(minutes=30)
    attempt = uuid4()
    worker, version = agent_paper_host_identity(
        cfg, worker_id=f"agent-paper-loop-{attempt}", account_id=cfg.agent_paper_account_id
    )
    async with factory.begin() as db:
        # This fixture freezes every created_at default, but a first pulse
        # must carry the real publication transaction timestamp.
        await db.execute(
            text("ALTER TABLE worker_heartbeats ALTER COLUMN created_at SET DEFAULT now()")
        )
        db.add(
            Job(
                created_at=old,
                started_at=old,
                finished_at=old,
                status="succeeded",
                job_type="daily.pipeline",
                scope_kind="global",
                scope_id="test",
                input_hash=SHA,
                job_key="test",
                schema_version="v1",
                payload={},
                queue="general",
                effective_at=old,
                available_at=old,
                priority=0,
                retry_policy="never",
            )
        )
        for k in range(9):
            db.add(
                IdempotencyRecord(
                    actor_id="test",
                    route="agent-paper-bark-hold-v1",
                    idempotency_key=str(k),
                    request_hash=SHA,
                    schema_version="v1",
                    response_payload={},
                    created_at=old,
                )
            )
        await db.flush()
        names = await db.scalars(
            text("SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname='public'")
        )
        before = {n: [0, SHA] for n in names}
        for stmt in gate._GROUPS:
            for table, count, digest in await db.execute(stmt):
                before[table] = [count, digest]
        for table in ("idempotency_records", "audit_events"):
            before[table] = list((await db.execute(text(gate._statement(table)))).one()[1:])
        db.add_all(
            [
                WorkerHeartbeat(
                    worker_id=worker,
                    queue="agent_paper",
                    migration_head=gate._HEAD,
                    process_version=version,
                    started_at=start,
                    created_at=start,
                    seen_at=frozen,
                ),
                WorkerHeartbeat(
                    worker_id=f"agent-general-{uuid4()}",
                    queue="general",
                    migration_head=gate._HEAD,
                    process_version=gate.CURRENT_GENERAL_WORKER_PROCESS_VERSION,
                    started_at=old,
                    created_at=old,
                    seen_at=now,
                ),
            ]
        )
        probe = IdempotencyRecord(
            actor_id="test",
            route="agent-paper-host-read-probe-v1",
            idempotency_key=worker,
            request_hash=SHA,
            schema_version="host_research_only_v1",
            response_payload={},
            created_at=start,
        )
        db.add(probe)
        price = await append_audit_event(
            db,
            actor_id="test",
            action="test.price",
            schema_version="v1",
            payload={},
            occurred_at=frozen,
        )
        await db.flush()
        current = before | {"worker_heartbeats": [2, SHA]}
        for table in ("idempotency_records", "audit_events"):
            current[table] = list((await db.execute(text(gate._statement(table)))).one()[1:])
    # Unit tests independently check the documents, source lineage and grant content.
    monkeypatch.setattr(gate, "_identity", AsyncMock(return_value=probe.id))
    monkeypatch.setattr(gate, "_price_check", AsyncMock(return_value=price.id))
    monkeypatch.setattr(gate, "_authorities", AsyncMock())
    doc = dict(
        before_at=(old + timedelta(seconds=1)).isoformat(),
        started_at=start.isoformat(),
        snapshot_at=frozen.isoformat(),
        split_identity=SHA,
        proof=SHA,
        before_tables=before,
        frozen_tables=current,
    )
    source = MonitorReplacement(
        attempt=attempt,
        worker=worker,
        version=version,
        digest=SHA,
        source_schema=gate._HEAD,
        exited_at=frozen + timedelta(seconds=1),
        sealed_history=SHA,
        source_is_research=True,
        source_exit_hash=SHA,
    )
    return SimpleNamespace(**(source._asdict() | {"idle_split": doc}))


async def _pulse(db, cfg, *, wrong=False):
    at = await db.scalar(text("SELECT clock_timestamp()"))
    worker, version = agent_paper_host_identity(
        cfg, worker_id=f"agent-paper-loop-{uuid4()}", account_id=cfg.agent_paper_account_id
    )
    await upsert_worker_heartbeat(
        db,
        queue=QueueName.AGENT_PAPER,
        worker_id=worker,
        process_version="other" if wrong else version,
        migration_head=gate._HEAD,
        started_at=at,
        seen_at=at,
    )


@pytest.mark.asyncio
async def test_stale_original_general_and_exact_current_heartbeat(
    migrated_database_url, monkeypatch
):
    cfg = _settings(migrated_database_url)
    factory = session_factory(cfg)
    try:
        args = dict(
            account=cfg.agent_paper_account_id, source=await _seed(factory, cfg, monkeypatch)
        )
        async with factory.begin() as db:
            with pytest.raises(ValueError, match=gate._BLOCK):
                await gate.require_idle_split(db, **args, read_only=True)
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            await gate.require_idle_split(db, **args, read_only=True)
        for pulses, wrong in [(0, False), (2, False), (1, True)]:
            async with factory() as db, db.begin():
                with pytest.raises(ValueError, match=gate._BLOCK):
                    for _ in range(pulses):
                        await _pulse(db, cfg, wrong=wrong)
                    await gate.require_idle_split(db, **args, read_only=False)
                await db.rollback()
        async with factory.begin() as db:
            await _pulse(db, cfg)
            await gate.require_idle_split(db, **args, read_only=False)
            async with factory() as other:
                assert not await gate.try_lock_portfolio_account(other, args["account"])
                with pytest.raises(ValueError):
                    await gate._require_bark_publication_fence(other)
                with pytest.raises(ValueError):
                    await gate.fence_loss(other)
                with pytest.raises(DBAPIError):
                    await other.execute(text("LOCK TABLE jobs IN ROW EXCLUSIVE MODE NOWAIT"))
            await db.rollback()
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_existing_task_edit_late_writer_and_open_transaction(
    migrated_database_url, monkeypatch
):
    cfg = _settings(migrated_database_url)
    factory = session_factory(cfg)
    try:
        args = dict(
            account=cfg.agent_paper_account_id, source=await _seed(factory, cfg, monkeypatch)
        )

        async def refused():
            async with factory() as db, db.begin():
                await _pulse(db, cfg)
                with pytest.raises(ValueError, match=gate._BLOCK):
                    await gate.require_idle_split(db, **args, read_only=False)
                await db.rollback()

        async with factory.begin() as writer:
            await writer.execute(text("SELECT 1"))
            await refused()
            await writer.execute(text("LOCK TABLE jobs IN ROW EXCLUSIVE MODE"))
            await refused()
            # Compute another legitimate projection without altering a terminal job.
            different = gate._statement("jobs").replace(
                "row_to_json(t)",
                "row_to_json(json_populate_record(t, cast(:changed as json)))",
            )
            prior = (
                await writer.execute(text(different), dict(changed='{"status":"failed"}'))
            ).one()
        # Old timestamps, identical IDs and count, different terminal state in both receipts.
        for key in ("before_tables", "frozen_tables"):
            table = args["source"].idle_split[key]
            assert table["jobs"][0] == prior[1] and table["jobs"][1] != prior[2]
            table["jobs"] = list(prior[1:])
        await refused()
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_prepared_transaction_rejected_when_enabled(migrated_database_url, monkeypatch):
    cfg = _settings(migrated_database_url)
    factory = session_factory(cfg)
    engine = factory.kw["bind"]
    try:
        async with engine.connect() as conn:
            if int(await conn.scalar(text("SHOW max_prepared_transactions"))) == 0:
                pytest.skip("requires PostgreSQL prepared transactions")
        args = dict(
            account=cfg.agent_paper_account_id, source=await _seed(factory, cfg, monkeypatch)
        )
        gid = f"test_split_idle_{uuid4().hex}"
        async with engine.connect() as conn:
            conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await conn.execute(text("BEGIN"))
            await conn.execute(text("SELECT 1"))
            await conn.execute(text(f"PREPARE TRANSACTION '{gid}'"))
            try:
                async with factory.begin() as db:
                    await _pulse(db, cfg)
                    with pytest.raises(ValueError, match=gate._BLOCK):
                        await gate.require_idle_split(db, **args, read_only=False)
                    await db.rollback()
            finally:
                await conn.execute(text(f"ROLLBACK PREPARED '{gid}'"))
    finally:
        await engine.dispose()


async def _observed_stage_args(factory, cfg):
    worker, version = agent_paper_host_identity(
        cfg, worker_id=f"agent-paper-loop-{uuid4()}", account_id=cfg.agent_paper_account_id
    )
    async with factory.begin() as db:
        # The migration fixture freezes created_at. Use production transaction time.
        await db.execute(
            text("ALTER TABLE worker_heartbeats ALTER COLUMN created_at SET DEFAULT now()")
        )
        at = await db.scalar(text("SELECT clock_timestamp()"))
    return dict(worker=worker, version=version, started=at, seen=at)


async def _refresh_observed_stage(db, args):
    seen = await db.scalar(text("SELECT clock_timestamp()"))
    await gate.refresh_observed_pulse(db, worker=args["worker"], seen=seen)
    return seen


@pytest.mark.performance
@pytest.mark.asyncio
async def test_unpublished_pulse_survives_slow_proof_but_must_refresh(migrated_database_url):
    from sqlalchemy import select

    cfg = _settings(migrated_database_url)
    factory = session_factory(cfg)
    try:
        args = await _observed_stage_args(factory, cfg)
        worker = args["worker"]
        async with factory.begin() as db:
            await gate.stage_observed_pulse(db, **args)
            pulse = await db.scalar(select(WorkerHeartbeat))
            assert pulse and pulse.seen_at == args["seen"]
            await db.execute(
                text("SELECT pg_sleep_until(:deadline)"),
                dict(deadline=pulse.seen_at + timedelta(seconds=30.05)),
            )
            assert await db.scalar(text("SELECT clock_timestamp()")) > pulse.seen_at + timedelta(
                seconds=30
            )
            async with factory.begin() as observer:
                assert await observer.scalar(select(WorkerHeartbeat)) is None
            await gate.match_observed_pulse(db, pulse)
            with pytest.raises(ValueError):
                await gate.require_fresh_publication(
                    db, worker=worker, seen=args["seen"], committed=False
                )
            fresh = await _refresh_observed_stage(db, args)
            await gate.require_fresh_publication(db, worker=worker, seen=fresh, committed=False)
        async with factory.begin() as observer:
            await gate.require_fresh_publication(
                observer, worker=worker, seen=fresh, committed=True
            )
            with pytest.raises(ValueError):
                await gate.require_fresh_publication(
                    observer, worker=worker, seen=args["seen"], committed=True
                )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_staged_pulse_witness_does_not_cross_transactions(migrated_database_url):
    from sqlalchemy import select

    cfg = _settings(migrated_database_url)
    factory = session_factory(cfg)
    try:
        args = await _observed_stage_args(factory, cfg)
        async with factory() as db:
            async with db.begin():
                await gate.stage_observed_pulse(db, **args)
                pulse = await db.scalar(select(WorkerHeartbeat))
                await gate.match_observed_pulse(db, pulse)
            # Reuse the session and original ORM object, but never its transaction.
            async with db.begin():
                with pytest.raises(ValueError):
                    await gate.match_observed_pulse(db, pulse)
        # A fresh session has no witness: rejection must come from the INSERT conflict.
        async with factory.begin() as collision:
            with pytest.raises(ValueError):
                await gate.stage_observed_pulse(collision, **args)
        async with factory.begin() as other:
            prior = await other.scalar(select(WorkerHeartbeat))
            assert prior.id == pulse.id and prior.seen_at == args["seen"]
            with pytest.raises(ValueError):
                await gate.match_observed_pulse(other, prior)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_staged_pulse_rechecks_actual_row_instead_of_cached_identity(migrated_database_url):
    from sqlalchemy import select

    cfg = _settings(migrated_database_url)
    factory = session_factory(cfg)
    try:
        args = await _observed_stage_args(factory, cfg)
        async with factory.begin() as db:
            await gate.stage_observed_pulse(db, **args)
            pulse = await db.scalar(select(WorkerHeartbeat))
            await gate.match_observed_pulse(db, pulse)
            assert await _refresh_observed_stage(db, args) > args["seen"]
            with pytest.raises(ValueError):
                await _refresh_observed_stage(db, args)
            with pytest.raises(ValueError):
                await gate.match_observed_pulse(db, pulse)
            await db.rollback()
        async with factory.begin() as observer:
            assert await observer.scalar(select(WorkerHeartbeat)) is None
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_observed_digest_pages_match_original_snapshot_bytes(migrated_database_url):
    """A whole-row composite must preserve names, nulls and large JSON across the page edge."""
    from nexus.paper import split_held_observed as multi

    cfg = _settings(migrated_database_url)
    factory = session_factory(cfg)
    try:
        async with factory() as db, db.begin():
            await db.execute(
                text("""
                INSERT INTO public.data_snapshots
                    (id,source,provider_object_id,revision,observed_at,available_at,
                     received_at,schema_version,payload,created_at)
                SELECT md5(i::text)::uuid,'digest-paging',i::text,'1',now(),now(),now(),'v1',
                       jsonb_build_object('missing',NULL,'value',CASE WHEN i=1 THEN
                          (SELECT string_agg(md5(j::text),'') FROM generate_series(1,1024) j)
                          ELSE i::text END),now()
                FROM generate_series(1,513) i
                """)
            )
            rows = (
                await db.execute(
                    text("""
                SELECT id, sha256(convert_to(row_to_json(t)::text,'UTF8')) AS h
                FROM public.data_snapshots t ORDER BY h
            """)
                )
            ).all()
            assert len(rows) >= 513
            keys = sorted(key for key, _ in rows)
            added = {keys[0], keys[511], keys[512]}
            prior = gate._digest([h for k, h in rows if k not in added])
            frozen = gate._digest([h for _, h in rows])
            await multi._verify_appended(db, "data_snapshots", set(), frozen, frozen)
            # An unchanged cardinality does not excuse a different body digest.
            changed = (frozen[0], "0" * 64)
            with pytest.raises(ValueError, match=gate._BLOCK):
                await multi._verify_appended(db, "data_snapshots", set(), changed, changed)
            await multi._verify_appended(db, "data_snapshots", added, prior, frozen)
            with pytest.raises(ValueError, match=gate._BLOCK):
                await multi._verify_appended(
                    db, "data_snapshots", {keys[0], keys[511], keys[510]}, prior, frozen
                )
            await db.rollback()
    finally:
        await factory.kw["bind"].dispose()


async def _seed_idle_successor(factory, cfg, monkeypatch, tmp_path):
    """Only signed files and existing notification-grant content have stand-ins."""
    import json

    from nexus.domain.ids import new_uuid7
    from nexus.jobs.models import job_input_hash
    from nexus.paper import split_worker_history as deployment

    account = cfg.agent_paper_account_id
    actor = f"host-read-probe:{account}"
    start = datetime.now(UTC) - timedelta(hours=1)
    frozen = start + timedelta(minutes=10)
    monitor_start = frozen + timedelta(minutes=10)
    last = monitor_start + timedelta(minutes=5)
    attempt, monitor, rejected = uuid4(), uuid4(), uuid4()
    worker, version = agent_paper_host_identity(
        cfg, worker_id=f"agent-paper-loop-{attempt}", account_id=account
    )
    successor, _ = agent_paper_host_identity(
        cfg, worker_id=f"agent-paper-loop-{monitor}", account_id=account
    )

    def probe(state, schema):
        return IdempotencyRecord(
            actor_id=actor,
            route="agent-paper-host-read-probe-v1",
            idempotency_key=state.worker,
            request_hash=job_input_hash(
                {"actor": actor, **state.model_dump(include={"worker", "started", "version"})}
            ),
            schema_version=schema,
            created_at=datetime.fromisoformat(state.started),
            response_payload=state.model_dump(),
        )

    def heartbeat(key, started, seen):
        return WorkerHeartbeat(
            queue="agent_paper",
            worker_id=key,
            process_version=version,
            migration_head=gate._HEAD,
            started_at=started,
            created_at=started,
            seen_at=seen,
        )

    prior = gate.ResearchOnlyState(
        operation_id=str(attempt),
        worker=worker,
        version=version,
        started=start.isoformat(),
        recorded_at=start.isoformat(),
        split_identity=SHA,
        total=0,
        consecutive=0,
        stage="research_only_startup",
        reason="RESEARCH_ONLY_ACTIVE",
        stage_ms=0,
        elapsed_ms=0,
        clean_stop=SHA,
        source_hold=SHA,
        sealed_history=SHA,
        notifications_allowed=False,
    )
    hold = gate.AstraIntakeHold.model_validate(
        dict(
            prior.model_dump(),
            prior=prior,
            consecutive=1,
            total=1,
            stage="astra_admission",
            reason="RESEARCH_PROCESS_UNAVAILABLE",
            next_slot_only=False,
            held_at=(start + timedelta(seconds=1)).isoformat(),
        )
    )
    marker = gate.MonitorOnlyState(
        operation_id=str(monitor),
        worker=successor,
        version=version,
        started=monitor_start.isoformat(),
        recorded_at=monitor_start.isoformat(),
        consecutive=1,
        total=1,
        stage="monitor_only_startup",
        reason="RESEARCH_SETTLEMENT_HOLD",
        stage_ms=0,
        elapsed_ms=0,
        admitting=False,
    )
    async with factory.begin() as db:
        await db.execute(
            text("ALTER TABLE worker_heartbeats ALTER COLUMN created_at SET DEFAULT now()")
        )
        for k in range(9):
            db.add(
                IdempotencyRecord(
                    actor_id="test",
                    route="agent-paper-bark-hold-v1",
                    idempotency_key=str(k),
                    request_hash=SHA,
                    schema_version="host_bark_hold_v1",
                    response_payload={"seal": SHA, "notifications_allowed": False},
                    created_at=start - timedelta(days=1),
                )
            )
        await db.flush()
        await db.execute(text("SET LOCAL TIME ZONE 'UTC'"))
        names = (
            await db.scalars(
                text("SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname='public'")
            )
        ).all()
        before = {}
        for i in range(0, len(names), 16):
            stmt = text(" UNION ALL ".join(gate._statement(n) for n in names[i : i + 16]))
            before.update({n: [count, digest] for n, count, digest in await db.execute(stmt)})
        db.add_all(
            [
                heartbeat(worker, start, frozen),
                probe(hold, gate.ASTRA_SCHEMA),
                WorkerHeartbeat(
                    worker_id=f"agent-general-{uuid4()}",
                    queue="general",
                    migration_head=gate._HEAD,
                    process_version=gate.CURRENT_GENERAL_WORKER_PROCESS_VERSION,
                    started_at=start,
                    created_at=start,
                    seen_at=frozen,
                ),
            ]
        )
        await db.flush()
        current = before.copy()
        for name in ("worker_heartbeats", "idempotency_records"):
            current[name] = list((await db.execute(text(gate._statement(name)))).one()[1:])
        db.add_all([heartbeat(successor, monitor_start, last), probe(marker, gate.MONITOR_SCHEMA)])
        await db.flush()
        baseline = (await db.execute(text(gate._statement("worker_heartbeats")))).one()
        monkeypatch.setattr(deployment, "_HISTORY", tuple(baseline[1:]))
        monkeypatch.setattr(deployment, "_CUTOFF", last + timedelta(minutes=3))
        for began, seen in [
            (last + timedelta(minutes=2), last + timedelta(minutes=5)),
            (datetime.now(UTC) - timedelta(seconds=10), datetime.now(UTC) - timedelta(seconds=2)),
        ]:
            db.add(
                WorkerHeartbeat(
                    worker_id=f"agent-general-{new_uuid7()}",
                    queue="general",
                    migration_head=gate._HEAD,
                    process_version=gate.CURRENT_GENERAL_WORKER_PROCESS_VERSION,
                    started_at=began,
                    created_at=began,
                    seen_at=seen,
                )
            )
    monkeypatch.chdir(tmp_path)
    async with factory.begin() as db:
        await db.execute(text("SET LOCAL TIME ZONE 'UTC'"))
        latest, previous = (await db.execute(deployment._HANDOFF)).all()
        monkeypatch.setattr(deployment, "_INTERMEDIATE", previous.identity.hex())
        folder = tmp_path / ".secrets/nexus-agent-paper"
        folder.mkdir(parents=True, mode=0o700)
        receipt = folder / f"worker-382-{cfg.release_revision}.json"
        receipt.touch(mode=0o600)
        receipt.write_text(
            json.dumps(
                dict(
                    revision=cfg.release_revision,
                    plan=SHA,
                    deployment=SHA,
                    previous=previous.complete.hex(),
                    current=latest.identity.hex(),
                    observed=latest.seen_at.isoformat(),
                ),
                sort_keys=True,
                separators=(",", ":"),
            )
        )
        binding = await deployment.worker_binding(db)
    doc = dict(
        before_at=(start - timedelta(minutes=1)).isoformat(),
        started_at=start.isoformat(),
        snapshot_at=frozen.isoformat(),
        split_identity=SHA,
        proof=SHA,
        before_tables=before,
        frozen_tables=current,
        contract="published_held_v2",
        held=hold.model_dump(),
    )
    direct = job_input_hash(
        {"denial": hold.model_dump(mode="json"), "last_heartbeat": frozen.isoformat()}
    )
    parent = MonitorReplacement(
        attempt=attempt,
        worker=worker,
        version=version,
        digest=gate.idle_origin(direct, doc),
        source_schema=gate._HEAD,
        exited_at=frozen + timedelta(seconds=1),
        sealed_history=SHA,
        source_is_research=True,
        source_exit_hash=SHA,
        idle_split=doc,
    )
    source = MonitorReplacement(
        attempt=monitor,
        worker=successor,
        version=version,
        digest=SHA,
        source_schema=gate._HEAD,
        exited_at=last + timedelta(seconds=1),
        sealed_history=SHA,
        sealed_monitor_exit=True,
        sdk_parent=parent,
    )
    monkeypatch.setattr(gate, "load_idle_exit", lambda **kw: doc)
    monkeypatch.setattr(gate, "_authorities", AsyncMock())
    proof = dict(rejected=str(rejected), binding=SHA, exit_hash=SHA)
    if "idle_successor" in source._fields:
        source = source._replace(idle_successor=proof)
    return SimpleNamespace(
        **(
            source._asdict()
            | dict(
                idle_successor=proof,
                idle_workers=binding,
                allows_proven_natural_monitor_holds=source.allows_proven_natural_monitor_holds,
            )
        )
    )


@pytest.mark.asyncio
async def test_idle_successor_one_extra_probe_one_stale_monitor_and_new_local_insert(
    migrated_database_url, monkeypatch, tmp_path
):
    cfg = _settings(migrated_database_url)
    account = cfg.agent_paper_account_id
    factory = session_factory(cfg)
    try:
        source = await _seed_idle_successor(factory, cfg, monkeypatch, tmp_path)
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            await gate.require_idle_successor(db, account, source, read_only=True)
            with pytest.raises(ValueError, match=gate._BLOCK):
                await gate.require_idle_split(
                    db, account=account, source=source.sdk_parent, read_only=True
                )
        for pulses in (0, 2):
            async with factory.begin() as db:
                for _ in range(pulses):
                    await _pulse(db, cfg)
                with pytest.raises(ValueError, match=gate._BLOCK):
                    await gate.require_idle_successor(db, account, source, read_only=False)
                await db.rollback()
        for fault in (
            "live",
            "rejected",
            "stale",
            "late_edit",
            "old_general",
            "changed_binding",
            "ok",
        ):
            async with factory.begin() as db:
                await _pulse(db, cfg)
                candidate = SimpleNamespace(**vars(source))
                if fault == "live":
                    candidate.exited_at = await db.scalar(text("SELECT clock_timestamp()"))
                elif fault == "old_general":
                    await db.execute(
                        text("""
                        UPDATE worker_heartbeats SET seen_at=seen_at+interval '1 microsecond'
                        WHERE id=(SELECT id FROM worker_heartbeats WHERE queue='general'
                                  ORDER BY started_at LIMIT 1)
                    """)
                    )
                elif fault == "changed_binding":
                    candidate.idle_workers = SHA
                elif fault == "rejected":
                    # An unrelated old identity in *any* slot invalidates the no-publication proof.
                    candidate.idle_successor = source.idle_successor | {
                        "rejected": str(cfg.agent_paper_account_id)
                    }
                elif fault == "stale":
                    await db.execute(
                        text(
                            "UPDATE worker_heartbeats SET seen_at=clock_timestamp() "
                            "WHERE worker_id=:w"
                        ),
                        {"w": source.worker},
                    )
                elif fault == "late_edit":
                    await db.execute(
                        text(
                            "UPDATE idempotency_records SET request_hash=:h "
                            "WHERE route='agent-paper-bark-hold-v1' AND idempotency_key='1'"
                        ),
                        {"h": "b" * 64},
                    )
                if fault == "ok":
                    await gate.require_idle_successor(db, account, candidate, read_only=False)
                    async with factory() as other:
                        with pytest.raises(DBAPIError):
                            await other.execute(
                                text("LOCK TABLE data_snapshots IN ROW EXCLUSIVE MODE NOWAIT")
                            )
                    async with factory() as other:
                        with pytest.raises(DBAPIError):
                            await other.execute(
                                text("LOCK TABLE data_artifacts IN ROW EXCLUSIVE MODE NOWAIT")
                            )
                else:
                    with pytest.raises(ValueError, match=gate._BLOCK):
                        await gate.require_idle_successor(db, account, candidate, read_only=False)
                await db.rollback()
    finally:
        await factory.kw["bind"].dispose()
