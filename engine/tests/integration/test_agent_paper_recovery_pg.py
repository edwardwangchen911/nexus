"""Read-only recovery uses real account history without initiating business work."""

import importlib.util
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from integration.test_manual_paper_request_pg import AT
from integration.test_portfolio_same_day_research_pg import seed_normal_path
from nexus.audit.service import append_audit_event
from nexus.ops.openai_local import prepare_database
from nexus.paper.candidate_batch import create_agent_paper_candidate_batch
from nexus.paper.manual_request import admit_manual_request
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.persistence.models.runtime import IdempotencyRecord, WorkerHeartbeat
from nexus.settings import EngineSettings
from sqlalchemy import event, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncSession
from unit.ops.test_formal_stage_registration import OPTIONS


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shape, expected_code",
    [
        ("ready", None),
        ("comparison_settled", None),
        ("comparison_held", "RESEARCH_ACCOUNTING_UNSETTLED"),
        ("comparison_held_zero", "RESEARCH_ACCOUNTING_UNSETTLED"),
        ("old_unknown_claim", "MANUAL_PREPARATION_ACK_BLOCKED"),
        ("unconfirmed_sec_observation", "MONITOR_ACCOUNT_BUSY_OR_UNKNOWN"),
        ("fresh_host", "AGENT_PAPER_RECOVERY_HOST_PRESENT"),
        ("bad_schema", "AGENT_PAPER_RECOVERY_SCHEMA_MISMATCH"),
        ("queued", "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"),
        ("late_queued", "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"),
        ("wrong_scope", "AGENT_PAPER_RECOVERY_SCOPE_INVALID"),
        ("occupied", "INITIAL_PROJECTION_OCCUPIED_OR_UNKNOWN"),
    ],
)
async def test_recovery_reads_actual_schema_host_and_cross_day_claims(
    migrated_database_url, monkeypatch, shape, expected_code
):
    # Business setup needs a valid market session, independently of when CI runs.
    at = AT
    assert importlib.util.find_spec("nexus.ops.agent_paper_recovery") is not None
    from nexus.ops.agent_paper_recovery import inspect_recovery_readiness

    await prepare_database(
        EngineSettings(database_url=migrated_database_url, agent_runtime_mode="codex_sdk"),
        **OPTIONS,
    )
    engine, sessions, authority, manifest = await seed_normal_path(
        migrated_database_url, monkeypatch, decision_time=at, occupied=shape == "occupied"
    )
    if shape.startswith("comparison_"):
        # Native comparison claims bind the real database budget day. Recovery is
        # cross-session and must inspect that clock without reseeding business work.
        async with sessions() as session:
            at = await session.scalar(text("SELECT clock_timestamp()"))
    original_scalar = AsyncSession.scalar

    async def clock(self, statement, *args, **kwargs):
        if str(statement) == "SELECT clock_timestamp() AS clock_timestamp_1":
            return at
        return await original_scalar(self, statement, *args, **kwargs)

    monkeypatch.setattr(AsyncSession, "scalar", clock)
    try:
        async with sessions.begin() as session:
            model = await session.scalar(
                select(AgentModelConfigRecord).where(
                    AgentModelConfigRecord.version == "codex-sdk-chatgpt-v8-stage-capacity"
                )
            )
            batch = await create_agent_paper_candidate_batch(
                session,
                account_id=authority.account_id,
                universe_snapshot_id=authority.universe_snapshot_id,
                instrument_ids=tuple(item.instrument_id for item in manifest),
                idempotency_key="recovery-batch",
                created_at=at,
            )
            if shape == "old_unknown_claim":
                session.add(
                    IdempotencyRecord(
                        actor_id=f"local-agent-paper-schwab:{authority.account_id}",
                        route="agent-paper-schwab-trigger-v2",
                        idempotency_key=(at - timedelta(days=1)).isoformat(),
                        request_hash="a" * 64,
                        schema_version="agent_paper_schwab_trigger_v2",
                        response_payload={},
                        created_at=at - timedelta(days=1),
                    )
                )
            if shape == "unconfirmed_sec_observation":
                from nexus.ops import monitor_disclosure_refresh as disclosure

                claim = {
                    "account_id": str(authority.account_id),
                    "operation_id": str(uuid4()),
                    "scheduled_at": at.isoformat(),
                    "restricted_probe_total": 1,
                }
                for action, payload in (
                    (disclosure.CLAIM, claim),
                    (disclosure.RESULT, {**claim, "status": "failed", "provider_requests": 1}),
                ):
                    await append_audit_event(
                        session,
                        actor_id="research-monitor",
                        action=action,
                        schema_version=disclosure.SCHEMA,
                        occurred_at=at,
                        payload=payload,
                    )
            if shape == "fresh_host":
                session.add(
                    WorkerHeartbeat(
                        queue="agent_paper",
                        worker_id="other-host",
                        started_at=at,
                        seen_at=at,
                        process_version="other-version",
                        migration_head="other-schema",
                    )
                )
            if shape == "bad_schema":
                await session.execute(text("UPDATE alembic_version SET version_num='old'"))
            if shape == "queued":
                await admit_manual_request(
                    session,
                    account_id=authority.account_id,
                    batch_id=batch.batch_id,
                    model_config_id=model.id,
                    mode="research_only",
                    idempotency_key="old-queued-request",
                )
        settings = EngineSettings(
            database_url=migrated_database_url,
            agent_runtime_mode="codex_sdk",
            agent_paper_cycle_enabled=True,
            agent_paper_account_id=UUID(int=999)
            if shape == "wrong_scope"
            else authority.account_id,
            agent_paper_candidate_batch_id=batch.batch_id,
            agent_paper_formal_model_config_id=model.id,
            release_revision="a" * 40,
        )
        if shape == "late_queued":
            from nexus.ops import agent_paper_loop as loop

            assert (await inspect_recovery_readiness(settings))["status"] == "ready"
            async with sessions.begin() as session:
                await admit_manual_request(
                    session,
                    account_id=authority.account_id,
                    batch_id=batch.batch_id,
                    model_config_id=model.id,
                    mode="research_only",
                    idempotency_key="late-queued-request",
                )

            async def guard(effective):
                current = await inspect_recovery_readiness(effective)
                assert current["blocking_codes"] == ["MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"]
                raise ValueError("AGENT_PAPER_RECOVERY_OCCUPIED")

            async def forbidden(*args, **kwargs):
                pytest.fail("late account occupation passed the pre-heartbeat activation guard")

            monkeypatch.setattr(loop, "acquire_agent_paper_lock", nullcontext)
            monkeypatch.setattr(loop, "_select_initial_service_calendar_authority_id", forbidden)
            monkeypatch.setattr(loop, "heartbeat_agent_paper_loop", forbidden)
            with pytest.raises(ValueError, match="^AGENT_PAPER_RECOVERY_OCCUPIED$"):
                await loop.run_local_agent_paper_loop(
                    settings,
                    account_id=authority.account_id,
                    repo_root=Path.cwd(),
                    recovery_guard=guard,
                )
        if shape.startswith("comparison_"):
            from integration.test_research_occupancy_pg import observed, verify
            from nexus.agents import execution
            from nexus.agents.budget import BudgetExhausted

            tokens = (20_000_000, 0) if shape == "comparison_held" else (0, 0)
            _, _, old, claim, now, protocol, ticket = await observed(
                sessions, tokens=tokens, protect_unknown=False
            )
            assert old is None
            assert await verify(protocol, ticket, now, tokens=tokens)
            await protocol.cleanup(ticket, now=now, confirmed=True)
            if shape == "comparison_held_zero":

                async def refusal(*args, **kwargs):
                    raise BudgetExhausted("synthetic deterministic refusal")

                monkeypatch.setattr(execution, "settle_daily_budget", refusal)
            assert await protocol.close(claim, now=now)
            async with sessions() as session:
                assert (
                    await session.scalar(
                        text("SELECT count(*) FROM agent_daily_budget_reservations")
                    )
                    == 1
                )
                assert await session.scalar(text("SELECT count(*) FROM manual_paper_requests")) == 0
                assert (
                    await session.scalar(
                        text("SELECT count(*) FROM research_stage_terminal WHERE known")
                    )
                    == 1
                )
            at = max(at, now + timedelta(seconds=1))
        writes = []

        def observe(_conn, _cursor, statement, _parameters, _context, _executemany):
            if statement.lstrip().split(None, 1)[0].upper() in {"INSERT", "UPDATE", "DELETE"}:
                writes.append(statement)

        event.listen(Engine, "before_cursor_execute", observe)
        try:
            result = await inspect_recovery_readiness(settings)
        finally:
            event.remove(Engine, "before_cursor_execute", observe)
        assert writes == []
        assert result["checked_at"] == at.isoformat()
        assert result["execution_locked"] is True and result["external_requests"] == 0
        assert result["status"] == ("ready" if expected_code is None else "blocked")
        assert result["blocking_codes"] == ([] if expected_code is None else [expected_code])
        async with sessions() as session:
            claims = list(
                await session.scalars(
                    select(IdempotencyRecord).where(
                        IdempotencyRecord.actor_id
                        == f"local-agent-paper-schwab:{authority.account_id}"
                    )
                )
            )
            assert len(claims) == (1 if shape == "old_unknown_claim" else 0)
            if claims:
                assert claims[0].response_payload == {}
                assert claims[0].idempotency_key == (at - timedelta(days=1)).isoformat()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shape, expected_code",
    [
        ("comparison_settled", None),
        ("comparison_held", "RESEARCH_ACCOUNTING_UNSETTLED"),
        ("comparison_held_zero", "RESEARCH_ACCOUNTING_UNSETTLED"),
    ],
)
async def test_comparison_recovery_fixture_is_independent_of_closed_wall_clock(
    migrated_database_url, monkeypatch, shape, expected_code
):
    class ClosedWallClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 10, 31, 23, tzinfo=UTC).astimezone(tz)

    # Freeze only this test module's wall clock. Database time and production
    # market/budget gates remain real; recovery must reach the accounting check.
    monkeypatch.setattr(f"{__name__}.datetime", ClosedWallClock)
    await test_recovery_reads_actual_schema_host_and_cross_day_claims(
        migrated_database_url, monkeypatch, shape, expected_code
    )


@pytest.mark.asyncio
async def test_recovery_reads_versioned_identity_once_and_rechecks_the_next_activation(
    migrated_database_url, tmp_path, monkeypatch
):
    from collections import Counter
    from contextvars import ContextVar

    from integration.test_sol_native_preparation_pg import scope
    from nexus.ops import agent_paper_recovery as recovery
    from nexus.research import current_identity_storage
    from nexus.research.current_identity_storage import read_identity_bindings

    factory, settings, store, instruments = await scope(migrated_database_url, tmp_path)
    host = settings.model_copy(
        update={"agent_paper_cycle_enabled": True, "release_revision": "a" * 40}
    )
    factory.kw["info"] = {"engine_settings": host, "sec_exhibit_store": store}
    monkeypatch.setattr(recovery, "session_factory", lambda _: factory)
    original_read = store.read_raw
    reads = Counter()
    corrupt = False
    artifact_reads = Counter()
    registration_read = ContextVar("test_registration_read", default=False)
    original_artifact = current_identity_storage.read_artifact

    async def artifact(session, digest):
        from nexus.persistence.models.data import DataArtifact

        # A retained ORM instance must keep its original query semantics.
        retained = any(
            isinstance(row, DataArtifact) and row.sha256 == digest
            for row in session.identity_map.values()
        )
        token = registration_read.set(not retained)
        try:
            return await original_artifact(session, digest)
        finally:
            registration_read.reset(token)

    def query(_conn, _cursor, statement, parameters, _context, _executemany):
        # Mutable authority queries deliberately stay outside this optimization.
        if registration_read.get() and "FROM data_artifacts" in statement:
            artifact_reads[repr(parameters)] += 1

    monkeypatch.setattr(current_identity_storage, "read_artifact", artifact)

    async def read_raw(key, *, uri):
        reads[uri] += 1
        data = await original_read(key, uri=uri)
        return b"changed" if corrupt else data

    monkeypatch.setattr(store, "read_raw", read_raw)
    original_check = recovery.inspect_recovery_terminal_holds

    async def historical_identity(session, **kwargs):
        holds = await original_check(session, **kwargs)
        for _ in range(2):
            if not await read_identity_bindings(
                session, instrument_id=instruments[0], as_of=kwargs["now"]
            ):
                raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
        return holds

    monkeypatch.setattr(recovery, "inspect_recovery_terminal_holds", historical_identity)
    try:
        event.listen(Engine, "before_cursor_execute", query)
        try:
            ready = await recovery.inspect_recovery_readiness(host)
        finally:
            event.remove(Engine, "before_cursor_execute", query)
        assert ready["status"] == "ready"
        assert reads and all(count == 1 for count in reads.values())
        assert artifact_reads and all(count == 1 for count in artifact_reads.values())
        corrupt = True
        reads.clear()
        refused = await recovery.inspect_recovery_readiness(host)
        assert reads and refused["blocking_codes"] == ["MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"]
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_sol_recovery_uses_authority_and_preserves_monitor_only_hold(
    migrated_database_url, tmp_path, monkeypatch
):
    from uuid import uuid4

    from integration.test_sol_native_preparation_pg import scope
    from integration.test_sol_native_stage_pg import archived_price
    from nexus.ops import agent_paper_recovery as recovery

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    host = settings.model_copy(
        update={"agent_paper_cycle_enabled": True, "release_revision": "a" * 40}
    )
    factory.kw["info"] = {"engine_settings": host, "sec_exhibit_store": store}
    monkeypatch.setattr(recovery, "session_factory", lambda _: factory)
    try:
        assert (await recovery.inspect_recovery_readiness(host))["paid_dispatch_ready"] is True

        unproven_id = await archived_price(factory, registration=False)
        unproven = host.model_copy(update={"agent_paper_formal_model_config_id": unproven_id})
        denied = await recovery.inspect_recovery_readiness(unproven)
        assert denied["blocking_codes"] == ["PLATFORM_PRICE_SOURCE_MISSING"]
        assert denied["paid_dispatch_ready"] is False
        # Registration covers the same frozen quote without extending its old window.
        from nexus.audit.service import append_audit_event

        async with factory.begin() as session:
            model = await session.get(AgentModelConfigRecord, unproven_id)
            now = await session.scalar(text("SELECT clock_timestamp()"))
            await append_audit_event(
                session,
                actor_id="local:platform-profile",
                action="platform.sol_profile_registered",
                schema_version="platform-sol-business-v1",
                occurred_at=now,
                payload={
                    "model_config_id": str(model.id),
                    "config_hash": model.config_hash,
                    "source_evidence_sha256": model.platform_profile["price_record"][
                        "source_evidence_sha256"
                    ],
                },
            )
            assert model.pricing_expires_at < now
        paid = await recovery.inspect_recovery_readiness(unproven)
        assert paid["status"] == "ready" and paid["paid_dispatch_ready"] is True

        check_account = recovery.inspect_recovery_terminal_holds

        async def known_terminal_hold(session, **kwargs):
            # Exercise readiness with a classified hold while retaining the real
            # account/claim checks. Real hold proof is tested independently.
            assert await check_account(session, **kwargs) == ()
            return (uuid4(),)

        monkeypatch.setattr(recovery, "inspect_recovery_terminal_holds", known_terminal_hold)
        monitor = await recovery.inspect_recovery_readiness(unproven)
        assert monitor["status"] == "monitor_only"
        assert monitor["paid_dispatch_ready"] is False and monitor["external_requests"] == 0

        missing = unproven.model_copy(update={"agent_paper_formal_model_config_id": uuid4()})
        invalid = await recovery.inspect_recovery_readiness(missing)
        assert invalid["blocking_codes"] == ["AGENT_PAPER_RECOVERY_SCOPE_INVALID"]
        assert invalid["paid_dispatch_ready"] is False
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("evidence", ("none", "old_heartbeat", "published_probe"))
async def test_unpublished_monitor_checks_durable_evidence(
    migrated_database_url, tmp_path, monkeypatch, evidence
):
    from uuid import uuid4

    from integration.test_sol_native_preparation_pg import scope
    from nexus.ops import agent_paper_recovery as recovery
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    factory, settings, _, _ = await scope(migrated_database_url, tmp_path)
    monkeypatch.setattr(recovery, "session_factory", lambda _: factory)

    async def original_stop(*args, **kwargs):
        assert evidence == "none"
        return "a" * 64

    monkeypatch.setattr(recovery, "monitor_only_origin_hash", original_stop)
    rejected = uuid4()
    worker = f"agent-paper-loop-{rejected}:manual:test"
    now = datetime.now(UTC) - timedelta(hours=2)
    try:
        async with factory.begin() as session:
            if evidence == "old_heartbeat":
                session.add(
                    WorkerHeartbeat(
                        queue="agent_paper",
                        worker_id=worker,
                        process_version="old",
                        migration_head=CURRENT_MIGRATION_HEAD,
                        started_at=now,
                        seen_at=now,
                    )
                )
            elif evidence == "published_probe":
                session.add(
                    IdempotencyRecord(
                        route=recovery.HOST_PROBE_ROUTE,
                        actor_id="test",
                        idempotency_key=worker,
                        request_hash="b" * 64,
                        schema_version="host_monitor_only_v1",
                        response_payload={"operation_id": str(rejected)},
                    )
                )
        stop = recovery.inspect_monitor_replacement(
            settings,
            {
                "id": str(uuid4()),
                "revision": "c" * 40,
                "runtime_mode": "monitor_only",
                "unpublished_monitor_attempt": str(rejected),
            },
        )
        if evidence == "none":
            assert (await stop).digest == "a" * 64
        else:
            with pytest.raises(ValueError, match="AGENT_PAPER_RECOVERY_SCOPE_INVALID"):
                await stop
    finally:
        await factory.kw["bind"].dispose()
