"""Formal entries use production stage execution; only SDK/provider edges are controlled."""

import pytest
from helpers.formal_sdk import controlled_sdk
from sqlalchemy import text


class BeforeWorker(BaseException):
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize("independent", [False, True])
async def test_normal_root_selects_formal_protocol_without_test_registration(
    migrated_database_url, monkeypatch, tmp_path, independent
):
    from helpers import staged_routes
    from integration.test_staged_roots_pg import (
        test_normal_three_stock_roots_use_one_staged_protocol as prepare,
    )

    async def noop(*args, **kwargs):
        pass

    monkeypatch.setattr(staged_routes, "ensure_routes", noop)
    monkeypatch.setattr(staged_routes, "register_prepared_runs", noop)

    async def inspect(captured, settings, options):
        factory = captured["fixture"][0]
        async with factory() as session:
            assert await session.scalar(text("SELECT count(*) FROM research_stage_route")) == 3
            assert (
                await session.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 0
            )
        raise BeforeWorker

    with pytest.raises(BeforeWorker):
        await prepare(
            migrated_database_url, monkeypatch, tmp_path, independent, False, before_worker=inspect
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("independent", [False, True])
async def test_formal_roots_real_worker_sdk_and_public_closeout(
    migrated_database_url, monkeypatch, tmp_path, independent
):
    from helpers import disclosure_observations
    from integration import test_candidate_multistock_path as candidates
    from nexus.agents.research_stages.proof import read_terminal_proof
    from nexus.persistence.models.agents import AgentResearchRunRecord
    from sqlalchemy import select

    calls = controlled_sdk(monkeypatch)
    captured = {}
    native_cycle = disclosure_observations.normal_cycle
    native_worker = candidates.run_agent_worker_once

    class Checked(BaseException):
        pass

    async def verify(factory):
        async with factory() as session:
            assert await session.scalar(text("SELECT count(*) FROM research_stage_route")) == 3
            assert (
                await session.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 9
            )
            assert (
                await session.scalar(
                    text("SELECT count(*) FROM research_stage_terminal WHERE known")
                )
                == 3
            )
            runs = tuple(await session.scalars(select(AgentResearchRunRecord)))
            expected = {}
            for run in runs:
                proof = await read_terminal_proof(session, run_id=run.id, now=captured["clock"][0])
                assert proof.known and proof.cleanup_confirmed and not proof.orphan
                expected[run.id] = proof
        await check_batched_proofs(factory, expected, captured["clock"][0])
        assert len(calls) == 9
        for close, thread in calls:
            thread.run.assert_awaited_once()
            close.assert_awaited_once()

    async def cycle(*args, **kwargs):
        before = kwargs["before_research"]

        async def prepare(settings, factory, authority, manifest, clock):
            await before(settings, factory, authority, manifest, clock)
            captured.update(clock=clock, factory=factory)

        async def stop_before_old_downgrade(factory):
            await verify(factory)
            raise Checked

        kwargs["before_research"] = prepare
        kwargs["before_downgrade"] = stop_before_old_downgrade
        return await native_cycle(*args, **kwargs)

    run = _with_worker_clock(native_worker)

    monkeypatch.setattr(disclosure_observations, "normal_cycle", cycle)
    monkeypatch.setattr(candidates, "run_agent_worker_once", run)
    if independent:
        await disclosure_observations.reader_source(
            migrated_database_url, monkeypatch, tmp_path, independent=True
        )
        await verify(captured["factory"])
    else:
        with pytest.raises(Checked):
            await disclosure_observations.reader_source(
                migrated_database_url, monkeypatch, tmp_path
            )


async def check_batched_proofs(factory, expected, now):
    import asyncio
    from dataclasses import replace
    from datetime import timedelta
    from unittest.mock import patch
    from uuid import uuid4

    from nexus.agents.paper_context import verified_paper_context_scope
    from nexus.agents.research_stages import proof as reader
    from nexus.agents.research_stages.proof import read_terminal_proof
    from nexus.agents.research_stages.proof_rows import (
        execution_rows,
        member_rows,
        terminal_proof_rows,
    )
    from nexus.agents.research_stages.protocol import ProtocolRejected

    runs = set(expected)
    first = next(iter(runs))
    async with factory() as session:
        async with terminal_proof_rows(session, runs):
            assert member_rows(session, first) is None
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
            with pytest.raises(asyncio.CancelledError):
                async with terminal_proof_rows(session, runs):
                    for key, proof in expected.items():
                        assert member_rows(session, key) is not None
                        assert await execution_rows(session, key) is not None
                        assert await read_terminal_proof(session, run_id=key, now=now) == proof
                    with pytest.raises(ProtocolRejected):
                        await read_terminal_proof(
                            session, run_id=first, now=now, expected_job_id=uuid4()
                        )
                    member = member_rows(session, first)
                    with pytest.raises(ProtocolRejected):
                        await read_terminal_proof(
                            session,
                            run_id=first,
                            now=member.terminal["closed_at"] - timedelta(microseconds=1),
                        )
                    assert await asyncio.create_task(execution_rows(session, first)) is None
                    # Replay no work. Move only the lifecycle receipt in this
                    # projection and verify the two as-of cuts against one row set.
                    later = now + timedelta(seconds=1)
                    late = replace(
                        member,
                        stages=tuple(dict(row, observed_at=later) for row in member.stages),
                    )
                    with patch.object(reader, "member_rows", return_value=late):
                        before = await read_terminal_proof(
                            session, run_id=first, now=later - timedelta(microseconds=1)
                        )
                        after = await read_terminal_proof(session, run_id=first, now=later)
                        assert not before.cleanup_confirmed and after.cleanup_confirmed
                        assert before.cleanup_hash != after.cleanup_hash
                        assert (
                            replace(before, cleanup_confirmed=True, cleanup_hash=after.cleanup_hash)
                            == after
                        )
                    saved = await execution_rows(session, first)
                    original_owner = reader.owner

                    async def expire_after_read(*args):
                        result = await original_owner(*args)
                        session.expire(saved.budget, ["state"])
                        session.expunge(saved.lease)
                        saved.lease.worker_id = "detached"
                        return result

                    with patch.object(reader, "owner", expire_after_read):
                        assert (
                            await read_terminal_proof(session, run_id=first, now=now)
                            == expected[first]
                        )
                    assert await execution_rows(session, first) is None
                    session.info["sec_exhibit_store"] = object()
                    assert member_rows(session, first) is None
                    raise asyncio.CancelledError
            session.info.pop("sec_exhibit_store")
            assert member_rows(session, first) is None
            assert await execution_rows(session, first) is None


def _with_worker_clock(native_worker):
    from datetime import UTC

    from nexus import worker

    async def run(settings, **kwargs):
        # WorkerClock also drives dated database reads. Register explicit fixture
        # jumps before dispatch and publish elapsed stage time even on failure.
        clock = worker.datetime
        clock.now(UTC)
        try:
            return await native_worker(settings, **kwargs)
        finally:
            clock.now(UTC)

    return run


def advancing_formal_clock(monkeypatch):
    from helpers import disclosure_observations
    from integration import test_candidate_multistock_path as candidates
    from nexus import worker

    captured = {}
    native_cycle = disclosure_observations.normal_cycle
    native_worker = worker.run_agent_worker_once

    async def cycle(*args, **kwargs):
        before = kwargs["before_research"]

        async def prepare(settings, factory, authority, manifest, clock):
            await before(settings, factory, authority, manifest, clock)
            captured.update(clock=clock, factory=factory)

        kwargs["before_research"] = prepare
        return await native_cycle(*args, **kwargs)

    run = _with_worker_clock(native_worker)

    monkeypatch.setattr(disclosure_observations, "normal_cycle", cycle)
    monkeypatch.setattr(candidates, "run_agent_worker_once", run)
    monkeypatch.setattr(worker, "run_agent_worker_once", run)
    return captured


@pytest.mark.asyncio
@pytest.mark.parametrize("failed", [False, True])
async def test_formal_clock_preserves_elapsed_time_after_explicit_jump(monkeypatch, failed):
    from datetime import UTC, datetime, timedelta

    from integration import test_candidate_multistock_path as candidates
    from nexus import worker

    clock = [datetime(2026, 10, 9, 14, tzinfo=UTC)]
    current = clock[0]
    stage_time = clock[0] + timedelta(seconds=48)
    closed_at = stage_time + timedelta(microseconds=247_322)

    class FixtureClock(datetime):
        @classmethod
        def now(cls, tz=None):
            clock[0] = max(clock[0], current)
            return clock[0] if tz is None else clock[0].astimezone(tz)

    async def work(settings):
        nonlocal current
        # The dated DB read advances the shared fixture past the worker's start.
        current = stage_time
        assert FixtureClock.now(UTC) == stage_time
        current = closed_at
        if failed:
            raise BeforeWorker
        return True

    monkeypatch.setattr(worker, "datetime", FixtureClock)
    monkeypatch.setattr(worker, "run_agent_worker_once", work)
    captured = advancing_formal_clock(monkeypatch)
    captured["clock"] = clock
    if failed:
        with pytest.raises(BeforeWorker):
            await candidates.run_agent_worker_once(None)
    else:
        assert await candidates.run_agent_worker_once(None)
    assert captured["clock"][0] == closed_at
    assert worker.datetime is FixtureClock


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", [False, True, "capacity"])
async def test_formal_increment_scan_settlement_and_next_admission(
    migrated_database_url, monkeypatch, tmp_path, outcome
):
    from integration.test_monitor_mixed_increment_pg import (
        test_sealed_price_and_two_filings_admit_one_single_stock_job_and_three_calls as scenario,
    )

    controlled_sdk(monkeypatch)
    captured = advancing_formal_clock(monkeypatch)
    await scenario(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        outcome,
        independent=True,
        formal_responses=outcome != "capacity",
    )
    async with captured["factory"]() as session:
        assert await session.scalar(text("SELECT count(*) FROM research_stage_route")) == 4
        assert await session.scalar(text("SELECT count(*) FROM research_stage_terminal")) == (
            3 if outcome == "capacity" else 4
        )


@pytest.mark.asyncio
async def test_zero_call_receipt_cannot_override_unknown_trigger(
    migrated_database_url, monkeypatch, tmp_path
):
    from integration.test_monitor_mixed_increment_pg import (
        test_sealed_price_and_two_filings_admit_one_single_stock_job_and_three_calls as scenario,
    )
    from nexus.monitoring.admission import require_monitor_account_available
    from nexus.persistence.models.monitoring import MonitorIncrement, MonitorTrigger
    from sqlalchemy import select

    controlled_sdk(monkeypatch)
    captured = advancing_formal_clock(monkeypatch)
    await scenario(migrated_database_url, monkeypatch, tmp_path, "capacity", independent=True)
    async with captured["factory"]() as session:
        member = await session.scalar(select(MonitorIncrement))
        triggers = tuple(
            await session.scalars(
                select(MonitorTrigger).where(MonitorTrigger.research_run_id == member.run_id)
            )
        )
        # A transient unknown projection must never grant admission, even beside
        # a valid zero-call receipt. Do not rewrite persisted terminal facts.
        assert len(triggers) == 2
        for trigger in triggers:
            trigger.status = "unknown"
        with session.no_autoflush:
            from nexus.agents.research_stages.public import _zero_call_increment

            assert await _zero_call_increment(
                session, run_id=member.run_id, now=captured["clock"][0]
            )
            with pytest.raises(ValueError, match="MONITOR_ACCOUNT_BUSY_OR_UNKNOWN"):
                await require_monitor_account_available(
                    session, account_id=member.account_id, now=captured["clock"][0]
                )


@pytest.mark.asyncio
async def test_formal_known_usage_cleanup_failure_keeps_admission_closed(
    migrated_database_url, monkeypatch
):
    from datetime import UTC
    from uuid import UUID

    from helpers.paper_batch import CALENDAR_ID
    from integration.test_monitor_increment_pg import ready_trigger
    from nexus import worker
    from nexus.agents import codex_sdk
    from nexus.monitoring.admission import finish_increment, require_monitor_account_available
    from nexus.monitoring.durable_sec_permission import has_sec_dependencies
    from nexus.ops.research_monitor import parser, run
    from nexus.persistence.models.agents import (
        AgentDailyBudgetReservationRecord,
        AgentResearchRunRecord,
    )
    from nexus.persistence.models.monitoring import MonitorIncrement
    from sqlalchemy import select

    calls = controlled_sdk(monkeypatch)
    advancing_formal_clock(monkeypatch)
    create = codex_sdk.AsyncCodex
    created = []

    def sdk(config):
        client = create(config)
        created.append(client)
        if len(created) == 10:  # Nine completed root stages, first child stage.

            async def failed_close():
                raise RuntimeError("controlled SDK cleanup failure")

            client.close.side_effect = failed_close
        return client

    monkeypatch.setattr(codex_sdk, "AsyncCodex", sdk)

    # The legacy SDK cannot send SEC-bound jobs. A price-only child reaches its
    # SDK close path; the HTTP transport has different cleanup receipts.
    factory, settings, trigger, _, _ = await ready_trigger(migrated_database_url, monkeypatch)
    assert len(created) == len(calls) == 9
    args = parser().parse_args(
        ["admit", "--trigger-id", str(trigger.id), "--calendar-authority-id", str(CALENDAR_ID)]
    )
    admitted = await run(settings, args)
    assert admitted["status"] == "admitted" and admitted["execution_locked"] is True
    job_id = UUID(admitted["job_id"])
    assert await worker.run_agent_worker_once(
        settings, job_ids=(job_id,), formal_stage_capacity=True
    )
    async with factory() as session:
        member = await session.scalar(
            select(MonitorIncrement).where(MonitorIncrement.job_id == job_id)
        )
        assert member.trigger_id == trigger.id
        assert not await has_sec_dependencies(session, member.run_id)
        child = await session.get(AgentResearchRunRecord, member.run_id)
        budget = await session.scalar(
            select(AgentDailyBudgetReservationRecord).where(
                AgentDailyBudgetReservationRecord.run_id == child.id
            )
        )
        assert child.status == "failed"
        assert (child.input_tokens, child.output_tokens) == (100, 100)
        assert budget.state == "settled" and budget.settled_usd == child.settled_cost_usd
        assert (
            await session.scalar(
                text("SELECT known FROM research_stage_terminal WHERE run_id=:run"),
                {"run": child.id},
            )
            is True
        )
        assert (
            await session.scalar(
                text("SELECT count(*) FROM research_stage_cleanup WHERE run_id=:run"),
                {"run": child.id},
            )
            == 0
        )
    async with factory.begin() as session:
        trigger = await finish_increment(
            session,
            account_id=member.account_id,
            trigger_id=member.trigger_id,
            now=worker.datetime.now(UTC),
        )
        assert trigger.status == "admitted"
        with pytest.raises(ValueError, match="MONITOR_ACCOUNT_BUSY_OR_UNKNOWN"):
            await require_monitor_account_available(
                session, account_id=member.account_id, now=worker.datetime.now(UTC)
            )
    assert len(created) == len(calls) == 10
    await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_unselected_v11_fixture_retains_original_output_downgrade_fence(
    migrated_database_url, monkeypatch, tmp_path
):
    """A legacy preparation still reaches the original V11 immutable-output fence."""
    from integration.test_candidate_multistock_path import test_v11_manual_entry_to_result
    from nexus.agents.research_stages import routes

    async def legacy_preparation(session, run_ids):
        return None

    monkeypatch.setattr(routes, "register_new_prepared_runs", legacy_preparation)
    await test_v11_manual_entry_to_result(migrated_database_url, monkeypatch, tmp_path, 3, False)


@pytest.mark.asyncio
async def test_formal_durable_sec_sdk_is_refused_before_first_send(
    migrated_database_url, monkeypatch, tmp_path
):
    from integration.test_monitor_mixed_increment_pg import (
        test_sealed_price_and_two_filings_admit_one_single_stock_job_and_three_calls as scenario,
    )
    from nexus import worker
    from nexus.monitoring.admission import finish_increment, require_monitor_account_available
    from nexus.persistence.models.agents import (
        AgentDailyBudgetReservationRecord,
        AgentResearchRunRecord,
    )
    from nexus.persistence.models.monitoring import MonitorIncrement
    from nexus.persistence.models.runtime import AuditEvent
    from sqlalchemy import select

    calls = controlled_sdk(monkeypatch)
    captured = advancing_formal_clock(monkeypatch)
    run = worker.run_agent_worker_once

    class Observed(BaseException):
        pass

    async def checked(settings, **kwargs):
        result = await run(settings, **kwargs)
        async with captured["factory"]() as session:
            member = await session.scalar(
                select(MonitorIncrement).where(MonitorIncrement.job_id == kwargs["job_ids"][0])
            )
            if member is None:
                return result
            child = await session.get(AgentResearchRunRecord, member.run_id)
            budget = await session.scalar(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id == child.id
                )
            )
            failure = await session.scalar(
                select(AuditEvent).where(
                    AuditEvent.action == "research.stage_failure",
                    AuditEvent.payload["run_id"].astext == str(child.id),
                )
            )
            assert failure is not None
            assert failure.payload["failure_code"] == "DURABLE_SEC_SDK_FENCE_UNSUPPORTED"
            assert failure.payload["failure_phase"] == "compile"
            assert child.status == "failed"
            assert (child.input_tokens, child.output_tokens) == (None, None)
            assert budget.state == "reserved" and budget.settled_usd is None
            assert (
                await session.scalar(
                    text("SELECT known FROM research_stage_terminal WHERE run_id=:run"),
                    {"run": child.id},
                )
                is False
            )
            assert (
                await session.scalar(
                    text("SELECT count(*) FROM research_stage_authorization WHERE run_id=:run"),
                    {"run": child.id},
                )
                == 0
            )
        async with captured["factory"].begin() as session:
            trigger = await finish_increment(
                session,
                account_id=member.account_id,
                trigger_id=member.trigger_id,
                now=captured["clock"][0],
            )
            assert trigger.status == "admitted"
            with pytest.raises(ValueError, match="MONITOR_ACCOUNT_BUSY_OR_UNKNOWN"):
                await require_monitor_account_available(
                    session, account_id=member.account_id, now=captured["clock"][0]
                )
        assert len(calls) == 9
        raise Observed

    monkeypatch.setattr(worker, "run_agent_worker_once", checked)
    with pytest.raises(Observed):
        await scenario(
            migrated_database_url,
            monkeypatch,
            tmp_path,
            "unresolved",
            independent=True,
            formal_responses=False,
        )
