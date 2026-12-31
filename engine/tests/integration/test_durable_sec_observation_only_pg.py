"""Restricted discovery keeps the audit facts and has no downstream authority."""

import pytest
from sqlalchemy import text


@pytest.mark.asyncio
async def test_observation_only_has_database_fences(migrated_database_url):
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(migrated_database_url)
    try:
        async with engine.connect() as connection:
            tables = await connection.scalars(
                text("""
                SELECT c.relname FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
                WHERE t.tgname='a_sec_observation_downstream_guard' ORDER BY c.relname
                """)
            )
            assert tables.all() == [
                "data_snapshots",
                "outbox_events",
                "sec_durable_daily_event_receipts",
                "sec_event_consumption_receipts",
                "sec_event_research_bindings",
                "sec_notification_claims",
            ]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source", "hold"),
    [
        ("new", None),
        ("new", "manual_unknown"),
        ("late_check", None),
        ("new", "new_notice"),
        ("new", "notice_cutoff"),
        ("new", "permit_only"),
        ("new", "notice_revoked"),
        ("new", "notice_revoked_before_claim"),
        ("new", "notice_synthesis_recovery_hold"),
        ("new", "notice_timeout"),
        ("new", "notice_probe_deadline"),
        ("new", "notice_probe_saturation"),
        ("new", "notice_pause_unknown"),
        ("new", "notice_heartbeat_wait"),
        ("new", "notice_lease_wait"),
        ("new", "notice_permit_wait"),
        ("new", "notice_missing_binding"),
        ("failed", None),
        ("no_proven_cutoff", None),
        ("closed", None),
        ("missing_event", None),
        ("mismatched_event", None),
        ("new", "committed_pause"),
        ("new", "saturation"),
        ("new", "saturation-lost-ack"),
        ("new", "saturation-rollback"),
        ("new", "synthesis-timeout"),
        ("new", "denial"),
        ("new", "commit_unknown"),
        ("new", "claim_slot_refused"),
        ("new", "claim_commit_ack_lost"),
        ("new", "claim_rollback"),
        ("new", "claim_session_close_failed"),
        ("failed", "denial"),
        ("new", "other_rule_closed"),
        ("new", "other_rule_open"),
        ("new", "other_rule_unknown"),
        ("new", "stale_proof"),
        ("new", "observation_ack_unknown"),
        ("new", "committed_observation_ack_unknown"),
        ("new", "observation_ack_lost_after_commit"),
        ("new", "reviewed_closures"),
        ("new", "reviewed_closures_other_open"),
        ("new", "reviewed_closures_missing_observation"),
    ],
)
async def test_restricted_refresh_publishes_only_its_own_check_and_observation(
    migrated_database_url, monkeypatch, tmp_path, source, hold
):
    import json
    from asyncio import create_task, sleep, timeout, to_thread
    from contextlib import asynccontextmanager
    from datetime import UTC, datetime, timedelta
    from functools import partial
    from hashlib import sha256
    from pathlib import Path
    from threading import BoundedSemaphore
    from types import SimpleNamespace
    from uuid import uuid4
    from zoneinfo import ZoneInfo

    import httpx
    from alembic import command
    from alembic.config import Config
    from helpers.durable_test_clock import DisposableClock
    from integration.test_bark_sec_permits_pg import _append_hold
    from integration.test_monitor_disclosure_refresh_pg import setup
    from nexus.api.durable_sec import read_durable_sec_view
    from nexus.audit.service import append_audit_event
    from nexus.jobs.models import job_input_hash
    from nexus.market import object_store
    from nexus.monitoring import durable_sec_host as host
    from nexus.monitoring import durable_sec_storage as storage
    from nexus.monitoring.durable_sec_claims import claim_notice
    from nexus.monitoring.durable_sec_daily import freeze_durable_sec_pending
    from nexus.notifications.bark_sec_permits import (
        issue_permit,
        read_active_permit,
        read_observation_enable,
        revoke_permit,
    )
    from nexus.notifications.durable_sec_gate import DurableSecPublisher
    from nexus.notifications.worker import BarkSecWorkerSettings, run_bark_sec_worker
    from nexus.ops import bark_sec, durable_sec_index_local
    from nexus.ops import monitor_disclosure_refresh as refresh
    from nexus.ops import monitor_probe_idle as idle
    from nexus.paper import host_probe_state as probe
    from nexus.paper.manual_host_exit import record_host_exit
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
    from nexus.persistence.models.agents import AgentResearchRunRecord
    from nexus.persistence.models.backtest import (
        ExchangeCalendarAuthorityRecord,
        ExchangeCalendarSessionRecord,
    )
    from nexus.persistence.models.monitoring import MonitorPlan
    from nexus.persistence.models.paper import AgentPaperCycleRecord
    from nexus.persistence.models.runtime import (
        AuditEvent,
        IdempotencyRecord,
        Job,
        OutboxDeliveryAttempt,
        OutboxEvent,
        WorkerHeartbeat,
    )
    from nexus.persistence.models.sec_monitor import (
        BarkSecNoticeBinding,
        BarkSecObservationNotice,
        SecDiscoveryCheck,
        SecDiscoveryEvent,
        SecNotificationClaim,
    )
    from sqlalchemy import func, select
    from sqlalchemy.exc import DBAPIError, IntegrityError
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import SessionTransaction

    notice_case = (
        hold
        if hold
        in {
            "new_notice",
            "notice_cutoff",
            "permit_only",
            "notice_revoked",
            "notice_revoked_before_claim",
            "notice_synthesis_recovery_hold",
            "notice_timeout",
            "notice_probe_deadline",
            "notice_probe_saturation",
            "notice_pause_unknown",
            "notice_heartbeat_wait",
            "notice_lease_wait",
            "notice_permit_wait",
            "notice_missing_binding",
        }
        else None
    )
    wait_case = notice_case in {"notice_heartbeat_wait", "notice_lease_wait", "notice_permit_wait"}
    fault_case = notice_case in {
        "notice_probe_deadline",
        "notice_probe_saturation",
        "notice_pause_unknown",
    }
    should_notify = (
        notice_case
        in {
            "new_notice",
            "notice_revoked",
            "notice_revoked_before_claim",
            "notice_timeout",
            "notice_synthesis_recovery_hold",
        }
        or wait_case
    )
    if notice_case:
        hold = {
            "notice_probe_deadline": "committed_pause",
            "notice_probe_saturation": "saturation",
            "notice_pause_unknown": "denial",
        }.get(notice_case)
    real_scalar = AsyncSession.scalar
    # Every case needs an isolated bucket, including repeated checks after a
    # reviewed closure. Only scenarios that drive their own time start frozen.
    clock = DisposableClock(migrated_database_url)
    ack_lost = hold == "observation_ack_lost_after_commit"
    saturation = hold in {
        "saturation",
        "saturation-lost-ack",
        "saturation-rollback",
        "synthesis-timeout",
    }
    slot_refused = hold == "claim_slot_refused"
    manual_unknown = hold == "manual_unknown"
    committed = hold in {"committed_pause", "committed_observation_ack_unknown"}
    unconfirmed = hold == "commit_unknown" or notice_case == "notice_pause_unknown"
    # Only a verified rejection can resume restricted capture in a later bucket.
    denied = hold is not None and not (manual_unknown or saturation or committed or unconfirmed)
    frozen = bool(notice_case or ack_lost or saturation or manual_unknown or denied or unconfirmed)
    migrated_database_url = clock.uncached_url(migrated_database_url)
    factory, store, captured, pointer, calls, client, invoke = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    monkeypatch.setattr(AsyncSession, "scalar", real_scalar)
    for module in (storage, host):
        monkeypatch.setattr(module, "configured_exhibit_store", lambda session: store)
    collect_durable = durable_sec_index_local.collect_durable_index

    async def collect(settings, **kwargs):
        return await collect_durable(settings, **kwargs, store=store)

    monkeypatch.setattr(durable_sec_index_local, "collect_durable_index", collect)
    operation = uuid4()
    managed_version = fault_case or hold in {"synthesis-timeout", "manual_unknown"}
    worker = f"agent-paper-loop-{operation}:manual:{'a' * 64 if managed_version else 'test'}"
    host_version = f"nexus-manual-paper-v1+{'b' * 40}" if managed_version else "candidate-test"
    calendar_id = uuid4()
    missing_observation = hold in {
        "observation_ack_unknown",
        "committed_observation_ack_unknown",
        "reviewed_closures_missing_observation",
    }
    reviewed_bindings = {}
    reviewed_files = []
    use_reviewed_closures = hold in {
        "reviewed_closures",
        "reviewed_closures_other_open",
        "reviewed_closures_missing_observation",
    }

    async def check_downgrade_is_refused():
        config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
        code, predecessor = (
            ("SEC_OBJECT_PROBE_COMPATIBLE_READER_REQUIRED", "0147_sec_daily_batch_partition")
            if saturation
            else ("SEC_PROBE_COMPATIBLE_READER_ROLLBACK_REQUIRED", "0143_frozen_sol_reserve")
        )
        if hold == "manual_unknown":
            code, predecessor = (
                "SEC_MANUAL_HOLD_COMPATIBLE_READER_REQUIRED",
                "0154_sec_daily_filing_transport",
            )
        elif hold == "synthesis-timeout":
            code, predecessor = (
                "SEC_SYNTHESIS_TIMEOUT_COMPATIBLE_READER_REQUIRED",
                "0149_sec_monitor_only_bark",
            )
        elif notice_case is not None:
            code = "BARK_SEC_OBSERVATION_COMPATIBLE_READER_REQUIRED"
        with pytest.raises(DBAPIError, match=code):
            await to_thread(command.downgrade, config, predecessor)
        async with factory() as session:
            assert (
                await session.scalar(text("SELECT version_num FROM alembic_version"))
                == CURRENT_MIGRATION_HEAD
            )

    try:
        async with factory.begin() as session:
            db_now = await session.scalar(select(func.clock_timestamp()))
            # All simulated buckets belong to one New York session. Starting
            # near local midnight would leave only one of the two calendar rows.
            start_at = (db_now.astimezone(UTC) + timedelta(days=1)).replace(
                hour=15, minute=1, second=0, microsecond=0
            )
            await clock.set(session, start_at, running=not frozen)

        class ScenarioClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return clock.now().astimezone(tz)

        monkeypatch.setattr("nexus.research.sec_disclosure_index.datetime", ScenarioClock)
        monkeypatch.setattr("nexus.ops.research_identity_local.datetime", ScenarioClock)

        async with factory.begin() as session:
            plan = await session.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            assert plan is not None
            rule = await storage.enable_rule(
                session, account_id=pointer.account_id, plan_id=plan.id
            )
        if notice_case:
            sender = BarkSecWorkerSettings.model_validate(
                {
                    "DATABASE_URL": migrated_database_url,
                    "NEXUS_BARK_DEVICE_KEY": "fixture-device",
                    "NEXUS_BARK_ENCRYPTION_KEY": "0123456789abcdef",
                    "NEXUS_BARK_SEC_CONSUMER_KEY": "2" * 64,
                }
            )
            identity = sender.identity()
            async with factory.begin() as session:
                hold_id = await _append_hold(session, pointer.account_id)
            async with factory.begin() as session:
                permit = await issue_permit(
                    session,
                    operation_id=uuid4(),
                    account_id=pointer.account_id,
                    rule_id=rule.id,
                    recipient_digest=identity.recipient_digest,
                    consumer_digest=identity.consumer_digest,
                    covered_hold_ids=(hold_id,),
                    expires_at=await storage._time(session)
                    + (
                        timedelta(seconds=65)
                        if notice_case == "notice_permit_wait"
                        else timedelta(hours=1)
                    ),
                )
            effective_at = clock.now() + timedelta(seconds=45)
            if notice_case != "permit_only":
                operator = bark_sec.OperatorSettings.model_validate(
                    {
                        "DATABASE_URL": migrated_database_url,
                        "account_id": pointer.account_id,
                        "rule_ids": [rule.id],
                        "recipient_digest": identity.recipient_digest,
                        "consumer_digest": identity.consumer_digest,
                    }
                )
                for action in ("enable-observations", "observation-status"):
                    args = bark_sec._parser().parse_args(
                        [
                            "--config",
                            "unused",
                            action,
                            "--permit-id",
                            str(permit.id),
                            *(
                                ["--effective-at", effective_at.isoformat()]
                                if action == "enable-observations"
                                else []
                            ),
                        ]
                    )
                    assert (await bark_sec._manage(operator, args))["observation_effective_at"] == (
                        effective_at.isoformat()
                    )
            async with factory.begin() as session:
                await clock.set(session, effective_at + timedelta(seconds=5), running=False)
        async with factory.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            bucket = refresh._bucket(now)
            day = now.astimezone(ZoneInfo("America/New_York")).date()
            old = bucket - timedelta(days=1)
            end = bucket + timedelta(minutes=5)
            start = bucket - timedelta(minutes=5)
            session.add(
                ExchangeCalendarAuthorityRecord(
                    id=calendar_id,
                    exchange="XNYS",
                    source="isolated synthetic calendar",
                    version="observation-test-v1",
                    range_start=day,
                    range_end=day + timedelta(days=1),
                    query_parameters={},
                    completeness_status="complete",
                    content_hash="a" * 64,
                    published_at=old,
                    created_at=old,
                )
            )
            await session.flush()
            for offset in (0, 1):
                next_open = (end if source == "closed" else start) + timedelta(days=offset)
                session.add(
                    ExchangeCalendarSessionRecord(
                        calendar_authority_id=calendar_id,
                        session=day + timedelta(days=offset),
                        market_open_at=next_open,
                        market_close_at=next_open + timedelta(minutes=20),
                        decision_at=next_open + timedelta(hours=1),
                        created_at=old,
                    )
                )
            session.add(
                WorkerHeartbeat(
                    worker_id=worker,
                    queue="agent_paper",
                    started_at=now,
                    seen_at=now,
                    process_version=host_version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                )
            )
            await session.flush()
            # Seed the approved restricted state, while the actual capture entry
            # still validates its persisted identity and singleton heartbeat.
            state = probe.MonitorOnlyState(
                worker=worker,
                started=now.isoformat(),
                version=host_version,
                consecutive=1,
                total=1,
                reason=probe.MONITOR_REASON,
                stage="monitor_only_startup",
                stage_ms=0,
                elapsed_ms=0,
                operation_id=str(operation),
                recorded_at=now.isoformat(),
                admitting=False,
            )
            expected_probe = None
            if hold is not None:
                proof = probe.ResearchOnlyState(
                    **state.model_dump(exclude={"admitting", "reason", "stage"}),
                    clean_stop="a" * 64,
                    source_hold="b" * 64,
                    sealed_history=("a" if notice_case else "c") * 64,
                    notifications_allowed=False,
                    stage="independent_proof",
                    reason="READ_PROBE_DEADLINE" if committed else probe.DENY_REASON,
                    pause_outcome=None if committed else "commit_unknown",
                )
                if saturation or manual_unknown or denied:
                    proof = proof.model_copy(
                        update={
                            "reason": "RESEARCH_ONLY_ACTIVE",
                            "stage": "research_only_startup",
                            "consecutive": 0,
                            "total": 0,
                            "pause_outcome": None,
                        }
                    )
                if manual_unknown or denied:
                    probe._append_bark_hold(
                        session, pointer.account_id, operation, proof.sealed_history
                    )
                elif not notice_case:
                    bark = {"notifications_allowed": False, "seal": proof.sealed_history}
                    session.add(
                        IdempotencyRecord(
                            actor_id="synthetic-hold",
                            route=probe.BARK_HOLD_ROUTE,
                            idempotency_key=str(operation),
                            schema_version="host_bark_hold_v1",
                            request_hash=job_input_hash(bark),
                            response_payload=bark,
                        )
                    )
                state = proof
                expected_probe = proof
            await probe._store_state(
                session,
                pointer.account_id,
                state,
                probe.RESEARCH_SCHEMA if hold is not None else probe.MONITOR_SCHEMA,
                same=False,
                expected=None,
            )
            if use_reviewed_closures:
                original = (
                    b'{"status": "unavailable", "code": "IDENTITY_COLLECTION_FAILED", '
                    b'"stage": "directory", "requests": 1, "authority_registered": false, '
                    b'"execution_locked": true}'
                )
                assert sha256(original).hexdigest() == idle._DIRECTORY_FAILURE_RECEIPT_SHA256
                for minutes in (10, 5):
                    old_operation = str(uuid4())
                    archive = (
                        tmp_path
                        / ".secrets"
                        / "research-monitor-collections"
                        / f"index-0001045810-{old_operation}"
                    )
                    archive.mkdir(mode=0o700, parents=True)
                    archive.parent.chmod(0o700)
                    archive.parent.parent.chmod(0o700)
                    original_file = archive / "result.json"
                    original_file.write_bytes(original)
                    original_file.chmod(0o600)
                    reviewed_files.append(original_file)
                    old_claim = {
                        "account_id": str(pointer.account_id),
                        "operation_id": old_operation,
                        "scheduled_at": (bucket - timedelta(minutes=minutes)).isoformat(),
                        "listed_history": True,
                        "issuer_cik": "0001045810",
                        "archive_dir": str(archive),
                    }
                    claimed = await append_audit_event(
                        session,
                        actor_id="research-monitor",
                        action=refresh.CLAIM,
                        schema_version=refresh.SCHEMA,
                        occurred_at=now,
                        payload=old_claim,
                    )
                    finished = await append_audit_event(
                        session,
                        actor_id="research-monitor",
                        action=refresh.RESULT,
                        schema_version=refresh.SCHEMA,
                        occurred_at=now,
                        payload={
                            **old_claim,
                            "status": "failed",
                            "reason": "SEC_INDEX_REFRESH_FAILED",
                            "provider_requests": None,
                        },
                    )
                    binding = job_input_hash(
                        {
                            "claim_id": str(claimed.id),
                            "claim_hash": claimed.event_hash,
                            "result_id": str(finished.id),
                            "result_hash": finished.event_hash,
                            "original_receipt_sha256": idle._DIRECTORY_FAILURE_RECEIPT_SHA256,
                        }
                    )
                    reviewed_bindings[binding] = str(finished.id)
                monkeypatch.setattr(
                    idle, "_REVIEWED_DIRECTORY_FAILURES", frozenset(reviewed_bindings)
                )
            if hold in {
                "other_rule_open",
                "other_rule_unknown",
                "other_rule_closed",
                "reviewed_closures_other_open",
            }:
                past_claim = {
                    "operation_id": str(uuid4()),
                    "instrument_id": str(uuid4()),
                    "account_id": str(pointer.account_id),
                    "scheduled_at": (bucket - timedelta(minutes=5)).isoformat(),
                }
                await append_audit_event(
                    session,
                    actor_id="research-monitor",
                    action=refresh.CLAIM,
                    schema_version=refresh.SCHEMA,
                    occurred_at=now,
                    payload=past_claim,
                )
                if hold not in {"other_rule_open", "reviewed_closures_other_open"}:
                    settled_count = None if hold == "other_rule_unknown" else 1
                    await append_audit_event(
                        session,
                        actor_id="research-monitor",
                        action=refresh.RESULT,
                        schema_version=refresh.SCHEMA,
                        occurred_at=now,
                        payload={
                            **past_claim,
                            "status": "failed",
                            "provider_requests": settled_count,
                        },
                    )
            job_count = await session.scalar(select(func.count()).select_from(Job))
        if denied:
            from nexus.ops.pending_probe import ReadProbeDeadline

            async with factory.begin() as session:
                state = expected_probe = await probe.publish_probe_denial(
                    session,
                    account_id=pointer.account_id,
                    worker=worker,
                    started=now,
                    version=state.version,
                    previous=state,
                    deadline=ReadProbeDeadline("manual_requests", 10, 10),
                    operation_id=uuid4(),
                    pause_outcome="rejected",
                )
            assert type(expected_probe) is probe.ResearchOnlyState
            first_restricted_bucket = bucket + timedelta(minutes=5)
            same = await invoke(
                scheduled_at=bucket,
                calendar_id=calendar_id,
                restricted_worker=worker,
                expected_probe=expected_probe,
                first_restricted_bucket=first_restricted_bucket,
            )
            assert same["status"] == "unknown" and same["provider_requests"] == 0
            assert not calls
            async with factory() as session:
                assert (
                    await session.scalar(
                        select(AuditEvent).where(
                            AuditEvent.action == refresh.CLAIM,
                            AuditEvent.payload["restricted_worker"].astext == worker,
                        )
                    )
                    is None
                )
        elif manual_unknown:
            from unittest.mock import AsyncMock

            from nexus.paper import manual_unknown_hold

            # Keep the real publisher, account/send locks, audit and SEC entry here.
            monkeypatch.setattr(
                manual_unknown_hold, "closed_manual_proof", AsyncMock(return_value="d" * 64)
            )
            state = expected_probe = await manual_unknown_hold.publish_manual_unknown_hold(
                factory,
                account_id=pointer.account_id,
                request_id=uuid4(),
                operation_id=operation,
                worker=worker,
                repo_root=tmp_path,
            )
        if manual_unknown or denied or unconfirmed:
            bucket += timedelta(minutes=5)
            if denied or unconfirmed:
                # Give both cases the same valid time floor. An unknown commit
                # must still be rejected on its own evidence after the boundary.
                invoke = partial(invoke, first_restricted_bucket=bucket)
            end = bucket + timedelta(minutes=5)
            async with factory.begin() as session:
                now = await clock.set(session, bucket + timedelta(seconds=2), running=False)
                heartbeat = await session.scalar(
                    select(WorkerHeartbeat).where(WorkerHeartbeat.worker_id == worker)
                )
                heartbeat.seen_at = now
                for gate in (
                    probe.require_host_admitting,
                    probe.require_observation_host,
                    lambda db, account: probe.require_host_send(db, account, native_research=True),
                ):
                    with pytest.raises(ValueError):
                        await gate(session, pointer.account_id)
                with pytest.raises(ValueError):
                    await probe.require_bark_send(session)
                assert await probe.latest_probe_state(session, pointer.account_id) == expected_probe

        if hold == "stale_proof":
            expected_probe = state.model_copy(update={"total": state.total + 1})
        captured["clock"][0] = now

        if source in {"missing_event", "mismatched_event"}:
            evaluate = storage.evaluate_discovery

            def wrong_check_events(*args, **kwargs):
                original = evaluate(*args, **kwargs)
                dumped = original.model_dump(mode="json")
                prior = next(item for item in dumped["events"] if item["classification"] == "new")
                wrong_entry = {**prior["entry"], "primary_document": "other.htm"}
                wrong = {**prior, "entry": wrong_entry}
                if source == "missing_event":
                    wrong_number = "0000123456-26-000098"
                    wrong["event_key"] = prior["event_key"].replace("000099", "000098")
                    wrong["entry"]["accession_number"] = wrong_number
                    dumped["events"].append(wrong)
                else:
                    prior["entry"] = wrong_entry
                return SimpleNamespace(
                    model_dump=lambda **_: dumped,
                    events=original.events,
                    interval_end=original.interval_end,
                    result=original.result,
                    coverage=original.coverage,
                    reason=original.reason,
                )

            monkeypatch.setattr(storage, "evaluate_discovery", wrong_check_events)

        current_source = (
            "new" if source in {"missing_event", "mismatched_event", "late_check"} else source
        )

        def serve(request):
            calls.append(str(request.url))
            if request.url.host == "www.sec.gov":
                if current_source == "failed":
                    raise httpx.ReadTimeout("synthetic", request=request)
                return httpx.Response(
                    200, content=(tmp_path / "baseline/directory.json").read_bytes()
                )
            document = json.loads((tmp_path / "baseline/AAPL-submissions.json").read_bytes())
            document["filings"]["files"] = []
            if current_source == "new":
                recent = document["filings"]["recent"]
                for key, value in {
                    "accessionNumber": "0000123456-26-000099",
                    "form": "8-K",
                    "acceptanceDateTime": (
                        effective_at if notice_case == "notice_cutoff" else now
                    ).isoformat(),
                    "filingDate": now.date().isoformat(),
                    "primaryDocument": "independent-new.htm",
                }.items():
                    recent[key].append(value)
            return httpx.Response(200, json=document)

        monkeypatch.setattr(
            refresh, "_client", lambda: httpx.AsyncClient(transport=httpx.MockTransport(serve))
        )
        if notice_case == "notice_missing_binding":

            async def omit_binding(*_args, delivery_deadline):
                assert delivery_deadline is not None
                return None

            monkeypatch.setattr(storage, "bind_observation_notice", omit_binding)
        if saturation:
            from nexus.jobs.models import QueueName
            from nexus.jobs.repository import upsert_worker_heartbeat
            from nexus.ops.pending_probe import ReadProbeSaturation

            proof = ReadProbeSaturation(uuid4(), 5, 10)
            args = dict(
                account_id=pointer.account_id,
                worker=worker,
                started=now,
                version=host_version,
                proof=proof,
            )
            with pytest.raises(ValueError, match=probe.INVALID):
                await probe.publish_and_confirm_saturation_hold(
                    factory, **args, operation_id=uuid4()
                )

            class FaultedPublication:
                first = True

                def __init__(self, *, roll_back: bool = False) -> None:
                    self.roll_back = roll_back or hold == "saturation-rollback"

                @asynccontextmanager
                async def begin(self):
                    if not self.first:
                        async with factory.begin() as reader:
                            yield reader
                        return
                    self.first = False
                    async with factory.begin() as writer:
                        yield writer
                        if self.roll_back:
                            raise OSError("controlled rollback")
                    raise OSError("controlled lost acknowledgement")

            if hold == "saturation-rollback":
                with pytest.raises(ValueError, match=probe.INVALID):
                    await probe.publish_and_confirm_saturation_hold(
                        FaultedPublication(), **args, operation_id=operation
                    )
                async with factory.begin() as session:
                    previous = await probe.latest_probe_state(session, pointer.account_id)
                    assert previous is not None and previous.consecutive == 0
                    assert not await session.scalar(
                        select(AuditEvent.id).where(
                            AuditEvent.action == "research.monitor.pending_read_saturated"
                        )
                    )
                assert not calls
                return
            publish_factory = FaultedPublication() if hold == "saturation-lost-ack" else factory
            if hold == "synthesis-timeout":
                from nexus.paper import synthesis_live_hold
                from nexus.paper.manual_host_exit import record_host_exit
                from nexus.paper.synthesis_usage_acceptance import LiveSynthesisTimeout
                from nexus.workbench.read_service import WorkbenchReadService

                hold_input = LiveSynthesisTimeout(
                    uuid4(), uuid4(), uuid4(), now, now + timedelta(seconds=2), "1" * 64
                )

                async def closed_transport(*_args, **kwargs):
                    assert kwargs["cycle_id"] == hold_input.cycle_id
                    return hold_input

                async def full_history(*_args, **kwargs):
                    assert kwargs["now"] >= hold_input.lease_expires_at
                    assert kwargs["expected"] == hold_input

                # Original-run proof has a separate native transport/lease
                # test. This case exercises the actual persistence and SEC path.
                monkeypatch.setattr(
                    synthesis_live_hold, "inspect_live_synthesis_timeout", closed_transport
                )
                monkeypatch.setattr(
                    synthesis_live_hold, "confirm_live_synthesis_timeout", full_history
                )
                waiting = await synthesis_live_hold.publish_synthesis_timeout_hold(
                    factory,
                    account_id=pointer.account_id,
                    cycle_id=hold_input.cycle_id,
                    operation_id=operation,
                    worker=worker,
                )
                async with factory.begin() as session:
                    view, _ = await WorkbenchReadService(
                        session, now, expected_release_revision="b" * 40
                    )._loop_status(pointer.account_id)
                    assert (view.status, view.reason_code) == (
                        "degraded",
                        "SYNTHESIS_TIMEOUT_WAITING",
                    )
                waiting_result = await invoke(
                    scheduled_at=bucket,
                    calendar_id=calendar_id,
                    restricted_worker=worker,
                    expected_probe=waiting,
                )
                assert waiting_result["provider_requests"] == 0 and not calls
                with pytest.raises(IntegrityError, match="SEC_OBSERVATION_ORIGIN_INVALID"):
                    async with factory.begin() as session:
                        await session.execute(
                            text("""
                            INSERT INTO sec_discovery_checks
                                (id, rule_id, scheduled_at, checked_at, result, coverage,
                                 observation, reason)
                            VALUES
                                (:id, :rule, :bucket, :now, 'unknown', 'partial', '{}'::jsonb,
                                 'fixture')
                        """),
                            {"id": uuid4(), "rule": rule.id, "bucket": bucket, "now": now},
                        )
                assert (
                    await synthesis_live_hold.publish_synthesis_sec_ready(
                        factory, account_id=pointer.account_id, waiting=waiting, repo_root=tmp_path
                    )
                    is None
                )
                now += timedelta(seconds=3)
                async with factory.begin() as session:
                    await clock.set(session, now, running=False)
                    await upsert_worker_heartbeat(
                        session,
                        queue=QueueName.AGENT_PAPER,
                        worker_id=worker,
                        started_at=args["started"],
                        seen_at=now,
                        process_version=waiting.version,
                        migration_head=CURRENT_MIGRATION_HEAD,
                    )
                assert (
                    await synthesis_live_hold.publish_synthesis_sec_ready(
                        FaultedPublication(roll_back=True),
                        account_id=pointer.account_id,
                        waiting=waiting,
                        repo_root=tmp_path,
                    )
                    is None
                )
                state = await synthesis_live_hold.publish_synthesis_sec_ready(
                    FaultedPublication(),
                    account_id=pointer.account_id,
                    waiting=waiting,
                    repo_root=tmp_path,
                )
                assert state is not None and state.phase == "sec_ready"
                async with factory.begin() as session:
                    service = WorkbenchReadService(session, now, expected_release_revision="b" * 40)
                    view, _ = await service._loop_status(pointer.account_id)
                    assert (view.status, view.reason_code) == (
                        "degraded",
                        "SYNTHESIS_TIMEOUT_SEC_ONLY",
                    )
                    stopped = await session.begin_nested()
                    await record_host_exit(
                        session,
                        worker_id=worker,
                        started_at=args["started"],
                        process_version=state.version,
                    )
                    view, _ = await service._loop_status(pointer.account_id)
                    assert (view.status, view.reason_code) == (
                        "offline",
                        "SYNTHESIS_TIMEOUT_STOPPED",
                    )
                    await stopped.rollback()
            else:
                state = await probe.publish_and_confirm_saturation_hold(
                    publish_factory, **args, operation_id=operation
                )
                assert state.saturation_probe_id == str(proof.probe_id)
                with pytest.raises(ValueError, match=probe.INVALID):
                    await probe.publish_and_confirm_saturation_hold(
                        factory, **args, operation_id=operation
                    )
            expected_probe = state
            rejected = await invoke(
                scheduled_at=bucket,
                calendar_id=calendar_id,
                restricted_worker=worker,
                expected_probe=expected_probe,
            )
            assert rejected["provider_requests"] == 0 and not calls
            next_bucket = bucket + timedelta(minutes=5)
            while now < next_bucket:
                now += timedelta(seconds=15)
                async with factory.begin() as session:
                    await clock.set(session, now, running=False)
                    await probe.require_monitor_only_capture(
                        session, pointer.account_id, worker, expected_probe=state
                    )
                    pulse = await upsert_worker_heartbeat(
                        session,
                        queue=QueueName.AGENT_PAPER,
                        worker_id=worker,
                        started_at=args["started"],
                        seen_at=now,
                        process_version=state.version,
                        migration_head=CURRENT_MIGRATION_HEAD,
                    )
                    assert pulse.started_at == args["started"] and pulse.seen_at == now
                    with pytest.raises(probe.HostSendBlocked):
                        await probe.require_host_send(
                            session, pointer.account_id, native_research=True
                        )
                    with pytest.raises(probe.HostSendBlocked):
                        await probe.require_bark_sec_host_send(session, pointer.account_id)
            async with factory.begin() as session:
                with pytest.raises(ValueError, match=probe.INVALID):
                    await probe.publish_probe_state(
                        session,
                        account_id=pointer.account_id,
                        worker=worker,
                        started=args["started"],
                        version=state.version,
                        deadline=None,
                    )
            bucket = next_bucket
        if hold == "committed_pause":
            await check_downgrade_is_refused()
        if notice_case in {
            "notice_probe_deadline",
            "notice_probe_saturation",
            "notice_pause_unknown",
        }:
            async with factory.begin() as session:
                active = await read_active_permit(session, rule_id=rule.id)
                enable = await read_observation_enable(session, rule.id)
                assert active is not None and active.id == permit.id
                assert enable is not None and enable.permit_id == permit.id
        if missing_observation:

            async def missing_observation_acknowledgement(*_, **__):
                raise OSError("controlled local write acknowledgement missing")

            monkeypatch.setattr(
                host, "record_restricted_discovery", missing_observation_acknowledgement
            )
        elif ack_lost:
            real_record = host.record_restricted_discovery
            real_commit = SessionTransaction.commit

            async def capture_before_lost_ack(session, **kwargs):
                check = await real_record(session, **kwargs)
                session.info["lose_observation_ack"] = True
                return check

            def commit_without_ack(transaction, *args, **kwargs):
                lose = transaction.parent is None and transaction.session.info.pop(
                    "lose_observation_ack", False
                )
                committed = real_commit(transaction, *args, **kwargs)
                if lose:
                    raise OSError("controlled committed observation without acknowledgement")
                return committed

            monkeypatch.setattr(host, "record_restricted_discovery", capture_before_lost_ack)
            monkeypatch.setattr(SessionTransaction, "commit", commit_without_ack)
        if hold == "reviewed_closures":
            async with factory.begin() as session:
                with pytest.raises(ValueError, match="HOST_READ_PROBE_STATE_INVALID"):
                    await idle.require_monitor_probe_idle(session, pointer.account_id)
                for check in (
                    lambda: probe.require_host_admitting(session, pointer.account_id),
                    lambda: probe.require_host_send(
                        session, pointer.account_id, native_research=True
                    ),
                    lambda: probe.require_bark_send(session),
                    lambda: probe.require_monitor_only_capture(session, pointer.account_id, worker),
                ):
                    with pytest.raises(ValueError, match="MANUAL_HOST_NOT_READY"):
                        await check()
            evidence_file = reviewed_files[-1]
            verified_bytes = evidence_file.read_bytes()
            for changed in (False, True):
                evidence_file.unlink()
                if changed:
                    evidence_file.write_bytes(
                        verified_bytes.replace(b'"requests": 1', b'"requests": 2')
                    )
                    evidence_file.chmod(0o600)
                rejected = await invoke(
                    scheduled_at=bucket,
                    calendar_id=calendar_id,
                    restricted_worker=worker,
                    expected_probe=expected_probe,
                )
                assert rejected["provider_requests"] == 0 and not calls
                assert rejected["items"] and all(
                    item == {"status": "unknown", "reason": "SEC_BASELINE_SCOPE_UNAVAILABLE"}
                    for item in rejected["items"]
                )
                if not changed:
                    evidence_file.write_bytes(verified_bytes)
                    evidence_file.chmod(0o600)
            evidence_file.write_bytes(verified_bytes)
        if slot_refused:

            def unexpected_read():
                pytest.fail("slot refusal must happen before an object reader starts")

            async def refused_identity(*_args):
                return await object_store._run_object_io(unexpected_read)

            with monkeypatch.context() as fault:
                fault.setattr(object_store, "_OBJECT_IO_GATE", BoundedSemaphore(0))
                fault.setattr(host, "current_identity", refused_identity)
                refused = await invoke(
                    scheduled_at=bucket,
                    calendar_id=calendar_id,
                    restricted_worker=worker,
                    expected_probe=expected_probe,
                )
            assert refused["items"] == [
                {"status": "unknown", "reason": "SEC_BASELINE_SCOPE_UNAVAILABLE"}
            ]
            assert refused["provider_requests"] == refused["model_requests"] == 0
            assert not calls
            async with factory.begin() as session:
                assert await session.scalar(select(SecDiscoveryCheck)) is None
                assert (
                    await session.scalar(
                        select(AuditEvent).where(
                            AuditEvent.action.in_((refresh.CLAIM, refresh.RESULT))
                        )
                    )
                    is None
                )
                assert await probe.latest_probe_state(session, pointer.account_id) == expected_probe
                later = bucket + timedelta(minutes=5, seconds=1)
                now = await clock.set(session, later, running=False)
                heartbeat = await session.scalar(
                    select(WorkerHeartbeat).where(WorkerHeartbeat.worker_id == worker)
                )
                heartbeat.seen_at = now
            captured["clock"][0] = now
            bucket = refresh._bucket(now)
        if hold in {"claim_commit_ack_lost", "claim_rollback", "claim_session_close_failed"}:
            real_claim = refresh._claim
            real_commit = SessionTransaction.commit
            real_close = AsyncSession.close
            captured_claims = []

            async def claim_before_boundary_failure(session, **kwargs):
                claim = await real_claim(session, **kwargs)
                assert claim is not None and "operation_id" in claim
                captured_claims.append(claim["operation_id"])
                session.info["lose_claim_confirmation"] = True
                return claim

            def commit_with_claim_failure(transaction, *args, **kwargs):
                if transaction.parent is not None or not transaction.session.info.pop(
                    "lose_claim_confirmation", False
                ):
                    return real_commit(transaction, *args, **kwargs)
                if hold == "claim_rollback":
                    transaction.rollback()
                    raise ValueError("claim commit failed before submission")
                committed = real_commit(transaction, *args, **kwargs)
                if hold == "claim_commit_ack_lost":
                    raise ValueError("claim commit acknowledgement lost")
                transaction.session.info["lose_close_confirmation"] = True
                return committed

            async def close_after_claim(session):
                lose = session.info.pop("lose_close_confirmation", False)
                await real_close(session)
                if lose:
                    raise ValueError("session close acknowledgement lost")

            with monkeypatch.context() as fault:
                fault.setattr(refresh, "_claim", claim_before_boundary_failure)
                fault.setattr(SessionTransaction, "commit", commit_with_claim_failure)
                fault.setattr(AsyncSession, "close", close_after_claim)
                result = await invoke(
                    scheduled_at=bucket,
                    calendar_id=calendar_id,
                    restricted_worker=worker,
                    expected_probe=expected_probe,
                )
            assert result["reason"] == "SEC_INDEX_REFRESH_UNAVAILABLE"
            assert result["provider_requests"] == result["model_requests"] == 0
            assert not calls and len(captured_claims) == 1
            async with factory() as session:
                claims = (
                    await session.scalars(
                        select(AuditEvent).where(AuditEvent.action == refresh.CLAIM)
                    )
                ).all()
                assert [claim.payload["operation_id"] for claim in claims] == (
                    [] if hold == "claim_rollback" else captured_claims
                )
                assert (
                    await session.scalar(
                        select(AuditEvent).where(AuditEvent.action == refresh.RESULT)
                    )
                    is None
                )
                assert await session.scalar(select(SecDiscoveryCheck)) is None
                assert await probe.latest_probe_state(session, pointer.account_id) == expected_probe
                assert await session.scalar(select(func.count()).select_from(Job)) == job_count
                assert await session.scalar(select(func.count()).select_from(OutboxEvent)) == 0
            return
        if source == "late_check":
            record = host.record_restricted_discovery

            async def record_in_next_bucket(session, **kwargs):
                async with factory.begin() as clock_session:
                    await clock.set(clock_session, bucket + timedelta(minutes=5), running=False)
                return await record(session, **kwargs)

            monkeypatch.setattr(host, "record_restricted_discovery", record_in_next_bucket)
            monkeypatch.setattr(
                refresh,
                "refresh_disclosure_observations",
                partial(
                    refresh.refresh_disclosure_observations, only_instrument=rule.instrument_id
                ),
            )
        result = await invoke(
            scheduled_at=bucket,
            calendar_id=calendar_id,
            restricted_worker=worker,
            expected_probe=expected_probe,
        )

        async def assert_resume_without_delivery():
            resumed_operation = uuid4()
            resumed_worker = f"agent-paper-loop-{resumed_operation}:manual:{'e' * 64}"
            await factory.kw["bind"].dispose()
            async with factory.begin() as session:
                resumed_at = await clock.set(session, now + timedelta(seconds=2), running=False)
                original_beat = await session.scalar(
                    select(WorkerHeartbeat).where(WorkerHeartbeat.worker_id == worker)
                )
                await record_host_exit(
                    session,
                    worker_id=worker,
                    started_at=original_beat.started_at,
                    process_version=original_beat.process_version,
                )
                session.add(
                    WorkerHeartbeat(
                        worker_id=resumed_worker,
                        queue="agent_paper",
                        started_at=resumed_at,
                        seen_at=resumed_at,
                        process_version=host_version,
                        migration_head=CURRENT_MIGRATION_HEAD,
                    )
                )
                recovered = probe.MonitorOnlyState(
                    worker=resumed_worker,
                    started=resumed_at.isoformat(),
                    version=host_version,
                    consecutive=1,
                    total=1,
                    reason=probe.MONITOR_REASON,
                    stage="monitor_only_startup",
                    elapsed_ms=0,
                    stage_ms=0,
                    operation_id=str(resumed_operation),
                    recorded_at=resumed_at.isoformat(),
                    admitting=False,
                )
                await probe._store_state(
                    session,
                    pointer.account_id,
                    recovered,
                    probe.MONITOR_SCHEMA,
                    same=False,
                    expected=state,
                )
            async with factory.begin() as session:
                await probe.require_bark_sec_host_send(
                    session, pointer.account_id, monitor_operation_id=str(resumed_operation)
                )
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(
                    lambda _: pytest.fail("a fault observation must not reach transport")
                )
            ) as transport:
                assert (
                    await run_bark_sec_worker(
                        sender, run_forever=False, client=transport, clock=clock.now
                    )
                    == 0
                )

        if unconfirmed:
            # An indeterminate pause is not a denial and cannot authorize observation.
            assert result["status"] == "unknown" and not calls
            assert result["provider_requests"] == result["model_requests"] == 0
            async with factory() as session:
                assert await session.scalar(select(SecDiscoveryCheck.id)) is None
                assert await session.scalar(select(SecDiscoveryEvent.id)) is None
                assert await session.scalar(select(OutboxEvent.id)) is None
                assert await session.scalar(select(SecNotificationClaim.id)) is None
                assert await session.scalar(select(func.count()).select_from(Job)) == job_count
                assert (
                    await session.scalar(
                        select(AuditEvent).where(
                            AuditEvent.action.in_((refresh.CLAIM, refresh.RESULT))
                        )
                    )
                    is None
                )
            if fault_case:
                await assert_resume_without_delivery()
            return
        if source == "late_check":
            assert result["status"] == "unknown", result
            (item,) = result["items"]
            assert item["status"] == "refreshed" and "check_id" not in item
            assert item["check_status"] == "unknown"
            assert item["check_reason"] == "MONITOR_REFRESH_BUCKET_UNAVAILABLE"
            assert result["provider_requests"] == len(calls) == 2
            async with factory() as session:
                claims = select(AuditEvent).where(AuditEvent.action == refresh.CLAIM)
                receipts = select(AuditEvent).where(AuditEvent.action == refresh.RESULT)
                claim = (await session.scalars(claims)).one()
                receipt = (await session.scalars(receipts)).one()
                assert receipt.payload["operation_id"] == claim.payload["operation_id"]
                assert receipt.payload["status"] == "refreshed"
                assert receipt.payload["snapshot_id"] == item["snapshot_id"]
                assert await session.scalar(select(SecDiscoveryCheck.id)) is None
                assert await session.scalar(select(SecDiscoveryEvent.id)) is None
                assert await session.scalar(select(OutboxEvent.id)) is None
                assert await session.scalar(select(func.count()).select_from(Job)) == job_count
            repeated = await invoke(
                scheduled_at=bucket,
                calendar_id=calendar_id,
                restricted_worker=worker,
            )
            assert repeated["status"] == "missed_bucket" and repeated["provider_requests"] == 0
            assert len(calls) == 2
            return
        if ack_lost:
            from nexus.ops.monitor_probe_idle import require_monitor_probe_idle

            assert result["status"] == "unknown"
            assert result["reason"] == refresh.OBSERVATION_WRITE_UNCONFIRMED
            assert len(calls) == 2
            async with factory() as session:
                check = (await session.scalars(select(SecDiscoveryCheck))).one()
                receipt = (
                    await session.scalars(
                        select(AuditEvent).where(AuditEvent.action == refresh.RESULT)
                    )
                ).one()
                assert check.observation["observation_receipt_id"] == str(receipt.id)
                await require_monitor_probe_idle(session, pointer.account_id)
            repeated = await invoke(
                scheduled_at=bucket,
                calendar_id=calendar_id,
                restricted_worker=worker,
                expected_probe=expected_probe,
            )
            assert repeated["items"] == [{"status": "already_claimed"}], repeated
            assert repeated["provider_requests"] == 0

            async with factory.begin() as session:
                await clock.set(session, end, running=False)
            expired = await invoke(
                scheduled_at=bucket,
                calendar_id=calendar_id,
                restricted_worker=worker,
                expected_probe=expected_probe,
            )
            assert expired["status"] == "missed_bucket", expired
            assert expired["reason"] == "MONITOR_REFRESH_BUCKET_UNAVAILABLE"
            assert expired["provider_requests"] == 0 and expired["items"] == []
            assert len(calls) == 2
            async with factory() as session:
                assert (await session.scalars(select(SecDiscoveryCheck.id))).one() == check.id
                assert (
                    await session.scalars(
                        select(AuditEvent.id).where(AuditEvent.action == refresh.RESULT)
                    )
                ).one() == receipt.id
                assert await session.scalar(select(OutboxEvent.id)) is None
                assert await session.scalar(select(SecNotificationClaim.id)) is None
                assert await session.scalar(select(func.count()).select_from(Job)) == job_count
            return
        if missing_observation:
            assert result["status"] == "unknown"
            assert result["reason"] == refresh.OBSERVATION_WRITE_UNCONFIRMED
            assert len(calls) == 2
            async with factory() as session:
                assert await session.scalar(select(SecDiscoveryCheck)) is None
                assert (
                    await session.scalar(
                        select(AuditEvent).where(AuditEvent.action == refresh.RESULT)
                    )
                    is not None
                )
                assert await session.scalar(select(OutboxEvent)) is None
                from nexus.ops.monitor_probe_idle import require_held_disclosure_closed

                # A collection receipt alone never closes a restricted observation.
                with pytest.raises(ValueError, match="^HOST_READ_PROBE_STATE_INVALID$"):
                    await require_held_disclosure_closed(session, pointer.account_id)
            # Even a fresh caller without the process-local latch cannot start
            # another capture from the raw receipt alone.
            repeated = await invoke(
                scheduled_at=bucket,
                calendar_id=calendar_id,
                restricted_worker=worker,
                expected_probe=expected_probe,
            )
            assert repeated["status"] == "unknown"
            assert repeated["items"] and all(
                item == {"status": "unknown", "reason": "SEC_BASELINE_SCOPE_UNAVAILABLE"}
                for item in repeated["items"]
            )
            assert repeated["provider_requests"] == 0 and len(calls) == 2
            await check_downgrade_is_refused()

            await factory.kw["bind"].dispose()
            async with factory.begin() as session:
                restarted_at = await clock.set(session, now + timedelta(minutes=1))
            new_operation = uuid4()
            new_worker = f"agent-paper-loop-{new_operation}:manual:test"
            source_proof = probe.MonitorReplacement(operation, worker, "candidate-test", "b" * 64)
            for publish, kwargs in (
                (probe.publish_monitor_only_start, {}),
                (probe.publish_research_only_start, {"source": source_proof, "model_id": uuid4()}),
            ):
                with pytest.raises(ValueError, match="HOST_READ_PROBE_STATE_INVALID"):
                    async with factory.begin() as session:
                        session.add(
                            WorkerHeartbeat(
                                worker_id=new_worker,
                                queue="agent_paper",
                                started_at=restarted_at,
                                seen_at=restarted_at,
                                process_version="candidate-test",
                                migration_head=CURRENT_MIGRATION_HEAD,
                            )
                        )
                        await session.flush()
                        assert (
                            await probe._verified_host(
                                session,
                                worker=new_worker,
                                started=restarted_at,
                                version="candidate-test",
                            )
                            >= restarted_at
                        )
                        await publish(
                            session,
                            account_id=pointer.account_id,
                            worker=new_worker,
                            started=restarted_at,
                            version="candidate-test",
                            operation_id=new_operation,
                            **kwargs,
                        )
                async with factory() as session:
                    assert await probe.latest_probe_state(session, pointer.account_id) == state
            return
        if hold in {
            "other_rule_open",
            "other_rule_unknown",
            "stale_proof",
            "reviewed_closures_other_open",
        }:
            assert not calls and result["provider_requests"] == 0
            async with factory() as session:
                assert await session.scalar(select(SecDiscoveryCheck)) is None
            return
        if source == "closed":
            assert result["status"] == "market_closed"
            assert not calls
            async with factory() as session:
                assert await session.scalar(select(SecDiscoveryCheck)) is None
            return
        if (
            source in {"missing_event", "mismatched_event"}
            or notice_case == "notice_missing_binding"
        ):
            assert result["status"] == "unknown", result
            assert result["items"][0]["status"] == "refreshed"
            assert result["items"][0]["check_status"] == "unknown"
            assert "check_id" not in result["items"][0]
            assert result["items"][0]["check_reason"] == "SEC_OBSERVATION_CHECK_UNAVAILABLE"
            async with factory() as session:
                assert await session.scalar(select(SecDiscoveryCheck)) is None
                assert await session.scalar(select(SecDiscoveryEvent)) is None
                assert await session.scalar(select(OutboxEvent)) is None
                assert await session.scalar(select(BarkSecObservationNotice)) is None
                assert await session.scalar(select(SecNotificationClaim)) is None
                assert await session.scalar(
                    select(AuditEvent).where(AuditEvent.action == refresh.RESULT)
                )
            return
        assert result["status"] == ("blocked" if source == "failed" else "refreshed"), result
        assert "check_id" in result["items"][0], result
        captured_requests = len(calls)
        repeat = await invoke(
            scheduled_at=bucket,
            calendar_id=calendar_id,
            restricted_worker=worker,
            expected_probe=expected_probe,
        )
        assert repeat["items"] == [{"status": "already_claimed"}]
        assert len(calls) == captured_requests

        async with factory.begin() as session:
            check = (await session.scalars(select(SecDiscoveryCheck))).one()
            event = await session.scalar(select(SecDiscoveryEvent))
            run = await session.get(AgentResearchRunRecord, pointer.source_run_id)
            receipt = (
                await session.scalars(
                    select(AuditEvent).where(
                        AuditEvent.action == refresh.RESULT,
                        AuditEvent.payload["restricted_worker"].astext == worker,
                    )
                )
            ).one()
            assert check.observation["observation_receipt_id"] == str(receipt.id)
            if hold is not None:
                assert receipt.payload["restricted_probe_total"] == state.total
                assert receipt.payload["restricted_worker"] == state.worker
                assert "managed_capture" not in receipt.payload
            if use_reviewed_closures:
                evidence = {
                    "proof_version": "sec_directory_failure_closure_v1",
                    "archive_sha256": idle._DIRECTORY_FAILURE_RECEIPT_SHA256,
                    "result_bindings": reviewed_bindings,
                }
                assert receipt.payload["reviewed_legacy_closure"] == evidence
                claim = await session.scalar(
                    select(AuditEvent).where(
                        AuditEvent.action == refresh.CLAIM,
                        AuditEvent.payload["operation_id"].astext
                        == receipt.payload["operation_id"],
                    )
                )
                assert claim.payload["reviewed_legacy_closure"] == evidence
                for result_id in reviewed_bindings.values():
                    old_result = await session.get(AuditEvent, result_id)
                    assert old_result.payload["provider_requests"] is None
            assert await session.scalar(select(func.count()).select_from(Job)) == job_count
            assert await session.scalar(select(func.count()).select_from(OutboxEvent)) == int(
                should_notify
            )
            assert await session.scalar(
                select(func.count()).select_from(SecNotificationClaim)
            ) == int(should_notify)
            view = await read_durable_sec_view(
                session,
                run,
                now=await storage._time(session),
                include_notice=True,
                include_research=True,
            )
            assert view is not None
            assert view.latest_check is not None
            if source != "new":
                assert (check.result, check.coverage) == (
                    "unknown",
                    "unknown" if source == "failed" else "partial",
                )
                assert view.latest_check.reason == (
                    "collection_failed" if source == "failed" else "accepted_cutoff_unproven"
                )
                assert event is None and not view.events
            else:
                cycle = await session.scalar(
                    select(AgentPaperCycleRecord).where(
                        AgentPaperCycleRecord.account_id == pointer.account_id
                    )
                )
                assert await freeze_durable_sec_pending(
                    session,
                    cycle_id=cycle.id,
                    instrument_id=rule.instrument_id,
                    as_of=await storage._time(session),
                ) == (None, None)

        if source == "failed":
            # A fresh later bucket may recover without reusing or amending
            # the failed bucket's original claim, receipt, or outcome.
            await factory.kw["bind"].dispose()
            later = bucket + timedelta(minutes=5, seconds=2)
            async with factory.begin() as session:
                now = await clock.set(session, later)
                heartbeat = await session.scalar(
                    select(WorkerHeartbeat).where(WorkerHeartbeat.worker_id == worker)
                )
                heartbeat.seen_at = now

            captured["clock"][0] = now
            current_source = "new"
            recovered = await invoke(
                scheduled_at=refresh._bucket(now),
                calendar_id=calendar_id,
                restricted_worker=worker,
                expected_probe=expected_probe,
            )
            assert recovered["status"] == "refreshed" and "check_id" in recovered["items"][0], (
                recovered
            )
            async with factory() as session:
                checks = (
                    await session.scalars(
                        select(SecDiscoveryCheck).order_by(SecDiscoveryCheck.scheduled_at)
                    )
                ).all()
                assert [row.result for row in checks] == ["unknown", "true"]
                assert checks[0].id == check.id and checks[0].reason == "SEC_INDEX_REFRESH_FAILED"
                assert (
                    await session.scalar(select(func.count()).select_from(SecDiscoveryEvent)) == 1
                )
                assert await session.scalar(select(func.count()).select_from(OutboxEvent)) == 0
            return
        if manual_unknown or hold == "denial":
            if manual_unknown:
                await check_downgrade_is_refused()
            # Exercise the installed production trigger directly. Corrupt inputs are
            # confined to a disposable database and rolled back after each rejection.
            mutations = (
                (
                    "UPDATE public.idempotency_records SET response_payload="
                    "jsonb_set(response_payload,'{total}','999') "
                    "WHERE schema_version='host_research_only_v1'",
                    "UPDATE public.idempotency_records SET response_payload="
                    "jsonb_set(response_payload,'{notifications_allowed}','true') "
                    "WHERE schema_version='host_research_only_v1'",
                    "UPDATE public.audit_events SET payload=payload-'restricted_probe_total' "
                    "WHERE action='research.monitor.disclosure_refresh_result'",
                )
                if hold == "denial"
                else (
                    "UPDATE public.idempotency_records SET response_payload="
                    "jsonb_set(response_payload,'{operation_id}','\"%\"') "
                    "WHERE schema_version='host_manual_unknown_hold_v1'",
                    "UPDATE public.audit_events SET payload=payload-'scheduled_at' "
                    "WHERE action='research.monitor.disclosure_refresh_result'",
                    "UPDATE public.audit_events SET payload=jsonb_set(payload,'{scheduled_at}',"
                    "to_jsonb((clock_timestamp()+interval '1 hour')::text)) "
                    "WHERE action='research.monitor.disclosure_refresh_result'",
                    "UPDATE public.audit_events SET payload=jsonb_set(payload,'{scheduled_at}',"
                    "(SELECT to_jsonb(occurred_at::text) FROM public.audit_events "
                    "WHERE action='paper.host.manual_unknown_hold')) "
                    "WHERE action='research.monitor.disclosure_refresh_result'",
                    "UPDATE public.audit_events SET payload=jsonb_set(payload,'{scheduled_at}',"
                    "to_jsonb((clock_timestamp()-interval '1 day')::text)) "
                    "WHERE action='research.monitor.disclosure_refresh_result'",
                    "UPDATE public.idempotency_records SET schema_version='unknown-hold' "
                    "WHERE schema_version='host_manual_unknown_hold_v1'",
                )
            )

            async def trigger_insert(session):
                await session.execute(
                    text(
                        "CREATE TEMP TABLE sec_discovery_checks "
                        "(LIKE public.sec_discovery_checks) ON COMMIT DROP"
                    )
                )
                await session.execute(
                    text(
                        "CREATE TRIGGER verify_manual_hold BEFORE INSERT ON "
                        "pg_temp.sec_discovery_checks FOR EACH ROW EXECUTE FUNCTION "
                        "public.sec_observation_origin_guard()"
                    )
                )
                await session.execute(
                    text(
                        "INSERT INTO pg_temp.sec_discovery_checks "
                        "SELECT * FROM public.sec_discovery_checks"
                    )
                )

            async with factory.begin() as session:
                await trigger_insert(session)
            for mutation in mutations:
                with pytest.raises(IntegrityError, match="SEC_OBSERVATION_ORIGIN_INVALID"):
                    async with factory.begin() as session:
                        await session.execute(text("SET LOCAL session_replication_role=replica"))
                        await session.execute(text(mutation))
                        await session.execute(text("SET LOCAL session_replication_role=origin"))
                        await trigger_insert(session)
        if source != "new":
            return
        async with factory.begin() as session:
            assert (check.result, check.coverage) == ("true", "partial")
            assert event is not None and event.observation_receipt_id == receipt.id
            assert view.event_count == 1
            assert view.events[0].research_status == "observation_only"
            assert (view.events[0].notice is not None) is should_notify
            assert not await claim_notice(
                session,
                account_id=rule.account_id,
                instrument_id=rule.instrument_id,
                event_key=event.event_key,
                outbox_id=uuid4(),
                legacy_trigger_id=None,
                now=now,
            )
            event_id = event.id
        if should_notify:
            async with factory() as session:
                proof = await session.get(BarkSecObservationNotice, event_id)
                assert proof.check_id == check.id and proof.permit_id == permit.id
                binding = await session.get(BarkSecNoticeBinding, proof.outbox_id)
                assert binding.discovery_id == event_id and binding.permit_id == proof.permit_id
            if notice_case == "notice_revoked_before_claim":
                notice = view.events[0].notice
                assert notice is not None
                assert notice.attempt_count == 0 and notice.closeout_reason is None
                async with factory.begin() as session:
                    await revoke_permit(session, permit_id=permit.id, operation_id=uuid4())
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(
                        lambda _: pytest.fail("a revoked unclaimed notice must never send")
                    )
                ) as transport:
                    assert (
                        await run_bark_sec_worker(
                            sender, run_forever=False, client=transport, clock=clock.now
                        )
                        == 0
                    )
                async with factory() as session:
                    view = await read_durable_sec_view(
                        session, run, now=await storage._time(session), include_notice=True
                    )
                    assert view.events[0].notice is not None
                    notice = view.events[0].notice
                    assert (notice.status, notice.attempt_count, notice.closeout_reason) == (
                        "queued",
                        0,
                        "permit_revoked",
                    )
                    assert (
                        await session.scalar(
                            select(func.count()).select_from(OutboxDeliveryAttempt)
                        )
                        == 0
                    )
                return
            if notice_case == "notice_synthesis_recovery_hold":
                async with factory.begin() as session:
                    await probe._require_bark_publication_fence(session)
                    probe._append_bark_hold(session, pointer.account_id, operation, "a" * 64)
                async with factory.begin() as session:
                    assert await read_active_permit(session, rule_id=rule.id) is None
                    with pytest.raises(probe.HostSendBlocked, match=probe.PAUSED):
                        await probe.require_bark_sec_host_send(
                            session, pointer.account_id, monitor_operation_id=str(operation)
                        )
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(
                        lambda _: pytest.fail("the restricted recovery must deny transport")
                    )
                ) as transport:
                    assert (
                        await run_bark_sec_worker(
                            sender, run_forever=False, client=transport, clock=clock.now
                        )
                        == 0
                    )
                async with factory.begin() as session:
                    outbox = await session.get(OutboxEvent, proof.outbox_id)
                    assert outbox.status == "queued" and outbox.attempt_count == 0
                return
            posts = []
            crossed_boundaries = []

            def accept(request):
                posts.append(request.url.path)
                if notice_case == "notice_timeout":
                    raise httpx.ReadTimeout("synthetic wait after request", request=request)
                return httpx.Response(200, json={"code": 200})

            if notice_case == "notice_revoked":
                send = DurableSecPublisher.__call__

                async def revoke_after_claim(publisher, message):
                    assert message.event_id == proof.outbox_id and message.delivery is not None
                    async with factory.begin() as session:
                        await revoke_permit(session, permit_id=permit.id, operation_id=uuid4())
                    await send(publisher, message)

                monkeypatch.setattr(DurableSecPublisher, "__call__", revoke_after_claim)

            if wait_case:
                send = DurableSecPublisher.__call__

                async def cross_expiry_while_waiting(publisher, message):
                    async with factory.begin() as locker:
                        original = await locker.scalar(
                            select(OutboxEvent)
                            .where(OutboxEvent.id == message.event_id)
                            .with_for_update()
                        )
                        assert original.status == "delivering" and message.delivery is not None
                        locker_pid = await locker.scalar(text("SELECT pg_backend_pid()"))
                        sending = create_task(send(publisher, message))
                        async with timeout(10):
                            while True:
                                async with factory() as observer:
                                    is_blocked = await observer.scalar(
                                        text("""
                                        SELECT EXISTS(
                                          SELECT FROM pg_stat_activity
                                          WHERE :locker = ANY(pg_blocking_pids(pid)))
                                    """),
                                        {"locker": locker_pid},
                                    )
                                if is_blocked:
                                    break
                                assert not sending.done()
                                await sleep(0.05)
                        boundary = {
                            "notice_heartbeat_wait": now + timedelta(seconds=31),
                            "notice_lease_wait": message.delivery.expires_at,
                            "notice_permit_wait": permit.expires_at,
                        }[notice_case]
                        async with factory.begin() as advance:
                            # Remap only the already installed disposable clock's value.
                            await advance.execute(
                                text("""
                                UPDATE fixture_clock.durable_clock_owner SET logical_at=:at
                                WHERE database_name=current_database() AND token=:owner
                            """),
                                {"at": boundary, "owner": clock.token},
                            )
                            if notice_case != "notice_heartbeat_wait":
                                pulse = await advance.scalar(
                                    select(WorkerHeartbeat).where(
                                        WorkerHeartbeat.worker_id == worker
                                    )
                                )
                                pulse.seen_at = boundary
                        clock.logical = boundary
                        crossed_boundaries.append(boundary)
                    await sending

                monkeypatch.setattr(DurableSecPublisher, "__call__", cross_expiry_while_waiting)

            async with httpx.AsyncClient(transport=httpx.MockTransport(accept)) as transport:
                await run_bark_sec_worker(
                    sender, run_forever=False, client=transport, clock=clock.now
                )
                assert (
                    await run_bark_sec_worker(
                        sender, run_forever=False, client=transport, clock=clock.now
                    )
                    == 0
                )
            if wait_case:
                assert len(crossed_boundaries) == 1
            assert posts == ([] if notice_case == "notice_revoked" or wait_case else ["/push"])
            async with factory.begin() as session:
                outbox = await session.get(OutboxEvent, proof.outbox_id)
                assert outbox.attempt_count == 1
                assert (
                    await session.scalar(select(func.count()).select_from(OutboxDeliveryAttempt))
                    == 1
                )
                view = await read_durable_sec_view(
                    session,
                    run,
                    now=await storage._time(session),
                    include_notice=True,
                    include_research=True,
                )
                assert view.events[0].research_status == "observation_only"
                assert view.events[0].notice.status == (
                    "published" if notice_case == "new_notice" else "dead_letter"
                )
                if notice_case == "notice_timeout":
                    assert view.events[0].notice.failure_reason == "READ_TIMEOUT"
                    assert view.events[0].notice.server_result == "unconfirmed"
        if fault_case:
            await assert_resume_without_delivery()
        if notice_case:
            # An event already committed cannot be granted a second notice or
            # given its first one retrospectively even with a real permit.
            with pytest.raises(IntegrityError, match="BARK_SEC_OBSERVATION_NOTICE_INVALID"):
                async with factory.begin() as session:
                    await session.execute(
                        text("""
                          INSERT INTO bark_sec_observation_notices
                            (discovery_id,outbox_id,permit_id,check_id,host_operation_id)
                          VALUES (:event,:outbox,:permit,:check,:operation)
                        """),
                        {
                            "event": event_id,
                            "outbox": uuid4(),
                            "permit": permit.id,
                            "check": check.id,
                            "operation": operation,
                        },
                    )
        if hold == "denial" or saturation:
            await check_downgrade_is_refused()
            races = ["newer_hold", "unmarked_event"]
            if hold == "synthesis-timeout":
                races.extend(("wrong_schema", "unknown_phase", "lease_missing", "lease_null"))
            for race in races:
                with pytest.raises(IntegrityError, match="SEC_OBSERVATION_ORIGIN_INVALID"):
                    async with factory.begin() as session:
                        if race == "newer_hold":
                            await session.execute(
                                text("""
                                  UPDATE idempotency_records
                                  SET response_payload=jsonb_set(
                                      response_payload,'{total}',
                                      to_jsonb((response_payload->>'total')::int+1))
                                  WHERE actor_id=:actor AND route=:route AND idempotency_key=:worker
                                """),
                                {
                                    "actor": f"host-read-probe:{pointer.account_id}",
                                    "route": probe.ROUTE,
                                    "worker": worker,
                                },
                            )
                        elif race in {"wrong_schema", "unknown_phase"}:
                            await session.execute(
                                text("""
                                    UPDATE idempotency_records
                                    SET schema_version=CASE WHEN :race='wrong_schema'
                                        THEN 'host_research_only_v1' ELSE schema_version END,
                                        response_payload=CASE WHEN :race='unknown_phase'
                                        THEN jsonb_set(
                                            response_payload,'{phase}','"unknown"'::jsonb)
                                        ELSE response_payload END
                                    WHERE actor_id=:actor AND route=:route
                                      AND idempotency_key=:worker
                                """),
                                {
                                    "actor": f"host-read-probe:{pointer.account_id}",
                                    "route": probe.ROUTE,
                                    "worker": worker,
                                    "race": race,
                                },
                            )
                        elif race in {"lease_missing", "lease_null"}:
                            # On this disposable database, construct two
                            # agreeing malformed audit payloads to test the
                            # origin trigger's own rejection. The surrounding
                            # transaction rolls back the complete fixture.
                            await session.execute(
                                text("""
                                ALTER TABLE audit_events
                                DISABLE TRIGGER trg_audit_events_immutable
                            """)
                            )
                            await session.execute(
                                text("""
                                    UPDATE audit_events SET payload=CASE WHEN :missing
                                      THEN payload#-'{state,lease_expires_at}'
                                      ELSE jsonb_set(payload,
                                          '{state,lease_expires_at}','null'::jsonb) END
                                    WHERE action IN ('paper.host.synthesis_timeout_hold',
                                                     'paper.host.synthesis_timeout_sec_ready')
                                      AND payload#>>'{state,worker}'=:worker
                                """),
                                {"missing": race == "lease_missing", "worker": worker},
                            )
                            await session.execute(
                                text("""
                                ALTER TABLE audit_events
                                ENABLE TRIGGER trg_audit_events_immutable
                            """)
                            )
                            await session.execute(
                                text("""
                                    UPDATE idempotency_records SET response_payload=CASE
                                      WHEN :missing THEN response_payload-'lease_expires_at'
                                      ELSE jsonb_set(response_payload,
                                          '{lease_expires_at}','null'::jsonb) END
                                    WHERE route=:route AND idempotency_key=:worker
                                """),
                                {
                                    "missing": race == "lease_missing",
                                    "worker": worker,
                                    "route": probe.ROUTE,
                                },
                            )
                        await session.execute(
                            text("""
                              INSERT INTO sec_discovery_events
                              SELECT (jsonb_populate_record(
                                NULL::public.sec_discovery_events,
                                to_jsonb(event)||jsonb_build_object(
                                  'id',CAST(:id AS uuid),
                                  'observation_receipt_id',CAST(:receipt AS uuid))
                              )).*
                              FROM sec_discovery_events event WHERE event.id=:source
                            """),
                            {
                                "id": uuid4(),
                                "receipt": None if race == "unmarked_event" else receipt.id,
                                "source": event_id,
                            },
                        )
        with pytest.raises(IntegrityError, match="SEC_OBSERVATION_DOWNSTREAM_DENIED"):
            async with factory.begin() as session:
                session.add(
                    OutboxEvent(
                        event_type="research.sec.discovered",
                        schema_version="durable_sec_notice_v1",
                        aggregate_id=event_id,
                        payload={},
                        available_at=now,
                    )
                )
        for table in (
            "sec_event_research_bindings",
            "sec_event_consumption_receipts",
            "sec_durable_daily_event_receipts",
        ):
            with pytest.raises(IntegrityError, match="SEC_OBSERVATION_DOWNSTREAM_DENIED"):
                async with factory.begin() as session:
                    await session.execute(
                        text(f"INSERT INTO {table}(id,event_id) VALUES (:id,:event)"),
                        {"id": uuid4(), "event": event_id},
                    )
        for position in ("events", "issues"):
            for spelling in (str(event_id), str(event_id).upper(), event_id.hex):
                with pytest.raises(IntegrityError, match="SEC_OBSERVATION_DOWNSTREAM_DENIED"):
                    async with factory.begin() as session:
                        await session.execute(
                            text("""
                            INSERT INTO data_snapshots(id,payload)
                            VALUES (:id,jsonb_build_object('agent_paper_context',
                              jsonb_build_object('pending_durable_sec',jsonb_build_object(
                                CAST(:position AS text), jsonb_build_array(
                                  jsonb_build_object('event_id', CAST(:event_id AS text)))
                              ))))
                            """),
                            {"id": uuid4(), "event_id": spelling, "position": position},
                        )
        with pytest.raises(IntegrityError, match="uq_sec_refresh_operation_receipt"):
            async with factory.begin() as session:
                await append_audit_event(
                    session,
                    actor_id="research-monitor",
                    action=refresh.RESULT,
                    schema_version=refresh.SCHEMA,
                    occurred_at=await storage._time(session),
                    payload={**receipt.payload, "restricted_worker": "conflicting-worker"},
                )
        with pytest.raises(IntegrityError, match="SEC_DURABLE_IMMUTABLE"):
            async with factory.begin() as session:
                await session.execute(
                    text(
                        "UPDATE sec_discovery_events SET observation_receipt_id=NULL WHERE id=:id"
                    ),
                    {"id": event_id},
                )
    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()
