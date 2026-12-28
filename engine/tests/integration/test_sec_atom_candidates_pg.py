"""Normal source entry owns one bucket; hints never create paid or notice effects."""

import argparse
import asyncio
import json
import shutil
import traceback
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from uuid import UUID

import httpx
import pytest
from helpers.database_clock import is_fixture_clock_read
from helpers.durable_test_clock import DisposableClock
from helpers.paper_batch import CALENDAR_ID
from integration.test_candidate_multistock_path import _set_test_insert_clock
from integration.test_monitor_disclosure_refresh_pg import setup
from nexus.monitoring import durable_sec_storage as durable
from nexus.ops import research_monitor
from nexus.ops import sec_atom_candidates as atom
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.monitoring import MonitorPlan
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import AuditEvent
from nexus.settings import EngineSettings
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pause_during_read,cross_bucket",
    [
        (False, False),
        (True, False),
        (False, True),
        (False, "commit"),
        (False, "clock_skew"),
        (False, "parse_invalid"),
        (False, "wire_headers_timeout"),
        (False, "host_window_timeout"),
        (False, "publication_account_turn"),
        (False, "publication_store_receipt"),
        (False, "publication_commit_ack"),
        (False, "host_latency"),
        (False, "tail_timeout"),
    ],
)
async def test_normal_candidate_entry_custody_once_and_no_effects(
    migrated_database_url, monkeypatch, tmp_path, pause_during_read, cross_bucket
):
    factory, store, captured, pointer, source_calls, client, _ = await setup(
        migrated_database_url, monkeypatch, tmp_path
    )
    monkeypatch.setattr(atom, "configured_exhibit_store", lambda session: store)
    monkeypatch.setattr(durable, "configured_exhibit_store", lambda session: store)
    monkeypatch.setattr(
        "nexus.monitoring.durable_sec_host.configured_exhibit_store", lambda session: store
    )
    normal_scalar = AsyncSession.scalar

    async def synchronized_clock(session, statement, *args, **kwargs):
        if is_fixture_clock_read(statement):
            return captured["clock"][0]
        return await normal_scalar(session, statement, *args, **kwargs)

    monkeypatch.setattr(AsyncSession, "scalar", synchronized_clock)
    controller = DisposableClock(migrated_database_url)
    try:
        async with factory() as s, s.begin():
            await controller.set(s, captured["clock"][0], running=False)
            plan = await s.scalar(select(MonitorPlan).where(MonitorPlan.kind == "disclosure"))
            rule = await durable.enable_rule(s, account_id=pointer.account_id, plan_id=plan.id)
            run = await s.get(AgentResearchRunRecord, pointer.source_run_id)
            cycle = await s.scalar(
                select(AgentPaperCycleRecord)
                .where(AgentPaperCycleRecord.account_id == pointer.account_id)
                .order_by(AgentPaperCycleRecord.created_at.desc())
                .limit(1)
            )
            counts = [
                await s.scalar(text(f"SELECT count(*) FROM {t}"))
                for t in (
                    "agent_research_runs",
                    "jobs",
                    "outbox_events",
                    "agent_daily_budget_reservations",
                    "sec_discovery_events",
                )
            ]
        settings = EngineSettings(
            database_url=migrated_database_url,
            object_store_endpoint="http://127.0.0.1:9000",
            agent_paper_cycle_enabled=True,
            agent_paper_account_id=pointer.account_id,
            agent_paper_candidate_batch_id=cycle.candidate_batch_id,
            agent_paper_formal_model_config_id=run.model_config_id,
        )
        # Re-enter the same bucket at +30, +60 and +240 below. Start
        # early in a fresh bucket even when worker setup ran for a while.
        anchor = max(captured["clock"][0], rule.effective_at)
        captured["clock"][0] = atom._bucket(anchor) + timedelta(minutes=5, seconds=2)
        await _set_test_insert_clock(factory, captured["clock"][0])
        async with factory() as s, s.begin():
            await controller.set(s, captured["clock"][0], running=False)

        class ClockMeta(type):
            def __instancecheck__(cls, obj):
                return isinstance(obj, datetime)

        class Clock(datetime, metaclass=ClockMeta):
            @classmethod
            def now(cls, tz=None):
                return (
                    captured["clock"][0]
                    - timedelta(seconds=1 if cross_bucket == "clock_skew" else 0)
                ).astimezone(tz)

        monkeypatch.setattr(atom, "datetime", Clock)
        from nexus.ops import durable_sec_index_local as local_index
        from nexus.ops.monitor_disclosure_refresh import refresh_disclosure_observations
        from nexus.research.durable_sec_index_storage import read_durable_index_capture

        monkeypatch.setattr(local_index, "_store", lambda settings, supplied: store)
        real_collect = local_index.collect_durable_index

        async def diagnose_collect(*args, **kwargs):
            try:
                return await real_collect(*args, **kwargs)
            except Exception as error:
                captured["index_error"] = (type(error).__name__, str(error), traceback.format_exc())
                raise

        monkeypatch.setattr(local_index, "collect_durable_index", diagnose_collect)
        # The formal setup advances its own clock with elapsed worker time.
        # A new synthetic delivery of the same bytes must actually be recent
        # for the no-GET branch, independent of the machine running this test.
        archive = tmp_path / "baseline"
        if not cross_bucket and not pause_during_read:
            archive = shutil.copytree(archive, tmp_path / "recent")
            for stem in ("directory", "AAPL-submissions"):
                receipt = archive / f"{stem}-receipt.json"
                proof = json.loads(receipt.read_bytes())
                proof["received_at"] = (captured["clock"][0] - timedelta(seconds=2)).isoformat()
                receipt.write_text(json.dumps(proof))
        await local_index.import_durable_index(
            settings,
            identity_snapshot_id=captured["identity"].snapshot_id,
            archive_dir=archive,
            store=store,
        )
        calls = []
        host_window: asyncio.Timeout | None = None
        publication_phase = {
            "publication_account_turn": "account_turn",
            "publication_store_receipt": "store_receipt",
            "publication_commit_ack": "commit_or_close",
        }.get(cross_bucket)
        if cross_bucket == "host_window_timeout" or publication_phase:
            # Reconciliation and the supplemental request own distinct timeouts.
            refresh = atom.refresh_candidates

            async def capture_window(*args, **kwargs):
                nonlocal host_window
                if "candidate_window" in kwargs:
                    host_window = kwargs["candidate_window"]
                return await refresh(*args, **kwargs)

            monkeypatch.setattr(atom, "refresh_candidates", capture_window)

        async def expire_host_window():
            assert isinstance(host_window, asyncio.Timeout)
            host_window.reschedule(asyncio.get_running_loop().time())
            await asyncio.Future()

        if cross_bucket == "publication_account_turn":
            normal_turn = atom.account_transaction_turn

            @asynccontextmanager
            async def wait_for_turn(*args, **kwargs):
                if calls and host_window is not None and not host_window.expired():
                    await expire_host_window()
                async with normal_turn(*args, **kwargs):
                    yield

            monkeypatch.setattr(atom, "account_transaction_turn", wait_for_turn)
        elif cross_bucket == "publication_store_receipt":
            normal_put = store.put_if_absent

            async def wait_for_receipt(*, key, content):
                if key.startswith("raw/sec/atom-candidates/") and key.endswith(".json"):
                    await expire_host_window()
                return await normal_put(key=key, content=content)

            monkeypatch.setattr(store, "put_if_absent", wait_for_receipt)
        elif cross_bucket == "publication_commit_ack":
            normal_append = atom.append_audit_event
            normal_exit = AsyncSessionTransaction.__aexit__

            async def mark_publication(session, **kwargs):
                result = await normal_append(session, **kwargs)
                if kwargs["action"] == "research.monitor.sec_atom_candidates_received":
                    session.info["is_atom_publication"] = True
                return result

            async def lose_commit_ack(transaction, *exc):
                result = await normal_exit(transaction, *exc)
                if transaction.session.info.pop("is_atom_publication", False):
                    await expire_host_window()
                return result

            monkeypatch.setattr(atom, "append_audit_event", mark_publication)
            monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", lose_commit_ack)

        async def request(req):
            if cross_bucket == "host_latency":
                await asyncio.sleep(4)
            calls.append(str(req.url))
            assert req.url.host == "www.sec.gov" and req.url.params["CIK"] == rule.issuer_cik
            if cross_bucket in ("wire_headers_timeout", "host_window_timeout"):
                trace = req.extensions["trace"]
                await trace("connection.connect_tcp.started", {})
                await trace("connection.start_tls.started", {})
                await trace("http11.send_request_headers.started", {})
                await trace("http11.receive_response_headers.started", {"untrusted": "do-not-log"})
                if cross_bucket == "host_window_timeout":
                    await expire_host_window()
                raise asyncio.CancelledError
            if pause_during_read:
                async with factory() as s, s.begin():
                    await durable.change_state(
                        s, account_id=rule.account_id, rule_id=rule.id, state="paused"
                    )
            at = (captured["clock"][0] - timedelta(seconds=1)).isoformat()
            xml = f"""<feed xmlns="http://www.w3.org/2005/Atom"><company-info><cik>{rule.issuer_cik}</cik></company-info><updated>{at}</updated><entry><content><accession-number>0001193125-26-000099</accession-number><filing-type>8-K</filing-type><filing-date>{captured["clock"][0].date()}</filing-date><filing-href>https://www.sec.gov/Archives/edgar/data/{int(rule.issuer_cik)}/000119312526000099/0001193125-26-000099-index.htm</filing-href></content><updated>{at}</updated></entry></feed>"""
            return httpx.Response(
                200, content=xml.encode("utf-16" if cross_bucket == "parse_invalid" else "utf-8")
            )

        monkeypatch.setattr(
            atom, "_client", lambda: httpx.AsyncClient(transport=httpx.MockTransport(request))
        )
        args = argparse.Namespace(
            action="observe-sec-candidates",
            repo_root=tmp_path,
            calendar_authority_id=CALENDAR_ID,
            _observation_environment={"SEC_CONTACT": "Synthetic test test@example.invalid"},
        )
        if cross_bucket is True:
            normal_identity = atom.current_identity

            async def late_identity(*args, **kwargs):
                result = await normal_identity(*args, **kwargs)
                captured["clock"][0] += timedelta(minutes=5)
                async with factory() as clock_db, clock_db.begin():
                    await controller.set(clock_db, captured["clock"][0], running=False)
                return result

            monkeypatch.setattr(atom, "current_identity", late_identity)
            with pytest.raises(ValueError, match="MONITOR_REFRESH_BUCKET_UNAVAILABLE"):
                await research_monitor.run(settings, args)
            assert calls == []
            async with factory() as s:
                assert (
                    await s.scalar(
                        text("SELECT count(*) FROM audit_events WHERE action=:action"),
                        {"action": atom.CLAIM},
                    )
                    == 0
                )
            return
        if cross_bucket == "commit":

            @asynccontextmanager
            async def entered_late():
                captured["clock"][0] += timedelta(minutes=5)
                async with factory() as db, db.begin():
                    await controller.set(db, captured["clock"][0], running=False)
                async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as opened:
                    yield opened

            monkeypatch.setattr(atom, "_client", entered_late)
            result = await research_monitor.run(settings, args)
            assert result["items"][0]["status"] == "unknown" and calls == []
            async with factory() as db:
                assert (
                    await db.scalar(
                        text("SELECT count(*) FROM audit_events WHERE action=:action"),
                        {"action": atom.CLAIM},
                    )
                    == 1
                )
            return
        warnings = []
        warning = atom.log.warning

        def capture_warning(message, *values):
            warnings.append(message % values)
            warning(message, *values)

        monkeypatch.setattr(atom.log, "warning", capture_warning)

        if cross_bucket == "host_window_timeout" or publication_phase:
            captured["clock"][0] += timedelta(seconds=20)
            async with factory() as db, db.begin():
                await controller.set(db, captured["clock"][0], running=False)
            primary_requests_before = len(source_calls)
            observed = await research_monitor.refresh_configured_observations(
                settings,
                calendar_authority_id=CALENDAR_ID,
                scheduled_at=atom._bucket(captured["clock"][0]),
                environment=args._observation_environment,
                repo_root=tmp_path,
            )
            assert observed["official_candidates"]["status"] == "unknown", observed[
                "official_candidates"
            ].get("reason")
            assert observed["official_candidates"]["items"] == []
            assert observed["official_candidates"]["negative_conclusion_authorized"] is False
            assert host_window is not None and host_window.expired()
            assert observed["official_candidates"]["reason"] == "SEC_ATOM_WINDOW_EXPIRED"
            async with factory() as db:
                operation_id = await db.scalar(
                    select(AuditEvent.payload["operation_id"].astext).where(
                        AuditEvent.action == atom.CLAIM
                    )
                )
                snapshot_count = await db.scalar(
                    text("SELECT count(*) FROM data_snapshots WHERE source=:source"),
                    {"source": atom.SOURCE},
                )
                assert snapshot_count == (1 if cross_bucket == "publication_commit_ack" else 0)
                assert [
                    await db.scalar(text(f"SELECT count(*) FROM {t}"))
                    for t in (
                        "agent_research_runs",
                        "jobs",
                        "outbox_events",
                        "agent_daily_budget_reservations",
                        "sec_discovery_events",
                    )
                ] == counts
            assert operation_id is not None
            assert len(warnings) == 1
            assert f"operation_id={operation_id} " in warnings[0]
            assert "code=candidate_window_expired " in warnings[0]
            if publication_phase:
                assert "stage=publication " in warnings[0]
                assert f"publication_phase={publication_phase} " in warnings[0]
                archive = (
                    tmp_path / ".secrets/research-monitor-collections" / f"atom-{operation_id}"
                )
                assert (archive / "feed.xml").is_file() and (archive / "receipt.json").is_file()
            else:
                assert "http_phase=response_headers " in warnings[0]
            assert "do-not-log" not in warnings[0]
            assert len(calls) == 1 and len(source_calls) > primary_requests_before
            repeated = await research_monitor.run(settings, args)
            assert repeated["items"] == [] and len(calls) == 1
            return
        if cross_bucket in ("host_latency", "tail_timeout"):
            if cross_bucket == "tail_timeout":
                normal_optional = atom.refresh_candidates

                async def timeout_after_first_receipt(*args, **kwargs):
                    completed = await normal_optional(*args, **kwargs)
                    assert completed["items"][0]["candidate_hints"] == ["0001193125-26-000099"]
                    raise TimeoutError

                monkeypatch.setattr(atom, "refresh_candidates", timeout_after_first_receipt)
            primary_requests_before = len(source_calls)
            observed = await research_monitor.refresh_configured_observations(
                settings,
                calendar_authority_id=CALENDAR_ID,
                scheduled_at=atom._bucket(captured["clock"][0]),
                environment=args._observation_environment,
                repo_root=tmp_path,
            )
            candidate = observed["official_candidates"]
            assert candidate["items"] and candidate["items"][0].get("snapshot_id"), candidate
            assert len(calls) == 1
            if cross_bucket == "tail_timeout":
                assert candidate["status"] == "unknown" and candidate["provider_requests"] is None
                assert len(source_calls) > primary_requests_before
            assert candidate["negative_conclusion_authorized"] is False
            verified = await research_monitor.run(
                settings,
                argparse.Namespace(
                    action="inspect-sec-candidates",
                    snapshot_id=UUID(candidate["items"][0]["snapshot_id"]),
                ),
            )
            assert (
                verified["status"] == "verified"
                and verified["negative_conclusion_authorized"] is False
            )
            async with factory() as db:
                after = [
                    await db.scalar(text(f"SELECT count(*) FROM {t}"))
                    for t in (
                        "agent_research_runs",
                        "jobs",
                        "outbox_events",
                        "agent_daily_budget_reservations",
                        "sec_discovery_events",
                    )
                ]
                assert after == counts
            return
        if cross_bucket == "wire_headers_timeout":
            with pytest.raises(asyncio.CancelledError):
                await research_monitor.run(settings, args)
            async with factory() as db:
                operation_id = await db.scalar(
                    select(AuditEvent.payload["operation_id"].astext).where(
                        AuditEvent.action == atom.CLAIM
                    )
                )
                assert (
                    await db.scalar(
                        text("SELECT count(*) FROM data_snapshots WHERE source=:source"),
                        {"source": atom.SOURCE},
                    )
                    == 0
                )
            assert len(calls) == 1
            assert len(warnings) == 1
            assert "stage=public_http" in warnings[0]
            assert "code=cancelled " in warnings[0]
            assert f"operation_id={operation_id}" in warnings[0]
            assert "http_phase=response_headers" in warnings[0]
            assert "do-not-log" not in warnings[0]
            repeated = await research_monitor.run(settings, args)
            assert repeated["items"] == [] and len(calls) == 1
            return
        result = await research_monitor.run(settings, args)
        if cross_bucket in ("clock_skew", "parse_invalid"):
            assert result["items"][0]["status"] == "unknown" and len(calls) == 1
            assert list(
                (tmp_path / ".secrets/research-monitor-collections").glob("atom-*/feed.xml")
            )
            assert all("candidate_hints" not in x for x in result["items"])
            async with factory() as db:
                operation_id = await db.scalar(
                    select(AuditEvent.payload["operation_id"].astext).where(
                        AuditEvent.action == atom.CLAIM
                    )
                )
                assert operation_id is not None
                assert len(warnings) == 1
                failure_stage = "publication" if cross_bucket == "clock_skew" else "parse"
                assert f"stage={failure_stage}" in warnings[0]
                assert f"operation_id={operation_id}" in warnings[0]
                assert "test@example.invalid" not in warnings[0]
                assert (
                    await db.scalar(
                        text("SELECT count(*) FROM data_snapshots WHERE source=:source"),
                        {"source": atom.SOURCE},
                    )
                    == 0
                )
            return
        assert result["negative_conclusion_authorized"] is False
        assert len(calls) == 1
        if pause_during_read:
            assert result["items"][0]["status"] == "unknown"
        else:
            item = result["items"][0]
            assert item["candidate_hints"] == ["0001193125-26-000099"]
            read = await research_monitor.run(
                settings,
                argparse.Namespace(
                    action="inspect-sec-candidates", snapshot_id=UUID(item["snapshot_id"])
                ),
            )
            assert read["status"] == "verified" and read["primary_confirmation_required"]
            assert read["negative_conclusion_authorized"] is False
        repeated = await research_monitor.run(settings, args)
        assert repeated["items"] == [] and len(calls) == 1
        async with factory() as s:
            after = [
                await s.scalar(text(f"SELECT count(*) FROM {t}"))
                for t in (
                    "agent_research_runs",
                    "jobs",
                    "outbox_events",
                    "agent_daily_budget_reservations",
                    "sec_discovery_events",
                )
            ]
            assert after == counts
        if not pause_during_read:
            kwargs = dict(
                account_id=pointer.account_id,
                calendar_authority_id=CALENDAR_ID,
                scheduled_at=atom._bucket(captured["clock"][0]),
                environment={"SEC_CONTACT": "Synthetic test test@example.invalid"},
                repo_root=tmp_path,
            )
            # The unchanged recent B would normally be reused without a new GET.
            before_requests = len(source_calls)
            reused = await refresh_disclosure_observations(settings, **kwargs)
            assert reused["status"] == "unchanged" and len(source_calls) == before_requests
            # A newly visible official hint defeats reuse, not the normal bucket once gate.
            path = tmp_path / "baseline/AAPL-submissions.json"
            document = json.loads(path.read_bytes())
            rows = document["filings"]["recent"]
            for key, value in dict(
                accessionNumber="0001193125-26-000099",
                form="8-K",
                acceptanceDateTime=(captured["clock"][0] - timedelta(seconds=1)).isoformat(),
                filingDate=captured["clock"][0].date().isoformat(),
                primaryDocument="new.htm",
            ).items():
                rows[key].append(value)
            path.write_text(json.dumps(document))
            fresh = await refresh_disclosure_observations(
                settings,
                **kwargs,
                candidate_hints={rule.instrument_id: tuple(item["candidate_hints"])},
            )
            assert fresh["status"] == "refreshed" and len(source_calls) > before_requests, (
                fresh,
                captured.get("index_error"),
            )
            snapshot_id = UUID(fresh["items"][0]["snapshot_id"])
            async with factory() as s:
                _, capture = await read_durable_index_capture(
                    s, store, snapshot_id=snapshot_id, as_of=captured["clock"][0]
                )
                assert "0001193125-26-000099" in {e.accession_number for e in capture.index.entries}
            held = await refresh_disclosure_observations(
                settings, **kwargs, candidate_hints={rule.instrument_id: ("0001193125-26-000100",)}
            )
            assert held["items"] == [{"status": "already_claimed"}]
            from nexus.monitoring import durable_sec_host
            from nexus.monitoring.host import PriceMonitorCoordinator
            from nexus.ops import monitor_disclosure_refresh

            errors = []

            async def diagnostic_refresh(*args, **kw):
                try:
                    return await refresh_disclosure_observations(*args, **kw)
                except Exception as error:
                    errors.append(
                        ("refresh", type(error).__name__, str(error), traceback.format_exc())
                    )
                    raise

            original_bridge = durable_sec_host.prepare_registered_research

            async def diagnostic_bridge(*args, **kw):
                try:
                    return await original_bridge(*args, **kw)
                except Exception as error:
                    errors.append(
                        ("bridge", type(error).__name__, str(error), traceback.format_exc())
                    )
                    raise

            monkeypatch.setattr(
                monitor_disclosure_refresh, "refresh_disclosure_observations", diagnostic_refresh
            )
            monkeypatch.setattr(durable_sec_host, "prepare_registered_research", diagnostic_bridge)

            factory.kw.setdefault("info", {})["sec_exhibit_store"] = store
            normal_optional = atom.refresh_candidates
            # These three normal re-entries share the current once identity.
            # This verifies adverse optional work cannot evict the valid B/scan;
            # it does not repeat event discovery or enter next-bucket research preparation.
            base_bucket = atom._bucket(captured["clock"][0])
            original_check = None
            for number, mode in enumerate(("slow", "busy", "late"), start=1):
                captured["clock"][0] = base_bucket + timedelta(
                    seconds=240 if mode == "late" else number * 30
                )
                await _set_test_insert_clock(factory, captured["clock"][0])
                async with factory() as clock_db, clock_db.begin():
                    await controller.set(clock_db, captured["clock"][0], running=False)
                bucket = atom._bucket(captured["clock"][0])
                prepared, scanned, entered = [], [], []
                locker = factory()
                if mode == "busy":
                    await locker.begin()
                    await locker.execute(
                        text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),
                        {"key": f"sec-durable-rule:{rule.id}"},
                    )

                async def optional(*args, **kwargs):
                    entered.append(True)
                    try:
                        if mode != "busy":
                            await asyncio.Event().wait()
                        return await normal_optional(*args, **kwargs)
                    finally:
                        if mode == "busy":
                            await locker.rollback()

                monkeypatch.setattr(atom, "refresh_candidates", optional)

                async def prepare(scheduled):
                    prepared.append(
                        await research_monitor.refresh_configured_observations(
                            settings,
                            calendar_authority_id=CALENDAR_ID,
                            scheduled_at=scheduled,
                            environment=kwargs["environment"],
                            repo_root=tmp_path,
                        )
                    )
                    return prepared[-1]

                async def scan():
                    scanned.append(
                        await research_monitor.scan_configured_once(
                            settings, calendar_authority_id=CALENDAR_ID, scheduled_at=bucket
                        )
                    )
                    return scanned[-1]

                coordinator = PriceMonitorCoordinator(scan, prepare=prepare)
                try:
                    assert coordinator.kick(captured["clock"][0])
                    await coordinator.close()
                    assert len(prepared) == len(scanned) == 1, (mode, coordinator.last_diagnostic)
                    primary = prepared[0]["sources"]["disclosure"]
                    if primary["status"] == "unknown":
                        # A once-claimed source must not be fetched again even
                        # though the saved B is still qualified for this scan.
                        assert primary["items"] == [{"status": "already_claimed"}]
                        assert primary["provider_requests"] == 0
                    else:
                        assert primary["status"] in {"refreshed", "unchanged"}, (prepared, errors)
                    async with factory() as db:
                        _, current_b = await read_durable_index_capture(
                            db, store, snapshot_id=snapshot_id, as_of=captured["clock"][0]
                        )
                        assert (
                            timedelta(0)
                            <= captured["clock"][0] - current_b.index.received_at
                            <= timedelta(seconds=300)
                        )
                    assert scanned[0]["status"] == "scanned", scanned
                    assert bool(entered) == (mode != "late")
                    assert prepared[0]["official_candidates"]["status"] == (
                        "skipped" if mode == "late" else "unknown"
                    )
                    async with factory() as db:
                        check_id = await db.scalar(
                            text(
                                "SELECT id FROM sec_discovery_checks "
                                "WHERE rule_id=:rule AND scheduled_at=:bucket"
                            ),
                            {"rule": rule.id, "bucket": bucket},
                        )
                        if original_check is None:
                            original_check = check_id
                        assert check_id == original_check and check_id is not None
                        if mode == "late":
                            assert (
                                await db.scalar(
                                    text(
                                        "SELECT count(*) FROM audit_events WHERE action=:action "
                                        "AND payload->>'rule_id'=:rule"
                                    ),
                                    {"action": atom.CLAIM, "rule": str(rule.id)},
                                )
                                == 1
                            )
                        assert (
                            await db.scalar(
                                text(
                                    "SELECT count(*) FROM sec_discovery_checks "
                                    "WHERE rule_id=:rule AND scheduled_at=:bucket"
                                ),
                                {"rule": rule.id, "bucket": bucket},
                            )
                            == 1
                        )
                finally:
                    await coordinator.close()
                    await locker.close()

    finally:
        await client.aclose()
        await factory.kw["bind"].dispose()
