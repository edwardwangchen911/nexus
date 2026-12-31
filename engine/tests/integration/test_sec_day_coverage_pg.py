"""Exercise the exact runbook query with a fixed clock and session-local fixtures."""

import json
from datetime import date
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from scripts.monitor_coverage import coverage_query, local_scan_log, read


@pytest.mark.asyncio
async def test_elapsed_only_audited_windows_and_runs(migrated_database_url):
    engine = create_async_engine(migrated_database_url)
    try:
        async with engine.begin() as db:
            # Temporary names shadow the fixture database only on this isolated connection.
            for stmt in """
            SET LOCAL TIME ZONE 'UTC';
            CREATE TEMP TABLE exchange_calendar_authorities AS SELECT 1 id,
                '2025-12-01'::date range_start, '2025-12-31'::date range_end,
                '2025-11-01'::timestamptz created_at,'2025-11-01'::timestamptz published_at,
                'XNYS' exchange,'exchange_calendars' source,'complete' completeness_status;
            CREATE TEMP TABLE exchange_calendar_sessions AS SELECT 1 calendar_authority_id,
                '2025-12-01'::date session, '2025-11-01'::timestamptz created_at,
                '2025-12-01 14:30'::timestamptz market_open_at,
                '2025-12-01 15:00'::timestamptz market_close_at;
            CREATE TEMP TABLE sec_monitor_rules AS SELECT n id, 1 account_id, n instrument_id,
                lpad(n::text,10,'0') issuer_cik,
                '2025-11-02'::timestamptz created_at,'2025-11-02'::timestamptz effective_at
                FROM generate_series(1,2) n;
            CREATE TEMP TABLE sec_monitor_rule_states AS SELECT *,id rule_id,0 sequence,
                'active' state FROM sec_monitor_rules;
            CREATE TEMP TABLE sec_discovery_checks AS SELECT id,id rule_id,
                '2025-12-01 14:40'::timestamptz scheduled_at,
                '2025-12-01 14:41'::timestamptz checked_at,
                '2025-12-01 14:41'::timestamptz created_at,
                'partial' coverage, 'unknown' result,
                'DURABLE_SEC_ACCEPTED_CUTOFF_UNPROVEN' reason, id capture_id,
                jsonb_build_object('evaluation_version','accepted_cutoff_v1',
                    'interval_end','2025-12-01T14:40:35Z',
                    'accepted_complete_through_at',null) observation FROM sec_monitor_rules;
            CREATE TEMP TABLE worker_heartbeats AS
                SELECT queue, '2025-12-01 14:20'::timestamptz started_at,
                       '2025-12-01 14:20'::timestamptz created_at,
                       ('2025-12-01 ' || seen)::timestamptz seen_at
                FROM (VALUES ('agent_paper','14:30'), ('agent_paper','14:40'),
                             ('general','14:47'), ('agent_paper','14:50')) w(queue,seen);
            CREATE TEMP TABLE audit_events(actor_id text,action text,schema_version text,
                occurred_at timestamptz,created_at timestamptz,payload jsonb, id int,event_seq int);
            CREATE TEMP TABLE data_snapshots AS SELECT 1 id,'sec_durable_disclosure_index' source,
                'sec_durable_index_v1' schema_version,'revision' revision,
                '2025-12-01 14:40:35'::timestamptz observed_at,
                '2025-12-01 14:40:36'::timestamptz available_at,
                '2025-12-01 14:40:36'::timestamptz received_at,
                '2025-12-01 14:40:36'::timestamptz created_at,
                jsonb_build_object('raw_content_hash','raw','index',jsonb_build_object(
                    'instrument_id','1','issuer_cik','0000000001','identity_snapshot_id','identity'
                )) payload
            """.split(";"):
                await db.exec_driver_sql(stmt)
            for name in ("sec_monitor_rules", "sec_monitor_rule_states", "sec_discovery_checks"):
                await db.exec_driver_sql(f"""
                    INSERT INTO audit_events SELECT 'research-monitor',
                        'research.monitor.durable_fact','durable_sec_v1',created_at,created_at,
                        jsonb_build_object('table','{name}','row_id',id,
                                           'binding',to_jsonb(t)-'created_at') FROM {name} t
                """)

            async def assess(clock, elapsed=True):
                query = coverage_query().replace(
                    "current_timestamp", f"'2025-12-01 {clock}+00'::timestamptz"
                )
                return (await db.exec_driver_sql(query, ("2025-12-01", elapsed))).one()

            assert (await assess("14:29")).assessment == "session_not_started"
            assert (await assess("14:34")).assessment == "no_elapsed_slots"
            assert (await assess("14:55", False)).assessment == "session_not_closed"
            first = await assess("14:35")
            assert first.assessment == "elapsed_only"
            assert first.missing_distinct_slots == first.trailing_missing_slots == 1
            assert first.missing_intervals[0]["next_recorded_utc"] is None
            row = await assess("14:54")
            assert row.recorded_rule_slots == row.cutoff_unproven_rule_slots == 2
            assert row.received_without_cutoff_rule_slots == 2
            assert row.same_bucket_refreshed_rule_slots == row.stale_source_rule_slots == 0
            assert row.unknown_rule_slots == 2 and row.unknown_other_rule_slots == 0
            assert row.missing_rule_slots == 6 and row.missing_distinct_slots == 3
            assert row.missing_runs == row.longest_missing_slots == 2
            assert row.trailing_missing_slots == 1
            opening, trailing = row.missing_intervals
            assert opening == {
                "start_utc": "2025-12-01T14:30:00+00:00",
                "end_exclusive_utc": "2025-12-01T14:40:00+00:00",
                "slots": 2,
                "missing_rule_slots": 4,
                "recorded_rule_slots": 0,
                "previous_recorded_utc": None,
                "previous_last_checked_utc": None,
                "next_recorded_utc": "2025-12-01T14:40:00+00:00",
                "next_first_checked_utc": "2025-12-01T14:41:00+00:00",
                "next_last_checked_utc": "2025-12-01T14:41:00+00:00",
                "agent_paper_last_seen_in_gap_utc": "2025-12-01T14:30:00+00:00",
            }
            assert trailing["previous_recorded_utc"] == opening["next_recorded_utc"]
            assert trailing["previous_last_checked_utc"] == opening["next_last_checked_utc"]
            assert trailing["next_recorded_utc"] is None
            assert trailing["end_exclusive_utc"] == "2025-12-01T14:50:00+00:00"
            assert trailing["agent_paper_last_seen_in_gap_utc"] is None
            closed = await assess("15:00", False)
            assert closed.assessment == "assessed"
            assert closed.trailing_missing_slots == closed.longest_missing_slots == 3
            assert closed.missing_intervals[1]["agent_paper_last_seen_in_gap_utc"] == (
                "2025-12-01T14:50:00+00:00"
            )
            async with db.begin_nested() as sample:
                await db.exec_driver_sql("""
                    UPDATE sec_discovery_checks SET reason='DURABLE_SEC_SOURCE_STALE',
                        coverage='unknown',observation='{"interval_end":null}' WHERE id=2
                """)
                bind_checks = """
                    UPDATE audit_events a
                    SET payload=jsonb_set(a.payload,'{binding}',to_jsonb(c)-'created_at')
                    FROM sec_discovery_checks c WHERE a.payload->>'table'='sec_discovery_checks'
                        AND a.payload->>'row_id'=c.id::text
                """
                await db.exec_driver_sql(bind_checks)
                await db.exec_driver_sql("""
                    INSERT INTO audit_events
                    SELECT 'research-monitor','research.monitor.disclosure_refresh_claimed',
                        'monitor_disclosure_refresh_v1',scheduled_at,scheduled_at,
                        jsonb_build_object('operation_id','op','rule_id','1','account_id','1',
                            'instrument_id','1','issuer_cik','0000000001','scheduled_at',scheduled_at,
                            'feed','sec_disclosure_index','durable_sec',true,
                            'identity_snapshot_id','identity'),1,1
                    FROM sec_discovery_checks WHERE id=1
                """)
                await db.exec_driver_sql("""
                    INSERT INTO audit_events
                    SELECT actor_id,'research.monitor.disclosure_refresh_result',schema_version,
                        occurred_at+interval '40 seconds',occurred_at+interval '40 seconds',
                        payload || jsonb_build_object('status','refreshed','snapshot_id','1',
                            'snapshot_hash','revision','provider_requests',1),3,3
                    FROM audit_events WHERE id=1
                """)
                # A matching capture time and even a refresh result cannot replace its receipt.
                assert (await assess("15:00")).same_bucket_refreshed_rule_slots == 0
                await db.exec_driver_sql("""
                    INSERT INTO audit_events
                    SELECT 'sec-durable-index','research.monitor.sec_durable_index_received',
                        schema_version,available_at,created_at,jsonb_build_object(
                            'snapshot_id','1','instrument_id','1','raw_hash','raw'),2,2
                    FROM data_snapshots
                """)
                proved = await assess("15:00")
                assert (
                    proved.same_bucket_refreshed_rule_slots == proved.stale_source_rule_slots == 1
                )
                assert (
                    proved.cutoff_unproven_rule_slots
                    == proved.received_without_cutoff_rule_slots
                    == 1
                )
                assert proved.recorded_rule_slots == proved.unknown_rule_slots == 2
                assert proved.missing_rule_slots == closed.missing_rule_slots
                for invalid in (
                    "UPDATE data_snapshots SET revision='different'",
                    "UPDATE audit_events SET payload=payload || "
                    "jsonb_build_object('operation_id','other') WHERE id=3",
                    "UPDATE audit_events SET occurred_at=occurred_at-interval '5 min' WHERE id=1",
                    "INSERT INTO audit_events SELECT * FROM audit_events WHERE id=3",
                    "DELETE FROM audit_events WHERE payload->>'table'='sec_discovery_checks'",
                ):
                    async with db.begin_nested() as changed:
                        await db.exec_driver_sql(invalid)
                        assert (await assess("15:00")).same_bucket_refreshed_rule_slots == 0
                        await changed.rollback()
                await db.exec_driver_sql("""
                    UPDATE audit_events SET payload=payload || jsonb_build_object(
                        'restricted_worker','w') WHERE id IN (1,3)
                """)
                for receipt_id, expected in (("2", 0), ("3", 1)):
                    await db.exec_driver_sql(
                        "UPDATE sec_discovery_checks SET observation=observation || "
                        "jsonb_build_object('observation_receipt_id',$1::text) WHERE id=1",
                        (receipt_id,),
                    )
                    await db.exec_driver_sql(bind_checks)
                    assert (await assess("15:00")).same_bucket_refreshed_rule_slots == expected
                await sample.rollback()
            await db.exec_driver_sql("""
                UPDATE sec_discovery_checks SET reason='DURABLE_SEC_COVERAGE_CONFLICT' WHERE id=2
            """)
            await db.exec_driver_sql("""
                UPDATE audit_events SET payload=jsonb_set(payload,'{binding,reason}',
                    to_jsonb('DURABLE_SEC_COVERAGE_CONFLICT'::text))
                WHERE payload->>'table'='sec_discovery_checks' AND payload->>'row_id'='2'
            """)
            mixed = await assess("15:00")
            assert mixed.unknown_rule_slots == 2
            assert mixed.unknown_other_rule_slots == mixed.cutoff_unproven_rule_slots == 1
            assert mixed.received_without_cutoff_rule_slots == 2
            # A positive detection still cannot certify completeness. A failed source,
            # a legacy record or an absent field cannot establish receipt under v1.
            async with db.begin_nested() as sample:
                await db.exec_driver_sql("""
                    UPDATE sec_discovery_checks SET result='true',reason=NULL WHERE id=1
                """)
                evidence = {
                    "evaluation_version": "accepted_cutoff_v1",
                    "interval_end": "2025-12-01T14:40:35Z",
                    "accepted_complete_through_at": None,
                }
                for capture_id, observation, expected in (
                    (2, evidence, 2),
                    (None, evidence, 1),
                    (2, {**evidence, "evaluation_version": None}, 1),
                    (
                        2,
                        {k: v for k, v in evidence.items() if k != "accepted_complete_through_at"},
                        1,
                    ),
                    (2, {**evidence, "interval_end": None}, 1),
                ):
                    await db.exec_driver_sql(
                        "UPDATE sec_discovery_checks SET capture_id=$1,observation=$2::jsonb "
                        "WHERE id=2",
                        (capture_id, json.dumps(observation)),
                    )
                    await db.exec_driver_sql("""
                        UPDATE audit_events a
                        SET payload=jsonb_set(a.payload,'{binding}',to_jsonb(c)-'created_at')
                        FROM sec_discovery_checks c
                        WHERE a.payload->>'table'='sec_discovery_checks'
                          AND a.payload->>'row_id'=c.id::text
                    """)
                    positive = await assess("15:00")
                    assert positive.positive_rule_slots == 1
                    assert positive.cutoff_unproven_rule_slots == 0
                    assert positive.received_without_cutoff_rule_slots == expected
                await sample.rollback()
            await db.exec_driver_sql("UPDATE sec_discovery_checks SET result='true' WHERE id=1")
            tampered = await assess("15:00")
            assert tampered.assessment == "uncertain" and tampered.uncertain_rule_slots == 1
            assert tampered.positive_rule_slots == 0
            assert tampered.received_without_cutoff_rule_slots == 1
            # One recorded rule beside an uncertain peer cannot certify a recovery.
            before, after = tampered.missing_intervals
            assert before["next_recorded_utc"] is after["previous_recorded_utc"] is None
            await db.exec_driver_sql("DELETE FROM sec_discovery_checks WHERE id=1")
            partial = await assess("15:00")
            assert partial.missing_runs == 1 and partial.missing_distinct_slots == 6
            (run,) = partial.missing_intervals
            assert run["recorded_rule_slots"] == 1 and run["missing_rule_slots"] == 11
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_local_readback_uses_migrated_schema(migrated_database_url):
    result = await read(
        migrated_database_url,
        date(2025, 12, 1),
        elapsed=False,
        history_capacity=True,
        scan_log=True,
    )
    assert result["checks"]["assessment"] == "session_unverified"
    assert result["checks"]["missing_intervals"] is None
    assert result["local_scan_log"] == {"status": "not_applicable", "signals": []}
    assert not any(result["discoveries_by_first_seen_day"].values())
    assert result["history_capacity"]["layout_supported"]
    assert not result["history_capacity"]["over_limit"]


def test_scan_log_deduplicates_only_allowed_codes_at_exact_missing_slots(monkeypatch, tmp_path):
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))
    directory = tmp_path / "Library/Logs/nexus-agent-paper"
    directory.mkdir(mode=0o700, parents=True)
    path = directory / "service.stderr.log"
    at = "2025-12-01T14:35:00+00:00"
    event = {
        "event": "research.monitor.scan_failed",
        "scheduled_at": at,
        "error_code": "MONITOR_SCAN_TIMEOUT",
        "extra": "do not print",
    }
    path.write_bytes(
        b"invalid\n"
        + b"".join(
            json.dumps(dict(event, **override)).encode() + b"\n"
            for override in (
                {},
                {},
                {"scheduled_at": "2025-12-01T14:40:00+00:00"},
                {"event": "wrong"},
                {"error_code": "not allowed"},
                {"scheduled_at": []},
            )
        )
    )
    path.chmod(0o600)
    assert local_scan_log({at}) == {
        "status": "read",
        "signals": [{"scheduled_utc": at, "error_code": "MONITOR_SCAN_TIMEOUT"}],
    }
    path.chmod(0o644)
    assert local_scan_log({at}) == {"status": "unavailable", "signals": []}
