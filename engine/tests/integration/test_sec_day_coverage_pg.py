"""Exercise the exact runbook query with a fixed clock and session-local fixtures."""

from datetime import date

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from scripts.monitor_coverage import coverage_query, read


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
            CREATE TEMP TABLE sec_monitor_rules AS SELECT n id,
                '2025-11-02'::timestamptz created_at,'2025-11-02'::timestamptz effective_at
                FROM generate_series(1,2) n;
            CREATE TEMP TABLE sec_monitor_rule_states AS SELECT *,id rule_id,0 sequence,
                'active' state FROM sec_monitor_rules;
            CREATE TEMP TABLE sec_discovery_checks AS SELECT id,id rule_id,
                '2025-12-01 14:40'::timestamptz scheduled_at,
                '2025-12-01 14:41'::timestamptz checked_at,
                '2025-12-01 14:41'::timestamptz created_at,
                'partial' coverage, 'unknown' result,
                'DURABLE_SEC_ACCEPTED_CUTOFF_UNPROVEN' reason FROM sec_monitor_rules;
            CREATE TEMP TABLE audit_events(actor_id text,action text,schema_version text,
                occurred_at timestamptz,created_at timestamptz,payload jsonb)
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
            row = await assess("14:54")
            assert row.recorded_rule_slots == row.cutoff_unproven_rule_slots == 2
            assert row.missing_rule_slots == 6 and row.missing_distinct_slots == 3
            assert row.missing_runs == row.longest_missing_slots == 2
            assert row.trailing_missing_slots == 1
            closed = await assess("15:00", False)
            assert closed.assessment == "assessed"
            assert closed.trailing_missing_slots == closed.longest_missing_slots == 3
            await db.exec_driver_sql("UPDATE sec_discovery_checks SET result='true' WHERE id=1")
            tampered = await assess("15:00")
            assert tampered.assessment == "uncertain" and tampered.uncertain_rule_slots == 1
            assert tampered.positive_rule_slots == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_local_readback_uses_migrated_schema(migrated_database_url):
    result = await read(
        migrated_database_url, date(2025, 12, 1), elapsed=False, history_capacity=True
    )
    assert result["checks"]["assessment"] == "session_unverified"
    assert not any(result["discoveries_by_first_seen_day"].values())
    assert result["history_capacity"]["layout_supported"]
    assert not result["history_capacity"]["over_limit"]
