"""Read-only, aggregate-only diagnostics for one local New York session."""

import argparse
import asyncio
import json
import logging
import os
import stat
from datetime import date, datetime, timedelta
from pathlib import Path

from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.fosun_local import load_local_environment
from nexus.workbench import history_versions as history
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

ROOT = Path(__file__).resolve().parents[1]
# Count each discovery at most once at each step. Joins follow original identities,
# not merely a shared symbol/date. Bindings, attempts and publication are distinct.
EVENTS = """
WITH events AS (
 SELECT e.* FROM sec_discovery_events e
 WHERE first_seen_at >= ($1::date::timestamp AT TIME ZONE 'America/New_York')
   AND first_seen_at < (($1::date+1)::timestamp AT TIME ZONE 'America/New_York')
), links AS (
 SELECT e.id, c.id AS claim, n.outbox_id AS notice, a.outcome,
        b.id AS binding, i.id AS increment, r.status, d.state
 FROM events e
 LEFT JOIN sec_notification_claims c USING (account_id,instrument_id,event_key)
 LEFT JOIN bark_sec_observation_notices n
    ON n.discovery_id=e.id AND n.outbox_id=c.outbox_id
 LEFT JOIN outbox_delivery_attempts a ON a.outbox_event_id=c.outbox_id
 LEFT JOIN sec_event_research_bindings b ON b.event_id=e.id AND b.rule_id=e.rule_id
   AND b.account_id=e.account_id AND b.instrument_id=e.instrument_id
 LEFT JOIN research_monitor_increments i ON i.trigger_id=b.trigger_id
   AND i.account_id=b.account_id AND i.instrument_id=b.instrument_id
   AND i.batch_id=b.batch_id AND i.plan_id=b.plan_id
 LEFT JOIN agent_research_runs r ON r.id=i.run_id
 LEFT JOIN agent_daily_budget_reservations d ON d.run_id=r.id
)
SELECT count(DISTINCT id) AS discovered,
 count(DISTINCT id) FILTER (WHERE claim IS NOT NULL) AS claimed,
 count(DISTINCT id) FILTER (WHERE notice IS NOT NULL) AS observation_notices,
 count(DISTINCT id) FILTER (WHERE outcome IS NOT NULL) AS claim_attempted,
 count(DISTINCT id) FILTER (WHERE notice IS NOT NULL AND outcome IS NOT NULL)
    AS observation_attempted,
 count(DISTINCT id) FILTER (WHERE notice IS NOT NULL AND outcome='published')
    AS observation_published,
 count(DISTINCT id) FILTER (WHERE binding IS NOT NULL) AS research_bound,
 count(DISTINCT id) FILTER (WHERE increment IS NOT NULL) AS incremental,
 count(DISTINCT id) FILTER (WHERE status='completed') AS completed,
 count(DISTINCT id) FILTER (WHERE status='failed') AS failed,
 count(DISTINCT id) FILTER (WHERE state='settled') AS settled,
 count(DISTINCT id) FILTER (WHERE state='reserved') AS reserved
FROM links
"""


def coverage_query() -> str:
    source = (ROOT / "docs/runbooks/sec-day-coverage.sql").read_text(encoding="utf8")
    query, suffix = source[source.index("WITH\nrequest AS (") :].split(";\nROLLBACK;")
    if suffix.strip() or ";" in query:
        raise ValueError("COVERAGE_FORMAT")
    return query.replace(":'session_date'", "$1::text").replace(":'elapsed'", "$2")


async def capacity(db: AsyncConnection) -> dict[str, int | bool]:
    catalog = (await db.execute(history._CATALOG)).all()
    result: dict[str, int | bool] = {
        "tables_seen": len(catalog),
        "table_limit": history._MAX_TABLES,
        "row_limit": history._MAX_ROWS,
    }
    tables = [r[0] for r in catalog if r[0] != "used_nonces"]
    if (
        len(catalog) > history._MAX_TABLES
        or not all(node and supported for _, _, node, supported in catalog)
        or not history._REQUIRED.issubset(tables)
    ):
        return dict(result, layout_supported=False)
    now = await db.scalar(text("SELECT current_timestamp"))
    rows = await db.execute(text(history._versions_query(tables)), {"at": now, "clock": now})
    count = sum(row.total for row in rows)
    return dict(
        result, layout_supported=True, rows_seen=count, over_limit=count > history._MAX_ROWS
    )


# Optional local observations only. No stderr text or identifiers are returned.
_SCAN_CODES = (
    "MONITOR_OBSERVATIONS_CANCELLED",
    "MONITOR_OBSERVATIONS_FAILED",
    "MONITOR_OBSERVATIONS_INCOMPLETE",
    "MONITOR_OBSERVATIONS_TIMEOUT",
    "MONITOR_SCAN_TIMEOUT",
    "MONITOR_SCAN_FAILED",
    "MONITOR_SCAN_CANCELLED",
    "MONITOR_SCAN_MISSED_BUCKET",
    "MONITOR_SCAN_SKIPPED_BUSY",
    "MONITOR_SCAN_SKIPPED_UNCONFIRMED",
    "MONITOR_SCAN_SKIPPED_SHUTDOWN",
)
_LOG_BYTES = 2 * 1024 * 1024


def local_scan_log(missing: set[str]) -> dict[str, object]:
    """Match only exact scheduled UTC slots. Log silence cannot prove downtime."""
    if not missing:
        return {"status": "not_applicable", "signals": []}
    directory = Path.home() / "Library/Logs/nexus-agent-paper"
    unavailable: dict[str, object] = {"status": "unavailable", "signals": []}
    try:
        info = directory.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o700
        ):
            return unavailable
        fd = os.open(directory / "service.stderr.log", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_nlink != 1
            ):
                return unavailable
            offset = max(0, info.st_size - _LOG_BYTES)
            data = os.pread(fd, _LOG_BYTES, offset)
        finally:
            os.close(fd)
    except OSError:
        return unavailable
    # Ignore a possible partial first line and any still-being-written final line.
    if offset:
        data = data.partition(b"\n")[2]
    signals: set[tuple[str, str]] = set()
    for line in data.split(b"\n")[:-1]:
        if len(line) > 4096 or not line.startswith(b"{"):
            continue
        try:
            event = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if not isinstance(event, dict) or event.get("event") != "research.monitor.scan_failed":
            continue
        at, code = event.get("scheduled_at"), event.get("error_code")
        if isinstance(at, str) and at in missing and code in _SCAN_CODES:
            signals.add((at, code))
    return {
        "status": "tail_only" if offset else "read",
        "signals": [{"scheduled_utc": at, "error_code": code} for at, code in sorted(signals)],
    }


async def read(
    url: str, day: date, *, elapsed: bool, history_capacity: bool, scan_log: bool = False
) -> dict[str, object]:
    _validate_local_database(url)
    engine = create_async_engine(url, connect_args={"timeout": 5}, hide_parameters=True)
    try:
        async with engine.connect() as db, db.begin():
            for statement in (
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                "SET LOCAL TIME ZONE 'UTC'",
                "SET LOCAL DateStyle = 'ISO, YMD'",
                "SET LOCAL search_path = pg_catalog, public",
                "SET LOCAL statement_timeout = '10s'",
                "SET LOCAL lock_timeout = '1s'",
                "SET LOCAL idle_in_transaction_session_timeout = '15s'",
            ):
                await db.exec_driver_sql(statement)
            checks = await db.exec_driver_sql(coverage_query(), (day.isoformat(), elapsed))
            events = await db.exec_driver_sql(EVENTS, (day,))
            summary = dict(checks.mappings().one())
            result: dict[str, object] = {
                "session_date": day,
                "as_of": await db.scalar(text("SELECT current_timestamp")),
                "checks": summary,
                "discoveries_by_first_seen_day": dict(events.mappings().one()),
            }
            if history_capacity:
                result["history_capacity"] = await capacity(db)
            await db.rollback()
        if scan_log:
            result["local_scan_log"] = local_scan_log(
                {
                    (
                        datetime.fromisoformat(run["start_utc"]) + timedelta(minutes=5 * i)
                    ).isoformat()
                    for run in summary["missing_intervals"] or []
                    for i in range(run["slots"])
                }
            )
        return result
    finally:
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session_date", type=date.fromisoformat)
    parser.add_argument("--elapsed", action="store_true")
    parser.add_argument("--history-capacity", action="store_true")
    parser.add_argument(
        "--scan-log",
        action="store_true",
        help="Correlate local agent-paper scan codes by missing slot only (last 2 MiB)",
    )
    parser.add_argument("--repo-root", type=Path, default=ROOT)
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    try:
        url = load_local_environment(args.repo_root, {})["DATABASE_URL"]
        result = asyncio.run(
            read(
                url,
                args.session_date,
                elapsed=args.elapsed,
                history_capacity=args.history_capacity,
                scan_log=args.scan_log,
            )
        )
    except Exception:
        print('{"error":"COVERAGE_UNAVAILABLE"}')
        return 1
    print(json.dumps(result, default=str, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
