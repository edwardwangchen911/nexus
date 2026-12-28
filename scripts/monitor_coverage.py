"""Read-only, aggregate-only diagnostics for one local New York session."""

import argparse
import asyncio
import json
import logging
import os
import re
import stat
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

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
        result,
        layout_supported=True,
        rows_seen=count,
        over_limit=count > history._MAX_ROWS,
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
    status, lines = _local_lines()
    signals: set[tuple[str, str]] = set()
    for line in lines:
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
        "status": status,
        "signals": [{"scheduled_utc": at, "error_code": code} for at, code in sorted(signals)],
    }


def _local_lines() -> tuple[str, list[bytes]]:
    directory = Path.home() / "Library/Logs/nexus-agent-paper"
    unavailable: tuple[str, list[bytes]] = ("unavailable", [])
    try:
        info = directory.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o700
        ):
            return unavailable
        fd = os.open(
            directory / "service.stderr.log",
            os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
        )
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
    return ("tail_only" if offset else "read"), data.split(b"\n")[:-1]


# ATOM is supplemental. A paired audit receipt is not proof of SEC coverage.
_ATOM_EVENTS = """
WITH scoped AS (
 SELECT event_seq, created_at, action, payload, payload->>'operation_id' AS op
 FROM audit_events
 WHERE actor_id='research-monitor' AND schema_version='sec_atom_candidates_v1'
 AND action IN ('research.monitor.sec_atom_candidates_claimed',
                'research.monitor.sec_atom_candidates_received')
), claims AS (
 SELECT *, count(*) OVER (PARTITION BY op) AS copies
 FROM scoped WHERE action='research.monitor.sec_atom_candidates_claimed'
)
SELECT c.payload->>'scheduled_at' AS slot, c.op, c.created_at,
       c.copies=1 AND count(r.event_seq)=1
       AND bool_and(r.event_seq>c.event_seq AND r.payload @> c.payload
          AND r.payload->'negative_conclusion_authorized'='false'::jsonb) AS paired
FROM claims c LEFT JOIN scoped r ON r.op=c.op
 AND r.action='research.monitor.sec_atom_candidates_received'
WHERE c.payload->>'scheduled_at'=ANY($1::text[])
GROUP BY c.event_seq,c.op,c.created_at,c.copies,c.payload
ORDER BY slot,c.event_seq
"""
_PHASES = frozenset(
    {
        "tcp_connect",
        "tls_handshake",
        "proxy_negotiation",
        "send_check",
        "request_headers",
        "response_headers",
        "response_body",
        "waiting_for_transport",
        "publication",
        "parse",
        "proxy_response_headers",
        "proxy_response_body",
        "proxy_request_headers",
    }
)


def atom_summary(
    slots: list[str], rows: list[dict[str, Any]], *, scan_log: bool
) -> dict[str, object]:
    """Expose fixed diagnostics only. Phase hints never change receipt status."""
    received = sum(row["paired"] is True for row in rows)
    result: dict[str, object] = {
        "verified_elapsed_slots": len(slots),
        "slots_with_claims": len({row["slot"] for row in rows}),
        "claims": len(rows),
        "paired_audit_receipts": received,
        "unconfirmed": len(rows) - received,
    }
    if not scan_log or not slots:
        return result
    status, lines = _local_lines()
    hints: dict[bytes, list[tuple[str, str, int | None]]] = {}
    skipped = 0
    allowed = {datetime.fromisoformat(slot).isoformat(" ").encode() for slot in slots}
    for line in lines:
        if len(line) > 4096 or b"sec_atom_candidate_" not in line:
            continue
        if b"sec_atom_candidate_skipped " in line:
            match = re.search(rb"\bscheduled_at=(.{25}) position=", line)
            if match and match[1] in allowed and b"code=SEC_ATOM_WINDOW_INSUFFICIENT " in line:
                skipped += 1
            continue
        if b"sec_atom_candidate_unverified " not in line:
            continue
        fields = dict(re.findall(rb"\b(\w+)=([\w-]{1,64})(?=\s|$)", line))
        op = fields.get(b"operation_id", b"")
        if not re.fullmatch(rb"[a-f0-9-]{36}", op):
            continue
        phase = fields.get(b"http_phase", b"").decode("ascii")
        stage = fields.get(b"stage", b"")
        if stage in (b"publication", b"parse"):
            phase = stage.decode("ascii")
        code = fields.get(b"code", b"").decode("ascii")
        ms = fields.get(b"http_phase_ms", b"")
        hints.setdefault(op, []).append(
            (
                phase if phase in _PHASES else "other",
                code
                if code
                in {
                    "candidate_window_expired",
                    "DEADLINE_EXCEEDED",
                    "SEC_ATOM_WINDOW_INSUFFICIENT",
                }
                else "other",
                int(ms) if ms.isdigit() and len(ms) <= 6 and stage == b"public_http" else None,
            )
        )
    details = []
    first = {}
    for row in rows:
        start = first.setdefault(row["slot"], row["created_at"])
        if row["paired"] is True:
            continue
        signals = hints.get(str(row["op"]).encode(), [])
        phase, code, ms = signals[0] if len(signals) == 1 else ("unconfirmed", "unconfirmed", None)
        details.append(
            dict(
                scheduled_utc=row["slot"],
                claim_offset_ms=round((row["created_at"] - start).total_seconds() * 1000),
                phase=phase,
                code=code,
                http_phase_ms=ms,
            )
        )
    result.update(
        log_status=status,
        short_window_skip_signals=None if status == "unavailable" else skipped,
        unconfirmed_details=details,
    )
    return result


async def atom_read(
    db: AsyncConnection, day: date, elapsed: bool, scan_log: bool
) -> dict[str, object]:
    # Use the primary report's exchange calendar, including short sessions.
    prefix, marker, _ = coverage_query().partition(",\nrules AS MATERIALIZED (")
    if not marker:
        raise ValueError("COVERAGE_FORMAT")
    times = await db.exec_driver_sql(
        prefix + " SELECT t FROM slots WHERE window_ok ORDER BY t",
        (day.isoformat(), elapsed),
    )
    slots = [item.isoformat() for item in times.scalars()]
    events = await db.exec_driver_sql(_ATOM_EVENTS, (slots,))
    return atom_summary(slots, [dict(r) for r in events.mappings()], scan_log=scan_log)


async def read(
    url: str,
    day: date,
    *,
    elapsed: bool,
    history_capacity: bool,
    scan_log: bool = False,
    atom: bool = False,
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
            if atom:
                result["supplemental_atom"] = await atom_read(db, day, elapsed, scan_log)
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
    parser.add_argument(
        "--atom",
        action="store_true",
        help="Count supplemental ATOM audit pairs and optional bounded log hints",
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
                atom=args.atom,
            )
        )
    except Exception:
        print('{"error":"COVERAGE_UNAVAILABLE"}')
        return 1
    print(json.dumps(result, default=str, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
