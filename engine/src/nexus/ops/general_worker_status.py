"""Read the resident worker and local daily jobs from a loopback DATABASE_URL.

--from-session is the first managed XNYS session, including any approved
initial catch-up. The report covers direct root children and the audit record,
not object content, externally delivered notifications or trading permission.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from nexus.jobs.daily_pipeline import _GENERAL_STAGE_TYPES
from nexus.jobs.daily_profiles import PRIMARY_DAILY_PROFILE
from nexus.jobs.models import JobType
from nexus.ops.agent_paper_once import _validate_local_database
from nexus.persistence.migrations import (
    CURRENT_GENERAL_WORKER_PROCESS_VERSION,
    CURRENT_MIGRATION_HEAD,
)

_FRESH = timedelta(seconds=30)
_NY = ZoneInfo("America/New_York")


@dataclass(frozen=True)
class Pulse:
    at: datetime
    state: str
    identity: tuple[UUID, str, datetime] | None = field(default=None, repr=False)
    seen: datetime | None = None


async def _pulse(db: AsyncConnection) -> Pulse:
    await db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
    await db.execute(text("SET LOCAL statement_timeout='5s'"))
    await db.execute(text("SET LOCAL lock_timeout='1s'"))
    if (await db.scalars(text("SELECT version_num FROM alembic_version"))).all() != [
        CURRENT_MIGRATION_HEAD
    ]:
        raise ValueError("schema mismatch")
    # Count residents before compatibility filtering, excluding once-workers and
    # portfolio sidecars. This protocol check cannot attest a container release.
    at = (await db.execute(text("SELECT clock_timestamp()"))).scalar_one()
    rows = (
        await db.execute(
            text("""
                SELECT id, worker_id, started_at, seen_at, process_version, migration_head
                FROM worker_heartbeats
                WHERE queue='general' AND starts_with(worker_id, 'agent-general-')
                  AND seen_at >= :cutoff
                LIMIT 2
            """),
            {"cutoff": at - _FRESH},
        )
    ).all()
    if not rows:
        return Pulse(at, "missing_or_stale")
    if len(rows) > 1:
        return Pulse(at, "duplicate")
    (row,) = rows
    if not row.started_at <= row.seen_at <= at:
        return Pulse(at, "invalid_time")
    if (
        row.process_version != CURRENT_GENERAL_WORKER_PROCESS_VERSION
        or row.migration_head != CURRENT_MIGRATION_HEAD
    ):
        return Pulse(at, "incompatible")
    return Pulse(at, "fresh", (row.id, row.worker_id, row.started_at), row.seen_at)


def continuity(before: Pulse, after: Pulse) -> str:
    for sample in (before, after):
        if sample.state != "fresh":
            return sample.state
    if before.identity != after.identity:
        return "replaced"
    if after.at - before.at <= _FRESH:
        return "short_window"
    if before.seen is None or after.seen is None or after.seen <= before.seen:
        return "not_advancing"
    return "advancing"


# Match schedule_due_daily_pipeline's authority ordering per trading day.
# Include the next planned session for visibility, without treating it as overdue.
_DAILY = text("""
    WITH authorities AS (
        SELECT id, published_at FROM exchange_calendar_authorities
        WHERE exchange='XNYS' AND completeness_status='complete' AND published_at<=:at
    ), sessions AS (
        SELECT DISTINCT ON (s.session) s.session,
               s.market_close_at + interval '30 minutes' AS due_at,
               EXISTS (
                   SELECT FROM exchange_calendar_sessions n
                   WHERE n.calendar_authority_id=s.calendar_authority_id AND n.session>s.session
               ) AS has_next
        FROM exchange_calendar_sessions s JOIN authorities a ON a.id=s.calendar_authority_id
        WHERE s.session >= :start
        ORDER BY s.session, s.market_close_at DESC, a.published_at DESC, a.id DESC
    ), observed AS (
        SELECT * FROM sessions WHERE due_at<=:at
        UNION ALL
        (SELECT * FROM sessions WHERE due_at>:at ORDER BY due_at LIMIT 1)
    ), roots AS (
        SELECT id, status, payload->>'session' AS day,
               payload->>'last_session_of_week'='true' AS weekly
        FROM jobs
        WHERE job_type='daily.pipeline' AND payload->>'profile_id'=:profile
          AND payload->>'market_source'=:source
    )
    SELECT s.session, s.due_at, s.has_next,
           count(DISTINCT r.id) AS roots, min(r.status) AS root_state,
           count(j.id) AS children,
           bool_or(r.weekly) AS weekly,
           array_agg(DISTINCT j.job_type) FILTER (WHERE j.id IS NOT NULL) AS stages,
           count(*) FILTER (WHERE j.id IS NOT NULL AND
               (j.payload->>'session' IS DISTINCT FROM r.day
                OR j.payload->>'profile_id' IS DISTINCT FROM :profile)) AS mismatched,
           count(*) FILTER (WHERE j.status='skipped') AS skipped,
           count(*) FILTER (WHERE j.status IN ('failed','dead_letter')) AS failed,
           count(*) FILTER (WHERE j.status='running'
               OR (j.status='queued' AND j.available_at<=:at)) AS pending,
           count(*) FILTER (WHERE j.status='queued' AND j.available_at>:at) AS scheduled,
           count(*) FILTER (WHERE j.job_type='audit.manifest') AS audits,
           count(*) FILTER (WHERE j.job_type='audit.manifest' AND j.status='succeeded'
               AND j.result_code='AUDIT_MANIFEST_PUBLISHED') AS published,
           EXISTS (SELECT FROM audit_chain_manifests m
                   WHERE m.session=s.session AND m.byte_size>0) AS manifest
    FROM observed s
    LEFT JOIN roots r ON r.day=to_char(s.session, 'YYYY-MM-DD')
    LEFT JOIN jobs j ON j.payload->>'root_job_id'=CAST(r.id AS text)
    GROUP BY s.session, s.due_at, s.has_next
    ORDER BY s.session
""")


@dataclass(frozen=True)
class Daily:
    session: date
    due_at: datetime
    has_next: bool
    roots: int
    root_state: str | None
    children: int
    weekly: bool | None
    stages: list[str] | None
    mismatched: int
    skipped: int
    failed: int
    pending: int
    scheduled: int
    audits: int
    published: int
    manifest: bool

    def status(self, at: datetime) -> str:
        if self.roots > 1:
            return "duplicate"
        if self.due_at > at:
            return "early_root" if self.roots else "not_due"
        if not self.roots:
            return "missing" if self.has_next else "calendar_incomplete"
        if self.failed or self.root_state in {"failed", "dead_letter"}:
            return "failed"
        if self.root_state == "skipped":
            return "skipped"
        if self.root_state != "succeeded" or self.pending:
            return "pending"
        if self.audits != 1 or self.published != 1 or not self.manifest:
            return "audit_incomplete"
        expected = set(_GENERAL_STAGE_TYPES)
        if not self.weekly:
            expected.remove(JobType.PAPER_ADMIT_ORDERS)
        kinds = set(self.stages or ())
        if JobType.PUBLISH_FOSUN_DAILY in kinds:
            expected.remove(JobType.COLLECT_MARKET)
            expected.add(JobType.COLLECT_FOSUN_DAILY_INSTRUMENT)
        expected.add(JobType.BROKER_SYNC)
        if self.weekly is None or self.mismatched or not expected.issubset(kinds):
            return "stages_incomplete"
        if self.scheduled:
            return "scheduled"
        return "completed_with_skips" if self.skipped else "completed"


async def daily_report(
    db: AsyncConnection, *, start: date, source: str, at: datetime
) -> dict[str, object]:
    today = at.astimezone(_NY).date()
    if start > today:
        raise ValueError("first managed session must not be in the future")
    args = {"start": start, "source": source, "at": at, "profile": PRIMARY_DAILY_PROFILE}
    covered = await db.scalar(
        text("""
            SELECT range_agg(daterange(range_start, range_end, '[]'))
                   @> daterange(:start, :today, '[]')
            FROM exchange_calendar_authorities
            WHERE exchange='XNYS' AND completeness_status='complete' AND published_at<=:at
        """),
        {**args, "today": today},
    )
    sessions = []
    for row in (await db.execute(_DAILY, args)).mappings():
        day = Daily(**row)
        sessions.append(
            {
                "session": day.session.isoformat(),
                "due_at": day.due_at.isoformat(),
                "status": day.status(at),
                "roots": day.roots,
                "children": day.children,
                "succeeded": day.children - day.skipped - day.failed - day.pending - day.scheduled,
                "skipped": day.skipped,
                "failed": day.failed,
                "pending": day.pending,
                "scheduled": day.scheduled,
                "audit_record": day.manifest,
            }
        )
    good = {"not_due", "completed", "completed_with_skips", "scheduled"}
    complete = bool(covered and sessions) and all(row["status"] in good for row in sessions)
    return {
        "from_session": start.isoformat(),
        "market_source": source,
        "calendar_covered": bool(covered),
        "sessions": sessions,
        "ok": complete,
    }


async def inspect_worker(engine: AsyncEngine, start: date, source: str) -> dict[str, object]:
    async with engine.begin() as db:
        before = await _pulse(db)
    # Close the first transaction (and connection) before crossing the freshness window.
    await asyncio.sleep(_FRESH.total_seconds() + 1)
    async with engine.begin() as db:
        after = await _pulse(db)
        daily = await daily_report(db, start=start, source=source, at=after.at)
    state = continuity(before, after)
    return {
        "ok": state == "advancing" and daily["ok"],
        "checked_at": after.at.isoformat(),
        "window_seconds": (after.at - before.at).total_seconds(),
        "worker": state,
        "samples": [before.state, after.state],
        "heartbeat_age_seconds": (after.at - after.seen).total_seconds() if after.seen else None,
        "daily": daily,
    }


async def _run(start: date, source: str) -> dict[str, object]:
    database_url = os.environ["DATABASE_URL"]
    _validate_local_database(database_url)
    engine = create_async_engine(database_url, poolclass=NullPool, connect_args={"timeout": 5})
    try:
        return await inspect_worker(engine, start, source)
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-session", type=date.fromisoformat, required=True)
    parser.add_argument("--market-source", choices=("fosun", "alpaca"), required=True)
    args = parser.parse_args(argv)
    try:
        report = asyncio.run(_run(args.from_session, args.market_source))
    except Exception:
        # Never relay database errors, URLs or payloads.
        print(json.dumps({"ok": False, "error": "GENERAL_WORKER_READBACK_UNAVAILABLE"}))
        return 2
    print(json.dumps(report, sort_keys=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
