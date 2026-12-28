"""Publication fences for the legacy 0158 monitor and a 0162 SDK handoff pair."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

_INVALID = "AGENT_PAPER_RECOVERY_SCOPE_INVALID"
_HEAD = "0158_astra_budget"

# In 0158 the activation UUID is the operation id and the entire suffix of
# agent-paper-loop-<uuid> before any :manual:<scope>. Match that UUID anywhere
# in each identity, including nested managed_capture and restricted_worker.
# A capture has a *different* operation id, but its claim must commit the host
# identity in audit_events before the first request. Never filter by time,
# queue, route, version or terminal status, even for malformed/old evidence.
# Keep the lock set and predicates together. All identifiers here are constants.
_EVIDENCE = {
    "worker_heartbeats": "strpos(worker_id, :needle)>0",
    "manual_host_exits": "strpos(worker_id, :needle)>0",
    # Includes HOST_PROBE_ROUTE and the separate Bark hold idempotency.
    "idempotency_records": """
        strpos(actor_id, :needle)>0 OR strpos(idempotency_key, :needle)>0
        OR strpos(response_payload::text, :needle)>0""",
    "job_leases": "strpos(worker_id, :needle)>0",
    "job_attempts": "strpos(worker_id, :needle)>0",
    "research_stage_authorization": "strpos(worker_id, :needle)>0",
    "outbox_delivery_attempts": "strpos(worker_id, :needle)>0",
    "bark_sec_observation_notices": "host_operation_id=:attempt",
    "outbox_events": "aggregate_id=:attempt OR strpos(payload::text, :needle)>0",
    "jobs": """
        strpos(job_key, :needle)>0 OR strpos(scope_id, :needle)>0
        OR strpos(payload::text, :needle)>0""",
    "research_stage_terminal": "strpos(evidence::text, :needle)>0",
    "sec_discovery_checks": "strpos(observation::text, :needle)>0",
    "sec_discovery_events": "strpos(entry::text, :needle)>0",
    "audit_events": """
        strpos(actor_id, :needle)>0 OR strpos(canonical_event, :needle)>0
        OR strpos(payload::text, :needle)>0""",
}
_LOCK = text(
    "LOCK TABLE public.alembic_version, "
    + ", ".join("public." + table for table in _EVIDENCE)
    + " IN SHARE ROW EXCLUSIVE MODE NOWAIT"
)
_RESIDUE = text(
    "SELECT "
    + " OR ".join(
        f"EXISTS (SELECT FROM public.{table} WHERE {condition})"
        for table, condition in _EVIDENCE.items()
    )
)
_UNSAFE = text("""
    SELECT pg_is_in_recovery()
        OR current_setting('transaction_isolation') <> 'read committed'
        OR current_setting('transaction_read_only') <> 'off'
        OR :started > clock_timestamp()
        OR NOT (SELECT count(*) = 1 AND min(version_num) = :head
                FROM public.alembic_version)
        OR EXISTS (SELECT FROM pg_prepared_xacts WHERE database=current_database())
        OR EXISTS (
            SELECT FROM pg_stat_activity
            WHERE datname=current_database() AND pid<>pg_backend_pid()
              AND backend_type='client backend'
              AND (xact_start IS NOT NULL OR state IS DISTINCT FROM 'idle')
        )
""")


async def require_unpublished_monitor(
    session: AsyncSession, *, attempt_id: UUID, started_at: datetime
) -> None:
    """Prove absence before any writes in the caller's READ COMMITTED transaction.

    Caller must authenticate the original attempt/time, prove process death,
    and fence restarts throughout. A preflight never replaces the same check
    in the successor's first publication transaction. Abort on any failure.
    """
    try:
        if (
            CURRENT_MIGRATION_HEAD != _HEAD
            or not isinstance(attempt_id, UUID)
            or not attempt_id.int
            or not isinstance(started_at, datetime)
            or started_at.utcoffset() is None
            or not session.in_transaction()
            or session.in_nested_transaction()
            or session.new
            or session.dirty
            or session.deleted
        ):
            raise ValueError(_INVALID)
        # Reject outstanding writers immediately. Read on a new snapshot *after*
        # acquiring the locks, then keep them through commit. A transaction that
        # started earlier may not rely on its original repeatable-read snapshot.
        await session.execute(text("SET LOCAL row_security = off"))
        await session.execute(_LOCK)
        await session.execute(text("SELECT pg_stat_clear_snapshot()"))
        if (
            await session.scalar(_UNSAFE, {"started": started_at, "head": _HEAD}) is not False
            or await session.scalar(_RESIDUE, {"needle": str(attempt_id), "attempt": attempt_id})
            is not False
        ):
            raise ValueError(_INVALID)
    except Exception:
        raise ValueError(_INVALID) from None


# 0159–0162 change pricing and SDK limits only. Keep the historical 0158
# admission independent, and check both failed operations in one pass per table.
_PAIR_HEAD = "0162_sdk_astra_budget"
type UnpublishedPair = tuple[tuple[UUID, datetime], tuple[UUID, datetime]]


def _pair_condition(condition: str) -> str:
    return " OR ".join(
        "("
        + condition.replace(":needle", f":needle_{i}").replace(":attempt", f":attempt_{i}")
        + ")"
        for i in (0, 1)
    )


_PAIR_RESIDUE = text(
    "SELECT "
    + " OR ".join(
        f"EXISTS (SELECT FROM public.{table} WHERE {_pair_condition(condition)})"
        for table, condition in _EVIDENCE.items()
    )
)


def validate_pair(pair: object) -> UnpublishedPair:
    if (
        CURRENT_MIGRATION_HEAD != _PAIR_HEAD
        or type(pair) is not tuple
        or len(pair) != 2
        or any(
            type(item) is not tuple
            or len(item) != 2
            or not isinstance(item[0], UUID)
            or not item[0].int
            or not isinstance(item[1], datetime)
            or item[1].utcoffset() is None
            for item in pair
        )
        or pair[0][0] == pair[1][0]
        or not 0 < pair[0][1].timestamp() < pair[1][1].timestamp()
    ):
        raise ValueError(_INVALID)
    return ((pair[0][0], pair[0][1]), (pair[1][0], pair[1][1]))


async def check_unpublished_pair(session: AsyncSession, *, pair: UnpublishedPair) -> None:
    """Snapshot check only. Repeat under the publication transaction's writer fences."""
    research, monitor = validate_pair(pair)
    if (
        await session.scalar(
            _PAIR_RESIDUE,
            {
                "attempt_0": research[0],
                "needle_0": str(research[0]),
                "attempt_1": monitor[0],
                "needle_1": str(monitor[0]),
            },
        )
        is not False
    ):
        raise ValueError(_INVALID)


async def require_unpublished_pair(session: AsyncSession, *, pair: UnpublishedPair) -> None:
    """Fence both failures in the same transaction as the successor's first write."""
    try:
        _, monitor = validate_pair(pair)
        if (
            not session.in_transaction()
            or session.in_nested_transaction()
            or session.new
            or session.dirty
            or session.deleted
        ):
            raise ValueError(_INVALID)
        await session.execute(text("SET LOCAL row_security = off"))
        await session.execute(_LOCK)
        await session.execute(text("SELECT pg_stat_clear_snapshot()"))
        if await session.scalar(_UNSAFE, {"started": monitor[1], "head": _PAIR_HEAD}) is not False:
            raise ValueError(_INVALID)
        await check_unpublished_pair(session, pair=pair)
    except Exception:
        raise ValueError(_INVALID) from None
