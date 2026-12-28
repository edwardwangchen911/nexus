"""Exact general Worker handoff during the single reviewed V10 recovery."""

import hashlib
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.ops.split_exit_evidence import _read
from nexus.persistence.migrations import (
    CURRENT_GENERAL_WORKER_PROCESS_VERSION,
    CURRENT_MIGRATION_HEAD,
)

_BLOCK = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"
# All columns, including the final seen_at of the worker retired by the first
# deployment. The 901 original rows were compared with the restored 382 backup.
_HISTORY = (901, "fe5c4675a5b38e52f6e637b63ef0d8304a8dd84354aa1d251fc1bb8f77ba872d")
# Exactly one identified intermediate Worker. Only its final pulse was unknown
# at backup time. The V10 origin will also bind that final pulse.
_INTERMEDIATE = "d29168e79b71c313e5bbe8509b931f606ca142cab01e4285376bf93d74331a4f"
_CUTOFF = datetime(2026, 12, 22, 8, 18, 18, 630310, tzinfo=UTC)

_HANDOFF = text("""
    SELECT w.id, w.worker_id, w.process_version, w.migration_head, w.started_at,
           w.created_at, w.seen_at, clock_timestamp() AS observed,
           w.xmin IS DISTINCT FROM pg_current_xact_id_if_assigned()::xid AS committed,
           sha256(convert_to(row_to_json(w)::text,'UTF8')) AS complete,
           sha256(convert_to(row_to_json(stable)::text,'UTF8')) AS identity
    FROM public.worker_heartbeats AS w
    CROSS JOIN LATERAL (
        SELECT w.id, w.queue, w.worker_id, w.process_version, w.migration_head,
               w.started_at, w.created_at
    ) AS stable
    WHERE w.queue='general'
    ORDER BY w.started_at DESC, w.id DESC
    LIMIT 2
""")

_HISTORY_SQL = text("""
    SELECT count(*), encode(sha256(coalesce(string_agg(h, ''::bytea ORDER BY h), ''::bytea)), 'hex')
    FROM (
        SELECT sha256(convert_to(row_to_json(w)::text,'UTF8')) AS h
        FROM public.worker_heartbeats AS w
        WHERE w.id NOT IN (:previous, :current)
        AND NOT (:publishing AND w.queue='agent_paper'
                 AND w.xmin IS NOT DISTINCT FROM pg_current_xact_id_if_assigned()::xid)
    ) AS rows
""")


def _deployment(
    revision: str, previous: bytes, current: bytes, started_at: datetime, seen_at: datetime
) -> str:
    if not isinstance(revision, str) or not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError(_BLOCK)
    path = Path.cwd() / ".secrets/nexus-agent-paper" / f"worker-382-{revision}.json"
    data, digest = _read(path)
    if (
        set(data) != {"revision", "plan", "deployment", "previous", "current", "observed"}
        or any(type(v) is not str for v in data.values())
        or data["revision"] != revision
        or not all(re.fullmatch("[0-9a-f]{64}", data[k]) for k in ("plan", "deployment"))
        or data["previous"] != previous.hex()
        or data["current"] != current.hex()
        or hashlib.sha256(
            json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        != digest
    ):
        raise ValueError(_BLOCK)
    observed = datetime.fromisoformat(data["observed"])
    if observed.tzinfo != UTC or not _CUTOFF < started_at <= observed <= seen_at:
        raise ValueError(_BLOCK)
    return digest


async def worker_binding(session: AsyncSession, *, publishing: bool | None = None) -> str:
    """Bind both deployments. Only the active Worker's seen_at may advance.

    The initial origin and independent readback do not own a table fence.
    Compare the entire history only inside the original RR check and locked
    publication. The parent verifies the exact local insert in that transaction.
    """
    await session.execute(text("SET LOCAL TIME ZONE 'UTC'"))
    current, previous = (await session.execute(_HANDOFF)).all()
    for row in (current, previous):
        if (
            not row.committed
            or row.process_version != CURRENT_GENERAL_WORKER_PROCESS_VERSION
            or row.migration_head != CURRENT_MIGRATION_HEAD
            or not re.fullmatch(r"agent-general-[a-f0-9-]{36}", row.worker_id)
            or UUID(row.worker_id.removeprefix("agent-general-")).version != 7
            or row.worker_id
            != f"agent-general-{UUID(row.worker_id.removeprefix('agent-general-'))}"
            or row.id.version != 7
            or not row.started_at <= row.created_at <= row.observed
            or not row.started_at <= row.seen_at <= row.observed
        ):
            raise ValueError(_BLOCK)
    if (
        previous.identity.hex() != _INTERMEDIATE
        or previous.worker_id == current.worker_id
        or not previous.started_at <= _CUTOFF <= previous.seen_at < current.started_at
        or previous.created_at >= current.started_at
    ):
        raise ValueError(_BLOCK)
    if publishing is not None:
        if current.observed - current.seen_at >= timedelta(
            seconds=30
        ) or previous.observed - previous.seen_at <= timedelta(seconds=30):
            raise ValueError(_BLOCK)
        historical = (
            await session.execute(
                _HISTORY_SQL, dict(previous=previous.id, current=current.id, publishing=publishing)
            )
        ).one()
        if tuple(historical) != _HISTORY:
            raise ValueError(_BLOCK)
    return _deployment(
        session.info["engine_settings"].release_revision,
        previous.complete,
        current.identity,
        current.started_at,
        current.seen_at,
    )
