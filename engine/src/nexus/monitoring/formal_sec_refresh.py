"""Yield an expired daily SEC input to the scheduled monitor before authorization.

A receipt is only a wake-up. The send path must still select the latest capture,
prove the frozen entries, and verify its originals and freshness under lock.
"""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.monitoring.durable_sec_permission import has_sec_dependencies
from nexus.monitoring.durable_sec_research import verify_event_evidence
from nexus.monitoring.durable_sec_send_inputs import _LATEST, _SCOPES
from nexus.persistence.models.data import DataSnapshot
from nexus.research.durable_sec_index_storage import SOURCE, read_durable_index_capture
from nexus.research.sec_exhibit_storage import configured_exhibit_store


@dataclass(frozen=True)
class ExpiredIndex:
    account_id: UUID
    instrument_id: UUID
    checked_at: datetime


async def expired_formal_index(
    session: AsyncSession, *, run_id: UUID, account_id: UUID
) -> ExpiredIndex | None:
    if not await has_sec_dependencies(session, run_id):
        return None
    scopes = tuple(await session.execute(_SCOPES, {"run": run_id}))
    instruments = {s.instrument_id for s in scopes}
    if len(instruments) != 1 or any(
        s.account_id != account_id or s.observation_only for s in scopes
    ):
        return None
    instrument = instruments.pop()
    at = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(at, datetime):
        return None
    snapshot = await session.scalar(_LATEST, {"instrument": str(instrument), "at": at})
    if not isinstance(snapshot, UUID):
        return None
    row = await session.get(DataSnapshot, snapshot)
    if row is None or row.source != SOURCE or at - row.observed_at <= timedelta(seconds=300):
        return None
    # Only defer an intact, expired original. Never look behind an invalid newest row.
    try:
        _, capture = await read_durable_index_capture(
            session, configured_exhibit_store(session), snapshot_id=snapshot, as_of=at
        )
        # As in the increment preclaim, prove what the old source contained
        # at receipt, then require that exact source to be expired now.
        for scope in scopes:
            verify_event_evidence(scope, capture, now=capture.index.received_at)
    except (OSError, ValueError):
        return None
    if at - capture.index.received_at <= timedelta(seconds=300):
        return None
    return ExpiredIndex(account_id, instrument, at)


# The global audit writer serializes event_seq through commit. Take the head and
# the matching result in one statement so the next poll need only read new rows.
_RECEIPT = text("""
SELECT clock_timestamp(), coalesce(max(event_seq),0),
 (SELECT payload->>'status' FROM audit_events
  WHERE event_seq>:after AND action=:action AND actor_id='research-monitor'
    AND schema_version=:schema AND occurred_at>=:start AND occurred_at<:end
    AND payload->>'scheduled_at'=:scheduled AND payload->>'feed'=:feed
    AND payload->'durable_sec'='true'::jsonb
    AND payload->>'account_id'=:account AND payload->>'instrument_id'=:instrument
  ORDER BY event_seq LIMIT 1)
FROM audit_events
""")


async def wait_for_refresh(
    factory: async_sessionmaker[AsyncSession],
    index: ExpiredIndex,
    *,
    remaining: Callable[[], float],
) -> bool:
    from nexus.ops.monitor_disclosure_refresh import (
        FEED,
        RESULT,
        SCHEMA,
        TOTAL_TIMEOUT_SECONDS,
        _bucket,
    )

    start = _bucket(index.checked_at)
    end = start + timedelta(minutes=5)
    limit = min(remaining(), (end - index.checked_at).total_seconds(), TOTAL_TIMEOUT_SECONDS)
    if limit <= 0:
        return False
    # The monitor can still be working on another issuer. Do not require this
    # issuer's claim to exist yet and never create or repeat one here.
    after = 0
    async with asyncio.timeout(limit):
        while remaining() > 0:
            async with factory.begin() as session:
                at, after, status = (
                    await session.execute(
                        _RECEIPT,
                        dict(
                            after=after,
                            action=RESULT,
                            schema=SCHEMA,
                            feed=FEED,
                            start=start,
                            end=end,
                            scheduled=start.isoformat(),
                            account=str(index.account_id),
                            instrument=str(index.instrument_id),
                        ),
                    )
                ).one()
            if not index.checked_at <= at < end:
                return False
            if status is not None:
                return isinstance(status, str) and status == "refreshed"
            await asyncio.sleep(1)
    return False
