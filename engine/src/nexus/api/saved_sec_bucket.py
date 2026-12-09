"""Exact historical SEC evidence from a consistent, authenticated read."""

from datetime import datetime, timedelta
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import and_, select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.api.durable_sec import _account, _audited, project_check
from nexus.api.durable_sec_collection import read_saved_sec_collection
from nexus.api.schemas.durable_sec import SavedSecBucketView
from nexus.domain.time import require_utc
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.backtest import (
    ExchangeCalendarAuthorityRecord,
    ExchangeCalendarSessionRecord,
)
from nexus.persistence.models.sec_monitor import SecDiscoveryCheck, SecMonitorRule


async def _verified_window(
    session: AsyncSession,
    scheduled_at: datetime,
    *,
    authority_id: UUID | None = None,
    receipt_at: datetime | None = None,
) -> bool:
    day = scheduled_at.astimezone(ZoneInfo("America/New_York")).date()
    authority = ExchangeCalendarAuthorityRecord
    row = ExchangeCalendarSessionRecord
    exact = (authority.id == authority_id,) if authority_id is not None else ()
    # Use only calendars available at the original time. An incomplete proof
    # or disagreement between visible calendars cannot establish a due bucket.
    windows = (
        await session.execute(
            select(row.market_open_at, row.market_close_at)
            .select_from(authority)
            .outerjoin(
                row,
                and_(
                    row.calendar_authority_id == authority.id,
                    row.session == day,
                    row.created_at <= scheduled_at,
                ),
            )
            .where(
                *exact,
                authority.exchange == "XNYS",
                authority.source == "exchange_calendars",
                authority.completeness_status == "complete",
                authority.range_start <= day,
                authority.range_end >= day,
                authority.published_at <= scheduled_at,
                authority.created_at <= scheduled_at,
            )
            .distinct()
            .limit(2)
        )
    ).all()
    if len(windows) != 1:
        return False
    opening, closing = windows[0]
    if opening is None or closing is None or not opening <= scheduled_at < closing:
        if authority_id is not None:
            return False
        raise ValueError("DURABLE_SEC_BUCKET_INVALID")
    return receipt_at is None or receipt_at < closing


async def read_saved_sec_bucket(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    *,
    now: datetime,
    scheduled_at: datetime,
) -> SavedSecBucketView | None:
    now = require_utc(now)
    scheduled_at = require_utc(scheduled_at)
    if (
        scheduled_at > now
        or scheduled_at.minute % 5
        or scheduled_at.second
        or scheduled_at.microsecond
    ):
        raise ValueError("DURABLE_SEC_BUCKET_INVALID")
    if max(run.created_at, run.decision_time) > now:
        return None
    account = await _account(session, run, now)
    if account is None:
        return None
    rule = await session.scalar(
        select(SecMonitorRule).where(
            SecMonitorRule.account_id == account,
            SecMonitorRule.instrument_id == run.instrument_id,
            SecMonitorRule.created_at <= now,
        )
    )
    if rule is None or not await _audited(session, rule, now):
        return None

    result = SavedSecBucketView(
        rule_id=rule.id,
        scheduled_at=scheduled_at,
        observed_at=now,
        window_verified=await _verified_window(session, scheduled_at),
        check_status="unverified",
        check_origin=None,
        check=None,
        collection_unconfirmed=False,
        collection=None,
        execution_locked=True,
    )
    if not result.window_verified:
        return result

    try:
        collection = await read_saved_sec_collection(
            session, rule, now=now, scheduled_at=scheduled_at
        )
        if collection is not None:
            result = result.model_copy(update={"collection": collection.view})
    except ValueError:
        collection = None
        result = result.model_copy(update={"collection_unconfirmed": True})
    check = await session.scalar(
        select(SecDiscoveryCheck).where(
            SecDiscoveryCheck.rule_id == rule.id,
            SecDiscoveryCheck.scheduled_at == scheduled_at,
            SecDiscoveryCheck.created_at <= now,
        )
    )
    if check is None:
        return result.model_copy(update={"check_status": "missing"})
    if not await _audited(session, check, now):
        return result
    observation = check.observation or {}
    restricted = "observation_receipt_id" in observation
    if restricted:
        marker = observation["observation_receipt_id"]
        if (
            collection is None
            or collection.restricted_receipt_id is None
            or collection.restricted_calendar_id is None
            or str(collection.restricted_receipt_id) != marker
            or collection.view.finished_at is None
            or not collection.view.finished_at
            <= check.checked_at
            < scheduled_at + timedelta(minutes=5)
            or check.capture_id is None
            and check.result != "unknown"
            or check.capture_id is not None
            and check.capture_id != collection.capture_id
            or not await _verified_window(
                session,
                scheduled_at,
                authority_id=collection.restricted_calendar_id,
                receipt_at=collection.view.finished_at,
            )
        ):
            return result
    try:
        view = project_check(check, now, collection=result.collection)
    except ValueError:
        return result
    return result.model_copy(
        update={
            "check_status": "recorded",
            "check_origin": "restricted" if restricted else "ordinary",
            "check": view,
        }
    )
