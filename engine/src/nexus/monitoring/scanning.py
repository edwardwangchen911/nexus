"""Bounded current-session scan of research plans and independent discovery rules."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import select, true
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.domain.time import require_utc
from nexus.monitoring.observations import read_latest_price
from nexus.monitoring.storage import lock_security, record_check
from nexus.paper.agent_cycle_authority import load_agent_paper_service_calendar_authority
from nexus.persistence.models.monitoring import MonitorPlan
from nexus.persistence.models.paper import PaperAccountRecord
from nexus.persistence.models.sec_monitor import SecMonitorRule


async def scan_account(
    session: AsyncSession,
    *,
    account_id: UUID,
    calendar_authority_id: UUID,
    now: datetime,
    instrument_ids: tuple[UUID, ...] | None = None,
) -> dict[str, object]:
    now = require_utc(now)
    account = await session.get(PaperAccountRecord, account_id)
    if account is None or account.capability != "simulation_write_internal":
        raise ValueError("MONITOR_ACCOUNT_UNAVAILABLE")
    calendar = await load_agent_paper_service_calendar_authority(
        session, now=now, expected_calendar_authority_id=calendar_authority_id
    )
    counts = {
        "checks": 0,
        "true": 0,
        "false": 0,
        "unknown": 0,
        "expired": 0,
        "not_effective": 0,
        "coverage_gap": 0,
    }
    result: dict[str, object] = {
        "status": "scanned",
        "observed_at": now.isoformat(),
        "model_requests": 0,
        "provider_requests": 0,
        "execution_locked": True,
    }
    if not calendar.market_open_at <= now < calendar.market_close_at:
        return {**result, "status": "market_closed", **counts}
    limit = 5 if instrument_ids is None else len(set(instrument_ids))
    plans = tuple(
        await session.scalars(
            select(MonitorPlan)
            .where(
                MonitorPlan.account_id == account_id,
                true() if instrument_ids is None else MonitorPlan.instrument_id.in_(instrument_ids),
            )
            .distinct(MonitorPlan.instrument_id)
            .order_by(MonitorPlan.instrument_id, MonitorPlan.generation.desc())
            .limit(limit + 1)
        )
    )
    registered_instruments = tuple(
        await session.scalars(
            select(SecMonitorRule.instrument_id)
            .where(
                SecMonitorRule.account_id == account_id,
                true()
                if instrument_ids is None
                else SecMonitorRule.instrument_id.in_(instrument_ids),
            )
            .order_by(SecMonitorRule.instrument_id)
            .limit(limit + 1)
        )
    )
    targets = sorted({plan.instrument_id for plan in plans} | set(registered_instruments), key=str)
    if len(targets) > limit:
        raise ValueError("MONITOR_SCOPE_EXCEEDED")
    if instrument_ids is not None:
        counts["coverage_gap"] = len(set(instrument_ids) - {plan.instrument_id for plan in plans})
    scheduled = now.replace(minute=now.minute // 5 * 5, second=0, microsecond=0)
    for instrument_id in targets:
        # Lock in instrument order, then reload: installation may have advanced
        # the generation after the bounded scope query and before this lock.
        await lock_security(session, account_id=account_id, instrument_id=instrument_id)
        from nexus.monitoring.durable_sec_host import registered_rule, scan_registered

        durable_rule = await registered_rule(session, account_id, instrument_id)
        if durable_rule is not None:
            checked, discoveries, queued = await scan_registered(session, durable_rule, now)
            counts["discoveries"] = counts.get("discoveries", 0) + discoveries
            counts["notifications"] = counts.get("notifications", 0) + queued
            if checked is not None:
                counts["checks"] += 1
                counts[checked.result] += 1
            else:
                counts["inactive"] = counts.get("inactive", 0) + 1
        latest = {
            row.kind: row
            for row in await session.scalars(
                select(MonitorPlan)
                .where(
                    MonitorPlan.account_id == account_id,
                    MonitorPlan.instrument_id == instrument_id,
                    MonitorPlan.kind.in_(("price", "disclosure")),
                )
                .distinct(MonitorPlan.kind)
                .order_by(MonitorPlan.kind, MonitorPlan.generation.desc())
                .execution_options(populate_existing=True)
            )
        }
        plan = latest.get("price")
        if durable_rule is not None and plan is None:
            continue
        if "disclosure" in latest:
            from nexus.monitoring.batches import scan_stock_batch

            batch = await scan_stock_batch(
                session, account_id=account_id, instrument_id=instrument_id, now=now
            )
            counts["checks"] += batch["checks"]
            counts["true"] += batch["true"]
            counts["false"] += batch["false"]
            counts["unknown"] += batch["unknown"]
            counts["new_triggers"] = counts.get("new_triggers", 0) + batch["new_triggers"]
            counts["notifications"] = counts.get("notifications", 0) + batch["notifications"]
            counts["batches"] = counts.get("batches", 0) + 1
            continue
        assert plan is not None  # Plans are append-only.
        if now >= plan.valid_until:
            counts["expired"] += 1
            continue
        if now < plan.effective_at:
            counts["not_effective"] += 1
            continue
        from nexus.monitoring.reconciliation import plan_covered

        if not await plan_covered(session, plan=plan, now=now):
            counts["coverage_gap"] += 1
            continue
        observation = await read_latest_price(session, instrument_id=plan.instrument_id, now=now)
        check = await record_check(
            session,
            plan_id=plan.id,
            scheduled_at=scheduled,
            checked_at=now,
            observation=observation,
        )
        counts["checks"] += 1
        counts[check.result] += 1
    return {**result, **counts}
