"""One manual pool can fund the failed schedule's still-unclaimed native tasks."""

from datetime import datetime, timedelta
from typing import NamedTuple
from uuid import UUID

from sqlalchemy import RowMapping, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.persistence.models.agents import AgentPortfolioSynthesisRunRecord, AgentResearchRunRecord


class Successor(NamedTuple):
    task: str
    cycle: UUID
    new_source: UUID | None
    replacing: bool


async def successor(
    session: AsyncSession,
    guard: RowMapping,
    *,
    kind: str,
    run_id: UUID,
    now: datetime,
    recorded: set[str],
) -> Successor | None:
    """Read under the day lock. Never let a synthesis initiate a transfer."""
    if guard["maximum"] <= 0 or now < guard["slot"] + timedelta(minutes=5):
        return None
    if kind == "research":
        run = await session.get(AgentResearchRunRecord, run_id)
        if (
            run is None
            or run.actor_id != "local-agent-paper-cycle"
            or run.model_config_id != guard["model_id"]
            or run.instrument_id not in guard["members"]
        ):
            return None
        task = f"research:{run.instrument_id}"
        cycle = await session.scalar(
            text("""SELECT c.id FROM agent_paper_cycles c
                JOIN manual_paper_request_events e ON e.cycle_id=c.id AND e.status='active'
                WHERE c.account_id=:account AND c.candidate_batch_id=:batch
                AND c.decision_session=:day AND c.decision_time=:decision
                AND :key='agent-paper:'||c.id::text||':'||CAST(:instrument AS text)"""),
            dict(
                account=guard["account_id"],
                batch=guard["batch_id"],
                day=guard["budget_day"],
                decision=run.decision_time,
                key=run.idempotency_key,
                instrument=str(run.instrument_id),
            ),
        )
        if cycle is None:
            return None
    elif kind == "synthesis":
        synth = await session.get(AgentPortfolioSynthesisRunRecord, run_id)
        if (
            synth is None
            or synth.model_config_id != guard["model_id"]
            or synth.candidate_batch_id != guard["batch_id"]
            or synth.idempotency_key != f"portfolio-synthesis:{synth.cycle_id}"
            or synth.frozen_input.get("calendar_authority_id") != str(guard["calendar_id"])
        ):
            return None
        task, cycle = "synthesis", synth.cycle_id
    else:
        return None
    replacing = task in recorded
    if replacing and (
        kind != "research"
        or await session.scalar(
            text(
                """SELECT 1 FROM routine_budget_replacements WHERE budget_day=:day AND task=:task"""
            ),
            dict(day=guard["budget_day"], task=task),
        )
    ):
        return None
    binding = (
        await session.execute(
            text("""SELECT scope_id,cycle_id FROM routine_budget_successions
                    WHERE budget_day=:day"""),
            {"day": guard["budget_day"]},
        )
    ).one_or_none()
    if binding is not None:
        return (
            Successor(task, cycle, None, replacing)
            if tuple(binding) == (guard["id"], cycle)
            else None
        )
    if kind != "research" or recorded - {"increment"} not in (
        set(),
        {f"research:{i}" for i in guard["members"]},
    ):
        return None
    source = await session.scalar(
        text("SELECT public.routine_budget_successor_source(:scope,:cycle,false)"),
        dict(scope=guard["id"], cycle=cycle),
    )
    if source is None:
        return None
    if replacing:
        from nexus.paper.manual_request import _require_cycle_jobs_settled

        original = await session.scalar(
            text("""SELECT id FROM agent_paper_cycles
                    WHERE account_id=:account AND decision_slot_at=:slot"""),
            dict(account=guard["account_id"], slot=guard["slot"]),
        )
        if original is None:
            return None
        try:
            await _require_cycle_jobs_settled(session, cycle_id=original, now=now, read_only=True)
        except ValueError:
            return None
    return Successor(task, cycle, source, replacing)


async def bind_successor(session: AsyncSession, guard: RowMapping, match: Successor) -> None:
    """Inside the pool savepoint, only after accounting and the day recheck."""
    await session.execute(
        text("""INSERT INTO routine_budget_successions(
                budget_day,scope_id,source_claim_id,cycle_id,manual_claim_id)
            SELECT :day,:scope,s.id,a.cycle_id,t.id
            FROM idempotency_records s JOIN idempotency_records t ON t.actor_id=s.actor_id
            JOIN manual_paper_request_events a ON a.request_id::text=t.idempotency_key
            WHERE s.id=:source AND a.cycle_id=:cycle AND a.status='active'
              AND t.route='agent-paper-explicit-manual-v1'
            FOR UPDATE OF s,t"""),
        dict(
            day=guard["budget_day"], scope=guard["id"], source=match.new_source, cycle=match.cycle
        ),
    )
