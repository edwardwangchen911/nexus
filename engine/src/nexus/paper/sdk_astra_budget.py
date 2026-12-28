"""Subscription eligibility is separate from the shared USD limit and price authority."""

import re
from datetime import datetime
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.astra_sdk_profile import sdk_astra_selected
from nexus.agents.budget import BudgetExhausted
from nexus.audit.service import append_audit_event
from nexus.paper.native_budget import ASTRA_LIMIT
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.settings import EngineSettings


def _read_subscription(settings: EngineSettings, now: datetime) -> str:
    from nexus.agents.astra_sdk_runtime import require_included_subscription

    return require_included_subscription(settings, now)


def subscription_proof(
    settings: EngineSettings, model: AgentModelConfigRecord, *, now: datetime
) -> str:
    """Check the current local attestation. This function must never perform provider I/O."""
    if (
        not sdk_astra_selected(settings, model)
        or settings.agent_daily_budget_usd != ASTRA_LIMIT
        or settings.openai_api_key is not None
        or model.worst_case_cost_usd != 0
        or not model.pricing_available_at <= now < model.pricing_expires_at
    ):
        raise BudgetExhausted("ROUTINE_BUDGET_SCOPE_INVALID")
    try:
        digest = _read_subscription(settings, now)
    except (ImportError, ValueError):
        raise BudgetExhausted("ASTRA_SUBSCRIPTION_UNCONFIRMED") from None
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise BudgetExhausted("ASTRA_SUBSCRIPTION_UNCONFIRMED")
    return digest


async def record_subscription_scope(
    session: AsyncSession, *, at: datetime, scope_id: UUID, proof: str
) -> None:
    """Record only the fingerprint of the first eligible reservation's attestation."""
    await append_audit_event(
        session,
        actor_id="research-monitor",
        action="research.routine_budget.sdk_subscription",
        schema_version="sdk_astra_subscription_v1",
        occurred_at=at,
        payload={"scope_id": str(scope_id), "proof_sha256": proof},
    )


async def closed_sdk_settlements(
    session: AsyncSession, run_ids: set[UUID], *, now: datetime
) -> set[UUID]:
    """A zero charge alone cannot establish usage, termination or successful cleanup."""
    if not run_ids:
        return set()
    return set(
        await session.scalars(
            text("""
            SELECT r.id FROM agent_research_runs r
            JOIN agent_model_configs m ON m.id=r.model_config_id
            JOIN agent_daily_budget_reservations b ON b.run_id=r.id
            JOIN research_stage_terminal t ON t.run_id=r.id AND t.known AND t.closed_at<=:now
            JOIN research_stage_route rt ON rt.run_id=r.id AND rt.platform_binding IS NULL
            JOIN jobs j ON j.id=rt.job_id AND j.payload->>'run_id'=r.id::text
            WHERE r.id=ANY(CAST(:ids AS uuid[])) AND r.status IN ('completed','abstained','failed')
              AND public.nexus_sdk_astra_profile_valid(m) IS TRUE
              AND r.input_tokens IS NOT NULL AND r.output_tokens IS NOT NULL
              AND j.status IN ('succeeded','failed','dead_letter') AND j.finished_at<=:now
              AND j.attempt_count=j.max_attempts AND b.state='settled'
              AND b.settled_usd=0 AND r.settled_cost_usd=0 AND NOT EXISTS (
                SELECT FROM research_stage_authorization a WHERE a.run_id=r.id AND NOT EXISTS (
                  SELECT FROM research_stage_cleanup c WHERE c.run_id=a.run_id AND c.stage=a.stage
                    AND c.confirmed AND c.observed_at<=:now))
            UNION ALL SELECT s.id FROM agent_portfolio_synthesis_runs s
            JOIN agent_model_configs m ON m.id=s.model_config_id
            JOIN agent_portfolio_synthesis_budget_reservations b ON b.run_id=s.id
            JOIN agent_portfolio_synthesis_outputs o ON o.run_id=s.id AND o.status='completed'
            JOIN jobs j ON j.job_type='agent.portfolio_synthesis'
                AND j.payload->>'run_id'=s.id::text
            WHERE s.id=ANY(CAST(:ids AS uuid[])) AND s.status='completed'
              AND public.nexus_sdk_astra_profile_valid(m) IS TRUE
              AND s.input_tokens IS NOT NULL AND s.output_tokens IS NOT NULL
              AND j.status='succeeded' AND j.finished_at<=:now AND j.attempt_count=j.max_attempts
              AND j.input_hash=s.input_hash AND b.state='settled'
              AND b.settled_usd=0 AND s.settled_cost_usd=0
            """),
            {"ids": list(run_ids), "now": now},
        )
    )
