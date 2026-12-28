"""Bind subscription Astra only to its original formal cycle, preserving old guards."""

from alembic import op
from sqlalchemy import text

revision = "0161_sdk_astra_output"
down_revision = "0160_pricing_cached_context"
branch_labels = None
depends_on = None

_OLD = """OR NOT (
               public.nexus_sol_formal_output_binding_valid(
                 NEW.strategy_decision_id, NEW.agent_research_output_id) OR
               run_version_ref IN ("""
_NEW = """OR NOT (
               public.nexus_sol_formal_output_binding_valid(
                 NEW.strategy_decision_id, NEW.agent_research_output_id) OR
               public.nexus_sdk_astra_output_valid(
                 NEW.strategy_decision_id, NEW.agent_research_output_id) OR
               run_version_ref IN ("""


def _replace(before: str, after: str) -> None:
    db = op.get_bind()
    definition = db.scalar(
        text("SELECT pg_get_functiondef('public.nexus_agent_output_binding_valid()'::regprocedure)")
    )
    if not isinstance(definition, str) or definition.count(before) != 1 or after in definition:
        raise RuntimeError("SDK_ASTRA_OUTPUT_PREDECESSOR_INVALID")
    db.exec_driver_sql(definition.replace(before, after))


def _fence() -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )


def upgrade() -> None:
    _fence()
    op.execute("""
    CREATE FUNCTION public.nexus_sdk_astra_profile_valid(m public.agent_model_configs)
    RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,public AS $$
      SELECT COALESCE(
          m.model_id='gpt-6.3-astra' AND m.version='codex-sdk-chatgpt-v11-bounded-stage-budget'
          AND m.config_hash='dbf4d7a446568ea052c63c85c36ad89c678da71b244097da130a0b0f9e29867e'
          AND m.platform_profile IS NULL
          AND m.max_input_tokens=816000 AND m.max_output_tokens=8192 AND m.max_tool_calls=0
          AND m.input_usd_per_million=0 AND m.output_usd_per_million=0
          AND m.pricing_available_at='2026-09-02T00:00:00Z'::timestamptz
          AND m.pricing_expires_at='2027-09-02T00:00:00Z'::timestamptz,
          false)
    $$
    """)
    op.execute("""
    CREATE FUNCTION public.nexus_sdk_astra_output_valid(decision_id uuid, output_id uuid)
    RETURNS boolean LANGUAGE sql STABLE SET search_path=pg_catalog,public AS $$
      SELECT EXISTS (
        SELECT 1 FROM public.strategy_decisions d
        JOIN public.agent_paper_cycles c ON c.id=d.agent_paper_cycle_id
        JOIN public.agent_paper_cycle_events e ON e.cycle_id=c.id AND e.sequence=1
        JOIN public.agent_research_outputs o ON o.id=output_id
        JOIN public.agent_research_runs r ON r.id=o.run_id
        JOIN public.agent_model_configs m ON m.id=r.model_config_id
        JOIN public.research_stage_route route ON route.run_id=r.id
        JOIN public.jobs j ON j.id=route.job_id
        WHERE d.id=decision_id AND d.decision_origin='agent_research'
          AND c.candidate_batch_id IS NOT NULL AND c.execution_locked=true
          AND e.result_code='CYCLE_PREPARED'
          AND e.fact_ids->'formal_stage_capacity'='true'::jsonb
          AND e.fact_ids->>'formal_model_config_id'=m.id::text
          AND e.fact_ids->>'formal_model_hash'=m.config_hash
          AND r.actor_id='local-agent-paper-cycle'
          AND r.idempotency_key='agent-paper:'||c.id::text||':'||r.instrument_id::text
          AND r.status='completed' AND r.retry_count=0 AND o.status='completed'
          AND r.decision_time=c.decision_time AND r.reserved_cost_usd=0
          AND r.pricing_version=m.version AND r.model_hash=m.config_hash
          AND public.nexus_sdk_astra_profile_valid(m)
          AND m.created_at<=c.decision_time AND m.pricing_available_at<=c.decision_time
          AND c.decision_time<m.pricing_expires_at
          AND route.kind='formal' AND route.scope_id=c.id
          AND route.version='research-stages-v1' AND route.platform_binding IS NULL
          AND j.job_type='agent.paper.research' AND j.payload->>'run_id'=r.id::text
      )
    $$
    """)
    _replace(_OLD, _NEW)


def downgrade() -> None:
    _fence()
    # Unused registrations remain immutable. Once a run exists, keep its reader.
    op.execute("""
      LOCK TABLE public.agent_research_runs, public.agent_portfolio_synthesis_runs,
        public.strategy_decision_agent_outputs IN SHARE ROW EXCLUSIVE MODE NOWAIT
    """)
    op.execute("""
      DO $$ BEGIN
        IF EXISTS (
          SELECT 1 FROM public.agent_model_configs m
          WHERE public.nexus_sdk_astra_profile_valid(m)
          AND (EXISTS (SELECT FROM public.agent_research_runs r WHERE r.model_config_id=m.id)
            OR EXISTS (SELECT FROM public.agent_portfolio_synthesis_runs s WHERE s.model_config_id=m.id))
        ) THEN RAISE EXCEPTION 'SDK_ASTRA_DOWNGRADE_FORBIDDEN'; END IF;
      END $$
    """)
    _replace(_NEW, _OLD)
    op.execute("DROP FUNCTION public.nexus_sdk_astra_output_valid(uuid,uuid)")
    op.execute("DROP FUNCTION public.nexus_sdk_astra_profile_valid(public.agent_model_configs)")
