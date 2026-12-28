"""Bind independent Astra reserves to the original member and frozen stage limits."""

from alembic import op
from sqlalchemy import text

revision = "0165_batch_reserve"
down_revision = "0164_manifest_dispatch"
branch_labels = None
depends_on = None

_VALID = "nexus_sol_native_route_valid(research_stage_route)"
_SINGLE = """AND br.business_date::text=q.research_profile#>>'{single_sol,budget_day}'
                AND r.model_config_id=q.model_config_id
                AND r.instrument_id::text=q.research_profile#>>'{single_sol,instrument_id}'
                AND r.idempotency_key='off-session-single-sol:'||q.id::text||':'||r.instrument_id::text"""
_BATCH = """r.actor_id='local-independent-monitor-research-v1'
                AND q.contract_version=3 AND q.mode='research_and_monitor'
                AND q.research_profile->>'runtime_mode'='responses'
                AND NOT (q.research_profile ? 'budget_priority')
                AND m.model_id='gpt-6.3-astra'
                AND br.business_date=(q.requested_at AT TIME ZONE 'UTC')::date
                AND r.model_config_id=q.model_config_id AND r.model_hash=q.model_hash
                AND r.idempotency_key='independent-monitor:'||q.id::text||':'||r.instrument_id::text
                AND EXISTS (SELECT FROM public.research_request_manifests root
                  JOIN public.research_request_members x ON x.manifest_id=root.id
                  WHERE root.request_id=q.id AND root.research_as_of=r.decision_time
                    AND x.run_id=r.id AND x.job_id=v.job_id
                    AND x.data_snapshot_id=r.data_snapshot_id AND x.instrument_id=r.instrument_id)"""

# Keep legacy v1 receipts readable. Only new inserts must use the frozen amount.
_REWRITES = (
    (
        _VALID,
        "AND v.kind='independent' AND r.actor_id='local-off-session-single-sol-v1'",
        "AND v.kind='independent' AND r.actor_id IN ('local-off-session-single-sol-v1','local-independent-monitor-research-v1')",
    ),
    (
        _VALID,
        "q.id=v.scope_id AND q.contract_version=7",
        "q.id=v.scope_id AND q.contract_version IN (3,7)",
    ),
    (
        _VALID,
        _SINGLE,
        f"AND ((q.contract_version=7 AND r.actor_id='local-off-session-single-sol-v1' {_SINGLE}) OR ({_BATCH}))",
    ),
    (
        "nexus_sol_native_route_guard()",
        "AND r.actor_id='local-off-session-single-sol-v1')",
        """AND (r.actor_id='local-off-session-single-sol-v1' OR
              (r.actor_id='local-independent-monitor-research-v1' AND EXISTS (
               SELECT FROM public.agent_model_configs m WHERE m.id=r.model_config_id
                AND m.model_id='gpt-6.3-astra' AND m.platform_profile IS NOT NULL))))""",
    ),
)


def _apply(forward: bool) -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    conn = op.get_bind()
    for signature, old, new in _REWRITES:
        if not forward:
            old, new = new, old
        definition = conn.scalar(
            text("SELECT pg_get_functiondef(to_regprocedure(:signature))"),
            dict(signature="public." + signature),
        )
        if not definition or definition.count(old) != 1:
            raise ValueError("UNEXPECTED_RESERVE_GUARD")
        conn.exec_driver_sql(definition.replace(old, new))


def upgrade() -> None:
    _apply(True)


def downgrade() -> None:
    op.execute("LOCK TABLE public.research_stage_route IN SHARE ROW EXCLUSIVE MODE NOWAIT")
    op.execute("""DO $$ BEGIN
    IF EXISTS (SELECT FROM public.research_stage_route rt
       JOIN public.agent_research_runs r ON r.id=rt.run_id
       WHERE r.actor_id='local-independent-monitor-research-v1'
         AND rt.platform_binding->'version'='2'::jsonb)
    THEN RAISE EXCEPTION 'frozen batch reserves in use'; END IF;
    END $$""")
    _apply(False)
