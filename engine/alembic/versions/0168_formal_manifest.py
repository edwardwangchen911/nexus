"""Use the prepared native formal cycle's own roster for first-stage capacity."""

from alembic import op
from sqlalchemy import text

revision = "0168_formal_manifest"
down_revision = "0167_send_audit"
branch_labels = None
depends_on = None

# Extend only the capacity expression under the existing stage scope lock.
# No policy means the original limit. A marked but inconsistent pool has zero slots.
_LEGACY = "),2) THEN\n        RAISE EXCEPTION 'research flight limit'"
_FORMAL = (
    """),(
        SELECT CASE WHEN e.sequence=2 AND e.from_status='prepared'
          AND e.to_status='researching' AND e.result_code='RESEARCH_JOBS_PREPARED'
          AND e.fact_ids->'execution_policy'=jsonb_build_object(
             'version','research_manifest_v2','max_in_flight','member_count',
             'dispatch_order','manifest_order','first_failure','stop_at_stage_boundary')
          AND c.execution_locked AND cardinality(b.candidate_instrument_ids) BETWEEN 1 AND 5
          AND (SELECT array_agg(r.instrument_id ORDER BY r.instrument_id)=b.candidate_instrument_ids
             AND jsonb_agg(r.id ORDER BY r.instrument_id)=e.fact_ids->'research_run_ids'
             AND bool_and(t.kind='formal' AND t.platform_binding IS NOT NULL
               AND t.platform_binding->>'transport' IS NOT DISTINCT FROM 'platform_responses'
               AND r.actor_id='local-agent-paper-cycle' AND r.decision_time=c.decision_time
               AND r.idempotency_key='agent-paper:'||c.id||':'||r.instrument_id)
             AND bool_or(t.run_id=NEW.run_id AND t.job_id=NEW.job_id)
             FROM public.research_stage_route t
             JOIN public.agent_research_runs r ON r.id=t.run_id WHERE t.scope_id=c.id)
          THEN cardinality(b.candidate_instrument_ids) ELSE 0 END
        FROM public.research_stage_scope s
        JOIN public.agent_paper_cycles c ON c.id=s.cycle_id
        JOIN public.agent_paper_cycle_events e ON e.cycle_id=c.id
        LEFT JOIN public.agent_paper_candidate_batches b ON b.id=c.candidate_batch_id
          AND b.account_id=c.account_id AND b.universe_snapshot_id=c.universe_snapshot_id
        WHERE s.id=member.scope_id AND e.fact_ids ? 'execution_policy'
        """
    + _LEGACY
)


def _apply(forward: bool) -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    conn = op.get_bind()
    if not forward:
        op.execute("LOCK TABLE public.agent_paper_cycle_events IN SHARE MODE")
        if conn.scalar(
            text("""
            SELECT EXISTS(SELECT FROM public.agent_paper_cycle_events e
              WHERE e.fact_ids ? 'execution_policy' AND NOT EXISTS (
                SELECT FROM public.agent_paper_cycle_events done
                WHERE done.cycle_id=e.cycle_id AND done.sequence>e.sequence
                  AND done.to_status IN ('completed','failed','unavailable')))
        """)
        ):
            raise ValueError("FORMAL_DISPATCH_STILL_ACTIVE")
    original = conn.scalar(
        text("SELECT pg_get_functiondef('public.research_stage_authorize_guard()'::regprocedure)")
    )
    old, new = (_LEGACY, _FORMAL) if forward else (_FORMAL, _LEGACY)
    if not original or original.count(old) != 1 or forward and new in original:
        raise ValueError("UNEXPECTED_RESEARCH_GUARD")
    conn.exec_driver_sql(original.replace(old, new))


def upgrade() -> None:
    _apply(True)


def downgrade() -> None:
    _apply(False)
