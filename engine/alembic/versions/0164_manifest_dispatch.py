"""Allow the verified independent API manifest to own its concurrency."""

from alembic import op
from sqlalchemy import text

revision = "0164_manifest_dispatch"
down_revision = "0163_amount_review"
branch_labels = None
depends_on = None

# Both checks still run under the existing scope locks. Other routes and
# immutable legacy receipts retain their own ceilings.
_REWRITES = (
    (
        "routine_budget_scope_guard()",
        "OR cardinality(b.candidate_instrument_ids)<>3",
        "OR (NEW.maximum=0 AND cardinality(b.candidate_instrument_ids)<>3)",
    ),
    (
        "research_stage_authorize_guard()",
        "research_stage_inflight(member.scope_id)>=2 THEN\n        RAISE EXCEPTION 'two flight limit'",
        """research_stage_inflight(member.scope_id)>=coalesce((
        SELECT CASE WHEN r.research_profile->'execution_policy' = jsonb_build_object(
             'version','research_manifest_v2', 'max_in_flight','member_count',
             'dispatch_order','manifest_order','first_failure','stop_at_stage_boundary')
           AND r.mode='research_and_monitor' AND r.contract_version=3
           AND r.research_profile->>'runtime_mode'='responses'
           AND x.run_id IS NOT NULL THEN m.member_count ELSE 0 END
        FROM public.research_stage_scope s
        JOIN public.manual_paper_requests r ON r.id=s.request_id
        LEFT JOIN public.research_request_manifests m ON m.request_id=r.id
        LEFT JOIN public.research_request_members x ON x.manifest_id=m.id
             AND x.run_id=NEW.run_id AND x.job_id=NEW.job_id
        WHERE s.id=member.scope_id
          AND r.research_profile->'execution_policy'->>'version'='research_manifest_v2'
        ),2) THEN
        RAISE EXCEPTION 'research flight limit'""",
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
            raise ValueError("UNEXPECTED_RESEARCH_GUARD")
        conn.exec_driver_sql(definition.replace(old, new))


def upgrade() -> None:
    _apply(True)


def downgrade() -> None:
    op.execute("""DO $$ BEGIN
    IF EXISTS(SELECT FROM public.manual_paper_requests WHERE
       research_profile->'execution_policy'->>'version'='research_manifest_v2')
    OR EXISTS(SELECT FROM public.routine_budget_scopes g
       JOIN public.agent_paper_candidate_batches b ON b.id=g.batch_id
       WHERE cardinality(b.candidate_instrument_ids)<>3)
    THEN RAISE EXCEPTION 'manifest dispatch already used'; END IF;
    END $$""")
    _apply(False)
