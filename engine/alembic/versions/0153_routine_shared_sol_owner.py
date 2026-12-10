"""Bind ordinary shared-budget single-stock research to the active UTC-day guard."""

from alembic import op
from sqlalchemy import text

revision = "0153_routine_shared_sol_owner"
down_revision = "0152_sec_saved_bucket_index"
branch_labels = None
depends_on = None

_V5_OWNER = """OR (r.contract_version=5 AND NOT EXISTS (
 SELECT FROM research_request_members x JOIN agent_research_runs a ON a.id=x.run_id
 JOIN agent_daily_budget_reservations b ON b.run_id=a.id
 JOIN single_sol_budget_scopes g ON g.budget_day=b.business_date"""
_ROUTINE_OWNER = _V5_OWNER.replace(
    "JOIN single_sol_budget_scopes g",
    "JOIN public.nexus_shared_v5_budget_scopes g",
)


def _lock_schema_admission() -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_catalog.pg_advisory_xact_lock("
        "pg_catalog.hashtextextended('nexus:intraday-schema-admission:v1', 0))"
    )


def _replace_v5_join(before: str, after: str) -> None:
    definition = op.get_bind().scalar(
        text("SELECT pg_get_functiondef('public.nexus_research_manifest_complete()'::regprocedure)")
    )
    if definition is None or definition.count(before) != 1:
        raise RuntimeError("ROUTINE_SHARED_SOL_PREDECESSOR_INVALID")
    op.execute(definition.replace(before, after, 1))


def upgrade() -> None:
    _lock_schema_admission()
    op.execute("""
        CREATE VIEW public.nexus_shared_v5_budget_scopes AS
        SELECT budget_day,account_id,batch_id,model_id,calendar_id,slot,daily_limit,maximum
          FROM public.single_sol_budget_scopes
        UNION ALL
        SELECT budget_day,account_id,batch_id,model_id,calendar_id,slot,daily_limit,maximum
          FROM (
            SELECT DISTINCT ON (budget_day) g.*
              FROM public.routine_budget_scopes g
             ORDER BY budget_day,sequence DESC
          ) current_scope
         WHERE day_is_session
    """)
    _replace_v5_join(_V5_OWNER, _ROUTINE_OWNER)


def downgrade() -> None:
    _lock_schema_admission()
    op.execute("""
        LOCK TABLE public.manual_paper_requests, public.manual_paper_request_events,
                   public.research_request_manifests IN SHARE MODE
    """)
    op.execute("""
        DO $$ BEGIN
          IF EXISTS (
            SELECT FROM public.manual_paper_requests q
            LEFT JOIN LATERAL (
              SELECT e.status FROM public.manual_paper_request_events e
               WHERE e.request_id=q.id ORDER BY e.sequence DESC LIMIT 1
            ) latest ON true
            WHERE q.contract_version=5
              AND (latest.status IS NULL OR latest.status IN ('queued','preparing','active'))
          ) THEN RAISE EXCEPTION 'ROUTINE_SHARED_SOL_DOWNGRADE_PENDING'; END IF;
          IF EXISTS (
            SELECT FROM public.manual_paper_requests q
            JOIN public.research_request_manifests m ON m.request_id=q.id
            JOIN public.research_request_members x ON x.manifest_id=m.id
            JOIN public.agent_daily_budget_reservations b ON b.run_id=x.run_id
            WHERE q.contract_version=5 AND EXISTS (
              SELECT FROM public.routine_budget_scopes g WHERE g.budget_day=b.business_date
            )
          ) THEN RAISE EXCEPTION 'ROUTINE_SHARED_SOL_DOWNGRADE_FORBIDDEN'; END IF;
        END $$
    """)
    _replace_v5_join(_ROUTINE_OWNER, _V5_OWNER)
    op.execute("DROP VIEW public.nexus_shared_v5_budget_scopes")
