"""Limit send-time audit reads to possible independent acceptance records."""

from alembic import op

revision = "0167_send_audit"
down_revision = "0166_research_size"
branch_labels = None
depends_on = None


def _lock_schema_admission() -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_catalog.pg_advisory_xact_lock("
        "pg_catalog.hashtextextended('nexus:intraday-schema-admission:v1', 0))"
    )


def upgrade() -> None:
    _lock_schema_admission()
    # Conservative superset of both readers. Never parse unrelated JSON on insert.
    op.execute("""
        CREATE INDEX ix_independent_send_audit ON public.audit_events (id)
        WHERE action = 'paper.independent_unknown.accepted'
           OR actor_id = 'local-user:independent-unknown-acceptance'
           OR schema_version IN ('independent_unknown_accept_v1', 'single_sol_unknown_accept_v1',
                                 'budgeted_sol_unknown_accept_v1', 'independent_zero_stage_accept_v1')
           OR strpos(canonical_event, 'budgeted_sol_unknown_accept_v1') > 0
           OR strpos(canonical_event, chr(92) || 'u') > 0
    """)


def downgrade() -> None:
    _lock_schema_admission()
    op.execute("DROP INDEX public.ix_independent_send_audit")
