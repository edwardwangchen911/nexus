"""Support bounded exact bucket reads of saved SEC acquisition claims."""

from alembic import op

revision = "0152_sec_saved_bucket_index"
down_revision = "0151_sec_filing_collection_once"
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
    op.execute("""
        CREATE INDEX ix_sec_refresh_claim_bucket ON public.audit_events
        ((payload->>'rule_id'), (payload->>'scheduled_at'))
        WHERE actor_id = 'research-monitor'
          AND schema_version = 'monitor_disclosure_refresh_v1'
          AND action = 'research.monitor.disclosure_refresh_claimed'
    """)


def downgrade() -> None:
    _lock_schema_admission()
    op.execute("DROP INDEX public.ix_sec_refresh_claim_bucket")
