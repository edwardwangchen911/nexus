"""Admit already verified full-submission archives to the typed daily context."""

from alembic import op
from sqlalchemy import text

revision = "0154_sec_daily_filing_transport"
down_revision = "0153_routine_shared_sol_owner"
branch_labels = None
depends_on = None

_LEGACY = "cs.schema_version='sec_monitor_filing_v1'"
_SUPPORTED = """(
      cs.schema_version='sec_monitor_filing_v1'
      OR (cs.schema_version='sec_monitor_filing_v2'
          AND cs.payload->>'schema_version'=cs.schema_version
          AND cs.payload->'originals' ? ((cs.payload#>>'{entry,accession_number}') || '.txt'))
    )"""


def _replace(before: str, after: str) -> None:
    definition = op.get_bind().scalar(
        text(
            "SELECT pg_get_functiondef('public.nexus_validate_daily_monitor_v2(uuid)'::regprocedure)"
        )
    )
    if not isinstance(definition, str) or definition.count(before) != 1:
        raise RuntimeError("SEC_DAILY_FILING_TRANSPORT_PREDECESSOR_INVALID")
    op.execute(definition.replace(before, after, 1))


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    _replace(_LEGACY, _SUPPORTED)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute("LOCK TABLE public.data_snapshots IN SHARE MODE")
    op.execute("""
        DO $$ BEGIN
          IF EXISTS (
            SELECT FROM public.data_snapshots s
            WHERE s.source='nexus_agent_paper'
              AND jsonb_path_exists(s.payload,
                '$.agent_paper_context.pending_monitoring_v2.materials[*].payload.contents[*].archive.schema_version ? (@ == "sec_monitor_filing_v2")')
          ) THEN
            RAISE EXCEPTION 'SEC_DAILY_FILING_TRANSPORT_COMPATIBLE_ROLLBACK_REQUIRED'
              USING ERRCODE='23514';
          END IF;
        END $$
    """)
    _replace(_SUPPORTED, _LEGACY)
