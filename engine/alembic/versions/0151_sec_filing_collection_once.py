"""Preserve the original outbound SEC filing claim and its terminal record."""

from alembic import op
from sqlalchemy import text

revision = "0151_sec_filing_collection_once"
down_revision = "0150_sec_synthesis_timeout_hold"
branch_labels = None
depends_on = None

_ROUTES = """('research-monitor-sec-filing-collection', 'research-monitor-sec-filing-result',
               'research-monitor-sec-filing-auto-policy', 'research-monitor-sec-filing-auto-stop')"""


def _lock_schema_admission() -> None:
    # Hold through Alembic's version write so old-head writers must recheck.
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_catalog.pg_advisory_xact_lock("
        "pg_catalog.hashtextextended('nexus:intraday-schema-admission:v1', 0))"
    )


def upgrade() -> None:
    _lock_schema_admission()
    op.execute(f"""
        CREATE FUNCTION public.nexus_protect_sec_filing_collection()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF OLD.route IN {_ROUTES} THEN
            RAISE EXCEPTION 'SEC_FILING_COLLECTION_IMMUTABLE' USING ERRCODE = '23514';
          END IF;
          IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
          IF NEW.route IN {_ROUTES} THEN
            RAISE EXCEPTION 'SEC_FILING_COLLECTION_IMMUTABLE' USING ERRCODE = '23514';
          END IF;
          RETURN NEW;
        END;
        $$
    """)
    op.execute("""
        CREATE TRIGGER nexus_protect_sec_filing_collection
        BEFORE UPDATE OR DELETE ON public.idempotency_records
        FOR EACH ROW EXECUTE FUNCTION public.nexus_protect_sec_filing_collection()
    """)


def downgrade() -> None:
    _lock_schema_admission()
    if op.get_bind().scalar(text("SHOW transaction_isolation")) != "read committed":
        raise RuntimeError("SEC_FILING_COLLECTION_DOWNGRADE_REFUSED")
    if op.get_bind().scalar(
        text(f"""
        SELECT EXISTS (
            SELECT FROM public.idempotency_records WHERE route IN {_ROUTES}
        )
    """)
    ):
        raise RuntimeError("SEC_FILING_COLLECTION_DOWNGRADE_REFUSED")
    op.execute("DROP TRIGGER nexus_protect_sec_filing_collection ON public.idempotency_records")
    op.execute("DROP FUNCTION public.nexus_protect_sec_filing_collection()")
