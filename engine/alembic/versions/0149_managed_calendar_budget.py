"""Keep former budget writers outside the managed startup calendar contract."""

from alembic import op

revision = "0149_managed_calendar_budget"
down_revision = "0148_sec_object_probe_hold"
branch_labels = None
depends_on = None


def _fence_schema_admission() -> None:
    # Normal writers take the shared form before checking their exact head. Keep
    # the exclusive lock until Alembic publishes the version in this transaction.
    op.execute("""
        DO $$
        DECLARE previous_timeout text := current_setting('lock_timeout');
        BEGIN
            IF previous_timeout = '0' OR previous_timeout::interval > interval '5 seconds' THEN
                PERFORM set_config('lock_timeout', '5s', true);
            END IF;
            PERFORM pg_advisory_xact_lock(
                hashtextextended('nexus:intraday-schema-admission:v1', 0)
            );
            PERFORM set_config('lock_timeout', previous_timeout, true);
        END $$;
    """)


def upgrade() -> None:
    _fence_schema_admission()


def downgrade() -> None:
    _fence_schema_admission()
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM public.audit_events
                WHERE action = 'research.routine_budget.managed_calendar'
                   OR schema_version = 'routine_managed_calendar_v1'
            ) THEN
                RAISE EXCEPTION 'ROUTINE_BUDGET_MANAGED_CALENDAR_DOWNGRADE_BLOCKED';
            END IF;
        END $$;
    """)
