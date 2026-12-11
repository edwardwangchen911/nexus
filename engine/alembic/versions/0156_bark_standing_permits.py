"""Separate standing SEC subscriptions from immutable notice delivery deadlines."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy import text

revision = "0156_bark_standing_permits"
down_revision = "0155_sec_manual_unknown_hold"
branch_labels = None
depends_on = None


def _rewrite(forward: bool) -> None:
    db = op.get_bind()
    for name, old in (
        ("bark_sec_binding_guard", "NEW.created_at < permit.expires_at"),
        ("bark_sec_observation_enable_guard", "NEW.effective_at<permit.expires_at"),
        ("bark_sec_observation_notice_guard", "NEW.created_at<permit.expires_at"),
    ):
        new = f"(permit.expires_at IS NULL OR {old})"
        before, after = (old, new) if forward else (new, old)
        definition = db.scalar(
            text("SELECT pg_get_functiondef(to_regprocedure(:name))"),
            {"name": f"public.{name}()"},
        )
        if not isinstance(definition, str) or definition.count(before) != 1:
            raise RuntimeError("BARK_STANDING_PREDECESSOR_INVALID")
        db.exec_driver_sql(definition.replace(before, after, 1))


def _fence() -> None:
    op.execute("SET LOCAL lock_timeout='4s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    op.execute("SELECT pg_advisory_xact_lock(hashtextextended('agent-paper-bark-send',0))")


def upgrade() -> None:
    _fence()
    op.add_column(
        "bark_sec_notice_permits",
        sa.Column("until_revoked", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.alter_column("bark_sec_notice_permits", "expires_at", nullable=True)
    op.create_check_constraint(
        "validity_mode",
        "bark_sec_notice_permits",
        "(until_revoked AND expires_at IS NULL) OR (NOT until_revoked AND expires_at IS NOT NULL)",
    )
    op.add_column("bark_sec_notice_bindings", sa.Column("calendar_authority_id", sa.Uuid()))
    op.create_foreign_key(
        "fk_bark_sec_binding_calendar",
        "bark_sec_notice_bindings",
        "exchange_calendar_authorities",
        ["calendar_authority_id"],
        ["id"],
    )
    op.add_column(
        "bark_sec_notice_bindings",
        sa.Column("delivery_expires_at", sa.DateTime(timezone=True)),
    )
    # Existing bindings remain byte-for-byte historical facts. Only new inserts
    # must carry a finite deadline, independently of subscription lifetime.
    op.execute("""CREATE FUNCTION public.bark_sec_delivery_deadline_guard() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$ BEGIN
     IF NOT EXISTS (
      SELECT FROM public.sec_discovery_events event
      JOIN public.bark_sec_notice_permits permit ON permit.id=NEW.permit_id
      JOIN public.exchange_calendar_authorities authority
        ON authority.id=NEW.calendar_authority_id
      JOIN public.exchange_calendar_sessions cal
        ON cal.calendar_authority_id=authority.id
       AND cal.session=(event.first_seen_at AT TIME ZONE 'America/New_York')::date
      WHERE event.id=NEW.discovery_id
        AND authority.exchange='XNYS' AND authority.completeness_status='complete'
        AND authority.id=(
          SELECT chosen.id FROM public.exchange_calendar_authorities chosen
          WHERE chosen.exchange='XNYS' AND chosen.completeness_status='complete'
            AND (event.first_seen_at AT TIME ZONE 'America/New_York')::date
                BETWEEN chosen.range_start AND chosen.range_end
            AND chosen.published_at<=event.first_seen_at
            AND chosen.created_at<=event.first_seen_at
          ORDER BY chosen.published_at DESC,chosen.id DESC LIMIT 1
        )
        AND cal.session BETWEEN authority.range_start AND authority.range_end
        AND authority.published_at<=event.first_seen_at
        AND authority.created_at<=event.first_seen_at AND cal.created_at<=event.first_seen_at
        AND cal.market_open_at<=event.first_seen_at AND event.first_seen_at<cal.market_close_at
        AND event.first_seen_at<NEW.delivery_expires_at
        AND NEW.delivery_expires_at=LEAST(permit.expires_at,cal.market_close_at)
     ) THEN RAISE EXCEPTION 'BARK_SEC_DELIVERY_DEADLINE_INVALID' USING ERRCODE='23514'; END IF;
     RETURN NEW;
    END $$""")
    op.execute("""CREATE TRIGGER bark_sec_delivery_deadline_guard BEFORE INSERT
        ON public.bark_sec_notice_bindings FOR EACH ROW
        EXECUTE FUNCTION public.bark_sec_delivery_deadline_guard()""")
    _rewrite(True)


def downgrade() -> None:
    _fence()
    op.execute("""LOCK TABLE public.bark_sec_notice_permits,public.bark_sec_notice_bindings
        IN ACCESS EXCLUSIVE MODE NOWAIT""")
    op.execute("""DO $$ BEGIN
     IF EXISTS(SELECT FROM public.bark_sec_notice_permits WHERE expires_at IS NULL)
       OR EXISTS(SELECT FROM public.bark_sec_notice_bindings WHERE delivery_expires_at IS NOT NULL)
     THEN RAISE EXCEPTION 'BARK_STANDING_COMPATIBLE_READER_REQUIRED'; END IF;
    END $$""")
    _rewrite(False)
    op.execute("DROP TRIGGER bark_sec_delivery_deadline_guard ON public.bark_sec_notice_bindings")
    op.execute("DROP FUNCTION public.bark_sec_delivery_deadline_guard()")
    op.drop_column("bark_sec_notice_bindings", "delivery_expires_at")
    op.drop_constraint(
        "fk_bark_sec_binding_calendar", "bark_sec_notice_bindings", type_="foreignkey"
    )
    op.drop_column("bark_sec_notice_bindings", "calendar_authority_id")
    op.alter_column("bark_sec_notice_permits", "expires_at", nullable=False)
    op.drop_constraint("validity_mode", "bark_sec_notice_permits", type_="check")
    op.drop_column("bark_sec_notice_permits", "until_revoked")
