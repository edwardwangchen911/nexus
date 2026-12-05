"""Record prospective SEC-only notification permits and their revocations."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy import text

revision = "0145_bark_sec_permits"
down_revision = "0144_sec_probe_hold"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "bark_sec_notice_permits",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("rule_id", sa.Uuid(), sa.ForeignKey("sec_monitor_rules.id"), nullable=False),
        sa.Column("recipient_digest", sa.String(64), nullable=False),
        sa.Column("consumer_digest", sa.String(64), nullable=False),
        sa.Column("hold_digest", sa.String(64), nullable=False),
        sa.Column("issuing_xid", sa.String(20), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("created_at < expires_at", name="expiry"),
        sa.CheckConstraint("recipient_digest ~ '^[0-9a-f]{64}$'", name="recipient_digest"),
        sa.CheckConstraint("consumer_digest ~ '^[0-9a-f]{64}$'", name="consumer_digest"),
        sa.CheckConstraint("hold_digest ~ '^[0-9a-f]{64}$'", name="hold_digest"),
        sa.CheckConstraint("issuing_xid ~ '^[1-9][0-9]{0,19}$'", name="issuing_xid"),
    )
    op.create_index("ix_bark_sec_notice_permits_rule_id", "bark_sec_notice_permits", ["rule_id"])
    op.execute("""CREATE FUNCTION public.bark_sec_permit_origin() RETURNS trigger
    LANGUAGE plpgsql AS $$ BEGIN
     NEW.issuing_xid := pg_catalog.pg_current_xact_id()::text;
     RETURN NEW;
    END $$""")
    op.execute("""CREATE TRIGGER bark_sec_permit_origin BEFORE INSERT
        ON public.bark_sec_notice_permits FOR EACH ROW
        EXECUTE FUNCTION public.bark_sec_permit_origin()""")
    op.create_table(
        "bark_sec_notice_revocations",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "permit_id",
            sa.Uuid(),
            sa.ForeignKey("bark_sec_notice_permits.id"),
            nullable=False,
            unique=True,
        ),
    )
    op.create_table(
        "bark_sec_notice_bindings",
        sa.Column("outbox_id", sa.Uuid(), sa.ForeignKey("outbox_events.id"), primary_key=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "discovery_id",
            sa.Uuid(),
            sa.ForeignKey("sec_discovery_events.id"),
            nullable=False,
            unique=True,
        ),
        sa.Column(
            "permit_id",
            sa.Uuid(),
            sa.ForeignKey("bark_sec_notice_permits.id"),
            nullable=False,
        ),
    )
    op.create_index(
        "ix_bark_sec_notice_bindings_permit_id", "bark_sec_notice_bindings", ["permit_id"]
    )
    op.execute("""CREATE TRIGGER bark_sec_permit_immutable BEFORE UPDATE OR DELETE
        ON public.bark_sec_notice_permits FOR EACH ROW
        EXECUTE FUNCTION public.nexus_monitor_immutable()""")
    op.execute("""CREATE TRIGGER bark_sec_revocation_immutable BEFORE UPDATE OR DELETE
        ON public.bark_sec_notice_revocations FOR EACH ROW
        EXECUTE FUNCTION public.nexus_monitor_immutable()""")
    op.execute("""CREATE TRIGGER bark_sec_binding_immutable BEFORE UPDATE OR DELETE
        ON public.bark_sec_notice_bindings FOR EACH ROW
        EXECUTE FUNCTION public.nexus_monitor_immutable()""")
    op.execute("""CREATE FUNCTION public.bark_sec_binding_guard() RETURNS trigger
    LANGUAGE plpgsql AS $$ BEGIN
     IF NOT EXISTS (
      SELECT FROM public.sec_discovery_events AS event
      JOIN public.sec_notification_claims AS claim
        ON (claim.account_id, claim.instrument_id, claim.event_key)
           = (event.account_id, event.instrument_id, event.event_key)
      JOIN public.outbox_events AS queued ON queued.id = claim.outbox_id
      JOIN public.bark_sec_notice_permits AS permit
        ON permit.id = NEW.permit_id AND permit.rule_id = event.rule_id
      WHERE event.id = NEW.discovery_id AND queued.id = NEW.outbox_id
        AND event.xmin = pg_current_xact_id_if_assigned()::xid
        AND queued.xmin = event.xmin AND claim.xmin = event.xmin
        AND permit.issuing_xid IS DISTINCT FROM pg_catalog.pg_current_xact_id_if_assigned()::text
        AND NOT EXISTS (SELECT FROM public.bark_sec_notice_revocations AS stopped
                        WHERE stopped.permit_id = permit.id)
        AND event.observation_receipt_id IS NULL AND claim.legacy_trigger_id IS NULL
        AND queued.aggregate_id = event.id
        AND queued.event_type = 'research.sec.discovered'
        AND queued.schema_version = 'durable_sec_notice_v1'
        AND queued.attempt_count = 0 AND queued.max_attempts = 1
        AND (event.entry->>'accepted_at')::timestamptz > permit.created_at
        AND (event.entry->>'accepted_at')::timestamptz <= event.first_seen_at
        AND event.first_seen_at = event.created_at AND event.first_seen_at = queued.created_at
        AND event.first_seen_at <= NEW.created_at AND NEW.created_at < permit.expires_at
     ) THEN RAISE EXCEPTION 'BARK_SEC_NOTICE_BINDING_INVALID' USING ERRCODE='23514'; END IF;
     RETURN NEW;
    END $$""")
    op.execute("""CREATE TRIGGER bark_sec_binding_guard BEFORE INSERT
        ON public.bark_sec_notice_bindings FOR EACH ROW
        EXECUTE FUNCTION public.bark_sec_binding_guard()""")


def downgrade() -> None:
    connection = op.get_bind()
    op.execute("""LOCK TABLE public.bark_sec_notice_bindings, public.bark_sec_notice_revocations,
        public.bark_sec_notice_permits
        IN ACCESS EXCLUSIVE MODE NOWAIT""")
    if connection.scalar(text("SELECT EXISTS (SELECT FROM public.bark_sec_notice_permits)")):
        raise RuntimeError("BARK_SEC_PERMIT_COMPATIBLE_READER_ROLLBACK_REQUIRED")
    op.drop_table("bark_sec_notice_bindings")
    op.execute("DROP FUNCTION public.bark_sec_binding_guard()")
    op.drop_table("bark_sec_notice_revocations")
    op.drop_table("bark_sec_notice_permits")
    op.execute("DROP FUNCTION public.bark_sec_permit_origin()")
