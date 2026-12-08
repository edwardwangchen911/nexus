"""Allow explicitly enabled, forward-only Bark notices from SEC observations."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy import text

revision = "0149_sec_monitor_only_bark"
down_revision = "0148_sec_object_probe_hold"
branch_labels = None
depends_on = None

_DOWNSTREAM_OLD = " IF held THEN RAISE EXCEPTION 'SEC_OBSERVATION_DOWNSTREAM_DENIED'"
_DOWNSTREAM_NEW = (
    """ IF held AND TG_TABLE_NAME='sec_notification_claims' THEN
  SELECT NOT EXISTS(
   SELECT FROM public.bark_sec_observation_notices proof
   JOIN public.sec_discovery_events event ON event.id=proof.discovery_id
   WHERE proof.outbox_id=NEW.outbox_id AND NEW.legacy_trigger_id IS NULL
     AND proof.xmin=pg_current_xact_id()::xid
     AND (event.account_id,event.instrument_id,event.event_key)
         =(NEW.account_id,NEW.instrument_id,NEW.event_key)
  ) INTO held;
 ELSIF held AND TG_TABLE_NAME='outbox_events' THEN
  SELECT NOT EXISTS(
   SELECT FROM public.bark_sec_observation_notices proof
   WHERE (proof.discovery_id,proof.outbox_id)=(NEW.aggregate_id,NEW.id)
     AND proof.xmin=pg_current_xact_id()::xid
     AND NEW.event_type='research.sec.discovered'
     AND NEW.schema_version='durable_sec_notice_v1'
  ) INTO held;
 END IF;
"""
    + _DOWNSTREAM_OLD
)
_BINDING_OLD = "AND event.observation_receipt_id IS NULL AND claim.legacy_trigger_id IS NULL"
_BINDING_NEW = """AND (event.observation_receipt_id IS NULL OR EXISTS (
         SELECT FROM public.bark_sec_observation_notices proof
         WHERE (proof.discovery_id,proof.outbox_id,proof.permit_id)
               =(event.id,queued.id,permit.id)
           AND proof.xmin=event.xmin
       )) AND claim.legacy_trigger_id IS NULL"""


def _rewrite_guards(*, forward: bool) -> None:
    connection = op.get_bind()
    for name, old, new in (
        ("sec_observation_downstream_guard", _DOWNSTREAM_OLD, _DOWNSTREAM_NEW),
        ("bark_sec_binding_guard", _BINDING_OLD, _BINDING_NEW),
    ):
        definition = connection.scalar(
            text("SELECT pg_get_functiondef(to_regprocedure(:name))"), {"name": f"public.{name}()"}
        )
        before, after = (old, new) if forward else (new, old)
        if not isinstance(definition, str) or definition.count(before) != 1:
            raise RuntimeError("BARK_SEC_OBSERVATION_PREDECESSOR_INVALID")
        connection.exec_driver_sql(definition.replace(before, after, 1))


def _fence() -> None:
    op.execute("SET LOCAL lock_timeout='4s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    op.execute("SELECT pg_advisory_xact_lock(hashtextextended('agent-paper-bark-send',0))")


def upgrade() -> None:
    _fence()
    op.create_table(
        "bark_sec_observation_enables",
        sa.Column(
            "permit_id", sa.Uuid(), sa.ForeignKey("bark_sec_notice_permits.id"), primary_key=True
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("effective_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("issuing_xid", sa.String(20), nullable=False),
        sa.CheckConstraint("created_at < effective_at", name="future_effective"),
    )
    op.create_table(
        "bark_sec_observation_notices",
        sa.Column(
            "discovery_id", sa.Uuid(), sa.ForeignKey("sec_discovery_events.id"), primary_key=True
        ),
        sa.Column(
            "outbox_id",
            sa.Uuid(),
            sa.ForeignKey(
                "bark_sec_notice_bindings.outbox_id", deferrable=True, initially="DEFERRED"
            ),
            nullable=False,
            unique=True,
        ),
        sa.Column(
            "permit_id",
            sa.Uuid(),
            sa.ForeignKey("bark_sec_observation_enables.permit_id"),
            nullable=False,
        ),
        sa.Column("check_id", sa.Uuid(), sa.ForeignKey("sec_discovery_checks.id"), nullable=False),
        sa.Column("host_operation_id", sa.Uuid(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    for table in ("bark_sec_observation_enables", "bark_sec_observation_notices"):
        op.execute(f"""CREATE TRIGGER immutable BEFORE UPDATE OR DELETE
            ON public.{table} FOR EACH ROW
            EXECUTE FUNCTION public.nexus_monitor_immutable()""")
    op.execute("""CREATE FUNCTION public.bark_sec_observation_enable_guard() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$ BEGIN
     IF current_setting('transaction_timeout')::interval NOT BETWEEN interval '1 millisecond'
          AND interval '8 seconds' THEN
      RAISE EXCEPTION 'BARK_SEC_OBSERVATION_ENABLE_INVALID' USING ERRCODE='23514';
     END IF;
     IF NOT pg_try_advisory_xact_lock(hashtextextended('agent-paper-bark-send',0)) THEN
      RAISE EXCEPTION 'BARK_SEC_SEND_FENCE_BUSY' USING ERRCODE='55P03';
     END IF;
     NEW.created_at := clock_timestamp();
     NEW.issuing_xid := pg_current_xact_id()::text;
     IF NOT EXISTS(
      SELECT FROM public.bark_sec_notice_permits permit
      WHERE permit.id=NEW.permit_id AND permit.issuing_xid<>NEW.issuing_xid
        AND permit.created_at<=NEW.created_at AND NEW.created_at+interval '30 seconds'<=NEW.effective_at
        AND NEW.effective_at<permit.expires_at
        AND NOT EXISTS(SELECT FROM public.bark_sec_notice_revocations stop
                       WHERE stop.permit_id=permit.id)
     ) THEN RAISE EXCEPTION 'BARK_SEC_OBSERVATION_ENABLE_INVALID' USING ERRCODE='23514'; END IF;
     RETURN NEW;
    END $$""")
    op.execute("""CREATE TRIGGER enable_guard BEFORE INSERT ON public.bark_sec_observation_enables
        FOR EACH ROW EXECUTE FUNCTION public.bark_sec_observation_enable_guard()""")
    op.execute("""CREATE FUNCTION public.bark_sec_observation_notice_guard() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$ BEGIN
     IF NOT pg_try_advisory_xact_lock_shared(hashtextextended('agent-paper-bark-send',0)) THEN
      RAISE EXCEPTION 'BARK_SEC_SEND_FENCE_BUSY' USING ERRCODE='55P03';
     END IF;
     NEW.created_at := clock_timestamp();
     IF NOT EXISTS(
      SELECT FROM public.sec_discovery_events event
      JOIN public.sec_monitor_rules rule ON rule.id=event.rule_id
      JOIN public.sec_discovery_checks check_row ON check_row.id=NEW.check_id
      JOIN public.audit_events receipt ON receipt.id=event.observation_receipt_id
      JOIN public.bark_sec_notice_permits permit ON permit.id=NEW.permit_id AND permit.rule_id=rule.id
      JOIN public.bark_sec_observation_enables grant_row ON grant_row.permit_id=permit.id
      JOIN LATERAL (
       SELECT host.schema_version,host.idempotency_key,host.response_payload
       FROM public.idempotency_records host
       WHERE host.actor_id='host-read-probe:'||rule.account_id::text
         AND host.route='agent-paper-host-read-probe-v1'
       ORDER BY host.created_at DESC,host.id DESC LIMIT 1
      ) state ON true
      WHERE event.id=NEW.discovery_id AND event.xmin=pg_current_xact_id()::xid
        AND check_row.xmin=event.xmin AND check_row.result='true'
        AND (check_row.rule_id,check_row.capture_id,check_row.checked_at)
            =(event.rule_id,event.capture_id,event.first_seen_at)
        AND check_row.observation->>'observation_receipt_id'=receipt.id::text
        AND check_row.scheduled_at=(receipt.payload->>'scheduled_at')::timestamptz
        AND receipt.payload->>'status'='refreshed'
        AND NOT (receipt.payload ? 'restricted_probe_total')
        AND state.schema_version='host_monitor_only_v1'
        AND state.response_payload->'admitting'='false'::jsonb
        AND state.response_payload->>'reason'='RESEARCH_SETTLEMENT_HOLD'
        AND state.response_payload->>'operation_id'=NEW.host_operation_id::text
        AND state.response_payload->>'worker'=state.idempotency_key
        AND receipt.payload->>'restricted_worker'=state.idempotency_key
        AND rule.forms @> jsonb_build_array(event.entry->>'form')
        AND EXISTS(
          SELECT FROM public.worker_heartbeats host
          WHERE host.queue='agent_paper' AND host.worker_id=state.idempotency_key
            AND host.started_at=(state.response_payload->>'started')::timestamptz
            AND host.process_version=state.response_payload->>'version'
            AND host.migration_head=(SELECT version_num FROM public.alembic_version)
            AND host.seen_at BETWEEN NEW.created_at-interval '30 seconds' AND NEW.created_at
        )
        AND NOT EXISTS(SELECT FROM public.bark_sec_notice_revocations stop
                       WHERE stop.permit_id=permit.id)
        AND NOT EXISTS(SELECT FROM public.sec_disclosure_key_conflicts conflict
                       WHERE (conflict.account_id,conflict.instrument_id,conflict.event_key)
                             =(event.account_id,event.instrument_id,event.event_key))
        AND permit.issuing_xid<>pg_current_xact_id()::text
        AND grant_row.issuing_xid<>pg_current_xact_id()::text
        AND grant_row.effective_at<transaction_timestamp()
        AND (event.entry->>'accepted_at')::timestamptz
            > GREATEST(rule.effective_at,permit.created_at,grant_row.effective_at)
        AND (event.entry->>'accepted_at')::timestamptz<=event.first_seen_at
        AND event.first_seen_at<=NEW.created_at AND NEW.created_at<permit.expires_at
     ) THEN RAISE EXCEPTION 'BARK_SEC_OBSERVATION_NOTICE_INVALID' USING ERRCODE='23514'; END IF;
     RETURN NEW;
    END $$""")
    op.execute("""CREATE TRIGGER notice_guard BEFORE INSERT ON public.bark_sec_observation_notices
        FOR EACH ROW EXECUTE FUNCTION public.bark_sec_observation_notice_guard()""")
    op.execute("""CREATE FUNCTION public.bark_sec_observation_notice_complete() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$ BEGIN
     IF NOT EXISTS(
      SELECT FROM public.bark_sec_notice_bindings binding
      WHERE (binding.discovery_id,binding.outbox_id,binding.permit_id)
            =(NEW.discovery_id,NEW.outbox_id,NEW.permit_id)
        AND binding.xmin=pg_current_xact_id()::xid
     ) THEN RAISE EXCEPTION 'BARK_SEC_OBSERVATION_BINDING_REQUIRED' USING ERRCODE='23514'; END IF;
     RETURN NEW;
    END $$""")
    op.execute("""CREATE CONSTRAINT TRIGGER notice_complete
        AFTER INSERT ON public.bark_sec_observation_notices DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION public.bark_sec_observation_notice_complete()""")
    _rewrite_guards(forward=True)


def downgrade() -> None:
    _fence()
    op.execute("""LOCK TABLE public.bark_sec_observation_enables,
        public.bark_sec_observation_notices IN ACCESS EXCLUSIVE MODE NOWAIT""")
    op.execute("""DO $$ BEGIN
      IF EXISTS(SELECT FROM public.bark_sec_observation_enables) THEN
        RAISE EXCEPTION 'BARK_SEC_OBSERVATION_COMPATIBLE_READER_REQUIRED';
      END IF;
    END $$""")
    _rewrite_guards(forward=False)
    op.drop_table("bark_sec_observation_notices")
    op.drop_table("bark_sec_observation_enables")
    op.execute("DROP FUNCTION public.bark_sec_observation_notice_complete()")
    op.execute("DROP FUNCTION public.bark_sec_observation_notice_guard()")
    op.execute("DROP FUNCTION public.bark_sec_observation_enable_guard()")
