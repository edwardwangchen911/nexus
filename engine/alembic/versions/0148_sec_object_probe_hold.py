"""Bind restricted SEC observations to a confirmed object-pool saturation hold."""

from alembic import op
from sqlalchemy import text

revision = "0148_sec_object_probe_hold"
down_revision = "0147_sec_daily_batch_partition"
branch_labels = None
depends_on = None

_OLD = """       OR
       (state.response_payload->>'reason' IS NOT DISTINCT FROM 'READ_PROBE_PAUSE_UNCONFIRMED'
        AND coalesce(state.response_payload->>'pause_outcome' IN ('rejected','commit_unknown'),false))"""
_NEW = (
    _OLD
    + """
       OR
       (state.response_payload->>'reason' IS NOT DISTINCT FROM 'READ_PROBE_OBJECT_SATURATED'
        AND state.response_payload->'pause_outcome' IS NOT DISTINCT FROM 'null'::jsonb
        AND state.response_payload->>'stage' IS NOT DISTINCT FROM 'independent_proof'
        AND state.response_payload->'consecutive' IS NOT DISTINCT FROM '1'::jsonb
        AND coalesce(state.response_payload->>'saturation_probe_id' ~
              '^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$',false)
        AND (SELECT count(*) FROM public.audit_events audit
             WHERE audit.actor_id=state.actor_id
               AND audit.action='research.monitor.pending_read_saturated'
               AND audit.schema_version='host_research_only_v1'
               AND audit.payload=jsonb_build_object('state',state.response_payload)) = 1)"""
)


_RECEIPT = "  OR receipt.payload->>'operation_id' IS NULL"
_LATER_RECEIPT = (
    _RECEIPT
    + """
  OR (state.response_payload->>'reason' IS NOT DISTINCT FROM 'READ_PROBE_OBJECT_SATURATED'
      AND (receipt.payload->>'scheduled_at')::timestamptz
          <= (state.response_payload->>'recorded_at')::timestamptz)"""
)


def _rewrite_guard(*, forward: bool) -> None:
    connection = op.get_bind()
    definition = connection.scalar(
        text("SELECT pg_get_functiondef('public.sec_observation_origin_guard()'::regprocedure)")
    )
    if not isinstance(definition, str):
        raise RuntimeError("SEC_OBJECT_PROBE_PREDECESSOR_INVALID")
    for before, after in ((_OLD, _NEW), (_RECEIPT, _LATER_RECEIPT)):
        old, new = (before, after) if forward else (after, before)
        if definition.count(old) != 1:
            raise RuntimeError("SEC_OBJECT_PROBE_PREDECESSOR_INVALID")
        definition = definition.replace(old, new, 1)
    connection.exec_driver_sql(definition)


def upgrade() -> None:
    _rewrite_guard(forward=True)


def downgrade() -> None:
    op.execute(
        "LOCK TABLE public.idempotency_records, public.sec_discovery_checks, "
        "public.sec_discovery_events, public.audit_events IN SHARE ROW EXCLUSIVE MODE NOWAIT"
    )
    op.execute("""DO $$ BEGIN
      IF EXISTS (SELECT FROM public.audit_events
        WHERE action='research.monitor.pending_read_saturated'
          AND schema_version='host_research_only_v1')
        OR EXISTS (SELECT FROM public.idempotency_records
          WHERE route='agent-paper-host-read-probe-v1'
            AND response_payload->>'reason'='READ_PROBE_OBJECT_SATURATED')
      THEN RAISE EXCEPTION 'SEC_OBJECT_PROBE_COMPATIBLE_READER_REQUIRED'; END IF;
    END $$""")
    _rewrite_guard(forward=False)
