"""Permit only receipt-bound SEC observations under a durable research hold."""

from alembic import op
from sqlalchemy import text

revision = "0144_sec_probe_hold"
down_revision = "0143_frozen_sol_reserve"
branch_labels = None
depends_on = None

_GUARD = """ IF mark IS NULL AND state.schema_version IS DISTINCT FROM 'host_monitor_only_v1' THEN
  RETURN NEW;
 END IF;
 IF mark IS NULL OR state.schema_version IS DISTINCT FROM 'host_monitor_only_v1'
  OR state.response_payload->'admitting' IS DISTINCT FROM 'false'::jsonb
  OR state.response_payload->>'worker' IS DISTINCT FROM state.idempotency_key
 THEN RAISE EXCEPTION 'SEC_OBSERVATION_ORIGIN_INVALID' USING ERRCODE='23514'; END IF;"""

_HELD_GUARD = """ probe_held := state.schema_version IS NOT DISTINCT FROM 'host_research_only_v1'
  AND state.response_payload->'consecutive' IS DISTINCT FROM '0'::jsonb;
 IF mark IS NULL AND NOT probe_held
  AND state.schema_version IS DISTINCT FROM 'host_monitor_only_v1' THEN
  RETURN NEW;
 END IF;
 IF mark IS NULL OR state.response_payload->>'worker' IS DISTINCT FROM state.idempotency_key
  OR (CASE WHEN probe_held THEN
     state.response_payload->'notifications_allowed' IS DISTINCT FROM 'false'::jsonb
     OR jsonb_typeof(state.response_payload->'consecutive') IS DISTINCT FROM 'number'
     OR jsonb_typeof(state.response_payload->'total') IS DISTINCT FROM 'number'
     OR NOT coalesce((state.response_payload->>'consecutive') ~ '^[1-9][0-9]*$',false)
     OR NOT coalesce((state.response_payload->>'total') ~ '^[1-9][0-9]*$',false)
     OR NOT (
       (state.response_payload->>'reason' IS NOT DISTINCT FROM 'READ_PROBE_DEADLINE'
        AND state.response_payload->'pause_outcome' IS NOT DISTINCT FROM 'null'::jsonb)
       OR
       (state.response_payload->>'reason' IS NOT DISTINCT FROM 'READ_PROBE_PAUSE_UNCONFIRMED'
        AND coalesce(state.response_payload->>'pause_outcome' IN ('rejected','commit_unknown'),false))
     )
    ELSE state.schema_version IS DISTINCT FROM 'host_monitor_only_v1'
      OR state.response_payload->'admitting' IS DISTINCT FROM 'false'::jsonb
    END)
 THEN RAISE EXCEPTION 'SEC_OBSERVATION_ORIGIN_INVALID' USING ERRCODE='23514'; END IF;"""

_RECEIPT_WORKER = (
    "  OR receipt.payload->>'restricted_worker' IS DISTINCT FROM state.idempotency_key\n"
)
_HELD_RECEIPT_WORKER = (
    _RECEIPT_WORKER
    + """  OR (CASE WHEN probe_held THEN
       receipt.payload->'restricted_probe_total' IS DISTINCT FROM state.response_payload->'total'
      ELSE receipt.payload ? 'restricted_probe_total' END)
"""
)


def _rewrite_guard(*, forward: bool) -> None:
    connection = op.get_bind()
    definition = connection.scalar(
        text("SELECT pg_get_functiondef('public.sec_observation_origin_guard()'::regprocedure)")
    )
    changes = (
        (" mark text;\n", " mark text;\n probe_held boolean;\n"),
        (_GUARD, _HELD_GUARD),
        (_RECEIPT_WORKER, _HELD_RECEIPT_WORKER),
    )
    if not isinstance(definition, str):
        raise RuntimeError("SEC_OBSERVATION_PROBE_PREDECESSOR_INVALID")
    for original, replacement in changes:
        old, new = (original, replacement) if forward else (replacement, original)
        if definition.count(old) != 1:
            raise RuntimeError("SEC_OBSERVATION_PROBE_PREDECESSOR_INVALID")
        definition = definition.replace(old, new, 1)
    connection.exec_driver_sql(definition)


def upgrade() -> None:
    _rewrite_guard(forward=True)


def downgrade() -> None:
    op.execute("""LOCK TABLE public.idempotency_records, public.sec_discovery_checks,
      public.sec_discovery_events, public.audit_events IN SHARE ROW EXCLUSIVE MODE NOWAIT""")
    op.execute("""DO $$ BEGIN
      IF EXISTS (SELECT FROM public.audit_events
        WHERE action IN ('research.monitor.disclosure_refresh_claimed',
                         'research.monitor.disclosure_refresh_result')
          AND payload ? 'restricted_probe_total')
        OR EXISTS (
          SELECT FROM (
            SELECT DISTINCT ON (actor_id) schema_version, response_payload
            FROM public.idempotency_records
            WHERE route='agent-paper-host-read-probe-v1' AND actor_id LIKE 'host-read-probe:%'
            ORDER BY actor_id, created_at DESC, id DESC
          ) state WHERE state.schema_version='host_research_only_v1'
            AND state.response_payload->'consecutive' IS DISTINCT FROM '0'::jsonb
        )
      THEN RAISE EXCEPTION 'SEC_PROBE_COMPATIBLE_READER_ROLLBACK_REQUIRED'; END IF;
    END $$""")
    _rewrite_guard(forward=False)
