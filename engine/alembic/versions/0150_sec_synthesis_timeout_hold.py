"""Gate restricted SEC writes on the durable second phase of a closed synthesis timeout."""

from alembic import op
from sqlalchemy import text

revision = "0150_sec_synthesis_timeout_hold"
down_revision = "0149_sec_monitor_only_bark"
branch_labels = None
depends_on = None

_SCHEMA = "host_research_synth_timeout_v1"
_WAITING = "paper.host.synthesis_timeout_hold"
_READY = "paper.host.synthesis_timeout_sec_ready"

_DECLARATION = " probe_held boolean;\n"
_DECLARATION_WITH_HOLD = (
    _DECLARATION
    + """ synthesis_held boolean;
 synthesis_waiting public.audit_events;
 synthesis_ready public.audit_events;
"""
)

_CLASSIFY = """ probe_held := state.schema_version IS NOT DISTINCT FROM 'host_research_only_v1'
  AND state.response_payload->'consecutive' IS DISTINCT FROM '0'::jsonb;"""
_CLASSIFY_WITH_HOLD = f""" synthesis_held :=
  state.schema_version IS NOT DISTINCT FROM '{_SCHEMA}'
  OR state.response_payload->>'reason' IS NOT DISTINCT FROM 'PORTFOLIO_SYNTHESIS_CLOSED_TIMEOUT'
  OR state.response_payload->>'stage' IS NOT DISTINCT FROM 'synthesis_timeout'
  OR EXISTS (
   SELECT FROM public.audit_events a
   WHERE a.actor_id=state.actor_id AND a.action IN ('{_WAITING}','{_READY}')
     AND a.payload#>>'{{state,worker}}'=state.idempotency_key
  );
 probe_held := synthesis_held OR (
  state.schema_version IS NOT DISTINCT FROM 'host_research_only_v1'
  AND state.response_payload->'consecutive' IS DISTINCT FROM '0'::jsonb
 );
 IF synthesis_held THEN
  BEGIN
   SELECT * INTO STRICT synthesis_waiting FROM public.audit_events a
    WHERE a.actor_id=state.actor_id AND a.action='{_WAITING}'
      AND a.payload#>>'{{state,worker}}'=state.idempotency_key;
   SELECT * INTO STRICT synthesis_ready FROM public.audit_events a
    WHERE a.actor_id=state.actor_id AND a.action='{_READY}'
      AND a.payload#>>'{{state,worker}}'=state.idempotency_key;
  EXCEPTION WHEN no_data_found OR too_many_rows THEN
   RAISE EXCEPTION 'SEC_OBSERVATION_ORIGIN_INVALID' USING ERRCODE='23514';
  END;
  IF state.schema_version IS DISTINCT FROM '{_SCHEMA}'
   OR state.response_payload->>'reason' IS DISTINCT FROM 'PORTFOLIO_SYNTHESIS_CLOSED_TIMEOUT'
   OR state.response_payload->>'stage' IS DISTINCT FROM 'synthesis_timeout'
   OR state.response_payload->>'phase' IS DISTINCT FROM 'sec_ready'
   OR state.response_payload->'pause_outcome' IS DISTINCT FROM 'null'::jsonb
   OR state.response_payload->'consecutive' IS DISTINCT FROM '1'::jsonb
   OR state.response_payload->>'operation_id' IS NULL
   OR state.response_payload->>'proof_hash' IS NULL
   OR state.idempotency_key NOT LIKE
       'agent-paper-loop-'||(state.response_payload->>'operation_id')||':manual:%'
   OR synthesis_ready.schema_version IS DISTINCT FROM '{_SCHEMA}'
   OR synthesis_waiting.schema_version IS DISTINCT FROM '{_SCHEMA}'
   OR synthesis_waiting.event_seq>=synthesis_ready.event_seq
   OR synthesis_waiting.occurred_at>=synthesis_ready.occurred_at
   OR synthesis_ready.occurred_at IS DISTINCT FROM
       (state.response_payload->>'recorded_at')::timestamptz
   OR (synthesis_ready.occurred_at>=
       (state.response_payload->>'lease_expires_at')::timestamptz) IS NOT TRUE
   OR synthesis_ready.payload IS DISTINCT FROM jsonb_build_object('state',state.response_payload)
   OR synthesis_waiting.payload IS DISTINCT FROM jsonb_build_object(
       'state',state.response_payload||jsonb_build_object(
         'phase','waiting','total',(state.response_payload->>'total')::int-1,
         'recorded_at',synthesis_waiting.payload#>>'{{state,recorded_at}}'))
   OR synthesis_waiting.occurred_at IS DISTINCT FROM
       (synthesis_waiting.payload#>>'{{state,recorded_at}}')::timestamptz
   OR NOT EXISTS (
       SELECT FROM public.worker_heartbeats hb
       WHERE hb.queue='agent_paper' AND hb.worker_id=state.idempotency_key
         AND hb.started_at=(state.response_payload->>'started')::timestamptz
         AND hb.process_version=state.response_payload->>'version'
         AND hb.migration_head=(SELECT version_num FROM public.alembic_version)
   )
  THEN RAISE EXCEPTION 'SEC_OBSERVATION_ORIGIN_INVALID' USING ERRCODE='23514'; END IF;
 END IF;"""

_ALLOW = "     OR NOT (\n       (state.response_payload->>'reason'"
_ALLOW_WITH_HOLD = "     OR NOT (\n       synthesis_held OR (state.response_payload->>'reason'"
_RECEIPT = "  OR receipt.payload->>'operation_id' IS NULL"
_RECEIPT_WITH_HOLD = (
    _RECEIPT
    + """
  OR (synthesis_held AND (receipt.payload->>'scheduled_at')::timestamptz
      <= synthesis_ready.occurred_at)"""
)


def _rewrite_guard(*, forward: bool) -> None:
    connection = op.get_bind()
    definition = connection.scalar(
        text("SELECT pg_get_functiondef('public.sec_observation_origin_guard()'::regprocedure)")
    )
    if not isinstance(definition, str):
        raise RuntimeError("SEC_SYNTHESIS_TIMEOUT_PREDECESSOR_INVALID")
    for original, replacement in (
        (_DECLARATION, _DECLARATION_WITH_HOLD),
        (_CLASSIFY, _CLASSIFY_WITH_HOLD),
        (_ALLOW, _ALLOW_WITH_HOLD),
        (_RECEIPT, _RECEIPT_WITH_HOLD),
    ):
        old, new = (original, replacement) if forward else (replacement, original)
        if definition.count(old) != 1:
            raise RuntimeError("SEC_SYNTHESIS_TIMEOUT_PREDECESSOR_INVALID")
        definition = definition.replace(old, new, 1)
    connection.exec_driver_sql(definition)


def upgrade() -> None:
    _rewrite_guard(forward=True)


def downgrade() -> None:
    op.execute(
        "LOCK TABLE public.idempotency_records, public.sec_discovery_checks, "
        "public.sec_discovery_events, public.audit_events IN SHARE ROW EXCLUSIVE MODE NOWAIT"
    )
    op.execute(f"""DO $$ BEGIN
      IF EXISTS (SELECT FROM public.idempotency_records WHERE schema_version='{_SCHEMA}')
      OR EXISTS (SELECT FROM public.audit_events WHERE action IN ('{_WAITING}','{_READY}'))
      THEN RAISE EXCEPTION 'SEC_SYNTHESIS_TIMEOUT_COMPATIBLE_READER_REQUIRED'; END IF;
    END $$""")
    _rewrite_guard(forward=False)
