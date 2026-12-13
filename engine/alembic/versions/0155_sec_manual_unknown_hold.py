"""Allow future SEC receipts under an explicitly bound closed-manual hold."""

from alembic import op
from sqlalchemy import text

revision = "0155_sec_manual_unknown_hold"
down_revision = "0154_sec_daily_filing_transport"
branch_labels = None
depends_on = None

_SCHEMA = "host_manual_unknown_hold_v1"
_ACTION = "paper.host.manual_unknown_hold"
_DECL = " probe_held boolean;\n"
_CLASSIFY = " probe_held := synthesis_held OR ("
_CLASSIFIED = f""" manual_held := state.schema_version IS NOT DISTINCT FROM '{_SCHEMA}'
  OR state.response_payload->>'reason' IS NOT DISTINCT FROM 'MANUAL_RESEARCH_CLOSED_UNKNOWN'
  OR state.response_payload->>'stage' IS NOT DISTINCT FROM 'manual_unknown'
  OR EXISTS (SELECT FROM public.audit_events a WHERE a.actor_id=state.actor_id
    AND a.action='{_ACTION}' AND a.payload#>>'{{state,worker}}'=state.idempotency_key);
 IF manual_held THEN
  BEGIN
   SELECT * INTO STRICT manual_hold FROM public.audit_events a
    WHERE a.actor_id=state.actor_id AND a.action='{_ACTION}'
      AND a.payload#>>'{{state,worker}}'=state.idempotency_key;
  EXCEPTION WHEN no_data_found OR too_many_rows THEN
   RAISE EXCEPTION 'SEC_OBSERVATION_ORIGIN_INVALID' USING ERRCODE='23514';
  END;
  IF state.schema_version IS DISTINCT FROM '{_SCHEMA}'
   OR state.response_payload->>'reason' IS DISTINCT FROM 'MANUAL_RESEARCH_CLOSED_UNKNOWN'
   OR state.response_payload->>'stage' IS DISTINCT FROM 'manual_unknown'
   OR state.response_payload->'consecutive' IS DISTINCT FROM '1'::jsonb
   OR state.response_payload->'pause_outcome' IS DISTINCT FROM 'null'::jsonb
   OR NOT coalesce(state.response_payload->>'proof_hash' ~ '^[a-f0-9]{{64}}$',false)
   OR NOT coalesce(state.response_payload->>'request_id' ~
      '^[a-f0-9]{{8}}-[a-f0-9]{{4}}-[a-f0-9]{{4}}-[a-f0-9]{{4}}-[a-f0-9]{{12}}$',false)
   OR NOT coalesce(state.response_payload->>'operation_id' ~
      '^[a-f0-9]{{8}}-[a-f0-9]{{4}}-[a-f0-9]{{4}}-[a-f0-9]{{4}}-[a-f0-9]{{12}}$',false)
   OR ((state.response_payload->>'started')::timestamptz <= manual_hold.occurred_at
       AND manual_hold.occurred_at <= clock_timestamp()) IS NOT TRUE
   OR state.idempotency_key NOT LIKE
      'agent-paper-loop-'||(state.response_payload->>'operation_id')||':manual:%'
   OR manual_hold.schema_version IS DISTINCT FROM '{_SCHEMA}'
   OR manual_hold.occurred_at IS DISTINCT FROM
      (state.response_payload->>'recorded_at')::timestamptz
   OR manual_hold.payload IS DISTINCT FROM jsonb_build_object('state',state.response_payload)
  THEN RAISE EXCEPTION 'SEC_OBSERVATION_ORIGIN_INVALID' USING ERRCODE='23514'; END IF;
 END IF;
 probe_held := manual_held OR synthesis_held OR ("""
_RECEIPT = "  OR receipt.payload->>'operation_id' IS NULL"


def _rewrite(forward: bool) -> None:
    db = op.get_bind()
    definition = db.scalar(
        text("SELECT pg_get_functiondef('public.sec_observation_origin_guard()'::regprocedure)")
    )
    for before, after in (
        (_DECL, _DECL + " manual_held boolean;\n manual_hold public.audit_events;\n"),
        (_CLASSIFY, _CLASSIFIED),
        ("       synthesis_held OR (", "       manual_held OR synthesis_held OR ("),
        (
            _RECEIPT,
            _RECEIPT + "\n  OR (manual_held AND "
            "((receipt.payload->>'scheduled_at')::timestamptz > manual_hold.occurred_at "
            "AND (receipt.payload->>'scheduled_at')::timestamptz <= receipt.occurred_at "
            "AND receipt.occurred_at <= clock_timestamp()) IS NOT TRUE)",
        ),
    ):
        old, new = (before, after) if forward else (after, before)
        if not isinstance(definition, str) or definition.count(old) != 1:
            raise RuntimeError("SEC_MANUAL_HOLD_PREDECESSOR_INVALID")
        definition = definition.replace(old, new, 1)
    db.exec_driver_sql(definition)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    _rewrite(True)


def downgrade() -> None:
    op.execute(
        "LOCK TABLE public.idempotency_records, public.audit_events, "
        "public.sec_discovery_checks, public.sec_discovery_events "
        "IN SHARE ROW EXCLUSIVE MODE NOWAIT"
    )
    op.execute(f"""DO $$ BEGIN
      IF EXISTS (SELECT FROM public.idempotency_records WHERE schema_version='{_SCHEMA}')
      OR EXISTS (SELECT FROM public.audit_events WHERE action='{_ACTION}')
      THEN RAISE EXCEPTION 'SEC_MANUAL_HOLD_COMPATIBLE_READER_REQUIRED'; END IF;
    END $$""")
    _rewrite(False)
