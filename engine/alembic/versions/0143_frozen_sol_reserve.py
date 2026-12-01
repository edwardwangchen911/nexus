"""Bind a frozen reserve to new V7 research and fence older workers."""

from alembic import op
from sqlalchemy import text

revision = "0143_frozen_sol_reserve"
down_revision = "0142_off_session_single_sol"
branch_labels = None
depends_on = None

_V1_AMOUNT = """AND r.reserved_cost_usd=(m.max_input_tokens*m.input_usd_per_million+
          m.max_output_tokens*m.output_usd_per_million)/1000000"""
_VERSIONED_AMOUNT = f"""AND (
          (b->'version'='1'::jsonb {_V1_AMOUNT})
          OR (b->'version'='2'::jsonb
            AND v.kind='independent' AND r.actor_id='local-off-session-single-sol-v1'
            AND r.reserved_cost_usd=((SELECT sum(value::text::numeric)
                FROM jsonb_array_elements(a->'stage_input_upper_bounds'))
                  *m.input_usd_per_million
                +(a->>'output_limit')::numeric*m.output_usd_per_million)/1000000
            AND EXISTS (SELECT FROM public.agent_daily_budget_reservations br
              JOIN public.manual_paper_requests q ON q.id=v.scope_id AND q.contract_version=7
              WHERE br.run_id=r.id AND br.pricing_version=r.pricing_version
                AND br.reserved_usd=r.reserved_cost_usd
                AND br.business_date=(r.decision_time AT TIME ZONE 'UTC')::date
                AND br.business_date::text=q.research_profile#>>'{{single_sol,budget_day}}'
                AND r.model_config_id=q.model_config_id
                AND r.instrument_id::text=q.research_profile#>>'{{single_sol,instrument_id}}'
                AND r.idempotency_key='off-session-single-sol:'||q.id::text||':'||r.instrument_id::text
                AND NOT EXISTS (SELECT FROM public.routine_budget_credits c WHERE c.run_id=r.id))))
"""
_MANIFEST_V1_AMOUNT = "AND b.reserved_usd=a.reserved_cost_usd AND b.reserved_usd=g.maximum"
_MANIFEST_BOUND_AMOUNT = """AND b.reserved_usd=a.reserved_cost_usd
            AND ((rt.platform_binding->'version'='1'::jsonb AND b.reserved_usd=g.maximum)
              OR (rt.platform_binding->'version'='2'::jsonb AND b.reserved_usd<=g.maximum
                AND public.nexus_sol_native_route_valid(rt)))"""
_OLD_INSERT_GUARD = "IF NOT public.nexus_sol_native_route_valid(NEW) OR"
_INSERT_GUARD = """IF NOT public.nexus_sol_native_route_valid(NEW) OR
        (EXISTS (SELECT FROM public.agent_research_runs r WHERE r.id=NEW.run_id
            AND r.actor_id='local-off-session-single-sol-v1')
          AND NEW.platform_binding->'version' IS DISTINCT FROM '2'::jsonb) OR"""
_OLD_TRANSPORT_GUARD = "NEW.platform_binding->'version' IS DISTINCT FROM '2'::jsonb"
_TRANSPORT_GUARD = """NEW.platform_binding->'version' IS DISTINCT FROM (
           SELECT CASE r.platform_binding->'version' WHEN '2'::jsonb THEN '3'::jsonb ELSE '2'::jsonb END
           FROM public.research_stage_route r WHERE r.run_id=NEW.run_id)"""
_OLD_AUTHORIZATION_VERSION = "b->'version'='2'::jsonb"
_AUTHORIZATION_VERSION = """b->'version'=
        CASE n->'version' WHEN '2'::jsonb THEN '3'::jsonb ELSE '2'::jsonb END"""


def _replace(signature: str, old: str, new: str) -> None:
    definition = op.get_bind().scalar(
        text("SELECT pg_get_functiondef(to_regprocedure(:signature))"),
        {"signature": f"public.{signature}"},
    )
    if not isinstance(definition, str) or definition.count(old) != 1:
        raise RuntimeError("FROZEN_SOL_RESERVE_PREDECESSOR_INVALID")
    op.get_bind().exec_driver_sql(definition.replace(old, new))


def _change(*, forward: bool) -> None:
    for signature, old, new in (
        (
            "nexus_sol_native_route_valid(research_stage_route)",
            "b->'version'='1'::jsonb AND b->>'transport'",
            "b->'version' IN ('1'::jsonb,'2'::jsonb) AND b->>'transport'",
        ),
        ("nexus_sol_native_route_valid(research_stage_route)", _V1_AMOUNT, _VERSIONED_AMOUNT),
        ("nexus_research_manifest_complete()", _MANIFEST_V1_AMOUNT, _MANIFEST_BOUND_AMOUNT),
        ("nexus_sol_native_route_guard()", _OLD_INSERT_GUARD, _INSERT_GUARD),
        ("nexus_sol_native_transport_guard()", _OLD_TRANSPORT_GUARD, _TRANSPORT_GUARD),
        (
            "nexus_sol_native_authorization_valid(research_stage_authorization)",
            _OLD_AUTHORIZATION_VERSION,
            _AUTHORIZATION_VERSION,
        ),
    ):
        _replace(signature, old if forward else new, new if forward else old)


def upgrade() -> None:
    _change(forward=True)


def downgrade() -> None:
    op.execute("LOCK TABLE public.research_stage_route IN SHARE ROW EXCLUSIVE MODE NOWAIT")
    op.execute("""DO $$ BEGIN
      IF EXISTS (SELECT FROM public.research_stage_route WHERE platform_binding->'version'='2'::jsonb)
      THEN RAISE EXCEPTION 'FROZEN_SOL_COMPATIBLE_READER_ROLLBACK_REQUIRED'; END IF;
    END $$""")
    _change(forward=False)
