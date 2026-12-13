"""Bind each shared UTC budget day to Sol 13 or compact Astra 43 without repricing."""

from alembic import op
from sqlalchemy import text

revision = "0158_astra_budget"
down_revision = "0157_astra_profile"
branch_labels = None
depends_on = None

_GUARDED_TABLES = (
    "single_sol_budget_scopes",
    "formal_budget_bindings",
    "agent_daily_budget_reservations",
    "agent_portfolio_synthesis_budget_reservations",
    "portfolio_decision_budget_reservations",
)
_CHANGES = (
    (
        "routine_budget_scope_guard()",
        "OR m.id IS NULL OR NOT coalesce(nexus_sol_model_profile_valid(m),false)",
        """OR m.id IS NULL OR NOT coalesce(nexus_sol_model_profile_valid(m),false)
        OR public.nexus_native_budget_limit(m.model_id) IS DISTINCT FROM NEW.daily_limit
        OR public.nexus_native_budget_day_compatible(NEW.budget_day,NEW.daily_limit) IS NOT TRUE""",
    ),
    (
        "routine_budget_owner_valid(uuid,text,uuid,numeric)",
        "IF owner_model.id IS NULL OR NOT coalesce(nexus_sol_model_profile_valid(owner_model),false)",
        """IF owner_model.id IS NULL OR NOT coalesce(nexus_sol_model_profile_valid(owner_model),false)
           OR public.nexus_native_budget_limit(owner_model.model_id) IS DISTINCT FROM g.daily_limit""",
    ),
    (
        "off_session_single_sol_request_guard()",
        "AND NEW.research_profile->>'daily_limit_usd'='13'",
        "AND NEW.research_profile->>'daily_limit_usd' IN ('13','43')",
    ),
    (
        "off_session_single_sol_request_guard()",
        "WHERE g.budget_day=utc_day AND g.daily_limit=13 AND g.day_is_session=w.day_is_session",
        """WHERE g.budget_day=utc_day AND g.day_is_session=w.day_is_session
            AND trim_scale(g.daily_limit)::text=NEW.research_profile->>'daily_limit_usd'""",
    ),
)


def _lock() -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    op.execute("SELECT pg_advisory_xact_lock(hashtext('agent-budget:accounting'))")
    op.execute("LOCK TABLE public.routine_budget_scopes IN ACCESS EXCLUSIVE MODE")


def _change_guards(*, forward: bool) -> None:
    # Preserve the original price, evidence, time window, once and owner predicates.
    for signature, old, new in _CHANGES:
        before, after = (old, new) if forward else (new, old)
        definition = op.get_bind().scalar(
            text("SELECT pg_get_functiondef(to_regprocedure(:signature))"),
            {"signature": f"public.{signature}"},
        )
        if not isinstance(definition, str) or definition.count(before) != 1:
            raise RuntimeError(f"ASTRA_BUDGET_PREDECESSOR_INVALID {signature}")
        op.execute(definition.replace(before, after, 1))
    check = "daily_limit IN (13,43)" if forward else "daily_limit=13"
    op.execute(f"""ALTER TABLE public.routine_budget_scopes
      DROP CONSTRAINT routine_budget_scopes_daily_limit_check,
      ADD CONSTRAINT routine_budget_scopes_daily_limit_check CHECK ({check})""")


def upgrade() -> None:
    _lock()
    op.execute("""CREATE FUNCTION public.nexus_native_budget_limit(model_name text) RETURNS numeric
      LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog,public AS $$
        SELECT CASE model_name WHEN 'gpt-6.1-sol' THEN 13 WHEN 'gpt-6.3-astra' THEN 43 END::numeric
      $$""")
    # A previous reservation is still a binding after settlement or release.
    # An unguarded historical reservation cannot establish an Astra day.
    op.execute("""CREATE FUNCTION public.nexus_native_budget_day_compatible(d date, cap numeric)
      RETURNS boolean LANGUAGE sql STABLE STRICT SET search_path=pg_catalog,public AS $$
        SELECT cap IN (13,43)
          AND NOT EXISTS (SELECT FROM routine_budget_scopes WHERE budget_day=d AND daily_limit<>cap)
          AND NOT EXISTS (SELECT FROM single_sol_budget_scopes WHERE budget_day=d AND (cap=43 OR daily_limit<>cap))
          AND NOT EXISTS (SELECT FROM formal_budget_bindings WHERE business_date=d AND (cap=43 OR daily_limit_usd<>cap))
          AND (cap=13 OR NOT EXISTS (SELECT FROM audit_events
            WHERE action IN ('portfolio.economic.budget_held','paper.independent_priority.authorized')
              AND occurred_at>=d::timestamp AT TIME ZONE 'UTC'
              AND occurred_at<(d+1)::timestamp AT TIME ZONE 'UTC'))
          AND (cap=13 OR EXISTS (SELECT FROM routine_budget_scopes WHERE budget_day=d AND daily_limit=43)
            OR NOT (EXISTS (SELECT FROM agent_daily_budget_reservations WHERE business_date=d)
              OR EXISTS (SELECT FROM agent_portfolio_synthesis_budget_reservations WHERE business_date=d)
              OR EXISTS (SELECT FROM portfolio_decision_budget_reservations WHERE business_date=d)))
      $$""")
    _change_guards(forward=True)
    # New reservations must agree with their original owner. A refresh may
    # change the price record, not the model family or UTC day. No update trigger
    # is installed: old settlements retain their original price and identity.
    op.execute("""CREATE FUNCTION public.nexus_astra_reservation_guard() RETURNS trigger
      LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
      DECLARE selected uuid; m agent_model_configs; astra_day boolean; d date;
      BEGIN
        IF TG_TABLE_NAME='single_sol_budget_scopes' THEN d:=NEW.budget_day;
        ELSE d:=NEW.business_date; END IF;
        IF current_setting('transaction_isolation')<>'read committed'
        THEN RAISE EXCEPTION 'ROUTINE_BUDGET_STALE_SNAPSHOT'; END IF;
        IF NOT pg_try_advisory_xact_lock(hashtext('agent-budget:accounting'))
          OR NOT pg_try_advisory_xact_lock(hashtext('agent-budget:'||d::text))
        THEN RAISE EXCEPTION 'RESEARCH_ACCOUNTING_BUSY'; END IF;
        SELECT EXISTS (SELECT FROM routine_budget_scopes
          WHERE budget_day=d AND daily_limit=43) INTO astra_day;
        IF TG_TABLE_NAME IN ('single_sol_budget_scopes','formal_budget_bindings') THEN
          IF astra_day THEN RAISE EXCEPTION 'ROUTINE_BUDGET_SCOPE_INVALID' USING ERRCODE='23514'; END IF;
          RETURN NEW;
        END IF;
        IF TG_TABLE_NAME='agent_daily_budget_reservations' THEN
          SELECT model_config_id INTO selected FROM agent_research_runs WHERE id=NEW.run_id;
        ELSIF TG_TABLE_NAME='agent_portfolio_synthesis_budget_reservations' THEN
          SELECT model_config_id INTO selected FROM agent_portfolio_synthesis_runs WHERE id=NEW.run_id;
        ELSE
          SELECT model_config_id INTO selected FROM portfolio_decision_runs WHERE id=NEW.run_id;
        END IF;
        SELECT * INTO m FROM agent_model_configs WHERE id=selected;
        IF astra_day IS DISTINCT FROM coalesce(m.model_id='gpt-6.3-astra',false)
           OR (astra_day AND (m.version IS DISTINCT FROM NEW.pricing_version
               OR public.nexus_sol_model_profile_valid(m) IS NOT TRUE))
        THEN RAISE EXCEPTION 'ROUTINE_BUDGET_SCOPE_INVALID' USING ERRCODE='23514'; END IF;
        RETURN NEW;
      END $$""")
    for table in _GUARDED_TABLES:
        op.execute(f"""CREATE TRIGGER nexus_astra_reservation_guard BEFORE INSERT ON public.{table}
          FOR EACH ROW EXECUTE FUNCTION public.nexus_astra_reservation_guard()""")


def downgrade() -> None:
    _lock()
    if op.get_bind().scalar(
        text("SELECT EXISTS(SELECT FROM public.routine_budget_scopes WHERE daily_limit=43)")
    ):
        raise RuntimeError("ASTRA_BUDGET_DOWNGRADE_HAS_BINDINGS")
    for table in _GUARDED_TABLES:
        op.execute(f"DROP TRIGGER nexus_astra_reservation_guard ON public.{table}")
    op.execute("DROP FUNCTION public.nexus_astra_reservation_guard()")
    _change_guards(forward=False)
    op.execute("DROP FUNCTION public.nexus_native_budget_day_compatible(date,numeric)")
    op.execute("DROP FUNCTION public.nexus_native_budget_limit(text)")
