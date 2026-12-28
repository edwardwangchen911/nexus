"""One UTC ledger and a mutually exclusive, subscription-only Astra route."""

from alembic import op
from sqlalchemy import text

revision = "0162_sdk_astra_budget"
down_revision = "0161_sdk_astra_output"
branch_labels = None
depends_on = None

_SCOPE = "routine_budget_scope_guard()"
_OWNER = "routine_budget_owner_valid(uuid,text,uuid,numeric)"
_INCREMENT = "routine_budget_increment_valid(date,uuid,uuid,uuid,uuid,numeric,uuid)"
_RESERVE = "nexus_astra_reservation_guard()"
_FROZEN = (
    "public.nexus_sol_frozen_price_valid(owner_model.id,owner_at, CASE WHEN owner_task="
    "'synthesis' THEN (SELECT created_at FROM public.agent_portfolio_synthesis_runs WHERE "
    "id=owner_run) ELSE (SELECT created_at FROM public.agent_research_runs WHERE id=owner_run) END)"
)
# Keep all existing owner, calendar, task, funding and price predicates on paid days.
# SDK days are a strict subset of the three-share routine scope, never a second allowance.
_REWRITES = (
    (
        _SCOPE,
        "OR m.id IS NULL OR NOT coalesce(nexus_sol_model_profile_valid(m),false)",
        """OR m.id IS NULL OR (p.id IS NOT NULL AND p.maximum=0)
        OR (CASE WHEN NEW.maximum=0 THEN
             p.id IS NOT NULL OR NEW.daily_limit<>43 OR NOT NEW.day_is_session
             OR public.nexus_sdk_astra_profile_valid(m) IS NOT TRUE
           ELSE NOT coalesce(nexus_sol_model_profile_valid(m),false) END)""",
    ),
    (
        _SCOPE,
        "OR public.nexus_sol_paid_price_status(m.id,clock_timestamp(),NULL)<>'ok'",
        """OR (CASE WHEN NEW.maximum=0 THEN
             NOT (m.pricing_available_at<=NEW.created_at AND clock_timestamp()<m.pricing_expires_at)
           ELSE public.nexus_sol_paid_price_status(m.id,clock_timestamp(),NULL)<>'ok' END)""",
    ),
    (
        _OWNER,
        "IF owner_model.id IS NULL OR NOT coalesce(nexus_sol_model_profile_valid(owner_model),false)",
        """IF owner_model.id IS NULL OR (CASE WHEN g.maximum=0 THEN
             owner_model.id<>g.model_id OR owner_maximum<>0 OR g.daily_limit<>43
             OR public.nexus_sdk_astra_profile_valid(owner_model) IS NOT TRUE
           ELSE NOT coalesce(nexus_sol_model_profile_valid(owner_model),false) END)""",
    ),
    (
        _OWNER,
        "OR NOT " + _FROZEN,
        """OR (CASE WHEN g.maximum=0 THEN NOT (
              owner_model.created_at<=owner_at AND owner_model.pricing_available_at<=owner_at
              AND owner_at<owner_model.pricing_expires_at)
           ELSE NOT """
        + _FROZEN
        + " END)",
    ),
    (
        _OWNER,
        "AND route.platform_binding IS NOT NULL AND route.kind='formal'",
        """AND ((g.maximum>0 AND route.platform_binding IS NOT NULL)
              OR (g.maximum=0 AND route.platform_binding IS NULL))
            AND route.kind='formal'""",
    ),
    (
        _INCREMENT,
        "AND rt.scope_id=i.id AND rt.platform_binding IS NOT NULL",
        """AND rt.scope_id=i.id AND ((maximum>0 AND rt.platform_binding IS NOT NULL)
              OR (maximum=0 AND rt.platform_binding IS NULL
                  AND public.nexus_sdk_astra_profile_valid(m) IS TRUE))""",
    ),
    (
        _RESERVE,
        "IF astra_day IS DISTINCT FROM coalesce(m.model_id='gpt-6.3-astra',false)",
        """IF EXISTS(SELECT FROM routine_budget_scopes WHERE budget_day=d AND maximum=0) THEN
          IF NOT astra_day OR d IS DISTINCT FROM (clock_timestamp() AT TIME ZONE 'UTC')::date
             OR TG_TABLE_NAME NOT IN ('agent_daily_budget_reservations',
                                      'agent_portfolio_synthesis_budget_reservations')
             OR NEW.reserved_usd IS DISTINCT FROM 0 OR NEW.state IS DISTINCT FROM 'reserved'
             OR NEW.pricing_version IS DISTINCT FROM m.version
             OR public.nexus_sdk_astra_profile_valid(m) IS NOT TRUE
             OR NOT (m.pricing_available_at<=clock_timestamp() AND clock_timestamp()<m.pricing_expires_at)
             OR NOT EXISTS(SELECT FROM routine_budget_scopes
                           WHERE budget_day=d AND maximum=0 AND model_id=m.id)
          THEN RAISE EXCEPTION 'ROUTINE_BUDGET_SCOPE_INVALID' USING ERRCODE='23514'; END IF;
          RETURN NEW;
        END IF;
        IF astra_day IS DISTINCT FROM coalesce(m.model_id='gpt-6.3-astra',false)""",
    ),
)


def _lock() -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    op.execute("SELECT pg_advisory_xact_lock(hashtext('agent-budget:accounting'))")
    op.execute(
        "LOCK TABLE public.routine_budget_scopes,public.routine_budget_credits,"
        "public.agent_daily_budget_reservations,public.agent_portfolio_synthesis_budget_reservations,"
        "public.portfolio_decision_budget_reservations IN ACCESS EXCLUSIVE MODE"
    )


def _rewrite(*, forward: bool) -> None:
    db = op.get_bind()
    for signature, old, new in _REWRITES:
        before, after = (old, new) if forward else (new, old)
        definition = db.scalar(
            text("SELECT pg_get_functiondef(to_regprocedure(:signature))"),
            {"signature": f"public.{signature}"},
        )
        if (
            not isinstance(definition, str)
            or definition.count(before) != 1
            or (forward and new in definition)
        ):
            raise RuntimeError(f"SDK_ASTRA_BUDGET_PREDECESSOR_INVALID {signature}")
        db.exec_driver_sql(definition.replace(before, after))
    scope = "(maximum>0 OR (maximum=0 AND daily_limit=43))" if forward else "maximum>0"
    credit = "maximum>=0" if forward else "maximum>0"
    op.execute(f"""ALTER TABLE public.routine_budget_scopes
      DROP CONSTRAINT routine_budget_scopes_check,
      ADD CONSTRAINT routine_budget_scopes_check CHECK ({scope} AND maximum<=daily_limit)""")
    op.execute(f"""ALTER TABLE public.routine_budget_credits
      DROP CONSTRAINT routine_budget_credits_maximum_check,
      ADD CONSTRAINT routine_budget_credits_maximum_check CHECK ({credit})""")


_TABLES = (
    "routine_budget_scopes",
    "agent_daily_budget_reservations",
    "agent_portfolio_synthesis_budget_reservations",
)


def upgrade() -> None:
    _lock()
    _rewrite(forward=True)
    # Neither a preview nor a stand-alone scope can bind an SDK day. At commit
    # all credits must also pass routine_budget_complete's original owner proof.
    op.execute("""CREATE FUNCTION public.nexus_sdk_astra_budget_complete() RETURNS trigger
      LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
      BEGIN
        IF TG_TABLE_NAME='routine_budget_scopes' THEN
          IF NEW.maximum=0 AND (
            NOT EXISTS(SELECT FROM routine_budget_credits
                       WHERE budget_day=NEW.budget_day AND scope_id=NEW.id AND maximum=0)
            OR (SELECT count(*) FROM audit_events a
                 WHERE a.actor_id='research-monitor'
                   AND a.action='research.routine_budget.sdk_subscription'
                   AND a.schema_version='sdk_astra_subscription_v1'
                   AND a.occurred_at=NEW.created_at
                   AND a.payload->>'proof_sha256' ~ '^[0-9a-f]{64}$'
                   AND a.payload=jsonb_build_object('scope_id',NEW.id::text,
                          'proof_sha256',a.payload->>'proof_sha256'))<>1)
          THEN RAISE EXCEPTION 'SDK_ASTRA_BUDGET_UNPROVEN'; END IF;
        ELSIF EXISTS(SELECT FROM routine_budget_scopes
                     WHERE budget_day=NEW.business_date AND maximum=0)
           AND NOT EXISTS(SELECT FROM routine_budget_credits c
                WHERE c.budget_day=NEW.business_date AND c.run_id=NEW.run_id AND c.maximum=0
                AND (c.task='synthesis')=(TG_TABLE_NAME='agent_portfolio_synthesis_budget_reservations'))
        THEN RAISE EXCEPTION 'SDK_ASTRA_OWNER_UNPROVEN'; END IF;
        RETURN NEW;
      END $$""")
    for table in _TABLES:
        op.execute(f"""CREATE CONSTRAINT TRIGGER sdk_astra_budget_complete
            AFTER INSERT ON public.{table} DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW EXECUTE FUNCTION public.nexus_sdk_astra_budget_complete()""")


def downgrade() -> None:
    _lock()
    op.execute("""DO $$ BEGIN
      IF EXISTS(SELECT FROM public.routine_budget_scopes WHERE maximum=0)
      THEN RAISE EXCEPTION 'SDK_ASTRA_BUDGET_DOWNGRADE_FORBIDDEN'; END IF;
    END $$""")
    for table in _TABLES:
        op.execute(f"DROP TRIGGER sdk_astra_budget_complete ON public.{table}")
    op.execute("DROP FUNCTION public.nexus_sdk_astra_budget_complete()")
    _rewrite(forward=False)
