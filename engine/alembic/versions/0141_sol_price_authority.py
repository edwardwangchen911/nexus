"""Use applicable Sol rates for future paid work and preserve original price bindings."""

from datetime import datetime

from alembic import op
from sqlalchemy import text

revision = "0141_sol_price_authority"
down_revision = "0140_sec_observation_only"
branch_labels = None
depends_on = None


_PREDICATES = (
    (
        "nexus_sol_native_route_guard()",
        "m.pricing_available_at<=clock_timestamp()\n"
        "            AND m.pricing_expires_at>=clock_timestamp()+interval '952 seconds'",
        "public.nexus_sol_paid_price_status(m.id,clock_timestamp(),r.created_at)='ok'",
    ),
    (
        "routine_budget_scope_guard()",
        "NOT(m.pricing_available_at<=NEW.created_at AND m.pricing_expires_at>NEW.created_at)",
        "public.nexus_sol_paid_price_status(m.id,clock_timestamp(),NULL)<>'ok'",
    ),
    (
        "routine_budget_owner_valid(uuid,text,uuid,numeric)",
        "NOT(owner_model.pricing_available_at<=owner_at AND owner_at<owner_model.pricing_expires_at)",
        "NOT public.nexus_sol_frozen_price_valid(owner_model.id,owner_at,"
        " CASE WHEN owner_task='synthesis' THEN"
        " (SELECT created_at FROM public.agent_portfolio_synthesis_runs WHERE id=owner_run)"
        " ELSE (SELECT created_at FROM public.agent_research_runs WHERE id=owner_run) END)",
    ),
    (
        "nexus_sol_formal_output_binding_valid(uuid,uuid)",
        "m.created_at<=c.decision_time AND m.pricing_available_at<=c.decision_time\n"
        "          AND c.decision_time<m.pricing_expires_at",
        "public.nexus_sol_frozen_price_valid(m.id,c.decision_time,r.created_at)",
    ),
)


def _replace(signature: str, before: str, after: str) -> None:
    definition = op.get_bind().scalar(
        text("SELECT pg_get_functiondef(to_regprocedure(:signature))"),
        {"signature": f"public.{signature}"},
    )
    if not isinstance(definition, str) or definition.count(before) != 1:
        raise RuntimeError(f"SOL_PRICE_AUTHORITY_PREDECESSOR_INVALID {signature}")
    op.execute(definition.replace(before, after))


def upgrade() -> None:
    cutover = op.get_bind().scalar(text("SELECT clock_timestamp()"))
    if not isinstance(cutover, datetime) or cutover.utcoffset() is None:
        raise RuntimeError("SOL_PRICE_AUTHORITY_CLOCK_INVALID")
    op.execute(f"""
        CREATE FUNCTION public.nexus_sol_price_policy_cutover() RETURNS timestamptz
        LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,public AS $$
          SELECT '{cutover.isoformat()}'::timestamptz
        $$
    """)
    op.execute("""
        CREATE INDEX ix_sol_official_price_authority ON public.audit_events
            (occurred_at DESC,event_seq DESC)
          WHERE actor_id='local:platform-profile' AND action='platform.sol_standard_price_checked'
            AND schema_version='sol_official_prices_v1'
    """)
    op.execute("""
        CREATE INDEX ix_sol_registered_price_authority ON public.audit_events
            ((payload->>'model_config_id'))
          WHERE actor_id='local:platform-profile' AND action='platform.sol_profile_registered'
            AND schema_version='platform-sol-business-v1'
    """)
    op.execute("""
        CREATE FUNCTION public.nexus_sol_lock_price_publication() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
        BEGIN
          IF NOT pg_try_advisory_xact_lock(hashtextextended('nexus:sol-price-publication',0))
          THEN RAISE EXCEPTION 'SOL_PRICE_PUBLICATION_BUSY' USING ERRCODE='55P03'; END IF;
          RETURN NEW;
        END $$;
    """)
    op.execute("""
        CREATE TRIGGER sol_price_publication_guard BEFORE INSERT ON public.audit_events
        FOR EACH ROW WHEN (
             NEW.actor_id='local:platform-profile'
         AND NEW.action='platform.sol_standard_price_checked'
         AND NEW.schema_version='sol_official_prices_v1'
        ) EXECUTE FUNCTION public.nexus_sol_lock_price_publication()
    """)
    op.execute("""
        CREATE FUNCTION public.nexus_sol_paid_price_status(
            selected uuid, checked_at timestamptz, owner_created_at timestamptz
        ) RETURNS text LANGUAGE plpgsql STABLE SET search_path=pg_catalog,public AS $$
        DECLARE m public.agent_model_configs; registered jsonb; quote jsonb;
                short_rate jsonb; quote_at timestamptz; live_at timestamptz:=clock_timestamp();
        BEGIN
          SELECT * INTO m FROM public.agent_model_configs WHERE id=selected;
          IF m.id IS NULL OR checked_at IS NULL OR NOT public.nexus_sol_model_profile_valid(m)
             OR m.created_at>checked_at OR m.pricing_available_at>checked_at
             OR owner_created_at>checked_at
          THEN RETURN 'PLATFORM_PRICE_SOURCE_MISSING'; END IF;

          registered:=m.platform_profile->'price_record';
          SELECT payload,occurred_at INTO quote,quote_at FROM public.audit_events
          WHERE actor_id='local:platform-profile' AND action='platform.sol_standard_price_checked'
            AND schema_version='sol_official_prices_v1'
            AND payload->>'failure_code' IS DISTINCT FROM 'SOL_PRICE_SOURCE_UNAVAILABLE'
          ORDER BY occurred_at DESC,event_seq DESC LIMIT 1;
          IF quote IS NOT NULL THEN
            IF quote_at>live_at OR quote->>'failure_code' IS NOT NULL OR
               quote->>'source_url' IS DISTINCT FROM
                 'https://developers.openai.com/api/docs/pricing.md' OR
               quote->>'source_sha256' IS DISTINCT FROM
                 encode(sha256(convert_to(quote->>'source_document','UTF8')),'hex') OR
               quote->>'source_document' IS NULL
            THEN RETURN 'PLATFORM_PRICE_SCOPE_UNCONFIRMED'; END IF;
            short_rate:=quote->'prices'->'short_context';
            IF EXISTS(SELECT 1 FROM unnest(ARRAY['input','output','cached_input','cache_write_30m'])
                AS k WHERE coalesce(short_rate->>k,'') !~ '^(0|[1-9][0-9]{0,11})([.][0-9]{1,6})?$')
            THEN RETURN 'PLATFORM_PRICE_SCOPE_UNCONFIRMED'; END IF;
            IF (short_rate->>'input')::numeric<>(registered->>'ordinary_input_usd_per_million')::numeric
               OR (short_rate->>'output')::numeric<>(registered->>'output_usd_per_million')::numeric
               OR (short_rate->>'cached_input')::numeric<>(registered->>'cache_read_usd_per_million')::numeric
               OR (short_rate->>'cache_write_30m')::numeric<>(registered->>'cache_write_30m_usd_per_million')::numeric
            THEN RETURN 'PLATFORM_PRICE_CHANGED'; END IF;
          ELSIF NOT EXISTS(SELECT 1 FROM public.audit_events
             WHERE actor_id='local:platform-profile' AND action='platform.sol_profile_registered'
               AND schema_version='platform-sol-business-v1' AND occurred_at<=live_at
               AND payload->>'model_config_id'=m.id::text AND payload->>'config_hash'=m.config_hash
               AND payload->>'source_evidence_sha256'=registered->>'source_evidence_sha256')
          THEN RETURN 'PLATFORM_PRICE_SOURCE_MISSING'; END IF;
          RETURN 'ok';
        END $$
    """)
    op.execute("""
        CREATE FUNCTION public.nexus_sol_frozen_price_valid(
            selected uuid, decision_at timestamptz, owner_created_at timestamptz
        ) RETURNS boolean LANGUAGE sql STABLE SET search_path=pg_catalog,public AS $$
          SELECT EXISTS(SELECT FROM public.agent_model_configs m WHERE m.id=selected
            AND public.nexus_sol_model_profile_valid(m)
            AND m.created_at<=decision_at AND m.pricing_available_at<=decision_at
            AND (owner_created_at>=public.nexus_sol_price_policy_cutover()
                 OR decision_at<m.pricing_expires_at))
        $$
    """)
    for signature, before, after in _PREDICATES:
        _replace(signature, before, after)


def downgrade() -> None:
    # Once the new schema has bound native work, rollback uses a compatible image.
    # A downgrade would restore older proof readers for those newer owners.
    op.execute("""
        LOCK TABLE research_stage_route, routine_budget_scopes, agent_portfolio_synthesis_runs
          IN SHARE ROW EXCLUSIVE MODE NOWAIT
    """)
    op.execute("""
        DO $$ BEGIN
          IF EXISTS (SELECT FROM research_stage_route route JOIN agent_research_runs r
                        ON r.id=route.run_id WHERE route.platform_binding IS NOT NULL
                        AND r.created_at>=nexus_sol_price_policy_cutover())
             OR EXISTS (SELECT FROM routine_budget_scopes WHERE created_at>=nexus_sol_price_policy_cutover())
             OR EXISTS (SELECT FROM agent_portfolio_synthesis_runs s JOIN agent_model_configs m
                          ON m.id=s.model_config_id WHERE m.platform_profile IS NOT NULL
                          AND s.created_at>=nexus_sol_price_policy_cutover())
          THEN RAISE EXCEPTION 'SOL_PRICE_AUTHORITY_DOWNGRADE_FORBIDDEN'; END IF;
        END $$;
    """)
    for signature, before, after in reversed(_PREDICATES):
        _replace(signature, after, before)
    op.execute("DROP TRIGGER sol_price_publication_guard ON public.audit_events")
    op.execute("DROP FUNCTION public.nexus_sol_lock_price_publication()")
    op.execute("DROP FUNCTION public.nexus_sol_frozen_price_valid(uuid,timestamptz,timestamptz)")
    op.execute("DROP FUNCTION public.nexus_sol_paid_price_status(uuid,timestamptz,timestamptz)")
    op.execute("DROP FUNCTION public.nexus_sol_price_policy_cutover()")
    op.execute("DROP INDEX public.ix_sol_registered_price_authority")
    op.execute("DROP INDEX public.ix_sol_official_price_authority")
