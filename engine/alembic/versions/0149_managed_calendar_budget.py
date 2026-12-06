"""Keep former budget writers outside the managed startup calendar contract."""

from alembic import op

revision = "0149_managed_calendar_budget"
down_revision = "0148_sec_object_probe_hold"
branch_labels = None
depends_on = None


def _fence_schema_admission() -> None:
    # Normal writers take the shared form before checking their exact head. Keep
    # the exclusive lock until Alembic publishes the version in this transaction.
    op.execute("""
        DO $$
        DECLARE previous_timeout text := current_setting('lock_timeout');
        BEGIN
            IF previous_timeout = '0' OR previous_timeout::interval > interval '5 seconds' THEN
                PERFORM set_config('lock_timeout', '5s', true);
            END IF;
            PERFORM pg_advisory_xact_lock(
                hashtextextended('nexus:intraday-schema-admission:v1', 0)
            );
            PERFORM set_config('nexus.schema_admission_previous_lock_timeout',
                               previous_timeout, true);
        END $$;
    """)


def upgrade() -> None:
    _fence_schema_admission()
    op.execute("""
        CREATE FUNCTION public.nexus_sol_portfolio_cycle(owner_cycle uuid)
        RETURNS boolean LANGUAGE sql STABLE SET search_path=pg_catalog,public AS $$
            SELECT EXISTS(
                SELECT FROM public.agent_paper_cycle_events e
                JOIN public.agent_model_configs m ON m.id = CASE
                    WHEN e.fact_ids->>'formal_model_config_id' ~
                        '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
                    THEN (e.fact_ids->>'formal_model_config_id')::uuid
                END
                WHERE e.cycle_id=owner_cycle AND e.sequence=1
                  AND e.result_code='CYCLE_PREPARED'
                  AND e.fact_ids->'formal_stage_capacity'='true'::jsonb
                  AND (m.version LIKE 'platform-sol-business-v1-%'
                       OR m.platform_profile->>'contract'='platform-sol-business-v1')
            ) OR EXISTS(
                SELECT FROM public.research_stage_route r
                WHERE r.scope_id=owner_cycle AND r.kind='formal'
                  AND r.platform_binding->>'transport'='platform_responses'
            )
        $$
    """)
    op.execute("""
        CREATE FUNCTION public.nexus_require_sol_portfolio_writer() RETURNS void
        LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
        DECLARE head text := (SELECT version_num FROM public.alembic_version);
        BEGIN
            IF head IS NULL OR current_setting('nexus.sol_portfolio_writer',true)
                 IS DISTINCT FROM 'sol-portfolio-v1:' || head || ':' || pg_current_xact_id()::text
            THEN RAISE EXCEPTION 'SOL_PORTFOLIO_WRITER_SCHEMA_MISMATCH' USING ERRCODE='23514';
            END IF;
        END $$
    """)
    op.execute("""
        CREATE FUNCTION public.nexus_sol_portfolio_resume_claim_guard() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
        BEGIN
            IF NEW.actor_id ~
                '^local-agent-paper-schwab-resume:[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
            THEN
                IF public.nexus_sol_portfolio_cycle(split_part(NEW.actor_id, ':', 2)::uuid)
                THEN PERFORM public.nexus_require_sol_portfolio_writer();
                END IF;
            END IF;
            RETURN NULL;
        END $$
    """)
    op.execute("""
        CREATE FUNCTION public.nexus_sol_portfolio_run_writer_guard() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
        BEGIN
            IF NEW.pricing_version LIKE 'platform-sol-business-v1-%'
                OR public.nexus_sol_portfolio_cycle(NEW.cycle_id)
                OR EXISTS(
                    SELECT FROM public.agent_model_configs m WHERE m.id=NEW.model_config_id
                        AND (m.version LIKE 'platform-sol-business-v1-%'
                             OR m.platform_profile->>'contract'='platform-sol-business-v1')
                )
            THEN PERFORM public.nexus_require_sol_portfolio_writer();
            END IF;
            RETURN NEW;
        END $$
    """)
    # Match the old writer's claim-before-run table lock order. AFTER INSERT
    # leaves an original ON CONFLICT DO NOTHING replay available.
    op.execute("""
        CREATE TRIGGER nexus_sol_portfolio_resume_claim_writer
        AFTER INSERT ON public.idempotency_records FOR EACH ROW
        WHEN (NEW.route='agent-paper-schwab-resume-v1'
              AND NEW.schema_version='agent_paper_schwab_resume_v1')
        EXECUTE FUNCTION public.nexus_sol_portfolio_resume_claim_guard()
    """)
    op.execute("""
        CREATE TRIGGER nexus_sol_portfolio_run_writer
        BEFORE INSERT ON public.agent_portfolio_synthesis_runs FOR EACH ROW
        EXECUTE FUNCTION public.nexus_sol_portfolio_run_writer_guard()
    """)
    _restore_lock_timeout()


def _restore_lock_timeout() -> None:
    op.execute("""
        SELECT set_config('lock_timeout',
                          current_setting('nexus.schema_admission_previous_lock_timeout'), true)
    """)


def downgrade() -> None:
    _fence_schema_admission()
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM public.audit_events
                WHERE action = 'research.routine_budget.managed_calendar'
                   OR schema_version = 'routine_managed_calendar_v1'
            ) THEN
                RAISE EXCEPTION 'ROUTINE_BUDGET_MANAGED_CALENDAR_DOWNGRADE_BLOCKED';
            END IF;
        END $$;
    """)
    op.execute("DROP TRIGGER nexus_sol_portfolio_resume_claim_writer ON public.idempotency_records")
    op.execute(
        "DROP TRIGGER nexus_sol_portfolio_run_writer ON public.agent_portfolio_synthesis_runs"
    )
    op.execute("DROP FUNCTION public.nexus_sol_portfolio_resume_claim_guard()")
    op.execute("DROP FUNCTION public.nexus_sol_portfolio_run_writer_guard()")
    op.execute("DROP FUNCTION public.nexus_require_sol_portfolio_writer()")
    op.execute("DROP FUNCTION public.nexus_sol_portfolio_cycle(uuid)")
    _restore_lock_timeout()
