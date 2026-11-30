"""Authorize one off-session pure Sol owner, while preserving the shared budget."""

from alembic import op
from sqlalchemy import text

revision = "0142_off_session_single_sol"
down_revision = "0141_sol_price_authority"
branch_labels = None
depends_on = None

_CONSTRAINT = "contract_version_valid"
_ALLOW_V7 = " OR (contract_version = 7)"
_MANIFEST_BOUNDARY = "\n        OR EXISTS(\n          SELECT 1 FROM research_request_members x"
_MANIFEST_V7 = """
        OR (r.contract_version=7 AND NOT EXISTS (
          SELECT FROM research_request_members x
          JOIN agent_research_runs a ON a.id=x.run_id
          JOIN data_snapshots s ON s.id=x.data_snapshot_id
          JOIN research_stage_route rt ON rt.run_id=a.id AND rt.job_id=x.job_id
          JOIN agent_daily_budget_reservations b ON b.run_id=a.id
          JOIN routine_budget_scopes g ON g.budget_day=b.business_date
          JOIN agent_paper_candidate_batches bs ON bs.id=r.candidate_batch_id
          WHERE x.manifest_id=m.id AND m.member_count=1 AND x.ordinal=0
            AND bs.account_id=r.account_id AND x.instrument_id=ANY(bs.candidate_instrument_ids)
            AND x.instrument_id::text=r.research_profile#>>'{single_sol,instrument_id}'
            AND a.actor_id='local-off-session-single-sol-v1'
            AND a.idempotency_key='off-session-single-sol:'||r.id::text||':'||x.instrument_id::text
            AND s.source='nexus_research_only' AND s.schema_version='research_only_v2'
            AND rt.kind='independent' AND rt.scope_id=r.id AND rt.platform_binding IS NOT NULL
            AND b.reserved_usd=a.reserved_cost_usd AND b.reserved_usd=g.maximum
            AND b.pricing_version=a.pricing_version
            AND g.account_id=r.account_id
            AND g.model_id=r.model_config_id AND g.batch_id=r.candidate_batch_id
            AND g.budget_day::text=r.research_profile#>>'{single_sol,budget_day}'
            AND g.calendar_id::text=r.research_profile#>>'{single_sol,calendar_id}'
            AND NOT EXISTS (SELECT FROM routine_budget_credits c WHERE c.run_id=a.id)))"""
_ROUTE_TAIL = (
    "AND r.idempotency_key='single-monitor-sol:'||q.id::text||':'||m.instrument_id::text))))"
)
_ROUTE_V7 = (
    _ROUTE_TAIL[:-3]
    + """ OR
 (q.contract_version=7 AND q.mode='research_only' AND f.member_count=1 AND m.ordinal=0
 AND m.instrument_id::text=q.research_profile#>>'{single_sol,instrument_id}'
 AND r.actor_id='local-off-session-single-sol-v1'
 AND r.idempotency_key='off-session-single-sol:'||q.id::text||':'||m.instrument_id::text))))"""
)


def _replace(name: str, before: str, after: str) -> None:
    conn = op.get_bind()
    definition = conn.scalar(
        text("SELECT pg_get_functiondef(to_regprocedure(:name))"), {"name": f"public.{name}()"}
    )
    if not isinstance(definition, str) or definition.count(before) != 1:
        raise RuntimeError("OFF_SESSION_SOL_SCHEMA_PREDECESSOR_INVALID")
    conn.exec_driver_sql(definition.replace(before, after))


def _owner_functions(*, forward: bool) -> None:
    for name, old, new in (
        (
            "nexus_research_manifest_complete",
            "r.contract_version IN (2,4,5)",
            "r.contract_version IN (2,4,5,7)",
        ),
        (
            "nexus_research_manifest_complete",
            "r.contract_version IN (4,5,6)",
            "r.contract_version IN (4,5,6,7)",
        ),
        ("nexus_research_manifest_complete", _MANIFEST_BOUNDARY, _MANIFEST_V7 + _MANIFEST_BOUNDARY),
        ("research_stage_route_guard", _ROUTE_TAIL, _ROUTE_V7),
    ):
        _replace(name, old if forward else new, new if forward else old)


def _request_constraint(*, forward: bool) -> None:
    expression = op.get_bind().scalar(
        text("""SELECT pg_get_expr(conbin,conrelid)
      FROM pg_constraint WHERE conrelid='public.manual_paper_requests'::regclass
      AND conname='ck_manual_paper_requests_contract_version_valid'""")
    )
    if not isinstance(expression, str):
        raise RuntimeError("OFF_SESSION_SOL_SCHEMA_PREDECESSOR_INVALID")
    if forward:
        expression = f"({expression}{_ALLOW_V7})"
    else:
        if not expression.endswith(_ALLOW_V7 + ")"):
            raise RuntimeError("OFF_SESSION_SOL_SCHEMA_PREDECESSOR_INVALID")
        expression = expression[1 : -len(_ALLOW_V7) - 1]
    op.drop_constraint(_CONSTRAINT, "manual_paper_requests", type_="check")
    op.create_check_constraint(_CONSTRAINT, "manual_paper_requests", expression)


def upgrade() -> None:
    _request_constraint(forward=True)
    op.execute("""CREATE UNIQUE INDEX uq_off_session_single_sol_account
      ON public.manual_paper_requests(account_id) WHERE contract_version=7""")
    op.execute("""CREATE FUNCTION public.off_session_sol_window(checked timestamptz)
    RETURNS TABLE(calendar_id uuid, deadline timestamptz, day_is_session boolean)
    LANGUAGE sql STABLE SET search_path=pg_catalog,public AS $$
      WITH dates AS (
        SELECT (checked AT TIME ZONE 'UTC')::date AS utc_day,
               (checked AT TIME ZONE 'America/New_York')::date AS ny_day
      ), authority AS (
        SELECT a.*,d.utc_day,d.ny_day FROM exchange_calendar_authorities a CROSS JOIN dates d
        WHERE a.exchange='XNYS' AND a.completeness_status='complete'
          AND a.range_start<=d.ny_day AND a.range_end>=d.ny_day
          AND a.created_at<=checked AND a.published_at<=checked
        ORDER BY a.published_at DESC,a.id DESC LIMIT 1
      )
      SELECT a.id,LEAST(upcoming.market_open_at,
          ((a.utc_day+1)::timestamp AT TIME ZONE 'UTC')-interval '1 microsecond'),
        EXISTS (SELECT FROM exchange_calendar_sessions s
          WHERE s.calendar_authority_id=a.id AND s.session=a.utc_day AND s.created_at<=checked
            AND s.market_open_at<=((a.utc_day+time '10:00') AT TIME ZONE 'America/New_York')
            AND s.market_close_at>((a.utc_day+time '10:00') AT TIME ZONE 'America/New_York'))
      FROM authority a JOIN LATERAL (
        SELECT s.session,s.market_open_at,s.market_close_at FROM exchange_calendar_sessions s
        WHERE s.calendar_authority_id=a.id AND s.session>=a.ny_day AND s.created_at<=checked
          AND s.market_open_at>checked
        ORDER BY s.market_open_at,s.session LIMIT 1
      ) upcoming ON true
      WHERE a.range_start<=LEAST(a.utc_day,a.ny_day)
        AND a.range_end>=GREATEST(a.utc_day,a.ny_day,upcoming.session)
        AND NOT EXISTS (SELECT FROM exchange_calendar_sessions s
          WHERE s.calendar_authority_id=a.id AND s.created_at<=checked
            AND ((s.market_open_at<=checked AND checked<s.market_close_at)
              OR (s.session<>upcoming.session AND s.market_open_at<upcoming.market_close_at
                  AND upcoming.market_open_at<s.market_close_at)))
    $$""")
    op.execute("""CREATE FUNCTION public.off_session_single_sol_request_guard() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
    DECLARE bound jsonb; checked timestamptz; utc_day date;
    BEGIN
      IF NEW.contract_version<>7 THEN RETURN NEW; END IF;
      checked := clock_timestamp();
      utc_day := (checked AT TIME ZONE 'UTC')::date;
      bound := NEW.research_profile->'single_sol';
      IF (
        NEW.mode='research_only' AND NEW.research_profile->>'runtime_mode'='responses'
        AND NEW.research_profile->>'daily_limit_usd'='13'
        AND jsonb_typeof(bound)='object'
        AND bound ?& ARRAY['instrument_id','selection_hash','budget_day','calendar_id','deadline',
          'history_policy','scheduled_proof','preparation_proof','admission_policy','authorization_scope']
        AND bound-ARRAY['instrument_id','selection_hash','budget_day','calendar_id','deadline',
          'history_policy','scheduled_proof','preparation_proof','admission_policy','authorization_scope']='{}'::jsonb
        AND bound->>'history_policy'='single_sol_original_acceptances_v1'
        AND bound->>'authorization_scope'='off_session_single_sol_once_v1'
        AND bound->>'admission_policy'='off_session_shared_budget_v1'
        AND bound->>'selection_hash' ~ '^[0-9a-f]{64}$'
        AND COALESCE(bound->>'scheduled_proof','') ~ '^([0-9a-f]{64})?$'
        AND COALESCE(bound->>'preparation_proof','') ~ '^([0-9a-f]{64})?$'
        AND bound->>'budget_day'=utc_day::text AND (NEW.requested_at AT TIME ZONE 'UTC')::date=utc_day
        AND NEW.requested_at<=checked
        AND bound->>'deadline' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{6})?Z$'
        AND EXISTS (SELECT FROM routine_budget_scopes g
          JOIN agent_paper_candidate_batches b ON b.id=g.batch_id
          JOIN public.off_session_sol_window(checked) w ON w.calendar_id=g.calendar_id
          WHERE g.budget_day=utc_day AND g.daily_limit=13 AND g.day_is_session=w.day_is_session
            AND g.account_id=NEW.account_id AND g.batch_id=NEW.candidate_batch_id
            AND g.model_id=NEW.model_config_id AND g.calendar_id::text=bound->>'calendar_id'
            AND b.batch_hash=NEW.batch_hash AND EXISTS (SELECT FROM unnest(b.candidate_instrument_ids) AS x(id)
                WHERE x.id::text=bound->>'instrument_id')
            AND w.deadline>checked AND w.deadline=(bound->>'deadline')::timestamptz)
      ) IS NOT TRUE THEN
        RAISE EXCEPTION 'OFF_SESSION_SOL_REQUEST_BINDING_INVALID' USING ERRCODE='23514';
      END IF;
      RETURN NEW;
    END $$""")
    op.execute("""CREATE TRIGGER off_session_single_sol_request_guard
      BEFORE INSERT ON public.manual_paper_requests FOR EACH ROW
      EXECUTE FUNCTION public.off_session_single_sol_request_guard()""")
    _owner_functions(forward=True)


def downgrade() -> None:
    op.execute("LOCK TABLE public.manual_paper_requests IN SHARE ROW EXCLUSIVE MODE NOWAIT")
    op.execute("""DO $$ BEGIN
      IF EXISTS(SELECT FROM public.manual_paper_requests WHERE contract_version=7)
      THEN RAISE EXCEPTION 'OFF_SESSION_SOL_DOWNGRADE_FORBIDDEN'; END IF;
    END $$""")
    _owner_functions(forward=False)
    op.execute("DROP TRIGGER off_session_single_sol_request_guard ON public.manual_paper_requests")
    op.execute("DROP FUNCTION public.off_session_single_sol_request_guard()")
    op.execute("DROP FUNCTION public.off_session_sol_window(timestamptz)")
    op.execute("DROP INDEX public.uq_off_session_single_sol_account")
    _request_constraint(forward=False)
