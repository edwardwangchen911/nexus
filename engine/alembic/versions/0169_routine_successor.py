"""Bind a failed slot's unused tasks to one new, complete manual pool."""

from pathlib import Path

from alembic import op
from sqlalchemy import text

revision = "0169_routine_successor"
down_revision = "0168_formal_manifest"
branch_labels = None
depends_on = None

# Keep the existing price, model, route, snapshot, reservation and task checks
# for both paths. Never adopt a historical manual owner during lazy initialization.
_ANCHOR = "          IF owner_task='synthesis' AND EXISTS ("
_BOUND = (
    """          IF owner_maximum>0 AND owner_task<>'increment' AND EXISTS (
            SELECT FROM routine_budget_successions x
            JOIN (SELECT scope_id,run_id,task FROM routine_budget_credits
                  UNION ALL SELECT scope_id,run_id,task FROM routine_budget_replacements) k
              ON k.scope_id=x.scope_id
            WHERE x.scope_id=owner_scope AND k.run_id=owner_run AND k.task=owner_task
              AND (owner_task='synthesis' OR EXISTS (
                SELECT FROM research_stage_route rt WHERE rt.run_id=owner_run AND rt.scope_id=x.cycle_id))
          ) THEN
            SELECT x.cycle_id INTO c FROM routine_budget_successions x
            JOIN routine_budget_scopes s ON s.id=x.scope_id
            WHERE x.scope_id=owner_scope AND s.model_id=owner_model.id
              AND s.maximum=owner_maximum AND s.maximum>0
              AND x.source_claim_id=public.routine_budget_successor_source(s.id,x.cycle_id,true);
            IF c IS NULL THEN RETURN false; END IF;
          END IF;
"""
    + _ANCHOR
)


def _lock() -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    op.execute("LOCK TABLE public.routine_budget_credits IN SHARE ROW EXCLUSIVE MODE")


def _owner(forward: bool) -> None:
    conn = op.get_bind()
    original = conn.scalar(
        text("""SELECT pg_get_functiondef(
            'public.routine_budget_owner_valid(uuid,text,uuid,numeric)'::regprocedure)""")
    )
    old, new = (_ANCHOR, _BOUND) if forward else (_BOUND, _ANCHOR)
    if not original or original.count(old) != 1 or (forward and new in original):
        raise ValueError("UNEXPECTED_ROUTINE_BUDGET_OWNER")
    conn.exec_driver_sql(original.replace(old, new))


def upgrade() -> None:
    _lock()
    for name in ("0169_uncalled.sql", "0169_successor_source.sql"):
        source = Path(__file__).resolve().parents[1] / name
        op.get_bind().exec_driver_sql(source.read_text(encoding="utf-8"))
    op.execute("""CREATE TABLE public.routine_budget_successions (
        budget_day date PRIMARY KEY,
        scope_id uuid NOT NULL,
        source_claim_id uuid NOT NULL UNIQUE REFERENCES public.idempotency_records(id),
        manual_claim_id uuid NOT NULL UNIQUE REFERENCES public.idempotency_records(id),
        cycle_id uuid NOT NULL UNIQUE REFERENCES public.agent_paper_cycles(id),
        FOREIGN KEY(scope_id,budget_day) REFERENCES public.routine_budget_scopes(id,budget_day)
    )""")
    op.execute("""CREATE TRIGGER immutable BEFORE UPDATE OR DELETE
        ON public.routine_budget_successions FOR EACH ROW
        EXECUTE FUNCTION public.routine_budget_immutable()""")
    # Existing immutable credits stay intact, even when every old reservation
    # has been released. Only that path writes a one-to-one replacement.
    op.execute("""CREATE TABLE public.routine_budget_replacements (
        budget_day date NOT NULL REFERENCES public.routine_budget_successions(budget_day),
        scope_id uuid NOT NULL,
        task text NOT NULL CHECK (task LIKE 'research:%'),
        run_id uuid NOT NULL UNIQUE REFERENCES public.agent_research_runs(id),
        maximum numeric NOT NULL CHECK (maximum>0),
        PRIMARY KEY (budget_day,task),
        FOREIGN KEY (budget_day,task) REFERENCES public.routine_budget_credits(budget_day,task),
        FOREIGN KEY (scope_id,budget_day) REFERENCES public.routine_budget_scopes(id,budget_day)
    )""")
    op.execute("""CREATE TRIGGER immutable BEFORE UPDATE OR DELETE
        ON public.routine_budget_replacements FOR EACH ROW
        EXECUTE FUNCTION public.routine_budget_immutable()""")
    op.execute("""CREATE FUNCTION public.routine_budget_pin_claim()
        RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
        BEGIN
          IF EXISTS (SELECT FROM routine_budget_successions x WHERE x.source_claim_id=OLD.id
                     OR (x.manual_claim_id=OLD.id AND OLD.response_payload<>'{}'::jsonb))
          THEN RAISE EXCEPTION 'ROUTINE_BUDGET_CLAIM_IMMUTABLE'; END IF;
          IF TG_OP='DELETE' THEN RETURN OLD; END IF;
          RETURN NEW;
        END $$""")
    op.execute("""CREATE TRIGGER routine_budget_claim BEFORE UPDATE OR DELETE
        ON public.idempotency_records FOR EACH ROW
        WHEN (OLD.route IN ('agent-paper-schwab-trigger-v2','agent-paper-explicit-manual-v1'))
        EXECUTE FUNCTION public.routine_budget_pin_claim()""")
    # A committed claim must precede a fresh manual pool. The entire roster and
    # its routes exist only at commit, after finish_schwab_agent_paper_trigger.
    op.execute("""CREATE FUNCTION public.routine_budget_successor_complete()
        RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
        BEGIN
          IF TG_TABLE_NAME='routine_budget_replacements' THEN
            IF NOT EXISTS (
              SELECT FROM routine_budget_successions x
              JOIN research_stage_route rt ON rt.scope_id=x.cycle_id AND rt.run_id=NEW.run_id
              JOIN routine_budget_credits k ON k.budget_day=x.budget_day AND k.task=NEW.task
              JOIN agent_daily_budget_reservations rb ON rb.run_id=k.run_id AND rb.state='released'
              WHERE x.scope_id=NEW.scope_id AND x.budget_day=NEW.budget_day
                AND pg_xact_status(x.xmin::text::xid8)='in progress'
                AND k.scope_id=x.scope_id AND k.maximum=NEW.maximum AND k.run_id<>NEW.run_id
                AND routine_budget_owner_valid(x.scope_id,NEW.task,NEW.run_id,NEW.maximum)
            ) THEN RAISE EXCEPTION 'ROUTINE_BUDGET_REPLACEMENT_UNPROVEN'; END IF;
            RETURN NEW;
          END IF;
          IF NEW.source_claim_id IS DISTINCT FROM
              public.routine_budget_successor_source(NEW.scope_id,NEW.cycle_id,true)
            OR NOT EXISTS (
              SELECT FROM routine_budget_scopes s
              JOIN agent_paper_candidate_batches b ON b.id=s.batch_id
              JOIN agent_paper_cycles cy ON cy.id=NEW.cycle_id
              JOIN agent_paper_cycle_events e ON e.cycle_id=cy.id AND e.sequence=2
              JOIN manual_paper_request_events a ON a.cycle_id=cy.id AND a.status='active'
              JOIN idempotency_records t ON t.id=NEW.manual_claim_id
                AND t.actor_id='local-agent-paper-schwab:'||s.account_id::text
                AND t.route='agent-paper-explicit-manual-v1' AND t.idempotency_key=a.request_id::text
              WHERE s.id=NEW.scope_id AND s.budget_day=NEW.budget_day AND s.maximum>0
                AND pg_xact_status(cy.xmin::text::xid8)='in progress'
                AND e.from_status='prepared' AND e.to_status='researching'
                AND e.result_code='RESEARCH_JOBS_PREPARED'
                AND (SELECT array_agg(r.instrument_id ORDER BY r.instrument_id)=b.candidate_instrument_ids
                       AND jsonb_agg(r.id ORDER BY r.instrument_id)=e.fact_ids->'research_run_ids'
                       AND bool_and(k.run_id IS NOT NULL AND rt.kind='formal'
                           AND rt.platform_binding IS NOT NULL AND r.decision_time=cy.decision_time
                           AND r.model_config_id=s.model_id)
                     FROM research_stage_route rt JOIN agent_research_runs r ON r.id=rt.run_id
                     LEFT JOIN (SELECT * FROM routine_budget_credits
                                UNION ALL SELECT * FROM routine_budget_replacements) k
                       ON k.scope_id=s.id AND k.run_id=r.id
                       AND k.task='research:'||r.instrument_id::text AND k.maximum=s.maximum
                     WHERE rt.scope_id=cy.id)
            )
          THEN RAISE EXCEPTION 'ROUTINE_BUDGET_SUCCESSOR_UNPROVEN'; END IF;
          RETURN NEW;
        END $$""")
    op.execute("""CREATE CONSTRAINT TRIGGER routine_successor_complete AFTER INSERT
        ON public.routine_budget_successions DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION public.routine_budget_successor_complete()""")
    op.execute("""CREATE CONSTRAINT TRIGGER routine_replacement_complete AFTER INSERT
        ON public.routine_budget_replacements DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION public.routine_budget_successor_complete()""")
    _owner(True)


def downgrade() -> None:
    _lock()
    op.execute("LOCK TABLE public.routine_budget_successions IN ACCESS EXCLUSIVE MODE")
    op.execute("""DO $$ BEGIN IF EXISTS (SELECT FROM public.routine_budget_successions)
        THEN RAISE EXCEPTION 'ROUTINE_BUDGET_SUCCESSOR_DOWNGRADE_FORBIDDEN';
        END IF; END $$""")
    _owner(False)
    op.execute("DROP TRIGGER routine_budget_claim ON public.idempotency_records")
    op.execute("DROP FUNCTION public.routine_budget_pin_claim()")
    op.execute("DROP TABLE public.routine_budget_replacements, public.routine_budget_successions")
    op.execute("DROP FUNCTION public.routine_budget_successor_complete()")
    op.execute("DROP FUNCTION public.routine_budget_successor_source(uuid,uuid,boolean)")
    op.execute("DROP FUNCTION public.routine_budget_uncalled(uuid,uuid,timestamptz)")
