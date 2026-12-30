-- Identify the original slot by its immutable request identity.  This function
-- neither allocates credits nor treats a diagnostic code as proof of zero cost.
CREATE FUNCTION public.routine_budget_successor_source(
    owner_scope uuid, target_cycle uuid, final_check boolean
) RETURNS uuid LANGUAGE plpgsql STABLE STRICT SET search_path=pg_catalog,public AS $function$
DECLARE
    g routine_budget_scopes;
    b agent_paper_candidate_batches;
    m agent_model_configs;
    c agent_paper_cycles;
    prior_cycle agent_paper_cycles;
    r manual_paper_requests;
    e manual_paper_request_events;
    started audit_events;
    effects audit_events;
    scheduled idempotency_records;
    manual_claim idempotency_records;
    result_event agent_paper_cycle_events;
    prev_hash text;
    preparing_hash text;
    prev_time timestamptz;
    step integer := 0;
    slot_key text;
    manual_slot text;
    profile jsonb;
    request_base jsonb;
    expected jsonb;
    empty_result jsonb := jsonb_build_object(
        'strategy_decision_id',NULL,'portfolio_synthesis_output_id',NULL,
        'batch_id',NULL,'order_ids','[]'::jsonb,'replayed',false);
BEGIN
    SELECT * INTO g FROM routine_budget_scopes WHERE id=owner_scope AND day_is_session;
    IF NOT FOUND THEN RETURN NULL; END IF;
    SELECT * INTO b FROM agent_paper_candidate_batches
        WHERE id=g.batch_id AND account_id=g.account_id;
    IF NOT FOUND THEN RETURN NULL; END IF;
    SELECT * INTO c FROM agent_paper_cycles t
        WHERE t.id=target_cycle AND t.account_id=g.account_id AND t.candidate_batch_id=b.id
          AND t.universe_snapshot_id=b.universe_snapshot_id AND t.execution_locked
          AND t.formal_budget_binding_id IS NULL
          AND t.decision_price_policy_id='4d24df4a-b510-541b-8a6a-fe7db5afaac4'
          AND t.execution_price_policy_id='cf525f07-4e55-5f84-a839-60d845819ec5'
          AND t.decision_session=g.budget_day AND t.execution_session=g.budget_day
          AND (t.decision_time AT TIME ZONE 'UTC')::date=g.budget_day
          AND t.decision_slot_at>=g.slot+interval '5 minutes'
          AND t.decision_time>=t.decision_slot_at
          AND (final_check OR pg_xact_status(t.xmin::text::xid8)='in progress')
          AND EXISTS (SELECT FROM exchange_calendar_sessions cs
              WHERE cs.calendar_authority_id=g.calendar_id AND cs.session=g.budget_day
                AND cs.created_at<=g.created_at AND cs.market_open_at<=g.slot
                AND t.decision_time<cs.market_close_at);
    IF NOT FOUND THEN RETURN NULL; END IF;
    SELECT * INTO m FROM agent_model_configs
        WHERE id=g.model_id AND pricing_available_at<=c.decision_time
          AND c.decision_time<pricing_expires_at;
    IF NOT FOUND THEN RETURN NULL; END IF;

    SELECT req.* INTO r FROM manual_paper_requests req
        JOIN manual_paper_request_events a ON a.request_id=req.id
        WHERE a.status='active' AND a.cycle_id=c.id AND req.account_id=g.account_id
          AND req.mode='research_and_paper' AND req.contract_version=1
          AND req.candidate_batch_id=b.id AND req.batch_hash=b.batch_hash
          AND req.model_config_id=m.id AND req.model_hash=m.config_hash
          AND req.requested_at>=g.slot+interval '5 minutes' AND req.requested_at<=c.decision_slot_at;
    IF NOT FOUND THEN RETURN NULL; END IF;
    expected := jsonb_build_object('contract','manual_paper_v1','account_id',g.account_id,
                                  'candidate_batch_id',b.id,'mode',r.mode);
    IF r.request_hash IS DISTINCT FROM encode(sha256(convert_to(
        nexus_mixed_receipt_canonical(expected),'UTF8')),'hex') THEN RETURN NULL; END IF;

    -- The original active event remains the authority after normal completion.
    -- Hash the same UTC datetime.isoformat() bytes used by manual_request.py.
    prev_time := r.requested_at;
    FOR e IN SELECT * FROM manual_paper_request_events
        WHERE request_id=r.id AND (NOT final_check OR sequence<=3) ORDER BY sequence LOOP
        step := step+1;
        IF e.sequence<>step OR e.occurred_at<prev_time OR (CASE step
            WHEN 1 THEN e.status='queued' AND e.code='MANUAL_REQUEST_QUEUED'
                AND e.occurred_at=r.requested_at AND e.cycle_id IS NULL
            WHEN 2 THEN e.status='preparing' AND e.code='MANUAL_PREPARATION_STARTED'
                AND e.occurred_at=c.decision_slot_at AND e.cycle_id IS NULL
            WHEN 3 THEN e.status='active' AND e.code='MANUAL_CYCLE_CREATED'
                AND e.occurred_at>=c.decision_time AND e.cycle_id=c.id
            ELSE false END) IS NOT TRUE THEN RETURN NULL; END IF;
        expected := jsonb_build_object('request_id',r.id,'request_hash',r.request_hash,
            'sequence',step,'status',e.status,'code',e.code,'cycle_id',e.cycle_id,
            'occurred_at',replace(to_char(e.occurred_at AT TIME ZONE 'UTC',
                'YYYY-MM-DD"T"HH24:MI:SS.US'),'.000000','')||'+00:00','previous',prev_hash);
        IF e.event_hash IS DISTINCT FROM encode(sha256(convert_to(
            nexus_mixed_receipt_canonical(expected),'UTF8')),'hex') THEN RETURN NULL; END IF;
        IF step=2 THEN preparing_hash := e.event_hash; END IF;
        prev_hash := e.event_hash;
        prev_time := e.occurred_at;
    END LOOP;
    IF step<3 THEN RETURN NULL; END IF;

    -- Both journal entries are append-only and bound to this exact preparation.
    SELECT * INTO started FROM audit_events
        WHERE action='paper.manual_preparation.execution_started'
          AND payload->>'request_id'=r.id::text AND actor_id='local-host:manual-preparation'
          AND schema_version='manual_preparation_execution_v1' AND occurred_at>=c.decision_slot_at
          AND payload->>'account_id'=g.account_id::text AND payload->>'request_hash'=r.request_hash
          AND payload->>'preparing_hash'=preparing_hash AND payload->>'producer_revision' ~ '^[0-9a-f]{40}$'
          AND jsonb_typeof(payload->'producer_pid')='number' AND payload->>'producer_pid' ~ '^[1-9][0-9]*$';
    IF NOT FOUND THEN RETURN NULL; END IF;
    SELECT * INTO effects FROM audit_events
        WHERE action='paper.manual_preparation.effects_possible'
          AND actor_id=started.actor_id AND schema_version=started.schema_version
          AND event_seq>started.event_seq AND occurred_at>=started.occurred_at
          AND payload=jsonb_build_object('request_id',r.id,'account_id',g.account_id,
                                        'execution_id',started.id);
    IF NOT FOUND OR (SELECT count(*) FROM audit_events
        WHERE action IN ('paper.manual_preparation.execution_started',
                         'paper.manual_preparation.effects_possible',
                         'paper.manual_preparation.unknown_accepted')
          AND payload->>'request_id'=r.id::text)<>2 THEN RETURN NULL; END IF;

    profile := jsonb_build_object('formal_stage_capacity',true,
        'formal_model_config_id',m.id,'formal_model_hash',m.config_hash);
    PERFORM 1 FROM agent_paper_cycle_events
        WHERE cycle_id=c.id AND sequence=1 AND from_status IS NULL AND to_status='prepared'
          AND occurred_at=c.decision_time AND result_code='CYCLE_PREPARED'
          AND fact_ids=profile||jsonb_build_object('manual_request_id',r.id,
              'manual_mode',r.mode,'manual_execution_id',started.id);
    IF NOT FOUND THEN RETURN NULL; END IF;

    -- Reproduce both trigger hashes, including the client key and exact slot.
    slot_key := to_char(g.slot AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS')||'+00:00';
    manual_slot := replace(to_char(c.decision_slot_at AT TIME ZONE 'UTC',
        'YYYY-MM-DD"T"HH24:MI:SS.US'),'.000000','')||'+00:00';
    request_base := profile||jsonb_build_object('account_id',g.account_id,
        'decision_session',to_char(g.budget_day,'YYYY-MM-DD'),
        'source_policy_id',c.decision_price_policy_id,
        'candidate_batch_id',b.id,'candidate_batch_hash',b.batch_hash);
    SELECT * INTO manual_claim FROM idempotency_records
        WHERE actor_id='local-agent-paper-schwab:'||g.account_id::text
          AND route='agent-paper-explicit-manual-v1' AND idempotency_key=r.id::text
          AND schema_version='agent_paper_explicit_manual_v1' AND formal_budget_binding_id IS NULL
          AND created_at BETWEEN effects.occurred_at AND c.decision_time;
    IF NOT FOUND THEN RETURN NULL; END IF;
    expected := request_base||jsonb_build_object('schema',manual_claim.route,
        'decision_slot_at',manual_slot,'trigger_mode','manual',
        'manual_request_id',r.id,'manual_mode',r.mode,'manual_execution_id',started.id,
        'client_idempotency_hash',encode(sha256(convert_to('manual-entry:'||r.id::text,'UTF8')),'hex'));
    IF manual_claim.request_hash IS DISTINCT FROM encode(sha256(convert_to(
        nexus_mixed_receipt_canonical(expected),'UTF8')),'hex') THEN RETURN NULL; END IF;
    IF final_check OR manual_claim.response_payload IS DISTINCT FROM '{}'::jsonb THEN
        SELECT * INTO result_event FROM agent_paper_cycle_events
            WHERE cycle_id=c.id AND sequence=2 AND from_status='prepared'
              AND to_status='researching' AND result_code='RESEARCH_JOBS_PREPARED'
              AND jsonb_typeof(fact_ids->'research_run_ids')='array';
        IF NOT FOUND OR result_event.fact_ids->'research_run_ids'='[]'::jsonb
            OR manual_claim.response_payload IS DISTINCT FROM jsonb_build_object(
                'outcome','completed','result',empty_result||jsonb_build_object(
                    'cycle_id',c.id,'status',result_event.to_status,'result_code',result_event.result_code,
                    'research_run_ids',result_event.fact_ids->'research_run_ids'))
        THEN RETURN NULL; END IF;
    END IF;

    -- created_at dates the reservation, not the eventual failure. The failed
    -- receipt must already be committed, even when finalized after 10:05.
    SELECT * INTO scheduled FROM idempotency_records s
        WHERE s.actor_id=manual_claim.actor_id AND s.route='agent-paper-schwab-trigger-v2'
          AND s.schema_version='agent_paper_schwab_trigger_v2' AND s.idempotency_key=slot_key
          AND s.formal_budget_binding_id IS NULL AND s.created_at>=g.slot
          AND s.created_at<g.slot+interval '5 minutes'
          AND greatest(b.created_at,m.created_at,m.pricing_available_at)<=s.created_at
          AND pg_xact_status(s.xmin::text::xid8) IS DISTINCT FROM 'in progress';
    IF NOT FOUND OR EXISTS (SELECT FROM audit_events
        WHERE action='paper.scheduled_unknown.accepted' AND (payload->>'claim_id'=scheduled.id::text
           OR (payload->>'account_id'=g.account_id::text AND payload->>'decision_slot_at'=slot_key)))
    THEN RETURN NULL; END IF;
    expected := request_base||jsonb_build_object('schema',scheduled.route,'decision_slot_at',slot_key,
        'client_idempotency_hash',encode(sha256(convert_to('agent-paper-loop:'||slot_key,'UTF8')),'hex'));
    IF scheduled.request_hash IS DISTINCT FROM encode(sha256(convert_to(
        nexus_mixed_receipt_canonical(expected),'UTF8')),'hex') THEN RETURN NULL; END IF;

    SELECT * INTO prior_cycle FROM agent_paper_cycles
        WHERE account_id=g.account_id AND decision_slot_at=g.slot;
    IF NOT FOUND THEN
        IF scheduled.response_payload->>'error_code' IN (
            'AGENT_PAPER_SCHEDULED_SLOT_MISSED','AGENT_PAPER_PROVIDER_CAPACITY_EXCEEDED',
            'RISK_INPUT_REQUIRED','SCHWAB_L1_FRESHNESS_UNPROVEN','SCHWAB_L1_INCOMPLETE')
           AND scheduled.response_payload=jsonb_build_object('outcome','failed',
               'error_code',scheduled.response_payload->>'error_code')
        THEN RETURN scheduled.id; END IF;
        RETURN NULL;
    END IF;

    -- Both cycle paths share the same immutable prepared profile.
    IF prior_cycle.formal_budget_binding_id IS NOT NULL OR NOT prior_cycle.execution_locked
        OR (prior_cycle.candidate_batch_id,prior_cycle.universe_snapshot_id,prior_cycle.portfolio_id,
            prior_cycle.decision_session,prior_cycle.execution_session,
            prior_cycle.decision_price_policy_id,prior_cycle.execution_price_policy_id)
            IS DISTINCT FROM (b.id,b.universe_snapshot_id,c.portfolio_id,g.budget_day,g.budget_day,
                              c.decision_price_policy_id,c.execution_price_policy_id)
        OR prior_cycle.decision_time<scheduled.created_at
        OR prior_cycle.decision_time>=g.slot+interval '5 minutes'
        OR NOT EXISTS (SELECT FROM agent_paper_cycle_events WHERE cycle_id=prior_cycle.id
            AND sequence=1 AND from_status IS NULL AND to_status='prepared'
            AND result_code='CYCLE_PREPARED' AND occurred_at=prior_cycle.decision_time
            AND fact_ids=profile)
        OR EXISTS (SELECT FROM manual_paper_request_events WHERE cycle_id=prior_cycle.id)
    THEN RETURN NULL; END IF;
    SELECT * INTO result_event FROM agent_paper_cycle_events
        WHERE cycle_id=prior_cycle.id AND sequence=2 AND from_status='prepared'
          AND occurred_at=prior_cycle.decision_time;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF result_event.to_status='researching' AND result_event.result_code='RESEARCH_JOBS_PREPARED' THEN
        -- Dispatch eligibility and release of every original reservation are
        -- proved independently. The trigger receipt still names the first pool.
        IF scheduled.response_payload=jsonb_build_object(
            'outcome','completed','result',empty_result||jsonb_build_object('cycle_id',prior_cycle.id,
                'status',result_event.to_status,'result_code',result_event.result_code,
                'research_run_ids',result_event.fact_ids->'research_run_ids'))
            AND public.routine_budget_uncalled(owner_scope,prior_cycle.id,r.requested_at)
        THEN RETURN scheduled.id; END IF;
        RETURN NULL;
    END IF;

    -- The other path must have stopped before admission of even one run.
    IF result_event.to_status<>'unavailable' OR (
        result_event.result_code IN ('RISK_INPUT_REQUIRED','AGENT_PAPER_PROVIDER_CAPACITY_EXCEEDED')
            AND result_event.fact_ids='{}'::jsonb OR result_event.result_code='RESEARCH_ADMISSION_UNAVAILABLE'
            AND result_event.fact_ids->'admission_failure_version'='1'::jsonb
            AND result_event.fact_ids-'admission_failure_version'-'failure_phase'-'failure_code'
                -'failure_instrument_id'='{}'::jsonb) IS NOT TRUE
        OR scheduled.response_payload IS DISTINCT FROM jsonb_build_object(
        'outcome','completed','result',empty_result||jsonb_build_object('cycle_id',prior_cycle.id,
            'status',result_event.to_status,'result_code',result_event.result_code,
            'research_run_ids','[]'::jsonb)) THEN RETURN NULL; END IF;

    -- Run-backed reservations, observations and jobs cannot exist without a
    -- run. Check independent links too, so an empty response alone never pays.
    IF EXISTS (SELECT FROM agent_paper_cycle_events WHERE cycle_id=prior_cycle.id AND sequence>2)
        OR EXISTS (SELECT FROM research_stage_scope WHERE cycle_id=prior_cycle.id)
        OR EXISTS (SELECT FROM agent_portfolio_synthesis_runs WHERE cycle_id=prior_cycle.id)
        OR EXISTS (SELECT FROM strategy_decisions WHERE agent_paper_cycle_id=prior_cycle.id)
        OR EXISTS (SELECT FROM agent_research_runs ar JOIN data_snapshots ds ON ds.id=ar.data_snapshot_id
            WHERE ar.idempotency_key LIKE 'agent-paper:'||prior_cycle.id::text||':%'
               OR ds.payload#>>'{agent_paper_context,cycle_id}'=prior_cycle.id::text)
    THEN RETURN NULL; END IF;
    RETURN scheduled.id;
END
$function$;
