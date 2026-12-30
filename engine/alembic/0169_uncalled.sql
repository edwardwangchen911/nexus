-- Only whole pools cancelled before the first model authorization qualify.
-- Every old owner must remain provable. A zero balance alone cannot prove this.
CREATE FUNCTION public.routine_budget_uncalled(
    owner_scope uuid, prior_cycle uuid, cutoff timestamptz
) RETURNS boolean LANGUAGE sql STABLE STRICT SET search_path=pg_catalog,public AS $$
    SELECT EXISTS (
        SELECT FROM routine_budget_scopes g
        JOIN agent_paper_candidate_batches b ON b.id=g.batch_id
        JOIN agent_paper_cycle_events prep ON prep.cycle_id=prior_cycle AND prep.sequence=2
        JOIN agent_paper_cycle_events done ON done.cycle_id=prior_cycle AND done.sequence=3
        JOIN research_stage_scope sc ON sc.id=prior_cycle AND sc.cycle_id=prior_cycle
        WHERE g.id=owner_scope AND g.maximum>0
          AND done.from_status='researching' AND done.to_status='unavailable'
          AND done.result_code='RESEARCH_OUTPUT_NOT_ACTIONABLE'
          AND greatest(done.created_at,done.occurred_at)<=cutoff
          AND pg_xact_status(done.xmin::text::xid8) IS DISTINCT FROM 'in progress'
          AND NOT EXISTS (SELECT FROM agent_paper_cycle_events WHERE cycle_id=prior_cycle AND sequence>3)
          AND NOT EXISTS (SELECT FROM agent_portfolio_synthesis_runs WHERE cycle_id=prior_cycle)
          AND NOT EXISTS (SELECT FROM strategy_decisions WHERE agent_paper_cycle_id=prior_cycle)
          AND NOT EXISTS (SELECT FROM research_stage_member WHERE scope_id=prior_cycle)
          AND NOT EXISTS (SELECT FROM agent_research_runs r JOIN data_snapshots s ON s.id=r.data_snapshot_id
              WHERE (r.idempotency_key LIKE 'agent-paper:'||prior_cycle::text||':%'
                  OR s.payload#>>'{agent_paper_context,cycle_id}'=prior_cycle::text)
                AND NOT EXISTS (SELECT FROM research_stage_route WHERE scope_id=prior_cycle AND run_id=r.id))
          AND (SELECT array_agg(r.instrument_id ORDER BY r.instrument_id)=b.candidate_instrument_ids
                AND jsonb_agg(r.id ORDER BY r.instrument_id)=prep.fact_ids->'research_run_ids'
                AND bool_and((
                  rt.kind='formal' AND rt.platform_binding IS NOT NULL
                  AND r.model_config_id=g.model_id AND r.status='abstained' AND r.retry_count=0
                  AND (r.input_tokens,r.output_tokens,r.settled_cost_usd)=(0,0,0)
                  AND rb.state='released' AND rb.settled_usd IS NULL
                  AND rb.reserved_usd=g.maximum AND r.reserved_cost_usd=g.maximum
                  AND k.scope_id=g.id AND k.task='research:'||r.instrument_id::text
                  AND k.maximum=g.maximum AND k.budget_day=g.budget_day
                  AND routine_budget_owner_valid(g.id,k.task,r.id,k.maximum)
                  AND j.job_type='agent.paper.research' AND j.payload=jsonb_build_object('run_id',r.id)
                  AND j.scope_kind='instrument' AND j.scope_id=r.instrument_id::text
                  AND j.effective_at=r.decision_time AND j.status='skipped'
                  AND j.attempt_count=1 AND j.manual_retry_count=0 AND j.finished_at<=cutoff
                  AND j.last_error_code IS NULL AND a.error_code IS NULL
                  AND a.outcome=j.status AND a.attempt_no=1 AND a.finished_at=j.finished_at
                  AND a.worker_id=l.worker_id AND a.lease_token=l.lease_token AND a.fence_token=l.fence_token
                  AND a.started_at=l.acquired_at AND l.acquired_at<=l.heartbeat_at
                  AND l.heartbeat_at<=j.finished_at AND j.finished_at<l.expires_at
                  AND ((j.result_code='MANUAL_UNUSED_RESEARCH_CANCELLED'
                        AND a.worker_id='manual-cancel:'||prior_cycle::text
                        AND o.payload='{"reason":"manual_unused_research_cancelled"}'::jsonb)
                    OR (j.result_code='AGENT_ABSTAINED' AND sc.stopped
                        AND o.payload='{"reason":"model_research_stopped"}'::jsonb))
                  AND o.sequence=1 AND o.status='abstained' AND o.role IS NULL
                  AND o.prompt_hash IS NULL AND (o.intent IS NULL OR o.intent='null'::jsonb) AND o.created_at<=cutoff
                  AND o.content_hash=encode(sha256(convert_to(nexus_mixed_receipt_canonical(
                    jsonb_build_object('status',o.status,'role',NULL,'payload',o.payload,'intent',NULL)),
                    'UTF8')),'hex')
                  AND (SELECT (array_agg(e.state ORDER BY e.sequence)::text[]=ARRAY['prepared','abstained']
                         OR (j.result_code='MANUAL_UNUSED_RESEARCH_CANCELLED'
                           AND array_agg(e.state ORDER BY e.sequence)::text[]=ARRAY['abstained']))
                        AND min(e.sequence)=1 AND max(e.sequence)=count(*)
                        AND bool_and(e.created_at<=cutoff AND
                        ((e.state='prepared' AND e.details='{}'::jsonb)
                         OR (e.state='abstained' AND e.details=o.payload))
                        AND e.event_hash=encode(sha256(convert_to(nexus_mixed_receipt_canonical(
                          jsonb_build_object('state',e.state,'details',e.details)),'UTF8')),'hex'))
                       FROM agent_research_events e WHERE e.run_id=r.id)
                  AND NOT EXISTS (SELECT FROM research_stage_member WHERE run_id=r.id OR job_id=j.id)
                  AND NOT EXISTS (SELECT FROM research_stage_authorization WHERE run_id=r.id)
                  AND NOT EXISTS (SELECT FROM research_stage_observation WHERE run_id=r.id)
                  AND NOT EXISTS (SELECT FROM research_stage_verification WHERE run_id=r.id)
                  AND NOT EXISTS (SELECT FROM research_stage_cleanup WHERE run_id=r.id)
                  AND NOT EXISTS (SELECT FROM research_stage_terminal WHERE run_id=r.id)
                ) IS TRUE)
              FROM research_stage_route rt
              JOIN agent_research_runs r ON r.id=rt.run_id
              LEFT JOIN routine_budget_credits k ON k.run_id=r.id
              LEFT JOIN agent_daily_budget_reservations rb ON rb.run_id=r.id
              LEFT JOIN jobs j ON j.id=rt.job_id
              LEFT JOIN job_attempts a ON a.job_id=j.id
              LEFT JOIN job_leases l ON l.job_id=j.id
              LEFT JOIN agent_research_outputs o ON o.run_id=r.id
              WHERE rt.scope_id=prior_cycle)
    )
$$;
