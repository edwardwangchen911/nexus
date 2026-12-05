"""Validate complete daily membership when an unsubmitted batch lacks material."""

from alembic import op

revision = "0147_sec_daily_batch_partition"
down_revision = "0146_sec_handset_receipt"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE FUNCTION public.nexus_daily_partition_missing_batch(batch uuid, cutoff timestamptz)
        RETURNS boolean LANGUAGE plpgsql STABLE SET search_path=pg_catalog,public AS $$
        BEGIN
            IF NOT EXISTS (
                SELECT FROM research_monitor_batches b
                WHERE b.id=batch AND greatest(b.created_at,b.checked_at,b.sealed_at)<=cutoff
            ) OR NOT EXISTS (
                SELECT FROM research_monitor_triggers t WHERE t.batch_id=batch
            ) OR EXISTS (
                SELECT FROM research_monitor_triggers t WHERE t.batch_id=batch
                AND (t.status NOT IN ('pending','blocked') OR t.research_run_id IS NOT NULL)
            ) OR EXISTS (
                SELECT FROM research_monitor_increments i WHERE i.batch_id=batch
            ) OR EXISTS (
                SELECT FROM data_snapshots m WHERE m.source='nexus_monitor_batch_inputs'
                AND m.provider_object_id=batch::text
                AND greatest(m.created_at,m.available_at,m.received_at,m.observed_at)<=cutoff
            ) THEN RETURN false;
            END IF;
            PERFORM public.nexus_monitor_validate_batch_readonly(batch);
            RETURN true;
        END $$;
    """)
    # The existing 088 disposition covers exactly these original execution facts.
    # Freeze its verified digest here for the database check. The application also
    # independently verifies the original disposition before compiling a partition.
    op.execute("""
        CREATE FUNCTION public.nexus_daily_partition_closed_batch(batch uuid, cutoff timestamptz)
        RETURNS boolean LANGUAGE plpgsql VOLATILE
        SET search_path=pg_catalog,public SET timezone='UTC' AS $$
        DECLARE
            original_run CONSTANT uuid := '01a1ef15-3481-73ba-9379-7e7c3b034c38';
            original_job CONSTANT uuid := '01a1ef15-3487-7aab-9918-84cb793a7e7a';
            proof_digest CONSTANT text :=
                'b5c07e08d3026d80607a4686fda8fc01045e5188b44ea10faf7fc52ccde764ca';
            account uuid;
            facts_count integer;
            facts_digest text;
        BEGIN
            SELECT b.account_id INTO account FROM research_monitor_batches b WHERE b.id=batch;
            IF NOT FOUND THEN RETURN false; END IF;
            -- The audit read must use a fresh statement snapshot after taking the lock.
            IF NOT pg_try_advisory_xact_lock_shared(hashtextextended(
                'nexus:original-monitor-disposition:'||account::text||':'||original_run::text,0
            )) THEN RETURN false; END IF;
            IF EXISTS (
                SELECT FROM research_monitor_triggers t WHERE t.batch_id=batch
                AND t.research_run_id IS DISTINCT FROM original_run
            ) OR NOT EXISTS (
                SELECT FROM audit_events a
                WHERE a.action='research.monitor.original_occupancy_accepted'
                AND a.actor_id='local-monitor-occupancy-disposition'
                AND a.schema_version='monitor_original_occupancy_v1'
                AND greatest(a.created_at,a.occurred_at)<=cutoff
                AND a.payload=jsonb_build_object(
                    'account_id',account::text, 'run_id',original_run::text,
                    'job_id',original_job::text, 'proof_hash',proof_digest
                )
            ) OR (
                SELECT count(*) FROM audit_events a
                WHERE a.action IN ('research.monitor.original_occupancy_accepted',
                                   'research.monitor.original_occupancy_revoked')
                AND a.payload->>'run_id'=original_run::text
            )<>1 THEN RETURN false;
            END IF;

            SELECT count(*),min(facts.digest) INTO facts_count,facts_digest FROM (
                SELECT b.business_date, l.id AS lease_id,
                           encode(sha256(convert_to(jsonb_build_object(
                               'increment', to_jsonb(i), 'owner', to_jsonb(m),
                               'trigger', to_jsonb(q), 'binding', to_jsonb(f), 'day_claim', to_jsonb(d),
                               'run', to_jsonb(r), 'job', to_jsonb(j), 'attempt', to_jsonb(a),
                               'lease', to_jsonb(l), 'route', to_jsonb(v), 'scope', to_jsonb(s),
                               'terminal', to_jsonb(t), 'budget', to_jsonb(b), 'model', to_jsonb(p),
                               'failure', to_jsonb(e),
                               'outputs', (SELECT jsonb_agg(to_jsonb(x) ORDER BY x.sequence)
                                           FROM agent_research_outputs x WHERE x.run_id=i.run_id),
                               'events', (SELECT jsonb_agg(to_jsonb(x) ORDER BY x.sequence)
                                          FROM agent_research_events x WHERE x.run_id=i.run_id)
                           )::text, 'UTF8')), 'hex') AS digest
                    FROM research_monitor_increments i
                    JOIN research_monitor_triggers q ON q.id=i.trigger_id AND q.research_run_id=i.run_id
                    JOIN sec_event_research_bindings f ON f.trigger_id=q.id AND f.batch_id=i.batch_id
                    JOIN sec_auto_increment_day_claims d ON d.run_id=i.run_id AND d.increment_id=i.id
                      AND d.account_id=i.account_id AND d.instrument_id=i.instrument_id
                      AND d.session_date=i.session_date
                    JOIN agent_research_runs r ON r.id=i.run_id AND r.instrument_id=i.instrument_id
                    JOIN jobs j ON j.id=i.job_id
                    JOIN job_attempts a ON a.job_id=j.id AND a.attempt_no=1
                    JOIN job_leases l ON l.job_id=j.id
                    JOIN research_stage_member m ON m.run_id=i.run_id AND m.scope_id=i.id AND m.job_id=j.id
                    JOIN research_stage_scope s ON s.id=m.scope_id AND s.increment_id=i.id
                    JOIN research_stage_route v ON v.run_id=i.run_id AND v.scope_id=i.id AND v.job_id=j.id
                    JOIN research_stage_terminal t ON t.run_id=i.run_id
                    JOIN agent_daily_budget_reservations b ON b.run_id=i.run_id
                    JOIN agent_model_configs p ON p.id=r.model_config_id AND p.config_hash=r.model_hash
                    JOIN audit_events e ON e.event_hash='1e94891e78981fcf0c6d3c022dc41d63b0fc60a84cb2dd5c46268d1901663221'
                    WHERE i.run_id=original_run AND i.job_id=original_job AND i.batch_id=batch
                      AND q.account_id=i.account_id AND q.instrument_id=i.instrument_id
                      AND q.status='admitted' AND f.account_id=i.account_id AND f.instrument_id=i.instrument_id
                      AND r.status='failed' AND r.retry_count=0 AND r.settled_cost_usd IS NULL
                      AND r.input_tokens IS NULL AND r.output_tokens IS NULL
                      AND j.job_type='agent.paper.research' AND j.status='failed'
                      AND j.payload=jsonb_build_object('run_id', i.run_id::text)
                      AND j.attempt_count=1 AND j.max_attempts=1 AND j.manual_retry_count=0
                      AND a.outcome='failed' AND t.closed_at=j.finished_at AND l.expires_at<=cutoff
                      AND a.job_id=j.id AND a.worker_id=l.worker_id
                      AND a.lease_token=l.lease_token AND a.fence_token=l.fence_token
                      AND a.started_at=l.acquired_at AND a.finished_at=j.finished_at
                      AND l.acquired_at<=l.heartbeat_at AND l.heartbeat_at<=j.finished_at
                      AND j.finished_at<l.expires_at AND j.last_error_code=a.error_code
                      AND a.error_code IS NOT NULL
                      AND s.stopped AND v.kind='increment' AND v.platform_binding IS NOT NULL
                      AND NOT t.known AND cardinality(t.observed_stages)=0 AND t.evidence='[]'::jsonb
                      AND b.state='reserved' AND b.settled_usd IS NULL AND b.reserved_usd=2.12192
                      AND r.reserved_cost_usd=b.reserved_usd AND b.pricing_version=r.pricing_version
                      AND e.action='research.stage_failure' AND e.actor_id='research-stage-worker'
                      AND e.schema_version='research_stage_failure_v1'
                      AND e.payload->>'run_id'=i.run_id::text AND e.payload->>'job_id'=j.id::text
                      AND e.payload->>'failure_phase'='authorization'
                      AND e.payload->>'exception_kind'='protocol_rejected'
                      AND NOT EXISTS (SELECT FROM job_attempts x WHERE x.job_id=j.id AND x.attempt_no<>1)
                      AND NOT EXISTS (SELECT FROM research_stage_authorization x WHERE x.run_id=i.run_id)
                      AND NOT EXISTS (SELECT FROM research_stage_observation x WHERE x.run_id=i.run_id)
                      AND NOT EXISTS (SELECT FROM research_stage_verification x WHERE x.run_id=i.run_id)
                      AND NOT EXISTS (SELECT FROM research_stage_cleanup x WHERE x.run_id=i.run_id)
                      AND NOT EXISTS (SELECT FROM audit_events x WHERE x.action='research.stage_failure'
                                      AND x.payload->>'run_id'=i.run_id::text AND x.id<>e.id)
            ) facts;
            IF facts_count<>1 OR facts_digest IS DISTINCT FROM proof_digest
            THEN RETURN false; END IF;
            PERFORM public.nexus_monitor_validate_batch_readonly(batch);
            RETURN true;
        END $$;
    """)
    op.execute("""
        CREATE FUNCTION public.nexus_daily_partition_snapshot_guard() RETURNS trigger
        LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
        DECLARE
            c jsonb := NEW.payload#>'{agent_paper_context,pending_monitoring_v2}';
            p jsonb := c->'partition';
            omitted jsonb;
            stock uuid;
            account uuid;
            cutoff timestamptz;
            included uuid[];
            deferred uuid[] := ARRAY[]::uuid[];
            actual uuid[];
        BEGIN
            IF c IS NULL THEN RETURN NULL; END IF;
            stock := (c->>'instrument_id')::uuid;
            account := (c->>'account_id')::uuid;
            cutoff := (c->>'decision_time')::timestamptz;
            IF current_setting('transaction_isolation')<>'read committed'
            THEN RAISE EXCEPTION 'MONITOR_DAILY_PARTITION_ISOLATION_INVALID'; END IF;
            PERFORM pg_advisory_xact_lock(hashtextextended(
                'research-monitor:'||account::text||':'||stock::text,0
            ));
            SELECT ARRAY(SELECT (x->>'trigger_id')::uuid
                FROM jsonb_array_elements(c->'trigger_checks') x) INTO included;

            IF p IS NOT NULL THEN
                IF jsonb_typeof(p) IS DISTINCT FROM 'object'
                OR p-'version'-'deferred'<>'{}'::jsonb
                OR p->>'version' IS DISTINCT FROM 'daily_batch_partition_v1'
                OR jsonb_typeof(p->'deferred') IS DISTINCT FROM 'array'
                OR jsonb_array_length(p->'deferred') NOT BETWEEN 1 AND 31
                THEN RAISE EXCEPTION 'MONITOR_DAILY_PARTITION_INVALID'; END IF;

                FOR omitted IN SELECT value FROM jsonb_array_elements(p->'deferred') LOOP
                    IF jsonb_typeof(omitted) IS DISTINCT FROM 'object'
                    OR omitted-'batch_id'-'trigger_ids'-'reason'<>'{}'::jsonb
                    OR jsonb_typeof(omitted->'trigger_ids') IS DISTINCT FROM 'array'
                    OR jsonb_array_length(omitted->'trigger_ids') NOT BETWEEN 1 AND 32
                    OR NOT EXISTS (
                        SELECT FROM research_monitor_batches b
                        WHERE b.id=(omitted->>'batch_id')::uuid AND b.account_id=account
                        AND b.instrument_id=stock
                    )
                    OR (CASE omitted->>'reason'
                        WHEN 'MONITOR_CONTENT_MISSING' THEN public.nexus_daily_partition_missing_batch(
                            (omitted->>'batch_id')::uuid,cutoff)
                        WHEN 'MONITOR_ORIGINAL_REVIEW_UNAVAILABLE' THEN public.nexus_daily_partition_closed_batch(
                            (omitted->>'batch_id')::uuid,cutoff)
                        ELSE false
                    END) IS NOT TRUE
                    OR ARRAY(
                        SELECT x::uuid FROM jsonb_array_elements_text(omitted->'trigger_ids') x
                        ORDER BY x::uuid
                    ) IS DISTINCT FROM ARRAY(
                        SELECT t.id FROM research_monitor_triggers t
                        WHERE t.batch_id=(omitted->>'batch_id')::uuid ORDER BY t.id
                    )
                    THEN RAISE EXCEPTION 'MONITOR_DAILY_PARTITION_OMISSION_INVALID'; END IF;
                    deferred := deferred || ARRAY(
                        SELECT x::uuid FROM jsonb_array_elements_text(omitted->'trigger_ids') x
                    );
                END LOOP;
            END IF;

            SELECT ARRAY(
                SELECT t.id
                FROM research_monitor_triggers t
                JOIN research_monitor_checks ch ON ch.id=t.check_id
                WHERE t.account_id=account AND t.instrument_id=stock
                AND greatest(t.created_at,ch.created_at,ch.checked_at)<=cutoff
                AND (t.batch_id IS NOT NULL OR (
                    t.kind='price' AND t.research_run_id IS NULL
                    AND t.status IN ('pending','blocked')
                ))
                AND NOT EXISTS (
                    SELECT FROM sec_research_batch_supersessions s WHERE s.old_batch_id=t.batch_id
                )
                AND NOT EXISTS (
                    SELECT FROM research_monitor_daily_event_receipts r WHERE r.trigger_id=t.id
                )
                AND NOT EXISTS (
                    SELECT FROM research_monitor_daily_trigger_receipts r WHERE r.trigger_id=t.id
                )
                AND NOT EXISTS (
                    SELECT FROM research_monitor_mixed_event_receipts r WHERE r.trigger_id=t.id
                )
                ORDER BY t.id
            ) INTO actual;
            IF cardinality(actual) NOT BETWEEN 1 AND 32
            OR actual IS DISTINCT FROM ARRAY(
                SELECT x FROM unnest(included || deferred) x ORDER BY x
            )
            THEN RAISE EXCEPTION 'MONITOR_DAILY_PARTITION_MEMBERSHIP_INVALID'; END IF;
            RETURN NULL;
        END $$;
    """)
    op.execute("""
        CREATE CONSTRAINT TRIGGER trg_daily_partition_snapshot
        AFTER INSERT ON public.data_snapshots DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        WHEN (NEW.payload#>'{agent_paper_context,pending_monitoring_v2}' IS NOT NULL)
        EXECUTE FUNCTION public.nexus_daily_partition_snapshot_guard();
    """)


def downgrade() -> None:
    op.execute("LOCK TABLE public.data_snapshots IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (
                SELECT FROM public.data_snapshots
                WHERE payload#>'{agent_paper_context,pending_monitoring_v2,partition}' IS NOT NULL
            ) THEN RAISE EXCEPTION 'MONITOR_DAILY_PARTITION_COMPATIBLE_READER_REQUIRED'; END IF;
        END $$;
    """)
    op.execute("DROP TRIGGER trg_daily_partition_snapshot ON public.data_snapshots")
    op.execute("DROP FUNCTION public.nexus_daily_partition_snapshot_guard()")
    op.execute("DROP FUNCTION public.nexus_daily_partition_closed_batch(uuid,timestamptz)")
    op.execute("DROP FUNCTION public.nexus_daily_partition_missing_batch(uuid,timestamptz)")
