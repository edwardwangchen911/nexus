-- One New York session. Add -v elapsed=true to assess only fully elapsed slots before close. Use psql -X -v session_date=YYYY-MM-DD.
-- No identifiers, event data or balances. This tests saved facts only, never delivery.
\set ON_ERROR_STOP on
\set QUIET on
\if :{?elapsed}
\else
\set elapsed false
\endif
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL DateStyle = 'ISO, YMD';
SET LOCAL search_path = pg_catalog, public;
SET LOCAL statement_timeout = '10s';
SET LOCAL lock_timeout = '1s';
SET LOCAL idle_in_transaction_session_timeout = '15s';

WITH
request AS (
    SELECT CASE WHEN :'session_date' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
                THEN :'session_date'::date END AS day, :'elapsed'::boolean AS elapsed, interval '5 minutes' AS step
),
-- A later calendar cannot prove a past interval. Time bounds only bound the grid.
cal AS MATERIALIZED (
    SELECT greatest(a.created_at, a.published_at) AS published, s.created_at AS saved,
           s.market_open_at AS opens, s.market_close_at AS closes
    FROM request p JOIN exchange_calendar_authorities a
      ON p.day BETWEEN a.range_start AND a.range_end
    LEFT JOIN exchange_calendar_sessions s ON s.calendar_authority_id=a.id AND s.session=p.day
    WHERE a.exchange='XNYS' AND a.source='exchange_calendars' AND a.completeness_status='complete'
      AND greatest(a.created_at,a.published_at) <= current_timestamp
),
bounds AS (
    SELECT min(opens) AS start_at, max(closes) AS end_at
    FROM cal CROSS JOIN request
    WHERE published < closes AND saved < closes AND saved <= current_timestamp
      AND (opens AT TIME ZONE 'America/New_York')::date=day
      AND (closes AT TIME ZONE 'America/New_York')::date=day
      AND mod(extract(epoch FROM opens),300)=0 AND mod(extract(epoch FROM closes),300)=0
),
slots AS (
    SELECT t, t + step AS until_at,
           coalesce(v.ok,false) AS window_ok
    FROM bounds b CROSS JOIN request
    CROSS JOIN LATERAL generate_series(b.start_at,b.end_at-step,step) g(t)
    CROSS JOIN LATERAL (
        SELECT count(DISTINCT (opens,closes))=1
           AND bool_and(coalesce(saved<=t AND opens<=t AND t+step<=closes,false)) AS ok
        FROM cal WHERE published<=t
    ) v WHERE (elapsed OR b.end_at<=current_timestamp) AND t+step<=current_timestamp
),
rules AS MATERIALIZED (
    SELECT r.* FROM sec_monitor_rules r CROSS JOIN bounds b
    WHERE least(r.created_at,r.effective_at)<b.end_at AND EXISTS (SELECT 1 FROM slots)
),
states AS MATERIALIZED (
    SELECT s.* FROM sec_monitor_rule_states s JOIN rules r ON r.id=s.rule_id CROSS JOIN bounds b
    WHERE least(s.created_at,s.effective_at)<b.end_at
),
checks AS MATERIALIZED (
    SELECT c.* FROM sec_discovery_checks c JOIN rules r ON r.id=c.rule_id CROSS JOIN bounds b
    WHERE c.scheduled_at>=b.start_at AND c.scheduled_at<b.end_at
),
-- Same binding as api/durable_sec.py::_audited. Hash join a bounded set of facts.
facts(kind,id,at_time,binding) AS (
    SELECT 'sec_monitor_rules',r.id,r.created_at,to_jsonb(r)-'created_at' FROM rules r
    UNION ALL SELECT 'sec_monitor_rule_states',s.id,s.created_at,to_jsonb(s)-'created_at' FROM states s
    UNION ALL SELECT 'sec_discovery_checks',c.id,c.created_at,to_jsonb(c)-'created_at' FROM checks c
),
proof AS MATERIALIZED (
    SELECT f.kind,f.id,min(a.created_at) AS seen
    FROM facts f JOIN audit_events a ON a.occurred_at=f.at_time
      AND a.payload->>'table'=f.kind AND a.payload->>'row_id'=f.id::text
      AND a.payload->'binding'=f.binding
    WHERE a.actor_id='research-monitor' AND a.action='research.monitor.durable_fact'
      AND a.schema_version='durable_sec_v1'
      AND a.created_at<=current_timestamp AND f.at_time<=current_timestamp
    GROUP BY f.kind,f.id
),
history AS (
    SELECT s.*,p.seen,row_number() OVER w AS n,lag(state) OVER w AS prev,
           lag(s.effective_at) OVER w AS prev_at,lead(s.effective_at) OVER w AS next_at
    FROM states s LEFT JOIN proof p ON p.kind='sec_monitor_rule_states' AND p.id=s.id
    WINDOW w AS (PARTITION BY s.rule_id ORDER BY s.sequence)
),
validity AS (
    SELECT h.rule_id,bool_and(h.seen IS NOT NULL AND h.created_at=h.effective_at
           AND h.sequence=h.n-1 AND CASE WHEN h.n=1
               THEN h.state='active' AND h.effective_at=r.effective_at
               ELSE h.prev<>'revoked' AND h.prev<>h.state AND h.prev_at<h.effective_at END) AS ok
    FROM history h JOIN rules r ON r.id=h.rule_id GROUP BY h.rule_id
),
-- A fresh timestamp alone does not prove a new collection. Require one claim,
-- the original index receipt, and its successful result for the checked snapshot.
refresh_log AS MATERIALIZED (
    SELECT id,event_seq,action,occurred_at,created_at,payload,
           count(*) OVER (PARTITION BY payload->>'operation_id') AS n
    FROM audit_events CROSS JOIN bounds b
    WHERE occurred_at>=b.start_at AND occurred_at<b.end_at AND created_at<=current_timestamp
      AND ((actor_id='research-monitor' AND schema_version='monitor_disclosure_refresh_v1'
            AND action IN ('research.monitor.disclosure_refresh_claimed',
                           'research.monitor.disclosure_refresh_result')
            AND payload->>'operation_id'<>'')
        OR (actor_id='sec-durable-index' AND action='research.monitor.sec_durable_index_received'
            AND schema_version='sec_durable_index_v1'))
),
refreshed AS (
    SELECT c.id
    FROM checks c JOIN rules r ON r.id=c.rule_id
    JOIN data_snapshots d ON d.id=c.capture_id AND d.source='sec_durable_disclosure_index'
      AND d.schema_version='sec_durable_index_v1'
    JOIN refresh_log f ON f.payload->>'snapshot_id'=c.capture_id::text
      AND f.action='research.monitor.disclosure_refresh_result' AND f.n=2
    JOIN refresh_log p ON p.payload->>'operation_id'=f.payload->>'operation_id'
      AND p.action='research.monitor.disclosure_refresh_claimed'
    JOIN refresh_log i ON i.payload->>'snapshot_id'=c.capture_id::text
      AND i.action='research.monitor.sec_durable_index_received'
      AND i.payload->>'instrument_id'=r.instrument_id::text
      AND i.payload->>'raw_hash'=d.payload->>'raw_content_hash'
    WHERE p.event_seq<i.event_seq AND i.event_seq<f.event_seq
      AND c.scheduled_at<=p.occurred_at AND p.occurred_at<=d.observed_at
      AND i.occurred_at=d.available_at AND d.observed_at<=i.occurred_at
      AND greatest(d.created_at,d.received_at,i.created_at,p.created_at,i.occurred_at)<=f.occurred_at
      AND greatest(f.occurred_at,f.created_at)<=c.checked_at
      AND p.payload @> jsonb_build_object('account_id',r.account_id::text,'rule_id',r.id::text,
          'instrument_id',r.instrument_id::text,'issuer_cik',r.issuer_cik,'scheduled_at',c.scheduled_at,
          'feed','sec_disclosure_index','durable_sec',true)
      AND d.payload->'index'->>'instrument_id'=r.instrument_id::text
      AND d.payload->'index'->>'issuer_cik'=r.issuer_cik
      AND d.payload->'index'->>'identity_snapshot_id'=p.payload->>'identity_snapshot_id'
      AND f.payload-ARRAY['status','snapshot_id','snapshot_hash','provider_requests']=p.payload
      AND f.payload->>'status'='refreshed' AND f.payload->>'snapshot_hash'=d.revision
      AND jsonb_typeof(f.payload->'provider_requests')='number'
      AND f.payload->>'provider_requests' ~ '^[1-9][0-9]*$'
      AND CASE WHEN p.payload ? 'restricted_worker'
               THEN c.observation->>'observation_receipt_id'=f.id::text
               ELSE NOT (c.observation ? 'observation_receipt_id') END
    GROUP BY c.id HAVING count(*)=1
),
grid AS (
    SELECT t,c.coverage,c.result,c.reason,c.checked_at,f.id IS NOT NULL AS same_bucket_refreshed,
       -- A verified v1 check can both detect a filing and lack a completeness cutoff.
       -- Count the saved observation, never infer collection success from its timestamp.
       c.capture_id IS NOT NULL AND c.coverage='partial'
         AND c.observation->>'evaluation_version'='accepted_cutoff_v1'
         AND jsonb_typeof(c.observation->'interval_end')='string'
         AND c.observation->'accepted_complete_through_at'='null'::jsonb
         AS received_without_cutoff,
       CASE WHEN NOT window_ok OR rp.seen IS NULL OR r.created_at<>r.effective_at
                      OR v.ok IS NOT TRUE THEN 'uncertain'
            WHEN until_at<=r.effective_at THEN 'inactive'
            WHEN rp.seen>t OR h.id IS NULL OR h.seen>t OR h.next_at<until_at THEN 'uncertain'
            WHEN h.state<>'active' THEN 'inactive'
            WHEN c.id IS NULL THEN 'missing'
            WHEN cp.seen IS NULL OR c.checked_at<>c.created_at
                      OR c.checked_at<t OR c.checked_at>=until_at THEN 'uncertain'
            ELSE 'recorded' END AS grade
    FROM slots CROSS JOIN rules r
    LEFT JOIN proof rp ON rp.kind='sec_monitor_rules' AND rp.id=r.id
    LEFT JOIN validity v ON v.rule_id=r.id
    LEFT JOIN history h ON v.ok AND h.rule_id=r.id AND h.effective_at<=t AND (h.next_at IS NULL OR t<h.next_at)
    LEFT JOIN checks c ON c.rule_id=r.id AND c.scheduled_at=t
    LEFT JOIN refreshed f ON f.id=c.id
    LEFT JOIN proof cp ON cp.kind='sec_discovery_checks' AND cp.id=c.id
),
-- Runs start inclusively and end exclusively. Adjacent slots require at least one
-- audited record and no missing or uncertain rule. This does not prove source quality.
slot_counts AS (
    SELECT t,count(*) FILTER (WHERE grade='missing') AS absent,
           count(*) FILTER (WHERE grade='recorded') AS recorded,
           bool_or(grade='uncertain') AS uncertain,
           min(checked_at) FILTER (WHERE grade='recorded') AS first_checked,
           max(checked_at) FILTER (WHERE grade='recorded') AS last_checked
    FROM grid GROUP BY t
),
adjacent AS (
    SELECT * FROM slot_counts WHERE recorded>0 AND absent=0 AND NOT uncertain
),
missing AS (
    SELECT t,absent,recorded,t-row_number() OVER (ORDER BY t)*step AS segment
    FROM slot_counts CROSS JOIN request WHERE absent>0
),
runs AS (
    SELECT min(t) AS start_at,max(t) AS last_at,count(*) AS length,
           sum(absent) AS missing_rule_slots,sum(recorded) AS recorded_rule_slots
    FROM missing GROUP BY segment
),
-- A heartbeat row retains only its latest observation. Never interpolate uptime
-- or infer downtime from absence. A heartbeat cannot count as a saved check.
intervals AS (
    SELECT jsonb_agg(jsonb_build_object(
        'start_utc',r.start_at,'end_exclusive_utc',r.last_at+step,'slots',r.length,
        'missing_rule_slots',r.missing_rule_slots,'recorded_rule_slots',r.recorded_rule_slots,
        'previous_recorded_utc',prev.t,'previous_last_checked_utc',prev.last_checked,
        'next_recorded_utc',nxt.t,'next_first_checked_utc',nxt.first_checked,
        'next_last_checked_utc',nxt.last_checked,
        'agent_paper_last_seen_in_gap_utc',(
            SELECT max(w.seen_at) FROM worker_heartbeats w
            WHERE w.queue='agent_paper' AND w.started_at<=w.seen_at
              AND w.seen_at>=r.start_at AND w.seen_at<r.last_at+step
              AND w.created_at<=current_timestamp
        )
    ) ORDER BY r.start_at) AS items
    FROM runs r CROSS JOIN request
    LEFT JOIN adjacent prev ON prev.t=r.start_at-step
    LEFT JOIN adjacent nxt ON nxt.t=r.last_at+step
),
summary AS (
    SELECT count(*) FILTER (WHERE grade='uncertain') AS uncertain_rule_slots,
           count(*) FILTER (WHERE grade='recorded') AS recorded_rule_slots,
           count(*) FILTER (WHERE grade='recorded' AND coverage='partial') AS partial_rule_slots,
           count(*) FILTER (WHERE grade='recorded' AND result='unknown') AS unknown_rule_slots,
           count(*) FILTER (WHERE grade='recorded' AND result='unknown'
               AND reason IS DISTINCT FROM 'DURABLE_SEC_ACCEPTED_CUTOFF_UNPROVEN')
               AS unknown_other_rule_slots,
           count(*) FILTER (WHERE grade='missing') AS missing_rule_slots,
           count(DISTINCT t) FILTER (WHERE grade='missing') AS missing_distinct_slots,
           count(*) FILTER (WHERE grade='recorded' AND result='true') AS positive_rule_slots,
           count(*) FILTER (WHERE grade='recorded'
               AND reason='DURABLE_SEC_ACCEPTED_CUTOFF_UNPROVEN') AS cutoff_unproven_rule_slots,
           count(*) FILTER (WHERE grade='recorded' AND received_without_cutoff)
               AS received_without_cutoff_rule_slots,
           count(*) FILTER (WHERE grade='recorded' AND same_bucket_refreshed)
               AS same_bucket_refreshed_rule_slots,
           count(*) FILTER (WHERE grade='recorded' AND result='unknown'
               AND reason='DURABLE_SEC_SOURCE_STALE') AS stale_source_rule_slots,
           max(t) FILTER (WHERE grade='recorded') AS last_recorded_utc,
           min(t) FILTER (WHERE grade='missing') AS first_missing_utc,
           max(t) FILTER (WHERE grade='missing') AS last_missing_utc
    FROM grid HAVING count(*)>0
)
SELECT CASE WHEN b.end_at IS NULL THEN 'session_unverified'
            WHEN b.end_at>current_timestamp AND NOT elapsed THEN 'session_not_closed'
            WHEN b.start_at>current_timestamp THEN 'session_not_started'
            WHEN NOT EXISTS (SELECT 1 FROM slots) THEN 'no_elapsed_slots'
            WHEN s.uncertain_rule_slots IS NULL THEN 'no_applicable_rules'
            WHEN s.uncertain_rule_slots>0 THEN 'uncertain'
            WHEN s.recorded_rule_slots+s.missing_rule_slots=0 THEN 'no_active_slots'
            WHEN b.end_at>current_timestamp THEN 'elapsed_only'
            ELSE 'assessed' END AS assessment, s.*,
       (SELECT max(t) FROM slots) AS last_elapsed_utc,
       CASE WHEN s.missing_rule_slots IS NOT NULL THEN (SELECT count(*) FROM runs) END AS missing_runs,
       CASE WHEN s.missing_rule_slots IS NOT NULL THEN coalesce((SELECT max(length) FROM runs),0) END
           AS longest_missing_slots,
       CASE WHEN s.missing_rule_slots IS NOT NULL THEN coalesce((
           SELECT length FROM runs WHERE last_at=(SELECT max(t) FROM slots)),0) END
           AS trailing_missing_slots,
       CASE WHEN s.missing_rule_slots IS NOT NULL THEN
           coalesce((SELECT items FROM intervals),'[]'::jsonb) END AS missing_intervals
FROM bounds b CROSS JOIN request LEFT JOIN summary s ON true;
ROLLBACK;
