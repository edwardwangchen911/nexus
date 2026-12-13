"""Pin Astra compact model, original price evidence and paid-route checks.

Retain the native protocol and historical Sol functions in place. The document
in the existing daily observation covers all models, but its precomputed
'prices' field is Sol-only and must never price an Astra request.
"""

from alembic import op
from sqlalchemy import text

revision = "0157_astra_profile"
down_revision = "0156_bark_standing_permits"
branch_labels = None
depends_on = None

_PRICE = "(CASE WHEN m.model_id='gpt-6.3-astra' THEN 'platform-astra-price-v1-' ELSE 'platform-sol-price-v1-' END)"
_PROFILE = (
    ("r->>'model_id'='gpt-6.1-sol'", "r->>'model_id'=m.model_id"),
    ("'model','gpt-6.1-sol'", "'model',m.model_id"),
    ("m.model_id='gpt-6.1-sol' AND m.version=", "m.version="),
    (
        "AND r->>'schema_version'='platform-sol-pricing-v1'",
        """AND (
        (m.model_id='gpt-6.1-sol' AND r->>'schema_version'='platform-sol-pricing-v1'
          AND r->>'source_url'='https://developers.openai.com/api/docs/pricing?latest-pricing=standard')
        OR (m.model_id='gpt-6.3-astra' AND r->>'schema_version'='platform-astra-pricing-v1'
          AND p->>'output_units_version'='platform-compact-json-http-utf8-plus8192-v3'
          AND r->>'source_url'='https://developers.openai.com/api/docs/pricing.md'
          AND (r->>'ordinary_input_usd_per_million')::numeric=8
          AND (r->>'cache_read_usd_per_million')::numeric=0.4
          AND (r->>'cache_write_30m_usd_per_million')::numeric=10
          AND (r->>'output_usd_per_million')::numeric=40
          AND m.pricing_expires_at=m.pricing_available_at+interval '168 hours'))""",
    ),
    (
        """AND r->>'currency'='USD'
        AND r->>'source_url'='https://developers.openai.com/api/docs/pricing?latest-pricing=standard'""",
        "AND r->>'currency'='USD' /* model-specific source */",
    ),
    (
        "'price_version','platform-sol-price-v1-'||price_hash",
        f"'price_version',{_PRICE}||price_hash",
    ),
)
_ROUTE = (
    (
        "b->>'price_version'='platform-sol-price-v1-'||price_hash",
        f"b->>'price_version'={_PRICE}||price_hash",
    ),
)
_PAID = (
    (
        "registered:=m.platform_profile->'price_record';",
        """registered:=m.platform_profile->'price_record';
          IF m.model_id='gpt-6.3-astra' THEN
            RETURN public.nexus_astra_paid_price_status(m,checked_at,live_at);
          END IF;""",
    ),
)


def _rewrite(up: bool) -> None:
    db = op.get_bind()
    for function, edits in (
        ("nexus_sol_model_profile_valid(agent_model_configs)", _PROFILE),
        ("nexus_sol_native_route_valid(research_stage_route)", _ROUTE),
        ("nexus_sol_paid_price_status(uuid,timestamptz,timestamptz)", _PAID),
    ):
        sql = db.scalar(
            text("SELECT pg_get_functiondef(to_regprocedure(:name))"),
            {"name": f"public.{function}"},
        )
        for old, new in edits if up else reversed(edits):
            before, after = (old, new) if up else (new, old)
            if not isinstance(sql, str) or sql.count(before) != 1:
                raise RuntimeError(f"ASTRA_PROFILE_PREDECESSOR_INVALID {function} {before[:32]}")
            sql = sql.replace(before, after)
        db.exec_driver_sql(sql)


def upgrade() -> None:
    op.execute("""
      CREATE FUNCTION public.nexus_astra_paid_price_status(
        m public.agent_model_configs, checked_at timestamptz, live_at timestamptz
      ) RETURNS text LANGUAGE plpgsql STABLE SET search_path=pg_catalog,public AS $$
      DECLARE quote jsonb; quote_at timestamptz; doc text; standard text;
              r jsonb:=m.platform_profile->'price_record'; lines text[];
      BEGIN
        IF greatest(checked_at,live_at)>=m.pricing_expires_at OR live_at<m.pricing_available_at
        THEN RETURN 'PLATFORM_PRICE_WINDOW_INVALID'; END IF;
        IF NOT EXISTS(SELECT FROM public.audit_events
           WHERE actor_id='local:platform-profile' AND action='platform.astra_profile_registered'
             AND schema_version='platform-sol-business-v1' AND occurred_at<=live_at
             AND payload->>'model_config_id'=m.id::text AND payload->>'config_hash'=m.config_hash
             AND payload->>'source_evidence_sha256'=r->>'source_evidence_sha256')
        OR NOT EXISTS(SELECT FROM public.audit_events
           WHERE actor_id='local:platform-profile' AND action='platform.sol_standard_price_checked'
             AND schema_version='sol_official_prices_v1' AND occurred_at=m.pricing_available_at
             AND payload->>'failure_code' IS NULL AND payload->>'source_url'=r->>'source_url'
             AND payload->>'source_sha256'=r->>'source_evidence_sha256'
             AND encode(sha256(convert_to(payload->>'source_document','UTF8')),'hex')=payload->>'source_sha256')
        THEN RETURN 'PLATFORM_PRICE_SOURCE_MISSING'; END IF;
        SELECT payload,occurred_at INTO quote,quote_at FROM public.audit_events
          WHERE actor_id='local:platform-profile' AND action='platform.sol_standard_price_checked'
            AND schema_version='sol_official_prices_v1'
            AND payload->>'failure_code' IS DISTINCT FROM 'SOL_PRICE_SOURCE_UNAVAILABLE'
          ORDER BY occurred_at DESC,event_seq DESC LIMIT 1;
        doc:=quote->>'source_document';
        IF doc IS NULL OR quote_at>live_at OR quote_at<m.pricing_available_at
          OR quote->>'failure_code' IS NOT NULL OR quote->>'source_url' IS DISTINCT FROM r->>'source_url'
          OR quote->>'source_sha256' IS DISTINCT FROM encode(sha256(convert_to(doc,'UTF8')),'hex')
          OR cardinality(string_to_array(doc,'### Standard pricing data'))<>2
          OR position('Prices per 1M tokens.' in split_part(doc,'### Standard pricing data',1))=0
          OR cardinality(string_to_array(doc,'Short context: ≤272K input tokens. Long context: >272K input tokens.'))<>2
        THEN RETURN 'PLATFORM_PRICE_SCOPE_UNCONFIRMED'; END IF;
        standard:=split_part(split_part(doc,'### Standard pricing data',2),chr(10)||'#',1);
        IF NOT starts_with(btrim(standard,chr(10)||' '),
          '| Model | Short context input | Short context output | Short context cached input | Short context 30m write | Short context 12h write | Long context input | Long context output | Long context cached input | Long context 30m write | Long context 12h write |'
          ||chr(10)||'| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |'||chr(10))
        THEN RETURN 'PLATFORM_PRICE_SCOPE_UNCONFIRMED'; END IF;
        SELECT array_agg(line) INTO lines FROM unnest(string_to_array(standard,chr(10))) AS line
          WHERE btrim(split_part(line,'|',2))='gpt-6.3-astra';
        IF cardinality(lines) IS DISTINCT FROM 1 THEN RETURN 'PLATFORM_PRICE_SCOPE_UNCONFIRMED'; END IF;
        IF lines[1]<>'| gpt-6.3-astra | $8.00 | $40.00 | $0.40 | $10.00 | $20.00 | $16.00 | $60.00 | $0.80 | $20.00 | $40.00 |'
        THEN RETURN 'PLATFORM_PRICE_CHANGED'; END IF;
        RETURN 'ok';
      END $$
    """)
    _rewrite(True)


def downgrade() -> None:
    op.execute("""
      DO $$ BEGIN IF EXISTS(SELECT FROM public.agent_model_configs
        WHERE model_id='gpt-6.3-astra' AND platform_profile IS NOT NULL)
      THEN RAISE EXCEPTION 'ASTRA_DOWNGRADE_FORBIDDEN'; END IF; END $$
    """)
    _rewrite(False)
    op.execute(
        "DROP FUNCTION public.nexus_astra_paid_price_status(agent_model_configs,timestamptz,timestamptz)"
    )
