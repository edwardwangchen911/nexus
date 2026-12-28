"""Allow exact monetary reviews separately from per-share opinions."""

from alembic import op

revision = "0163_amount_review"
down_revision = "0162_sdk_astra_budget"
branch_labels = None
depends_on = None

_OLD = (
    "revenue",
    "gross_profit",
    "operating_income",
    "net_income",
    "operating_cash_flow",
    "capital_expenditure",
    "total_assets",
    "total_liabilities",
    "stockholders_equity",
    "diluted_shares",
    "diluted_eps",
)
_OLD = _OLD + (
    "depreciation_depletion_amortization",
    "share_based_compensation",
    "deferred_income_tax_expense_benefit",
    "investment_gain_loss",
    "other_noncash_income_expense",
    "cash_flow_change_accounts_receivable",
    "cash_flow_change_inventories",
    "cash_flow_change_accounts_payable",
    "cash_flow_change_accrued_operating_liabilities",
    "cash_flow_change_prepaid_other_assets",
    "cash_flow_change_other_noncurrent_liabilities",
)


def _constraint(fields):
    return "canonical_fact IN (" + ", ".join("'" + f + "'" for f in fields) + ")"


def _replace(fields):
    op.drop_constraint(
        op.f("ck_financial_facts_canonical_fact_allowed"), "financial_facts", type_="check"
    )
    op.create_check_constraint(
        op.f("ck_financial_facts_canonical_fact_allowed"), "financial_facts", _constraint(fields)
    )


_NEW = _OLD + (
    "cash_flow_change_other_receivables",
    "cash_flow_change_other_operating_assets",
    "cash_flow_change_other_operating_liabilities",
)
_CONTRACT = "review.payload->>'contract'"
_PURPOSE = "designation.payload->'designation'->>'purpose'"
_EPS = f"{_PURPOSE} = 'owner_designated_ai_as_disclosed_eps'"
_PAIRED = f"""(({_CONTRACT}, {_PURPOSE}) IN (
    ('as_disclosed_eps_v1','owner_designated_ai_as_disclosed_eps'),
    ('as_disclosed_usd_v1','owner_designated_ai_as_disclosed_usd')))"""


def _guard(forward):
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    for old, new in (
        (
            f"{_CONTRACT} = 'as_disclosed_eps_v1'",
            f"{_CONTRACT} IN ('as_disclosed_eps_v1','as_disclosed_usd_v1')",
        ),
        (_EPS, _PAIRED),
    ):
        if not forward:
            old, new = new, old
        op.execute(f"""DO $migration$
        DECLARE definition text := pg_get_functiondef('public.nexus_validate_agent_snapshot_evidence()'::regprocedure);
          prior text := $old${old}$old$;
        BEGIN
          IF definition IS NULL OR (length(definition)-length(replace(definition,prior,'')))<>length(prior)
          THEN RAISE EXCEPTION 'unexpected accounting ownership guard'; END IF;
          EXECUTE replace(definition,prior,$new${new}$new$);
        END;$migration$;""")


def upgrade():
    _guard(True)
    _replace(_NEW)


def downgrade():
    _guard(False)
    op.execute("""DO $$ BEGIN
      IF EXISTS(SELECT FROM public.data_snapshots WHERE source='nexus_accounting_adoption'
                  AND payload->>'contract'='as_disclosed_usd_v1')
      THEN RAISE EXCEPTION 'amount review already recorded'; END IF;
    END $$""")
    _replace(_OLD)
