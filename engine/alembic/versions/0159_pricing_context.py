"""Recognize the equivalent flagship context rule without repricing archived work."""

from alembic import op
from sqlalchemy import text

revision = "0159_pricing_context"
down_revision = "0158_astra_budget"
branch_labels = None
depends_on = None

_LEGACY = "Short context: ≤272K input tokens. Long context: >272K input tokens."
_FLAGSHIP = (
    "Use **Short** for up to 272,000 input tokens. Above that, use **Long** where available. "
    "For [GPT‑6.3 Astra](https://developers.openai.com/api/docs/models/gpt-6.3-astra), "
    "Long rates apply to the entire request."
)
_OLD = f"cardinality(string_to_array(doc,'{_LEGACY}'))<>2"
_NEW = rf"""NOT (
            SELECT count(*)=1 AND bool_and(
              btrim(context_line,E' \t\r')='{_LEGACY}'
              OR (btrim(context_line,E' \t\r')='{_FLAGSHIP}'
                  AND position('{_FLAGSHIP}' in split_part(doc,'### Standard pricing data',1))>0)
            )
            FROM unnest(string_to_array(doc,chr(10))) AS context_lines(context_line)
            WHERE context_line ~* '(short|long) context\s*:|use\s+[*]*(short|long)\M|long rates apply'
          )"""


def _replace(before: str, after: str) -> None:
    # The source document, legacy price record, expiry and paid route stay unchanged.
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    db = op.get_bind()
    definition = db.scalar(
        text(
            "SELECT pg_get_functiondef(to_regprocedure("
            "'public.nexus_astra_paid_price_status(public.agent_model_configs,timestamptz,timestamptz)'))"
        )
    )
    if not isinstance(definition, str) or definition.count(before) != 1 or after in definition:
        raise RuntimeError("ASTRA_PRICE_CONTEXT_PREDECESSOR_INVALID")
    db.exec_driver_sql(definition.replace(before, after))


def upgrade() -> None:
    _replace(_OLD, _NEW)


def downgrade() -> None:
    _replace(_NEW, _OLD)
