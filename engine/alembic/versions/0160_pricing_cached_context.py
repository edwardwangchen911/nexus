"""Accept the explicit cached-input wording without repricing archived work."""

from hashlib import sha256

from alembic import op
from sqlalchemy import text

revision = "0160_pricing_cached_context"
down_revision = "0159_pricing_context"
branch_labels = None
depends_on = None

_FLAGSHIP = (
    "Use **Short** for up to 272,000 input tokens. Above that, use **Long** where available. "
    "For [GPT‑6.3 Astra](https://developers.openai.com/api/docs/models/gpt-6.3-astra), "
    "Long rates apply to the entire request."
)
_CACHED = (
    "For models and service tiers with **Long** rates, use **Short** for requests with up to "
    "272,000 input tokens, including cached input. Above 272,000 input tokens, Long rates "
    "apply to all input and output tokens in that request."
)


# Match the entire old predicate, including its section guard. Reverting must
# leave the two previous declarations usable and the new one unconfirmed.
def _before_standard(line: str) -> str:
    return rf"""(btrim(context_line,E' \t\r')='{line}'
                  AND position('{line}' in split_part(doc,'### Standard pricing data',1))>0)"""


_OLD = _before_standard(_FLAGSHIP)
_NEW = f"{_OLD} OR {_before_standard(_CACHED)}"


# A detached model row below a blank line or prose is not part of the table.
# Verify the original bytes before normalizing CRLF for the layout checks.
_STANDARD = "standard:=split_part(split_part(doc,'### Standard pricing data',2),chr(10)||'#',1);"
_TABLE = r"""IF NOT EXISTS (
          SELECT FROM unnest(string_to_array(split_part(doc,'### Standard pricing data',1),chr(10))) AS line
          WHERE btrim(line,E' \t\r')='Prices per 1M tokens.'
        ) OR NOT EXISTS (
          SELECT FROM unnest(string_to_array(doc,chr(10))) AS line
          WHERE btrim(line,E' \t\r')='### Standard pricing data'
        ) THEN RETURN 'PLATFORM_PRICE_SCOPE_UNCONFIRMED'; END IF;
        standard:=split_part(split_part(replace(doc,E'\r\n',chr(10)),
          '### Standard pricing data',2),chr(10)||'#',1);
        standard:=ltrim(standard,E' \t\n');"""
_RATE = "IF lines[1]<>"
_CONTIGUOUS = r"""IF EXISTS (
          SELECT FROM unnest(string_to_array(standard,chr(10))) WITH ORDINALITY AS part(line,n)
          WHERE n<array_position(string_to_array(standard,chr(10)),lines[1])
            AND btrim(line,E' \t') NOT LIKE '|%|'
        ) THEN RETURN 'PLATFORM_PRICE_SCOPE_UNCONFIRMED'; END IF;
        IF lines[1]<>"""

_SIGNATURE = (
    "public.nexus_astra_paid_price_status(public.agent_model_configs,timestamptz,timestamptz)"
)
# The 0159 function body is fixed by the two preceding migrations. Check the
# full body both ways, so a modified scope, time window or rate fails closed.
_PREVIOUS = "b1ef940f1d9019d37ef200d2f24dd25eddb7f0831afed824175382d90096043d"
_EDITS = ((_OLD, _NEW), (_STANDARD, _TABLE), (_RATE, _CONTIGUOUS))


def _replace(*, upgrade: bool) -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    db = op.get_bind()
    row = db.execute(
        text(
            "SELECT pg_get_functiondef(oid), prosrc FROM pg_catalog.pg_proc "
            "WHERE oid=to_regprocedure(:sig)"
        ),
        {"sig": _SIGNATURE},
    ).one_or_none()
    error = "ASTRA_PRICE_CONTEXT_PREDECESSOR_INVALID"
    if row is None:
        raise RuntimeError(error)
    definition, original = row
    for old, new in _EDITS:
        before, after = (old, new) if upgrade else (new, old)
        if definition.count(before) != 1:
            raise RuntimeError(error)
        definition = definition.replace(before, after)
        if not upgrade:
            original = original.replace(before, after)
    if sha256(original.encode("utf-8")).hexdigest() != _PREVIOUS:
        raise RuntimeError(error)
    db.exec_driver_sql(definition)


def upgrade() -> None:
    _replace(upgrade=True)


def downgrade() -> None:
    _replace(upgrade=False)
