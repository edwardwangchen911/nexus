"""Synthetic Standard table exercising both published context declarations."""

import pytest
from nexus.agents.platform_pricing import ASTRA_MODEL, SOL_MODEL
from nexus.agents.sol_official_prices import parse_standard_prices

LEGACY = "Short context: ≤272K input tokens. Long context: >272K input tokens."
FLAGSHIP = (
    "Use **Short** for up to 272,000 input tokens. Above that, use **Long** where available. "
    "For [GPT‑6.3 Astra](https://developers.openai.com/api/docs/models/gpt-6.3-astra), "
    "Long rates apply to the entire request."
)
ASTRA_ROW = (
    "| gpt-6.3-astra | $8.00 | $40.00 | $0.40 | $10.00 | $20.00 |"
    " $16.00 | $60.00 | $0.80 | $20.00 | $40.00 |"
)
TABLE = (
    "    Prices per 1M tokens.\n\nStandard\n\n### Standard pricing data\n"
    "| Model | Short context input | Short context output | Short context cached input |"
    " Short context 30m write | Short context 12h write | Long context input |"
    " Long context output | Long context cached input | Long context 30m write |"
    " Long context 12h write |\n"
    "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n"
    f"{ASTRA_ROW}\n"
    "| gpt-6.1-sol | $2.00 | $10.00 | $0.10 | $2.50 | $5.00 |"
    " $4.00 | $15.00 | $0.20 | $5.00 | $10.00 |\n"
)
CURRENT = f"Flagship models\n\n{FLAGSHIP}\n\n{TABLE}"
ORIGINAL = f"{TABLE}\n{LEGACY}\n"
BAD_SCOPE = {
    "missing": TABLE,
    "both": CURRENT + LEGACY,
    "duplicate": CURRENT + FLAGSHIP,
    "duplicate_old": ORIGINAL + LEGACY,
    "conflict": CURRENT + LEGACY.replace("272K", "128K"),
    "new_conflict": ORIGINAL + FLAGSHIP.replace("272,000", "128,000"),
    "threshold": CURRENT.replace("272,000", "272,001"),
    "model": CURRENT.replace("gpt-6.3-astra)", "gpt-6.2-astra)"),
    "partial": CURRENT.replace("entire request", "excess tokens"),
    "embedded": CURRENT.replace(FLAGSHIP, f"Deprecated: {FLAGSHIP}"),
    "wrong_section": TABLE + "\n### Fast\n" + FLAGSHIP,
}


@pytest.mark.parametrize("model", [SOL_MODEL, ASTRA_MODEL])
def test_standard_context_preserves_all_rates_and_rejects_conflicts(model):
    previous = parse_standard_prices(ORIGINAL, model_id=model)
    assert parse_standard_prices(CURRENT, model_id=model) == previous
    assert previous.short_context.input == ("8" if model == ASTRA_MODEL else "2")
    for document in BAD_SCOPE.values():
        with pytest.raises(ValueError, match="SOL_PRICE_SOURCE_UNRECOGNIZED"):
            parse_standard_prices(document, model_id=model)
