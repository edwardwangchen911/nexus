"""Read the published Sol Standard table as an observation, without funding authority."""

import asyncio
import re
from decimal import Decimal
from itertools import takewhile

import httpx
from pydantic import BaseModel, ConfigDict

from nexus.agents.platform_pricing import NATIVE_MODELS, SOL_MODEL, Rate
from nexus.agents.platform_pricing import OFFICIAL_PRICE_URL as OFFICIAL_PRICE_URL

_MAX_DOCUMENT_BYTES = 64 * 1024
_STANDARD = "### Standard pricing data"
_LEGACY_CONTEXTS = "Short context: ≤272K input tokens. Long context: >272K input tokens."
_FLAGSHIP_CONTEXTS = (
    "Use **Short** for up to 272,000 input tokens. Above that, use **Long** where available. "
    "For [GPT‑6.3 Astra](https://developers.openai.com/api/docs/models/gpt-6.3-astra), "
    "Long rates apply to the entire request."
)
_CACHED_CONTEXTS = (
    "For models and service tiers with **Long** rates, use **Short** for requests with up to "
    "272,000 input tokens, including cached input. Above 272,000 input tokens, Long rates "
    "apply to all input and output tokens in that request."
)
# Identify even conflicting declarations, then require one exact, complete line.
# Keep in sync with the paid-price predicate in migration 0160.
_CONTEXT_HINT = re.compile(
    r"(short|long) context\s*:|use\s+[*]*(short|long)\b|long rates apply", re.I | re.ASCII
)
_COLUMNS = (
    "input",
    "output",
    "cached input",
    "30m write",
    "12h write",
)
_HEADER = ("Model",) + tuple(
    f"{context} context {column}" for context in ("Short", "Long") for column in _COLUMNS
)
_PRICE = re.compile(r"\$(0|[1-9][0-9]{0,11})(\.[0-9]{1,6})?")
_INVALID = "SOL_PRICE_SOURCE_UNRECOGNIZED"


class SolContextPrices(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    input: Rate
    output: Rate
    cached_input: Rate
    cache_write_30m: Rate
    cache_write_12h: Rate


class SolStandardPrices(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    short_context: SolContextPrices
    long_context: SolContextPrices


def _cells(row: str) -> tuple[str, ...]:
    if not row.startswith("|") or not row.endswith("|"):
        return ()
    return tuple(cell.strip() for cell in row[1:-1].split("|"))


def parse_standard_prices(document: str, *, model_id: str = SOL_MODEL) -> SolStandardPrices:
    if model_id not in NATIVE_MODELS:
        raise ValueError(_INVALID)
    lines = [line.strip() for line in document.splitlines()]
    if lines.count(_STANDARD) != 1:
        raise ValueError(_INVALID)
    start = lines.index(_STANDARD)
    contexts = [line for line in lines if _CONTEXT_HINT.search(line)]
    if contexts != [_LEGACY_CONTEXTS] and not (
        len(contexts) == 1
        and contexts[0] in (_FLAGSHIP_CONTEXTS, _CACHED_CONTEXTS)
        and contexts[0] in lines[:start]
    ):
        raise ValueError(_INVALID)
    if "Prices per 1M tokens." not in lines[:start]:
        raise ValueError(_INVALID)
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("#")), len(lines))
    section = lines[start + 1 : end]
    first_row = next((i for i, line in enumerate(section) if line), len(section))
    table = list(takewhile(lambda line: bool(_cells(line)), section[first_row:]))
    if len(table) < 3 or _cells(table[0]) != _HEADER or _cells(table[1]) != ("---",) * len(_HEADER):
        raise ValueError(_INVALID)
    rows = [cells for line in section if (cells := _cells(line))[:1] == (model_id,)]
    if (
        len(rows) != 1
        or len(rows[0]) != len(_HEADER)
        or not any(_cells(line) == rows[0] for line in table[2:])
    ):
        raise ValueError(_INVALID)
    amounts = rows[0][1:]
    if not all(_PRICE.fullmatch(value) for value in amounts):
        raise ValueError(_INVALID)
    rates = [format(Decimal(value[1:]).normalize(), "f") for value in amounts]
    fields = ("input", "output", "cached_input", "cache_write_30m", "cache_write_12h")
    return SolStandardPrices.model_validate(
        {
            "short_context": dict(zip(fields, rates[:5], strict=True)),
            "long_context": dict(zip(fields, rates[5:], strict=True)),
        }
    )


async def read_official_document() -> str:
    """Get one bounded unauthenticated quote from the exact official HTTPS origin."""
    async with (
        asyncio.timeout(8),
        httpx.AsyncClient(timeout=5, follow_redirects=False, trust_env=False) as client,
        client.stream(
            "GET",
            OFFICIAL_PRICE_URL,
            headers={"Accept": "text/markdown", "Accept-Encoding": "identity"},
        ) as response,
    ):
        response.raise_for_status()
        if (
            response.status_code != 200
            or "content-range" in response.headers
            or response.headers.get("content-type", "").split(";", 1)[0] != "text/markdown"
            or response.headers.get("content-encoding", "identity") != "identity"
        ):
            raise ValueError(_INVALID)
        source = bytearray()
        async for chunk in response.aiter_raw(4096):
            source.extend(chunk)
            if len(source) > _MAX_DOCUMENT_BYTES:
                raise ValueError(_INVALID)
    return source.decode("utf-8")
