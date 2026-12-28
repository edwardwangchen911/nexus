"""Strict public SEC identity mappings shared by collection and frozen readback."""

import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, NoReturn

from nexus.market.current_identity import identity_original_digest

_EXCHANGES = {"Nasdaq": "XNAS", "NYSE": "XNYS", "NYSE American": "XASE"}


class IdentitySourceParses:
    """Bound only pure mappings to a caller's read, never receipts or eligibility."""

    def __init__(self, usable: Callable[[], bool]) -> None:
        self.usable = usable
        self.directory: dict[tuple[str, str], tuple[int, str]] = {}
        self.submissions: set[tuple[str, str, str, str]] = set()

    def clear(self) -> None:
        self.directory.clear()
        self.submissions.clear()


_PARSE_SCOPE: ContextVar[IdentitySourceParses | None] = ContextVar(
    "identity_source_parse", default=None
)


@contextmanager
def identity_source_parse_scope(*, reuse: IdentitySourceParses | None = None) -> Iterator[None]:
    """Bound pure mapping parsing to one read; retain no database or receipt authority."""
    active = True
    scope = IdentitySourceParses(lambda: active and (reuse is None or reuse.usable()))
    if reuse is not None:
        scope.directory = reuse.directory
        scope.submissions = reuse.submissions
    token = _PARSE_SCOPE.set(scope)
    try:
        yield
    finally:
        active = False
        if reuse is None:
            scope.clear()
        _PARSE_SCOPE.reset(token)


def directory_binding_from_raw(raw: bytes, symbol: str) -> tuple[str, str]:
    scope = _PARSE_SCOPE.get()
    digest = identity_original_digest(raw)
    if scope is None or not scope.usable():
        return directory_binding(parse_identity_source(raw), symbol)
    key = (digest, symbol)
    if key in scope.directory:
        return _directory_binding(*scope.directory[key])
    document = parse_identity_source(raw)
    if (
        len(scope.directory) >= 128
        or type(raw) is not bytes
        or type(symbol) is not str
        or not scope.usable()
    ):
        return directory_binding(document, symbol)

    # Learn only the symbols already seen in this scope. Never retain the whole
    # directory, a duplicate, or a previous source's mapping for a new digest.
    wanted = {
        ticker
        for _, ticker in scope.directory
        if ticker != symbol and (digest, ticker) not in scope.directory
    }
    selected, matches = _directory_pairs(document, symbol, wanted)
    result = _directory_binding(*selected)
    if scope.usable() and len(scope.directory) < 128:
        scope.directory[key] = selected
        for ticker, pair in matches.items():
            if len(scope.directory) >= 128:
                break
            if pair is not None and type(pair[1]) is str and _valid_pair(*pair):
                scope.directory[digest, ticker] = pair
    return result


def require_submissions_from_raw(raw: bytes, symbol: str, cik: str, exchange: str) -> None:
    scope = _PARSE_SCOPE.get()
    key = (identity_original_digest(raw), symbol, cik, exchange)
    if scope is not None and scope.usable() and key in scope.submissions:
        return
    require_submissions_binding(parse_identity_source(raw), symbol, cik, exchange)
    if scope is not None and scope.usable() and len(scope.submissions) < 128:
        scope.submissions.add(key)


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("IDENTITY_COLLECTION_JSON_INVALID")
        result[key] = value
    return result


def _constant(value: str) -> NoReturn:
    raise ValueError("IDENTITY_COLLECTION_JSON_INVALID")


def parse_identity_source(raw: bytes) -> dict[str, Any]:
    value = json.loads(raw, object_pairs_hook=_unique, parse_constant=_constant)
    if not isinstance(value, dict):
        raise ValueError("IDENTITY_COLLECTION_JSON_INVALID")
    return value


def _directory_pairs(
    directory: dict[str, Any], symbol: str, wanted: set[str]
) -> tuple[tuple[Any, Any], dict[str, tuple[Any, Any] | None]]:
    if directory.get("fields") != ["cik", "name", "ticker", "exchange"]:
        raise ValueError("IDENTITY_COLLECTION_MAPPING_INVALID")
    rows = directory.get("data")
    if not isinstance(rows, list):
        raise ValueError("IDENTITY_COLLECTION_MAPPING_INVALID")
    selected = None
    matches: dict[str, tuple[Any, Any] | None] = {}
    for row in rows:
        if not isinstance(row, list) or len(row) != 4:
            raise ValueError("IDENTITY_COLLECTION_MAPPING_INVALID")
        ticker = row[2]
        if ticker == symbol:
            if selected is not None:
                raise ValueError("IDENTITY_COLLECTION_MAPPING_INVALID")
            selected = (row[0], row[3])
        elif wanted and type(ticker) is str and ticker in wanted:
            matches[ticker] = None if ticker in matches else (row[0], row[3])
    if selected is None:
        raise ValueError("IDENTITY_COLLECTION_MAPPING_INVALID")
    return selected, matches


def _valid_pair(cik: Any, exchange: Any) -> bool:
    return type(cik) is int and 0 < cik < 10**10 and exchange in _EXCHANGES


def directory_binding(directory: dict[str, Any], symbol: str) -> tuple[str, str]:
    selected, _ = _directory_pairs(directory, symbol, set())
    return _directory_binding(*selected)


def _directory_binding(cik: Any, exchange: Any) -> tuple[str, str]:
    if not _valid_pair(cik, exchange):
        raise ValueError("IDENTITY_COLLECTION_MAPPING_INVALID")
    return str(cik).zfill(10), _EXCHANGES[exchange]


def require_submissions_binding(
    document: dict[str, Any], symbol: str, cik: str, exchange: str
) -> None:
    issuer = document.get("cik")
    if type(issuer) not in (str, int) or not str(issuer).isascii() or not str(issuer).isdigit():
        raise ValueError("IDENTITY_COLLECTION_ISSUER_INVALID")
    tickers, exchanges = document.get("tickers"), document.get("exchanges")
    if (
        str(issuer).zfill(10) != cik
        or not isinstance(tickers, list)
        or not isinstance(exchanges, list)
        or len(tickers) != len(exchanges)
        or not all(isinstance(v, str) for v in tickers + exchanges)
    ):
        raise ValueError("IDENTITY_COLLECTION_ISSUER_INVALID")
    matches = [
        (t, _EXCHANGES.get(e)) for t, e in zip(tickers, exchanges, strict=True) if t == symbol
    ]
    if matches != [(symbol, exchange)]:
        raise ValueError("IDENTITY_COLLECTION_ISSUER_INVALID")
