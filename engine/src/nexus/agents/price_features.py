"""Deterministic Decimal features over one frozen daily price series."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, localcontext
from typing import Literal, cast

from nexus.persistence.models.data import PriceBarRecord

type PriceFeatureName = Literal["close", "sma_20", "sma_200", "rsi_14", "volatility_20"]

_SCALE = Decimal("0.000000000001")


@dataclass(frozen=True)
class PriceFeatureSet:
    values: dict[str, str]
    missing: tuple[str, ...]


def raw_close_history(
    bars: Sequence[PriceBarRecord],
    *,
    action_dates: Iterable[date | None],
    as_of: date,
    cash_dates: Iterable[date | None] = (),
    unbound: bool = False,
) -> dict[str, object]:
    """Use only the validated raw series. Missing action evidence never proves continuity."""
    window = bars[-20:]
    if unbound:
        return {"corporate_actions": "unbound_event"}
    dates = list(action_dates)
    cash = list(cash_dates)
    if None in dates or None in cash:
        return {"corporate_actions": "undated_event"}
    changes = [d for d in dates if d is not None and window[0].session < d <= as_of]
    if changes:
        cutoff = max(changes)
        window = [bar for bar in window if bar.session >= cutoff]
    result: dict[str, object] = {
        "corporate_actions": "window_truncated" if changes else "completeness_unknown",
        "closes": [
            {"session": bar.session.isoformat(), "close": _format(bar.close)} for bar in window[-5:]
        ],
    }
    dividends = sorted(
        {d.isoformat() for d in cash if d and window and window[0].session <= d <= as_of}
    )
    if dividends:
        result["cash_dividend_ex_dates"] = dividends
        result["comparison"] = "unadjusted_observations_only_no_cross_event_inference"
    if len(window) == 20:
        result["close_range_20"] = {
            "first_session": window[0].session.isoformat(),
            "last_session": window[-1].session.isoformat(),
            "min": _format(min(bar.close for bar in window)),
            "max": _format(max(bar.close for bar in window)),
        }
    return result


def compute_price_features(
    bars: Sequence[PriceBarRecord], requested: Sequence[str]
) -> PriceFeatureSet:
    """Compute only allowlisted features; insufficient warmup remains explicit."""
    ordered = tuple(sorted(bars, key=lambda bar: (bar.observed_at, bar.id)))
    return compute_close_features(tuple(bar.close for bar in ordered), requested)


def compute_close_features(closes: Sequence[Decimal], requested: Sequence[str]) -> PriceFeatureSet:
    """Same arithmetic for an already validated, ordered contiguous close sequence."""
    values: dict[str, str] = {}
    missing: list[str] = []
    for raw_name in requested:
        name = cast(PriceFeatureName, raw_name)
        value = _feature(name, tuple(closes))
        if value is None:
            missing.append(name)
        else:
            values[name] = _format(value)
    return PriceFeatureSet(values=values, missing=tuple(missing))


def _feature(name: PriceFeatureName, closes: tuple[Decimal, ...]) -> Decimal | None:
    if name == "close":
        return None if not closes else closes[-1]
    if name == "sma_20":
        return _sma(closes, 20)
    if name == "sma_200":
        return _sma(closes, 200)
    if name == "rsi_14":
        return _rsi_14(closes)
    return _volatility_20(closes)


def _sma(closes: tuple[Decimal, ...], window: int) -> Decimal | None:
    if len(closes) < window:
        return None
    return sum(closes[-window:], Decimal(0)) / Decimal(window)


def _rsi_14(closes: tuple[Decimal, ...]) -> Decimal | None:
    if len(closes) < 15:
        return None
    changes = tuple(current - previous for previous, current in zip(closes[-15:-1], closes[-14:]))
    gain = sum((max(change, Decimal(0)) for change in changes), Decimal(0))
    loss = sum((max(-change, Decimal(0)) for change in changes), Decimal(0))
    if gain == 0 and loss == 0:
        return Decimal(50)
    if loss == 0:
        return Decimal(100)
    if gain == 0:
        return Decimal(0)
    relative_strength = gain / loss
    return Decimal(100) - Decimal(100) / (Decimal(1) + relative_strength)


def _volatility_20(closes: tuple[Decimal, ...]) -> Decimal | None:
    if len(closes) < 21:
        return None
    window = closes[-21:]
    returns = tuple(
        current / previous - Decimal(1) for previous, current in zip(window, window[1:])
    )
    mean = sum(returns, Decimal(0)) / Decimal(20)
    variance = sum(((value - mean) ** 2 for value in returns), Decimal(0)) / Decimal(20)
    with localcontext() as context:
        context.prec = 50
        return variance.sqrt() * Decimal(252).sqrt()


def _format(value: Decimal) -> str:
    return format(value.quantize(_SCALE), "f")
