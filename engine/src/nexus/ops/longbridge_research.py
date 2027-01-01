"""Regular-session research on the activated host. No quote, alert or model authority."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.paper.account_transaction_turn import account_transaction_turn
from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord as TradingDay
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.session import session_factory
from nexus.research.longbridge_observation import (
    CLAIM,
    EASTERN,
    GRACE,
    INTERVAL,
    PUBLICATION,
    SOURCE,
    VERSION,
    digest,
    latest_row,
    object_key,
    project,
)
from nexus.research.longbridge_trend import analyze_minutes
from nexus.settings import EngineSettings

_LOG = logging.getLogger(__name__)
_CHILD_SECONDS = 21
_CLAIM_LIMIT = timedelta(seconds=55)
# At the hour we saw :00 before :59, even 34.51s into the new bar.
# Schedule one later sample inside the same original claim window.
_HOUR_SETTLE = timedelta(seconds=40)


@dataclass(frozen=True)
class Window:
    opened_at: datetime
    cutoff: datetime
    deadline: datetime
    valid_until: datetime
    session_close: bool
    historical: bool
    claim_after: datetime | None = None

    @property
    def count(self) -> int:
        return min(400, max(12, (self.cutoff - self.opened_at) // timedelta(minutes=1) + 3))


async def window(session: AsyncSession, calendar: UUID, now: datetime) -> Window | None:
    """Never replay a missed intraday interval. Pre-open may read the prior *close*."""
    local_day = now.astimezone(EASTERN).date()
    days = select(TradingDay).where(
        TradingDay.calendar_authority_id == calendar, TradingDay.created_at <= now
    )
    today = await session.scalar(days.where(TradingDay.session == local_day))
    if today is None:
        return None
    if now < today.market_open_at:
        previous = await session.scalar(
            days.where(TradingDay.session < local_day).order_by(TradingDay.session.desc()).limit(1)
        )
        if previous is None or now + GRACE >= today.market_open_at:
            return None
        return Window(
            previous.market_open_at,
            previous.market_close_at,
            now + GRACE,
            today.market_open_at,
            True,
            True,
        )
    start = today.market_open_at
    cutoff = start + ((now - start) // INTERVAL) * INTERVAL
    if (
        cutoff <= start
        or cutoff > today.market_close_at
        or not timedelta(seconds=3) <= now - cutoff <= _CLAIM_LIMIT
    ):
        return None
    closing = cutoff == today.market_close_at
    until = cutoff + INTERVAL + GRACE
    if closing:
        following = await session.scalar(
            days.where(TradingDay.session > local_day).order_by(TradingDay.session).limit(1)
        )
        if following is None:
            return None
        until = following.market_open_at
    claim_after = cutoff + _HOUR_SETTLE if not closing and cutoff.minute == 0 else None
    return Window(start, cutoff, cutoff + GRACE, until, closing, False, claim_after)


async def _limits(session: AsyncSession) -> None:
    await session.execute(text("SET LOCAL statement_timeout='5s'"))
    await session.execute(text("SET LOCAL lock_timeout='1s'"))


async def _clock(session: AsyncSession) -> datetime:
    at = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(at, datetime) or abs((datetime.now(UTC) - at).total_seconds()) > 3:
        raise ValueError("LONGBRIDGE_LOCAL_CLOCK")
    return at.astimezone(UTC)


async def claim(session: AsyncSession, batch: UUID, span: Window, now: datetime) -> UUID | None:
    # Commit the request identity before crossing the network boundary. A failed or
    # interrupted request remains an immutable attempt, never an automatic retry.
    return await session.scalar(
        insert(DataSnapshot)
        .values(
            source=CLAIM,
            provider_object_id=str(batch),
            revision=span.cutoff.isoformat(),
            observed_at=span.cutoff,
            available_at=now,
            received_at=now,
            schema_version=VERSION,
            payload={"historical": span.historical, "deadline": span.deadline.isoformat()},
        )
        .on_conflict_do_nothing(constraint="uq_data_snapshots_source_object_revision")
        .returning(DataSnapshot.id)
    )


@dataclass(frozen=True)
class Receipt:
    received_at: datetime
    data: dict[str, Any]
    failure: str | None = None


async def collect(bindings: dict[str, UUID], span: Window) -> dict[str, Receipt]:
    """Only the bounded child sees Keychain. It gets no app environment or database."""
    from nexus.ops.longbridge_feed import configured_gateway

    if os.environ.get("SSLKEYLOGFILE"):
        return {}
    gateway = configured_gateway()
    deadline = min(span.deadline, datetime.now(UTC) + timedelta(seconds=_CHILD_SECONDS))
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-BP",
        "-m",
        "nexus.ops.longbridge_research",
        env={
            "PYTHONPATH": str(Path(__file__).resolve().parents[2]),
            "HOME": str(Path.home()),
            "PATH": "/usr/bin:/bin",
            "PYTHONNOUSERSITE": "1",
        },
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    request = json.dumps([bindings, span.count, deadline, gateway], default=str).encode()
    try:
        stdout, _ = await asyncio.wait_for(
            process.communicate(request),
            timeout=max(0, (deadline - datetime.now(UTC)).total_seconds()),
        )
        if process.returncode or len(stdout) > 16_000_000:
            return {}
        result: dict[str, Receipt] = {}
        rows, failures = json.loads(stdout)
        for symbol, received, data in rows:
            stamp = datetime.fromisoformat(received)
            if (
                symbol not in bindings
                or symbol in result
                or data.get("symbol") != symbol + ".US"
                or stamp.utcoffset() != timedelta(0)
                or stamp > deadline
            ):
                return {}
            result[symbol] = Receipt(stamp, data)
        for symbol, reason in failures.items():
            if (
                symbol not in bindings
                or symbol in result
                or reason
                not in {
                    "market_connect",
                    "market_proxy_connect",
                    "market_tls",
                    "market_send",
                    "market_headers",
                    "market_body",
                    "market_response",
                    "invalid_response",
                }
            ):
                return {}
            result[symbol] = Receipt(datetime.now(UTC), {}, failure=reason)
        return result
    except (TimeoutError, ValueError, TypeError, AttributeError):
        return {}
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()


def _feed_child() -> None:
    import resource

    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    logging.disable(logging.CRITICAL)
    from nexus.ops.longbridge_feed import fetch_minutes

    raw, count, deadline, gateway = json.load(sys.stdin)
    bindings = {symbol: UUID(value) for symbol, value in raw.items()}
    failures: dict[str, str] = {}
    bars = fetch_minutes(
        bindings,
        count=count,
        deadline=datetime.fromisoformat(deadline),
        gateway=gateway,
        failures=failures,
    )
    json.dump([[[r.symbol, r.received_at.isoformat(), r.data] for r in bars], failures], sys.stdout)


def analyze(
    span: Window,
    symbol: str,
    instrument_id: UUID,
    batch: UUID,
    attempt: UUID,
    receipt: Receipt | None,
    previous: DataSnapshot | None,
    now: datetime,
) -> DataSnapshot:
    failure = receipt.failure if receipt else None
    if failure is not None:
        receipt = None
    received = receipt.received_at if receipt else now
    payload: dict[str, object] = {
        "status": "unknown",
        "attempt": str(attempt),
        "batch_id": str(batch),
        "symbol": symbol,
        "instrument_id": str(instrument_id),
        "opened_at": span.opened_at.isoformat(),
        "cutoff": span.cutoff.isoformat(),
        "received_at": received.isoformat() if receipt else None,
        "valid_until": span.valid_until.isoformat(),
        "deadline": span.deadline.isoformat(),
        "historical": span.historical,
        "session_close": span.session_close,
        "raw": receipt.data if receipt else None,
        "pricing_eligible": False,
        "volume_signal_eligible": False,
        "period": 1,
        "adjust_type": 0,
        "trade_session": 0,
    }
    row = DataSnapshot(
        source=SOURCE,
        provider_object_id=object_key(instrument_id, batch),
        revision=span.cutoff.isoformat(),
        observed_at=span.cutoff,
        available_at=now,
        received_at=received,
        schema_version=VERSION,
        payload=payload,
    )
    if receipt is None:
        payload["reason"] = failure or "feed_unavailable"
        return row
    if received > now or now > span.deadline or receipt.data.get("symbol") != f"{symbol}.US":
        payload["reason"] = "timing_or_identity"
        return row
    prior = None
    if (
        previous is not None
        and previous.observed_at == span.cutoff - INTERVAL
        and previous.observed_at > span.opened_at
        and previous.payload.get("batch_id") == str(batch)
        and previous.payload.get("symbol") == symbol
        and previous.payload.get("opened_at") == span.opened_at.isoformat()
    ):
        try:
            if project(previous, instrument_id=instrument_id, as_of=span.cutoff):
                raw = previous.payload["raw"]
                if isinstance(raw, dict):
                    prior = raw["candlesticks"]
                    payload["previous_id"] = str(previous.id)
                    payload["previous_sha256"] = digest(previous.payload)
        except (TypeError, KeyError, ValueError, ArithmeticError):
            prior = None
    try:
        trend = analyze_minutes(
            receipt.data["candlesticks"],
            opened_at=span.opened_at,
            cutoff=span.cutoff,
            received_at=received,
            deadline=span.deadline,
            previous=prior,
        )
    except (TypeError, KeyError, ValueError, ArithmeticError) as error:
        code = str(error)
        payload["reason"] = code if code.startswith("LONGBRIDGE_TREND_") else "invalid"
        return row
    payload.update(
        status="observed",
        close=str(trend.close),
        summary=trend.summary,
        change=trend.change,
        minutes=trend.minutes,
        volume_revisions=trend.volume_revisions if prior else None,
    )
    return row


class _Paused(Exception):
    pass


class _FailedPhase(Exception):
    """Only a fixed phase name may be reported to the host."""


async def _try_account(session: AsyncSession, account: UUID) -> bool:
    # Mirror monitor_price_refresh._locks in schema/account order. A split host's
    # monitoring process cannot share the research child's asyncio turn.
    from nexus.paper.target_service import try_lock_portfolio_account
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY

    await session.execute(text("SET LOCAL lock_timeout='2s'"))
    await session.execute(
        text("SELECT pg_advisory_xact_lock_shared(hashtextextended(:key, 0))"),
        {"key": SCHEMA_ADMISSION_LOCK_KEY},
    )
    if (
        await session.scalar(text("SELECT version_num FROM alembic_version"))
        != CURRENT_MIGRATION_HEAD
    ):
        raise ValueError("LONGBRIDGE_SCHEMA_UNAVAILABLE")
    return await try_lock_portfolio_account(session, account)


async def _authorize(session: AsyncSession, account: UUID, activation: UUID) -> None:
    from nexus.paper.host_probe_state import ResearchOnlyState, require_host_admitting

    state = await require_host_admitting(session, account)
    if not isinstance(state, ResearchOnlyState) or state.operation_id != str(activation):
        raise ValueError("LONGBRIDGE_HOST_NOT_ACTIVE")


async def _check_open(
    session: AsyncSession, active: Callable[[], bool], deadline: datetime
) -> datetime:
    now = await _clock(session)
    if not active():
        raise _Paused
    if now > deadline:
        raise TimeoutError
    return now


@asynccontextmanager
async def _transaction(
    factory: async_sessionmaker[AsyncSession],
    settings: EngineSettings,
    account: UUID,
    activation: UUID,
    active: Callable[[], bool],
    deadline: datetime,
) -> AsyncIterator[tuple[AsyncSession, datetime]]:
    """Yield once at most. Only a confirmed pre-write lock miss may wait."""
    while active():
        async with account_transaction_turn(settings, account_id=account):
            if not active():
                raise _Paused
            async with factory.begin() as session:
                await _limits(session)
                await _check_open(session, active, deadline)
                if await _try_account(session, account):
                    await _authorize(session, account, activation)
                    yield session, await _check_open(session, active, deadline)
                    await session.flush()
                    await _check_open(session, active, deadline)
                    return
        # Neither the PostgreSQL transaction nor the local turn spans the wait.
        # An exception from the operation or its commit never reaches this point.
        await asyncio.sleep(1)
    raise _Paused


async def run_due(
    settings: EngineSettings,
    account: UUID,
    batch: UUID,
    calendar: UUID,
    activation: UUID,
    active: Callable[[], bool],
    fetch: Callable[[dict[str, UUID], Window], Awaitable[dict[str, Receipt]]] = collect,
) -> None:
    factory = session_factory(settings)
    phase = "window"
    try:
        async with (
            account_transaction_turn(settings, account_id=account),
            factory.begin() as session,
        ):
            await _limits(session)
            span = await window(session, calendar, await _clock(session))
        if span is None or not active():
            return
        # Pin the original slot across contention. Never open a later slot on its behalf.
        claim_until = span.deadline if span.historical else span.cutoff + _CLAIM_LIMIT
        phase = "claim"
        # The first heartbeat pins the slot. Wait off the account turn and DB,
        # not for another pulse that could arrive after the original deadline.
        if span.claim_after is not None:
            while (remaining := (span.claim_after - datetime.now(UTC)).total_seconds()) > 0:
                if not active():
                    return
                await asyncio.sleep(min(1.0, remaining))
        async with _transaction(factory, settings, account, activation, active, claim_until) as (
            session,
            now,
        ):
            _, items = await validate_agent_paper_candidate_batch(
                session,
                batch_id=batch,
                account_id=account,
                as_of=now,
                independent_research=True,
            )
            bindings = {item.symbol: item.instrument_id for item in items}
            attempt = await claim(session, batch, span, now)
        if attempt is None or not active():
            return
        if datetime.now(UTC) > claim_until:
            raise TimeoutError
        try:
            receipts = await fetch(bindings, span)
        except Exception:
            receipts = {}
        phase = "save"
        async with _transaction(factory, settings, account, activation, active, span.deadline) as (
            session,
            saved,
        ):
            for symbol, instrument in bindings.items():
                previous = await latest_row(
                    session, instrument_id=instrument, as_of=span.cutoff, batch=batch
                )
                row = analyze(
                    span, symbol, instrument, batch, attempt, receipts.get(symbol), previous, saved
                )
                session.add(row)
        # No model may bind the just-written snapshots to a freeze that
        # happened before the transaction actually committed.
        phase = "publish"
        async with _transaction(factory, settings, account, activation, active, span.deadline) as (
            session,
            published,
        ):
            session.add(
                DataSnapshot(
                    source=PUBLICATION,
                    provider_object_id=str(attempt),
                    revision=span.cutoff.isoformat(),
                    observed_at=span.cutoff,
                    received_at=published,
                    available_at=published,
                    schema_version=VERSION,
                    payload={"batch_id": str(batch), "count": len(bindings)},
                )
            )
    except _Paused:
        return
    except Exception:
        raise _FailedPhase(phase) from None
    finally:
        await factory.kw["bind"].dispose()


class ResearchClock:
    """The owning managed host supplies the pulse. Neither SEC nor pricing awaits the feed."""

    def __init__(
        self,
        settings: EngineSettings,
        account: UUID,
        calendar: UUID,
        activation: UUID,
        shutdown: asyncio.Event,
    ) -> None:
        self.settings = settings
        self.account = account
        self.calendar = calendar
        self.activation = activation
        self.shutdown = shutdown
        self.allowed = False
        self.last: datetime | None = None
        self.task: asyncio.Task[None] | None = None

    def active(self) -> bool:
        return self.allowed and not self.shutdown.is_set()

    def pulse(self, seen: datetime, *, enabled: bool) -> None:
        batch = self.settings.agent_paper_candidate_batch_id
        self.allowed = enabled and self.settings.agent_paper_cycle_enabled
        if (
            not self.active()
            or not batch
            or not self.settings.agent_paper_formal_model_config_id
            or self.account != self.settings.agent_paper_account_id
            or self.task is not None
            and not self.task.done()
        ):
            return
        local = seen.astimezone(EASTERN)
        # Use a coarse gate only to spare the DB. Authority comes from XNYS below.
        if local.weekday() >= 5 or local.hour > 16:
            return
        before_open = (local.hour, local.minute) < (9, 30)
        key = local.replace(second=0, microsecond=0)
        if before_open:
            key = key.replace(hour=0, minute=0)
        elif local.minute % 5 or not 3 <= local.second <= 55:
            return
        if self.last is not None and key <= self.last:
            return
        self.last = key
        self.task = asyncio.create_task(self._run(batch))

    async def _run(self, batch: UUID) -> None:
        try:
            async with asyncio.timeout(75):
                await run_due(
                    self.settings, self.account, batch, self.calendar, self.activation, self.active
                )
        except _FailedPhase as error:
            _LOG.warning("LONGBRIDGE_OBSERVATION_UNAVAILABLE phase=%s", error)
        except TimeoutError:
            _LOG.warning("LONGBRIDGE_OBSERVATION_UNAVAILABLE phase=timeout")
        except Exception:
            _LOG.warning("LONGBRIDGE_OBSERVATION_UNAVAILABLE phase=host")

    async def close(self) -> None:
        self.allowed = False
        if self.task is not None and not self.task.done():
            # Allow refresh writeback before the supervisor's 30-second drain limit.
            try:
                await asyncio.wait_for(self.task, timeout=24)
            except TimeoutError:
                _LOG.warning("LONGBRIDGE_DRAIN_UNCONFIRMED")


if __name__ == "__main__":
    _feed_child()
