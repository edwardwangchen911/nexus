"""Diagnostic, causal comparison with an existing 10:00 New York Schwab batch."""

from __future__ import annotations

import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.fosun_local import load_local_environment, local_read_settings
from nexus.ops.local_stack import _validate_local_env
from nexus.paper.agent_cycle_authority import select_agent_paper_service_calendar_authority
from nexus.paper.agent_cycle_models import candidate_manifest_hash, parse_candidate_manifest
from nexus.paper.single_sol_obligations import original_slot
from nexus.persistence.session import session_factory

_MAX_GAP = timedelta(seconds=5)  # Local alignment only. Does not establish quote freshness.
_MAX_FRAMES = 60_000


@dataclass(frozen=True)
class Reference:
    cutoff: datetime
    quotes: dict[bytes, tuple[Decimal, Decimal]] = field(repr=False)
    max_source_age_ms: int


@dataclass
class Window:
    """Never serialize price samples. Preserve invalid updates so they invalidate older pairs."""

    start_at: datetime | None = None
    end_at: datetime | None = None
    _mono: float = 0
    _last: datetime | None = None
    _clock_ok: bool = True
    _frames: int = 0
    _valid: int = 0
    _partial: int = 0
    _overflow: bool = False
    _books: dict[bytes, list[tuple[datetime, tuple[Decimal, Decimal] | None]]] = field(
        default_factory=dict, repr=False
    )

    def start(self) -> None:
        self._mono = time.monotonic()
        self.start_at = datetime.now(UTC)

    def _check_clock(self, at: datetime) -> None:
        if self.start_at is None:
            raise ValueError("window_not_started")
        elapsed = (at - self.start_at).total_seconds()
        if (
            at < (self._last or self.start_at)
            or abs(elapsed - (time.monotonic() - self._mono)) > 0.25
        ):
            self._clock_ok = False
        self._last = at

    def add(
        self,
        symbol: bytes,
        at: datetime,
        bid: Decimal | None,
        ask: Decimal | None,
        *,
        initial: bool,
        ordered: bool,
    ) -> None:
        self._check_clock(at)
        self._frames += 1
        if self._frames > _MAX_FRAMES:
            self._overflow = True
            return
        self._partial += int((bid is None) != (ask is None))
        pair = None
        if not initial and ordered and bid is not None and ask is not None and 0 < bid <= ask:
            self._valid += 1
            pair = (bid, ask)
        self._books.setdefault(symbol, []).append((at, pair))

    def finish(self) -> None:
        self.end_at = datetime.now(UTC)
        self._check_clock(self.end_at)

    def compare(self, ref: Reference | None) -> dict[str, object]:
        start, end = self.start_at, self.end_at
        if start is None or end is None:
            raise ValueError("window_incomplete")
        result: dict[str, object] = {
            "window_start_utc": start.isoformat(),
            "window_end_utc": end.isoformat(),
            "window_frames": self._frames,
            "window_updates": self._valid,
            "window_one_sided": self._partial,
            "window_update_symbols": sum(
                any(p is not None for _, p in books) for books in self._books.values()
            ),
            "clock_consistent": self._clock_ok,
            "window_overflow": self._overflow,
            "matched_symbols": 0,
            "production_eligible": False,
        }
        if ref is None:
            return result | {"state": "reference_missing"}
        cutoff = ref.cutoff
        result.update(schwab_cutoff_utc=cutoff.isoformat(), schwab_age_ms=ref.max_source_age_ms)
        if not self._clock_ok or self._overflow:
            return result | {"state": "window_invalid"}
        if not start <= cutoff <= end:
            return result | {"state": "no_overlap"}
        gaps: list[timedelta] = []
        errors: list[Decimal] = []
        bid_errors: list[Decimal] = []
        ask_errors: list[Decimal] = []
        exact = 0
        missing = invalid = outside = 0
        for symbol, (bid, ask) in ref.quotes.items():
            for at, pair in reversed(self._books.get(symbol, [])):
                if at > cutoff:
                    continue
                # A one-sided, crossed, unordered or initial frame must not revive a prior quote.
                if pair is None:
                    invalid += 1
                    break
                if cutoff - at > _MAX_GAP:
                    outside += 1
                    break
                gaps.append(cutoff - at)
                exact += int(pair == (bid, ask))
                errors.append(abs(sum(pair) - bid - ask) / (bid + ask))
                bid_errors.append(abs(pair[0] - bid) / bid)
                ask_errors.append(abs(pair[1] - ask) / ask)
                break
            else:
                missing += 1
        result.update(
            state="paired" if len(gaps) == 3 else "partial" if gaps else "no_pairs",
            matched_symbols=len(gaps),
            identical_books=exact,
            no_prior_frame=missing,
            unusable_last_frame=invalid,
            outside_gap=outside,
            within_one_second=sum(gap <= timedelta(seconds=1) for gap in gaps),
        )
        if gaps:
            # Relative error in hundredths of a basis point. Never output raw prices or codes.
            result.update(
                max_gap_ms=round(max(gaps).total_seconds() * 1000),
                max_mid_ppm=round(max(errors) * 1_000_000),
                max_bid_ppm=round(max(bid_errors) * 1_000_000),
                max_ask_ppm=round(max(ask_errors) * 1_000_000),
            )
        return result


@asynccontextmanager
async def _local(root: Path) -> AsyncIterator[tuple[AsyncSession, UUID, UUID]]:
    _validate_local_env(root, root / "infra/.env.local")
    env = load_local_environment(root, {})
    settings = local_read_settings(env)
    _validate_local_database(settings.database_url)
    factory = session_factory(settings)
    try:
        async with factory() as session, session.begin():
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            await session.execute(text("SET LOCAL statement_timeout='4s'"))
            await session.execute(text("SET LOCAL lock_timeout='500ms'"))
            yield (
                session,
                UUID(env["NEXUS_AGENT_PAPER_ACCOUNT_ID"]),
                UUID(env["NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID"]),
            )
    finally:
        await factory.kw["bind"].dispose()


@dataclass(frozen=True)
class Target:
    slot: datetime
    account: UUID = field(repr=False)
    batch: UUID = field(repr=False)

    def check(self, run: str, now: datetime) -> None:
        offset = (now - self.slot).total_seconds()
        if run != self.slot.strftime("compare-%Y%m%d") or not 40 <= offset <= 75:
            raise ValueError("outside_compare_window")


async def target(root: Path) -> Target:
    async with _local(root) as (session, account, batch):
        now = await session.scalar(select(func.clock_timestamp()))
        if now is None or abs((datetime.now(UTC) - now).total_seconds()) > 1:
            raise ValueError("clock_mismatch")
        calendar = await select_agent_paper_service_calendar_authority(session, now=now)
        return Target(original_slot(calendar.session), account, batch)


_CYCLE = text("""
SELECT c.candidate_manifest, c.candidate_hash, c.decision_time
FROM agent_paper_cycles c
JOIN idempotency_records t ON t.actor_id='local-agent-paper-schwab:'||c.account_id::text
  AND t.route='agent-paper-schwab-trigger-v2'
  AND t.schema_version='agent_paper_schwab_trigger_v2' AND t.idempotency_key=:key
  AND t.formal_budget_binding_id IS NOT DISTINCT FROM c.formal_budget_binding_id
  AND t.response_payload->>'outcome'='completed'
  AND t.response_payload#>>'{result,cycle_id}'=c.id::text
JOIN agent_paper_cycle_events e ON e.cycle_id=c.id AND e.sequence=1
  AND e.to_status='prepared' AND e.fact_ids->>'formal_stage_capacity'='true'
WHERE c.account_id=:account AND c.candidate_batch_id=:batch AND c.decision_slot_at=:slot
  AND c.decision_session=:day AND c.execution_locked
  AND c.decision_time>=c.decision_slot_at
  AND c.decision_time<c.decision_slot_at+interval '5 minutes'
  AND NOT EXISTS (SELECT FROM manual_paper_request_events m WHERE m.cycle_id=c.id)
""")
_QUOTES = text("""
SELECT q.id, q.instrument_id, q.bid, q.ask, q.received_at, q.observed_at
FROM latest_quotes q JOIN data_artifacts a ON a.id=q.data_artifact_id
WHERE q.id=ANY(CAST(:ids AS uuid[])) AND a.id=:artifact AND a.sha256=:digest
  AND q.revision=a.sha256 AND a.source='schwab' AND a.schema_version='schwab_level_one_stream_v1'
  AND q.source='schwab' AND q.event_kind='quote' AND q.delivery_mode='real_time'
  AND q.evidence_status='verified' AND q.feed='l1' AND q.bid>0 AND q.ask>=q.bid
  AND q.received_at=a.received_at AND q.available_at=q.received_at
  AND q.created_at<=:decision AND a.created_at<=:decision
  AND q.received_at-q.observed_at BETWEEN interval '0s' AND interval '60s'
  AND CAST(:decision AS timestamptz)-q.received_at BETWEEN interval '0s' AND interval '60s'
""")


async def reference(root: Path, task: Target, bindings: dict[str, UUID]) -> Reference | None:
    """Read persisted references only. Never fetch the Schwab stream or private archive."""
    async with _local(root) as (session, account, batch):
        if (task.account, task.batch) != (account, batch):
            raise ValueError("scope_changed")
        args = dict(
            account=account,
            batch=batch,
            slot=task.slot,
            day=task.slot.date(),
            key=task.slot.isoformat(),
        )
        cycle = (await session.execute(_CYCLE, args)).one_or_none()
        if cycle is None:
            return None
        items = parse_candidate_manifest(cycle.candidate_manifest, allow_legacy=False)
        by_id = {i.decision_quote_id: i for i in items}
        if (
            len(items) != 3
            or len(by_id) != 3
            or len(set(bindings.values())) != 3
            or {i.symbol: i.instrument_id for i in items} != bindings
            or candidate_manifest_hash(items) != cycle.candidate_hash
            or len({(i.decision_artifact_id, i.decision_evidence_hash) for i in items}) != 1
        ):
            raise ValueError("manifest_mismatch")
        rows = (
            await session.execute(
                _QUOTES,
                dict(
                    ids=list(by_id),
                    artifact=items[0].decision_artifact_id,
                    digest=items[0].decision_evidence_hash,
                    decision=cycle.decision_time,
                ),
            )
        ).all()
        if (
            len(rows) != 3
            or len({q.received_at for q in rows}) != 1
            or any(by_id[q.id].instrument_id != q.instrument_id for q in rows)
        ):
            raise ValueError("quote_mismatch")
        return Reference(
            rows[0].received_at,
            {(by_id[q.id].symbol + ".US").encode("ascii"): (q.bid, q.ask) for q in rows},
            round(max((q.received_at - q.observed_at).total_seconds() for q in rows) * 1000),
        )
