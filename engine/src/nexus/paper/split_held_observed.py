"""Exact, read-only observation delta for the 373 → 374 → 375 handoff.

This is a preflight and publication check, never a condition on a running
successor. The manager separately authenticates all three restored snapshots,
including the original object bytes and the original held witness.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any, NamedTuple
from urllib.parse import urlsplit
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.market.current_identity import SOURCE as IDENTITY
from nexus.market.current_listing_revision import SOURCE as LISTING
from nexus.market.object_store import _version_id_from_frozen_uri
from nexus.monitoring.durable_sec_contracts import ACCEPTED_CUTOFF_EVALUATION, DurableSecPolicy
from nexus.monitoring.durable_sec_evaluation import evaluate_discovery
from nexus.paper.host_probe_state import (
    ROUTE,
    AstraIntakeHold,
    MonitorOnlyState,
    MonitorReplacement,
    ResearchOnlyState,
    _archived_probe_state,
    _monitor_only_origin_hash,
    _validated,
)
from nexus.persistence.migrations import CURRENT_GENERAL_WORKER_PROCESS_VERSION
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
from nexus.persistence.models.data import DataArtifact, DataSnapshot
from nexus.persistence.models.monitoring import MonitorCheck, MonitorTrigger
from nexus.persistence.models.paper import AgentPaperCandidateBatchRecord
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord, WorkerHeartbeat
from nexus.persistence.models.sec_monitor import (
    SecDiscoveryEvent,
    SecMonitorRule,
    SecMonitorRuleState,
)
from nexus.research.durable_sec_index_storage import DurableIndexCapture
from nexus.research.sec_atom_candidates import AtomObservation, source_url
from nexus.research.sec_disclosure_index import SecIndexEntry
from nexus.research.sec_index_storage import IndexArchiveBinding
from nexus.settings import EngineSettings

if TYPE_CHECKING:
    from nexus.paper.split_idle import _Evidence

CONTRACT = "published_held_observed_v4"
INTERRUPTED = "published_interrupted_observed_v5"
_BLOCK = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"
_HEAD = "0162_sdk_astra_budget"
_FIRST = datetime(2026, 12, 21, 17, 5, tzinfo=UTC)
_ORDINARY = _FIRST + timedelta(minutes=10)
_CLOSE = datetime(2026, 12, 21, 21, tzinfo=UTC)
_STEP = timedelta(minutes=5)
_SLOTS = tuple(_FIRST + i * _STEP for i in range((_CLOSE - _FIRST) // _STEP))
_REASON = "DURABLE_SEC_ACCEPTED_CUTOFF_UNPROVEN"
_APPEND = {
    "audit_events",
    "idempotency_records",
    "data_artifacts",
    "data_snapshots",
    "sec_discovery_checks",
}
_LIVE = {"worker_heartbeats", "used_nonces"}
_PAGE_ROWS = 512
# These handoffs have fixed manifests. Bound in-memory digests to one table at a time.
_MAX_DIGEST_ROWS = 262_144
_CLAIM = "research.monitor.disclosure_refresh_claimed"
_GOT = "research.monitor.sec_durable_index_received"
_RESULT = "research.monitor.disclosure_refresh_result"
_CHECK = "research.monitor.durable_fact"
_HINT = "research.monitor.sec_atom_candidates_claimed"
_ATOM = "research.monitor.sec_atom_candidates_received"
# Frozen claim/receipt positions, never a count-based exemption. "A" alone
# remains consumed with unknown delivery even after the successor starts.
_INTERRUPTED_HINTS = ("", "", "AaAaA", "", "A", "AaAaA", "AaA", "AaAaAa", "AaAaA", "AaA")
_SCHEMAS = {
    _CLAIM: "monitor_disclosure_refresh_v1",
    _RESULT: "monitor_disclosure_refresh_v1",
    _GOT: "sec_durable_index_v1",
    _CHECK: "durable_sec_v1",
    _HINT: "sec_atom_candidates_v1",
    _ATOM: "sec_atom_candidates_v1",
}


class Window(NamedTuple):
    predecessor: UUID
    calendar: UUID
    monitor_started: datetime
    monitor_exited: datetime
    activated: datetime
    stopped: datetime
    revision: str
    contract: str = CONTRACT

    @property
    def slots(self) -> tuple[datetime, ...]:
        return _SLOTS[:10] if self.contract == INTERRUPTED else _SLOTS


def _id(raw: object) -> UUID:
    key = UUID(str(raw))
    if not key.int or str(key) != raw:
        raise ValueError(_BLOCK)
    return key


def _date(raw: object) -> datetime:
    if not isinstance(raw, str) or (value := datetime.fromisoformat(raw)).tzinfo != UTC:
        raise ValueError(_BLOCK)
    return value


def _json(value: object) -> bytes:
    # JSON booleans and integer counters must not compare equal.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def require_window(info: _Evidence, doc: dict[str, Any], source: MonitorReplacement) -> Window:
    win = Window(
        _id(doc["predecessor"]),
        _id(doc["calendar"]),
        _date(doc["monitor_started_at"]),
        _date(doc["monitor_exited_at"]),
        _date(doc["activation_confirmed_by" if doc["contract"] == INTERRUPTED else "activated_at"]),
        _date(doc["stopped_at"]),
        doc["monitor_revision"],
        doc["contract"],
    )
    if win.contract == INTERRUPTED:
        # The original exit happened mid-bucket. No later market activity
        # belongs to this generation. The two attestations are post-exit.
        if (
            "exit_kind" in doc
            or "activated_at" in doc
            or info.held is None
            or doc["activation_confirmed_by"] != info.held.prior.recorded_at
            or not info.started <= win.activated < _ORDINARY
            or not win.slots[-1] <= info.exited < win.slots[-1] + _STEP
            or not info.exited < info.frozen < win.stopped <= datetime.now(UTC)
        ):
            raise ValueError(_BLOCK)
    elif (
        win.contract != CONTRACT
        or not _CLOSE <= info.frozen < info.exited < win.stopped <= datetime.now(UTC)
    ):
        raise ValueError(_BLOCK)
    held = info.held
    previous = _id(doc["previous"])
    if (
        held is None
        or previous != info.previous
        or len({win.predecessor, previous, source.attempt}) != 3
        or win.revision != source.version[-40:]
        or not re.fullmatch("[0-9a-f]{40}", win.revision)
        or held.operation_id != str(source.attempt)
        or held.worker != source.worker
        or held.version != source.version
        or held.split_identity != info.identity
        or held.started != info.started.isoformat()
        or held
        != AstraIntakeHold.model_validate(
            dict(
                held.prior.model_dump(),
                stage="astra_admission",
                reason="RESEARCH_PROCESS_UNAVAILABLE",
                prior=held.prior,
                held_at=held.held_at,
                next_slot_only=False,
                consecutive=1,
                total=1,
            )
        )
        or not info.before < win.monitor_started < _FIRST + _STEP
        or not _FIRST + _STEP
        <= win.monitor_exited
        < info.started
        <= win.activated
        <= _date(held.prior.recorded_at)
        <= _ORDINARY
        <= _date(held.held_at)
        < _ORDINARY + _STEP
        or info.prior.keys() != info.current.keys()
        or not _APPEND | _LIVE <= info.prior.keys()
        or any(info.prior[t] != info.current[t] for t in info.current.keys() - _APPEND - _LIVE)
    ):
        raise ValueError(_BLOCK)
    checks = 3 * len(win.slots)
    counts = {n: info.current[n][0] - info.prior[n][0] for n in _APPEND | {"worker_heartbeats"}}
    received = counts["data_snapshots"] - checks
    hints = counts["audit_events"] - 4 * checks - received
    if (
        counts["worker_heartbeats"] != 3
        or counts["idempotency_records"] != 2
        or counts["sec_discovery_checks"] != checks
        or not 0 <= received <= hints <= checks - 6
        or win.contract == INTERRUPTED
        and (hints, received) != (17, 11)
        or not 0 < counts["data_artifacts"] <= 4 * checks + 2 * received
    ):
        raise ValueError(_BLOCK)
    return win


async def additional_fences(
    db: AsyncSession, info: _Evidence, covered: set[str], read_only: bool
) -> None:
    # Validate identifiers against both authenticated manifests and the live catalog.
    if (
        not covered <= info.current.keys()
        or any(not re.fullmatch("[a-z][a-z_0-9]{0,62}", n) for n in info.current)
        or set(
            await db.scalars(
                text("SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname='public'")
            )
        )
        != info.current.keys()
    ):
        raise ValueError(_BLOCK)
    if not read_only:
        names = sorted(info.current.keys() - covered)
        if names:
            await db.execute(
                text(
                    "LOCK TABLE "
                    + ", ".join(f'public."{n}"' for n in names)
                    + " IN SHARE ROW EXCLUSIVE MODE NOWAIT"
                )
            )


async def verify_tables(
    db: AsyncSession,
    info: _Evidence,
    changes: dict[str, set[UUID]],
    *,
    append: set[str] | None = None,
) -> None:
    """Reconstruct both complete streams, including duplicates, with bounded row buffers."""
    allowed = _APPEND if append is None else append
    if (
        allowed not in (_APPEND, _APPEND | DAILY_TABLES)
        or changes.keys() != allowed
        or any(not re.fullmatch("[a-z][a-z_0-9]{0,62}", n) for n in info.current)
    ):
        raise ValueError(_BLOCK)
    names = sorted(info.current.keys() - allowed - _LIVE)
    for start in range(0, len(names), 16):
        batch = names[start : start + 16]
        stmt = text(
            " UNION ALL ".join(
                f"""SELECT '{name}', count(*),
            encode(sha256(coalesce(string_agg(h, ''::bytea ORDER BY h), ''::bytea)), 'hex')
            FROM (SELECT sha256(convert_to(row_to_json(t)::text,'UTF8')) h
            FROM public."{name}" t) q"""
                for name in batch
            )
        )
        if {n: (count, h) for n, count, h in await db.execute(stmt)} != {
            n: info.current[n] for n in batch
        }:
            raise ValueError(_BLOCK)
    for name in sorted(allowed):
        await _verify_appended(db, name, changes[name], info.prior[name], info.current[name])


def _digest(rows: list[bytes]) -> tuple[int, str]:
    # Same unsigned byte order as PostgreSQL bytea, retaining repeated digests.
    rows.sort()
    result = hashlib.sha256()
    for digest in rows:
        result.update(digest)
    return len(rows), result.hexdigest()


async def _verify_appended(
    db: AsyncSession,
    name: str,
    added: set[UUID],
    prior: tuple[int, str],
    current: tuple[int, str],
) -> None:
    if (
        name not in _APPEND | DAILY_TABLES
        or not 0 <= prior[0] <= current[0] <= _MAX_DIGEST_ROWS
        or prior[0] + len(added) != current[0]
    ):
        raise ValueError(_BLOCK)
    pending = added.copy()
    original: list[bytes] = []
    frozen: list[bytes] = []
    after: UUID | None = None
    # All pages share the caller's repeatable-read snapshot or publication locks.
    # Materialize the page before hashing: sorting by the row hash previously
    # forced PostgreSQL to de-TOAST the entire table before returning a single row.
    # The immutable birth record uses the Job's own UUID as its primary key.
    key_column = "job_id" if name == "research_stage_prepared_job" else "id"
    while True:
        where = f"WHERE t.{key_column} > :after" if after is not None else ""
        page = await db.execute(
            text(f"""
                WITH page AS MATERIALIZED (
                    SELECT t.{key_column} AS id, t AS item FROM public.{name} t
                    {where} ORDER BY t.{key_column} LIMIT {_PAGE_ROWS}
                )
                SELECT id, sha256(convert_to(row_to_json(item)::text,'UTF8'))
                FROM page ORDER BY id
            """),
            {"after": after} if after is not None else {},
        )
        size = 0
        for key, digest in page:
            if (
                not isinstance(key, UUID)
                or (after is not None and key <= after)
                or not isinstance(digest, bytes)
                or len(digest) != 32
                or len(frozen) >= current[0]
            ):
                raise ValueError(_BLOCK)
            after = key
            frozen.append(digest)
            size += 1
            if key in pending:
                pending.remove(key)
            else:
                original.append(digest)
        if size < _PAGE_ROWS:
            break
    if pending or _digest(frozen) != current or _digest(original) != prior:
        raise ValueError(_BLOCK)


async def _hosts(
    db: AsyncSession, info: _Evidence, account: UUID, cfg: EngineSettings, probe: UUID
) -> tuple[UUID, MonitorOnlyState]:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity

    win, hold = info.window, info.held
    if not win or not hold or not info.previous:
        raise ValueError(_BLOCK)
    worker, version = agent_paper_host_identity(
        cfg.model_copy(update={"release_revision": win.revision}),
        worker_id=f"agent-paper-loop-{info.previous}",
        account_id=account,
    )
    records = (
        await db.scalars(
            select(IdempotencyRecord)
            .where(
                IdempotencyRecord.actor_id == f"host-read-probe:{account}",
                IdempotencyRecord.route == ROUTE,
                IdempotencyRecord.created_at <= info.frozen,
            )
            .order_by(IdempotencyRecord.created_at.desc(), IdempotencyRecord.id.desc())
            .limit(3)
            .execution_options(populate_existing=True)
        )
    ).all()
    current, previous, before = records
    prior = _validated(before)
    monitor = _validated(previous)
    if (
        not isinstance(prior, AstraIntakeHold)
        or prior.operation_id != str(win.predecessor)
        or prior.reason != "RESEARCH_PROCESS_UNAVAILABLE"
        or prior.sealed_history != hold.sealed_history
        or prior.total != 1
        or prior.next_slot_only
        or prior.pause_outcome is not None
        or prior.split_identity is None
        or before.created_at >= info.before
        or _date(prior.held_at) >= info.before
        or type(monitor) is not MonitorOnlyState
        or monitor.operation_id != str(info.previous)
        or (monitor.worker, monitor.version) != (worker, version)
        or monitor.stage_ms
        or monitor.elapsed_ms
        or monitor.started != win.monitor_started.isoformat()
        or not win.monitor_started
        <= previous.created_at
        <= _date(monitor.recorded_at)
        < win.monitor_exited
        or not info.started <= current.created_at <= _date(hold.prior.recorded_at)
        or _date(hold.held_at) >= info.exited
        or previous.formal_budget_binding_id is not None
        or current.formal_budget_binding_id is not None
        or current.id != probe
        or _validated(current) != hold
        or hold.source_hold
        != await _monitor_only_origin_hash(
            db,
            account_id=account,
            state=monitor,
            operation_id=info.previous,
            worker=worker,
            version=version,
            exited_at=win.monitor_exited,
            source_schema=_HEAD,
            clean_stop_hash=hold.clean_stop,
            historical=True,
        )
    ):
        raise ValueError(_BLOCK)
    # The predecessor must be a real published process that was already
    # inactive at the baseline, not merely a matching operation string.
    predecessor = await db.scalar(
        select(WorkerHeartbeat)
        .where(WorkerHeartbeat.queue == "agent_paper", WorkerHeartbeat.worker_id == prior.worker)
        .execution_options(populate_existing=True)
    )
    if (
        not predecessor
        or predecessor.process_version != prior.version
        or predecessor.migration_head != _HEAD
        or predecessor.started_at != _date(prior.started)
        or not predecessor.started_at <= predecessor.created_at <= predecessor.seen_at < info.before
    ):
        raise ValueError(_BLOCK)
    beats = (
        await db.scalars(
            select(WorkerHeartbeat)
            .where(
                WorkerHeartbeat.created_at <= info.frozen,
                (WorkerHeartbeat.created_at >= info.before)
                | (
                    (WorkerHeartbeat.queue == "agent_paper")
                    & (WorkerHeartbeat.seen_at >= info.before)
                ),
            )
            .limit(4)
            .execution_options(populate_existing=True)
        )
    ).all()
    if len(beats) != 3:
        raise ValueError(_BLOCK)
    expected = {
        worker: (win.monitor_started, win.monitor_exited),
        hold.worker: (info.started, info.exited),
    }
    general = 0
    for beat in beats:
        if (
            beat.migration_head != _HEAD
            or not info.before <= beat.started_at <= beat.created_at <= beat.seen_at
        ):
            raise ValueError(_BLOCK)
        if beat.queue == "agent_paper":
            started, stop = expected.pop(beat.worker_id)
            if beat.process_version != version or started != beat.started_at or beat.seen_at > stop:
                raise ValueError(_BLOCK)
        elif (
            beat.queue == "general"
            and re.fullmatch(r"agent-general-[a-f0-9-]{36}", beat.worker_id)
            and str(_id(beat.worker_id.removeprefix("agent-general-"))) in beat.worker_id
            and beat.process_version == CURRENT_GENERAL_WORKER_PROCESS_VERSION
        ):
            general += 1
        else:
            raise ValueError(_BLOCK)
    if expected or general != 1:
        raise ValueError(_BLOCK)
    return previous.id, monitor


class Scope(NamedTuple):
    rule: SecMonitorRule
    policy: DurableSecPolicy
    identity: UUID
    known: dict[str, SecIndexEntry]
    legacy: frozenset[str]


async def _scopes(
    db: AsyncSession,
    info: _Evidence,
    account: UUID,
    cfg: EngineSettings,
    first: datetime = _FIRST,
    last: datetime = _CLOSE,
) -> tuple[Scope, ...]:
    from nexus.persistence.models.sec_conflicts import SecDisclosureKeyConflict

    win = info.window
    if (not win and not info.calendar) or cfg.agent_paper_candidate_batch_id is None:
        raise ValueError(_BLOCK)
    batch = await db.get(
        AgentPaperCandidateBatchRecord, cfg.agent_paper_candidate_batch_id, populate_existing=True
    )
    calendar = await db.get(
        ExchangeCalendarSessionRecord,
        (win.calendar if win else info.calendar, first.date()),
        populate_existing=True,
    )
    rules = (
        await db.scalars(
            select(SecMonitorRule)
            .where(SecMonitorRule.account_id == account)
            .order_by(SecMonitorRule.instrument_id)
            .execution_options(populate_existing=True)
        )
    ).all()
    if (
        not calendar
        or not batch
        or (calendar.market_close_at != _CLOSE if win else calendar.market_close_at <= last)
        or calendar.market_open_at > first
        or calendar.created_at >= info.before
        or batch.account_id != account
        or batch.created_at >= info.before
        or len(rules) != 3
        or len({r.issuer_cik for r in rules}) != 3
        or sorted(batch.candidate_instrument_ids) != [r.instrument_id for r in rules]
        or len(set(batch.candidate_instrument_ids)) != 3
        or await db.scalar(
            select(SecDisclosureKeyConflict.id)
            .where(
                SecDisclosureKeyConflict.account_id == account,
                SecDisclosureKeyConflict.instrument_id.in_(batch.candidate_instrument_ids),
            )
            .limit(1)
        )
        is not None
    ):
        raise ValueError(_BLOCK)
    result = []
    for r in rules:
        latest = await db.scalar(
            select(SecMonitorRuleState)
            .where(SecMonitorRuleState.rule_id == r.id)
            .order_by(SecMonitorRuleState.sequence.desc())
            .limit(1)
            .execution_options(populate_existing=True)
        )
        # There must be a single unchanging eligible identity through the entire interval.
        identity = await db.scalar(
            select(DataSnapshot)
            .where(
                DataSnapshot.source.in_((IDENTITY, LISTING)),
                DataSnapshot.payload["instrument_id"].astext == str(r.instrument_id),
                DataSnapshot.created_at <= calendar.market_close_at,
                DataSnapshot.available_at <= calendar.market_close_at,
                DataSnapshot.observed_at <= calendar.market_close_at,
                DataSnapshot.received_at <= calendar.market_close_at,
            )
            .order_by(
                DataSnapshot.observed_at.desc(),
                DataSnapshot.created_at.desc(),
                DataSnapshot.id.desc(),
            )
            .limit(1)
            .execution_options(populate_existing=True)
        )
        if (
            not latest
            or latest.state != "active"
            or not identity
            or max(
                latest.created_at,
                latest.effective_at,
                r.created_at,
                r.effective_at,
                identity.created_at,
                identity.available_at,
                identity.observed_at,
                identity.received_at,
            )
            >= info.before
        ):
            raise ValueError(_BLOCK)
        policy = DurableSecPolicy.model_validate(
            dict(
                account_id=account,
                instrument_id=r.instrument_id,
                issuer_cik=r.issuer_cik,
                forms=r.forms,
                effective_at=r.effective_at,
            )
        )
        known = {
            v.event_key: SecIndexEntry.model_validate(v.entry)
            for v in await db.scalars(
                select(SecDiscoveryEvent)
                .where(
                    SecDiscoveryEvent.account_id == account,
                    SecDiscoveryEvent.instrument_id == r.instrument_id,
                )
                .execution_options(populate_existing=True)
            )
        }
        legacy = (
            await db.execute(
                select(MonitorTrigger.event_key, MonitorCheck.observation)
                .join(MonitorCheck, MonitorCheck.id == MonitorTrigger.check_id)
                .where(
                    MonitorTrigger.account_id == account,
                    MonitorTrigger.instrument_id == r.instrument_id,
                    MonitorTrigger.kind == "disclosure",
                )
            )
        ).all()
        for key, document in legacy:
            if isinstance(document, dict) and isinstance(document.get("entry"), dict):
                known[key] = SecIndexEntry.model_validate(document["entry"])
        result.append(Scope(r, policy, identity.id, known, frozenset(k for k, _ in legacy)))
    return tuple(result)


def _link(row: AuditEvent, previous: AuditEvent) -> None:
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=row.event_seq,
            occurred_at=row.occurred_at,
            actor_id=row.actor_id,
            action=row.action,
            schema_version=row.schema_version,
            payload=row.payload,
        )
    )
    if (
        row.action not in _SCHEMAS
        or _SCHEMAS[row.action] != row.schema_version
        or row.actor_id != ("sec-durable-index" if row.action == _GOT else "research-monitor")
        or row.chain_version != "audit_jcs_sha256_v1"
        or row.event_seq != previous.event_seq + 1
        or row.previous_hash != previous.event_hash
        or row.canonical_event != canonical
        or row.event_hash != audit_event_hash(row.previous_hash, canonical)
    ):
        raise ValueError(_BLOCK)


async def _events(
    db: AsyncSession, info: _Evidence, monitor: MonitorOnlyState
) -> dict[datetime, list[AuditEvent]]:
    win, hold = info.window, info.held
    if not win or not hold:
        raise ValueError(_BLOCK)
    count = info.current["audit_events"][0] - info.prior["audit_events"][0]
    rows = (
        await db.scalars(
            select(AuditEvent)
            .order_by(AuditEvent.event_seq.desc())
            .limit(count + 1)
            .execution_options(populate_existing=True)
        )
    ).all()
    if len(rows) != count + 1 or max(rows[-1].created_at, rows[-1].occurred_at) >= info.before:
        raise ValueError(_BLOCK)
    previous = rows[-1]
    by_slot: dict[datetime, list[AuditEvent]] = {s: [] for s in win.slots}
    for row in reversed(rows[:-1]):
        _link(row, previous)
        slot = row.occurred_at.replace(
            minute=(row.occurred_at.minute // 5) * 5, second=0, microsecond=0
        )
        start, stop = (
            (_date(monitor.recorded_at), win.monitor_exited)
            if slot < _ORDINARY
            else (_date(hold.prior.recorded_at), min(info.frozen, info.exited))
        )
        if (
            slot not in by_slot
            or row.occurred_at < previous.occurred_at
            or not max(slot, start) <= row.created_at <= row.occurred_at <= stop
        ):
            raise ValueError(_BLOCK)
        by_slot[slot].append(row)
        previous = row
    return by_slot


class Check(NamedTuple):
    id: UUID
    rule_id: UUID
    scheduled: datetime
    checked: datetime
    capture: UUID
    binding: dict[str, Any]


async def _checks(
    db: AsyncSession, scopes: tuple[Scope, ...], win: Window
) -> dict[tuple[datetime, UUID], Check]:
    rows = await db.execute(
        text("""
        SELECT id,rule_id,scheduled_at,checked_at,capture_id,to_jsonb(c)-'created_at'
        FROM public.sec_discovery_checks c WHERE scheduled_at>=:start AND scheduled_at<:until
        AND created_at=checked_at AND coverage='partial' AND result='unknown'
        AND reason=:reason
    """),
        dict(start=_FIRST, until=win.slots[-1] + _STEP, reason=_REASON),
    )
    checks = {(r[2], r[1]): Check(*r) for r in rows}
    if checks.keys() != {(s, sc.rule.id) for s in win.slots for sc in scopes}:
        raise ValueError(_BLOCK)
    return checks


class Original(NamedTuple):
    ref: IndexArchiveBinding
    slot: datetime
    observed: datetime
    available: datetime
    schema: str


@dataclass
class Ledger:
    operations: set[UUID] = field(default_factory=set)
    snapshots: set[UUID] = field(default_factory=set)
    originals: dict[UUID, Original] = field(default_factory=dict)
    archives: set[PurePosixPath] = field(default_factory=set)

    def claim(self, row: AuditEvent) -> str:
        op = _id(row.payload["operation_id"])
        if op.version != 4 or op in self.operations:
            raise ValueError(_BLOCK)
        self.operations.add(op)
        return str(op)

    def snapshot(
        self,
        slot: datetime,
        claim: AuditEvent,
        receipt: AuditEvent,
        snap: DataSnapshot,
        scope: Scope,
        refs: tuple[IndexArchiveBinding, ...],
        canonical: bytes,
    ) -> None:
        atom = receipt.action == _ATOM
        if (
            snap.id in self.snapshots
            or snap.source
            != ("sec_official_atom_candidates" if atom else "sec_durable_disclosure_index")
            or snap.schema_version != receipt.schema_version
            or snap.provider_object_id != f"{scope.rule.instrument_id}:{refs[-1].sha256}"
            or not claim.occurred_at
            <= snap.observed_at
            <= snap.available_at
            == snap.received_at
            == receipt.occurred_at
            or not claim.occurred_at <= snap.created_at <= snap.available_at
            or snap.revision != hashlib.sha256(canonical).hexdigest()
            or canonical != _json(snap.payload)
            or len({r.artifact_id for r in refs}) != (2 if atom else 4)
        ):
            raise ValueError(_BLOCK)
        self.snapshots.add(snap.id)
        for i, ref in enumerate(refs):
            schema = f"sec_{'atom' if atom else 'index'}_{'receipt' if i % 2 else 'raw'}_v1"
            first = self.originals.setdefault(
                ref.artifact_id, Original(ref, slot, snap.observed_at, snap.available_at, schema)
            )
            if first.ref != ref or schema != first.schema:
                raise ValueError(_BLOCK)


async def _artifacts(db: AsyncSession, before: datetime, refs: dict[UUID, Original]) -> set[UUID]:
    seen, added = set(), set()
    for a in await db.scalars(
        select(DataArtifact)
        .where(DataArtifact.id.in_(refs.keys()))
        .execution_options(populate_existing=True)
    ):
        expected = refs[a.id]
        if (
            a.source != "sec"
            or IndexArchiveBinding(
                artifact_id=a.id, sha256=a.sha256, uri=a.uri, byte_size=a.byte_size
            )
            != expected.ref
            or max(a.created_at, a.observed_at, a.available_at, a.received_at) > expected.available
        ):
            raise ValueError(_BLOCK)
        parsed = urlsplit(a.uri)
        _version_id_from_frozen_uri(
            a.uri, bucket=parsed.netloc, storage_key=parsed.path.removeprefix("/")
        )
        seen.add(a.id)
        if a.created_at < before:
            continue
        raw_atom = expected.schema == "sec_atom_raw_v1"
        folder = "atom-candidates" if expected.schema.startswith("sec_atom") else "disclosure-index"
        if (
            a.schema_version != expected.schema
            or a.mime_type != ("application/atom+xml" if raw_atom else "application/json")
            or not urlsplit(a.uri).path.endswith(
                f"/raw/sec/{folder}/{a.sha256}.{'xml' if raw_atom else 'json'}"
            )
            or not expected.slot <= a.created_at <= expected.available
            or not a.observed_at <= a.received_at == a.available_at
            or a.observed_at > expected.observed
        ):
            raise ValueError(_BLOCK)
        added.add(a.id)
    if seen != refs.keys():
        raise ValueError(_BLOCK)
    return added


def _atom(
    ledger: Ledger,
    slot: datetime,
    scopes: tuple[Scope, ...],
    rows: list[AuditEvent],
    snapshots: dict[UUID, DataSnapshot],
) -> None:
    """Only a prefix of that slot's rotating queue can consume a candidate claim.

    Every claim is spent even if its read did not finish. No receipt is inferred,
    and an unmatched or out-of-order receipt cannot be borrowed from another slot.
    """
    ordered = sorted(scopes, key=lambda s: (s.rule.issuer_cik, s.rule.instrument_id))
    first = int(slot.timestamp()) // 300 % len(ordered)
    pos = 0
    for scope in ordered[first:] + ordered[:first]:
        if pos == len(rows):
            break
        claim = rows[pos]
        pos += 1
        rule = scope.rule
        expected = dict(
            rule_id=str(rule.id),
            identity_snapshot_id=str(scope.identity),
            scheduled_at=slot.isoformat(),
            claimed_at=claim.occurred_at.isoformat(),
            operation_id=ledger.claim(claim),
        )
        if claim.action != _HINT or _json(claim.payload) != _json(expected):
            raise ValueError(_BLOCK)
        if pos == len(rows) or rows[pos].action != _ATOM:
            continue
        receipt = rows[pos]
        pos += 1
        atom = snapshots[_id(receipt.payload["snapshot_id"])]
        obs = AtomObservation.model_validate(atom.payload["observation"])
        raw = atom.payload["originals"]
        if not isinstance(raw, list) or len(raw) != 2:
            raise ValueError(_BLOCK)
        refs = tuple(IndexArchiveBinding.model_validate(r) for r in raw)
        if (
            _json(receipt.payload)
            != _json(
                dict(
                    expected,
                    snapshot_id=str(atom.id),
                    snapshot_hash=atom.revision,
                    negative_conclusion_authorized=False,
                )
            )
            or obs.received_at != atom.observed_at
            or obs.issuer_cik != rule.issuer_cik
            or obs.source_updated_at > obs.received_at
            or any(e.source_updated_at > obs.received_at for e in obs.entries)
        ):
            raise ValueError(_BLOCK)
        body = dict(
            schema_version=receipt.schema_version,
            rule_id=str(rule.id),
            instrument_id=str(rule.instrument_id),
            identity_snapshot_id=str(scope.identity),
            source_url=source_url(rule.issuer_cik),
            observation=obs.model_dump(mode="json"),
            originals=[r.model_dump(mode="json") for r in refs],
            claim=expected,
        )
        ledger.snapshot(slot, claim, receipt, atom, scope, refs, _json(body))
    if pos != len(rows):
        raise ValueError(_BLOCK)


def _primary(
    ledger: Ledger,
    slot: datetime,
    scope: Scope,
    claim: AuditEvent,
    got: AuditEvent,
    result: AuditEvent,
    snapshot: DataSnapshot,
    monitor: MonitorOnlyState | ResearchOnlyState | None,
    calendar: UUID,
    hold: AstraIntakeHold,
) -> DurableIndexCapture:
    rule = scope.rule
    operation = ledger.claim(claim)
    archive = PurePosixPath(str(claim.payload["archive_dir"]))
    if (
        not archive.is_absolute()
        or ".." in archive.parts
        or archive.anchor != "/"
        or archive.parts[-3:]
        != (".secrets", "research-monitor-collections", f"index-{rule.issuer_cik}-{operation}")
    ):
        raise ValueError(_BLOCK)
    ledger.archives.add(archive.parent)
    expected: dict[str, object] = dict(
        operation_id=operation,
        account_id=str(rule.account_id),
        instrument_id=str(rule.instrument_id),
        rule_id=str(rule.id),
        durable_sec=True,
        identity_snapshot_id=str(scope.identity),
        issuer_cik=rule.issuer_cik,
        feed="sec_disclosure_index",
        listed_history=False,
        scheduled_at=slot.isoformat(),
        archive_dir=str(archive),
    )
    if isinstance(monitor, ResearchOnlyState):
        expected.update(
            restricted_worker=monitor.worker,
            calendar_authority_id=str(calendar),
            restricted_probe_total=monitor.total,
        )
        if "reviewed_legacy_closure" in claim.payload:
            from nexus.ops.monitor_probe_idle import (
                _DIRECTORY_FAILURE_RECEIPT_SHA256,
                _REVIEWED_DIRECTORY_FAILURES,
            )

            closure = claim.payload["reviewed_legacy_closure"]
            if (
                not isinstance(closure, dict)
                or set(closure) != {"proof_version", "archive_sha256", "result_bindings"}
                or not isinstance(closure["result_bindings"], dict)
                or closure.get("proof_version") != "sec_directory_failure_closure_v1"
                or closure.get("archive_sha256") != _DIRECTORY_FAILURE_RECEIPT_SHA256
                or closure["result_bindings"].keys() != _REVIEWED_DIRECTORY_FAILURES
            ):
                raise ValueError(_BLOCK)
            expected["reviewed_legacy_closure"] = closure
    elif monitor and slot < _ORDINARY:
        expected.update(restricted_worker=monitor.worker, calendar_authority_id=str(calendar))
    else:
        expected["managed_capture"] = dict(
            activation=hold.operation_id,
            worker=hold.worker,
            started_at=hold.started,
            process_version=hold.version,
        )
    requests = result.payload["provider_requests"]
    capture = DurableIndexCapture.model_validate(snapshot.payload)
    idx = capture.index
    if (
        (claim.action, got.action, result.action) != (_CLAIM, _GOT, _RESULT)
        or _json(claim.payload) != _json(expected)
        or type(requests) is not int
        or requests not in (1, 2)
        or _json(result.payload)
        != _json(
            dict(
                expected,
                status="refreshed",
                snapshot_id=str(snapshot.id),
                snapshot_hash=snapshot.revision,
                provider_requests=requests,
            )
        )
        or _json(got.payload)
        != _json(
            dict(
                snapshot_id=str(snapshot.id),
                instrument_id=str(rule.instrument_id),
                raw_hash=capture.raw_content_hash,
            )
        )
        or not claim.occurred_at <= got.occurred_at <= result.occurred_at
        or (idx.issuer_cik, idx.instrument_id, idx.identity_snapshot_id)
        != (rule.issuer_cik, rule.instrument_id, scope.identity)
        or idx.source_url != f"https://data.sec.gov/submissions/CIK{rule.issuer_cik}.json"
        or not capture.raw_content_hash == idx.raw_content_hash == capture.originals[2].sha256
        or idx.received_at != snapshot.observed_at
        or idx.coverage_start_at != min((r.accepted_at for r in idx.entries), default=None)
    ):
        raise ValueError(_BLOCK)
    ledger.snapshot(slot, claim, got, snapshot, scope, capture.originals, capture.canonical())
    return capture


def _fact(
    scope: Scope,
    result: AuditEvent,
    fact: AuditEvent,
    check: Check,
    snapshot: DataSnapshot,
    capture: DurableIndexCapture,
) -> None:
    if (
        fact.action != _CHECK
        or check.capture != snapshot.id
        or check.rule_id != scope.rule.id
        or not result.occurred_at <= check.checked == fact.occurred_at < check.scheduled + _STEP
        or _json(fact.payload)
        != _json(dict(table="sec_discovery_checks", row_id=str(check.id), binding=check.binding))
    ):
        raise ValueError(_BLOCK)
    decision = evaluate_discovery(
        scope.policy, capture.index, snapshot.available_at, check.checked, scope.known, scope.legacy
    )
    observation = check.binding["observation"]
    unread = observation["coverage_details"]["unread_history_files"]
    if (
        type(unread) is not int
        or unread < 0
        or capture.index.history_complete != (unread == 0 and not capture.issues)
        or (decision.result, decision.coverage, decision.reason) != ("unknown", "partial", _REASON)
        or any(item.classification == "new" for item in decision.events)
    ):
        raise ValueError(_BLOCK)
    expected = decision.model_dump(mode="json")
    expected.update(
        evaluation_version=ACCEPTED_CUTOFF_EVALUATION,
        accepted_complete_through_at=None,
        coverage_details=dict(
            unread_history_files=unread,
            invalid_rows=len(capture.issues),
            coverage_start_known=capture.index.coverage_start_at is not None,
        ),
        row_issues=[r.model_dump(mode="json") for r in capture.issues],
    )
    if "restricted_worker" in result.payload:
        expected["observation_receipt_id"] = str(result.id)
    if _json(observation) != _json(expected):
        raise ValueError(_BLOCK)


def _slot(
    ledger: Ledger,
    slot: datetime,
    scopes: tuple[Scope, ...],
    rows: list[AuditEvent],
    snapshots: dict[UUID, DataSnapshot],
    checks: dict[tuple[datetime, UUID], Check],
    monitor: MonitorOnlyState | ResearchOnlyState | None,
    calendar: UUID,
    hold: AstraIntakeHold,
) -> None:
    restricted = slot < _ORDINARY if isinstance(monitor, MonitorOnlyState) else monitor is not None
    # Completed reads can survive a cancelled observation transaction. Leave
    # that bucket uncovered and require every receipt, with no invented check.
    uncovered = monitor is None and all(r.action != _CHECK for r in rows)
    size = len(scopes) * (3 if uncovered else 4)
    if not size <= len(rows) <= (size if restricted else size + 2 * len(scopes)):
        raise ValueError(_BLOCK)
    if not restricted:
        _atom(ledger, slot, scopes, rows[:-size], snapshots)
    primary = rows[-size:]
    if (
        isinstance(monitor, MonitorOnlyState)
        and slot == _ORDINARY
        and primary[0].occurred_at >= _date(hold.held_at)
    ):
        raise ValueError(_BLOCK)
    facts = {
        _id(row.payload["row_id"]): row for row in (primary[3::4] if restricted else primary[9:])
    }
    for j, scope in enumerate(scopes):
        i = j * (4 if restricted else 3)
        claim, got, result = primary[i : i + 3]
        snap = snapshots[_id(result.payload["snapshot_id"])]
        capture = _primary(ledger, slot, scope, claim, got, result, snap, monitor, calendar, hold)
        if uncovered:
            continue
        check = checks[(slot, scope.rule.id)]
        fact = facts.pop(check.id)
        if restricted and primary[i + 3] is not fact:
            raise ValueError(_BLOCK)
        _fact(scope, result, fact, check, snap, capture)
    if facts:
        raise ValueError(_BLOCK)


async def verify_observations(
    db: AsyncSession, info: _Evidence, account: UUID, probe: UUID, cfg: EngineSettings
) -> dict[str, set[UUID]]:
    win, hold = info.window, info.held
    if not win or not hold:
        raise ValueError(_BLOCK)
    previous, monitor = await _hosts(db, info, account, cfg, probe)
    scopes = await _scopes(db, info, account, cfg)
    events = await _events(db, info, monitor)
    checks = await _checks(db, scopes, win)
    ledger = Ledger()
    for slot, rows in events.items():
        if win.contract == INTERRUPTED:
            expected = _INTERRUPTED_HINTS[(slot - _FIRST) // _STEP]
            if [r.action for r in rows[:-12]] != [_HINT if c == "A" else _ATOM for c in expected]:
                raise ValueError(_BLOCK)
        ids = {_id(r.payload["snapshot_id"]) for r in rows if r.action in (_RESULT, _ATOM)}
        snapshots = {
            s.id: s
            for s in await db.scalars(
                select(DataSnapshot)
                .where(DataSnapshot.id.in_(ids))
                .execution_options(populate_existing=True)
            )
        }
        _slot(ledger, slot, scopes, rows, snapshots, checks, monitor, win.calendar, hold)
    # An operation or scheduled slot consumed before the baseline cannot
    # authorize a second claim even if every new row links to the same data.
    prior = (
        select(AuditEvent.id)
        .where(
            AuditEvent.action.in_((_CLAIM, _HINT, _RESULT, _ATOM)),
            AuditEvent.event_seq < events[_FIRST][0].event_seq,
            (AuditEvent.payload["operation_id"].astext.in_([str(o) for o in ledger.operations]))
            | (AuditEvent.payload["scheduled_at"].astext.in_([s.isoformat() for s in win.slots])),
        )
        .limit(1)
    )
    if len(ledger.archives) != 1 or await db.scalar(prior) is not None:
        raise ValueError(_BLOCK)
    return dict(
        data_artifacts=await _artifacts(db, info.before, ledger.originals),
        data_snapshots=ledger.snapshots,
        sec_discovery_checks={c.id for c in checks.values()},
        audit_events={r.id for rows in events.values() for r in rows},
        idempotency_records={previous, probe},
    )


DAILY_TABLES = set(
    """
jobs research_stage_prepared_job job_dependencies job_attempts job_leases
audit_chain_manifests paper_performance_snapshots paper_performance_attributions
""".split()
)


async def daily_changes(db: AsyncSession, info: _Evidence) -> dict[str, set[UUID]]:
    """Account for closed local daily runs. The caller verifies both complete table digests."""
    from nexus.jobs import models
    from nexus.jobs.daily_local import _performance_target_ids
    from nexus.jobs.daily_payloads import ROOT_SCHEMA, STAGE_SCHEMA, DailyPipelinePayload, parse_utc
    from nexus.jobs.daily_pipeline import _GENERAL_STAGE_TYPES, _stage_payload
    from nexus.jobs.daily_profiles import PRIMARY_DAILY_PROFILE
    from nexus.jobs.models import JobType
    from nexus.jobs.repository import _require_queue, job_attempt_consumed_lease
    from nexus.persistence.models.runtime import Job, JobAttempt, JobDependency, JobLease

    added: dict[str, set[UUID]] = {n: set() for n in DAILY_TABLES}
    statement = (
        select(Job, JobAttempt, JobLease, WorkerHeartbeat)
        .outerjoin(JobAttempt, JobAttempt.job_id == Job.id)
        .outerjoin(JobLease, JobLease.job_id == Job.id)
        .outerjoin(
            WorkerHeartbeat,
            (WorkerHeartbeat.worker_id == JobLease.worker_id)
            & (WorkerHeartbeat.queue == "general"),
        )
        .where(Job.created_at.between(info.before, info.frozen))
        .execution_options(populate_existing=True)
    )
    rows = (await db.execute(statement)).all()
    jobs = {j.id: j for j, *_ in rows}
    if not jobs:
        return added
    if len(jobs) != len(rows):
        raise ValueError(_BLOCK)
    added["jobs"] = set(jobs)
    # The database trigger captures every Job, including scheduler-known skips.
    added["research_stage_prepared_job"] = set(jobs)
    links: dict[UUID, list[tuple[str, str]]] = {key: [] for key in jobs}
    for edge in await db.scalars(
        select(JobDependency)
        .where(JobDependency.job_id.in_(jobs.keys()))
        .execution_options(populate_existing=True)
    ):
        parent = jobs.get(edge.depends_on_job_id)
        child = jobs[edge.job_id]
        if (
            not parent
            or parent.payload.get("root_job_id", str(parent.id)) != child.payload.get("root_job_id")
            or child.status == "succeeded"
            and parent.status != "succeeded"
            and edge.required_outcome != "succeeded_or_skipped"
        ):
            raise ValueError(_BLOCK)
        links[child.id].append((str(parent.id), edge.required_outcome))
        added["job_dependencies"].add(edge.id)

    roots = {
        j.id: DailyPipelinePayload.model_validate_json(_json(j.payload), strict=True)
        for j in jobs.values()
        if j.job_type == JobType.DAILY_PIPELINE
    }
    if len({r.session for r in roots.values()}) != len(roots):
        raise ValueError(_BLOCK)
    targets = set(await _performance_target_ids(db))
    for key, root in roots.items():
        stages = [j for j in jobs.values() if j.payload.get("root_job_id") == str(key)]
        expected = _GENERAL_STAGE_TYPES | {JobType.BROKER_SYNC}
        if not root.last_session_of_week:
            expected = expected - {JobType.PAPER_ADMIT_ORDERS}
        performance = [j for j in stages if j.job_type == JobType.PAPER_PERFORMANCE]
        if (
            root.profile_id != PRIMARY_DAILY_PROFILE
            or parse_utc(root.planned_at) != parse_utc(root.market_close_at) + timedelta(minutes=30)
            or {j.job_type for j in stages} != expected
            or len(stages) != len(expected) - 1 + len(targets)
            or {_id(j.payload["target_id"]) for j in performance} != targets
        ):
            raise ValueError(_BLOCK)

    success = {
        JobType.DAILY_PIPELINE: "PIPELINE_MATERIALIZED",
        JobType.AUDIT_MANIFEST: "AUDIT_MANIFEST_PUBLISHED",
        JobType.PAPER_PERFORMANCE: "PERFORMANCE_PUBLISHED",
    }
    for job, attempt, lease, pulse in rows:
        kind = JobType(job.job_type)
        _require_queue(kind, models.QueueName(job.queue))
        root_id = job.id if kind == JobType.DAILY_PIPELINE else _id(job.payload.get("root_job_id"))
        if root_id not in roots:
            raise ValueError(_BLOCK)
        root = roots[root_id]
        if (
            job.started_at is None
            or job.finished_at is None
            or not info.before <= job.started_at <= job.finished_at < info.frozen
            or job.manual_retry_count
            or job.last_error_code is not None
            or job.available_at != job.effective_at
            or (job.id == root_id) != (not links[job.id])
        ):
            raise ValueError(_BLOCK)
        target = _id(job.scope_id) if kind == JobType.PAPER_PERFORMANCE else None
        scope: tuple[models.ScopeKind, str] = (
            ("portfolio", str(target)) if target else ("global", f"XNYS.{root.session}")
        )
        if kind == JobType.BROKER_SYNC:
            scope = ("provider", "broker.disabled")
        at = parse_utc(root.planned_at)
        if kind == JobType.PAPER_EXECUTE_DUE and root.next_paper_execution_at:
            at = parse_utc(root.next_paper_execution_at)
        if job.id == root_id:
            doc = authority = root.model_dump(mode="json")
        else:
            stage = _stage_payload(
                root=root, root_job_id=root_id, scheduled_for=at, target_id=target
            )
            doc = stage.model_dump(mode="json")
            authority = {"payload": doc, "dependencies": sorted(links[job.id])}
        if kind in success:
            if (
                (job.status, job.result_code) != ("succeeded", success[kind])
                or (job.attempt_count, job.retry_policy) != (1, "automatic_safe")
                or not (attempt and lease and pulse)
                or not pulse.worker_id.startswith("agent-general-")
                or pulse.process_version != CURRENT_GENERAL_WORKER_PROCESS_VERSION
                or pulse.migration_head != _HEAD
                or not pulse.started_at <= job.started_at == attempt.started_at <= pulse.seen_at
                or not job_attempt_consumed_lease(
                    job=job, attempt=attempt, lease=lease, now=info.frozen
                )
                or lease.expires_at >= info.frozen
            ):
                raise ValueError(_BLOCK)
            added["job_attempts"].add(attempt.id)
            added["job_leases"].add(lease.id)
        else:
            reason = (
                "SKIPPED_NO_DUE_TARGETS"
                if kind in (JobType.PAPER_EXECUTE_DUE, JobType.SHADOW_ADVANCE_DUE)
                else "SKIPPED_CAPABILITY"
            )
            if (
                (job.status, job.result_code) != ("skipped", reason)
                or (job.attempt_count, job.retry_policy, attempt, lease) != (0, "never", None, None)
                or job.started_at != job.finished_at
            ):
                raise ValueError(_BLOCK)
            authority["result_code"] = reason
        expected_key = models.JobKeyV1(
            scope_kind=scope[0],
            scope_id=scope[1],
            job_type=kind,
            effective_at=at,
            input_hash=models.job_input_hash(authority),
        )
        if (
            job.schema_version != (ROOT_SCHEMA if job.id == root_id else STAGE_SCHEMA)
            or _json(job.payload) != _json(doc)
            or job.effective_at != at
            or (job.scope_kind, job.scope_id) != scope
            or job.input_hash != expected_key.input_hash
            or job.job_key != models.canonical_job_key(expected_key)
        ):
            raise ValueError(_BLOCK)

        if kind == JobType.AUDIT_MANIFEST:
            manifest_sql = text("""
                SELECT m.id, m.created_at, m.object_uri, m.object_sha256
                FROM public.audit_chain_manifests m JOIN public.audit_events a
                ON a.event_seq=m.last_event_seq AND a.event_hash=m.head_hash
                WHERE m.session=:day
            """)
            manifest = (await db.execute(manifest_sql, dict(day=at.date()))).one()
            key_path = f"/audit/manifests/{root.session}/{manifest.object_sha256}.ndjson.gz"
            if not (
                job.started_at <= manifest.created_at <= job.finished_at
                and manifest.object_uri.endswith(key_path)
            ):
                raise ValueError(_BLOCK)
            added["audit_chain_manifests"].add(manifest.id)
        if target:
            # The local cash-only publication writes both rows atomically.
            snapshot_sql = text("""
                SELECT s.id, a.id, a.account_id, s.created_at
                FROM public.paper_performance_snapshots s
                JOIN public.paper_performance_attributions a
                ON a.performance_snapshot_id=s.id AND s.created_at=a.created_at
                WHERE s.account_id=:target AND s.as_of=:close AND a.dimension='cash'
                AND a.dimension_key='USD' AND a.market_value=s.cash AND s.cash=s.nav
            """)
            args = dict(target=target, close=parse_utc(root.market_close_at))
            snapshot, attr, account, created = (await db.execute(snapshot_sql, args)).one()
            if account != target or not job.started_at <= created <= job.finished_at:
                raise ValueError(_BLOCK)
            added["paper_performance_snapshots"].add(snapshot)
            added["paper_performance_attributions"].add(attr)
    return added


async def held_changes(
    db: AsyncSession, info: _Evidence, account: UUID, probe: UUID, cfg: EngineSettings
) -> dict[str, set[UUID]]:
    """Reconcile only closed observations, never research, sends or grants."""
    from nexus.paper.split_idle import _price_check

    hold = info.held
    if not hold or not info.calendar:
        raise ValueError(_BLOCK)
    delta = info.current["audit_events"][0] - info.prior["audit_events"][0]
    if not 0 <= delta < _MAX_DIGEST_ROWS:
        raise ValueError(_BLOCK)
    rows = (
        await db.scalars(
            select(AuditEvent)
            .order_by(AuditEvent.event_seq.desc())
            .limit(delta + 1)
            .execution_options(populate_existing=True)
        )
    ).all()
    if len(rows) != delta + 1 or rows[-1].created_at >= info.before:
        raise ValueError(_BLOCK)
    previous = rows[-1]
    slots: dict[datetime, list[AuditEvent]] = {}
    for row in reversed(rows[:-1]):
        if (
            not info.before <= row.created_at <= row.occurred_at <= info.frozen
            or row.event_seq != previous.event_seq + 1
            or row.previous_hash != previous.event_hash
        ):
            raise ValueError(_BLOCK)
        if row.action == "platform.sol_standard_price_checked":
            if await _price_check(db, info) != row.id:
                raise ValueError(_BLOCK)
        else:
            _link(row, previous)
            slot = row.occurred_at.replace(
                minute=row.occurred_at.minute // 5 * 5, second=0, microsecond=0
            )
            slots.setdefault(slot, []).append(row)
        previous = row
    ledger = Ledger()
    checks = {}
    if slots:
        scopes = await _scopes(db, info, account, cfg, min(slots), max(slots))
        for r in await db.execute(
            text("""
            SELECT id,rule_id,scheduled_at,checked_at,capture_id,to_jsonb(c)-'created_at'
            FROM public.sec_discovery_checks c WHERE created_at>=:start AND created_at=checked_at
            AND coverage='partial' AND result='unknown' AND reason=:reason
        """),
            dict(start=info.before, reason=_REASON),
        ):
            checks[(r[2], r[1])] = Check(*r)
        ids = {_id(r.payload["snapshot_id"]) for r in rows[:-1] if r.action in (_RESULT, _ATOM)}
        snapshots = {
            v.id: v
            for v in await db.scalars(
                select(DataSnapshot)
                .where(DataSnapshot.id.in_(ids))
                .execution_options(populate_existing=True)
            )
        }
        prior = None
        for slot, events in slots.items():
            restricted = slot < info.started
            if restricted and prior is None:
                worker = events[0].payload["restricted_worker"]
                if not isinstance(worker, str):
                    raise ValueError(_BLOCK)
                archived = await _archived_probe_state(db, account, worker)
                if (
                    type(archived) is not ResearchOnlyState
                    or archived.pause_outcome != "rejected"
                    or not _date(archived.recorded_at) < info.before
                    or not archived.total
                ):
                    raise ValueError(_BLOCK)
                prior = archived
            if (
                restricted
                and events[-1].occurred_at >= info.started
                or not restricted
                and events[0].created_at < _date(hold.recorded_at)
            ):
                raise ValueError(_BLOCK)
            _slot(
                ledger,
                slot,
                scopes,
                events,
                snapshots,
                checks,
                prior if restricted else None,
                info.calendar,
                hold,
            )
        if len(ledger.archives) != 1 or {c.id for c in checks.values()} != {
            _id(r.payload["row_id"]) for r in rows[:-1] if r.action == _CHECK
        }:
            raise ValueError(_BLOCK)
        if await db.scalar(
            select(AuditEvent.id)
            .where(
                AuditEvent.action.in_((_CLAIM, _HINT, _RESULT, _ATOM)),
                AuditEvent.event_seq < rows[-2].event_seq,
                AuditEvent.payload["operation_id"].astext.in_([str(o) for o in ledger.operations])
                | AuditEvent.payload["scheduled_at"].astext.in_([s.isoformat() for s in slots]),
            )
            .limit(1)
        ):
            raise ValueError(_BLOCK)
    return dict(
        data_artifacts=await _artifacts(db, info.before, ledger.originals),
        data_snapshots=ledger.snapshots,
        sec_discovery_checks={c.id for c in checks.values()},
        audit_events={r.id for r in rows[:-1]},
        idempotency_records={probe},
    )
