"""Once per current UTC bucket SEC index refresh; no research admission or replay."""

import asyncio
import json
import sys
from asyncio import get_running_loop
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from time import monotonic_ns
from typing import TYPE_CHECKING, Literal
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import httpx
from sqlalchemy import func, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.audit.service import append_audit_event
from nexus.domain.time import require_utc
from nexus.market.current_identity import identity_parse_scope
from nexus.market.object_store import ProviderObjectIOUnavailable
from nexus.monitoring.batches import disclosure_source_current
from nexus.monitoring.disclosure_observations import (
    _bound_proposal,
    _capture,
    read_disclosure_observation,
)
from nexus.monitoring.host import DISCLOSURE_PRECLAIM_PHASES
from nexus.monitoring.storage import lock_security
from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.monitor_batch_prepare import _archive_root
from nexus.ops.monitor_content_local import _contact
from nexus.ops.preparation_diagnostics import exception_code
from nexus.ops.research_identity_local import IdentityCollectionFailure, SecDirectoryInBucket
from nexus.ops.sec_index_local import collect_index
from nexus.paper.account_transaction_turn import account_transaction_turn, begin_disclosure_receipt
from nexus.paper.agent_cycle_authority import load_agent_paper_service_calendar_authority
from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch
from nexus.paper.target_service import lock_portfolio_account, try_lock_portfolio_account
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.persistence.models.monitoring import MonitorPlan
from nexus.persistence.models.paper import PaperAccountRecord
from nexus.persistence.models.runtime import AuditEvent
from nexus.persistence.session import session_factory
from nexus.research.artifact_read_scope import artifact_read_scope
from nexus.research.sec_exhibit_storage import configured_exhibit_store
from nexus.settings import EngineSettings
from nexus.workbench.evidence_read_scope import evidence_read_scope

if TYPE_CHECKING:
    from nexus.paper.host_probe_state import ResearchOnlyState
    from nexus.research.durable_sec_index_storage import SecIndexPhase

CLAIM = "research.monitor.disclosure_refresh_claimed"
RESULT = "research.monitor.disclosure_refresh_result"
SCHEMA = "monitor_disclosure_refresh_v1"
FEED = "sec_disclosure_index"
OBSERVATION_WRITE_UNCONFIRMED = "SEC_OBSERVATION_WRITE_UNCONFIRMED"
TOTAL_TIMEOUT_SECONDS = 90
# Leave room for one normal collection and its receipt. Never cancel a
# committed operation early or extend the batch deadline to finish it.
_MIN_CLAIM_REMAINING_SECONDS = 10
# SEC observation refresh runs before the remaining host preparation and scan.
# The coordinator caps combined preparation/scan work at 285s, preserving
# the unchanged 300s source window even when reconciliation needs extra time.
REUSE_MAX_AGE_SECONDS = 15


class _RefreshAccountLockBusy(Exception):
    """The account lock was unavailable before any claim or external call."""


def _client() -> httpx.AsyncClient:
    return httpx.AsyncClient(follow_redirects=False, timeout=30)


def _bucket(value: datetime) -> datetime:
    return require_utc(value).replace(minute=value.minute // 5 * 5, second=0, microsecond=0)


def _result(status: str, **extra: object) -> dict[str, object]:
    return {
        "status": status,
        "provider_requests": 0,
        "model_requests": 0,
        "job_created": False,
        "execution_locked": True,
        **extra,
    }


async def _scope(
    session: AsyncSession,
    settings: EngineSettings,
    account_id: UUID,
    calendar_id: UUID,
    scheduled: datetime,
    *,
    wait_for_account: bool = False,
) -> tuple[datetime, tuple[UUID, ...]]:
    await session.execute(text("SET LOCAL statement_timeout='5s'"))
    await session.execute(text("SET LOCAL lock_timeout='2s'"))
    await session.execute(
        text("SELECT pg_advisory_xact_lock_shared(hashtextextended(:key,0))"),
        {"key": SCHEMA_ADMISSION_LOCK_KEY},
    )
    if (
        await session.scalar(text("SELECT version_num FROM alembic_version"))
        != CURRENT_MIGRATION_HEAD
    ):
        raise ValueError("MONITOR_SCHEMA_UNAVAILABLE")
    if wait_for_account:
        if not await try_lock_portfolio_account(session, account_id):
            waiting_at = await session.scalar(select(func.clock_timestamp()))
            if not isinstance(waiting_at, datetime) or _bucket(waiting_at) != scheduled:
                raise ValueError("MONITOR_REFRESH_BUCKET_UNAVAILABLE")
            raise _RefreshAccountLockBusy
    else:
        await lock_portfolio_account(session, account_id)
    now = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(now, datetime) or _bucket(now) != scheduled:
        raise ValueError("MONITOR_REFRESH_BUCKET_UNAVAILABLE")
    account = await session.get(PaperAccountRecord, account_id)
    if account is None or account.capability != "simulation_write_internal":
        raise ValueError("MONITOR_ACCOUNT_UNAVAILABLE")
    calendar = await load_agent_paper_service_calendar_authority(
        session, now=now, expected_calendar_authority_id=calendar_id
    )
    if not calendar.market_open_at <= now < calendar.market_close_at:
        return now, ()
    candidate, _ = await validate_agent_paper_candidate_batch(
        session,
        batch_id=settings.agent_paper_candidate_batch_id,
        account_id=account_id,
        as_of=now,
        independent_research=True,
    )
    return now, tuple(sorted(candidate.instrument_ids, key=str))


def _require_claim_time(deadline: asyncio.Timeout | None) -> None:
    end = deadline.when() if deadline is not None else None
    if end is not None and end - get_running_loop().time() <= _MIN_CLAIM_REMAINING_SECONDS:
        raise TimeoutError


@dataclass
class _ClaimTiming:
    batch_ns: int
    ordinal: int
    started_ns: int = field(default_factory=monotonic_ns)
    phase: Literal[
        "before_queue",
        "account_turn",
        "before_claim",
        "claim",
        "before_commit",
        "commit",
        "account_busy",
    ] = "before_queue"
    lock_misses: int = 0

    def diagnostic(self) -> dict[str, str | int]:
        now = monotonic_ns()
        return {
            "claim_phase": self.phase,
            "claim_ordinal": self.ordinal,
            "account_lock_misses": self.lock_misses,
            "batch_elapsed_ms": (now - self.batch_ns) // 1_000_000,
            "claim_elapsed_ms": (now - self.started_ns) // 1_000_000,
        }


async def _refresh_transaction[T](
    factory: async_sessionmaker[AsyncSession],
    settings: EngineSettings,
    operation: Callable[[AsyncSession], Awaitable[T]],
    *,
    claim_deadline: asyncio.Timeout | None = None,
    timing: _ClaimTiming | None = None,
) -> T:
    # The enclosing refresh deadline still applies. Only a confirmed pre-write
    # lock miss can wait; errors from executing or committing a claim propagate.
    while True:
        operation_rejection: ValueError | None = None
        # Do not queue behind another account operation if a previous issuer
        # already consumed the minimum time for a new claim and its receipt.
        if timing is not None:
            timing.phase = "before_queue"
        _require_claim_time(claim_deadline)
        if timing is not None:
            timing.phase = "account_turn"
        try:
            async with account_transaction_turn(settings), factory() as session, session.begin():
                try:
                    if timing is not None:
                        timing.phase = "before_claim"
                    _require_claim_time(claim_deadline)
                    if timing is not None:
                        timing.phase = "claim"
                    result = await operation(session)
                    # Scope validation or an audit lock may have consumed the
                    # remaining time. Roll back here, before publishing a claim.
                    if timing is not None:
                        timing.phase = "before_commit"
                    _require_claim_time(claim_deadline)
                    if timing is not None:
                        timing.phase = "commit"
                    return result
                except ValueError as error:
                    operation_rejection = error
                    raise
        except _RefreshAccountLockBusy:
            if timing is not None:
                timing.phase = "account_busy"
                timing.lock_misses += 1
            # Release both the database transaction and the local scheduling turn.
            await asyncio.sleep(1)
        except ValueError as error:
            # Only validation from the operation is local to this issuer. A
            # different failure from the transaction boundary blocks the batch.
            if error is not operation_rejection:
                raise RuntimeError("SEC_REFRESH_TRANSACTION_UNCONFIRMED") from error
            raise


async def _claim(
    session: AsyncSession,
    settings: EngineSettings,
    *,
    account_id: UUID,
    calendar_id: UUID,
    instrument_id: UUID,
    scheduled: datetime,
    repo_root: Path,
    contact: str | None,
    candidate_keys: tuple[str, ...] = (),
    restricted_worker: str | None = None,
    expected_probe: "ResearchOnlyState | None" = None,
    first_restricted_bucket: datetime | None = None,
    managed_attempt: UUID | None = None,
    wait_for_account: bool = False,
) -> dict[str, object] | None:
    if expected_probe is not None and restricted_worker != expected_probe.worker:
        raise ValueError("MONITOR_SCOPE_INVALID")
    now, instruments = await _scope(
        session,
        settings,
        account_id,
        calendar_id,
        scheduled,
        wait_for_account=wait_for_account,
    )
    from nexus.ops.monitor_probe_idle import (
        require_held_disclosure_closed,
        require_monitor_probe_idle,
    )
    from nexus.paper.host_probe_state import (
        DENY_REASON,
        ManualUnknownResearchHold,
        ResearchOnlyState,
        SaturatedResearchOnlyState,
        SynthesisTimeoutResearchHold,
        require_monitor_only_capture,
        require_observation_host,
        verify_research_only_binding,
    )

    if isinstance(
        expected_probe,
        ManualUnknownResearchHold | SaturatedResearchOnlyState | SynthesisTimeoutResearchHold,
    ) and scheduled <= datetime.fromisoformat(expected_probe.recorded_at):
        raise ValueError("MONITOR_REFRESH_BUCKET_UNAVAILABLE")
    managed_source: ResearchOnlyState | None = None
    if restricted_worker is None:
        admitting = await require_observation_host(session, account_id)
        if managed_attempt is not None:
            if not isinstance(admitting, ResearchOnlyState) or (
                admitting.operation_id != str(managed_attempt)
            ):
                raise ValueError("MONITOR_SCOPE_INVALID")
            managed_source = admitting
    else:
        if managed_attempt is not None:
            raise ValueError("MONITOR_SCOPE_INVALID")
        await require_monitor_only_capture(
            session, account_id, restricted_worker, expected_probe=expected_probe
        )
    # A rejected pause retains the activation timestamp, not the time of denial.
    # The host sets this floor *after* the exact denial has been read back.
    denied = type(expected_probe) is ResearchOnlyState and expected_probe.reason == DENY_REASON
    if denied:
        assert expected_probe is not None
        if (
            not restricted_worker
            or expected_probe.pause_outcome != "rejected"
            or type(expected_probe.total) is not int
            or type(expected_probe.consecutive) is not int
            or not 0 < expected_probe.consecutive <= expected_probe.total
        ):
            raise ValueError("MONITOR_SCOPE_INVALID")
        if (
            not isinstance(first_restricted_bucket, datetime)
            or first_restricted_bucket.utcoffset() != timedelta()
            or _bucket(first_restricted_bucket) != first_restricted_bucket
            or first_restricted_bucket <= datetime.fromisoformat(expected_probe.recorded_at)
            or scheduled < first_restricted_bucket
        ):
            raise ValueError("MONITOR_REFRESH_BUCKET_UNAVAILABLE")
    elif first_restricted_bucket is not None:
        raise ValueError("MONITOR_SCOPE_INVALID")
    inspect_closures = denied or isinstance(
        expected_probe, ManualUnknownResearchHold | SynthesisTimeoutResearchHold
    )
    reviewed_closure = None
    if expected_probe is None:
        await require_held_disclosure_closed(session, account_id)
    elif inspect_closures:
        if instrument_id not in instruments:
            return None
        # Keep the account → security → audit lock order used by publication.
        await lock_security(session, account_id=account_id, instrument_id=instrument_id)
        # The historical close reader fences the chain only when its pinned
        # claim exists. Protect quiescence-only histories through publication too.
        if (
            denied
            and await session.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended('nexus:audit-chain',2020))")
            )
            is not True
        ):
            raise ValueError("HOST_READ_PROBE_STATE_INVALID")
        reviewed_closure = await require_monitor_probe_idle(
            session,
            account_id,
            continuation_repo_root=repo_root,
            accept_historical_capture_close=True,
            accept_quiesced_captures=denied
            or isinstance(expected_probe, ManualUnknownResearchHold),
        )
        if denied:
            # Full history validation can take time. Re-check liveness without
            # acquiring any account lock after the audit fence.
            await verify_research_only_binding(session, expected_probe)
    else:
        reviewed_closure = await require_monitor_probe_idle(
            session,
            account_id,
            continuation_repo_root=repo_root,
        )
    if instrument_id not in instruments:
        return None
    if not inspect_closures:
        await lock_security(session, account_id=account_id, instrument_id=instrument_id)
    from nexus.monitoring.durable_sec_host import claim_refresh, registered_rule

    rule = await registered_rule(session, account_id, instrument_id)
    if rule is not None:
        # The bound issuer, current identity and prior index often reference
        # the same originals. Scope versioned bytes and registrations to this
        # one claim. Every reader still validates aliases, receipts and time.
        with (
            identity_parse_scope(reuse_cover_parses=True),
            evidence_read_scope(session),
            artifact_read_scope(session),
        ):
            return await claim_refresh(
                session,
                rule=rule,
                now=now,
                scheduled=scheduled,
                repo_root=repo_root,
                contact=contact,
                candidate_keys=candidate_keys,
                restricted_scope=(restricted_worker, calendar_id) if restricted_worker else None,
                restricted_probe_total=expected_probe.total if expected_probe is not None else None,
                reviewed_closure=reviewed_closure,
                managed_source=managed_source,
            )
    if restricted_worker is not None:
        return None
    plan = await session.scalar(
        select(MonitorPlan)
        .where(
            MonitorPlan.account_id == account_id,
            MonitorPlan.instrument_id == instrument_id,
            MonitorPlan.kind == "disclosure",
        )
        .order_by(MonitorPlan.generation.desc())
        .limit(1)
    )
    if plan is None or not plan.effective_at <= now < plan.valid_until:
        return None
    if not await disclosure_source_current(session, plan, now):
        return None
    proposal = await _bound_proposal(session, plan, now)
    store = configured_exhibit_store(session)
    baseline_row, baseline = await _capture(
        session, store, snapshot_id=proposal.baseline_snapshot_id, as_of=proposal.baseline_as_of
    )
    if (baseline_row.revision, baseline.instrument_id, baseline.issuer_cik) != (
        proposal.baseline_hash,
        instrument_id,
        proposal.issuer_cik,
    ):
        raise ValueError("SEC_BASELINE_INVALID")
    from nexus.monitoring.disclosure_forward import ForwardObservation

    observation = await read_disclosure_observation(session, plan=plan, now=now)
    if observation.reason == "SEC_INDEX_FORWARD_EVIDENCE_INVALID":
        return {"status": "unknown", "reason": observation.reason}
    # Successor custody keeps the original comparison route even when the new
    # research baseline is a complete legacy capture. It is not a new origin.
    from nexus.monitoring.recent_positive_policy import RecentPositiveObservation

    recent_positive = isinstance(observation, RecentPositiveObservation)
    listed_history = (
        False
        if recent_positive
        else isinstance(observation, ForwardObservation) or not baseline.history_complete
    )
    if (
        (not listed_history or isinstance(observation, ForwardObservation))
        and observation.current_snapshot_id is not None
        and observation.reason
        in {
            None,
            "SEC_INDEX_COVERAGE_UNAVAILABLE",
            "SEC_INDEX_EVENT_CONFLICT",
            "SEC_INDEX_FORWARD_BASELINE_ESTABLISHED",
            "SEC_RECENT_NO_NEW_TARGET_CONFIRMED",
        }
        and observation.received_at is not None
        and timedelta(0)
        <= now - observation.received_at
        <= timedelta(seconds=REUSE_MAX_AGE_SECONDS)
    ):
        return None
    previous = await session.scalar(
        select(AuditEvent.id)
        .where(
            AuditEvent.action == CLAIM,
            AuditEvent.payload["account_id"].astext == str(account_id),
            AuditEvent.payload["instrument_id"].astext == str(instrument_id),
            AuditEvent.payload["feed"].astext == FEED,
            AuditEvent.payload["scheduled_at"].astext == scheduled.isoformat(),
        )
        .limit(1)
    )
    if previous is not None:
        return {"status": "already_claimed"}
    if contact is None:
        return {"status": "blocked", "reason": "SEC_MONITOR_CONTACT_REQUIRED"}
    # Object readback may take time; eligibility must still hold when the claim commits.
    claimed_at = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(claimed_at, datetime) or _bucket(claimed_at) != scheduled:
        raise ValueError("MONITOR_REFRESH_BUCKET_UNAVAILABLE")
    if not plan.effective_at <= claimed_at < plan.valid_until:
        return None
    operation = uuid4()
    archive = _archive_root(repo_root) / f"index-{baseline.issuer_cik}-{operation}"
    claim: dict[str, object] = {
        "operation_id": str(operation),
        "account_id": str(account_id),
        "instrument_id": str(instrument_id),
        "plan_id": str(plan.id),
        "baseline_snapshot_id": str(baseline_row.id),
        "baseline_hash": baseline_row.revision,
        "identity_snapshot_id": str(baseline.identity_snapshot_id),
        "issuer_cik": baseline.issuer_cik,
        "feed": FEED,
        "listed_history": listed_history,
        "observation_policy": (
            observation.policy if isinstance(observation, RecentPositiveObservation) else None
        ),
        "scheduled_at": scheduled.isoformat(),
        "archive_dir": str(archive),
    }
    await append_audit_event(
        session,
        actor_id="research-monitor",
        action=CLAIM,
        schema_version=SCHEMA,
        payload=claim,
        occurred_at=claimed_at,
    )
    return claim


def _request_count(archive: Path, *, listed_history: bool = False) -> int | None:
    path = archive / "result.json"
    try:
        if path.is_symlink() or path.stat().st_size > 65536:
            return None
        result = json.loads(path.read_bytes())
        if not isinstance(result, dict):
            return None
        count = result.get("requests")
        if type(count) is not int or not 0 <= count <= 2:
            return None
        if not listed_history:
            return count
        for name in ("history-result.json", "history-failure.json"):
            history = archive / name
            if history.exists():
                if history.is_symlink() or history.stat().st_size > 65536:
                    return None
                extra = json.loads(history.read_bytes()).get("requests")
                return count + extra if type(extra) is int and 0 <= extra <= 2 else None
        # No registered history attempt count is not proof of zero extra calls.
        return None
    except (OSError, ValueError, TypeError):
        return None


_RefreshPoint = Literal[
    "scope", "claim", "collect", "receipt", "failure_receipt", "discovery", "cleanup"
]


@dataclass
class _CollectionTiming:
    started_ns: int = field(default_factory=monotonic_ns)
    phase: "SecIndexPhase" = "client_open"
    phase_started_ns: int | None = None

    def enter(self, phase: "SecIndexPhase") -> None:
        self.phase = phase
        self.phase_started_ns = monotonic_ns()


_ReceiptPhase = Literal["account_turn", "db_clock", "originals", "audit", "commit"]


@dataclass
class _ReceiptTiming:
    phase: _ReceiptPhase = "account_turn"
    started_ns: int = field(default_factory=monotonic_ns)
    completed_ms: dict[_ReceiptPhase, int] = field(default_factory=dict)

    def enter(self, phase: _ReceiptPhase) -> None:
        now = monotonic_ns()
        self.completed_ms[self.phase] = (now - self.started_ns) // 1_000_000
        self.started_ns = now
        self.phase = phase

    def diagnostic(self) -> dict[str, str | int]:
        return {
            "receipt_phase": self.phase,
            "receipt_phase_elapsed_ms": (monotonic_ns() - self.started_ns) // 1_000_000,
            **{f"receipt_{phase}_ms": elapsed for phase, elapsed in self.completed_ms.items()},
        }


@asynccontextmanager
async def _timed_receipt_turn(
    settings: EngineSettings,
    timing: _ReceiptTiming,
    claim: dict[str, object],
    restricted_worker: str | None,
) -> AsyncIterator[int]:
    # Ordinary durable receipts only verify originals and append under the
    # capture and audit locks. Origin publication and restricted flows still queue.
    ordinary = (
        restricted_worker is None
        and "restricted_worker" not in claim
        and claim.get("durable_sec") is True
        and claim.get("listed_history") is False
    )
    async with nullcontext() if ordinary else account_transaction_turn(settings):
        timing.enter("db_clock")
        yield timing.started_ns


def _report_refresh_failure(
    scheduled_at: datetime,
    point: _RefreshPoint,
    error: Exception,
    collection: _CollectionTiming | None = None,
    *,
    receipt_timing: _ReceiptTiming | None = None,
    claim_timing: _ClaimTiming | None = None,
    operation_id: str | None = None,
) -> None:
    try:
        payload: dict[str, str | int] = {
            "event": "research.monitor.disclosure_refresh_failed",
            "scheduled_at": scheduled_at.isoformat(),
            "failure_point": point,
            "failure_code": (
                error.error_code
                if isinstance(error, ProviderObjectIOUnavailable)
                else exception_code(error)
            ),
        }
        if operation_id is not None:
            payload["operation_id"] = operation_id
        if point == "claim" and claim_timing is not None:
            payload.update(claim_timing.diagnostic())
        if point in {"receipt", "failure_receipt"} and receipt_timing is not None:
            payload.update(receipt_timing.diagnostic())
        if point == "collect" and collection is not None:
            now = monotonic_ns()
            phase_started = collection.phase_started_ns or collection.started_ns
            payload["collection_phase"] = collection.phase
            payload["collection_phase_elapsed_ms"] = (now - phase_started) // 1_000_000
            payload["collection_elapsed_ms"] = (now - collection.started_ns) // 1_000_000
        if isinstance(error, IdentityCollectionFailure):
            payload["sec_failure_code"] = error.failure_code
            payload["sec_stage"] = error.stage
            payload.update(error.http_timeout_diagnostics)
        print(json.dumps(payload, sort_keys=True), file=sys.stderr, flush=True)
    except Exception:
        # Logging must never change the source outcome or transaction cleanup.
        pass


def _report_failure_receipt_committed(
    scheduled_at: datetime,
    operation_id: str,
    waiting_at_ns: int,
    acquired_at_ns: int,
    committed_at_ns: int,
) -> None:
    try:
        print(
            json.dumps(
                {
                    "event": "research.monitor.disclosure_failure_receipt_committed",
                    "scheduled_at": scheduled_at.isoformat(),
                    "operation_id": operation_id,
                    "account_turn_wait_ms": (acquired_at_ns - waiting_at_ns) // 1_000_000,
                    "receipt_transaction_ms": (committed_at_ns - acquired_at_ns) // 1_000_000,
                },
                sort_keys=True,
            ),
            file=sys.stderr,
            flush=True,
        )
    except Exception:
        # The receipt was already committed. Diagnostics do not change its outcome.
        pass


async def refresh_disclosure_observations(
    settings: EngineSettings,
    *,
    account_id: UUID,
    calendar_authority_id: UUID,
    scheduled_at: datetime,
    environment: dict[str, str],
    repo_root: Path,
    candidate_hints: dict[UUID, tuple[str, ...]] | None = None,
    only_instrument: UUID | None = None,
    restricted_worker: str | None = None,
    expected_probe: "ResearchOnlyState | None" = None,
    first_restricted_bucket: datetime | None = None,
    managed_attempt: UUID | None = None,
) -> dict[str, object]:
    """Refresh exact installed issuers once; failures never authorize research or execution."""
    if (
        not settings.agent_paper_cycle_enabled
        or settings.agent_paper_formal_model_config_id is None
    ):
        return _result("disabled")
    if account_id != settings.agent_paper_account_id or (
        expected_probe is not None and restricted_worker != expected_probe.worker
    ):
        return _result("blocked", reason="MONITOR_SCOPE_INVALID")
    scheduled_at = require_utc(scheduled_at)
    if _bucket(scheduled_at) != scheduled_at:
        return _result("blocked", reason="MONITOR_REFRESH_BUCKET_UNAVAILABLE")
    _validate_local_database(settings.database_url)
    # Match sec_index_local's local-store gate before any baseline object reads.
    if urlsplit(settings.object_store_endpoint or "").hostname not in {
        "127.0.0.1",
        "localhost",
        "::1",
    }:
        return _result("blocked", reason="SEC_INDEX_LOCAL_STORE_REQUIRED")
    # A missing contact is relevant only when an actual stale issuer needs collection.
    contact = None
    if environment.get("SEC_CONTACT"):
        try:
            _contact(environment["SEC_CONTACT"])
            contact = environment["SEC_CONTACT"]
        except ValueError:
            pass
    factory = session_factory(settings)
    items: list[dict[str, object]] = []
    requests: int | None = 0
    in_flight = False
    receipt_timing: _ReceiptTiming | None = None
    operation_id: str | None = None
    point: _RefreshPoint = "scope"
    collection: _CollectionTiming | None = None
    claim_timing: _ClaimTiming | None = None
    batch_ns = monotonic_ns()
    try:
        async with asyncio.timeout(TOTAL_TIMEOUT_SECONDS) as deadline:
            _, instruments = await _refresh_transaction(
                factory,
                settings,
                partial(
                    _scope,
                    settings=settings,
                    account_id=account_id,
                    calendar_id=calendar_authority_id,
                    scheduled=scheduled_at,
                    wait_for_account=True,
                ),
            )
            if not instruments:
                return _result("market_closed")
            if only_instrument is not None:
                if only_instrument not in instruments:
                    return _result("blocked", reason="MONITOR_SCOPE_INVALID")
                instruments = (only_instrument,)
            directory_in_bucket = (
                SecDirectoryInBucket(scheduled_at) if len(instruments) > 1 else None
            )
            for ordinal, instrument in enumerate(instruments, start=1):
                point = "claim"
                claim_timing = _ClaimTiming(batch_ns, ordinal)
                try:
                    claim = await _refresh_transaction(
                        factory,
                        settings,
                        partial(
                            _claim,
                            settings=settings,
                            account_id=account_id,
                            calendar_id=calendar_authority_id,
                            instrument_id=instrument,
                            scheduled=scheduled_at,
                            repo_root=repo_root,
                            contact=contact,
                            candidate_keys=(candidate_hints or {}).get(instrument, ()),
                            restricted_worker=restricted_worker,
                            expected_probe=expected_probe,
                            first_restricted_bucket=first_restricted_bucket,
                            managed_attempt=managed_attempt,
                            wait_for_account=True,
                        ),
                        claim_deadline=deadline,
                        timing=claim_timing,
                    )
                except ValueError as error:
                    _report_refresh_failure(scheduled_at, point, error)
                    items.append({"status": "unknown", "reason": "SEC_BASELINE_SCOPE_UNAVAILABLE"})
                    continue
                if claim is None:
                    continue
                if "status" in claim:
                    items.append(claim)
                    continue
                archive = Path(str(claim["archive_dir"]))
                operation_id = str(claim["operation_id"])
                receipt_timing = None
                in_flight = True
                result_ready = False
                point = "collect"
                collection = _CollectionTiming() if claim.get("durable_sec") is True else None
                # No suspension between the committed claim and registration.
                finish_receipt = begin_disclosure_receipt(settings)
                try:
                    async with _client() as client:
                        if collection is not None:
                            from nexus.ops.durable_sec_index_local import collect_durable_index

                            with identity_parse_scope(reuse_cover_parses=True):
                                collected = await collect_durable_index(
                                    settings,
                                    identity_snapshot_id=UUID(str(claim["identity_snapshot_id"])),
                                    archive_dir=archive,
                                    contact=contact or "",
                                    client=client,
                                    directory_in_bucket=directory_in_bucket,
                                    on_phase=collection.enter,
                                )
                            collection.enter("client_close")
                        else:
                            collected = await collect_index(
                                settings,
                                identity_snapshot_id=UUID(str(claim["identity_snapshot_id"])),
                                archive_dir=archive,
                                contact=contact or "",
                                client=client,
                                listed_history=claim.get("listed_history") is True,
                            )
                    point = "receipt"
                    receipt_timing = _ReceiptTiming()
                    async with (
                        _timed_receipt_turn(settings, receipt_timing, claim, restricted_worker),
                        factory() as session,
                        session.begin(),
                    ):
                        now = await session.scalar(select(func.clock_timestamp()))
                        if not isinstance(now, datetime):
                            raise ValueError("MONITOR_CLOCK_UNAVAILABLE")
                        receipt_timing.enter("originals")
                        from nexus.research.sec_listed_storage import read_listed_capture

                        if claim.get("durable_sec") is True:
                            from nexus.research.durable_sec_index_storage import (
                                read_durable_index_capture,
                            )

                            with identity_parse_scope(reuse_cover_parses=True):
                                row, durable_capture = await read_durable_index_capture(
                                    session,
                                    configured_exhibit_store(session),
                                    snapshot_id=UUID(str(collected["snapshot_id"])),
                                    as_of=now,
                                )
                            index = durable_capture.index
                        else:
                            reader = (
                                read_listed_capture if claim.get("listed_history") else _capture
                            )
                            row, index = await reader(
                                session,
                                configured_exhibit_store(session),
                                snapshot_id=UUID(str(collected["snapshot_id"])),
                                as_of=now,
                            )
                        if (index.instrument_id, index.issuer_cik, index.identity_snapshot_id) != (
                            instrument,
                            claim["issuer_cik"],
                            UUID(str(claim["identity_snapshot_id"])),
                        ) or not timedelta(0) <= now - index.received_at <= timedelta(seconds=300):
                            raise ValueError("SEC_INDEX_IDENTITY_INVALID")
                        if claim.get("listed_history"):
                            from nexus.monitoring.disclosure_forward import establish_origin

                            session.info["sec_exhibit_store"] = configured_exhibit_store(session)
                            await establish_origin(
                                session,
                                plan_id=UUID(str(claim["plan_id"])),
                                capture_id=row.id,
                                now=now,
                            )
                        item = {
                            "status": "refreshed",
                            "snapshot_id": str(row.id),
                            "snapshot_hash": row.revision,
                            "provider_requests": collected["provider_requests"],
                        }
                        receipt_timing.enter("audit")
                        receipt = await append_audit_event(
                            session,
                            actor_id="research-monitor",
                            action=RESULT,
                            schema_version=SCHEMA,
                            occurred_at=now,
                            payload={**claim, **item},
                        )
                        result_ready = True
                        receipt_timing.enter("commit")
                    if claim.get("durable_sec") is True and restricted_worker is None:
                        item.update(
                            instrument_id=str(instrument),
                            operation_id=claim["operation_id"],
                            receipt_id=str(receipt.id),
                        )
                except SQLAlchemyError:
                    # A database commit outcome is unknown; never fabricate a terminal result.
                    raise
                except Exception as error:
                    # The body finished; any exit failure can be a lost commit
                    # acknowledgement even when the driver does not wrap it.
                    if result_ready:
                        raise
                    _report_refresh_failure(
                        scheduled_at,
                        point,
                        error,
                        collection,
                        receipt_timing=receipt_timing,
                        operation_id=operation_id,
                    )
                    point = "failure_receipt"
                    receipt_timing = None
                    # A terminal identity failure cannot have reached the later
                    # listed-history collector. Its own receipt already has the full count.
                    count = (
                        error.attempted_requests
                        if isinstance(error, IdentityCollectionFailure)
                        else _request_count(
                            archive, listed_history=claim.get("listed_history") is True
                        )
                    )
                    item = {
                        "status": "failed",
                        "reason": "SEC_INDEX_REFRESH_FAILED",
                        "provider_requests": count,
                    }
                    receipt_timing = _ReceiptTiming()
                    waiting_at_ns = receipt_timing.started_ns
                    async with (
                        _timed_receipt_turn(
                            settings, receipt_timing, claim, restricted_worker
                        ) as acquired_at_ns,
                        factory() as session,
                        session.begin(),
                    ):
                        now = await session.scalar(select(func.clock_timestamp()))
                        if not isinstance(now, datetime):
                            raise ValueError("MONITOR_CLOCK_UNAVAILABLE")
                        receipt_timing.enter("audit")
                        await append_audit_event(
                            session,
                            actor_id="research-monitor",
                            action=RESULT,
                            schema_version=SCHEMA,
                            occurred_at=now,
                            payload={**claim, **item},
                        )
                        receipt_timing.enter("commit")
                    _report_failure_receipt_committed(
                        scheduled_at, operation_id, waiting_at_ns, acquired_at_ns, monotonic_ns()
                    )
                finally:
                    finish_receipt()
                observed_count = item["provider_requests"]
                requests = (
                    requests + observed_count
                    if isinstance(requests, int) and isinstance(observed_count, int)
                    else None
                )
                items.append(item)
                in_flight = False
                if restricted_worker is not None:
                    from nexus.monitoring.durable_sec_host import record_restricted_discovery

                    point = "discovery"
                    observation_ready = False
                    try:
                        async with (
                            account_transaction_turn(settings),
                            factory() as session,
                            session.begin(),
                        ):
                            check = await record_restricted_discovery(
                                session,
                                settings=settings,
                                account_id=account_id,
                                calendar_id=calendar_authority_id,
                                instrument_id=instrument,
                                scheduled_at=scheduled_at,
                                worker=restricted_worker,
                                operation_id=UUID(str(claim["operation_id"])),
                                expected_probe=expected_probe,
                            )
                            observation_ready = True
                        item["check_id"] = str(check.id)
                    except Exception as error:
                        # Keep the committed collection receipt; never retry the write
                        # or infer a check outcome from a missing acknowledgement.
                        _report_refresh_failure(scheduled_at, point, error)
                        if expected_probe is not None and (
                            observation_ready or not isinstance(error, ValueError)
                        ):
                            return _result(
                                "unknown",
                                reason=OBSERVATION_WRITE_UNCONFIRMED,
                                provider_requests=requests,
                                items=items,
                            )
                        if not isinstance(error, ValueError | OSError | SQLAlchemyError):
                            raise
                        item["check_status"] = "unknown"
                        item["check_reason"] = (
                            "MONITOR_REFRESH_BUCKET_UNAVAILABLE"
                            if isinstance(error, ValueError)
                            and error.args == ("MONITOR_REFRESH_BUCKET_UNAVAILABLE",)
                            else "SEC_OBSERVATION_CHECK_UNAVAILABLE"
                        )
    except TimeoutError as error:
        _report_refresh_failure(
            scheduled_at,
            point,
            error,
            collection,
            receipt_timing=receipt_timing,
            claim_timing=claim_timing,
            operation_id=operation_id if in_flight else None,
        )
        # Only a managed pre-write miss can account for the earlier receipts.
        # A timeout inside the claim or its commit is never a negative receipt.
        if (
            managed_attempt is not None
            and restricted_worker is None
            and point == "claim"
            and not in_flight
            and claim_timing is not None
            and claim_timing.phase in DISCLOSURE_PRECLAIM_PHASES
            and all(item.get("status") == "refreshed" and item.get("receipt_id") for item in items)
        ):
            return _result(
                # The existing partial bridge rechecks just these same-bucket
                # receipts. No receipt or unconfirmed commit can enter it.
                "partial" if items else "unknown",
                reason="SEC_INDEX_REFRESH_TIMEOUT",
                claim_phase=claim_timing.phase,
                provider_requests=requests,
                items=items,
            )
        return _result(
            "unknown",
            reason=OBSERVATION_WRITE_UNCONFIRMED
            if expected_probe is not None and point == "discovery"
            else "SEC_INDEX_REFRESH_TIMEOUT",
            provider_requests=None,
            items=items,
        )
    except Exception as error:
        missed = (
            isinstance(error, ValueError) and str(error) == "MONITOR_REFRESH_BUCKET_UNAVAILABLE"
        )
        if not missed:
            _report_refresh_failure(
                scheduled_at,
                point,
                error,
                collection,
                receipt_timing=receipt_timing,
                operation_id=operation_id if in_flight else None,
            )
        return _result(
            "missed_bucket" if missed else "unknown",
            reason="MONITOR_REFRESH_BUCKET_UNAVAILABLE"
            if missed
            else "SEC_INDEX_REFRESH_UNAVAILABLE",
            provider_requests=None if in_flight else requests,
            items=items,
        )
    finally:
        try:
            await factory.kw["bind"].dispose()
        except Exception as error:
            _report_refresh_failure(scheduled_at, "cleanup", error)
            raise
    statuses = {item["status"] for item in items}
    if statuses & {"already_claimed", "unknown"} or any(
        item.get("check_status") == "unknown" for item in items
    ):
        status = "unknown"
    elif statuses & {"failed", "blocked"}:
        status = "partial" if "refreshed" in statuses else "blocked"
    else:
        status = "refreshed" if "refreshed" in statuses else "unchanged"
    return _result(status, provider_requests=requests, items=items)
