"""Once-only exact filing collection between short, account-scoped preparation transactions."""

import asyncio
import json
import os
import stat
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from uuid import UUID, uuid4

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.service import append_audit_event
from nexus.monitoring.admission import require_increment_binding
from nexus.monitoring.batch_inputs import SOURCE, prepare_batch_inputs, read_batch_inputs
from nexus.monitoring.daily_consumption import not_daily_covered
from nexus.monitoring.durable_sec_research import CurrentSecCaptureExpired
from nexus.monitoring.mixed_readback import not_mixed_consumed
from nexus.monitoring.storage import lock_security
from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.filing_collection_once import FilingCollectionHeld
from nexus.ops.monitor_content_local import _contact, collect_filing_content
from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch
from nexus.paper.manual_request import require_manual_account_available
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.monitoring import (
    MonitorCheck,
    MonitorIncrement,
    MonitorObservationBatch,
    MonitorTrigger,
)
from nexus.persistence.models.runtime import AuditEvent
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings

CLAIM = "research.monitor.material_collection_claimed"
RESULT = "research.monitor.material_preparation_result"
SCHEMA = "monitor_batch_prepare_v1"
_ACCOUNT_BUSY = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"
_SEC_CAPTURE_EXPIRED = "DURABLE_SEC_CURRENT_CAPTURE_EXPIRED"
_ACCOUNT_WAIT_AFTER_SEC_EXPIRY = "MONITOR_ACCOUNT_WAIT_AFTER_SEC_EXPIRY"
_SEC_DEFERRAL_REASONS = (_SEC_CAPTURE_EXPIRED, _ACCOUNT_WAIT_AFTER_SEC_EXPIRY)
_PREPARATION_INELIGIBLE = "MONITOR_PREPARATION_INELIGIBLE"
_PREPARATION_FAILURE_CODES = frozenset(
    {
        _ACCOUNT_BUSY,
        "CANDIDATE_BATCH_REQUIRED",
        "CANDIDATE_BATCH_INVALID",
        "DURABLE_SEC_RESEARCH_BATCH_SUPERSEDED",
        "DURABLE_SEC_RESEARCH_EVIDENCE_INVALID",
        "DURABLE_SEC_RULE_INACTIVE",
        "MONITOR_AWAITING_RECONCILIATION",
        "MONITOR_BATCH_UNAVAILABLE",
        "MONITOR_CLOCK_UNAVAILABLE",
        "MONITOR_CONTEXT_INVALID",
        "MONITOR_PENDING_OVERFLOW",
        "MONITOR_SCOPE_INVALID",
        "MONITOR_TRIGGER_UNAVAILABLE",
        "MONITOR_ACCOUNT_BUSY_OR_UNKNOWN",
    }
)


def _preparation_failure_code(error: ValueError) -> str:
    if isinstance(error, CurrentSecCaptureExpired):
        return _SEC_CAPTURE_EXPIRED
    # Unknown exception text can contain external input or local configuration.
    code = str(error)
    return code if code in _PREPARATION_FAILURE_CODES else "MONITOR_PREPARATION_UNCLASSIFIED"


def _result(
    batch_id: UUID, status: str, reason: str | None = None, **extra: object
) -> dict[str, object]:
    return {
        "batch_id": str(batch_id),
        "status": status,
        "reason": reason,
        "provider_requests": 0,
        "model_requests": 0,
        "job_created": False,
        "execution_locked": True,
        **extra,
    }


def _deferred_preflight(payload: dict[str, object] | None) -> bool:
    return payload is not None and (
        payload.get("deferred_before_collection") is True
        or payload.get("reason") in _SEC_DEFERRAL_REASONS
    )


async def _history(
    session: AsyncSession, batch: MonitorObservationBatch
) -> tuple[bool, dict[str, object] | None]:
    rows = tuple(
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.action.in_((CLAIM, RESULT)),
                AuditEvent.payload["batch_id"].astext == str(batch.id),
            )
            .order_by(AuditEvent.event_seq)
        )
    )
    return _history_state(batch, rows)


def _history_state(
    batch: MonitorObservationBatch, rows: Iterable[AuditEvent]
) -> tuple[bool, dict[str, object] | None]:
    """Validate one complete, ordered material history, including ownership."""
    claims: set[str] = set()
    settled: set[str] = set()
    latest = None
    for row in rows:
        payload = row.payload
        operation = payload.get("operation_id")
        if (
            row.schema_version != SCHEMA
            or not isinstance(operation, str)
            or payload.get("account_id") != str(batch.account_id)
            or payload.get("instrument_id") != str(batch.instrument_id)
        ):
            return True, None
        if row.action == CLAIM:
            if operation in claims or operation in settled:
                return True, None
            claims.add(operation)
        else:
            if operation in settled or payload.get("status") not in {
                "prepared",
                "preparing",
                "blocked",
                "unknown",
            }:
                return True, None
            account_deferral = "deferred_before_collection" in payload
            reason = payload.get("reason")
            sec_deferral = reason in _SEC_DEFERRAL_REASONS
            if (account_deferral or sec_deferral) and (
                claims
                or (latest is not None and not _deferred_preflight(latest))
                or row.actor_id != "research-monitor"
                or payload.get("status") != "blocked"
                or (
                    account_deferral
                    and (
                        payload.get("deferred_before_collection") is not True
                        or reason != _ACCOUNT_BUSY
                    )
                )
                or (sec_deferral and batch.routing_version != "durable_research_v2")
                or (
                    reason == _ACCOUNT_WAIT_AFTER_SEC_EXPIRY
                    and (latest is None or latest.get("reason") not in _SEC_DEFERRAL_REASONS)
                )
                or any(
                    type(payload.get(key)) is not int or payload[key] != 0
                    for key in ("provider_requests", "model_requests")
                )
                or payload.get("job_created") is not False
                or payload.get("execution_locked") is not True
            ):
                return True, None
            settled.add(operation)
            latest = payload
    return bool(claims - settled), latest


async def inspect_batch_preparation(session: AsyncSession, batch_id: UUID) -> str:
    batch = await session.get(MonitorObservationBatch, batch_id)
    if batch is None:
        return "blocked"
    if batch.routing_version == "durable_research_v2":
        from nexus.monitoring.durable_sec_refreeze import require_current_batch

        try:
            await require_current_batch(session, batch.id)
        except ValueError:
            return "blocked"
    unfinished, latest = await _history(session, batch)
    if unfinished or latest is not None and latest.get("status") == "unknown":
        return "unknown"
    row = await session.scalar(
        select(DataSnapshot)
        .where(DataSnapshot.source == SOURCE, DataSnapshot.provider_object_id == str(batch_id))
        .order_by(DataSnapshot.created_at, DataSnapshot.id)
        .limit(1)
    )
    if row is not None:
        now = await session.scalar(select(func.clock_timestamp()))
        if not isinstance(now, datetime):
            return "unknown"
        return (
            "prepared"
            if await read_batch_inputs(session, snapshot_id=row.id, as_of=now) is not None
            else "blocked"
        )
    if latest is not None and latest.get("status") == "blocked" and not _deferred_preflight(latest):
        return "blocked"
    return "pending"


async def confirm_batch_preparation(
    settings: EngineSettings, *, account_id: UUID, batch_id: UUID
) -> bool:
    _validate_local_database(settings.database_url)
    if account_id != settings.agent_paper_account_id:
        return False
    factory = session_factory(settings)
    try:
        async with factory() as session, session.begin():
            await session.execute(text("SET TRANSACTION READ ONLY"))
            batch = await session.get(MonitorObservationBatch, batch_id)
            if batch is None or batch.account_id != account_id:
                return False
            unfinished, latest = await _history(session, batch)
            return (
                not unfinished
                and latest is not None
                and latest.get("status") in {"prepared", "preparing", "blocked"}
            )
    finally:
        await factory.kw["bind"].dispose()


def _archive_root(repo_root: Path) -> Path:
    if repo_root.is_symlink() or not repo_root.is_dir() or repo_root.stat().st_uid != os.getuid():
        raise ValueError("MONITOR_COLLECTION_DIRECTORY_INVALID")
    root = repo_root.resolve()
    for name in (".secrets", "research-monitor-collections"):
        root = root / name
        if not root.exists() and not root.is_symlink():
            root.mkdir(mode=0o700)
        if (
            root.is_symlink()
            or not root.is_dir()
            or root.stat().st_uid != os.getuid()
            or stat.S_IMODE(root.stat().st_mode) != 0o700
        ):
            raise ValueError("MONITOR_COLLECTION_DIRECTORY_INVALID")
    return root


async def _lock_scope(
    session: AsyncSession, account_id: UUID, batch_id: UUID
) -> tuple[MonitorObservationBatch, datetime]:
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
    await lock_portfolio_account(session, account_id)
    batch = await session.get(MonitorObservationBatch, batch_id, populate_existing=True)
    if batch is None or batch.account_id != account_id:
        raise ValueError("MONITOR_BATCH_UNAVAILABLE")
    await lock_security(session, account_id=account_id, instrument_id=batch.instrument_id)
    now = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(now, datetime):
        raise ValueError("MONITOR_CLOCK_UNAVAILABLE")
    return batch, now


async def _record(
    session: AsyncSession,
    batch: MonitorObservationBatch,
    operation: UUID,
    result: dict[str, object],
    now: datetime,
) -> None:
    completed = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(completed, datetime) or completed < now:
        raise ValueError("MONITOR_CLOCK_UNAVAILABLE")
    await append_audit_event(
        session,
        actor_id="research-monitor",
        action=RESULT,
        schema_version=SCHEMA,
        occurred_at=completed,
        payload={
            **result,
            "operation_id": str(operation),
            "account_id": str(batch.account_id),
            "instrument_id": str(batch.instrument_id),
        },
    )


async def _eligible(
    session: AsyncSession, settings: EngineSettings, batch: MonitorObservationBatch, now: datetime
) -> tuple[MonitorTrigger, ...]:
    if batch.routing_version == "durable_research_v2":
        from nexus.monitoring.durable_sec_refreeze import require_current_batch

        await require_current_batch(session, batch.id)
    await require_manual_account_available(session, account_id=batch.account_id, now=now)
    candidate, _ = await validate_agent_paper_candidate_batch(
        session,
        batch_id=settings.agent_paper_candidate_batch_id,
        account_id=batch.account_id,
        as_of=now,
        independent_research=True,
    )
    if batch.instrument_id not in candidate.instrument_ids:
        raise ValueError("MONITOR_SCOPE_INVALID")
    from nexus.monitoring.mixed_readback import unadmitted_stock_count

    if (
        await unadmitted_stock_count(
            session, account_id=batch.account_id, instrument_id=batch.instrument_id
        )
        > 32
    ):
        raise ValueError("MONITOR_PENDING_OVERFLOW")
    members = tuple(
        await session.scalars(
            select(MonitorTrigger)
            .where(MonitorTrigger.batch_id == batch.id, not_daily_covered(), not_mixed_consumed())
            .order_by(MonitorTrigger.id)
        )
    )
    if not 1 <= len(batch.trigger_ids) <= 32:
        raise ValueError("MONITOR_PENDING_OVERFLOW")
    if {str(t.id) for t in members} != set(batch.trigger_ids) or any(
        t.account_id != batch.account_id
        or t.instrument_id != batch.instrument_id
        or t.status not in {"pending", "blocked"}
        or t.research_run_id is not None
        for t in members
    ):
        raise ValueError("MONITOR_TRIGGER_UNAVAILABLE")
    return members


async def prepare_pending_batch(
    settings: EngineSettings, *, batch_id: UUID, repo_root: Path, sec_contact: str | None = None
) -> dict[str, object]:
    if not settings.agent_paper_cycle_enabled or settings.agent_paper_account_id is None:
        raise ValueError("MONITOR_HOST_DISABLED")
    _validate_local_database(settings.database_url)
    account_id = settings.agent_paper_account_id
    operation = uuid4()
    factory = session_factory(settings)
    try:
        async with factory() as session, session.begin():
            batch, now = await _lock_scope(session, account_id, batch_id)
            from nexus.paper.host_probe_state import require_host_admitting

            await require_host_admitting(session, account_id)
            prior = await session.scalar(
                select(MonitorIncrement).where(MonitorIncrement.batch_id == batch_id)
            )
            if prior is not None:
                run = await session.get(AgentResearchRunRecord, prior.run_id)
                if run is None:
                    raise ValueError("MONITOR_INCREMENT_BINDING_INVALID")
                bound = await require_increment_binding(session, run)
                return _result(
                    batch_id,
                    "blocked",
                    "MONITOR_BATCH_ALREADY_ADMITTED",
                    run_id=str(bound.run_id),
                    job_id=str(bound.job_id),
                )
            state = await inspect_batch_preparation(session, batch_id)
            if state in {"blocked", "unknown"}:
                return _result(batch_id, state, "MONITOR_PREPARATION_" + state.upper())
            phase = "eligibility_before_collection"
            try:
                members = await _eligible(session, settings, batch, now)
                phase = "material_before_collection"
                result = await prepare_batch_inputs(
                    session, account_id=account_id, batch_id=batch_id, now=now
                )
                if (
                    result["status"] == "prepared"
                    or result.get("reason") != "MONITOR_CONTENT_MISSING"
                ):
                    result = {"reason": None, **result}
                    phase = "audit_before_collection"
                    await _record(session, batch, operation, result, now)
                    return result
                phase = "collection_preflight"
                missing = result.get("missing_event_ids")
                if not isinstance(missing, list) or not missing:
                    raise ValueError("MONITOR_CONTEXT_INVALID")
                selected = [
                    t for t in members if t.kind == "disclosure" and t.event_key == missing[0]
                ]
                if len(selected) != 1:
                    raise ValueError("MONITOR_CONTEXT_INVALID")
                trigger = selected[0]
                check = await session.get(MonitorCheck, trigger.check_id)
                if check is None or not isinstance(check.observation, dict):
                    raise ValueError("MONITOR_CONTEXT_INVALID")
                index_id = UUID(str(check.observation["current_snapshot_id"]))
                entry = check.observation.get("entry")
                if not isinstance(entry, dict):
                    raise ValueError("MONITOR_CONTEXT_INVALID")
                accession = str(entry["accession_number"])
                _contact(sec_contact or "")
                archive = _archive_root(repo_root) / str(operation)
            except ValueError as error:
                code = str(error)
                expired_capture = isinstance(error, CurrentSecCaptureExpired)
                if code == _ACCOUNT_BUSY or expired_capture:
                    open_claim, latest = await _history(session, batch)
                    can_defer = (
                        state == "pending"
                        and not open_claim
                        and (latest is None or _deferred_preflight(latest))
                    )
                    if expired_capture:
                        # Older readers can retain this receipt as an ordinary blocked result.
                        code = _SEC_CAPTURE_EXPIRED if can_defer else _PREPARATION_INELIGIBLE
                    result = _result(batch_id, "blocked", code)
                    if can_defer and code == _ACCOUNT_BUSY:
                        if latest is not None and latest.get("reason") in _SEC_DEFERRAL_REASONS:
                            # Keep the remainder of this prefix readable as blocked on rollback.
                            result["reason"] = _ACCOUNT_WAIT_AFTER_SEC_EXPIRY
                        else:
                            result["deferred_before_collection"] = True
                else:
                    if code not in {
                        "MONITOR_PENDING_OVERFLOW",
                        "MONITOR_SCOPE_INVALID",
                        "MONITOR_TRIGGER_UNAVAILABLE",
                        "MONITOR_ACCOUNT_BUSY_OR_UNKNOWN",
                        "SEC_MONITOR_CONTACT_REQUIRED",
                        "MONITOR_COLLECTION_DIRECTORY_INVALID",
                    }:
                        code = _PREPARATION_INELIGIBLE
                    result = _result(batch_id, "blocked", code)
                if code == _PREPARATION_INELIGIBLE:
                    result["preparation_phase"] = phase
                    result["preparation_failure_code"] = _preparation_failure_code(error)
                await _record(session, batch, operation, result, now)
                return result
            await append_audit_event(
                session,
                actor_id="research-monitor",
                action=CLAIM,
                schema_version=SCHEMA,
                occurred_at=now,
                payload={
                    "operation_id": str(operation),
                    "account_id": str(account_id),
                    "instrument_id": str(batch.instrument_id),
                    "batch_id": str(batch_id),
                    "trigger_id": str(trigger.id),
                    "event_key": trigger.event_key,
                    "index_snapshot_id": str(index_id),
                    "accession": accession,
                    "archive_dir": str(archive),
                },
            )
        # No account/security lock or DB transaction is held across this bounded HTTP operation.
        try:
            async with asyncio.timeout(60):
                collected = await collect_filing_content(
                    settings,
                    index_snapshot_id=index_id,
                    accession=accession,
                    archive_dir=archive,
                    contact=sec_contact or "",
                )
        except FilingCollectionHeld as error:
            # This batch did not send. Keep an original pending request eligible
            # for readback without creating another outbound attempt.
            async with factory() as session, session.begin():
                batch, now = await _lock_scope(session, account_id, batch_id)
                state = (
                    "preparing"
                    if str(error) == "SEC_MONITOR_CONTENT_REQUEST_UNCONFIRMED"
                    else "blocked"
                )
                result = _result(batch_id, state, str(error))
                await _record(session, batch, operation, result, now)
                return result
        except Exception:
            receipt = archive / "result.json"
            try:
                if (
                    receipt.is_symlink()
                    or not receipt.is_file()
                    or receipt.stat().st_uid != os.getuid()
                    or stat.S_IMODE(receipt.stat().st_mode) != 0o600
                    or receipt.stat().st_size > 65536
                ):
                    raise ValueError("missing receipt")
                failure = json.loads(receipt.read_bytes())
                count = failure["provider_requests"]
                if (
                    type(count) is not int
                    or not 0 <= count <= 18
                    or failure.get("status") != "unavailable"
                ):
                    raise ValueError("invalid receipt")
            except (OSError, ValueError, KeyError, TypeError):
                # The original claim remains unfinished. Never manufacture a terminal receipt.
                return _result(
                    batch_id, "unknown", "MONITOR_COLLECTION_UNCONFIRMED", provider_requests=None
                )
            async with factory() as session, session.begin():
                batch, now = await _lock_scope(session, account_id, batch_id)
                result = _result(
                    batch_id,
                    "blocked",
                    "MONITOR_CONTENT_COLLECTION_FAILED",
                    provider_requests=count,
                    collection_stage=failure.get("stage")
                    if failure.get("stage") in {"inventory", "documents", "import"}
                    else "unknown",
                )
                await _record(session, batch, operation, result, now)
                return result
        async with factory() as session, session.begin():
            batch, now = await _lock_scope(session, account_id, batch_id)
            if collected["status"] == "archived_unqualified":
                result = _result(
                    batch_id,
                    "blocked",
                    "MONITOR_CONTENT_UNQUALIFIED",
                    provider_requests=collected["provider_requests"],
                    collection_snapshot_id=collected["snapshot_id"],
                    collection_hash=collected["canonical_hash"],
                )
                await _record(session, batch, operation, result, now)
                return result
            phase = "eligibility_after_collection"
            try:
                await _eligible(session, settings, batch, now)
                phase = "material_after_collection"
                result = await prepare_batch_inputs(
                    session, account_id=account_id, batch_id=batch_id, now=now
                )
                if result.get("reason") == "MONITOR_CONTENT_MISSING":
                    result["status"] = "preparing"
                result = {
                    "reason": None,
                    **result,
                    "provider_requests": collected["provider_requests"],
                    "collection_snapshot_id": collected["snapshot_id"],
                    "collection_evidence_ref_id": collected["evidence_ref_id"],
                    "collection_hash": collected["canonical_hash"],
                }
            except ValueError as error:
                result = _result(
                    batch_id,
                    "blocked",
                    _PREPARATION_INELIGIBLE,
                    provider_requests=collected["provider_requests"],
                    preparation_phase=phase,
                    preparation_failure_code=_preparation_failure_code(error),
                )
            await _record(session, batch, operation, result, now)
            return result
    finally:
        await factory.kw["bind"].dispose()
