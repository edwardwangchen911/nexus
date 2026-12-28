"""Explicit execution-occupancy disposition; unknown usage and old execution stay closed."""

import hashlib
import json
from datetime import datetime
from pathlib import Path
from typing import Literal, NotRequired, TypedDict, Unpack
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import ColumnElement, String, cast, or_, select, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.service import append_audit_event
from nexus.domain.time import require_utc
from nexus.jobs.models import job_input_hash
from nexus.paper import synthesis_usage_acceptance as usage
from nexus.paper.host_probe_state import MonitorCleanSynthesis, MonitorSynthesisAncestry
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.agents import AgentPortfolioSynthesisRunRecord
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import AuditEvent, Job, JobAttempt, JobLease, WorkerHeartbeat
from nexus.settings import EngineSettings

ACTION = "paper.synthesis.prepared_execution_disposed"
SCHEMA = "prepared_synthesis_dispose_v1"
ACTOR = "local-user:prepared-synthesis-disposition"
BLOCKED = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"


class _InspectorOptions(TypedDict):
    account_id: UUID
    worker: str
    attempt: UUID
    source_schema: str
    exited_at: datetime
    direct_origin: str
    historical: bool
    proof_at: datetime


class _HostOptions(TypedDict):
    inspector_repo_root: Path | None
    inspector_revision: str | None


class _SourceOptions(TypedDict):
    account_id: UUID
    cycle_id: UUID
    run_id: UUID
    now: datetime
    repo_root: Path
    env_file: Path
    settings: EngineSettings


class MaintenanceOptions(TypedDict):
    account_id: UUID
    cycle_id: UUID
    run_id: UUID
    now: datetime
    repo_root: Path
    env_file: Path
    native_maintenance_settings: NotRequired[EngineSettings | None]
    inspector_repo_root: NotRequired[Path | None]
    inspector_revision: NotRequired[str | None]


class DispositionSource(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    attempt: UUID
    worker: str
    source_schema: str
    version: str
    exited_at: datetime
    clean_stop: str = Field(pattern=r"^[a-f0-9]{64}$")
    maintenance_binding: str = Field(pattern=r"^[a-f0-9]{64}$")
    ancestry: MonitorSynthesisAncestry
    clean: dict[str, object] | None = None


class DispositionReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    cycle_id: UUID
    run_id: UUID
    status: Literal["eligible_at_check", "execution_disposed_usage_unknown"]
    check_only: bool = False
    replayed: bool = False
    usage: Literal["unknown"] = "unknown"
    budget_preserved: Literal[True] = True
    execution_locked: Literal[True] = True


def _source_json(source: DispositionSource) -> str:
    # Original file evidence includes binary float timestamps. Keep the exact
    # JSON types inside an opaque canonical string, never relax the audit format.
    payload = source.model_dump(mode="json")
    # Preserve the original eleven-field ancestry when no mixed-exit proof exists.
    # A real clean_source remains part of the immutable receipt and its comparison.
    if source.ancestry.clean_source is None:
        payload["ancestry"] = payload["ancestry"][:-1]
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _disposition_selector() -> ColumnElement[bool]:
    # A damaged receipt must still fence the old execution identity.
    return or_(
        AuditEvent.action == ACTION,
        AuditEvent.schema_version == SCHEMA,
        AuditEvent.actor_id == ACTOR,
    )


def disposition_for_run(run_id: str | ColumnElement[str]) -> ColumnElement[bool]:
    return _disposition_selector() & or_(
        AuditEvent.payload["run_id"].astext == run_id,
        cast(AuditEvent.canonical_event, JSONB)["payload"]["run_id"].astext == run_id,
    )


async def _records(session: AsyncSession, run_id: UUID) -> list[AuditEvent]:
    return list(
        await session.scalars(
            select(AuditEvent)
            .where(disposition_for_run(str(run_id)))
            .execution_options(populate_existing=True)
        )
    )


async def _facts(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    run_id: UUID,
    source: DispositionSource,
    now: datetime,
) -> dict[str, object]:
    from nexus.agents.paper_context import verified_paper_context_scope
    from nexus.market.current_identity import identity_parse_scope
    from nexus.paper.manual_request import account_history_evidence_scope

    # Reuse only existing immutable-source parsers; dynamic execution, audit,
    # reservation and conflict queries still run on every invocation.
    with (
        identity_parse_scope(reuse_active=True, reuse_cover_parses=True),
        account_history_evidence_scope(session),
    ):
        async with verified_paper_context_scope(
            session,
            reuse_native_semantics=True,
            reuse_active=True,
        ):
            return await _facts_unscoped(
                session,
                account_id=account_id,
                cycle_id=cycle_id,
                run_id=run_id,
                source=source,
                now=now,
            )


async def _facts_unscoped(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    run_id: UUID,
    source: DispositionSource,
    now: datetime,
) -> dict[str, object]:
    from nexus.paper.host_probe_state import (
        _archived_probe_state,
        _monitor_only_origin_hash,
        inspect_clean_monitor_synthesis,
        inspect_monitor_synthesis_successor,
    )

    require_utc(now)
    require_utc(source.exited_at)
    require_utc(source.ancestry.root_exited_at)
    if (
        not source.ancestry.root_exited_at < source.exited_at <= now
        or source.ancestry.root_exit_hash is None
    ):
        raise ValueError(BLOCKED)
    origin = await _monitor_only_origin_hash(
        session,
        account_id=account_id,
        worker=source.worker,
        version=source.version,
        state=await _archived_probe_state(session, account_id, source.worker),
        operation_id=source.attempt,
        exited_at=source.exited_at,
        source_schema=source.source_schema,
        historical=True,
    )
    common: _InspectorOptions = dict(
        account_id=account_id,
        worker=source.worker,
        attempt=source.attempt,
        source_schema=source.source_schema,
        exited_at=source.exited_at,
        direct_origin=origin,
        historical=True,
        proof_at=now,
    )
    if source.clean is None:
        digest, _, hold = await inspect_monitor_synthesis_successor(
            session,
            **common,
            ancestry=source.ancestry,
        )
    else:
        digest, _, hold, _ = await inspect_clean_monitor_synthesis(
            session,
            **common,
            lineage=MonitorCleanSynthesis(source.ancestry, source.clean),
            clean_stop=source.clean_stop,
        )
    if (hold.cycle_id, hold.run_id) != (cycle_id, run_id):
        raise ValueError(BLOCKED)
    evidence = hold.evidence
    if (
        evidence is None
        or evidence.account_id != account_id
        or evidence.proof_at != now
        or not evidence.prepared_only
        or hold.fact_hash
        != job_input_hash({"facts": evidence.fact_hash, "once": evidence.once_hash})
    ):
        raise ValueError(BLOCKED)
    return dict(
        account_id=str(account_id),
        cycle_id=str(cycle_id),
        run_id=str(run_id),
        source_json=_source_json(source),
        fact_hash=evidence.fact_hash,
        source_hash=digest,
        hold_hash=hold.fact_hash,
        once_hash=evidence.once_hash,
        disposition="execution_occupancy_only",
        usage="unknown",
        budget_preserved=True,
        old_execution_allowed=False,
        output_accepted=False,
    )


async def prepared_synthesis_disposed(
    session: AsyncSession,
    *,
    cycle_id: UUID,
    run_id: UUID,
    now: datetime,
    _required_hold: usage.MonitorSynthesisHold | None = None,
    _required_account: UUID | None = None,
) -> bool:
    """Revalidate original facts, not a permanent allow flag; never hides monitor ancestry."""
    records = await _records(session, run_id)
    if not records:
        return False
    if len(records) != 1:
        raise ValueError(BLOCKED)
    row = records[0]
    if (
        row.action != ACTION
        or row.actor_id != ACTOR
        or row.schema_version != SCHEMA
        or row.occurred_at > now
        or row.payload.get("cycle_id") != str(cycle_id)
        or await usage._audits(session, run_id)
        or row.payload.get("budget_preserved") is not True
        or row.payload.get("old_execution_allowed") is not False
        or row.payload.get("output_accepted") is not False
        or not isinstance(raw_source := row.payload.get("source_json"), str)
    ):
        raise ValueError(BLOCKED)
    await usage._require_canonical_audit_event(session, row)
    try:
        source = DispositionSource.model_validate_json(raw_source)
        account = UUID(str(row.payload["account_id"]))
    except (KeyError, TypeError, ValueError):
        raise ValueError(BLOCKED) from None
    if _source_json(source) != row.payload["source_json"]:
        raise ValueError(BLOCKED)
    # Full associated sets are read, including late or future-dated contradictions.
    try:
        proof = await _facts(
            session,
            account_id=account,
            cycle_id=cycle_id,
            run_id=run_id,
            source=source,
            now=row.occurred_at,
        )
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        raise ValueError(BLOCKED) from None
    if row.payload != proof:
        raise ValueError(BLOCKED)
    if _required_hold is not None or _required_account is not None:
        actual_account = await session.scalar(
            select(AgentPaperCycleRecord.account_id)
            .join(
                AgentPortfolioSynthesisRunRecord,
                AgentPortfolioSynthesisRunRecord.cycle_id == AgentPaperCycleRecord.id,
            )
            .where(
                AgentPaperCycleRecord.id == cycle_id, AgentPortfolioSynthesisRunRecord.id == run_id
            )
        )
        if (
            _required_hold is None
            or _required_account is None
            or actual_account != _required_account
            or account != actual_account
            or (_required_hold.cycle_id, _required_hold.run_id) != (cycle_id, run_id)
            or row.payload.get("hold_hash") != _required_hold.fact_hash
        ):
            raise ValueError(BLOCKED)
    return True


async def require_disposed_synthesis_hold(
    session: AsyncSession,
    *,
    account_id: UUID,
    hold: usage.MonitorSynthesisHold,
    now: datetime,
) -> None:
    """Ordinary recovery consumes D without discarding the original monitor root."""
    if not await prepared_synthesis_disposed(
        session, cycle_id=hold.cycle_id, run_id=hold.run_id, now=now
    ):
        raise ValueError(BLOCKED)
    records = await _records(session, hold.run_id)
    if (
        len(records) != 1
        or records[0].payload.get("account_id") != str(account_id)
        or records[0].payload.get("hold_hash") != hold.fact_hash
    ):
        raise ValueError(BLOCKED)


async def require_prepared_dispositions_for_send(
    session: AsyncSession, account_id: UUID, *, now: datetime
) -> None:
    """Final native send rechecks dispositions used for this account, including late conflicts."""
    rows = (
        await session.execute(
            select(
                AuditEvent,
                AgentPortfolioSynthesisRunRecord.cycle_id,
                AgentPortfolioSynthesisRunRecord.id,
                AgentPaperCycleRecord.account_id,
            )
            .select_from(AuditEvent)
            .outerjoin(
                AgentPortfolioSynthesisRunRecord,
                AuditEvent.payload["run_id"].astext
                == AgentPortfolioSynthesisRunRecord.id.cast(String),
            )
            .outerjoin(
                AgentPaperCycleRecord,
                AgentPaperCycleRecord.id == AgentPortfolioSynthesisRunRecord.cycle_id,
            )
            .where(
                _disposition_selector(),
                or_(
                    cast(AuditEvent.canonical_event, JSONB)["payload"]["account_id"].astext
                    == str(account_id),
                    AuditEvent.payload["account_id"].astext == str(account_id),
                    AgentPaperCycleRecord.account_id == account_id,
                ),
            )
            .execution_options(populate_existing=True)
        )
    ).all()
    for event, cycle, run, actual_account in rows:
        if (
            cycle is None
            or run is None
            or actual_account != account_id
            or event.payload.get("account_id") != str(account_id)
            or not await prepared_synthesis_disposed(session, cycle_id=cycle, run_id=run, now=now)
        ):
            raise ValueError(BLOCKED)


async def _source(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    run_id: UUID,
    now: datetime,
    repo_root: Path,
    env_file: Path,
    settings: EngineSettings,
) -> DispositionSource:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.ops.agent_paper_recovery import resolve_monitor_synthesis_ancestry
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    selected = await usage._native_maintenance_source(
        session,
        account_id=account_id,
        cycle_id=cycle_id,
        run_id=run_id,
        now=now,
        repo_root=repo_root,
        env_file=env_file,
        settings=settings,
    )
    # This contract requires an already verified stopped monitor with original root.
    if not isinstance(selected, tuple):
        raise ValueError(BLOCKED)
    attempt, stop, exited, raw = selected
    clean = raw.get("clean_synthesis")
    ancestry = clean.get("ancestry") if isinstance(clean, dict) else raw
    if not isinstance(ancestry, dict) or (clean is not None and not isinstance(clean, dict)):
        raise ValueError(BLOCKED)
    operation = UUID(str(attempt["id"]))
    worker, version = agent_paper_host_identity(
        settings.model_copy(update={"release_revision": str(attempt["revision"])}),
        worker_id=f"agent-paper-loop-{operation}",
        account_id=account_id,
    )
    return DispositionSource(
        attempt=operation,
        worker=worker,
        version=version,
        source_schema=CURRENT_MIGRATION_HEAD,
        exited_at=exited,
        clean_stop=stop,
        maintenance_binding=hashlib.sha256(
            json.dumps(
                [attempt, stop, exited.isoformat(), raw],
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode()
        ).hexdigest(),
        ancestry=resolve_monitor_synthesis_ancestry(settings, account_id, ancestry),
        clean=clean,
    )


async def _maintain(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    run_id: UUID,
    now: datetime,
    repo_root: Path,
    env_file: Path,
    write: bool,
    native_maintenance_settings: EngineSettings | None = None,
    inspector_repo_root: Path | None = None,
    inspector_revision: str | None = None,
) -> DispositionReceipt:
    settings = native_maintenance_settings
    if settings is None or settings.agent_paper_account_id != account_id:
        raise ValueError(BLOCKED)
    if write:
        await lock_portfolio_account(session, account_id)
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    if cycle is None or cycle.account_id != account_id:
        raise ValueError(BLOCKED)
    if await prepared_synthesis_disposed(session, cycle_id=cycle_id, run_id=run_id, now=now):
        return DispositionReceipt(
            cycle_id=cycle_id,
            run_id=run_id,
            status="execution_disposed_usage_unknown",
            replayed=True,
            check_only=not write,
        )
    host_args: _HostOptions = dict(
        inspector_repo_root=inspector_repo_root, inspector_revision=inspector_revision
    )
    usage.require_preparation_host_stopped(repo_root, env_file, **host_args)
    if write:
        from nexus.paper.host_probe_state import _SEND_SCOPE

        if not await session.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended(:scope,0))"),
            {"scope": _SEND_SCOPE + str(account_id)},
        ):
            raise ValueError(BLOCKED)
        # Same NOWAIT fences as ordinary maintenance. Audit and absent-row inserts
        # cannot race this decision; old worker authorization needs these Job rows.
        if not await session.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended('nexus:audit-chain', 2020))")
        ):
            raise ValueError(BLOCKED)
        await session.execute(
            text(
                "LOCK TABLE jobs, job_leases, job_attempts, agent_research_runs, "
                "agent_research_outputs, agent_research_events, agent_daily_budget_reservations, "
                "agent_portfolio_synthesis_runs, agent_portfolio_synthesis_outputs, "
                "agent_portfolio_synthesis_budget_reservations, agent_paper_cycle_events, "
                "strategy_decisions, idempotency_records IN SHARE MODE NOWAIT"
            )
        )
        await session.execute(
            select(Job, JobLease, JobAttempt)
            .join(JobLease, JobLease.job_id == Job.id)
            .join(JobAttempt, JobAttempt.job_id == Job.id)
            .where(Job.payload["run_id"].astext == str(run_id))
            .with_for_update(nowait=True)
            .execution_options(populate_existing=True)
        )
    options: _SourceOptions = dict(
        account_id=account_id,
        cycle_id=cycle_id,
        run_id=run_id,
        now=now,
        repo_root=repo_root,
        env_file=env_file,
        settings=settings,
    )
    source = await _source(session, **options)
    if write:
        await session.execute(
            select(WorkerHeartbeat)
            .where(
                WorkerHeartbeat.queue == "agent_paper",
                WorkerHeartbeat.worker_id.in_((source.worker, source.ancestry.root_worker)),
            )
            .with_for_update(nowait=True)
            .execution_options(populate_existing=True)
        )
    usage.require_preparation_processes_quiescent(native_synthesis_settings=settings)
    if await usage._audits(session, run_id):
        raise ValueError(BLOCKED)
    proof = await _facts(
        session, account_id=account_id, cycle_id=cycle_id, run_id=run_id, source=source, now=now
    )
    await usage.require_other_synthesis_maintenance_history(
        session, account_id=account_id, cycle_id=cycle_id, now=now
    )
    if write:
        await append_audit_event(
            session,
            actor_id=ACTOR,
            action=ACTION,
            schema_version=SCHEMA,
            payload=proof,
            occurred_at=now,
        )
        # The normal account check consumes this disposition, all other gates remain.
        from nexus.paper.manual_request import require_manual_account_available

        await require_manual_account_available(session, account_id=account_id, now=now)
        usage.require_preparation_host_stopped(repo_root, env_file, **host_args)
        if _source_json(await _source(session, **options)) != _source_json(source):
            raise ValueError(BLOCKED)
        usage.require_preparation_processes_quiescent(native_synthesis_settings=settings)
        if not await prepared_synthesis_disposed(
            session, cycle_id=cycle_id, run_id=run_id, now=now
        ):
            raise ValueError(BLOCKED)
    return DispositionReceipt(
        cycle_id=cycle_id,
        run_id=run_id,
        check_only=not write,
        status="execution_disposed_usage_unknown" if write else "eligible_at_check",
    )


async def check_prepared_synthesis_disposition(
    session: AsyncSession, **options: Unpack[MaintenanceOptions]
) -> DispositionReceipt:
    return await _maintain(session, **options, write=False)


async def dispose_prepared_synthesis(
    session: AsyncSession,
    *,
    preserve_unknown_reserve: bool,
    **options: Unpack[MaintenanceOptions],
) -> DispositionReceipt:
    if preserve_unknown_reserve is not True:
        raise ValueError("MANUAL_REQUEST_INVALID")
    return await _maintain(session, **options, write=True)
