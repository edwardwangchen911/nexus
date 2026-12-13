"""Authenticate existing prepared dispositions. Usage stays unknown and replay stays forbidden."""

import json
from datetime import datetime
from typing import TypedDict
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import ColumnElement, String, cast, or_, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.domain.time import require_utc
from nexus.jobs.models import job_input_hash
from nexus.paper import synthesis_usage_acceptance as usage
from nexus.paper.prepared_synthesis_origin import MonitorCleanSynthesis, MonitorSynthesisAncestry
from nexus.persistence.models.agents import AgentPortfolioSynthesisRunRecord
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import AuditEvent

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
    proof_at: datetime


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


async def _records(session: AsyncSession, run_id: UUID) -> list[AuditEvent]:
    return list(
        await session.scalars(
            select(AuditEvent)
            .where(
                _disposition_selector(),
                or_(
                    AuditEvent.payload["run_id"].astext == str(run_id),
                    cast(AuditEvent.canonical_event, JSONB)["payload"]["run_id"].astext
                    == str(run_id),
                ),
            )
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
    from nexus.paper.host_probe_state import _archived_probe_state
    from nexus.paper.prepared_synthesis_origin import (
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
    )
    common: _InspectorOptions = dict(
        account_id=account_id,
        worker=source.worker,
        attempt=source.attempt,
        source_schema=source.source_schema,
        exited_at=source.exited_at,
        direct_origin=origin,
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
    return True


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
