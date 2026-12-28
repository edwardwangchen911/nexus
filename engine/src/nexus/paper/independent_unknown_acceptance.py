"""Explicit independent historical occupancy disposition; unknown money never becomes known."""

import json
from datetime import datetime
from pathlib import Path
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy import String, case, cast, func, literal, literal_column, or_, select, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.ops.pending_probe import probe_independent_proof_step
from nexus.paper.independent_unknown_proof import (
    BLOCKED,
    FACT_FILTERS,
    independent_unknown_proof,
    load_independent_request,
)
from nexus.paper.zero_stage_disposition import SCHEMA as ZERO_STAGE_SCHEMA
from nexus.paper.zero_stage_disposition import selected as zero_stage_selected
from nexus.persistence.models.manual_paper import ManualPaperRequest
from nexus.persistence.models.runtime import AuditEvent, Job, JobLease
from nexus.settings import EngineSettings

ACTION = "paper.independent_unknown.accepted"
SCHEMA = "independent_unknown_accept_v1"
SINGLE_SOL_SCHEMA = "single_sol_unknown_accept_v1"
SHARED_SINGLE_SOL_SCHEMA = "budgeted_sol_unknown_accept_v1"
ACTOR = "local-user:independent-unknown-acceptance"


class IndependentAcceptanceCheck(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    request_id: UUID
    checked_at: datetime
    proof_hash: str
    status: Literal["eligible_at_check", "already_acknowledged"]
    check_only: Literal[True] = True
    budget_preserved: Literal[True] = True
    execution_locked: Literal[True] = True


class IndependentAcceptanceReceipt(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    request_id: UUID
    accepted_at: datetime
    proof_hash: str
    status: Literal["independent_unknown_acknowledged"] = "independent_unknown_acknowledged"
    original_result: Literal["unknown"] = "unknown"
    budget_preserved: Literal[True] = True
    execution_locked: Literal[True] = True
    replayed: bool


AUDIT_CANDIDATE = or_(
    AuditEvent.action == literal(ACTION, literal_execute=True),
    AuditEvent.schema_version.in_(
        [
            literal(s, literal_execute=True)
            for s in (SCHEMA, SINGLE_SOL_SCHEMA, SHARED_SINGLE_SOL_SCHEMA, ZERO_STAGE_SCHEMA)
        ]
    ),
    AuditEvent.actor_id == literal(ACTOR, literal_execute=True),
)
# Match the partial index even for generic prepared plans. A canonical-only
# candidate (including escaped spellings) still needs the original JSON checks.
_CANONICAL_CANDIDATE = or_(
    func.strpos(AuditEvent.canonical_event, literal(SHARED_SINGLE_SOL_SCHEMA, literal_execute=True))
    > literal_column("0"),
    func.strpos(AuditEvent.canonical_event, literal_column("chr(92) || 'u'")) > literal_column("0"),
)


async def _candidates(session: AsyncSession, display: bool) -> tuple[AuditEvent, ...]:
    # Only the workbench display reads the same complete candidate set once
    # for multiple requests. Recheck every candidate and its canonical payload
    # for each request. Preflight, locks and admission always reload explicitly.
    from nexus.agents.paper_context import current_daily_sec_parses
    from nexus.workbench.snapshot_mode import audit_columns, display_mode

    mode = display_mode(session) if display else None
    owner = current_daily_sec_parses(session) if mode is not None else None
    if mode is not None and owner is not None and mode.independent is not None:
        reader, prior, previous = mode.independent
        if reader is owner and audit_columns(session, prior) == previous:
            return prior
        mode.independent = None
    rows = tuple(
        await session.scalars(
            select(AuditEvent).where(AUDIT_CANDIDATE).execution_options(populate_existing=True)
        )
    )
    if (
        mode is not None
        and owner is not None
        and display_mode(session) is mode
        and current_daily_sec_parses(session) is owner
        and (stamp := audit_columns(session, rows)) is not None
    ):
        mode.independent = owner, rows, stamp
    return rows


async def _audits(
    session: AsyncSession, request_id: UUID, *, display: bool = False
) -> list[AuditEvent]:
    rows = await _candidates(session, display)
    result = []
    for audit in rows:
        try:
            canonical = json.loads(audit.canonical_event)["payload"]
            if not isinstance(canonical, dict) or not isinstance(audit.payload, dict):
                raise ValueError(BLOCKED)
            if any(p.get("request_id") == str(request_id) for p in (canonical, audit.payload)):
                if canonical != audit.payload:
                    raise ValueError(BLOCKED)
                result.append(audit)
        except (TypeError, KeyError, ValueError):
            raise ValueError(BLOCKED) from None
    return result


async def _validate(
    session: AsyncSession,
    *,
    row: ManualPaperRequest,
    audit: AuditEvent,
    now: datetime,
    admission: bool = True,
) -> str:
    probe_independent_proof_step("read_scope")
    if admission and await session.scalar(text("SHOW transaction_isolation")) != "read committed":
        raise ValueError(BLOCKED)
    # Native late observation/verification/cleanup writers hold this scope.
    # Keep a validated exception stable until the admission transaction commits.
    try:
        # Service readiness is a database-enforced READ ONLY observation. It
        # cannot acquire row locks or confer execution rights; the later
        # writable admission transaction still obtains the shared scope lock.
        if admission and await session.scalar(text("SHOW transaction_read_only")) != "on":
            await session.execute(
                text("SELECT id FROM research_stage_scope WHERE id=:id FOR SHARE NOWAIT"),
                {"id": row.id},
            )
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) == "55P03":
            raise ValueError(BLOCKED) from None
        raise
    schema = audit.schema_version
    if (
        schema not in {SCHEMA, SINGLE_SOL_SCHEMA, SHARED_SINGLE_SOL_SCHEMA, ZERO_STAGE_SCHEMA}
        or ((schema == SINGLE_SOL_SCHEMA) != (row.contract_version == 4))
        or ((schema == SHARED_SINGLE_SOL_SCHEMA) != (row.contract_version == 5))
    ):
        raise ValueError(BLOCKED)
    proof = await independent_unknown_proof(
        session, row=row, now=now, zero_stage=schema == ZERO_STAGE_SCHEMA
    )
    probe_independent_proof_step("audit_chain")
    digest = job_input_hash(proof)
    payload = {**proof, "proof_hash": digest}
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=audit.event_seq,
            occurred_at=audit.occurred_at,
            actor_id=ACTOR,
            action=ACTION,
            schema_version=schema,
            payload=payload,
        )
    )
    previous = await session.scalar(
        select(AuditEvent.event_hash).where(AuditEvent.event_seq == audit.event_seq - 1)
    )
    if (
        audit.actor_id != ACTOR
        or audit.action != ACTION
        or audit.schema_version != schema
        or audit.occurred_at > now
        or audit.payload != payload
        or audit.chain_version != "audit_jcs_sha256_v1"
        or audit.canonical_event != canonical
        or audit.previous_hash != ("0" * 64 if audit.event_seq == 1 else previous)
        or audit.event_hash != audit_event_hash(audit.previous_hash, canonical)
    ):
        raise ValueError(BLOCKED)
    return digest


async def read_independent_disposition(
    session: AsyncSession, row: ManualPaperRequest, *, now: datetime
) -> Literal["unknown_acknowledged", "recheck_required"] | None:
    """Snapshot presentation only; never grants admission or acquires a writer lock."""
    audits = await _audits(session, row.id, display=True)
    if not audits:
        return None
    if len(audits) != 1:
        return "recheck_required"
    try:
        await _validate(session, row=row, audit=audits[0], now=now, admission=False)
    except ValueError:
        return "recheck_required"
    return "unknown_acknowledged"


async def _require_snapshot_observation_transaction(session: AsyncSession) -> None:
    if (
        await session.scalar(text("SHOW transaction_isolation")) != "repeatable read"
        or await session.scalar(text("SHOW transaction_read_only")) != "on"
    ):
        raise ValueError(BLOCKED)


async def _independent_unknown_snapshot_accepted(
    session: AsyncSession, row: ManualPaperRequest, *, now: datetime
) -> bool:
    """Complete original proof in a precheck snapshot; grants no execution permission."""
    await _require_snapshot_observation_transaction(session)
    audits = await _audits(session, row.id)
    if not audits:
        return False
    if len(audits) != 1:
        raise ValueError(BLOCKED)
    await _validate(session, row=row, audit=audits[0], now=now, admission=False)
    return True


async def independent_unknown_accepted(
    session: AsyncSession, row: ManualPaperRequest, *, now: datetime
) -> bool:
    probe_independent_proof_step("audit_records")
    audits = await _audits(session, row.id)
    if not audits:
        return False
    if len(audits) != 1:
        raise ValueError(BLOCKED)
    await _validate(session, row=row, audit=audits[0], now=now)
    return True


async def require_single_sol_successor_history(
    session: AsyncSession, *, account_id: UUID | None, now: datetime
) -> None:
    """Recheck the historical exception before a new paid send, including after claim."""
    rows = await session.scalars(
        select(ManualPaperRequest).where(
            ManualPaperRequest.contract_version == 4,
            ManualPaperRequest.id.in_(
                text("SELECT request_id FROM manual_paper_request_events WHERE status='unknown'")
            ),
        )
    )
    for row in rows:
        if account_id is not None and row.account_id != account_id:
            continue
        if not await independent_unknown_accepted(session, row, now=now):
            raise ValueError(BLOCKED)
        # New sends require their own allocation and a protected original day.
        # This read takes neither money nor a natural-slot credit.
        from nexus.paper.single_sol_disposition import require_current_capacity

        await require_current_capacity(session, row, now)


async def require_shared_single_sol_send_history(
    session: AsyncSession, *, account_id: UUID, now: datetime
) -> None:
    """Revalidate v5 dispositions at transport, retaining original scope locks."""
    canonical = cast(AuditEvent.canonical_event, JSONB)
    # Reject unrelated events before parsing full JSON. Escaped spellings and
    # canonical-only conflicts still go through the exact original comparison.
    schema_match = case(
        (
            _CANONICAL_CANDIDATE,
            canonical["schema_version"].astext == SHARED_SINGLE_SOL_SCHEMA,
        ),
        else_=False,
    )
    rows = (
        await session.execute(
            select(AuditEvent, ManualPaperRequest)
            .outerjoin(
                ManualPaperRequest,
                or_(
                    AuditEvent.payload["request_id"].astext == ManualPaperRequest.id.cast(String),
                    canonical["payload"]["request_id"].astext == ManualPaperRequest.id.cast(String),
                ),
            )
            .where(
                AUDIT_CANDIDATE | _CANONICAL_CANDIDATE,
                or_(
                    AuditEvent.schema_version == SHARED_SINGLE_SOL_SCHEMA,
                    schema_match,
                    ManualPaperRequest.contract_version == 5,
                ),
                or_(
                    AuditEvent.action == ACTION,
                    AuditEvent.actor_id == ACTOR,
                    AuditEvent.schema_version == SHARED_SINGLE_SOL_SCHEMA,
                    schema_match,
                ),
                or_(
                    AuditEvent.payload["account_id"].astext == str(account_id),
                    canonical["payload"]["account_id"].astext == str(account_id),
                    ManualPaperRequest.account_id == account_id,
                ),
            )
            .execution_options(populate_existing=True)
        )
    ).all()
    for event, row in rows:
        if (
            row is None
            or row.contract_version != 5
            or row.account_id != account_id
            or event.payload.get("account_id") != str(account_id)
            or not await independent_unknown_accepted(session, row, now=now)
        ):
            raise ValueError(BLOCKED)


async def require_independent_execution_open(session: AsyncSession, *, request_id: UUID) -> None:
    """Any original acceptance tombstone forbids replay, even after proof invalidation."""
    if await session.scalar(text("SHOW transaction_isolation")) != "read committed":
        raise ValueError(BLOCKED)
    if await _audits(session, request_id):
        raise ValueError(BLOCKED)


async def inspect_or_accept_independent_unknown(
    session: AsyncSession,
    *,
    settings: EngineSettings,
    request_id: UUID,
    repo_root: Path,
    env_file: Path,
    accept: bool = False,
    accept_unknown_effects: bool = False,
    expected_proof_hash: str | None = None,
) -> IndependentAcceptanceCheck | IndependentAcceptanceReceipt:
    from nexus.paper.current_preparation_recovery import _now
    from nexus.paper.manual_preparation_close import require_preparation_producers_stopped
    from nexus.paper.manual_request import require_manual_account_available

    account_id = settings.agent_paper_account_id
    if account_id is None or (
        accept and (accept_unknown_effects is not True or expected_proof_hash is None)
    ):
        raise ValueError(BLOCKED)
    if await session.scalar(text("SHOW transaction_isolation")) != "read committed":
        raise ValueError(BLOCKED)
    if not await session.scalar(
        text("SELECT pg_try_advisory_xact_lock(hashtextextended(:scope,1818))"),
        {"scope": f"internal-paper:{account_id}"},
    ):
        raise ValueError(BLOCKED)
    now = await _now(session)
    row = await load_independent_request(session, request_id=request_id, account_id=account_id)
    audits = await _audits(session, request_id)
    if audits:
        if len(audits) != 1:
            raise ValueError(BLOCKED)
        digest = await _validate(session, row=row, audit=audits[0], now=now)
        if accept:
            if digest != expected_proof_hash:
                raise ValueError(BLOCKED)
            return IndependentAcceptanceReceipt(
                request_id=request_id,
                accepted_at=audits[0].occurred_at,
                proof_hash=digest,
                replayed=True,
            )
        return IndependentAcceptanceCheck(
            request_id=request_id, checked_at=now, proof_hash=digest, status="already_acknowledged"
        )
    if row.contract_version in {4, 5} and accept:
        # The compatibility image may read an existing disposition but cannot
        # create a new one, even when the source proof and consent match.
        from nexus.agents.research_maintenance import require_research_open

        require_research_open()
    if row.contract_version == 5:
        require_preparation_producers_stopped(
            repo_root, env_file, native_synthesis_settings=settings
        )
    else:
        require_preparation_producers_stopped(repo_root, env_file)
    try:
        await session.execute(
            text("SELECT id FROM research_stage_scope WHERE id=:id FOR UPDATE NOWAIT"),
            {"id": request_id},
        )
        days = await session.scalars(
            text(
                "SELECT DISTINCT b.business_date FROM agent_daily_budget_reservations b "
                "JOIN research_request_members m ON m.run_id=b.run_id "
                "JOIN research_request_manifests f ON f.id=m.manifest_id "
                "WHERE f.request_id=:id ORDER BY b.business_date"
            ),
            {"id": request_id},
        )
        for day in days:
            if not await session.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtext(:key))"),
                {"key": f"agent-budget:{day.isoformat()}"},
            ):
                raise ValueError(BLOCKED)
        if not await session.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended('nexus:audit-chain',2020))")
        ):
            raise ValueError(BLOCKED)
        # Fence inserts too, including absent stage observations. No waiting while
        # holding an earlier lock; competing writers retain their original facts.
        scope_tables = (
            ("single_sol_budget_scopes", "single_sol_budget_credits")
            if row.contract_version == 4
            else ("single_sol_budget_scopes", "routine_budget_scopes")
            if row.contract_version == 5
            else ()
        )
        tables = ", ".join(
            (*FACT_FILTERS, *scope_tables, "outbox_events", "outbox_delivery_attempts")
        )
        await session.execute(text(f"LOCK TABLE {tables} IN SHARE MODE NOWAIT"))
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) == "55P03":
            raise ValueError(BLOCKED) from None
        raise
    if await session.scalar(
        text(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE status IN ('queued','running')) "
            "OR EXISTS(SELECT 1 FROM outbox_events WHERE status='delivering') "
            "OR EXISTS(SELECT 1 FROM outbox_delivery_attempts WHERE outcome='delivering')"
        )
    ):
        raise ValueError(BLOCKED)
    from nexus.jobs.repository import job_lease_consumed

    leased = await session.execute(
        select(Job, JobLease)
        .join(JobLease, Job.id == JobLease.job_id)
        .where(JobLease.expires_at > now)
        .execution_options(populate_existing=True)
    )
    for job, lease in leased:
        if not await job_lease_consumed(session, job=job, lease=lease, now=now):
            raise ValueError(BLOCKED)
    zero_stage = await zero_stage_selected(session, row)
    if zero_stage and accept:
        from nexus.agents.research_maintenance import require_research_open

        require_research_open()
    proof = await independent_unknown_proof(session, row=row, now=now, zero_stage=zero_stage)
    await require_manual_account_available(
        session, account_id=account_id, now=now, excluding_request_id=request_id, read_only=True
    )
    digest = job_input_hash(proof)
    if row.contract_version == 4:
        from nexus.paper.single_sol_disposition import (
            require_current_capacity,
            require_designated_proof,
        )

        if (
            settings.formal_budget_protection_enabled
            or row.candidate_batch_id != settings.agent_paper_candidate_batch_id
            or row.model_config_id != settings.agent_paper_formal_model_config_id
            or await session.scalar(
                select(AuditEvent.event_seq).where(AuditEvent.schema_version == SINGLE_SOL_SCHEMA)
            )
            is not None
        ):
            raise ValueError(BLOCKED)
        require_designated_proof(repo_root, digest)
        await require_current_capacity(session, row, now)
    if row.contract_version == 5:
        require_preparation_producers_stopped(
            repo_root, env_file, native_synthesis_settings=settings
        )
    else:
        require_preparation_producers_stopped(repo_root, env_file)
    if not accept:
        return IndependentAcceptanceCheck(
            request_id=request_id, checked_at=now, proof_hash=digest, status="eligible_at_check"
        )
    if digest != expected_proof_hash:
        raise ValueError(BLOCKED)
    await append_audit_event(
        session,
        actor_id=ACTOR,
        action=ACTION,
        schema_version=ZERO_STAGE_SCHEMA
        if zero_stage
        else SHARED_SINGLE_SOL_SCHEMA
        if row.contract_version == 5
        else (SINGLE_SOL_SCHEMA if row.contract_version == 4 else SCHEMA),
        payload={**proof, "proof_hash": digest},
        occurred_at=now,
    )
    return IndependentAcceptanceReceipt(
        request_id=request_id, accepted_at=now, proof_hash=digest, replayed=False
    )
