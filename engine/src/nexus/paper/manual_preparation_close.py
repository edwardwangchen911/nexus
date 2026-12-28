"""Explicit no-native-trigger disposition; the original unknown receipt never changes."""

import json
import runpy
import subprocess
import sys
from contextlib import AbstractContextManager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal, cast
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy import ARRAY, Select, String, any_, literal, select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.paper.history_seal import (
    ResearchProcessDiagnosticError,
    _row_hash,
    require_aapl_intake_processes_quiescent,
    require_research_intake_processes_quiescent,
    require_research_processes_quiescent,
)
from nexus.paper.manual_entry import manual_host_scope
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.manual_paper import ManualPaperRequest, ManualPaperRequestEvent
from nexus.persistence.models.paper import AgentPaperCycleEventRecord
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord, WorkerHeartbeat
from nexus.settings import AgentRuntimeMode, EngineSettings

ACTION = "paper.manual_preparation.closed"
SCHEMA = "paper_preparation_close_v1"
ACTOR = "local-user:manual-preparation-maintenance"
BLOCKED = "MANUAL_PREPARATION_CLOSE_BLOCKED"
QUALIFIED_ORIGINAL_REVISION = "7617eded5b450c1487289a65d52ba735fbd80739"
# Only reviewed producers whose entire manual dispatch path commits the native
# reservation before source collection/refresh/Model/Order work. Unknown builds
# are not qualified by the absence of a claim. No caller-supplied revision.
QUALIFIED_PRODUCERS = {
    QUALIFIED_ORIGINAL_REVISION: "0c25671e11e107fdddc985ec20444c263e9e83c181a53d6254d6251658c0a642",
    "92276fa3192a2af9e89676cd6bf52a6e6679a3e4": (
        "4f0cb8437a6a86ff8d83a491d8e70a3c4f0014e608f4548d84fb3c895dedbc0b"
    ),
}


class PreparationCloseDiagnosticError(ValueError):
    """Fixed failure classification; never carries external command text."""

    _SAFE_CODES = {
        "service_control_source": {
            "SOURCE_IDENTITY_INVALID",
            "INSPECTION_TIMEOUT",
            "INSPECTION_FAILED",
        },
        "service_control_lock": {"LOCK_BUSY", "LOCK_UNSAFE", "LOCK_UNAVAILABLE"},
        "host_status": {
            "INSPECTION_TIMEOUT",
            "INSPECTION_FAILED",
            "STATUS_INVALID",
            "HOST_NOT_INACTIVE",
        },
        "research_processes": {"QUIESCENCE_UNCONFIRMED"}
        | ResearchProcessDiagnosticError.SAFE_CODES,
        "historical_preparation_proof": {"PROOF_UNCONFIRMED"},
    }

    def __init__(
        self,
        stage: str,
        code: str,
        *,
        reason: str | None = None,
        chain: str | None = None,
        hop: str | None = None,
        observed: str | None = None,
    ) -> None:
        super().__init__(BLOCKED)
        self.stage = stage
        self.code = code
        self.reason = reason
        self.chain, self.hop, self.observed = chain, hop, observed
        self.point: str | None = None

    def safe_diagnostics(self) -> dict[str, str]:
        if (
            isinstance(self.stage, str)
            and isinstance(self.code, str)
            and self.code in self._SAFE_CODES.get(self.stage, set())
        ):
            result = {"diagnostic_stage": self.stage, "diagnostic_code": self.code}
            if self.stage == "research_processes":
                process = ResearchProcessDiagnosticError(
                    self.code,
                    reason=self.reason,
                    chain=self.chain,
                    hop=self.hop,
                    observed=self.observed,
                ).safe_diagnostics()
                result.update(
                    {
                        key: value
                        for key, value in process.items()
                        if key not in {"diagnostic_stage", "diagnostic_code"}
                    }
                )
            if isinstance(self.point, str) and self.point in {
                "eligibility_producer",
                "check_producer_recheck",
                "accept_producer_recheck",
            }:
                result["diagnostic_point"] = self.point
            return result
        return {}


class PreparationCloseReceipt(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    request_id: UUID
    status: Literal["unknown_preparation_closed"] = "unknown_preparation_closed"
    original_result: Literal["unknown"] = "unknown"
    replayed: bool
    execution_locked: Literal[True] = True


def require_preparation_inspector_source(repo_root: Path, revision: str | None) -> Path:
    """Keep the executable inspector bound to the caller's original revision."""
    return _require_preparation_source(
        repo_root, revision, "scripts/macos/agent-paper-loop-service.py"
    )


def require_synthesis_archive_sources(repo_root: Path, revision: str | None) -> None:
    require_preparation_inspector_source(repo_root, revision)
    for relative in (
        "scripts/macos/agent-paper-recovery.py",
        "scripts/macos/agent-paper-reconciliation.py",
    ):
        _require_preparation_source(repo_root, revision, relative)


def _require_preparation_source(repo_root: Path, revision: str | None, relative: str) -> Path:
    script = repo_root / relative
    try:
        if revision is None or script.is_symlink():
            raise PreparationCloseDiagnosticError(
                "service_control_source", "SOURCE_IDENTITY_INVALID"
            )
        source = subprocess.run(
            [
                "git",
                "-C",
                str(repo_root),
                "show",
                revision + ":" + relative,
            ],
            capture_output=True,
            timeout=5,
            check=False,
        )
        if source.returncode != 0:
            raise PreparationCloseDiagnosticError("service_control_source", "INSPECTION_FAILED")
        if source.stdout != script.read_bytes():
            raise PreparationCloseDiagnosticError(
                "service_control_source", "SOURCE_IDENTITY_INVALID"
            )
        return script
    except PreparationCloseDiagnosticError:
        raise
    except subprocess.TimeoutExpired:
        raise PreparationCloseDiagnosticError(
            "service_control_source", "INSPECTION_TIMEOUT"
        ) from None
    except (OSError, subprocess.SubprocessError, ValueError):
        raise PreparationCloseDiagnosticError(
            "service_control_source", "INSPECTION_FAILED"
        ) from None


def preparation_service_control_lock(
    repo_root: Path, revision: str | None
) -> AbstractContextManager[None]:
    """Share the normal launchd lifecycle fence through the database commit."""
    script = require_preparation_inspector_source(repo_root, revision)
    try:
        namespace = runpy.run_path(str(script))
        return cast(AbstractContextManager[None], namespace["_service_control_lock"]())
    except PreparationCloseDiagnosticError:
        raise
    except subprocess.TimeoutExpired:
        raise PreparationCloseDiagnosticError(
            "service_control_source", "INSPECTION_TIMEOUT"
        ) from None
    except (OSError, subprocess.SubprocessError, ValueError):
        raise PreparationCloseDiagnosticError(
            "service_control_source", "INSPECTION_FAILED"
        ) from None


def require_preparation_host_stopped(
    repo_root: Path,
    env_file: Path,
    *,
    inspector_repo_root: Path | None = None,
    inspector_revision: str | None = None,
) -> None:
    """Use the normal owner-aware status, never equate a stale heartbeat with exit."""
    if inspector_repo_root is not None:
        require_preparation_inspector_source(inspector_repo_root, inspector_revision)
    try:
        result = subprocess.run(
            [
                sys.executable,
                str(
                    (inspector_repo_root or repo_root) / "scripts/macos/agent-paper-loop-service.py"
                ),
                "status",
                "--repo-root",
                str(repo_root),
                "--env-file",
                str(env_file),
                "--project-name",
                "nexus-fosun-live",
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
    except subprocess.TimeoutExpired:
        raise PreparationCloseDiagnosticError("host_status", "INSPECTION_TIMEOUT") from None
    except (OSError, subprocess.SubprocessError, ValueError):
        raise PreparationCloseDiagnosticError("host_status", "INSPECTION_FAILED") from None
    if result.returncode != 0:
        raise PreparationCloseDiagnosticError("host_status", "INSPECTION_FAILED")
    if inspector_repo_root is not None:
        require_preparation_inspector_source(inspector_repo_root, inspector_revision)
    try:
        status = json.loads(result.stdout)
    except ValueError:
        raise PreparationCloseDiagnosticError("host_status", "STATUS_INVALID") from None
    if not isinstance(status, dict):
        raise PreparationCloseDiagnosticError("host_status", "STATUS_INVALID")
    # The owner-aware adapter reports stopped only when launchd confirms absence.
    # A normal stop unregisters the job; process quiescence is still required below.
    if status.get("status") not in {"inactive", "stopped"}:
        raise PreparationCloseDiagnosticError("host_status", "HOST_NOT_INACTIVE")


def require_preparation_processes_quiescent(
    *,
    reviewed_aapl: bool = False,
    native_synthesis_settings: EngineSettings | None = None,
) -> None:
    try:
        if native_synthesis_settings is not None:
            require_research_intake_processes_quiescent(native_synthesis_settings)
        elif reviewed_aapl:
            require_aapl_intake_processes_quiescent()
        else:
            require_research_processes_quiescent()
    except ResearchProcessDiagnosticError as error:
        diagnostic = error.safe_diagnostics()
        code = diagnostic.get("diagnostic_code", "QUIESCENCE_UNCONFIRMED")
        raise PreparationCloseDiagnosticError(
            "research_processes",
            code,
            reason=diagnostic.get("diagnostic_reason"),
            chain=diagnostic.get("diagnostic_chain"),
            hop=diagnostic.get("diagnostic_hop"),
            observed=diagnostic.get("diagnostic_observed"),
        ) from None
    except (OSError, subprocess.SubprocessError, ValueError):
        raise PreparationCloseDiagnosticError(
            "research_processes", "QUIESCENCE_UNCONFIRMED"
        ) from None


def require_preparation_producers_stopped(
    repo_root: Path,
    env_file: Path,
    *,
    inspector_repo_root: Path | None = None,
    inspector_revision: str | None = None,
    reviewed_aapl: bool = False,
    native_synthesis_settings: EngineSettings | None = None,
) -> None:
    require_preparation_host_stopped(
        repo_root,
        env_file,
        inspector_repo_root=inspector_repo_root,
        inspector_revision=inspector_revision,
    )
    require_preparation_processes_quiescent(
        reviewed_aapl=reviewed_aapl, native_synthesis_settings=native_synthesis_settings
    )


async def _proof(
    session: AsyncSession, row: ManualPaperRequest, *, at: datetime
) -> dict[str, object]:
    from nexus.paper.manual_request import _manual_view

    events = tuple(
        await session.scalars(
            select(ManualPaperRequestEvent)
            .where(ManualPaperRequestEvent.request_id == row.id)
            .order_by(ManualPaperRequestEvent.sequence)
        )
    )
    view = await _manual_view(session, row, events)
    if (
        at.utcoffset() is None
        or view.status != "unknown"
        or view.cycle_id is not None
        or [e.status for e in events] != ["queued", "preparing", "unknown"]
        or any(e.cycle_id is not None or e.occurred_at > at for e in events)
    ):
        raise ValueError(BLOCKED)
    actor = "local-agent-paper-schwab:" + str(row.account_id)
    claim = await session.scalar(
        select(IdempotencyRecord.id).where(
            IdempotencyRecord.actor_id == actor,
            IdempotencyRecord.idempotency_key.in_([str(row.id), "manual-entry:" + str(row.id)]),
        )
    )
    bound = await session.scalar(
        select(AgentPaperCycleEventRecord.cycle_id).where(
            AgentPaperCycleEventRecord.fact_ids["manual_request_id"].astext == str(row.id)
        )
    )
    if claim is not None or bound is not None:
        raise ValueError(BLOCKED)
    scope = manual_host_scope(
        EngineSettings(
            agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
            agent_paper_account_id=row.account_id,
            agent_paper_candidate_batch_id=row.candidate_batch_id,
            agent_paper_formal_model_config_id=row.model_config_id,
            agent_paper_manual_enabled=True,
            formal_budget_protection_enabled=False,
        )
    )
    producers = tuple(
        await session.scalars(
            select(WorkerHeartbeat).where(
                WorkerHeartbeat.queue == "agent_paper",
                WorkerHeartbeat.worker_id.endswith(":manual:" + scope),
                WorkerHeartbeat.started_at <= events[-1].occurred_at,
                WorkerHeartbeat.seen_at >= events[1].occurred_at,
            )
        )
    )
    if len(producers) != 1:
        raise ValueError(BLOCKED)
    producer = producers[0]
    revision = producer.process_version.removeprefix("nexus-manual-paper-v1+")
    if (
        producer.process_version != "nexus-manual-paper-v1+" + revision
        or producer.started_at > row.requested_at
        or producer.seen_at > events[-1].occurred_at
        or revision not in QUALIFIED_PRODUCERS
        or producer.migration_head != "0078_formal_v10_output_binding"
        or producer.seen_at >= at - timedelta(seconds=30)
    ):
        raise ValueError(BLOCKED)
    return {
        "request_id": str(row.id),
        "account_id": str(row.account_id),
        "original_result": "unknown",
        "disposition": "closed_without_native_trigger",
        "producer_revision": revision,
        "trigger_source_hash": QUALIFIED_PRODUCERS[revision],
        "fact_hash": job_input_hash(
            {
                "request": _row_hash(row),
                "events": [e.event_hash for e in events],
                "producer": _row_hash(producer),
            }
        ),
    }


def queue_preparation_query(account_id: UUID, request_ids: list[UUID]) -> Select[tuple[AuditEvent]]:
    from nexus.paper import current_preparation_acceptance as current
    from nexus.paper import preparation_unknown_ack as ack

    # Keep all account acknowledgements, including unrelated and duplicate rows.
    keys = literal([str(key) for key in request_ids], type_=ARRAY(String))
    return (
        select(AuditEvent)
        .where(
            (
                AuditEvent.action.in_((current.ACTION, ACTION))
                & (AuditEvent.payload["request_id"].astext == any_(keys))
            )
            | (
                (AuditEvent.action == ack.ACTION)
                & (AuditEvent.payload["account_id"].astext == str(account_id))
            )
        )
        .execution_options(populate_existing=True)
    )


async def preparation_closed(
    session: AsyncSession,
    row: ManualPaperRequest,
    *,
    now: datetime,
    queue_read_only: bool = False,
    _queue_audits: tuple[AuditEvent, ...] | None = None,
) -> bool:
    try:
        return await _preparation_closed(
            session, row, now=now, queue_read_only=queue_read_only, queue_audits=_queue_audits
        )
    except ValueError as error:
        if str(error) != BLOCKED or isinstance(error, PreparationCloseDiagnosticError):
            raise
        raise PreparationCloseDiagnosticError(
            "historical_preparation_proof", "PROOF_UNCONFIRMED"
        ) from None


async def _preparation_closed(
    session: AsyncSession,
    row: ManualPaperRequest,
    *,
    now: datetime,
    queue_read_only: bool,
    queue_audits: tuple[AuditEvent, ...] | None,
) -> bool:
    from nexus.paper import current_preparation_acceptance as current
    from nexus.paper import preparation_unknown_ack as ack
    from nexus.paper.research_request import pending_manifest_active

    if queue_read_only and pending_manifest_active(session):
        if queue_audits is None:
            rows = tuple(await session.scalars(queue_preparation_query(row.account_id, [row.id])))
        else:
            rows = tuple(
                event
                for event in queue_audits
                if event.action == ack.ACTION or event.payload.get("request_id") == str(row.id)
            )
        if await current._validate_acceptances(
            session, row, [e for e in rows if e.action == current.ACTION]
        ):
            return True
        audits = tuple(e for e in rows if e.action == ACTION)
        if not audits:
            return await ack._validate_request_audits(
                session,
                row,
                tuple(e for e in rows if e.action == ack.ACTION),
                now=now,
                queue_read_only=True,
            )
    else:
        if await current.current_unknown_accepted(session, row):
            return True
        request = AuditEvent.payload["request_id"].astext == str(row.id)
        audits = tuple(
            await session.scalars(select(AuditEvent).where(AuditEvent.action == ACTION, request))
        )
        if not audits:
            return await ack.acknowledged_request(
                session, row, now=now, queue_read_only=queue_read_only
            )
    if len(audits) != 1:
        raise ValueError(BLOCKED)
    audit = audits[0]
    proof = await _proof(session, row, at=audit.occurred_at)
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=audit.event_seq,
            occurred_at=audit.occurred_at,
            actor_id=audit.actor_id,
            action=audit.action,
            schema_version=audit.schema_version,
            payload=audit.payload,
        )
    )
    previous = await session.scalar(
        select(AuditEvent.event_hash).where(AuditEvent.event_seq == audit.event_seq - 1)
    )
    if (
        audit.actor_id != ACTOR
        or audit.schema_version != SCHEMA
        or audit.payload != proof
        or audit.occurred_at > now
        or audit.chain_version != "audit_jcs_sha256_v1"
        or audit.canonical_event != canonical
        or audit.event_hash != audit_event_hash(audit.previous_hash, canonical)
        or audit.previous_hash != ("0" * 64 if audit.event_seq == 1 else previous)
    ):
        raise ValueError(BLOCKED)
    return True


async def close_unstarted_preparation(
    session: AsyncSession,
    *,
    account_id: UUID,
    request_id: UUID,
    now: datetime,
    repo_root: Path,
    env_file: Path,
) -> PreparationCloseReceipt:
    from nexus.paper.manual_request import require_manual_account_available

    await lock_portfolio_account(session, account_id)
    row = await session.get(ManualPaperRequest, request_id, with_for_update=True)
    if row is None or row.account_id != account_id:
        raise ValueError(BLOCKED)
    if await preparation_closed(session, row, now=now):
        return PreparationCloseReceipt(request_id=request_id, replayed=True)
    require_preparation_producers_stopped(repo_root, env_file)
    proof = await _proof(session, row, at=now)
    # Other in-flight native source work may exist before a cycle is committed.
    claims = tuple(
        await session.scalars(
            select(IdempotencyRecord).where(
                IdempotencyRecord.actor_id == "local-agent-paper-schwab:" + str(account_id)
            )
        )
    )
    if any(
        not isinstance(claim.response_payload, dict)
        or claim.response_payload.get("outcome") not in {"completed", "failed"}
        for claim in claims
    ):
        raise ValueError(BLOCKED)
    await require_manual_account_available(
        session, account_id=account_id, now=now, excluding_request_id=request_id
    )
    await append_audit_event(
        session,
        actor_id=ACTOR,
        action=ACTION,
        schema_version=SCHEMA,
        payload=proof,
        occurred_at=now,
    )
    require_preparation_producers_stopped(repo_root, env_file)
    return PreparationCloseReceipt(request_id=request_id, replayed=False)
