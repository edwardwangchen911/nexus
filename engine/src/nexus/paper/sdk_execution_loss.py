"""Observe one expired, stopped formal SDK execution without inferring model usage.

A maintenance audit is not a staged terminal or a substitute for cleanup.
The workbench may verify its historical disposition. Research, settlement
and history-sealing readers retain their previous missing-proof rejection.
"""

import hashlib
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, cast
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.ops.astra_subscription import sdk_configured
from nexus.paper.synthesis_usage_acceptance import (
    _require_canonical_audit_event,
    _require_original_scheduled_claim,
)
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import AuditEvent
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment

if TYPE_CHECKING:
    from nexus.paper.host_probe_state import MonitorReplacement
    from nexus.paper.manual_astra import RegistrationReview

BLOCKED = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"
ACTION = "research.formal.expired_sdk_execution"
SCHEMA = "expired_sdk_execution_v1"


@dataclass(frozen=True)
class SourceExit:
    host: UUID
    revision: str
    receipt: str
    exited_at: datetime

    def fields(self) -> dict[str, str]:
        if (
            not re.fullmatch("[0-9a-f]{40}", self.revision)
            or not re.fullmatch("[0-9a-f]{64}", self.receipt)
            or self.exited_at.tzinfo != UTC
        ):
            raise ValueError(BLOCKED)
        return dict(
            host=str(self.host),
            revision=self.revision,
            receipt=self.receipt,
            exited_at=self.exited_at.isoformat(),
        )


# Freeze the actual rows, including the original lease, attempt, immutable
# stage membership, budget owner, cancellation evidence and event chain.
# Only a digest is written. The separately mutable sets are checked on every read.
_ROWS_SQL = """
SELECT r.id, j.id AS job, r.instrument_id, m.run_id IS NOT NULL AS selected,
       r.model_hash,j.status AS job_state,r.status AS state,b.state AS budget, b.settled_usd,
       r.input_tokens,r.output_tokens,r.settled_cost_usd,j.attempt_count,
       j.started_at,j.finished_at,j.last_error_code,j.result_code, a.outcome,
       l.acquired_at,l.expires_at,a.error_code,m.work_deadline,m.cleanup_deadline,
       a.worker_id=l.worker_id AND a.lease_token=l.lease_token AND a.fence_token=l.fence_token
        AND a.attempt_no=1 AND a.started_at=j.started_at
        AND a.finished_at IS NOT DISTINCT FROM j.finished_at
        AND l.acquired_at=j.started_at AND l.heartbeat_at=l.acquired_at AS bound,
       l.worker_id='manual-cancel:' || cy.id::text AS cancellation,
       wh.started_at AS worker_start,wh.seen_at AS worker_seen,
       ev.state AS event_state,ev.details,ot.status AS output_state,ot.payload,
       ev.created_at AS event_created, ot.created_at AS output_created,
       encode(sha256(convert_to(jsonb_build_array(cy,s,rt,pj,r,j,b,g,cr,md,m,a,l,wh,claim,
           (SELECT jsonb_agg(e ORDER BY sequence) FROM agent_paper_cycle_events e
              WHERE e.cycle_id=cy.id),
           (SELECT jsonb_agg(e ORDER BY sequence) FROM agent_research_events e WHERE e.run_id=r.id),
           (SELECT jsonb_agg(o ORDER BY sequence) FROM agent_research_outputs o WHERE o.run_id=r.id)
       )::text,'UTF8')),'hex') AS fingerprint
FROM agent_paper_cycles cy
JOIN idempotency_records claim ON claim.id=:claim
JOIN research_stage_scope s ON s.id=cy.id AND s.cycle_id=cy.id AND s.stopped
JOIN research_stage_route rt ON rt.scope_id=s.id
JOIN research_stage_prepared_job pj ON pj.job_id=rt.job_id
JOIN agent_research_runs r ON rt.run_id=r.id
JOIN agent_model_configs md ON md.id=r.model_config_id
JOIN jobs j ON j.id=rt.job_id AND j.payload=jsonb_build_object('run_id',r.id::text)
JOIN agent_daily_budget_reservations b ON b.run_id=r.id
JOIN routine_budget_credits cr ON cr.run_id=r.id AND cr.budget_day=b.business_date
JOIN routine_budget_scopes g ON g.id=cr.scope_id AND g.budget_day=cr.budget_day
LEFT JOIN research_stage_member m ON m.run_id=r.id
LEFT JOIN job_leases l ON l.job_id=j.id
LEFT JOIN job_attempts a ON a.job_id=j.id
LEFT JOIN worker_heartbeats wh ON wh.queue='general' AND wh.worker_id=l.worker_id
    AND l.worker_id ~
         '^agent-once-[a-f0-9]{8}-[a-f0-9]{4}-7[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$'
    AND wh.process_version=:worker_version AND wh.migration_head='0162_sdk_astra_budget'
LEFT JOIN agent_research_events ev ON ev.run_id=r.id
LEFT JOIN agent_research_outputs ot ON ot.run_id=r.id
WHERE cy.id=:cycle AND cy.execution_locked AND cy.account_id=:account
  AND cy.candidate_batch_id=:batch
  AND rt.kind='formal' AND rt.platform_binding IS NULL AND rt.version='research-stages-v1'
  AND s.request_id IS NULL AND s.comparison_id IS NULL AND s.increment_id IS NULL
  AND md.id=:model AND nexus_sdk_astra_profile_valid(md) IS TRUE
  AND r.actor_id='local-agent-paper-cycle' AND r.retry_count=0 AND r.decision_time=cy.decision_time
  AND r.idempotency_key='agent-paper:'||cy.id::text||':'||r.instrument_id::text
  AND r.model_hash=md.config_hash AND r.pricing_version=md.version AND r.reserved_cost_usd=0
  AND j.job_type='agent.paper.research' AND j.queue='general' AND j.max_attempts=1
  AND j.manual_retry_count=0 AND j.scope_id=r.instrument_id::text AND j.effective_at=r.decision_time
  AND b.pricing_version=r.pricing_version AND b.reserved_usd=0
  AND g.slot=cy.decision_slot_at AND g.account_id=cy.account_id AND g.model_id=md.id
  AND g.batch_id=cy.candidate_batch_id AND g.maximum=0 AND g.daily_limit=43
  AND cr.maximum=0 AND cr.task='research:'||r.instrument_id::text
  AND public.routine_budget_owner_valid(g.id,cr.task,r.id,cr.maximum) IS TRUE
  AND (SELECT count(*)=1 AND bool_and(v.actor_id='research-monitor' AND
      v.schema_version='sdk_astra_subscription_v1' AND v.occurred_at=g.created_at AND
      v.created_at<=:until AND v.payload->>'proof_sha256' ~ '^[0-9a-f]{64}$'
      AND v.payload=jsonb_build_object('scope_id',g.id::text,
            'proof_sha256',v.payload->>'proof_sha256'))
      FROM %(audits)s v WHERE v.action='research.routine_budget.sdk_subscription'
      AND v.payload->>'scope_id'=g.id::text)
  AND (m.run_id IS NULL OR (m.job_id=j.id AND m.scope_id=s.id))
  AND NOT EXISTS (SELECT FROM jobs other WHERE other.payload->>'run_id'=r.id::text
                  AND other.id<>j.id)
  AND NOT EXISTS (SELECT FROM research_stage_authorization t WHERE t.run_id=r.id OR t.job_id=j.id)
  AND NOT EXISTS (SELECT FROM research_stage_observation t WHERE t.run_id=r.id)
  AND NOT EXISTS (SELECT FROM research_stage_verification t WHERE t.run_id=r.id)
  AND NOT EXISTS (SELECT FROM research_stage_cleanup t WHERE t.run_id=r.id)
  AND NOT EXISTS (SELECT FROM research_stage_terminal t WHERE t.run_id=r.id)
  AND (ev.run_id IS NULL OR ev.sequence=1) AND (ot.run_id IS NULL OR ot.sequence=1)
  AND NOT EXISTS (SELECT FROM agent_research_events x WHERE x.run_id=r.id AND x.sequence<>1)
  AND NOT EXISTS (SELECT FROM agent_research_outputs x WHERE x.run_id=r.id AND x.sequence<>1)
  AND NOT EXISTS (SELECT FROM %(audits)s x WHERE x.action='research.stage_failure'
                   AND (x.payload->>'run_id'=r.id::text OR x.payload->>'job_id'=j.id::text))
  AND NOT EXISTS (SELECT FROM agent_portfolio_synthesis_runs t WHERE t.cycle_id=cy.id)
  AND NOT EXISTS (SELECT FROM manual_paper_request_events t WHERE t.cycle_id=cy.id)
  AND NOT EXISTS (SELECT FROM economic_lane_cycles t WHERE t.cycle_id=cy.id)
  AND (SELECT count(*)=3 FROM research_stage_route t WHERE t.scope_id=s.id)
  AND (SELECT count(*)=1 FROM research_stage_member t WHERE t.scope_id=s.id)
ORDER BY r.id
"""
_ROWS = text(_ROWS_SQL % {"audits": "audit_events"})

# Only the verified read-only view shares a statement-local scan. Retain all
# candidates, including duplicates and failures arriving after the source exit.
_DISPLAY_ROWS = text(
    """
WITH loss_audits AS MATERIALIZED (
    SELECT action, actor_id, schema_version, occurred_at, created_at, payload
    FROM audit_events
    WHERE action IN ('research.routine_budget.sdk_subscription', 'research.stage_failure')
)
"""
    + _ROWS_SQL % {"audits": "loss_audits"}
)


def archived_sdk_scope(
    settings: EngineSettings, revision: str, batch: UUID, model: UUID
) -> EngineSettings:
    """Derive only the original heartbeat key, independent of today's transport."""
    return EngineSettings.model_construct(
        release_revision=revision,
        agent_runtime_mode=AgentRuntimeMode.CODEX_SDK,
        agent_paper_candidate_batch_id=batch,
        agent_paper_formal_model_config_id=model,
        agent_paper_account_id=settings.agent_paper_account_id,
        agent_paper_manual_enabled=settings.agent_paper_manual_enabled,
        agent_paper_cycle_enabled=settings.agent_paper_cycle_enabled,
        formal_budget_protection_enabled=settings.formal_budget_protection_enabled,
    )


async def evidence(
    session: AsyncSession,
    *,
    account: UUID,
    cycle_id: UUID,
    source: SourceExit,
    now: datetime,
    closed: bool,
) -> dict[str, str]:
    settings = session.info.get("engine_settings")
    if not isinstance(settings, EngineSettings) or not sdk_configured(settings):
        raise ValueError(BLOCKED)
    return await _execution_facts(
        session, account=account, cycle_id=cycle_id, source=source, now=now, closed=closed
    )


async def _execution_facts(
    session: AsyncSession,
    *,
    account: UUID,
    cycle_id: UUID,
    source: SourceExit,
    now: datetime,
    closed: bool,
    display: bool = False,
) -> dict[str, str]:
    """Check the original producer, SQL model profile, ownership and immutable evidence."""
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.paper.agent_cycle import _events, _fact_uuid, _fact_uuids
    from nexus.paper.agent_cycle_models import CycleStatus, canonical_cycle_event_hash

    settings = session.info.get("engine_settings")
    if (
        not isinstance(settings, EngineSettings)
        or settings.agent_paper_account_id != account
        or not source.exited_at < now
    ):
        raise ValueError(BLOCKED)
    source.fields()
    await session.execute(text("SET LOCAL TIME ZONE 'UTC'"))
    cycle = await session.get(AgentPaperCycleRecord, cycle_id, populate_existing=True)
    if cycle is None or cycle.account_id != account or cycle.decision_time >= source.exited_at:
        raise ValueError(BLOCKED)
    claim = await _require_original_scheduled_claim(session, cycle, until=source.exited_at)
    events = await _events(session, cycle_id)
    states = [("prepared", "CYCLE_PREPARED"), ("researching", "RESEARCH_JOBS_PREPARED")]
    if closed:
        states.append(("unavailable", "RESEARCH_OUTPUT_NOT_ACTIONABLE"))
    if [(e.to_status, e.result_code) for e in events] != states:
        raise ValueError(BLOCKED)
    for i, e in enumerate(events, 1):
        if (
            e.from_status != (None if i == 1 else states[i - 2][0])
            or e.sequence != i
            or max(e.created_at, e.occurred_at) > (source.exited_at if i <= 2 else now)
            or e.event_hash
            != canonical_cycle_event_hash(
                cycle_id=cycle_id,
                sequence=i,
                from_status=cast(CycleStatus | None, e.from_status),
                to_status=cast(CycleStatus, e.to_status),
                result_code=e.result_code,
                fact_ids=e.fact_ids,
                occurred_at=e.occurred_at,
            )
        ):
            raise ValueError(BLOCKED)
    if closed and events[-1].fact_ids != {
        "unused_research_cancelled": 2,
        "unused_research_cleanup_code": "UNUSED_RESEARCH_CLEANUP_CHECKED",
    }:
        raise ValueError(BLOCKED)
    # The original model and batch are covered by the event and SQL fingerprints.
    # A new disposition still needs the active producer's exact scope.
    model = _fact_uuid(events[:1], "formal_model_config_id")
    batch = cycle.candidate_batch_id
    if not model or not batch or not model.int or not batch.int:
        raise ValueError(BLOCKED)
    if not closed and (model, batch) != (
        settings.agent_paper_formal_model_config_id,
        settings.agent_paper_candidate_batch_id,
    ):
        raise ValueError(BLOCKED)
    rows = (
        await session.execute(
            _DISPLAY_ROWS if display else _ROWS,
            dict(
                account=account,
                cycle=cycle_id,
                claim=claim.id,
                worker_version="nexus-engine-phase3-intraday",  # original 0162 producer
                model=model,
                batch=batch,
                until=source.exited_at,
            ),
        )
    ).all()
    ids = _fact_uuids(events, "research_run_ids")
    if (
        len(ids) != 3
        or len(rows) != 3
        or events[0].fact_ids
        != {
            "formal_stage_capacity": True,
            "formal_model_config_id": str(model),
            "formal_model_hash": rows[0].model_hash,
        }
        or events[0].fact_ids.get("formal_stage_capacity") is not True
        or events[1].fact_ids != {"research_run_ids": list(map(str, ids))}
        or {r.id for r in rows} != set(ids)
        or len({r.instrument_id for r in rows}) != 3
        or sum(r.selected for r in rows) != 1
    ):
        raise ValueError(BLOCKED)
    first = next(r for r in rows if r.selected)
    worker, version = agent_paper_host_identity(
        archived_sdk_scope(settings, source.revision, batch, model),
        worker_id=f"agent-paper-loop-{source.host}",
        account_id=account,
    )
    host = (
        await session.execute(
            text("""
        SELECT started_at,seen_at FROM worker_heartbeats WHERE queue='agent_paper'
          AND worker_id=:worker AND process_version=:revision
          AND migration_head='0162_sdk_astra_budget'
    """),
            dict(worker=worker, revision=version),
        )
    ).one()
    if (
        first.bound is not True
        or not first.worker_start
        or first.worker_seen != first.started_at
        or abs(first.worker_start - host.started_at) > timedelta(seconds=5)
        or not host.started_at
        <= cycle.decision_time
        <= first.started_at
        <= host.seen_at
        <= source.exited_at
        or not source.exited_at
        < first.work_deadline
        < first.cleanup_deadline
        < first.expires_at
        <= now
        or first.expires_at - first.acquired_at != timedelta(seconds=330)
        or first.cleanup_deadline - first.work_deadline != timedelta(seconds=7)
        or first.attempt_count != 1
        or first.budget != "reserved"
        or any(
            v is not None
            for v in (
                first.settled_usd,
                first.settled_cost_usd,
                first.input_tokens,
                first.output_tokens,
            )
        )
    ):
        raise ValueError(BLOCKED)
    for item in rows:
        if closed:
            reason = {
                "reason": "RESEARCH_LEASE_EXPIRED_RESULT_UNKNOWN"
                if item.selected
                else "manual_unused_research_cancelled"
            }
            if (
                item.output_state != item.state
                or item.event_state != item.state
                or item.details != reason
                or item.payload != reason
                or not item.event_created
                or not item.output_created
                or max(item.event_created, item.output_created) > now
                or item.error_code != ("LEASE_EXPIRED" if item.selected else None)
                or item.bound is not True
                or item.attempt_count != 1
                or not item.finished_at
                or item.finished_at > now
            ):
                raise ValueError(BLOCKED)
            if item.selected:
                if (
                    (item.job_state, item.state, item.last_error_code, item.outcome)
                    != (
                        "dead_letter",
                        "failed",
                        "LEASE_EXPIRED",
                        "lost",
                    )
                    or item.finished_at < item.expires_at
                    or item.result_code is not None
                ):
                    raise ValueError(BLOCKED)
            elif (
                not item.cancellation
                or not item.started_at <= item.finished_at < item.expires_at
                or item.outcome != "skipped"
                or item.last_error_code is not None
                or item.settled_usd is not None
                or item.started_at < first.expires_at
                or item.job_state != "skipped"
                or item.state != "abstained"
                or item.result_code != "MANUAL_UNUSED_RESEARCH_CANCELLED"
                or item.budget != "released"
                or item.input_tokens != 0
                or item.output_tokens != 0
                or item.settled_cost_usd != 0
            ):
                raise ValueError(BLOCKED)
        elif (
            item.state != "prepared"
            or item.budget != "reserved"
            or any(
                v is not None
                for v in (
                    item.output_state,
                    item.event_state,
                    item.error_code,
                    item.input_tokens,
                    item.output_tokens,
                    item.settled_cost_usd,
                    item.settled_usd,
                )
            )
            or item.finished_at is not None
            or item.last_error_code is not None
            or item.result_code is not None
            or (
                (item.job_state, item.outcome) != ("running", "running")
                if item.selected
                else (
                    item.job_state != "queued"
                    or item.attempt_count != 0
                    or item.started_at is not None
                    or item.acquired_at is not None
                    or item.outcome is not None
                )
            )
        ):
            raise ValueError(BLOCKED)
    return {
        **source.fields(),
        "cycle": str(cycle_id),
        "account": str(account),
        "run": str(first.id),
        "claim": str(claim.id),
        "started": host.started_at.isoformat(),
        "seen": host.seen_at.isoformat(),
        "status": "execution_closed_usage_unknown" if closed else "expired",
        "facts": hashlib.sha256("".join(r.fingerprint for r in rows).encode()).hexdigest(),
    }


async def read_execution_loss(
    session: AsyncSession,
    *,
    account: UUID,
    cycle_id: UUID,
    now: datetime,
    expected_source: SourceExit | None = None,
    expected_proof: str | None = None,
) -> UUID | None:
    """Only attest to execution loss. The caller must still reject all research."""
    return await _read_loss(
        session,
        account=account,
        cycle_id=cycle_id,
        now=now,
        expected_source=expected_source,
        expected_proof=expected_proof,
        display_at=None,
    )


def _responses_admission(cfg: EngineSettings) -> bool:
    return (
        cfg.agent_runtime_mode is AgentRuntimeMode.FIXTURE
        and cfg.research_admission_mode is AgentRuntimeMode.RESPONSES
        and cfg.openai_api_key is None
    )


def _historical_scope(cfg: EngineSettings, account: UUID) -> bool:
    return (
        cfg.environment is Environment.DEVELOPMENT
        and cfg.provider_jobs_enabled is False
        and cfg.agent_paper_account_id == account
        and cfg.agent_paper_manual_enabled
        and cfg.agent_paper_cycle_enabled
        and not cfg.formal_budget_protection_enabled
        and cfg.agent_daily_budget_usd == 43
        and all(
            isinstance(x, UUID) and x.int
            for x in (
                account,
                cfg.agent_paper_candidate_batch_id,
                cfg.agent_paper_formal_model_config_id,
            )
        )
    )


async def _require_display_snapshot(
    session: AsyncSession, account: UUID, read_at: datetime
) -> None:
    from nexus.paper.history_seal import terminal_proof_read_session
    from nexus.workbench.snapshot_mode import display_mode

    cfg = session.info.get("engine_settings")
    if (
        terminal_proof_read_session.get() is not session
        or read_at.utcoffset() is None
        or not isinstance(cfg, EngineSettings)
        or not _historical_scope(cfg, account)
        or not (cfg.agent_runtime_mode is AgentRuntimeMode.CODEX_SDK or _responses_admission(cfg))
        or display_mode(session) is None
        and await session.scalar(
            text("""
            SELECT current_setting('transaction_read_only')='on'
               AND current_setting('transaction_isolation')='repeatable read'
        """)
        )
        is not True
    ):
        raise ValueError(BLOCKED)


async def _read_loss(
    session: AsyncSession,
    *,
    account: UUID,
    cycle_id: UUID,
    now: datetime,
    expected_source: SourceExit | None = None,
    display_at: datetime | None,
    expected_proof: str | None = None,
    registration: "RegistrationReview | None" = None,
    disposition: bool = False,
) -> UUID | None:
    records = list(
        await session.scalars(
            select(AuditEvent)
            .where(AuditEvent.action == ACTION, AuditEvent.payload["cycle"].astext == str(cycle_id))
            .execution_options(populate_existing=True)
            .limit(2)
        )
    )
    if not records:
        return None
    if len(records) != 1:
        raise ValueError(BLOCKED)
    event = records[0]
    await _require_canonical_audit_event(session, event)
    if not all(isinstance(v, str) for v in event.payload.values()):
        raise ValueError(BLOCKED)
    data = cast(dict[str, str], event.payload)
    source = SourceExit(
        UUID(data["host"]),
        data["revision"],
        data["receipt"],
        datetime.fromisoformat(data["exited_at"]),
    )
    if (
        event.actor_id != "local-research-maintenance"
        or event.schema_version != SCHEMA
        or not source.exited_at < event.occurred_at <= now
        or event.created_at > now
        or expected_source is not None
        and source != expected_source
        or expected_proof is not None
        and data.get("precondition") != expected_proof
        or not re.fullmatch("[0-9a-f]{64}", str(data.get("precondition")))
    ):
        raise ValueError(BLOCKED)
    reader = evidence
    if disposition:
        from nexus.agents.platform_native import native_runtime_matches

        cfg = session.info.get("engine_settings")
        if (
            expected_source is None
            or expected_proof is not None
            or display_at is not None
            or registration is not None
            or not isinstance(cfg, EngineSettings)
        ):
            raise ValueError(BLOCKED)
        if _responses_admission(cfg) or native_runtime_matches(cfg):
            if not _historical_scope(cfg, account):
                raise ValueError(BLOCKED)
            reader = _execution_facts
    if display_at is not None:
        # The view has no authority to use the SDK. Only observe an already
        # stopped scope as part of its matching, independently approved handoff.
        if (
            expected_source is None
            or expected_proof is not None
            or event.created_at > display_at
            or now > display_at
        ):
            raise ValueError(BLOCKED)
        await _require_display_snapshot(session, account, display_at)
        reader = partial(_execution_facts, display=True)
    if registration is not None:
        if (
            display_at is not None
            or expected_source is None
            or expected_proof is not None
            or now > registration.checked_at
        ):
            raise ValueError(BLOCKED)
        await registration.require(session, account)
        reader = _execution_facts
    result = await reader(
        session,
        account=account,
        cycle_id=cycle_id,
        source=source,
        now=event.occurred_at,
        closed=True,
    )
    if data != {**result, "precondition": data["precondition"]}:
        raise ValueError(BLOCKED)
    return UUID(result["run"])


async def fence_loss(session: AsyncSession) -> None:
    # Writers of a late stage failure serialize on the audit chain.
    if (
        await session.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended('nexus:audit-chain',2020))")
        )
        is not True
    ):
        raise ValueError(BLOCKED)


async def monitor_loss(
    session: AsyncSession,
    *,
    account: UUID,
    replacement: "MonitorReplacement",
    now: datetime,
    read_only: bool,
) -> tuple[UUID, UUID]:
    """Revalidate the direct producer, stopped scope and maintenance proof under this turn."""
    if (
        not replacement.allows_proven_natural_monitor_holds
        or replacement.source_schema != "0162_sdk_astra_budget"
        or not replacement.source_is_research
        or replacement.clean_stop is not None
        or replacement.exited_at is None
        or not replacement.source_exit_hash
        or replacement.unpublished_monitor is not None
        or replacement.sealed_monitor_exit
    ):
        raise ValueError(BLOCKED)
    if not read_only:
        await fence_loss(session)
    found = list(
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.action == ACTION,
                AuditEvent.payload["host"].astext == str(replacement.attempt),
            )
            .execution_options(populate_existing=True)
            .limit(2)
        )
    )
    if len(found) != 1:
        raise ValueError(BLOCKED)
    source = SourceExit(
        replacement.attempt,
        replacement.version[-40:],
        replacement.source_exit_hash,
        replacement.exited_at,
    )
    cycle_id = UUID(str(found[0].payload["cycle"]))
    if not read_only:
        await lock_closed_scope(session, cycle_id)
    run = await read_execution_loss(
        session, account=account, cycle_id=cycle_id, expected_source=source, now=now
    )
    if run is None:
        raise ValueError(BLOCKED)
    return cycle_id, run


async def lock_closed_scope(session: AsyncSession, cycle_id: UUID) -> None:
    await session.execute(
        text("SELECT id FROM research_stage_scope WHERE id=:cycle FOR UPDATE NOWAIT"),
        dict(cycle=cycle_id),
    )
    for table in (
        "agent_research_runs",
        "agent_daily_budget_reservations",
        "jobs",
        "job_attempts",
        "job_leases",
    ):
        key = {
            "agent_research_runs": "id",
            "agent_daily_budget_reservations": "run_id",
            "jobs": "id",
        }.get(table, "job_id")
        column = "run_id" if table.startswith("agent_") else "job_id"
        locked = await session.execute(
            text(
                f"SELECT {key} FROM {table} WHERE {key} IN "
                f"(SELECT {column} FROM research_stage_route WHERE scope_id=:cycle) "
                "FOR UPDATE NOWAIT"
            ),
            dict(cycle=cycle_id),
        )
        if len(locked.all()) != 3:
            raise ValueError(BLOCKED)
