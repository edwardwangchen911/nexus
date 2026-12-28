"""Execution identity of settled natural members, never investment eligibility.

Only account execution history selects this reader. Investment consumers keep
the full reader; unknown and other execution shapes retain their original proof.
"""

from datetime import datetime
from hashlib import sha256
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.capacity_cycle import derive_cycle_members
from nexus.agents.execution_authority import _load_frozen_evidence_identity, load_frozen_prompts
from nexus.agents.paper_context import (
    SOURCE,
    FrozenAgentPaperContextStatus,
    _content,
    _parse_frozen_snapshot_context,
    _validate_frozen_paper_binding,
)
from nexus.agents.platform_native import read_native_allocation
from nexus.agents.research_stages.protocol import ProtocolRejected
from nexus.agents.research_stages.routes import (
    VERSION,
    _selected_route_for_owner,
    _selected_route_row,
    stage_send_account,
)
from nexus.paper.agent_cycle import _events, _fact_uuids
from nexus.paper.manual_request import manual_request_for_cycle
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import Job

INVALID = "CLOSED_FORMAL_EXECUTION_INVALID"


async def closed_formal_execution_applicable(
    session: AsyncSession, *, cycle_id: UUID, run_id: UUID, job_id: UUID
) -> bool:
    """Classify before validation; a failed proof never falls back to another policy."""
    run = await session.get(AgentResearchRunRecord, run_id)
    route = await _selected_route_row(session, job_id, with_member=True)
    if (
        run is None
        or run.actor_id != "local-agent-paper-cycle"
        or run.status not in {"completed", "abstained"}
        or run.settled_cost_usd is None
        or route is None
        or route.get("platform_binding") is None
        or route.get("version") != VERSION
        or await manual_request_for_cycle(session, cycle_id=cycle_id) is not None
    ):
        return False
    events = await _events(session, cycle_id)
    if not events or events[-1].to_status not in {"completed", "failed", "unavailable"}:
        return False
    if run.status == "abstained":
        job = await session.get(Job, job_id)
        return bool(
            job is not None
            and job.status == "skipped"
            and job.result_code == "MANUAL_UNUSED_RESEARCH_CANCELLED"
            and (run.input_tokens, run.output_tokens, run.settled_cost_usd) == (0, 0, 0)
            and await session.scalar(
                text("SELECT stopped FROM research_stage_scope WHERE cycle_id=:cycle"),
                {"cycle": cycle_id},
            )
        )
    if route["run_id"] == run_id and route.get("member_present") is True:
        return True
    return bool(
        await session.scalar(
            text("SELECT 1 FROM research_stage_member WHERE run_id=:run"), {"run": run_id}
        )
    )


async def _closed_formal_owner(
    session: AsyncSession,
    *,
    run: AgentResearchRunRecord,
    job: Job,
    account_id: UUID,
    cycle_id: UUID,
    unused: bool = False,
) -> tuple[UUID, str]:
    cycle = await session.get(AgentPaperCycleRecord, cycle_id)
    if (
        cycle is None
        or cycle.account_id != account_id
        or not cycle.execution_locked
        or run.actor_id != "local-agent-paper-cycle"
        or run.status != ("abstained" if unused else "completed")
        or run.settled_cost_usd is None
        or await manual_request_for_cycle(session, cycle_id=cycle_id) is not None
    ):
        raise ProtocolRejected(INVALID)
    events = await _events(session, cycle_id)
    if not events or events[-1].to_status not in {"completed", "failed", "unavailable"}:
        raise ProtocolRejected(INVALID)
    ids = _fact_uuids(events, "research_run_ids")
    members = tuple(
        await session.scalars(
            select(AgentResearchRunRecord).where(AgentResearchRunRecord.id.in_(ids))
        )
    )
    paired = derive_cycle_members(cycle, events, members)
    if run.id not in {member.id for _, member in paired}:
        raise ProtocolRejected(INVALID)
    snapshot = await session.get(DataSnapshot, run.data_snapshot_id)
    context = _parse_frozen_snapshot_context(
        snapshot, instrument_id=run.instrument_id, as_of=run.decision_time
    )
    if context is None or context.cycle_id != cycle_id:
        raise ProtocolRejected(INVALID)
    # Preserve actual frozen records and their original manifest. Source-content
    # authenticity and investment eligibility remain with the full consumer;
    # this reader proves the immutable execution binding, not source usability.
    evidence = await _load_frozen_evidence_identity(session, run, allow_fixture_evidence=False)
    refs = tuple(ref for ref in evidence if ref.source == SOURCE)
    raw = _content(context)
    digest = sha256(raw).hexdigest()
    if len(refs) != 1 or await load_frozen_prompts(session, run) is None:
        raise ProtocolRejected(INVALID)
    ref = refs[0]
    if (
        ref.provider_object_id != f"{cycle_id}:{run.instrument_id}"
        or ref.revision != digest
        or ref.content_hash != digest
        or ref.available_at != run.decision_time
        or ref.location != f"memory://sha256/{digest}"
        or ref.byte_length != len(raw)
        or await _validate_frozen_paper_binding(
            session, run=run, context=(context, ref), evidence_records=evidence
        )
        is not FrozenAgentPaperContextStatus.VALID
    ):
        raise ProtocolRejected(INVALID)
    route = await _selected_route_for_owner(session, run, job, cycle_id, "formal")
    if (
        route is None
        or route.get("platform_binding") is None
        or await stage_send_account(session, run.id) != account_id
        or not await session.scalar(
            text(
                "SELECT EXISTS(SELECT 1 FROM research_stage_scope WHERE id=:cycle "
                "AND cycle_id=:cycle AND request_id IS NULL AND increment_id IS NULL)"
            ),
            {"cycle": cycle_id},
        )
    ):
        raise ProtocolRejected(INVALID)
    await read_native_allocation(session, run=run)
    return cycle_id, "formal"


async def read_closed_formal_execution(
    session: AsyncSession,
    *,
    account_id: UUID,
    cycle_id: UUID,
    run_id: UUID,
    job_id: UUID,
    now: datetime,
) -> None:
    """Prove execution/settlement only; no source, admission or send permission."""
    from nexus.agents.research_stages.proof import _read_terminal_proof

    run = await session.get(AgentResearchRunRecord, run_id)
    if run is not None and run.status == "abstained":
        from nexus.paper.research_failure import (
            require_unused_research_member_closed,
            unused_cancellation_facts,
        )

        # A cancelled member has a receipt, but never a staged terminal. Only
        # its execution identity is needed here, not today's source eligibility.
        job, member = await unused_cancellation_facts(session, run, now)
        if job.id != job_id:
            raise ProtocolRejected(INVALID)
        await _closed_formal_owner(
            session, run=run, job=job, account_id=account_id, cycle_id=cycle_id, unused=True
        )
        await require_unused_research_member_closed(
            session, owner_id=cycle_id, member=member, now=now
        )
        if (
            await session.scalar(
                text("""
                SELECT stopped
                  AND NOT EXISTS (SELECT FROM research_monitor_increments
                                  WHERE run_id=:run OR job_id=:job)
                  AND NOT EXISTS (SELECT FROM research_stage_member
                                  WHERE run_id=:run OR job_id=:job)
                  AND NOT EXISTS (SELECT FROM research_stage_authorization WHERE run_id=:run)
                  AND NOT EXISTS (SELECT FROM research_stage_observation WHERE run_id=:run)
                  AND NOT EXISTS (SELECT FROM research_stage_verification WHERE run_id=:run)
                  AND NOT EXISTS (SELECT FROM research_stage_cleanup WHERE run_id=:run)
                  AND NOT EXISTS (SELECT FROM research_stage_terminal WHERE run_id=:run)
                FROM research_stage_scope WHERE id=:cycle AND cycle_id=:cycle
            """),
                {"run": run_id, "job": job_id, "cycle": cycle_id},
            )
            is not True
        ):
            raise ProtocolRejected(INVALID)
        return

    proof = await _read_terminal_proof(
        session,
        run_id=run_id,
        now=now,
        expected_owner=(cycle_id, "formal"),
        expected_job_id=job_id,
        closed_formal_account=account_id,
    )
    if (
        proof is None
        or not proof.known
        or not proof.budget_settled
        or not proof.cleanup_confirmed
        or proof.orphan
    ):
        raise ProtocolRejected(INVALID)
