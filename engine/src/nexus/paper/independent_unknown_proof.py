"""Stable independent historical facts, separate from current maintenance eligibility."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.jobs.models import job_input_hash
from nexus.ops.pending_probe import probe_independent_proof_step
from nexus.paper.manual_request import ManualRequestView, read_manual_request
from nexus.persistence.models.manual_paper import ManualPaperRequest

BLOCKED = "INDEPENDENT_UNKNOWN_ACCEPTANCE_BLOCKED"

# Exact historical identity only. Future monitoring checks, new requests and the
# global audit tail must never become members of this frozen acceptance proof.
FACT_FILTERS = {
    "manual_paper_requests": "id=:request",
    "manual_paper_request_events": "request_id=:request",
    "research_request_manifests": "request_id=:request",
    "research_request_members": (
        "manifest_id IN (SELECT id FROM research_request_manifests WHERE request_id=:request)"
    ),
    "agent_research_runs": "id=ANY(:runs)",
    "agent_research_events": "run_id=ANY(:runs)",
    "agent_research_outputs": "run_id=ANY(:runs)",
    "agent_daily_budget_reservations": "run_id=ANY(:runs)",
    "jobs": "id=ANY(:jobs) OR payload->>'run_id'=ANY(:run_strings)",
    "job_attempts": "job_id=ANY(:jobs)",
    "job_leases": "job_id=ANY(:jobs)",
    "research_stage_scope": "id=:request OR request_id=:request",
    "research_stage_route": "scope_id=:request OR run_id=ANY(:runs) OR job_id=ANY(:jobs)",
    "research_stage_member": "scope_id=:request OR run_id=ANY(:runs) OR job_id=ANY(:jobs)",
    "research_stage_prepared_job": "job_id=ANY(:jobs)",
    **{
        f"research_stage_{name}": "run_id=ANY(:runs)"
        for name in ("authorization", "observation", "verification", "cleanup", "terminal")
    },
}


def _fact_projection(table: str) -> str:
    column = {
        "research_stage_route": "platform_binding",
        "research_stage_authorization": "platform_binding",
        "research_stage_observation": "platform_response",
    }.get(table)
    if column is None:
        return "to_jsonb(t)"
    # 0106/0113 nullable extensions must not rewrite historical acceptances.
    # Preserve every other NULL and every non-NULL new value, including late facts.
    return (
        f"CASE WHEN to_jsonb(t)->'{column}'='null'::jsonb "
        f"THEN to_jsonb(t)-'{column}' ELSE to_jsonb(t) END"
    )


# Only fixed table names and predicates enter the SQL. Bind this proof's members on each read.
_FACT_ROWS = text(
    " UNION ALL ".join(
        f"SELECT '{table}'::text, ({_fact_projection(table)})::text "
        f"FROM {table} t WHERE {predicate}"
        for table, predicate in FACT_FILTERS.items()
    )
)


async def independent_unknown_proof(
    session: AsyncSession,
    *,
    row: ManualPaperRequest,
    now: datetime,
    zero_stage: bool = False,
    shared_receipt: bool = False,
) -> dict[str, object]:
    """Validate native financial closure and bind all current facts, including absence."""
    probe_independent_proof_step("request_binding")
    view = await read_manual_request(session, row)
    if (
        shared_receipt != (row.contract_version == 5)
        or (row.contract_version, row.mode)
        not in {(3, "research_and_monitor"), (4, "research_only"), (5, "research_only")}
        or view.cycle_id is not None
        or view.status != "unknown"
        or view.code != "MANUAL_RESULT_UNKNOWN"
        or view.research is None
    ):
        raise ValueError(BLOCKED)
    statuses = tuple(
        await session.scalars(
            text(
                "SELECT status FROM manual_paper_request_events "
                "WHERE request_id=:id ORDER BY sequence"
            ),
            {"id": row.id},
        )
    )
    if statuses != ("queued", "preparing", "active", "unknown"):
        raise ValueError(BLOCKED)
    unknown = sorted(str(m.run_id) for m in view.research.members if not m.usage_known)
    if not unknown:
        raise ValueError(BLOCKED)
    # This is only a financial/cleanup proof, not an admission exemption.
    probe_independent_proof_step("terminal_proof")
    disposition: dict[str, object] = {}
    if shared_receipt:
        from nexus.paper.manual_request import _require_stopped_manual_monitor_execution

        if zero_stage:
            raise ValueError(BLOCKED)
        await _require_stopped_manual_monitor_execution(
            session, row, view, now=now, shared_receipt=True
        )
        disposition["shared_single_sol"] = await _shared_single_sol_history(session, row, view)
    elif zero_stage:
        from nexus.paper.zero_stage_disposition import proof

        disposition["zero_stage_disposition"] = await proof(session, row=row, view=view, now=now)
    else:
        from nexus.agents.research_stages.public import _selected_member_settled

        # The native closeout binds the exact owner and job. Historical
        # disposition requires a selected route for every member.
        for member in view.research.members:
            if not await _selected_member_settled(
                session,
                owner_id=row.id,
                kind="independent",
                member=member,
                now=now,
                allow_unknown_usage=True,
            ):
                raise ValueError(BLOCKED)
    probe_independent_proof_step("fact_digests")
    params = {
        "request": row.id,
        "runs": [m.run_id for m in view.research.members],
        "run_strings": [str(m.run_id) for m in view.research.members],
        "jobs": [m.job_id for m in view.research.members],
    }
    # Keep empty tables, duplicate rows and the original Python text ordering in every digest.
    grouped: dict[str, list[str]] = {table: [] for table in FACT_FILTERS}
    for table, value in await session.execute(_FACT_ROWS, params):
        grouped[table].append(value)
    facts = {table: job_input_hash({"rows": sorted(rows)}) for table, rows in grouped.items()}
    extra = dict(disposition)
    if row.contract_version == 4:
        from nexus.paper.single_sol_disposition import single_sol_history

        probe_independent_proof_step("single_sol_history")
        extra["single_sol"] = await single_sol_history(session, row, view.research)
    return {
        **extra,
        "account_id": str(row.account_id),
        "request_id": str(row.id),
        "contract_version": row.contract_version,
        "unknown_run_ids": unknown,
        "facts": facts,
        "disposition": "historical_occupancy_only_usage_and_budget_preserved",
    }


async def _shared_single_sol_history(
    session: AsyncSession, row: ManualPaperRequest, view: ManualRequestView
) -> dict[str, object]:
    """Bind the original v5 protection policy, never its changing daily balance."""
    from nexus.agents.platform_profile import sol_business_model_matches
    from nexus.agents.platform_stage_accounting import read_stage_accounting_model
    from nexus.paper.single_sol_owner import BudgetedSingleSolBinding, binding_for

    binding = binding_for(row)
    model = await read_stage_accounting_model(session, row.model_config_id)
    if (
        type(binding) is not BudgetedSingleSolBinding
        or view.research is None
        or len(view.research.members) != 1
        or model is None
        or not sol_business_model_matches(model)
        or model.max_tool_calls != 0
    ):
        raise ValueError(BLOCKED)
    member = view.research.members[0]
    scopes = tuple(
        await session.scalars(
            text("""
        SELECT single_sol_day_context_hash(g.budget_day,g.account_id,g.batch_id,g.model_id,
                 g.calendar_id,g.slot,g.daily_limit,g.maximum)
        FROM (
          SELECT budget_day,account_id,batch_id,model_id,calendar_id,slot,daily_limit,maximum
            FROM single_sol_budget_scopes
          UNION
          SELECT budget_day,account_id,batch_id,model_id,calendar_id,slot,daily_limit,maximum
            FROM routine_budget_scopes WHERE day_is_session
        ) g
        JOIN agent_daily_budget_reservations b ON b.business_date=g.budget_day
        JOIN agent_research_runs r ON r.id=b.run_id
        WHERE r.id=:run AND g.budget_day=:day AND g.account_id=:account
          AND g.batch_id=:batch AND g.model_id=:model AND g.calendar_id=:calendar
          AND r.instrument_id=:instrument AND r.model_config_id=g.model_id
          AND r.actor_id='local-budgeted-single-sol-v1'
          AND r.idempotency_key='budgeted-single-sol:'||CAST(CAST(:request AS uuid) AS text)||':'||
              CAST(CAST(:instrument AS uuid) AS text)
          AND b.reserved_usd=r.reserved_cost_usd AND b.pricing_version=r.pricing_version
          AND b.state='reserved' AND b.settled_usd IS NULL
          AND r.settled_cost_usd IS NULL
          AND single_sol_day_context_hash(g.budget_day,g.account_id,g.batch_id,g.model_id,
                g.calendar_id,g.slot,g.daily_limit,g.maximum)=:protection
    """),
            dict(
                run=member.run_id,
                day=binding.budget_day,
                account=row.account_id,
                batch=row.candidate_batch_id,
                model=row.model_config_id,
                calendar=binding.calendar_id,
                instrument=binding.instrument_id,
                request=row.id,
                protection=binding.protection_context_hash,
            ),
        )
    )
    if (
        member.instrument_id != binding.instrument_id
        or member.usage_known
        or scopes != (binding.protection_context_hash,)
    ):
        raise ValueError(BLOCKED)
    return {"intent_hash": binding.intent_hash, "protection_context_hash": scopes[0]}


async def load_independent_request(
    session: AsyncSession, *, request_id: UUID, account_id: UUID
) -> ManualPaperRequest:
    row = await session.scalar(
        select(ManualPaperRequest)
        .where(ManualPaperRequest.id == request_id, ManualPaperRequest.account_id == account_id)
        .execution_options(populate_existing=True)
    )
    if row is None:
        raise ValueError(BLOCKED)
    return row
