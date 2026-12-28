"""A prospective v3 scope for exact accepted history, never an unknown disposition."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.budget import ResearchAccountingBusy
from nexus.agents.codex_formal_stage import require_formal_stage_model_profile
from nexus.agents.persistence import try_lock_budget_day
from nexus.agents.platform_profile import sol_business_model_matches
from nexus.paper.target_service import try_lock_portfolio_account
from nexus.persistence.models.manual_paper import ManualPaperRequest

if TYPE_CHECKING:
    from nexus.paper.candidate_batch import CandidateBatchResult
    from nexus.paper.manual_request import ManualRequestView
    from nexus.persistence.models.runtime import AuditEvent

POLICY_AT = datetime(2026, 11, 6, 2, 40, tzinfo=UTC)
SCOPE = "INDEPENDENT_HISTORY_SCOPE_UNSUPPORTED"
PROOF = "INDEPENDENT_HISTORY_PROOF_INVALID"
BUDGET = "INDEPENDENT_NATURAL_BUDGET_PROTECTED"
WINDOW = "INDEPENDENT_NATURAL_WINDOW_PROTECTED"
ECONOMIC = "INDEPENDENT_ECONOMIC_SCOPE_CONFLICT"
UNAVAILABLE = "INDEPENDENT_RECHECK_UNAVAILABLE"
SAFE_CODES = frozenset(
    {
        SCOPE,
        PROOF,
        BUDGET,
        WINDOW,
        ECONOMIC,
        UNAVAILABLE,
        "INDEPENDENT_PRIORITY_INVALID",
        "INDEPENDENT_SHARED_BUDGET_EXHAUSTED",
    }
)


class AcceptedProof(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    audit_id: UUID
    event_hash: str = Field(pattern=r"^[0-9a-f]{64}$")


class HistoricalException(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    version: Literal["independent_accepted_history_v1"] = "independent_accepted_history_v1"
    preparation: AcceptedProof | None
    scheduled: AcceptedProof | None


def binding(row: ManualPaperRequest) -> HistoricalException | None:
    profile = row.research_profile
    if not isinstance(profile, dict) or "historical_exception" not in profile:
        return None
    try:
        result = HistoricalException.model_validate(profile["historical_exception"])
    except ValidationError:
        raise ValueError(SCOPE) from None
    if (
        row.contract_version != 3
        or row.mode != "research_and_monitor"
        or profile.get("runtime_mode") != "responses"
        or row.requested_at < POLICY_AT
        or result.preparation is None
        and result.scheduled is None
    ):
        raise ValueError(SCOPE)
    return result


async def _locks(session: AsyncSession, account_id: UUID, now: datetime) -> None:
    if not await try_lock_portfolio_account(session, account_id) or not await try_lock_budget_day(
        session, now.date().isoformat()
    ):
        raise ResearchAccountingBusy()
    if await session.scalar(text("SHOW transaction_isolation")) != "read committed":
        raise ValueError(PROOF)


async def capture(
    session: AsyncSession,
    *,
    account_id: UUID,
    model_config_id: UUID,
    now: datetime,
) -> HistoricalException | None:
    """Called under the normal account/day fence; does not create or accept history."""
    history, _, _ = await _capture(
        session, account_id=account_id, model_config_id=model_config_id, now=now
    )
    return history


async def _capture(
    session: AsyncSession, *, account_id: UUID, model_config_id: UUID, now: datetime
) -> tuple[HistoricalException | None, tuple["AuditEvent", ...], list["AuditEvent"]]:
    from nexus.paper import preparation_unknown_ack as preparation
    from nexus.paper import scheduled_unknown_acceptance as scheduled

    await _locks(session, account_id, now)
    prep_rows = await preparation._audits(session, account_id)
    scheduled_rows = await scheduled._audits(session, account_id)
    rows = (prep_rows, scheduled_rows)
    if not any(rows):
        return None, prep_rows, scheduled_rows
    model = await require_formal_stage_model_profile(
        session, model_config_id=model_config_id, now=now
    )
    # Existing zero-price SDK behavior is unchanged; it never receives this policy.
    if model.input_usd_per_million == 0 and model.output_usd_per_million == 0:
        return None, prep_rows, scheduled_rows
    if now < POLICY_AT or not sol_business_model_matches(model) or model.max_tool_calls != 0:
        raise ValueError(SCOPE)
    from nexus.paper.economic_budget_hold import held_pair_budget
    from nexus.paper.formal_budget_protection import latest_binding

    if await latest_binding(session, business_date=now.date()) or await held_pair_budget(
        session, business_date=now.date()
    ):
        raise ValueError(ECONOMIC)
    proofs: list[AcceptedProof | None] = []
    for records, validator in zip(rows, (preparation._validate, scheduled._validate), strict=True):
        if len(records) > 1 or any(
            a.occurred_at >= preparation._FORMAL_SUCCESSOR_POLICY_AT for a in records
        ):
            raise ValueError(PROOF)
        if not records:
            proofs.append(None)
            continue
        audit = records[0]
        # Normal historical writers share the account fence. Also protect the exact
        # existing claims against a late receipt while validating this send right.
        claim_ids = audit.payload.get("claim_ids", [audit.payload.get("claim_id")])
        if not isinstance(claim_ids, list) or not claim_ids:
            raise ValueError(PROOF)
        from sqlalchemy.exc import DBAPIError

        from nexus.persistence.models.runtime import IdempotencyRecord

        try:
            parsed_ids = [UUID(str(value)) for value in claim_ids]
        except (TypeError, ValueError):
            raise ValueError(PROOF) from None
        try:
            statement = select(IdempotencyRecord.id).where(IdempotencyRecord.id.in_(parsed_ids))
            if await session.scalar(text("SHOW transaction_read_only")) != "on":
                statement = statement.with_for_update(read=True, nowait=True)
            await session.execute(statement)
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) == "55P03":
                raise ResearchAccountingBusy() from error
            raise
        try:
            await validator(session, audit, now=now)
        except ValueError as error:
            if str(error) in {preparation.BLOCKED, scheduled.BLOCKED}:
                raise ValueError(PROOF) from error
            raise
        proofs.append(AcceptedProof(audit_id=audit.id, event_hash=audit.event_hash))
    return (
        HistoricalException(preparation=proofs[0], scheduled=proofs[1]),
        prep_rows,
        scheduled_rows,
    )


async def check_admission(
    session: AsyncSession,
    *,
    account_id: UUID,
    batch_id: UUID,
    model_id: UUID,
    daily_limit: Decimal,
    now: datetime,
    key_hash: str | None,
) -> tuple[HistoricalException | None, dict[str, object] | None, "CandidateBatchResult | None"]:
    from nexus.paper.preparation_unknown_ack import require_acknowledged_operation_scope

    history = await capture(session, account_id=account_id, model_config_id=model_id, now=now)
    if history is None:
        await require_acknowledged_operation_scope(
            session, account_id=account_id, model_config_id=model_id, now=now
        )
        return None, None, None
    priority, batch = await _checked_capacity(
        session,
        account_id=account_id,
        batch_id=batch_id,
        model_id=model_id,
        daily_limit=daily_limit,
        now=now,
        key_hash=key_hash,
    )
    return history, priority, batch


async def recheck(
    session: AsyncSession,
    row: ManualPaperRequest,
    *,
    now: datetime,
    run_id: UUID | frozenset[UUID] | None = None,
    cleanup_deadline: datetime | None = None,
    for_preparation: bool = False,
) -> "CandidateBatchResult | None":
    from nexus.paper import preparation_unknown_ack as preparation
    from nexus.paper.manual_request import (
        _locked_admission_inputs,
        read_manual_request,
        require_manual_account_available,
        require_manual_account_state_available,
        require_manual_request_history,
    )

    expected = None
    if row.contract_version == 3:
        expected = binding(row)
        actual, prep_rows, scheduled_rows = await _capture(
            session, account_id=row.account_id, model_config_id=row.model_config_id, now=now
        )
        if expected is None and actual is not None:
            raise ValueError(SCOPE)
        if actual != expected:
            raise ValueError(PROOF)
    # Claim and preparation already need the full account gate. It includes
    # both history checks below under the same account lock and cutoff.
    if for_preparation and expected is None:
        await require_manual_account_available(
            session,
            account_id=row.account_id,
            now=now,
            excluding_request_id=row.id,
        )
    if expected is None:
        return None
    # _capture already took the account and day locks. Reuse only raw audit
    # rows in this call. Both paths still check current receipts and occupancy.
    with _locked_admission_inputs(session):
        if for_preparation:
            await require_manual_account_state_available(
                session, account_id=row.account_id, now=now, excluding_request_id=row.id
            )
        view = await read_manual_request(session, row)
        if view.status not in {"queued", "preparing", "active"} or view.cycle_id is not None:
            raise ValueError(SCOPE)
        if run_id is not None:
            manifest = view.research
            if view.status != "active" or manifest is None:
                raise ValueError(SCOPE)
            members = {m.run_id for m in manifest.members}
            if isinstance(run_id, frozenset):
                if not run_id or run_id != members or len(run_id) != len(manifest.members):
                    raise ValueError(SCOPE)
            elif run_id not in members:
                raise ValueError(SCOPE)
            # A terminal unknown within this same root cannot be hidden by self exclusion.
            if any(
                member.status in {"failed", "abstained", "completed"} and not member.usage_known
                for member in manifest.members
            ):
                raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
        if not for_preparation:
            await require_manual_request_history(
                session, account_id=row.account_id, now=now, excluding_request_id=row.id
            )
        await preparation._require_native_claims(
            session,
            account_id=row.account_id,
            now=now,
            excluding_request_id=row.id if view.status == "preparing" else None,
            checked_request=view if for_preparation else None,
            audits=prep_rows,
            scheduled_audits=scheduled_rows,
        )
    assert row.research_profile is not None
    _, batch = await _checked_capacity(
        session,
        account_id=row.account_id,
        batch_id=row.candidate_batch_id,
        model_id=row.model_config_id,
        daily_limit=Decimal(str(row.research_profile["daily_limit_usd"])),
        now=now,
        row=row,
        checked_request=view,
        cleanup_deadline=cleanup_deadline,
    )
    return batch


async def require_capacity(
    session: AsyncSession,
    *,
    account_id: UUID,
    batch_id: UUID,
    model_id: UUID,
    daily_limit: Decimal,
    now: datetime,
    row: ManualPaperRequest | None = None,
    checked_request: "ManualRequestView | None" = None,
    cleanup_deadline: datetime | None = None,
    key_hash: str | None = None,
) -> dict[str, object] | None:
    await _locks(session, account_id, now)
    priority, _ = await _checked_capacity(
        session,
        account_id=account_id,
        batch_id=batch_id,
        model_id=model_id,
        daily_limit=daily_limit,
        now=now,
        row=row,
        checked_request=checked_request,
        cleanup_deadline=cleanup_deadline,
        key_hash=key_hash,
    )
    return priority


async def _checked_capacity(
    session: AsyncSession,
    *,
    account_id: UUID,
    batch_id: UUID,
    model_id: UUID,
    daily_limit: Decimal,
    now: datetime,
    row: ManualPaperRequest | None = None,
    checked_request: "ManualRequestView | None" = None,
    cleanup_deadline: datetime | None = None,
    key_hash: str | None = None,
) -> tuple[dict[str, object] | None, "CandidateBatchResult"]:
    """Independent reserves never pay a natural obligation, even without an older guard."""
    from nexus.agents.persistence import _shared_daily_budget_used
    from nexus.monitoring.host import (
        BATCH_PREPARATION_HEADROOM_SECONDS,
        INCREMENT_ACTION_HEADROOM_SECONDS,
    )
    from nexus.paper.agent_cycle_authority import select_agent_paper_service_calendar_authority
    from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch
    from nexus.paper.research_request import read_research_manifest
    from nexus.paper.single_sol_obligations import funded_obligations, original_slot

    # Called immediately under _capture's account/day locks, or require_capacity's.
    batch, _ = await validate_agent_paper_candidate_batch(
        session,
        account_id=account_id,
        batch_id=batch_id,
        as_of=now,
        independent_research=True,
    )
    model = await require_formal_stage_model_profile(session, model_config_id=model_id, now=now)
    count = len(batch.instrument_ids)
    calendar = await select_agent_paper_service_calendar_authority(session, now=now)
    deadline = execution_boundary(
        now=now,
        market_open_at=calendar.market_open_at,
        session_date=calendar.session,
        pricing_expires_at=None if sol_business_model_matches(model) else model.pricing_expires_at,
    )
    from nexus.paper.independent_priority import EXHAUSTED, INVALID, resolve

    priority = await resolve(
        session,
        account_id=account_id,
        batch_id=batch_id,
        batch_hash=batch.batch_hash,
        model_id=model_id,
        model_hash=model.config_hash,
        daily_limit=daily_limit,
        maximum=model.worst_case_cost_usd,
        now=now,
        key_hash=key_hash,
        row=row,
    )
    if priority is not None:
        deadline = min(deadline, priority[1].expires_at)
    # The request was read under this transaction's account and budget locks.
    # Recheck live reservations below even when the frozen membership is known.
    if checked_request is not None:
        if row is None or checked_request.request_id != row.id:
            raise ValueError(SCOPE)
        manifest = checked_request.research
    else:
        manifest = None if row is None else await read_research_manifest(session, row)
    if manifest is not None and tuple(m.instrument_id for m in manifest.members) != tuple(
        batch.instrument_ids
    ):
        raise ValueError(SCOPE)
    if priority is not None and priority[1].root_maximum != count * model.worst_case_cost_usd:
        raise ValueError(INVALID)
    if priority is not None and manifest is not None:
        from nexus.persistence.models.agents import AgentDailyBudgetReservationRecord

        holds = list(
            await session.scalars(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id.in_(
                        [m.run_id for m in manifest.members]
                    )
                )
            )
        )
        if (
            len(holds) != count
            or {h.run_id for h in holds} != {m.run_id for m in manifest.members}
            or any(
                h.business_date != priority[1].budget_day
                or h.reserved_usd != model.worst_case_cost_usd
                or h.pricing_version != model.version
                or h.state not in {"reserved", "settled"}
                or h.state == "reserved"
                and h.settled_usd is not None
                or h.state == "settled"
                and h.settled_usd is None
                for h in holds
            )
        ):
            raise ValueError(INVALID)
    headroom = BATCH_PREPARATION_HEADROOM_SECONDS + count * INCREMENT_ACTION_HEADROOM_SECONDS
    if (
        row is not None
        and row.requested_at.date() != now.date()
        or now >= deadline
        or manifest is None
        and now + timedelta(seconds=headroom) >= deadline
        or cleanup_deadline is not None
        and cleanup_deadline >= deadline
    ):
        raise ValueError(WINDOW)
    from nexus.paper.single_sol_budget import remaining_obligations
    from nexus.paper.single_sol_compat import budget_model_compatible

    guard = (
        (
            await session.execute(
                text("SELECT * FROM single_sol_budget_scopes WHERE budget_day=:day"),
                {"day": now.date()},
            )
        )
        .mappings()
        .one_or_none()
    )
    if guard is not None:
        if (
            guard["account_id"] != account_id
            or guard["batch_id"] != batch_id
            or guard["daily_limit"] != daily_limit
            or guard["maximum"] != model.worst_case_cost_usd
            or guard["slot"] != original_slot(now.date())
            or not await budget_model_compatible(
                session, expected=guard["model_id"], candidate=model.id, maximum=guard["maximum"]
            )
        ):
            raise ValueError(BUDGET)
    from nexus.paper import routine_budget

    window = None if guard is not None else await routine_budget.off_session_window(session, now)
    if window is not None and window["day_is_session"] is False:
        # A later next session alone is not proof: the current session may have closed.
        if window["calendar_id"] != calendar.calendar_authority_id:
            raise ValueError(UNAVAILABLE)
        routine = await routine_budget.scope(session, now.date())
        remaining = 0
        if routine is not None:
            if not routine_budget.off_session_scope_matches(
                routine,
                window,
                account_id=account_id,
                batch_id=batch_id,
                model_id=model_id,
                daily_limit=daily_limit,
                maximum=model.worst_case_cost_usd,
            ):
                raise ValueError(BUDGET)
            obligations, _ = await routine_budget.remaining(session, routine, now=now)
            remaining = len(obligations)
    else:
        try:
            covered = await funded_obligations(
                session,
                now=now,
                account=account_id,
                batch=batch_id,
                model=model_id if guard is None else guard["model_id"],
                calendar=calendar.calendar_authority_id if guard is None else guard["calendar_id"],
                members=batch.instrument_ids,
                maximum=model.worst_case_cost_usd,
            )
        except ValueError as error:
            if str(error) == "SINGLE_SOL_NATURAL_WINDOW_PROTECTED":
                raise ValueError(WINDOW) from error
            if str(error) == "SINGLE_SOL_ORIGINAL_SETTLEMENT_UNPROVEN":
                raise ValueError(UNAVAILABLE) from error
            raise
        remaining = len(batch.instrument_ids) + 2 - len(covered)
    if guard is not None:
        obligations, _ = await remaining_obligations(
            session, day=now.date(), members=list(batch.instrument_ids), now=now
        )
        remaining = len(obligations)
    if priority is not None:
        remaining = 0
    from nexus.agents.platform_native import uses_frozen_reserve
    from nexus.agents.platform_usage import platform_reservation_usd
    from nexus.agents.platform_wire import PlatformAllocation
    from nexus.paper.single_sol_owner import research_identity

    additional = count * model.worst_case_cost_usd if manifest is None else Decimal(0)
    if (
        manifest is None
        and priority is None
        and uses_frozen_reserve(research_identity(3)[0], model)
    ):
        # Queue eligibility only. Preparation reserves every frozen wire in
        # one transaction before any member can run. Natural slots stay full.
        assert model.platform_profile is not None
        additional = count * platform_reservation_usd(
            [PlatformAllocation.framing_units] * len(PlatformAllocation.stage_order),
            PlatformAllocation.output_limit,
            price_record=model.platform_profile["price_record"],
        )
    used = await _shared_daily_budget_used(session, business_date=now.date(), check_accounting=True)
    if used + remaining * model.worst_case_cost_usd + additional > daily_limit:
        raise ValueError(EXHAUSTED if priority is not None else BUDGET)
    from nexus.paper.research_request import database_now

    checked = await database_now(session)
    if (
        checked.date() != now.date()
        or checked >= deadline
        or manifest is None
        and checked + timedelta(seconds=headroom) >= deadline
    ):
        raise ValueError(WINDOW)

    return (None if priority is None else priority[0].model_dump(mode="json")), batch


def execution_boundary(
    *,
    now: datetime,
    market_open_at: datetime,
    session_date: date,
    pricing_expires_at: datetime | None,
) -> datetime:
    """Keep the next natural boundary without inventing an after-close embargo."""
    from nexus.paper.single_sol_obligations import original_slot

    budget_end = datetime.combine(now.date() + timedelta(days=1), datetime.min.time(), UTC)
    protected = [budget_end]
    if pricing_expires_at is not None:
        protected.append(pricing_expires_at)
    if market_open_at > now:
        protected.append(market_open_at)
    slot = original_slot(session_date)
    if slot > now:
        protected.append(slot)
    return min(protected)
