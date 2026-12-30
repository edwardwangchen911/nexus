"""Durable research-stage authorization, evidence and fail-closed terminalization.

Migrated from the reviewed isolated mechanism. This module does not select old
Jobs, create schema, retry a request or release unknown reservations.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Callable, Mapping, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.elements import TextClause

from nexus.agents.execution import _persist_terminal, _settle_or_hold_usage
from nexus.agents.persistence import require_reserved_daily_budget
from nexus.agents.research_dispatch import current_dispatch, dispatch_failure_boundary
from nexus.agents.research_stages.formal_defer import FormalGrantLockBusy, FormalStageGrantBusy
from nexus.agents.responses_budget import UsageSnapshot
from nexus.agents.synthesis import observed_usage_cost
from nexus.jobs.repository import (
    ClaimedJob,
    JobCompletion,
    LeaseLostError,
    _lock_active_claim,
    execute_and_finalize_job,
)
from nexus.paper.single_sol_owner import OFF_SESSION_VERSION
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentModelConfigRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.runtime import Job, JobAttempt, JobLease

if TYPE_CHECKING:
    from nexus.agents.platform_stage_accounting import PlatformStageAccounting


class ProtocolRejected(ValueError):
    pass


def required[T](value: T | None) -> T:
    """Missing durable binding fails closed with a safe reason."""
    if value is None:
        raise ProtocolRejected("STAGED_BINDING_MISSING")
    return value


def research_run_id(job: Job) -> UUID:
    value = job.payload.get("run_id")
    if not isinstance(value, str):
        raise ProtocolRejected("STAGED_JOB_BINDING_INVALID")
    return UUID(value)


@dataclass(frozen=True)
class Ticket:
    run_id: UUID
    stage: int
    claim: ClaimedJob


def _evidence_query(*, frozen: bool) -> TextClause:
    joins = []
    for table, alias in (("observation", "o"), ("verification", "v"), ("cleanup", "c")):
        condition = f" AND {alias}.stage=ANY(:{alias})" if frozen else ""
        joins.append(
            f"LEFT JOIN research_stage_{table} {alias} ON a.run_id={alias}.run_id "
            f"AND a.stage={alias}.stage{condition}"
        )
    return text(
        "SELECT a.stage,a.wire_hash,a.schema_hash,o.response_hash,o.input_tokens,"
        "o.output_tokens,o.eligible,o.valid,v.verified,c.confirmed, "
        "to_jsonb(a)->'platform_binding' AS platform_binding, "
        "to_jsonb(o)->>'platform_response' AS platform_response "
        "FROM research_stage_authorization a "
        + " ".join(joins)
        + " WHERE a.run_id=:run ORDER BY a.stage"
    )


_FROZEN_EVIDENCE = _evidence_query(frozen=True)
_CURRENT_EVIDENCE = _evidence_query(frozen=False)


async def stage_evidence(
    session: AsyncSession, run_id: UUID, snapshot: Sequence[Mapping[str, Any]] | None = None
) -> list[dict[str, Any]]:
    """One durable evidence projection for normal, orphan and proof readers.

    A terminal snapshot fixes membership, including absent facts. Later writes
    at the same timestamp cannot retroactively change its accounting evidence.
    """
    params: dict[str, Any] = {"run": run_id}
    if snapshot is not None:
        for alias, field in (("o", "response_hash"), ("v", "verified"), ("c", "confirmed")):
            params[alias] = [r["stage"] for r in snapshot if r[field] is not None]
    result = await session.execute(
        _CURRENT_EVIDENCE if snapshot is None else _FROZEN_EVIDENCE, params
    )
    rows = [dict(r) for r in result.mappings()]
    for row in rows:
        if row["platform_binding"] is None:
            # Preserve the exact historical terminal projection and hash.
            del row["platform_binding"]
            del row["platform_response"]
    return rows


def evidence_digest(rows: Sequence[Mapping[str, Any]]) -> str:
    return hashlib.sha256(
        json.dumps({"version": 1, "stages": rows}, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def usage_known(
    rows: Sequence[Mapping[str, Any]], *, model: AgentModelConfigRecord | None = None
) -> bool:
    return _usage_and_accounting(rows, model=model)[0]


def _usage_and_accounting(
    rows: Sequence[Mapping[str, Any]], *, model: AgentModelConfigRecord | None
) -> tuple[bool, PlatformStageAccounting | None]:
    """Return the price proof already derived from these rows, never a caller's estimate."""
    totals_known = bool(rows) and all(
        r["verified"] is True and r["eligible"] and r["input_tokens"] is not None for r in rows
    )
    if totals_known and any(r.get("platform_binding") is not None for r in rows):
        from nexus.agents.platform_stage_accounting import (
            platform_accounting_for_model,
            platform_stage_accounting,
        )

        # Counts may be known while fees are not. Do not label this a known
        # terminal/accounting failure or silently apply the reservation scalar.
        if model is not None:
            try:
                accounting = platform_accounting_for_model(model, rows)
            except ValueError:
                return False, None
        else:
            accounting = platform_stage_accounting(rows)
        return accounting.exact_cost_usd is not None, accounting
    return totals_known, None


def known_usage_lower_bound(rows: Sequence[Mapping[str, Any]]) -> UsageSnapshot:
    """Preserve individually verified usage without declaring the whole run known."""
    verified = [
        row
        for row in rows
        if row["verified"] is True and row["eligible"] and row["input_tokens"] is not None
    ]
    return UsageSnapshot(
        input_tokens=sum(row["input_tokens"] for row in verified),
        output_tokens=sum(row["output_tokens"] for row in verified),
        provider_calls=len(rows),
    )


async def ensure_schema(session: AsyncSession) -> None:
    """Require the migrated schema; runtime code never issues DDL."""
    if await session.scalar(text("SELECT to_regclass('research_stage_route')")) is None:
        raise ProtocolRejected("RESEARCH_STAGE_SCHEMA_REQUIRED")


class StagedProtocol:
    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        *,
        native_settings: Any = None,
        sdk_astra: bool = False,
        clock: Callable[[], datetime] | None = None,
        on_failure: Callable[[BaseException], None] | None = None,
    ) -> None:
        self.native_settings = native_settings
        self._turn_settings = native_settings
        self.sdk_astra = sdk_astra
        self.factory = factory
        self.on_failure = on_failure
        # Primitive matrix drivers supply explicit logical instants. The real
        # Worker adapter must supply its anchored advancing clock as well.
        self.clock = clock
        self.claims: dict[UUID, ClaimedJob] = {}
        self.local_stopped = False
        self._formal_deadline: datetime | None = None
        self.comparison_stop_binding: tuple[UUID, UUID] | None = None

    def _now(self, supplied: datetime) -> datetime:
        return supplied if self.clock is None else max(supplied, self.clock())

    async def install(
        self,
        *,
        scope_id: UUID,
        claims: Sequence[ClaimedJob],
        now: datetime,
        work_deadline: datetime,
        cleanup_deadline: datetime,
        increment: bool = False,
        independent: bool = False,
        comparison: bool = False,
    ) -> None:
        if sum((increment, independent, comparison)) > 1:
            raise ProtocolRejected("STAGED_SCOPE_KIND_INVALID")
        if comparison and len(claims) != 1:
            raise ProtocolRejected("COMPARISON_SINGLE_CHAIN_REQUIRED")
        async with self.factory.begin() as session:
            await ensure_schema(session)
            # SDK claims have no native API settings. Use the installing
            # session's account solely to queue with its same-host monitor.
            turn_settings = (
                session.info.get("engine_settings") if self.sdk_astra else self.native_settings
            )
            if comparison:
                if (
                    await session.scalar(
                        text("SELECT to_regclass('research_comparison_chain_stop')")
                    )
                    is None
                ):
                    raise ProtocolRejected("COMPARISON_CHAIN_STOP_SCHEMA_REQUIRED")
                # Preparation owns registration; installation never creates a
                # new experimental identity or changes its selected route.
                bound = await session.scalar(
                    text("SELECT comparison_id FROM research_stage_scope WHERE id=:id"),
                    {"id": scope_id},
                )
                if bound != scope_id:
                    raise ProtocolRejected("STAGED_BINDING_MISSING")
            else:
                await session.execute(
                    text(
                        "INSERT INTO research_stage_scope(id,cycle_id,increment_id,request_id) "
                        "VALUES (:id,:cycle,:inc,:request) ON CONFLICT(id) DO NOTHING"
                    ),
                    {
                        "id": scope_id,
                        "cycle": None if increment or independent else scope_id,
                        "inc": scope_id if increment else None,
                        "request": scope_id if independent else None,
                    },
                )
            for claim in claims:
                job, lease, _ = await _lock_active_claim(session, claim=claim, now=self._now(now))
                now = self._now(now)
                if not now < work_deadline < cleanup_deadline <= lease.expires_at:
                    raise ProtocolRejected("DEADLINE_INVALID")
                if comparison and (
                    work_deadline > lease.acquired_at + timedelta(seconds=300)
                    or cleanup_deadline > lease.acquired_at + timedelta(seconds=315)
                ):
                    raise ProtocolRejected("COMPARISON_DEADLINE_INVALID")
                await session.execute(
                    text("""INSERT INTO research_stage_member
                    VALUES(:run,:job,:scope,:work,:cleanup)"""),
                    {
                        "run": research_run_id(job),
                        "job": job.id,
                        "scope": scope_id,
                        "work": work_deadline,
                        "cleanup": cleanup_deadline,
                    },
                )
        # Only this first in-process native-claim owner may authorize. A newly
        # constructed reader does not acquire send rights by loading old rows.
        self._turn_settings = turn_settings
        self.claims = {claim.job_id: claim for claim in claims}
        self._formal_deadline = (
            work_deadline if not (increment or independent or comparison) else None
        )
        self.comparison_stop_binding = (
            (scope_id, UUID(str(claims[0].payload["run_id"]))) if comparison else None
        )

    async def _member(
        self, session: AsyncSession, claim: ClaimedJob, *, pre_send: bool = False
    ) -> Mapping[str, Any]:
        # Only the read-only pre-send check may coexist with a peer's
        # header fence. Every writer still takes UPDATE first, including stops.
        lock = " FOR SHARE OF s" if pre_send else " FOR UPDATE OF s"
        row = (
            (
                await session.execute(
                    text(
                        """SELECT m.*,s.stopped
            FROM research_stage_member m JOIN research_stage_scope s ON s.id=m.scope_id
            WHERE m.job_id=:job"""
                        + lock
                    ),
                    {"job": claim.job_id},
                )
            )
            .mappings()
            .one()
        )
        return dict(row)

    async def authorize(
        self,
        claim: ClaimedJob,
        *,
        stage: int,
        now: datetime,
        wire: bytes,
        not_after: datetime | None = None,
        platform_wire: Any = None,
    ) -> Ticket:
        from nexus.agents.platform_wire import PlatformStageWire
        from nexus.paper.account_transaction_turn import account_transaction_turn

        if isinstance(platform_wire, PlatformStageWire):
            async with dispatch_failure_boundary():
                # Parse before queueing. Rebind the exact bytes under the account lock.
                _ = platform_wire.authorization_fields
        # The monitor may own the account lock for its complete scan. Queue
        # before opening a transaction or holding scope/claim locks; the normal
        # authorization rechecks origin, deadlines and every DB gate afterward.
        async with AsyncExitStack() as turn:
            await turn.enter_async_context(account_transaction_turn(self._turn_settings))
            async with dispatch_failure_boundary():
                await self._queue_formal_refresh(turn, claim, now=now, not_after=not_after)
            return await self._authorize(
                claim,
                stage=stage,
                now=now,
                wire=wire,
                not_after=not_after,
                platform_wire=platform_wire,
            )

    async def _queue_formal_refresh(
        self,
        turn: AsyncExitStack,
        claim: ClaimedJob,
        *,
        now: datetime,
        not_after: datetime | None,
    ) -> None:
        account = getattr(self._turn_settings, "agent_paper_account_id", None)
        if (
            self._formal_deadline is None
            or self.clock is None
            or not isinstance(account, UUID)
            or self.claims.get(claim.job_id) != claim
            or self.local_stopped
        ):
            return
        from nexus.monitoring.durable_sec_send_inputs import INVALID
        from nexus.monitoring.formal_sec_refresh import expired_formal_index, wait_for_refresh
        from nexus.paper.account_transaction_turn import account_transaction_turn, owns_account_turn

        cutoff = min(self._formal_deadline, not_after or self._formal_deadline)

        def remaining() -> float:
            dispatch = current_dispatch()
            # The authorization transaction has not started. A sibling stop
            # here is a definite rejection, even while the local flag is stale.
            if dispatch is not None and dispatch.stopped:
                raise ProtocolRejected("STOPPED_OR_DEADLINE")
            seconds = (cutoff - self._now(now)).total_seconds()
            if self.local_stopped or seconds <= 0:
                raise ProtocolRejected("STOPPED_OR_DEADLINE")
            return seconds

        remaining()
        async with self.factory.begin() as session:
            index = await expired_formal_index(
                session, run_id=UUID(str(claim.payload["run_id"])), account_id=account
            )
        if index is None:
            return
        # No transaction, lease lock or local turn spans the wait. A nested
        # caller cannot yield its enclosing turn, so it may not wait here.
        await turn.aclose()
        task = asyncio.current_task()
        if task is None or owns_account_turn(self._turn_settings, task):
            raise ProtocolRejected(INVALID)
        try:
            if not await wait_for_refresh(self.factory, index, remaining=remaining):
                raise ProtocolRejected(INVALID)
            async with asyncio.timeout(remaining()):
                await turn.enter_async_context(account_transaction_turn(self._turn_settings))
            remaining()
        except TimeoutError:
            remaining()
            raise ProtocolRejected(INVALID) from None

    async def _authorize(
        self,
        claim: ClaimedJob,
        *,
        stage: int,
        now: datetime,
        wire: bytes,
        not_after: datetime | None = None,
        platform_wire: Any = None,
    ) -> Ticket:
        from nexus.agents.research_maintenance import require_research_open

        require_research_open()
        if self.local_stopped or self.claims.get(claim.job_id) != claim:
            raise ProtocolRejected("ORIGIN_STOPPED_OR_UNAVAILABLE")
        async with (
            self.factory() as session,
            dispatch_failure_boundary(session),
            AsyncExitStack() as reads,
        ):
            await session.begin()
            if self.native_settings is not None and current_dispatch() is not None:
                from nexus.market.current_identity import identity_parse_scope
                from nexus.paper.manual_request import account_history_evidence_scope

                # Share only immutable route and history inputs for this ticket.
                # Live claims and budget are still checked under their own locks.
                reads.enter_context(
                    identity_parse_scope(reuse_active=True, reuse_cover_parses=True)
                )
                reads.enter_context(account_history_evidence_scope(session, registration_limit=512))
            from nexus.monitoring.original_occupancy import BLOCKED as OCCUPANCY_BLOCKED
            from nexus.monitoring.original_occupancy import require_for_send

            try:
                await require_for_send(
                    session,
                    UUID(str(claim.payload["run_id"])),
                    fenced_transport=self.native_settings is not None or self.sdk_astra,
                )
            except ValueError as error:
                if str(error) == OCCUPANCY_BLOCKED:
                    raise ProtocolRejected(OCCUPANCY_BLOCKED) from None
                raise
            member = await self._member(session, claim)
            from nexus.agents.research_stages.routes import selected_route
            from nexus.paper.independent_unknown_acceptance import (
                require_independent_execution_open,
            )

            route = await selected_route(session, claim.job_id)
            if route is not None and route["kind"] == "independent":
                await require_independent_execution_open(session, request_id=route["scope_id"])
            if await session.scalar(
                text(
                    "SELECT 1 FROM research_stage_authorization WHERE run_id=:run AND stage=:stage"
                ),
                {"run": member["run_id"], "stage": stage},
            ):
                raise ProtocolRejected("ALREADY_AUTHORIZED")
            if route is not None and route["kind"] == "independent":
                from nexus.persistence.models.manual_paper import ManualPaperRequest

                request = required(await session.get(ManualPaperRequest, route["scope_id"]))
                if request.contract_version in {4, 5, 6, OFF_SESSION_VERSION}:
                    from nexus.paper.single_sol_research import recheck_single_sol

                    if self.native_settings is None:
                        raise ProtocolRejected("PLATFORM_NATIVE_EXECUTION_REQUIRED")
                    try:
                        await recheck_single_sol(
                            session,
                            self.native_settings,
                            request,
                            run_id=route["run_id"],
                            cleanup_deadline=member["cleanup_deadline"],
                        )
                    except ValueError as error:
                        # No authorization was inserted. A policy refusal has a known outcome.
                        raise ProtocolRejected("SINGLE_SOL_GRANT_BLOCKED") from error
            if self.sdk_astra and (
                route is None
                or route["kind"] not in {"formal", "increment"}
                or route.get("platform_binding") is not None
            ):
                raise ProtocolRejected("SDK_MODEL_BINDING_INVALID")
            if route is not None and (route.get("platform_binding") is not None or self.sdk_astra):
                from nexus.paper.independent_unknown_acceptance import (
                    require_single_sol_successor_history,
                )

                try:
                    await require_single_sol_successor_history(
                        session,
                        account_id=getattr(
                            self.native_settings or session.info.get("engine_settings"),
                            "agent_paper_account_id",
                            None,
                        ),
                        now=self._now(now),
                    )
                except ValueError as error:
                    if str(error) == "SUCCESSOR_BUDGET_LOCK_BUSY":
                        raise ProtocolRejected("SUCCESSOR_BUDGET_LOCK_BUSY") from error
                    raise ProtocolRejected("SINGLE_SOL_SUCCESSOR_HISTORY_BLOCKED") from error
            now = self._now(now)
            cutoff = (
                member["work_deadline"]
                if not_after is None
                else min(member["work_deadline"], not_after)
            )
            if member["stopped"] or self.local_stopped or now >= cutoff:
                raise ProtocolRejected("STOPPED_OR_DEADLINE")
            job, lease, _ = await _lock_active_claim(session, claim=claim, now=now)
            if (
                route is not None
                and route["kind"] == "formal"
                and (route.get("platform_binding") is not None or self.sdk_astra)
            ):
                from nexus.paper.preparation_unknown_ack import require_formal_grant_history

                try:
                    await require_formal_grant_history(
                        session,
                        cycle_id=route["scope_id"],
                        run_id=route["run_id"],
                        now=self._now(now),
                    )
                except FormalGrantLockBusy as error:
                    if stage not in (2, 3):
                        raise
                    raise FormalStageGrantBusy(
                        scope_id=route["scope_id"],
                        run_id=member["run_id"],
                        stage=stage,
                        claim=claim,
                    ) from error
                except ValueError as error:
                    # The history read is before any new ticket or commit attempt.
                    raise ProtocolRejected("FORMAL_SUCCESSOR_HISTORY_BLOCKED") from error
            if (
                route is not None
                and route["kind"] == "independent"
                and route.get("platform_binding") is not None
            ):
                from nexus.paper.independent_history_scope import SAFE_CODES, recheck
                from nexus.persistence.models.manual_paper import ManualPaperRequest

                request = required(await session.get(ManualPaperRequest, route["scope_id"]))
                try:
                    await recheck(
                        session,
                        request,
                        now=self._now(now),
                        run_id=route["run_id"],
                        cleanup_deadline=member["cleanup_deadline"],
                    )
                except ValueError as error:
                    code = str(error)
                    if code in SAFE_CODES | {"MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"}:
                        raise ProtocolRejected(code) from error
                    raise
            run = required(await session.get(AgentResearchRunRecord, member["run_id"]))
            from nexus.monitoring.durable_sec_permission import require_new_send

            try:
                await require_new_send(session, run.id)
            except ValueError as error:
                if str(error) in {
                    "SEC_RESEARCH_PERMISSION_INVALID",
                    "SEC_RESEARCH_PERMISSION_BUSY",
                }:
                    raise ProtocolRejected(str(error)) from None
                raise
            model = required(await session.get(AgentModelConfigRecord, run.model_config_id))
            from nexus.agents.budget import BudgetExhausted

            try:
                budget = await require_reserved_daily_budget(
                    session, run_id=run.id, accounting=True, for_new_send=True
                )
            except BudgetExhausted as error:
                raise ProtocolRejected("RESEARCH_BUDGET_SEND_REFUSED") from error
            if route is not None and route["kind"] == "comparison":
                from nexus.agents.comparison_concurrency import require_comparison_exclusive

                await require_comparison_exclusive(session, route["scope_id"])
            from nexus.agents.astra_sdk_profile import sdk_astra_model_matches
            from nexus.agents.platform_profile import sol_business_model_matches

            if self.sdk_astra != sdk_astra_model_matches(model):
                raise ProtocolRejected("SDK_MODEL_BINDING_INVALID")
            native_sol = sol_business_model_matches(model)

            def current_authority() -> datetime:
                checked = self._now(now)
                if self.local_stopped or checked >= cutoff:
                    raise ProtocolRejected("STOPPED_OR_DEADLINE")
                if checked >= lease.expires_at:
                    raise LeaseLostError("job lease expired during authorization")
                if (
                    not native_sol
                    and not model.pricing_available_at <= checked < model.pricing_expires_at
                ):
                    raise ProtocolRejected("PRICING_EXPIRED")
                return checked

            from nexus.agents.platform_stage_accounting import is_platform_stage_model

            binding = None
            if is_platform_stage_model(model):
                from nexus.agents.platform_stage_accounting import platform_authorization_binding

                binding, prior = await platform_authorization_binding(
                    session, run, stage=stage, wire=wire, compiled=platform_wire
                )
            elif platform_wire is not None:
                raise ProtocolRejected("PLATFORM_AUTHORIZATION_BINDING_INVALID")
            else:
                prior = await session.scalar(
                    text(
                        "SELECT response_hash FROM research_stage_observation WHERE run_id=:run "
                        "AND stage=:prior"
                    ),
                    {"run": run.id, "prior": stage - 1},
                )
            columns = (
                "run_id,stage,job_id,attempt_no,worker_id,lease_token,fence_token,"
                "reserved_id,wire_hash,schema_hash,prior_hash,authorized_at"
            )
            values_sql = (
                ":run,:stage,:job,:attempt,:worker,:token,:fence,:budget,:wire,:schema,:prior,:now"
            )
            if binding is not None:
                columns += ",platform_binding"
                values_sql += ",CAST(:platform_binding AS jsonb)"
            from nexus.agents.research_stages.routes import stage_send_account
            from nexus.paper.host_probe_state import HostSendBlocked, require_host_send

            try:
                account_id = await stage_send_account(session, run.id)
                if (
                    (native_sol or self.sdk_astra)
                    and route is not None
                    and route["kind"] in {"formal", "increment"}
                ):
                    from nexus.paper.sdk_crossday import require_dispatch_clear

                    if account_id is None:
                        raise ProtocolRejected("STAGED_BINDING_MISSING")
                    try:
                        await require_dispatch_clear(session, account=account_id)
                    except ValueError as error:
                        raise ProtocolRejected("FORMAL_SUCCESSOR_HISTORY_BLOCKED") from error
                if account_id is not None:
                    await require_host_send(
                        session, account_id, native_research=native_sol or self.sdk_astra
                    )
            except HostSendBlocked as error:
                raise ProtocolRejected(str(error)) from error
            if native_sol:
                from nexus.agents.sol_price_authority import require_sol_paid_price

                try:
                    await require_sol_paid_price(
                        session,
                        model_id=model.id,
                        now=current_authority(),
                        owner_created_at=run.created_at,
                    )
                except ValueError as error:
                    raise ProtocolRejected(str(error)) from None
            now = current_authority()
            await session.execute(
                text(f"INSERT INTO research_stage_authorization ({columns}) VALUES({values_sql})"),
                {
                    "run": run.id,
                    "stage": stage,
                    "job": job.id,
                    "attempt": claim.attempt_no,
                    "worker": claim.worker_id,
                    "token": claim.lease_token,
                    "fence": claim.fence_token,
                    "budget": budget.id,
                    "wire": hashlib.sha256(wire).hexdigest(),
                    "schema": run.schema_hash,
                    "prior": prior,
                    "platform_binding": json.dumps(binding),
                    "now": now,
                },
            )
            current_authority()
            await self._commit(session, member["scope_id"])
            # A durable authorization is not a renewed send window. If COMMIT
            # returns too late, retain it and its budget without returning a ticket.
            current_authority()
        # Session exit is asynchronous too. No await may remain between this
        # last original-deadline/lease/pricing check and handing out the ticket.
        current_authority()
        return Ticket(run.id, stage, claim)

    async def observe(
        self,
        ticket: Ticket,
        *,
        now: datetime,
        payload: bytes,
        tokens: tuple[int, int] | None,
        valid: bool = True,
    ) -> None:
        async with self.factory() as session, dispatch_failure_boundary(session):
            await session.begin()
            member = await self._member(session, ticket.claim)
            auth = (
                (
                    await session.execute(
                        text(
                            "SELECT * FROM research_stage_authorization WHERE run_id=:run AND "
                            "stage=:stage"
                        ),
                        {"run": ticket.run_id, "stage": ticket.stage},
                    )
                )
                .mappings()
                .one()
            )
            if (
                auth["lease_token"],
                auth["fence_token"],
                auth["job_id"],
                auth["attempt_no"],
                auth["worker_id"],
            ) != (
                ticket.claim.lease_token,
                ticket.claim.fence_token,
                ticket.claim.job_id,
                ticket.claim.attempt_no,
                ticket.claim.worker_id,
            ) or now < auth["authorized_at"]:
                raise ProtocolRejected("OBSERVATION_BINDING_INVALID")
            now = self._now(now)
            eligible = False
            try:
                await _lock_active_claim(session, claim=ticket.claim, now=now)
                now = self._now(now)
                eligible = now < member["cleanup_deadline"]
            except LeaseLostError:
                pass
            digest = hashlib.sha256(payload).hexdigest()
            old = (
                (
                    await session.execute(
                        text(
                            "SELECT * FROM research_stage_observation WHERE run_id=:run AND "
                            "stage=:stage"
                        ),
                        {"run": ticket.run_id, "stage": ticket.stage},
                    )
                )
                .mappings()
                .one_or_none()
            )
            values = {
                "run": ticket.run_id,
                "stage": ticket.stage,
                "hash": digest,
                "input": None if tokens is None else tokens[0],
                "output": None if tokens is None else tokens[1],
                "valid": valid,
                "now": now,
                "eligible": eligible,
            }
            if old:
                if (
                    old["response_hash"],
                    old["input_tokens"],
                    old["output_tokens"],
                    old["valid"],
                ) != (digest, values["input"], values["output"], valid):
                    raise ProtocolRejected("OBSERVATION_CONFLICT")
                return
            columns = (
                "run_id,stage,response_hash,input_tokens,output_tokens,valid,observed_at,eligible"
            )
            values_sql = ":run,:stage,:hash,:input,:output,:valid,:now,:eligible"
            if auth.get("platform_binding") is not None:
                columns += ",platform_response"
                values_sql += ",:platform_response"
                values["platform_response"] = payload.decode("utf-8")
            await session.execute(
                text(f"INSERT INTO research_stage_observation ({columns}) VALUES({values_sql})"),
                values,
            )
            await self._commit(session, member["scope_id"])

    async def verify(
        self,
        ticket: Ticket,
        *,
        now: datetime,
        wire_hash: str,
        payload: bytes,
        tokens: tuple[int, int] | None,
        not_after: datetime | None = None,
    ) -> bool:
        def check_window() -> None:
            if not_after is not None and self._now(now) >= not_after:
                raise ProtocolRejected("VERIFICATION_WINDOW_CLOSED")

        check_window()
        evidence_at = now
        async with self.factory() as session, dispatch_failure_boundary(session):
            await session.begin()
            member = await self._member(session, ticket.claim)
            await _lock_active_claim(session, claim=ticket.claim, now=self._now(now))
            now = self._now(now)
            check_window()
            if now >= member["cleanup_deadline"] or await session.scalar(
                text("SELECT 1 FROM research_stage_terminal WHERE run_id=:run"),
                {"run": ticket.run_id},
            ):
                raise ProtocolRejected("VERIFICATION_WINDOW_CLOSED")
            row = (
                (
                    await session.execute(
                        text(
                            "SELECT a.*,o.response_hash,o.input_tokens,o.output_tokens,"
                            "o.observed_at "
                            "FROM research_stage_authorization a JOIN research_stage_observation o "
                            "USING(run_id,stage) WHERE a.run_id=:run AND a.stage=:stage"
                        ),
                        {"run": ticket.run_id, "stage": ticket.stage},
                    )
                )
                .mappings()
                .one()
            )
            if (
                row["job_id"],
                row["attempt_no"],
                row["worker_id"],
                row["lease_token"],
                row["fence_token"],
            ) != (
                ticket.claim.job_id,
                ticket.claim.attempt_no,
                ticket.claim.worker_id,
                ticket.claim.lease_token,
                ticket.claim.fence_token,
            ) or evidence_at < row["observed_at"]:
                raise ProtocolRejected("VERIFICATION_BINDING_INVALID")
            matched = (
                row["wire_hash"],
                row["response_hash"],
                row["input_tokens"],
                row["output_tokens"],
            ) == (
                wire_hash,
                hashlib.sha256(payload).hexdigest(),
                None if tokens is None else tokens[0],
                None if tokens is None else tokens[1],
            )
            old = await session.scalar(
                text(
                    "SELECT verified FROM research_stage_verification "
                    "WHERE run_id=:run AND stage=:stage"
                ),
                {"run": ticket.run_id, "stage": ticket.stage},
            )
            check_window()
            if old is not None:
                if old != matched:
                    raise ProtocolRejected("VERIFICATION_CONFLICT")
            else:
                if self._now(now) >= member["cleanup_deadline"]:
                    raise ProtocolRejected("VERIFICATION_WINDOW_CLOSED")
                # Scope -> exact claim -> original budget day. Publishing trusted
                # costs and new reservations share this existing short mutex.
                from nexus.agents.persistence import _lock_budget_day

                budget_day = required(
                    await session.scalar(
                        select(AgentDailyBudgetReservationRecord.business_date).where(
                            AgentDailyBudgetReservationRecord.run_id == ticket.run_id
                        )
                    )
                )
                await _lock_budget_day(session, budget_day.isoformat())
                check_window()
                await session.execute(
                    text("INSERT INTO research_stage_verification VALUES(:run,:stage,:verified)"),
                    {"run": ticket.run_id, "stage": ticket.stage, "verified": matched},
                )
            if matched:
                await self._fence_exceeded_usage(session, member=member, run_id=ticket.run_id)
            check_window()
            await self._commit(session, member["scope_id"])
            check_window()
        # A commit already issued before cutoff may be found by original-identity
        # readback; a late acknowledgement does not grant new execution time.
        check_window()
        return matched

    async def _fence_exceeded_usage(
        self, session: AsyncSession, *, member: Mapping[str, Any], run_id: UUID
    ) -> None:
        """Commit the shared stop with trusted usage, before terminal accounting.

        Cleanup failure or a later settlement rollback cannot erase this fence.
        Scope ownership is already locked by verify; all authorization shares it.
        """
        rows = await stage_evidence(session, run_id)
        usage = known_usage_lower_bound(rows)
        run = required(await session.get(AgentResearchRunRecord, run_id))
        model = required(await session.get(AgentModelConfigRecord, run.model_config_id))
        budget = required(
            await session.scalar(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id == run_id
                )
            )
        )
        from nexus.agents.platform_stage_accounting import is_platform_stage_model

        platform_invalid = False
        if is_platform_stage_model(model):
            from nexus.agents.platform_stage_accounting import platform_accounting_for_model

            accounting = platform_accounting_for_model(model, rows)
            cost = accounting.known_cost_usd
            platform_invalid = accounting.exact_cost_usd is None or accounting.limit_exceeded
        else:
            cost = observed_usage_cost(model, usage.input_tokens, usage.output_tokens)
        if (
            platform_invalid
            or usage.input_tokens > model.max_input_tokens
            or usage.output_tokens > model.max_output_tokens
            or cost > budget.reserved_usd
        ):
            self.local_stopped = True
            # A sibling may already own a Ticket. Stop its synchronous final
            # transport guard before yielding to the persisted scope write.
            from nexus.agents.research_dispatch import stop_current_dispatch

            (self.on_failure or stop_current_dispatch)(
                ProtocolRejected("STAGED_USAGE_LIMIT_EXCEEDED")
            )
            await session.execute(
                text("UPDATE research_stage_scope SET stopped=true WHERE id=:id"),
                {"id": member["scope_id"]},
            )

    async def cleanup(
        self, ticket: Ticket, *, now: datetime, confirmed: bool, not_after: datetime | None = None
    ) -> None:
        def check_window() -> None:
            if not_after is not None and self._now(now) >= not_after:
                raise ProtocolRejected("CLEANUP_WINDOW_CLOSED")

        check_window()
        async with self.factory() as session, dispatch_failure_boundary(session):
            async with session.begin():
                # Same immutable origin binding as observations, not current owner.
                auth = (
                    (
                        await session.execute(
                            text(
                                "SELECT * FROM research_stage_authorization WHERE run_id=:run AND "
                                "stage=:stage"
                            ),
                            {"run": ticket.run_id, "stage": ticket.stage},
                        )
                    )
                    .mappings()
                    .one()
                )
                if (
                    auth["lease_token"],
                    auth["fence_token"],
                    auth["job_id"],
                    auth["attempt_no"],
                    auth["worker_id"],
                ) != (
                    ticket.claim.lease_token,
                    ticket.claim.fence_token,
                    ticket.claim.job_id,
                    ticket.claim.attempt_no,
                    ticket.claim.worker_id,
                ) or now < auth["authorized_at"]:
                    raise ProtocolRejected("CLEANUP_BINDING_INVALID")
                now = self._now(now)
                check_window()
                await session.execute(
                    text("INSERT INTO research_stage_cleanup VALUES(:run,:stage,:confirmed,:now)"),
                    {
                        "run": ticket.run_id,
                        "stage": ticket.stage,
                        "confirmed": confirmed,
                        "now": now,
                    },
                )
                check_window()
        # A lost/late COMMIT confirmation stays unknown to this caller, even
        # when subsequent original-identity readback finds the committed row.
        check_window()

    async def stop(self, scope_id: UUID) -> None:
        self.local_stopped = True
        if self.comparison_stop_binding is not None:
            scope, run = self.comparison_stop_binding
            if scope != scope_id:
                raise ProtocolRejected("STAGED_BINDING_MISSING")
            async with self.factory.begin() as session:
                await self._stop_comparison_chain(session, scope_id=scope, run_id=run)
            return
        await self._stop_scope(scope_id)

    async def _stop_scope(self, scope_id: UUID) -> None:
        """Global safety fence, including every commit-result-unknown path."""
        self.local_stopped = True
        async with self.factory.begin() as session:
            await session.execute(
                text("UPDATE research_stage_scope SET stopped=true WHERE id=:scope"),
                {"scope": scope_id},
            )

    @staticmethod
    async def _stop_comparison_chain(
        session: AsyncSession, *, scope_id: UUID, run_id: UUID
    ) -> None:
        await session.execute(
            text(
                "INSERT INTO research_comparison_chain_stop(run_id,scope_id) "
                "VALUES(:run,:scope) ON CONFLICT(run_id) DO NOTHING"
            ),
            {"run": run_id, "scope": scope_id},
        )

    async def _commit(self, session: AsyncSession, scope_id: UUID) -> None:
        try:
            await session.commit()
        except BaseException as error:
            self.local_stopped = True
            if self.on_failure is not None:
                self.on_failure(error)
            try:
                await session.rollback()
                await self._stop_scope(scope_id)
            except BaseException:
                # Preserve original ambiguity. Failure to persist the stop is
                # an explicit remaining condition, not permission to dispatch.
                error.add_note("SCOPE_STOP_UNCONFIRMED")
            raise

    async def stop_terminal_in_transaction(
        self,
        session: AsyncSession,
        *,
        scope_id: UUID,
        run_id: UUID,
        rows: Sequence[Mapping[str, Any]],
        orphan: bool = False,
    ) -> None:
        """One stop classification for normal publication and public/orphan closeout.

        Callers hold the scope lock and own the complete native terminal transaction.
        This never clears an existing global stop, accepts unknown impact or grants
        send rights. The next position must independently verify its predecessors.
        """
        comparison = (
            await session.scalar(
                text("SELECT comparison_id FROM research_stage_scope WHERE id=:id"),
                {"id": scope_id},
            )
            is not None
        )
        if comparison:
            await self._stop_comparison_chain(session, scope_id=scope_id, run_id=run_id)
        budget = await session.scalar(
            select(AgentDailyBudgetReservationRecord).where(
                AgentDailyBudgetReservationRecord.run_id == run_id
            )
        )
        if (
            budget is None
            or budget.state != "settled"
            or budget.settled_usd is None
            or not comparison
            or orphan
            or not usage_known(rows)
            or not all(row["confirmed"] is True for row in rows)
        ):
            self.local_stopped = True
            await session.execute(
                text("UPDATE research_stage_scope SET stopped=true WHERE id=:id"),
                {"id": scope_id},
            )

    async def close(self, claim: ClaimedJob, *, now: datetime, orphan: bool = False) -> bool:
        async with self.factory() as session:
            await session.begin()
            known = await self.close_in_transaction(session, claim, now=now, orphan=orphan)
            member = await self._member(session, claim)
            await self._commit(session, member["scope_id"])
            return known

    async def close_in_transaction(
        self, session: AsyncSession, claim: ClaimedJob, *, now: datetime, orphan: bool = False
    ) -> bool:
        """Caller owns the whole public recovery transaction; never commits independently."""
        member = await self._member(session, claim)
        run = required(
            await session.get(AgentResearchRunRecord, member["run_id"], with_for_update=True)
        )
        if await session.scalar(
            text("SELECT 1 FROM research_stage_terminal WHERE run_id=:run"), {"run": run.id}
        ):
            from nexus.agents.research_stages.proof import read_terminal_proof

            proof = await read_terminal_proof(session, run_id=run.id, now=now)
            lease = await session.scalar(select(JobLease).where(JobLease.job_id == claim.job_id))
            attempt = await session.scalar(
                select(JobAttempt).where(JobAttempt.job_id == claim.job_id)
            )
            if (
                proof is None
                or proof.orphan != orphan
                or lease is None
                or attempt is None
                or (
                    lease.worker_id,
                    lease.lease_token,
                    lease.fence_token,
                    lease.expires_at,
                    attempt.attempt_no,
                )
                != (
                    claim.worker_id,
                    claim.lease_token,
                    claim.fence_token,
                    claim.expires_at,
                    claim.attempt_no,
                )
            ):
                raise ProtocolRejected("TERMINAL_READBACK_BINDING_INVALID")
            return proof.known
        await require_reserved_daily_budget(session, run_id=run.id, accounting=True)
        rows = await stage_evidence(session, run.id)
        if not rows:
            raise ProtocolRejected("NO_ZERO_CALL_PROOF")
        model = required(await session.get(AgentModelConfigRecord, run.model_config_id))
        known = usage_known(rows, model=model)
        chain = evidence_digest(rows)

        async def terminal(session: AsyncSession) -> JobCompletion:
            accounted = False
            if known:
                usage = UsageSnapshot(
                    input_tokens=sum(r["input_tokens"] for r in rows),
                    output_tokens=sum(r["output_tokens"] for r in rows),
                )
                accounted = await _settle_or_hold_usage(session, run, model=model, usage=usage)
            else:
                lower_bound = known_usage_lower_bound(rows)
                if lower_bound.input_tokens or lower_bound.output_tokens:
                    run.input_tokens = lower_bound.input_tokens
                    run.output_tokens = lower_bound.output_tokens
            await self.stop_terminal_in_transaction(
                session, scope_id=member["scope_id"], run_id=run.id, rows=rows, orphan=orphan
            )
            await _persist_terminal(
                session,
                run,
                output_sequence=1,
                event_sequence=1,
                status="failed",
                reason=("STAGED_RESEARCH_CLOSED" if accounted else "usage_accounting_failed")
                if known
                else "RESEARCH_LEASE_EXPIRED_RESULT_UNKNOWN",
            )
            await session.execute(
                text(
                    "INSERT INTO research_stage_terminal "
                    "VALUES(:run,:known,:chain,:now,:observed,CAST(:evidence AS jsonb))"
                ),
                {
                    "run": run.id,
                    "known": known,
                    "chain": chain,
                    "now": now,
                    "observed": [r["stage"] for r in rows if r["response_hash"] is not None],
                    "evidence": json.dumps(rows),
                },
            )
            return JobCompletion(
                outcome="failed",
                result_code=None,
                finished_at=now,
                error_code="STAGED_RESEARCH_CLOSED",
            )

        if not orphan:
            await execute_and_finalize_job(session, claim=claim, checked_at=now, execute=terminal)
        else:
            job = required(await session.get(Job, claim.job_id, with_for_update=True))
            lease = required(
                await session.scalar(
                    select(JobLease).where(JobLease.job_id == job.id).with_for_update()
                )
            )
            attempt = required(
                await session.scalar(
                    select(JobAttempt)
                    .where(JobAttempt.job_id == job.id, JobAttempt.attempt_no == claim.attempt_no)
                    .with_for_update()
                )
            )
            if (
                job.status != "running"
                or lease.expires_at > now
                or lease.lease_token != claim.lease_token
                or lease.fence_token != claim.fence_token
                or attempt.outcome != "running"
            ):
                raise ProtocolRejected("ORPHAN_NOT_QUALIFIED")
            # Exact expired native attempt, no claim or retry is created.
            attempt.outcome, attempt.finished_at, attempt.error_code = (
                "lost",
                now,
                "LEASE_EXPIRED",
            )
            job.status, job.finished_at, job.last_error_code = (
                "dead_letter",
                now,
                "LEASE_EXPIRED",
            )
            job.version += 1
            await session.flush()
            await terminal(session)
        return known
