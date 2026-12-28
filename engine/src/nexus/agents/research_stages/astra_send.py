"""Recheck a single frozen SDK ticket at the last boundary before turn/start."""

import hashlib
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import datetime

from sqlalchemy import text

from nexus.agents.astra_sdk_profile import sdk_astra_selected
from nexus.agents.persistence import require_reserved_daily_budget
from nexus.agents.research_stages.protocol import ProtocolRejected, StagedProtocol, Ticket
from nexus.agents.research_stages.routes import stage_send_account
from nexus.agents.sdk_dispatch_history import recheck_sdk_dispatch
from nexus.jobs.repository import _lock_active_claim
from nexus.monitoring.durable_sec_permission import require_new_send
from nexus.monitoring.original_occupancy import require_for_send
from nexus.paper.account_transaction_turn import account_transaction_turn
from nexus.paper.host_probe_state import require_host_send
from nexus.persistence.models.agents import AgentModelConfigRecord, AgentResearchRunRecord
from nexus.settings import EngineSettings


async def _check_ticket(
    protocol: StagedProtocol,
    ticket: Ticket,
    wire: bytes,
    clock: Callable[[], datetime],
    not_after: datetime,
) -> EngineSettings:
    claim = ticket.claim
    # Lock the current work only for validation. Holding the whole scope
    # through inference would prevent other workers from publishing a stop.
    async with protocol.factory.begin() as check:
        member = await protocol._member(check, claim)
        await _lock_active_claim(check, claim=claim, now=clock())
        run = await check.get(AgentResearchRunRecord, ticket.run_id)
        settings = check.info.get("engine_settings")
        if (
            not protocol.sdk_astra
            or run is None
            or member["run_id"] != ticket.run_id
            or member["stopped"]
            or protocol.local_stopped
            or clock() >= not_after
            or not isinstance(settings, EngineSettings)
        ):
            raise ProtocolRejected("STOPPED_OR_DEADLINE")
        model = await check.get(AgentModelConfigRecord, run.model_config_id)
        if (
            model is None
            or not sdk_astra_selected(settings, model)
            or run.model_hash != model.config_hash
            or not model.pricing_available_at <= clock() < model.pricing_expires_at
        ):
            raise ProtocolRejected("SDK_MODEL_BINDING_INVALID")
        budget = await require_reserved_daily_budget(
            check, run_id=run.id, accounting=True, for_new_send=True
        )
        allowed = await check.scalar(
            text("""
            SELECT true FROM research_stage_authorization a
            JOIN research_stage_route r ON r.run_id=a.run_id AND r.job_id=a.job_id
            WHERE a.run_id=:run AND a.stage=:stage AND a.reserved_id=:budget
              AND a.job_id=:job AND a.worker_id=:worker AND a.attempt_no=:attempt
              AND a.lease_token=:lease AND a.fence_token=:fence AND a.wire_hash=:digest
              AND a.platform_binding IS NULL AND r.kind IN ('formal','increment')
              AND NOT EXISTS (SELECT FROM research_stage_observation o
                              WHERE o.run_id=a.run_id AND o.stage=a.stage)
        """),
            dict(
                run=ticket.run_id,
                stage=ticket.stage,
                budget=budget.id,
                job=claim.job_id,
                worker=claim.worker_id,
                attempt=claim.attempt_no,
                lease=claim.lease_token,
                fence=claim.fence_token,
                digest=hashlib.sha256(wire).hexdigest(),
            ),
        )
        if allowed is not True:
            raise ProtocolRejected("OBSERVATION_BINDING_INVALID")

        return settings


@asynccontextmanager
async def research_fence(
    protocol: StagedProtocol,
    ticket: Ticket,
    wire: bytes,
    clock: Callable[[], datetime],
    not_after: datetime,
) -> AsyncIterator[None]:
    # Queue before any transaction. The SDK exposes no HTTP headers callback:
    # retain the original host/SEC fences, but let scans run during inference.
    async with protocol.factory() as session:
        current = session.info.get("engine_settings")
        if not isinstance(current, EngineSettings) or current.agent_paper_account_id is None:
            raise ProtocolRejected("SDK_MODEL_BINDING_INVALID")
        async with account_transaction_turn(current):
            settings = await _check_ticket(protocol, ticket, wire, clock, not_after)
            await session.begin()
            account = await stage_send_account(session, ticket.run_id)
            if (
                account != current.agent_paper_account_id
                or account != settings.agent_paper_account_id
            ):
                raise ProtocolRejected("SDK_MODEL_BINDING_INVALID")
            await require_for_send(
                session, ticket.run_id, fenced_transport=True, hold_original=True
            )
            await require_new_send(session, ticket.run_id)
            await require_host_send(session, account, native_research=True)
            await recheck_sdk_dispatch(session, account=account)
        if protocol.local_stopped or clock() >= min(not_after, ticket.claim.expires_at):
            raise ProtocolRejected("STOPPED_OR_DEADLINE")
        yield
