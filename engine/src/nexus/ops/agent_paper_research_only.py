"""Publish the managed research handoff before starting the regular scheduler."""

import asyncio
from collections.abc import Callable
from datetime import datetime
from time import monotonic_ns
from uuid import UUID

from sqlalchemy import func, select, text

from nexus.agents.astra_sdk_profile import sdk_astra_selected
from nexus.agents.persistence import _lock_budget_day, try_lock_budget_day
from nexus.agents.platform_native import native_runtime_matches
from nexus.jobs.models import QueueName
from nexus.jobs.repository import upsert_worker_heartbeat
from nexus.ops.astra_subscription import sdk_configured
from nexus.ops.preparation_diagnostics import exception_code
from nexus.paper.host_probe_state import (
    MonitorReplacement,
    latest_probe_state,
    publish_research_only_start,
    verify_research_only_binding,
)
from nexus.paper.manual_request import RecoveryHistoryReadback
from nexus.paper.native_budget import (
    native_budget_matches,
    native_budget_settings_match,
    require_compatible_budget_day,
)
from nexus.paper.research_request import database_now
from nexus.paper.sdk_astra_budget import subscription_proof
from nexus.paper.single_sol_compat import inspect_service_budget_scope
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings

_BLOCKED = "AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"
# Full stopped-cycle handoff measured 30.01s; allow a third for variance.
# Keep the separate 5s readback and 30s heartbeat freshness checks unchanged.
_RESEARCH_HANDOFF_SECONDS = 40


class ResearchHandoffUnpublished(ValueError):
    """The first-heartbeat transaction did not reach the commit boundary."""

    def __init__(self, stage: str, cause: Exception, started: int) -> None:
        super().__init__(_BLOCKED)
        self.diagnostic = {
            "failed_stage": stage,
            "safe_code": exception_code(cause),
            "stage_elapsed_ms": (monotonic_ns() - started) // 1_000_000,
        }


async def start_research_only(
    settings: EngineSettings,
    *,
    account_id: UUID,
    worker_id: str,
    started_at: datetime,
    seen_at: datetime,
    split_identity: str | None = None,
    attempt: UUID,
    source: MonitorReplacement,
    verify_activation: Callable[[], None],
    verify_synthesis_ancestry: Callable[..., None] | None = None,
) -> None:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.paper.history_seal import require_research_intake_processes_quiescent

    model_id = settings.agent_paper_formal_model_config_id
    sdk = sdk_configured(settings)
    pair = getattr(source, "unpublished_pair", None)
    requires_ancestry = source.clean_synthesis is not None or source.synthesis_ancestry is not None
    if (
        model_id is None
        or settings.agent_paper_account_id != account_id
        or not native_budget_settings_match(settings)
        or not (native_runtime_matches(settings) or sdk)
        or worker_id != f"agent-paper-loop-{attempt}"
        or pair is not None
        and (not sdk or not source.clean_research_return or not split_identity)
        or (requires_ancestry or pair is not None)
        and verify_synthesis_ancestry is None
    ):
        raise ValueError(_BLOCKED)
    worker, version = agent_paper_host_identity(
        settings, worker_id=worker_id, account_id=account_id
    )
    await asyncio.to_thread(verify_activation)
    if requires_ancestry:
        assert verify_synthesis_ancestry is not None
        await asyncio.to_thread(verify_synthesis_ancestry)
    if pair is not None:
        assert verify_synthesis_ancestry is not None
        await asyncio.to_thread(verify_synthesis_ancestry, split_identity=split_identity)
    factory = session_factory(settings)
    expected = None
    stage, began = "research_handoff_transaction", monotonic_ns()
    try:
        try:
            async with asyncio.timeout(_RESEARCH_HANDOFF_SECONDS), factory.begin() as session:
                stage, began = "research_handoff_first_heartbeat", monotonic_ns()
                await lock_portfolio_account(session, account_id)
                day = (await database_now(session)).date()
                model = await session.get(AgentModelConfigRecord, model_id)
                if model is None or not (
                    sdk_astra_selected(settings, model)
                    if sdk
                    else native_budget_matches(settings, model)
                ):
                    raise ValueError(_BLOCKED)
                await upsert_worker_heartbeat(
                    session,
                    queue=QueueName.AGENT_PAPER,
                    worker_id=worker,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    started_at=started_at,
                    seen_at=seen_at,
                )
                stage, began = "research_handoff_database_proof", monotonic_ns()
                history = (
                    RecoveryHistoryReadback(session)
                    if sdk or source.source_schema == CURRENT_MIGRATION_HEAD
                    else None
                )
                published = await publish_research_only_start(
                    session,
                    account_id=account_id,
                    worker=worker,
                    started=started_at,
                    version=version,
                    operation_id=attempt,
                    source=source,
                    model_id=model_id,
                    split_identity=split_identity,
                    recovery_history=history,
                )
                stage, began = "research_handoff_process_recheck", monotonic_ns()
                await asyncio.to_thread(require_research_intake_processes_quiescent, settings)
                stage, began = "research_handoff_activation_recheck", monotonic_ns()
                await asyncio.to_thread(verify_activation)
                if requires_ancestry:
                    assert verify_synthesis_ancestry is not None
                    stage, began = "research_handoff_source_recheck", monotonic_ns()
                    await asyncio.to_thread(verify_synthesis_ancestry)
                if history is not None:
                    stage, began = "research_handoff_history_recheck", monotonic_ns()
                    with session.no_autoflush:
                        await history.verify(session, account_id=account_id)
                # Keep the shared accounting lock out of process and history probes.
                stage, began = "research_handoff_budget_recheck", monotonic_ns()
                if pair is None:
                    await _lock_budget_day(session, day.isoformat())
                elif not await try_lock_budget_day(session, day.isoformat()):
                    # Never wait on a budget owner while retaining publication table locks.
                    raise ValueError(_BLOCKED)
                if (await database_now(session)).date() != day:
                    raise ValueError(_BLOCKED)
                await require_compatible_budget_day(
                    session, day=day, daily_limit_usd=settings.agent_daily_budget_usd
                )
                if sdk:
                    fresh = await database_now(session)
                    subscription_proof(settings, model, now=fresh)
                    scope = await inspect_service_budget_scope(session, settings, now=fresh)
                    if fresh.date() != day or scope["status"] not in (
                        "pending_initialization",
                        "routine",
                    ):
                        raise ValueError(_BLOCKED)
                if pair is not None:
                    # The attempts must still be unpublished and the manager's
                    # one-time consent must still belong to this exact child.
                    stage, began = "research_handoff_source_recheck", monotonic_ns()
                    assert verify_synthesis_ancestry is not None
                    await asyncio.to_thread(
                        verify_synthesis_ancestry, split_identity=split_identity
                    )
                # As for monitor-only recovery, report when the locked proof
                # actually finished. Both writes disappear on any rollback.
                stage, began = "research_handoff_completed_heartbeat", monotonic_ns()
                completed = await session.scalar(select(func.clock_timestamp()))
                if not isinstance(completed, datetime) or completed < seen_at:
                    raise ValueError(_BLOCKED)
                await upsert_worker_heartbeat(
                    session,
                    queue=QueueName.AGENT_PAPER,
                    worker_id=worker,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    started_at=started_at,
                    seen_at=completed,
                )
                # Only failures after this point can be a lost commit acknowledgment.
                expected = published
        except Exception as error:
            if expected is None:
                raise ResearchHandoffUnpublished(stage, error, began) from None
        async with asyncio.timeout(5), factory.begin() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            if expected is None or await latest_probe_state(session, account_id) != expected:
                raise ValueError(_BLOCKED)
            await verify_research_only_binding(session, expected)
    finally:
        await factory.kw["bind"].dispose()
