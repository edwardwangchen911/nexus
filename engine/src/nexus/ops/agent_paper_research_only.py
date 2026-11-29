"""Publish the managed research handoff before starting the regular scheduler."""

import asyncio
from collections.abc import Callable
from datetime import datetime
from uuid import UUID

from sqlalchemy import text

from nexus.agents.platform_native import native_runtime_matches
from nexus.jobs.models import QueueName
from nexus.jobs.repository import upsert_worker_heartbeat
from nexus.paper.host_probe_state import (
    MonitorReplacement,
    latest_probe_state,
    publish_research_only_start,
    verify_research_only_binding,
)
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings

_BLOCKED = "AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"


class ResearchHandoffUnpublished(ValueError):
    """The first-heartbeat transaction did not reach the commit boundary."""


async def start_research_only(
    settings: EngineSettings,
    *,
    account_id: UUID,
    worker_id: str,
    started_at: datetime,
    seen_at: datetime,
    attempt: UUID,
    source: MonitorReplacement,
    verify_activation: Callable[[], None],
) -> None:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.paper.history_seal import require_aapl_intake_processes_quiescent

    model_id = settings.agent_paper_formal_model_config_id
    if (
        model_id is None
        or settings.agent_paper_account_id != account_id
        or settings.agent_daily_budget_usd != 13
        or not native_runtime_matches(settings)
        or worker_id != f"agent-paper-loop-{attempt}"
    ):
        raise ValueError(_BLOCKED)
    worker, version = agent_paper_host_identity(
        settings, worker_id=worker_id, account_id=account_id
    )
    await asyncio.to_thread(verify_activation)
    factory = session_factory(settings)
    expected = None
    try:
        try:
            async with asyncio.timeout(15), factory.begin() as session:
                await lock_portfolio_account(session, account_id)
                await upsert_worker_heartbeat(
                    session,
                    queue=QueueName.AGENT_PAPER,
                    worker_id=worker,
                    process_version=version,
                    migration_head=CURRENT_MIGRATION_HEAD,
                    started_at=started_at,
                    seen_at=seen_at,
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
                )
                await asyncio.to_thread(require_aapl_intake_processes_quiescent)
                await asyncio.to_thread(verify_activation)
                # Only failures after this point can be a lost commit acknowledgment.
                expected = published
        except Exception:
            if expected is None:
                raise ResearchHandoffUnpublished(_BLOCKED) from None
        async with asyncio.timeout(5), factory.begin() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            if expected is None or await latest_probe_state(session, account_id) != expected:
                raise ValueError(_BLOCKED)
            await verify_research_only_binding(session, expected)
    finally:
        await factory.kw["bind"].dispose()
