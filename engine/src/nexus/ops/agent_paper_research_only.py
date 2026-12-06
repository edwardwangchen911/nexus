"""Publish the managed research handoff before starting the regular scheduler."""

import asyncio
from collections.abc import Callable
from datetime import datetime
from time import monotonic_ns
from uuid import UUID

from sqlalchemy import text

from nexus.agents.platform_native import native_runtime_matches
from nexus.jobs.models import QueueName
from nexus.jobs.repository import upsert_worker_heartbeat
from nexus.ops.preparation_diagnostics import exception_code
from nexus.paper.host_probe_state import (
    MonitorReplacement,
    latest_probe_state,
    publish_research_only_start,
)
from nexus.paper.routine_managed_calendar import confirm_startup_calendar, record_startup_calendar
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings

_BLOCKED = "AGENT_PAPER_RECOVERY_ACTIVATION_BLOCKED"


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
    attempt: UUID,
    source: MonitorReplacement,
    calendar_authority_id: UUID,
    verify_activation: Callable[[], None],
) -> None:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.paper.history_seal import require_research_intake_processes_quiescent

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
    stage, began = "research_handoff_transaction", monotonic_ns()
    try:
        try:
            async with asyncio.timeout(15), factory.begin() as session:
                stage, began = "research_handoff_schema", monotonic_ns()
                await session.execute(
                    text("SELECT pg_advisory_xact_lock_shared(hashtextextended(:scope, 0))"),
                    {"scope": SCHEMA_ADMISSION_LOCK_KEY},
                )
                if (
                    await session.scalar(text("SELECT version_num FROM public.alembic_version"))
                    != CURRENT_MIGRATION_HEAD
                ):
                    raise ValueError(_BLOCKED)
                stage, began = "research_handoff_first_heartbeat", monotonic_ns()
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
                stage, began = "research_handoff_database_proof", monotonic_ns()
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
                stage, began = "research_handoff_calendar_binding", monotonic_ns()
                await record_startup_calendar(
                    session,
                    settings,
                    published,
                    calendar_id=calendar_authority_id,
                    first_seen=seen_at,
                )
                stage, began = "research_handoff_process_recheck", monotonic_ns()
                await asyncio.to_thread(require_research_intake_processes_quiescent, settings)
                stage, began = "research_handoff_activation_recheck", monotonic_ns()
                await asyncio.to_thread(verify_activation)
                # Only failures after this point can be a lost commit acknowledgment.
                expected = published
        except Exception as error:
            if expected is None:
                raise ResearchHandoffUnpublished(stage, error, began) from None
        async with asyncio.timeout(5), factory.begin() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            if expected is None or await latest_probe_state(session, account_id) != expected:
                raise ValueError(_BLOCKED)
            await confirm_startup_calendar(
                session, settings, expected, calendar_id=calendar_authority_id, first_seen=seen_at
            )
    finally:
        await factory.kw["bind"].dispose()
