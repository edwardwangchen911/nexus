"""Read-only admission for a new service process, never recovery of old work."""

import asyncio
import json
import re
import shutil
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic_ns
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError

from nexus.agents.platform_native import native_runtime_matches
from nexus.agents.platform_profile import sol_business_model_matches
from nexus.agents.research_usage import require_research_accounting_clear
from nexus.agents.sol_price_authority import PRICE_ERRORS, require_sol_paid_price
from nexus.backtest.universe import universe_definition_parse_scope
from nexus.market.current_identity import identity_parse_scope
from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.monitor_probe_idle import require_held_disclosure_closed
from nexus.paper.candidate_batch import load_agent_paper_candidate_batch
from nexus.paper.host_probe_state import MonitorReplacement, monitor_only_origin_hash
from nexus.paper.manual_entry import manual_host_scope
from nexus.paper.manual_host_exit import valid_host_exit
from nexus.paper.manual_request import inspect_recovery_terminal_holds
from nexus.paper.read_service import PaperReadService
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.persistence.models.runtime import WorkerHeartbeat
from nexus.persistence.session import session_factory
from nexus.research.artifact_read_scope import artifact_read_scope
from nexus.research.durable_sec_index import durable_sec_row_parse_scope
from nexus.research.identity_sources import identity_source_parse_scope
from nexus.settings import AgentRuntimeMode, EngineSettings
from nexus.workbench.evidence_read_scope import evidence_read_scope

_KNOWN_CODES = frozenset(
    {
        "AGENT_PAPER_RECOVERY_SCHEMA_MISMATCH",
        "AGENT_PAPER_RECOVERY_SCOPE_INVALID",
        "AGENT_PAPER_RECOVERY_HOST_PRESENT",
        "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN",
        "MANUAL_PREPARATION_ACK_BLOCKED",
        "MANUAL_PREPARATION_RECOVERY_BLOCKED",
        "MONITOR_ACCOUNT_BUSY_OR_UNKNOWN",
        "RESEARCH_ACCOUNTING_UNSETTLED",
        "INITIAL_PROJECTION_OCCUPIED_OR_UNKNOWN",
        "INITIAL_PROJECTION_OCCUPANCY_AUTHORITY_CONFLICT",
        "SINGLE_SOL_SERVICE_SCOPE_MISMATCH",
        "SINGLE_SOL_FROZEN_MODEL_CONFLICT",
        "SINGLE_SOL_BUDGET_SCOPE_INVALID",
        *PRICE_ERRORS,
    }
)

type PublishedMonitorOrigin = tuple[dict[str, object], str] | tuple[dict[str, object], str, float]


def require_recovery_process_quiescence() -> None:
    """Reuse exact SDK process identity checks; never stop or acknowledge a process."""
    from nexus.paper.history_seal import require_formal_recovery_processes_quiescent

    require_formal_recovery_processes_quiescent()


def require_monitor_replacement_process_quiescence() -> None:
    from nexus.paper.history_seal import require_monitor_replacement_processes_quiescent

    require_monitor_replacement_processes_quiescent()


def require_research_bark_disabled(env_file: Path) -> None:
    """The old notifier must also stay disabled when started from its saved container."""
    contents = env_file.read_bytes()
    assignments = re.findall(rb"(?m)^[ \t]*(?:export[ \t]+)?NEXUS_BARK_ENABLED[ \t]*=", contents)
    if len(assignments) != 1 or re.search(rb"(?m)^NEXUS_BARK_ENABLED=false\r?$", contents) is None:
        raise ValueError("AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED")
    docker = shutil.which("docker") or "/Applications/Docker.app/Contents/Resources/bin/docker"
    rows = subprocess.check_output(
        [
            docker,
            "ps",
            "-aq",
            "--filter",
            "label=com.docker.compose.project=nexus-fosun-live",
            "--filter",
            "label=com.docker.compose.service=bark-notifications",
        ],
        text=True,
        timeout=5,
    ).splitlines()
    for identity in rows:
        if re.fullmatch(r"[a-f0-9]{6,64}", identity) is None:
            raise ValueError("AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED")
        (target,) = json.loads(
            subprocess.check_output([docker, "inspect", identity], text=True, timeout=5)
        )
        flags = [
            value for value in target["Config"]["Env"] if value.startswith("NEXUS_BARK_ENABLED=")
        ]
        if (
            flags != ["NEXUS_BARK_ENABLED=false"]
            or target["State"]["Running"] is not False
            or target["HostConfig"]["RestartPolicy"]["Name"] not in {"", "no"}
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED")


async def inspect_monitor_replacement(
    settings: EngineSettings,
    old_attempt: dict[str, object],
    *,
    expected: str | None = None,
    exited_at: datetime | None = None,
    source_schema: str | None = None,
    clean_stop: str | None = None,
    research_exit: bool = False,
) -> MonitorReplacement:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.paper.history_seal import read_aapl_monitor_seal, terminal_proof_read_scope

    account = settings.agent_paper_account_id
    revision = old_attempt.get("revision")
    source_is_research = old_attempt.get("runtime_mode") == "research_only"
    if (
        account is None
        or not native_runtime_matches(settings)
        or old_attempt.get("runtime_mode") not in {"monitor_only", "research_only"}
        or (source_is_research and clean_stop is None and not research_exit)
        or (
            research_exit
            and (
                not source_is_research
                or clean_stop is not None
                or exited_at is None
                or source_schema != CURRENT_MIGRATION_HEAD
            )
        )
        or not isinstance(revision, str)
        or re.fullmatch(r"[0-9a-f]{40}", revision) is None
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
    _validate_local_database(settings.database_url)
    attempt = UUID(str(old_attempt["id"]))
    worker, version = agent_paper_host_identity(
        settings.model_copy(update={"release_revision": revision}),
        worker_id=f"agent-paper-loop-{attempt}",
        account_id=account,
    )
    factory = session_factory(settings)
    sealed = None
    try:
        async with asyncio.timeout(5), factory.begin() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            digest = await monitor_only_origin_hash(
                session,
                account_id=account,
                operation_id=attempt,
                worker=worker,
                version=version,
                exited_at=exited_at,
                source_schema=source_schema,
                source_is_research=source_is_research,
                source_seal=str(old_attempt.get("clean_monitor_seal"))
                if source_is_research
                else None,
            )
            if clean_stop is not None or research_exit:
                now = await session.scalar(select(func.clock_timestamp()))
                if not isinstance(now, datetime):
                    raise ValueError("AGENT_PAPER_RECOVERY_UNAVAILABLE")
                with terminal_proof_read_scope(session):
                    seal = await read_aapl_monitor_seal(
                        session, account_id=account, now=now, read_only=True
                    )
                if seal is not None and (
                    clean_stop is not None
                    and (seal.payload.get("clean_stop"), seal.payload.get("monitor_hold"))
                    == (clean_stop, digest)
                    or old_attempt.get("clean_monitor_seal") == seal.event_hash
                ):
                    sealed = seal.event_hash
            if research_exit and sealed is None:
                raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
        if expected is not None and digest != expected:
            raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
        return MonitorReplacement(
            attempt,
            worker,
            version,
            digest,
            source_schema,
            exited_at,
            sealed,
            clean_stop if sealed is not None else None,
            source_is_research,
        )
    finally:
        await factory.kw["bind"].dispose()


async def inspect_published_monitor_replacement(
    settings: EngineSettings, origin: PublishedMonitorOrigin
) -> MonitorReplacement:
    if len(origin) == 2:
        return await inspect_monitor_replacement(settings, origin[0], expected=origin[1])
    return await inspect_monitor_replacement(
        settings,
        origin[0],
        expected=origin[1],
        source_schema=CURRENT_MIGRATION_HEAD,
        exited_at=datetime.fromtimestamp(origin[2], tz=UTC),
        research_exit=True,
    )


def _recovery_model_identity_matches(
    model: AgentModelConfigRecord, now: datetime, *, sol: bool
) -> bool:
    if model.created_at > now:
        return False
    if sol:
        return sol_business_model_matches(model)
    return model.platform_profile is None


async def inspect_recovery_readiness(
    settings: EngineSettings,
    *,
    sealed_monitor: MonitorReplacement | None = None,
    research_only: bool = False,
) -> dict[str, object]:
    """Check cross-session occupancy without creating a heartbeat or invoking I/O producers.

    This is a current observation, not a permit: activation must run it again
    after obtaining the engine lifetime lock, before its first heartbeat.
    """
    checked_at = datetime.now(UTC)
    factory = None
    code = None
    diagnostic: dict[str, object] = {}
    budget_scope: dict[str, object] | None = None
    monitor_only = False
    deadline = None
    stage, started = "configuration", monotonic_ns()
    try:
        _validate_local_database(settings.database_url)
        sol = native_runtime_matches(settings)
        if (
            not settings.agent_paper_cycle_enabled
            or (settings.agent_runtime_mode is not AgentRuntimeMode.CODEX_SDK and not sol)
            or settings.agent_paper_account_id is None
            or settings.agent_paper_candidate_batch_id is None
            or settings.agent_paper_formal_model_config_id is None
            or re.fullmatch(r"[0-9a-f]{40}", settings.release_revision or "") is None
            or research_only
            and (
                not sol
                or sealed_monitor is None
                or sealed_monitor.clean_stop is None
                or not settings.agent_paper_manual_enabled
                or settings.formal_budget_protection_enabled
                or settings.agent_daily_budget_usd != 13
            )
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
        stage, started = "database_session", monotonic_ns()
        factory = session_factory(settings)
        deadline = asyncio.timeout(10)
        async with deadline:
            async with factory() as session, session.begin():
                await session.execute(text("SET TRANSACTION READ ONLY"))
                await session.execute(text("SET LOCAL statement_timeout='5s'"))
                await session.execute(text("SET LOCAL lock_timeout='1s'"))
                stage, started = "database_clock", monotonic_ns()
                now = await session.scalar(select(func.clock_timestamp()))
                if not isinstance(now, datetime) or now.utcoffset() is None:
                    raise ValueError("AGENT_PAPER_RECOVERY_UNAVAILABLE")
                checked_at = now.astimezone(UTC)
                stage, started = "schema", monotonic_ns()
                if (
                    await session.scalar(text("SELECT version_num FROM alembic_version"))
                    != CURRENT_MIGRATION_HEAD
                ):
                    raise ValueError("AGENT_PAPER_RECOVERY_SCHEMA_MISMATCH")
                stage, started = "host_heartbeat", monotonic_ns()
                live = await session.scalar(
                    select(WorkerHeartbeat.id)
                    .where(
                        WorkerHeartbeat.queue == "agent_paper",
                        WorkerHeartbeat.seen_at >= now - timedelta(seconds=30),
                        ~valid_host_exit(),
                    )
                    .limit(1)
                )
                if live is not None:
                    raise ValueError("AGENT_PAPER_RECOVERY_HOST_PRESENT")
                stage, started = "account_scope", monotonic_ns()
                account, _ = await PaperReadService(session, now).account()
                batch = await load_agent_paper_candidate_batch(
                    session, batch_id=settings.agent_paper_candidate_batch_id
                )
                model = await session.get(
                    AgentModelConfigRecord, settings.agent_paper_formal_model_config_id
                )
                if (
                    account.id != settings.agent_paper_account_id
                    or batch is None
                    or batch.account_id != account.id
                    or batch.created_at > now
                    or model is None
                    or not _recovery_model_identity_matches(model, now, sol=sol)
                ):
                    raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
                stage, started = "sec_observation_closeout", monotonic_ns()
                try:
                    await require_held_disclosure_closed(session, account.id)
                except ValueError as error:
                    raise ValueError("MONITOR_ACCOUNT_BUSY_OR_UNKNOWN") from error
                stage, started = "daily_budget_scope", monotonic_ns()
                from nexus.paper.single_sol_compat import inspect_service_budget_scope

                budget_scope = await inspect_service_budget_scope(session, settings, now=now)
                # Existing acceptance/seal and consumed-lease proofs remain authoritative.
                # Never replace them with a blanket historical cost/lease predicate.
                stage, started = "account_occupancy", monotonic_ns()
                from nexus.paper.history_seal import (
                    read_aapl_monitor_seal,
                    terminal_proof_read_scope,
                )

                with (
                    terminal_proof_read_scope(session),
                    identity_parse_scope(),
                    identity_source_parse_scope(),
                    durable_sec_row_parse_scope(),
                    artifact_read_scope(session),
                    evidence_read_scope(session),
                    universe_definition_parse_scope(),
                ):
                    monitor_only = bool(
                        await inspect_recovery_terminal_holds(
                            session,
                            account_id=account.id,
                            now=now,
                            read_only=True,
                        )
                    )
                    if sealed_monitor is not None:
                        seal = await read_aapl_monitor_seal(
                            session, account_id=account.id, now=now, read_only=True
                        )
                        if (
                            monitor_only
                            or sealed_monitor.sealed_history is None
                            or seal is None
                            or seal.event_hash != sealed_monitor.sealed_history
                        ):
                            raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
                        monitor_only = not research_only
                # Experimental runs have no business request to enumerate above.
                # Known-but-unsettled costs still prohibit resuming new work.
                stage, started = "research_accounting", monotonic_ns()
                await require_research_accounting_clear(session)
                # A proven monitor-only hold permits SEC capture under durable denial.
                stage, started = "paid_price", monotonic_ns()
                if sol and not monitor_only:
                    await require_sol_paid_price(session, model_id=model.id, now=now)
                stage, started = "database_close", monotonic_ns()
    except Exception as error:
        code = str(error) if isinstance(error, ValueError) else None
        if code not in _KNOWN_CODES:
            code = "AGENT_PAPER_RECOVERY_UNAVAILABLE"
        safe_code = code
        if isinstance(error, TimeoutError):
            safe_code = (
                "RECOVERY_CHECK_DEADLINE_EXCEEDED"
                if deadline is not None and deadline.expired()
                else "RECOVERY_DEPENDENCY_TIMEOUT"
            )
        elif isinstance(error, DBAPIError):
            # SQLSTATE does not identify who cancelled a query.
            match getattr(error.orig, "sqlstate", None):
                case "57014":
                    safe_code = "RECOVERY_QUERY_CANCELLED"
                case "55P03":
                    safe_code = "RECOVERY_DB_LOCK_UNAVAILABLE"
        diagnostic = {
            "failed_stage": stage,
            "safe_code": safe_code,
            "stage_elapsed_ms": (monotonic_ns() - started) // 1_000_000,
        }
    finally:
        if factory is not None:
            await factory.kw["bind"].dispose()
    return {
        **diagnostic,
        "status": (
            ("research_only" if research_only else "monitor_only" if monitor_only else "ready")
            if code is None
            else "blocked"
        ),
        "paid_dispatch_ready": code is None and not monitor_only,
        "blocking_codes": [] if code is None else [code],
        "checked_at": checked_at.isoformat(),
        "execution_locked": True,
        "external_requests": 0,
        "migration_head": CURRENT_MIGRATION_HEAD if code is None else None,
        "scope_hash": manual_host_scope(settings) if code is None else None,
        "budget_scope": budget_scope,
    }
