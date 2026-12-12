"""Read-only admission for a new service process, never recovery of old work."""

import asyncio
import json
import re
import shutil
import subprocess
import sys
import traceback
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic_ns
from typing import TYPE_CHECKING, Any, TypedDict
from uuid import UUID

from sqlalchemy import func, or_, select, text
from sqlalchemy.exc import DBAPIError

from nexus.agents.platform_native import native_runtime_matches
from nexus.agents.platform_profile import sol_business_model_matches
from nexus.agents.research_usage import require_research_accounting_clear
from nexus.agents.sol_price_authority import PRICE_ERRORS, require_sol_paid_price
from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.monitor_probe_idle import require_held_disclosure_closed
from nexus.paper.candidate_batch import load_agent_paper_candidate_batch
from nexus.paper.host_probe_state import (
    ROUTE as HOST_PROBE_ROUTE,
)
from nexus.paper.host_probe_state import (
    MonitorCleanSynthesis,
    MonitorReplacement,
    MonitorSynthesisAncestry,
    bind_monitor_synthesis_origin,
    inspect_clean_monitor_synthesis,
    inspect_monitor_synthesis_successor,
    inspect_research_exit_synthesis_hold,
    monitor_only_origin_hash,
)
from nexus.paper.manual_entry import manual_host_scope
from nexus.paper.manual_host_exit import valid_host_exit
from nexus.paper.manual_request import (
    account_history_evidence_scope,
    inspect_recovery_terminal_holds,
)
from nexus.paper.read_service import PaperReadService
from nexus.paper.sec_capture_close import BLOCKED as SEC_CAPTURE_CLOSE_BLOCKED
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.persistence.models.runtime import IdempotencyRecord, WorkerHeartbeat
from nexus.persistence.session import session_factory
from nexus.settings import AgentRuntimeMode, EngineSettings

if TYPE_CHECKING:
    from nexus.paper.synthesis_usage_acceptance import MonitorSynthesisHold


class _HistoryObservationOptions(TypedDict, total=False):
    _monitor_stopped_manual_execution: bool
    _snapshot_observation: bool
    _required_disposed_hold: "MonitorSynthesisHold"
    _monitor_synthesis_run: UUID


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
        SEC_CAPTURE_CLOSE_BLOCKED,
        *PRICE_ERRORS,
    }
)

type PublishedMonitorOrigin = (
    tuple[dict[str, object], str]
    | tuple[dict[str, object], str, float]
    | tuple[dict[str, object], str, float, dict[str, object]]
    | tuple[dict[str, object], str, float, str, bool]
)


def require_recovery_process_quiescence() -> None:
    """Reuse exact SDK process identity checks; never stop or acknowledge a process."""
    from nexus.paper.history_seal import require_formal_recovery_processes_quiescent

    require_formal_recovery_processes_quiescent()


def require_monitor_replacement_process_quiescence() -> None:
    from nexus.paper.history_seal import require_monitor_replacement_processes_quiescent

    require_monitor_replacement_processes_quiescent()


def require_research_bark_disabled(env_file: Path) -> None:
    """Keep the old notifier inert and recognize only the prospective SEC sender."""
    contents = env_file.read_bytes()
    assignments = re.findall(rb"(?m)^[ \t]*(?:export[ \t]+)?NEXUS_BARK_ENABLED[ \t]*=", contents)
    if len(assignments) != 1 or re.search(rb"(?m)^NEXUS_BARK_ENABLED=false\r?$", contents) is None:
        raise ValueError("AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED")
    docker = shutil.which("docker") or "/Applications/Docker.app/Contents/Resources/bin/docker"
    for identity in _bark_container_ids(docker, "bark-notifications"):
        target = _bark_inspect(docker, identity)
        flags = [
            value for value in target["Config"]["Env"] if value.startswith("NEXUS_BARK_ENABLED=")
        ]
        if (
            flags != ["NEXUS_BARK_ENABLED=false"]
            or target["State"]["Running"] is not False
            or target["HostConfig"]["RestartPolicy"]["Name"] not in {"", "no"}
        ):
            raise ValueError("AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED")
    for identity in _bark_container_ids(docker, "bark-sec-notifications"):
        target = _bark_inspect(docker, identity)
        if target["State"]["Running"] is not False or target["HostConfig"]["RestartPolicy"][
            "Name"
        ] not in {"", "no"}:
            _require_independent_bark_container(docker, target)


def _bark_container_ids(docker: str, service: str) -> list[str]:
    rows = subprocess.check_output(
        [
            docker,
            "ps",
            "-aq",
            "--filter",
            "label=com.docker.compose.project=nexus-fosun-live",
            "--filter",
            f"label=com.docker.compose.service={service}",
        ],
        text=True,
        timeout=5,
    ).splitlines()
    if any(re.fullmatch(r"[a-f0-9]{6,64}", identity) is None for identity in rows):
        raise ValueError("AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED")
    return rows


def _bark_inspect(docker: str, identity: str) -> dict[str, Any]:
    (target,) = json.loads(
        subprocess.check_output([docker, "inspect", identity], text=True, timeout=5)
    )
    if not isinstance(target, dict):
        raise ValueError("AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED")
    return target


def _require_independent_bark_container(docker: str, target: dict[str, Any]) -> None:
    config = target["Config"]
    host = target["HostConfig"]
    labels = config.get("Labels") or {}
    network = re.fullmatch(r"container:([a-f0-9]{64})", host.get("NetworkMode", ""))
    mounts = target.get("Mounts", [])
    if (
        target["State"]["Running"] is not True
        or labels.get("com.docker.compose.project") != "nexus-fosun-live"
        or labels.get("com.docker.compose.service") != "bark-sec-notifications"
        or labels.get("org.nexus.bark-sec-contract") != "v1"
        or re.fullmatch(r"sha256:[a-f0-9]{64}", config.get("Image", "")) is None
        or config.get("Image") != target.get("Image")
        or config.get("Entrypoint") not in (None, [])
        or config.get("Cmd")
        != ["nexus-engine-bark-sec", "--config", "/run/nexus/bark-sec/worker.json", "run"]
        or re.fullmatch(r"[1-9][0-9]*:[1-9][0-9]*", config.get("User", "")) is None
        or any(value.startswith("NEXUS_BARK_") for value in config.get("Env", []))
        or host.get("ReadonlyRootfs") is not True
        or host["RestartPolicy"]["Name"] not in {"", "no"}
        or network is None
        or len(mounts) != 1
        or mounts[0].get("Type") != "bind"
        or mounts[0].get("Destination") != "/run/nexus/bark-sec"
        or mounts[0].get("RW") is not False
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED")
    server = _bark_inspect(docker, network[1])
    server_labels = server["Config"].get("Labels") or {}
    if (
        server.get("Id") != network[1]
        or server_labels.get("com.docker.compose.project") != "nexus-fosun-live"
        or server_labels.get("com.docker.compose.service") != "bark-server"
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_BARK_NOT_DISABLED")


def resolve_monitor_synthesis_ancestry(
    settings: EngineSettings,
    account: UUID,
    synthesis_ancestry: dict[str, object],
) -> MonitorSynthesisAncestry:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity

    clean_source = synthesis_ancestry.get("clean_source")
    if clean_source is not None and not isinstance(clean_source, dict):
        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
    original = synthesis_ancestry["root_attempt"]
    root_at = synthesis_ancestry["root_exited_at"]
    if not isinstance(original, dict) or type(root_at) is not float:
        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
    root_id = UUID(str(original["id"]))
    root_worker, root_version = agent_paper_host_identity(
        settings.model_copy(update={"release_revision": original["revision"]}),
        worker_id=f"agent-paper-loop-{root_id}",
        account_id=account,
    )
    return MonitorSynthesisAncestry(
        root_id,
        root_worker,
        root_version,
        datetime.fromtimestamp(root_at, tz=UTC),
        str(synthesis_ancestry["root_digest"]),
        str(synthesis_ancestry["root_origin"]),
        UUID(str(synthesis_ancestry["first_activation"])),
        str(synthesis_ancestry["parent_digest"]),
        str(synthesis_ancestry["parent_origin"]),
        UUID(str(synthesis_ancestry["parent_source"])),
        str(synthesis_ancestry["root_exit_hash"])
        if synthesis_ancestry.get("root_exit_hash") is not None
        else None,
        clean_source,
    )


async def inspect_monitor_replacement(
    settings: EngineSettings,
    old_attempt: dict[str, object],
    *,
    expected: str | None = None,
    exited_at: datetime | None = None,
    source_schema: str | None = None,
    clean_stop: str | None = None,
    research_exit: bool = False,
    source_exit_hash: str | None = None,
    sealed_monitor_exit: bool = False,
    synthesis_ancestry: dict[str, object] | None = None,
) -> MonitorReplacement:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity
    from nexus.paper.history_seal import read_aapl_monitor_seal, terminal_proof_read_scope

    account = settings.agent_paper_account_id
    revision = old_attempt.get("revision")
    source_is_research = old_attempt.get("runtime_mode") == "research_only"
    inherited_seal = old_attempt.get("clean_monitor_seal")
    clean_source = old_attempt.get("verified_clean_synthesis")
    if clean_source is not None and (
        not isinstance(clean_source, dict)
        or clean_stop is None
        or source_is_research
        or research_exit
        or synthesis_ancestry is not None
        or sealed_monitor_exit
    ):
        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
    if (
        account is None
        or not native_runtime_matches(settings)
        or old_attempt.get("runtime_mode") not in {"monitor_only", "research_only"}
        or (source_is_research and clean_stop is None and not research_exit)
        or synthesis_ancestry is not None
        and (
            source_is_research
            or clean_stop is not None
            or exited_at is None
            or source_schema != CURRENT_MIGRATION_HEAD
        )
        or (
            research_exit
            and (
                not source_is_research
                or clean_stop is not None
                or exited_at is None
                or source_schema != CURRENT_MIGRATION_HEAD
            )
        )
        or (
            sealed_monitor_exit
            and (
                old_attempt.get("runtime_mode") != "monitor_only"
                or clean_stop is not None
                or research_exit
                or synthesis_ancestry is not None
                or exited_at is None
                or source_schema != CURRENT_MIGRATION_HEAD
                or not isinstance(inherited_seal, str)
                or re.fullmatch(r"[0-9a-f]{64}", inherited_seal) is None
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
    synthesis = None
    ancestry = (
        resolve_monitor_synthesis_ancestry(settings, account, synthesis_ancestry)
        if synthesis_ancestry is not None
        else None
    )
    clean_lineage = (
        MonitorCleanSynthesis(
            resolve_monitor_synthesis_ancestry(settings, account, clean_source["ancestry"]),
            clean_source,
        )
        if isinstance(clean_source, dict)
        else None
    )
    try:
        timeout_seconds = 15 if ancestry is not None or clean_lineage is not None else 5
        async with (
            asyncio.timeout(timeout_seconds),
            factory.begin() as session,
            AsyncExitStack() as sources,
        ):
            await session.execute(
                text(
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
                    if research_exit or clean_lineage is not None
                    else "SET TRANSACTION READ ONLY"
                )
            )
            from nexus.market.current_identity import identity_parse_scope

            sources.enter_context(identity_parse_scope(reuse_cover_parses=True))
            sources.enter_context(account_history_evidence_scope(session))
            if rejected_attempt := old_attempt.get("unpublished_monitor_attempt"):
                rejected_worker = f"agent-paper-loop-{UUID(str(rejected_attempt))}"
                heartbeat = select(WorkerHeartbeat.id).where(
                    WorkerHeartbeat.queue == "agent_paper",
                    or_(
                        WorkerHeartbeat.worker_id == rejected_worker,
                        WorkerHeartbeat.worker_id.startswith(f"{rejected_worker}:manual:"),
                    ),
                )
                published = select(IdempotencyRecord.id).where(
                    IdempotencyRecord.route == HOST_PROBE_ROUTE,
                    or_(
                        IdempotencyRecord.idempotency_key == rejected_worker,
                        IdempotencyRecord.idempotency_key.startswith(f"{rejected_worker}:manual:"),
                    ),
                )
                if await session.scalar(select(or_(heartbeat.exists(), published.exists()))):
                    raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
            digest = await monitor_only_origin_hash(
                session,
                account_id=account,
                operation_id=attempt,
                worker=worker,
                version=version,
                exited_at=exited_at,
                source_schema=source_schema,
                clean_stop_hash=clean_stop,
                source_exit_hash=source_exit_hash,
                source_is_research=source_is_research,
                source_seal=str(old_attempt.get("clean_monitor_seal"))
                if source_is_research
                else None,
            )
            if clean_stop is not None or research_exit or sealed_monitor_exit:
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
            if sealed_monitor_exit:
                from nexus.paper.host_probe_state import sealed_monitor_exit_origin

                if sealed is None or exited_at is None:
                    raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
                digest = sealed_monitor_exit_origin(digest, seal=sealed, exited_at=exited_at)
            if research_exit:
                if sealed is None or exited_at is None:
                    raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
                synthesis = await inspect_research_exit_synthesis_hold(
                    session, account_id=account, worker=worker, exited_at=exited_at
                )
                digest = bind_monitor_synthesis_origin(digest, synthesis)
            if not source_is_research:
                from nexus.paper.host_probe_state import (
                    _CLEAN_SYNTHESIS_AUDIT,
                    _SYNTHESIS_MONITOR_AUDIT,
                    _SYNTHESIS_SUCCESSOR_AUDIT,
                )
                from nexus.persistence.models.runtime import AuditEvent

                events = list(
                    await session.scalars(
                        select(AuditEvent)
                        .where(
                            AuditEvent.action.in_(
                                (
                                    _CLEAN_SYNTHESIS_AUDIT,
                                    _SYNTHESIS_MONITOR_AUDIT,
                                    _SYNTHESIS_SUCCESSOR_AUDIT,
                                )
                            ),
                            AuditEvent.payload["activation"].astext == str(attempt),
                        )
                        .limit(2)
                    )
                )
                if events and (
                    len(events) != 1
                    or (
                        clean_lineage is None
                        and (
                            ancestry is None
                            or events[0].action == _CLEAN_SYNTHESIS_AUDIT
                            and ancestry.clean_source is None
                        )
                    )
                ):
                    raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
                if not events and clean_lineage is not None:
                    if clean_lineage.source["links"]:
                        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
                    root_hold = await inspect_research_exit_synthesis_hold(
                        session,
                        account_id=account,
                        worker=clean_lineage.ancestry.root_worker,
                        exited_at=clean_lineage.ancestry.root_exited_at,
                    )
                    if root_hold is not None:
                        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
                    clean_lineage = None  # Historical v6 without a synthesis obligation.
            if clean_lineage is not None:
                if (
                    exited_at is None
                    or source_schema != CURRENT_MIGRATION_HEAD
                    or clean_stop is None
                ):
                    raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
                digest, sealed, synthesis, parent_hash = await inspect_clean_monitor_synthesis(
                    session,
                    account_id=account,
                    lineage=clean_lineage,
                    attempt=attempt,
                    worker=worker,
                    source_schema=source_schema,
                    exited_at=exited_at,
                    direct_origin=digest,
                    clean_stop=clean_stop,
                )
                clean_lineage = clean_lineage._replace(parent_hash=parent_hash)
            if ancestry is not None:
                if exited_at is None or source_schema is None:
                    raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
                digest, sealed, synthesis = await inspect_monitor_synthesis_successor(
                    session,
                    account_id=account,
                    worker=worker,
                    attempt=attempt,
                    source_schema=source_schema,
                    ancestry=ancestry,
                    direct_origin=digest,
                    exited_at=exited_at,
                )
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
            synthesis,
            ancestry,
            sealed_monitor_exit,
            source_exit_hash,
            clean_lineage,
        )
    finally:
        await factory.kw["bind"].dispose()


async def inspect_published_monitor_replacement(
    settings: EngineSettings, origin: PublishedMonitorOrigin
) -> MonitorReplacement:
    if len(origin) == 2:
        return await inspect_monitor_replacement(settings, origin[0], expected=origin[1])
    if len(origin) == 3:
        return await inspect_monitor_replacement(
            settings,
            origin[0],
            expected=origin[1],
            source_schema=CURRENT_MIGRATION_HEAD,
            exited_at=datetime.fromtimestamp(origin[2], tz=UTC),
            research_exit=True,
            source_exit_hash=str(origin[0].get("verified_exit_hash", "")),
        )
    if len(origin) == 5:
        old_attempt, digest, exit_at, seal, sealed_exit = origin
        if sealed_exit is not True or old_attempt.get("clean_monitor_seal") != seal:
            raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
        return await inspect_monitor_replacement(
            settings,
            old_attempt,
            expected=digest,
            source_schema=CURRENT_MIGRATION_HEAD,
            exited_at=datetime.fromtimestamp(exit_at, tz=UTC),
            sealed_monitor_exit=True,
        )
    return await inspect_monitor_replacement(
        settings,
        origin[0],
        expected=origin[1],
        source_schema=CURRENT_MIGRATION_HEAD,
        exited_at=datetime.fromtimestamp(origin[2], tz=UTC),
        synthesis_ancestry=origin[3],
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
        # Stopped natural holds add full historical proof work (49.82s on the
        # current archive; a contended repeat exceeded 65s). Keep a finite bound
        # only for this explicitly denied, monitor-only recovery.
        natural_monitor = (
            not research_only
            and sealed_monitor is not None
            and sealed_monitor.allows_proven_natural_monitor_holds
        )
        # Full research re-entry measured 24.02s. Leave room for the process
        # and lineage checks inside the manager's separate 45s deadline.
        deadline = asyncio.timeout(90 if natural_monitor else 32 if research_only else 23)
        async with deadline:
            async with factory() as session, session.begin(), AsyncExitStack() as sources:
                synthesis = sealed_monitor.synthesis_hold if sealed_monitor is not None else None
                disposition_precheck = (
                    research_only is True
                    and sealed_monitor is not None
                    and synthesis is not None
                    and (sealed_monitor.clean_synthesis is not None)
                    != (sealed_monitor.synthesis_ancestry is not None)
                )
                await session.execute(
                    text(
                        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
                        if disposition_precheck
                        else "SET TRANSACTION READ ONLY"
                    )
                )
                await session.execute(text("SET LOCAL statement_timeout='5s'"))
                await session.execute(text("SET LOCAL lock_timeout='1s'"))
                from nexus.market.current_identity import identity_parse_scope

                sources.enter_context(
                    identity_parse_scope(reuse_active=True, reuse_cover_parses=True)
                )
                sources.enter_context(account_history_evidence_scope(session))
                if disposition_precheck:
                    from nexus.agents.paper_context import verified_paper_context_scope
                    from nexus.monitoring.source_qualification import (
                        verified_qualified_source_scope,
                    )

                    await sources.enter_async_context(
                        verified_paper_context_scope(session, reuse_native_semantics=True)
                    )
                    await sources.enter_async_context(verified_qualified_source_scope(session))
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

                if synthesis is not None:
                    from nexus.paper.synthesis_usage_acceptance import (
                        require_synthesis_execution_quiescent,
                    )

                    if (
                        sealed_monitor is None
                        or (
                            research_only
                            and (sealed_monitor.clean_synthesis is None)
                            == (sealed_monitor.synthesis_ancestry is None)
                        )
                        or (
                            sealed_monitor.source_is_research
                            == (sealed_monitor.synthesis_ancestry is not None)
                            and sealed_monitor.clean_synthesis is None
                        )
                        or (
                            sealed_monitor.clean_stop is not None
                            and sealed_monitor.clean_synthesis is None
                        )
                        or sealed_monitor.exited_at is None
                    ):
                        raise ValueError("AGENT_PAPER_RECOVERY_SCOPE_INVALID")
                    await require_synthesis_execution_quiescent(session, now=now)
                with terminal_proof_read_scope(session), account_history_evidence_scope(session):
                    if (
                        sealed_monitor is not None
                        and (
                            (
                                sealed_monitor.source_is_research
                                and sealed_monitor.clean_stop is None
                            )
                            or sealed_monitor.clean_synthesis is not None
                        )
                        and sealed_monitor.exited_at is not None
                        and sealed_monitor.sealed_history is not None
                        and sealed_monitor.synthesis_ancestry is None
                        and synthesis is not None
                        and not research_only
                    ):
                        from nexus.paper.monitor_recovery_idle import (
                            _require_sealed_monitor_recovery_idle,
                        )

                        await _require_sealed_monitor_recovery_idle(
                            session,
                            account_id=account.id,
                            now=now,
                            synthesis_run_id=synthesis.run_id,
                            read_only=True,
                        )
                        monitor_only = False  # No additional unresolved terminal holds.
                    else:
                        history_options: _HistoryObservationOptions = {}
                        if (
                            sealed_monitor is not None
                            and sealed_monitor.exited_at is not None
                            and sealed_monitor.sealed_history is not None
                            and not research_only
                        ):
                            history_options["_monitor_stopped_manual_execution"] = True
                        if disposition_precheck:
                            history_options["_snapshot_observation"] = True
                        if synthesis is not None and research_only:
                            history_options["_required_disposed_hold"] = synthesis
                        if synthesis is not None and not research_only:
                            history_options["_monitor_synthesis_run"] = synthesis.run_id
                        monitor_only = bool(
                            await inspect_recovery_terminal_holds(
                                session,
                                account_id=account.id,
                                now=now,
                                read_only=True,
                                **history_options,
                            )
                        )
                    if sealed_monitor is not None:
                        seal = await read_aapl_monitor_seal(
                            session, account_id=account.id, now=now, read_only=True
                        )
                        if (
                            (
                                monitor_only
                                and (
                                    research_only
                                    or not sealed_monitor.allows_proven_natural_monitor_holds
                                )
                            )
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
        frames = traceback.extract_tb(error.__traceback__)
        print(
            json.dumps(
                {
                    "event": "agent_paper.recovery_check_rejected",
                    "stage": stage,
                    "safe_code": safe_code,
                    "checks": [
                        {
                            "module": Path(frame.filename).name,
                            "function": frame.name,
                            "line": frame.lineno,
                        }
                        for frame in frames[-8:]
                    ],
                }
            ),
            file=sys.stderr,
            flush=True,
        )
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
