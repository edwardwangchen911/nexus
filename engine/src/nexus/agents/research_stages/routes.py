"""Immutable preparation-time version selection for new research identities only."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import Boolean, String, Uuid, select, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from nexus.agents.codex_formal_stage import formal_stage_job_qualified
from nexus.agents.execution_authority import load_frozen_evidence
from nexus.agents.paper_context import (
    FrozenAgentPaperContextStatus,
    _validate_frozen_paper_binding,
    read_agent_paper_research_context,
)
from nexus.agents.research_stages.catalog import uses_current_stage_schema
from nexus.agents.research_stages.protocol import (
    ProtocolRejected,
    ensure_schema,
    required,
    research_run_id,
)
from nexus.monitoring.independent_storage import read_independent_context
from nexus.paper.research_request import read_research_manifest
from nexus.paper.single_sol_owner import OFF_SESSION_ACTOR, OFF_SESSION_VERSION
from nexus.persistence.models.agents import AgentModelConfigRecord, AgentResearchRunRecord
from nexus.persistence.models.manual_paper import ManualPaperRequest
from nexus.persistence.models.monitoring import MonitorIncrement
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import Job

if TYPE_CHECKING:
    from nexus.agents.platform_wire import PlatformAllocation

VERSION = "research-stages-v1"
_CURRENT_COLUMNS = """
    SELECT r.run_id, r.job_id, r.scope_id, r.kind, r.version, r.platform_binding,
           CASE WHEN r.platform_binding IS NULL OR r.platform_binding = 'null'::jsonb
                THEN true ELSE public.nexus_sol_native_route_valid(r) END AS binding_valid
    FROM public.research_stage_route r WHERE """
_CURRENT_BY_JOB = _CURRENT_COLUMNS + "r.job_id = :job"
_CURRENT_ROUTE = text(_CURRENT_BY_JOB)
_PENDING_ROUTE = text(
    "SELECT route.*, EXISTS (SELECT 1 FROM public.research_stage_member m "
    "WHERE m.run_id = route.run_id) AS member_present "
    f"FROM ({_CURRENT_BY_JOB}) AS route"
)
_CURRENT_BY_RUN = text(_CURRENT_COLUMNS + "r.run_id = :run")
_LEGACY_ROUTE = text("""
    SELECT run_id,job_id,scope_id,kind,version,
           to_jsonb(r)->'platform_binding' AS platform_binding
    FROM research_stage_route r WHERE job_id=:job
""")
_SINGLE_RESEARCH_VERSION = {
    "local-single-sol-research-v1": 4,
    "local-budgeted-single-sol-v1": 5,
    OFF_SESSION_ACTOR: OFF_SESSION_VERSION,
}


async def stage_send_account(session: AsyncSession, run_id: UUID) -> UUID | None:
    """Resolve the immutable stage route to its persisted owner, independent of settings."""
    from nexus.paper.host_probe_state import INVALID, HostSendBlocked

    rows = (
        await session.execute(
            text("""
        SELECT r.kind, coalesce(c.account_id, p.account_id, i.account_id) AS account_id,
               r.job_id, r.scope_id
        FROM research_stage_route r
        LEFT JOIN agent_paper_cycles c ON r.kind='formal' AND r.scope_id=c.id
        LEFT JOIN manual_paper_requests p ON r.kind='independent' AND r.scope_id=p.id
        LEFT JOIN research_monitor_increments i ON r.kind='increment' AND r.scope_id=i.id
        WHERE r.run_id=:run
        """),
            {"run": run_id},
        )
    ).all()
    if len(rows) != 1:
        raise HostSendBlocked(INVALID)
    kind, account_id, job_id, scope_id = rows[0]
    if kind == "comparison" and account_id is None:
        from nexus.agents.comparison_routes import comparison_owner

        run = await session.get(AgentResearchRunRecord, run_id)
        job = await session.get(Job, job_id)
        try:
            if (
                run is not None
                and job is not None
                and (await comparison_owner(session, run, job) == scope_id)
            ):
                return None
        except ValueError as error:
            raise HostSendBlocked(INVALID) from error
        raise HostSendBlocked(INVALID)
    if kind not in {"formal", "independent", "increment"} or not isinstance(account_id, UUID):
        raise HostSendBlocked(INVALID)
    return account_id


async def owner(session: AsyncSession, run: AgentResearchRunRecord, job: Job) -> tuple[UUID, str]:
    return await _resolve_owner(session, run, job, increment_absent=False)


async def _resolve_owner(
    session: AsyncSession, run: AgentResearchRunRecord, job: Job, *, increment_absent: bool
) -> tuple[UUID, str]:
    from nexus.agents.comparison_routes import comparison_owner

    comparison = await comparison_owner(session, run, job)
    if comparison is not None:
        return comparison, "comparison"
    increment = (
        None
        if increment_absent
        else await session.scalar(
            select(MonitorIncrement).where(
                MonitorIncrement.run_id == run.id, MonitorIncrement.job_id == job.id
            )
        )
    )
    if increment is not None:
        from nexus.monitoring.admission import require_increment_binding

        await require_increment_binding(session, run)
        return increment.id, "increment"
    if run.actor_id in _SINGLE_RESEARCH_VERSION:
        from nexus.persistence.models.manual_paper import (
            ResearchRequestManifest,
            ResearchRequestMember,
        )

        request = required(
            await session.scalar(
                select(ManualPaperRequest)
                .join(
                    ResearchRequestManifest,
                    ResearchRequestManifest.request_id == ManualPaperRequest.id,
                )
                .join(
                    ResearchRequestMember,
                    ResearchRequestMember.manifest_id == ResearchRequestManifest.id,
                )
                .where(
                    ManualPaperRequest.contract_version == _SINGLE_RESEARCH_VERSION[run.actor_id],
                    ResearchRequestMember.run_id == run.id,
                    ResearchRequestMember.job_id == job.id,
                )
            )
        )
        manifest = await read_research_manifest(session, request)
        if manifest is None or len(manifest.members) != 1 or manifest.members[0].run_id != run.id:
            raise ProtocolRejected("ROOT_MANIFEST_BINDING_INVALID")
        return request.id, "independent"
    independent = await read_independent_context(
        session,
        snapshot_id=run.data_snapshot_id,
        instrument_id=run.instrument_id,
        as_of=run.decision_time,
    )
    if independent is not None:
        request = required(await session.get(ManualPaperRequest, independent[0].request_id))
        manifest = await read_research_manifest(session, request)
        if manifest is None or not any(
            m.run_id == run.id and m.job_id == job.id for m in manifest.members
        ):
            raise ProtocolRejected("ROOT_MANIFEST_BINDING_INVALID")
        return request.id, "independent"
    paper = await read_agent_paper_research_context(
        session,
        snapshot_id=run.data_snapshot_id,
        instrument_id=run.instrument_id,
        as_of=run.decision_time,
    )
    if paper is not None:
        cycle = await session.get(AgentPaperCycleRecord, paper[0].cycle_id)
        evidence = await load_frozen_evidence(session, run, allow_fixture_evidence=False)
        if (
            cycle is None
            or run.actor_id != "local-agent-paper-cycle"
            or await _validate_frozen_paper_binding(
                session, run=run, context=paper, evidence_records=tuple(evidence)
            )
            != FrozenAgentPaperContextStatus.VALID
        ):
            raise ProtocolRejected("ROOT_MANIFEST_BINDING_INVALID")
        return cycle.id, "formal"
    raise ProtocolRejected("RESEARCH_PROTOCOL_OWNER_UNAVAILABLE")


async def ensure_routes(session: AsyncSession) -> None:
    """Schema is migration-owned; no implicit upgrade or route registration."""
    await ensure_schema(session)


async def register_prepared_runs(
    session: AsyncSession,
    run_ids: Sequence[UUID],
    *,
    platform_credential: Any = None,
    frozen_allocation: PlatformAllocation | None = None,
    _new_only: bool = False,
) -> None:
    """Called inside the original preparation transaction, before Jobs become visible."""
    await ensure_routes(session)
    if frozen_allocation is not None and len(run_ids) != 1:
        raise ProtocolRejected("PLATFORM_NATIVE_OWNER_REQUIRED")
    for run_id in run_ids:
        target = select(Job).where(Job.payload["run_id"].astext == str(run_id))
        if _new_only:
            # Do not take a new Job lock on historical or unselected work.
            job_id, born = (
                await session.execute(
                    target.with_only_columns(
                        Job.id,
                        text(
                            "EXISTS(SELECT 1 FROM research_stage_prepared_job WHERE "
                            "job_id=jobs.id AND pg_xact_status(xmin::text::xid8)='in progress')"
                        ),
                    )
                )
            ).one()
            if not born:
                if await selected_route(session, job_id) is None and frozen_allocation is not None:
                    raise ProtocolRejected("STAGED_PREPARATION_NOT_QUALIFIED")
                continue
            target = target.where(Job.id == job_id)
        run = required(await session.get(AgentResearchRunRecord, run_id))
        job = (await session.scalars(target.with_for_update())).one()
        existing = await selected_route(session, job.id)
        if existing is not None:
            # Exact immutable selection is read-only on replay, never a new send right.
            continue
        if (
            _new_only or job.job_type != "agent.research.comparison"
        ) and not await formal_stage_job_qualified(session, job):
            if _new_only and frozen_allocation is None:
                continue
            raise ProtocolRejected("STAGED_PREPARATION_NOT_QUALIFIED")
        scope, kind = await owner(session, run, job)
        if kind == "comparison":
            await session.execute(
                text(
                    "INSERT INTO research_stage_scope(id,comparison_id) "
                    "VALUES(:scope,:scope) ON CONFLICT(id) DO NOTHING"
                ),
                {"scope": scope},
            )
        else:
            await _register_business_scope(session, scope, kind)
        model = required(await session.get(AgentModelConfigRecord, run.model_config_id))
        if platform_credential is not None and model.platform_profile is None:
            raise ProtocolRejected("PLATFORM_RUNTIME_MODEL_MISMATCH")
        if model.platform_profile is not None:
            from nexus.agents.platform_native import freeze_native_route_binding

            if kind not in {"formal", "independent", "increment"} or (
                frozen_allocation is not None and kind != "independent"
            ):
                raise ProtocolRejected("PLATFORM_NATIVE_OWNER_REQUIRED")
            binding = await freeze_native_route_binding(
                session,
                run=run,
                model=model,
                credential=platform_credential,
                frozen_allocation=frozen_allocation,
            )
            await session.execute(
                text(
                    "INSERT INTO research_stage_route "
                    "(run_id,job_id,scope_id,kind,version,platform_binding) "
                    "VALUES(:run,:job,:scope,:kind,:version,CAST(:binding AS jsonb))"
                ),
                {
                    "run": run.id,
                    "job": job.id,
                    "scope": scope,
                    "kind": kind,
                    "version": VERSION,
                    "binding": json.dumps(binding),
                },
            )
            continue
        await session.execute(
            text("INSERT INTO research_stage_route VALUES(:run,:job,:scope,:kind,:version)"),
            {"run": run.id, "job": job.id, "scope": scope, "kind": kind, "version": VERSION},
        )


async def _register_business_scope(session: AsyncSession, scope: UUID, kind: str) -> None:
    await session.execute(
        text(
            "INSERT INTO research_stage_scope(id,cycle_id,increment_id,request_id) "
            "VALUES(:scope,:cycle,:inc,:request) ON CONFLICT(id) DO NOTHING"
        ),
        {
            "scope": scope,
            "cycle": scope if kind == "formal" else None,
            "inc": scope if kind == "increment" else None,
            "request": scope if kind == "independent" else None,
        },
    )


async def _selected_route_row(
    session: AsyncSession, job_id: UUID, *, with_member: bool = False
) -> Mapping[str, Any] | None:
    current = await uses_current_stage_schema(session)
    if (
        not current
        and await session.scalar(text("SELECT to_regclass('research_stage_route')")) is None
    ):
        return None
    statement = _CURRENT_ROUTE if current else _LEGACY_ROUTE
    if current and with_member:
        statement = _PENDING_ROUTE
    row = (await session.execute(statement, {"job": job_id})).mappings().one_or_none()
    if row is None:
        return None
    result = dict(row)
    if current:
        if result.pop("binding_valid") is not True:
            raise ProtocolRejected("PLATFORM_NATIVE_ROUTE_INVALID")
    elif row.get("platform_binding") is not None and not await session.scalar(
        text(
            "SELECT nexus_sol_native_route_valid(r) FROM research_stage_route r WHERE job_id=:job"
        ),
        {"job": job_id},
    ):
        raise ProtocolRejected("PLATFORM_NATIVE_ROUTE_INVALID")
    return result


def _route_keys(run: AgentResearchRunRecord, scope: UUID, kind: str) -> dict[str, UUID | str]:
    return {"run_id": run.id, "scope_id": scope, "kind": kind, "version": VERSION}


def _current_route_guard(
    run: AgentResearchRunRecord, job: Job, scope: UUID, kind: str
) -> ColumnElement[bool] | None:
    # Only canonical jobs can use this shortcut. Other payloads need the
    # ordinary route reader's rejection order and exact error classification.
    if job.payload != {"run_id": str(run.id)} or research_run_id(job) != run.id:
        return None
    # job_id is UNIQUE. Use the real native validator on every execution,
    # before a model or attempt is allowed to refresh the identity map.
    route = (
        _CURRENT_ROUTE.bindparams(job=job.id)
        .columns(
            run_id=Uuid(),
            job_id=Uuid(),
            scope_id=Uuid(),
            kind=String(),
            version=String(),
            binding_valid=Boolean(),
        )
        .subquery()
    )
    return (
        select(route.c.job_id)
        .where(
            route.c.binding_valid.is_(True),
            *(route.c[key] == value for key, value in _route_keys(run, scope, kind).items()),
        )
        .exists()
    )


def _bind_selected_route(
    row: Mapping[str, Any], run: AgentResearchRunRecord, job: Job, scope: UUID, kind: str
) -> Mapping[str, Any]:
    if row["job_id"] != job.id or research_run_id(job) != run.id:
        raise ProtocolRejected("STAGED_ROUTE_BINDING_INVALID")
    if any(row[key] != value for key, value in _route_keys(run, scope, kind).items()):
        raise ProtocolRejected("STAGED_ROUTE_BINDING_INVALID")
    result = dict(row)
    if result["platform_binding"] is None:
        # Preserve the original SDK and comparison route shape across 0113.
        del result["platform_binding"]
    return result


async def _selected_route_for_owner(
    session: AsyncSession, run: AgentResearchRunRecord, job: Job, scope: UUID, kind: str
) -> Mapping[str, Any] | None:
    """Reuse only this caller's just-validated owner; never retain a qualification."""
    row = await _selected_route_row(session, job.id)
    return None if row is None else _bind_selected_route(row, run, job, scope, kind)


async def selected_route(session: AsyncSession, job_id: UUID) -> Mapping[str, Any] | None:
    row = await _selected_route_row(session, job_id)
    if row is None:
        return None
    return await _validate_selected_route(session, row, job_id)


async def selected_run_route(session: AsyncSession, run_id: UUID) -> Mapping[str, Any] | None:
    """Resolve the unique job and perform the live native check in one statement."""
    if not await uses_current_stage_schema(session):
        job_id = await session.scalar(
            text("SELECT job_id FROM research_stage_route WHERE run_id=:run"), {"run": run_id}
        )
        return None if job_id is None else await selected_route(session, job_id)
    from nexus.paper.recovery_history_inputs import pinned_inputs_active

    if pinned_inputs_active(session):
        return await _admission_route(session, run_id)
    from nexus.agents.research_stages.proof_rows import display_owner

    if (reader := display_owner(session)) is not None:
        return await _display_route(session, run_id, reader)
    raw = (await session.execute(_CURRENT_BY_RUN, {"run": run_id})).mappings().one_or_none()
    if raw is None:
        return None
    row = dict(raw)
    if row.pop("binding_valid") is not True:
        raise ProtocolRejected("PLATFORM_NATIVE_ROUTE_INVALID")
    return await _validate_selected_route(session, row, row["job_id"])


# One READ COMMITTED statement per lookup. No cache of a missing row,
# allocation, ownership or route validity. SQLAlchemy keeps the same Job
# identity semantics as session.get. No other job is an acceptable owner.
_ADMISSION_ROUTE = _CURRENT_BY_RUN.columns(
    run_id=Uuid(),
    job_id=Uuid(),
    scope_id=Uuid(),
    kind=String(),
    version=String(),
    platform_binding=JSONB(),
    binding_valid=Boolean(),
).subquery()
_HAS_INCREMENT = (
    select(MonitorIncrement.run_id)
    .where(
        MonitorIncrement.run_id == _ADMISSION_ROUTE.c.run_id,
        MonitorIncrement.job_id == _ADMISSION_ROUTE.c.job_id,
    )
    .correlate(_ADMISSION_ROUTE)
    .exists()
)
# Include the increment existence check in each fresh route query. Unlike
# locking admission, keep the original session.get semantics for Job and run.
_DISPLAY_ROUTE = select(_ADMISSION_ROUTE, _HAS_INCREMENT)


async def _display_route(
    session: AsyncSession, run_id: UUID, reader: object
) -> Mapping[str, Any] | None:
    from nexus.agents.research_stages.proof_rows import display_owner

    found = (await session.execute(_DISPLAY_ROUTE, {"run": run_id})).one_or_none()
    if found is None:
        return None
    row = {c.key: found._mapping[c] for c in _ADMISSION_ROUTE.c}
    if row.pop("binding_valid") is not True:
        raise ProtocolRejected("PLATFORM_NATIVE_ROUTE_INVALID")
    job = required(await session.get(Job, row["job_id"]))
    actual = research_run_id(job)
    run = required(await session.get(AgentResearchRunRecord, actual))
    absent = actual == run_id and found[-1] is False and display_owner(session) is reader
    scope, kind = await _resolve_owner(session, run, job, increment_absent=absent)
    return _bind_selected_route(row, run, job, scope, kind)


_ADMISSION_JOB = (
    select(_ADMISSION_ROUTE, Job, _HAS_INCREMENT)
    .select_from(_ADMISSION_ROUTE)
    .outerjoin(Job, Job.id == _ADMISSION_ROUTE.c.job_id)
    .execution_options(populate_existing=True)
)


async def _admission_route(session: AsyncSession, run_id: UUID) -> Mapping[str, Any] | None:
    found = (await session.execute(_ADMISSION_JOB, {"run": run_id})).one_or_none()
    if found is None:
        return None
    row = {c.key: found._mapping[c] for c in _ADMISSION_ROUTE.c}
    if row.pop("binding_valid") is not True:
        raise ProtocolRejected("PLATFORM_NATIVE_ROUTE_INVALID")
    job = required(found[-2])
    actual = research_run_id(job)
    run = required(await session.get(AgentResearchRunRecord, actual))
    scope, kind = await _resolve_owner(
        session, run, job, increment_absent=actual == run_id and found[-1] is False
    )
    return _bind_selected_route(row, run, job, scope, kind)


async def _validate_selected_route(
    session: AsyncSession, row: Mapping[str, Any], job_id: UUID
) -> Mapping[str, Any]:
    job = required(await session.get(Job, job_id))
    run = required(await session.get(AgentResearchRunRecord, research_run_id(job)))
    scope, kind = await owner(session, run, job)
    return _bind_selected_route(row, run, job, scope, kind)


async def register_new_prepared_runs(
    session: AsyncSession,
    run_ids: Sequence[UUID],
    *,
    platform_credential: Any = None,
    frozen_allocation: PlatformAllocation | None = None,
) -> None:
    if frozen_allocation is not None and (len(run_ids) != 1 or platform_credential is None):
        raise ProtocolRejected("PLATFORM_NATIVE_OWNER_REQUIRED")
    await register_prepared_runs(
        session,
        run_ids,
        platform_credential=platform_credential,
        frozen_allocation=frozen_allocation,
        _new_only=True,
    )
