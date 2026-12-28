"""Freeze normal Platform preparation in the existing native route transaction.

No new ledger, comparison identity, model request or implicit credential lookup.
Public terminal readers must not need a current Key or unexpired price record.
"""

from dataclasses import asdict
from datetime import datetime, timedelta
from decimal import Decimal
from time import monotonic
from typing import Any
from uuid import UUID

from pydantic import TypeAdapter
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.codex_staged import StructuredStagedCodexCommittee
from nexus.agents.codex_versions import (
    BOUNDED_RESEARCH_HANDLER_TIMEOUT_SECONDS,
    BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
)
from nexus.agents.committee import PromptAsset
from nexus.agents.database_tools import database_tools_with_evidence
from nexus.agents.execution_authority import load_frozen_prompts
from nexus.agents.models import ResearchRequest
from nexus.agents.platform_pricing import ASTRA_MODEL, NATIVE_MODELS, sol_price_record
from nexus.agents.platform_profile import sol_business_model_matches, sol_business_units_version
from nexus.agents.platform_usage import platform_reservation_usd
from nexus.agents.platform_wire import (
    PlatformAllocation,
    freeze_native_platform_allocation,
    platform_wire_profile,
)
from nexus.agents.synthesis import domain_evidence
from nexus.ops.platform_credentials import (
    PlatformCredential,
    _validate_credential,
    credential_fingerprint,
)
from nexus.paper.single_sol_owner import OFF_SESSION_ACTOR, OFF_SESSION_VERSION, research_identity
from nexus.persistence.models.agents import AgentModelConfigRecord, AgentResearchRunRecord
from nexus.persistence.models.runtime import Job
from nexus.settings import AgentRuntimeMode, EngineSettings

_ALLOCATION = TypeAdapter(PlatformAllocation)


def credential_for_preparation(settings: EngineSettings) -> PlatformCredential:
    """Use the normal caller's resolved project Key, with no ambient scope headers."""
    if (
        settings.agent_runtime_mode is not AgentRuntimeMode.RESPONSES
        or settings.openai_api_key is None
    ):
        raise ValueError("PLATFORM_CREDENTIAL_REQUIRED")
    credential = PlatformCredential(
        settings.openai_api_key,
        credential_fingerprint(settings.openai_api_key.get_secret_value()),
        None,
        None,
        key_scope_only=True,
    )
    _validate_credential(credential)
    return credential


def native_runtime_matches(settings: EngineSettings) -> bool:
    """Static supported request configuration; not a model/price or dispatch grant."""
    if (
        settings.agent_runtime_mode is not AgentRuntimeMode.RESPONSES
        or settings.openai_extraction_model != settings.openai_reasoning_model
        or settings.openai_reasoning_model not in NATIVE_MODELS
    ):
        return False
    try:
        credential_for_preparation(settings)
    except ValueError:
        return False
    return True


async def native_increment_model_allowed(
    session: AsyncSession, *, parent: AgentResearchRunRecord, model_config_id: UUID | None
) -> bool:
    """New increments may use renewed Sol or an explicit complete SDK rollback.

    The parent remains exact evidence, with its original model/hash/price. This
    does not change any existing child or grant retry/fallback after dispatch.
    """
    if parent.model_config_id == model_config_id:
        return True
    from nexus.agents.codex_formal_stage import formal_preparation_model_matches

    old = await session.get(AgentModelConfigRecord, parent.model_config_id)
    new = (
        None
        if model_config_id is None
        else await session.get(AgentModelConfigRecord, model_config_id)
    )
    if (
        old is None
        or new is None
        or old.config_hash != parent.model_hash
        or old.version != parent.pricing_version
        or not formal_preparation_model_matches(old)
        or not formal_preparation_model_matches(new)
    ):
        return False
    return sol_business_model_matches(new) or (
        sol_business_model_matches(old) and new.version == BOUNDED_STAGE_BUDGET_CONFIG_VERSION
    )


def uses_frozen_reserve(actor_id: str, model: AgentModelConfigRecord) -> bool:
    return actor_id == OFF_SESSION_ACTOR or (
        actor_id == research_identity(3)[0]
        and model.model_id == ASTRA_MODEL
        and model.platform_profile is not None
    )


async def freeze_native_route_binding(
    session: AsyncSession,
    *,
    run: AgentResearchRunRecord,
    model: AgentModelConfigRecord,
    credential: PlatformCredential | None,
    frozen_allocation: PlatformAllocation | None = None,
) -> dict[str, Any]:
    """Called after native owner/Job qualification, before original prepare commits."""
    if credential is None:
        raise ValueError("PLATFORM_CREDENTIAL_REQUIRED")
    _validate_credential(credential)
    if (
        not sol_business_model_matches(model)
        or model.id != run.model_config_id
        or run.model_hash != model.config_hash
        or run.pricing_version != model.version
        or (frozen_allocation is not None) != uses_frozen_reserve(run.actor_id, model)
    ):
        raise ValueError("PLATFORM_NATIVE_MODEL_BINDING_INVALID")
    assert model.platform_profile is not None
    price = sol_price_record(model.platform_profile["price_record"])
    now = await session.scalar(text("SELECT clock_timestamp()"))
    if not isinstance(now, datetime):
        raise ValueError("PLATFORM_PRICE_WINDOW_INVALID")
    from nexus.agents.sol_price_authority import require_sol_paid_price

    await require_sol_paid_price(
        session,
        model_id=model.id,
        now=now,
        owner_created_at=run.created_at,
    )
    if frozen_allocation is None:
        if run.reserved_cost_usd != model.worst_case_cost_usd:
            raise ValueError("PLATFORM_NATIVE_MODEL_BINDING_INVALID")
        allocation = await native_run_allocation(session, run=run, model=model)
    else:
        allocation = frozen_allocation
        if run.reserved_cost_usd != native_reservation_usd(model, allocation):
            raise ValueError("PLATFORM_NATIVE_MODEL_BINDING_INVALID")
    return dict(
        version=1 if frozen_allocation is None else 2,
        transport="platform_responses",
        model_config_id=str(model.id),
        model_hash=model.config_hash,
        price_version=price.version,
        price_record_hash=price.content_hash,
        credential_binding_hash=credential.binding_hash,
        allocation=asdict(allocation),
        allocation_hash=allocation.allocation_hash,
    )


def native_reservation_usd(
    model: AgentModelConfigRecord, allocation: PlatformAllocation
) -> Decimal:
    if model.platform_profile is None:
        raise ValueError("PLATFORM_NATIVE_MODEL_BINDING_INVALID")
    return platform_reservation_usd(
        allocation.stage_input_upper_bounds,
        allocation.output_limit,
        price_record=model.platform_profile["price_record"],
    )


async def native_run_allocation(
    session: AsyncSession, *, run: AgentResearchRunRecord, model: AgentModelConfigRecord
) -> PlatformAllocation:
    compiler, request, refs, inputs = await native_prepared_material(session, run=run, model=model)
    assert model.platform_profile is not None
    price = sol_price_record(model.platform_profile["price_record"])
    return freeze_native_platform_allocation(
        compiler,
        request=request,
        evidence_refs=refs,
        inputs=inputs,
        profile=platform_wire_profile(price.version, price_record=price),
        price_record=price,
        units_version=sol_business_units_version(model),
    )


async def native_prepared_material(
    session: AsyncSession, *, run: AgentResearchRunRecord, model: AgentModelConfigRecord
) -> tuple[Any, Any, Any, Any]:
    """Build the normal committee's original frozen material, without a model call."""
    if (
        not sol_business_model_matches(model)
        or model.config_hash != run.model_hash
        or model.version != run.pricing_version
    ):
        raise ValueError("PLATFORM_NATIVE_MODEL_BINDING_INVALID")
    assert model.platform_profile is not None
    prompts = await load_frozen_prompts(session, run)
    tools, evidence = await database_tools_with_evidence(session, run, allow_fixture_evidence=False)
    if prompts is None or not evidence:
        raise ValueError("PLATFORM_NATIVE_INPUT_REQUIRED")
    compiler = StructuredStagedCodexCommittee(
        prompts={
            role: PromptAsset(
                role=role, version=p.version, content=p.content, content_hash=p.content_hash
            )
            for role, p in prompts.items()
        },
        tools=tools,
        deadline=monotonic() + BOUNDED_RESEARCH_HANDLER_TIMEOUT_SECONDS,
        aggregate_input_tokens=96000,
        max_wire_bytes=100479,
        inline_citations=True,
        paper_stage_scope=True,
        stage_time_budget=True,
        stage_budget_version=BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
    )
    request = ResearchRequest(
        instrument_id=run.instrument_id,
        data_snapshot_id=run.data_snapshot_id,
        decision_time=run.decision_time,
    )
    return (
        compiler,
        request,
        tuple(domain_evidence(e) for e in evidence),
        await compiler._inputs(request),
    )


async def read_native_allocation(
    session: AsyncSession, *, run: AgentResearchRunRecord
) -> tuple[dict[str, Any], PlatformAllocation]:
    """Historical read: validate the original route, not today's credentials or prices."""
    row = (
        (
            await session.execute(
                text(
                    "SELECT platform_binding,public.nexus_sol_native_route_valid(r) AS valid "
                    "FROM research_stage_route r WHERE run_id=:run"
                ),
                {"run": run.id},
            )
        )
        .mappings()
        .one_or_none()
    )
    if row is None or row["valid"] is not True or row["platform_binding"] is None:
        raise ValueError("PLATFORM_NATIVE_ROUTE_INVALID")
    binding = dict(row["platform_binding"])
    allocation = _ALLOCATION.validate_python(binding["allocation"])
    if allocation.allocation_hash != binding["allocation_hash"]:
        raise ValueError("PLATFORM_NATIVE_ROUTE_INVALID")
    return binding, allocation


async def _material_and_allocation(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    model: AgentModelConfigRecord,
    allocation: PlatformAllocation,
    price: object,
) -> tuple[PlatformAllocation, tuple[Any, Any, Any, Any]]:
    material = await native_prepared_material(session, run=run, model=model)
    compiler, request, refs, inputs = material
    fresh = freeze_native_platform_allocation(
        compiler,
        request=request,
        evidence_refs=refs,
        inputs=inputs,
        profile=allocation.profile,
        price_record=price,
        units_version=allocation.units_version,
    )
    return fresh, material


async def prepare_claimed_material(
    session: AsyncSession, run_id: UUID
) -> tuple[UUID, UUID, tuple[PlatformAllocation, tuple[Any, Any, Any, Any]]] | None:
    """Only local inputs. The locked pool still validates the live route and price."""
    from nexus.agents.tools import ToolInputError
    from nexus.paper.manual_request import account_history_evidence_scope

    run = await session.get(AgentResearchRunRecord, run_id)
    if run is None or run.status != "prepared":
        raise ValueError("PLATFORM_NATIVE_POOL_NOT_READY")
    model = await session.get(AgentModelConfigRecord, run.model_config_id)
    if model is None or model.platform_profile is None:
        raise ValueError("PLATFORM_NATIVE_MODEL_BINDING_INVALID")
    _, allocation = await read_native_allocation(session, run=run)
    price = sol_price_record(model.platform_profile["price_record"])
    with account_history_evidence_scope(session, registration_limit=512):
        try:
            result = await _material_and_allocation(session, run, model, allocation, price)
        except ToolInputError:
            from nexus.agents.research_dispatch import stop_current_dispatch

            # Stop siblings before the read session closes. The claimed handler
            # still proves and settles an unsent run under its original locks.
            stop_current_dispatch()
            return None
    if result[0] != allocation:
        raise ValueError("PLATFORM_NATIVE_INPUT_CHANGED")
    return run.id, model.id, result


async def prepare_native_pool(
    session: AsyncSession,
    settings: EngineSettings,
    run: AgentResearchRunRecord,
    *,
    deadline: float,
    preclaim_job: Job | None = None,
) -> StructuredStagedCodexCommittee:
    """Revalidate the original owner pool before claim; never create replacement work."""
    import asyncio

    from nexus.agents.platform_wire import native_platform_input_hash
    from nexus.agents.research_stages.routes import selected_route
    from nexus.paper.manual_request import account_history_evidence_scope

    prepared = session.info.pop("claimed_native_material", None)
    credential = credential_for_preparation(settings)
    async with asyncio.timeout_at(deadline):
        owner = (
            await session.execute(
                text("SELECT scope_id FROM research_stage_route WHERE run_id=:run"), {"run": run.id}
            )
        ).scalar_one()
        # Join the same short-transaction order as authorization and cleanup.
        # Waiting consumes the original allowance; no account lock is held yet.
        locked = await session.scalar(
            text(
                "SELECT id FROM research_stage_scope WHERE id=:scope AND NOT stopped"
                " FOR NO KEY UPDATE"
            )
            if prepared is not None
            else text(
                "SELECT id FROM research_stage_scope WHERE id=:scope AND NOT stopped FOR UPDATE"
            ),
            {"scope": owner},
        )
        if locked != owner:
            raise ValueError("PLATFORM_NATIVE_ROUTE_INVALID")
        if preclaim_job is not None:
            from nexus.agents.codex_formal_stage import formal_stage_job_qualified

            if preclaim_job.payload.get("run_id") != str(
                run.id
            ) or not await formal_stage_job_qualified(session, preclaim_job):
                raise ValueError("CODEX_FORMAL_AUTHORITY_INVALID")
    members = (
        await session.execute(
            text(
                "SELECT run_id,job_id FROM research_stage_route "
                "WHERE scope_id=:scope ORDER BY run_id"
            ),
            {"scope": owner},
        )
    ).all()
    root = await selected_route(
        session, next(job_id for run_id, job_id in members if run_id == run.id)
    )
    if root is None:
        raise ValueError("PLATFORM_NATIVE_ROUTE_INVALID")
    parallel = False
    running_peers: set[UUID] = set()
    request_record = None
    if root["kind"] == "independent":
        from nexus.agents.research_dispatch import require_dispatch_pool, uses_dispatch
        from nexus.paper.research_request import read_research_manifest
        from nexus.persistence.models.manual_paper import ManualPaperRequest

        request_record = await session.get(ManualPaperRequest, owner)
        if request_record is None:
            raise ValueError("PLATFORM_NATIVE_POOL_NOT_READY")
        parallel = uses_dispatch(request_record.research_profile)
        if not parallel:
            manifest = await read_research_manifest(session, request_record)
            if manifest is None:
                raise ValueError("PLATFORM_NATIVE_POOL_NOT_READY")
        else:
            manifest, running_peers = await require_dispatch_pool(session, request_record, run.id)
        expected_ids = {m.run_id for m in manifest.members}
    elif root["kind"] == "formal":
        from nexus.agents.research_dispatch import (
            current_dispatch,
            formal_dispatch_by_count,
            require_dispatch_members,
        )
        from nexus.paper.agent_cycle import _events, _fact_uuids
        from nexus.persistence.models.paper import AgentPaperCycleRecord

        events = await _events(session, owner)
        run_ids = _fact_uuids(events, "research_run_ids")
        expected_ids = set(run_ids)
        dispatch = current_dispatch(run.id)
        if dispatch is not None:
            cycle = await session.get(AgentPaperCycleRecord, owner)
            frozen = dispatch.manifest
            if (
                not dispatch.formal
                or not dispatch.by_manifest
                or len(events) < 2
                or events[1].result_code != "RESEARCH_JOBS_PREPARED"
                or events[1].fact_ids.get("research_run_ids") != [str(r) for r in run_ids]
                or dispatch.formal_by_count != formal_dispatch_by_count(events[1].fact_ids)
                or dispatch.request_id != owner
                or frozen.manifest_id != owner
                or cycle is None
                or not cycle.execution_locked
                or cycle.candidate_hash != frozen.manifest_hash
                or cycle.decision_time != frozen.research_as_of
                or tuple(m.run_id for m in frozen.members) != run_ids
                or {(m.run_id, m.job_id) for m in frozen.members} != set(members)
            ):
                raise ValueError("PLATFORM_NATIVE_POOL_NOT_READY")
            running_peers = await require_dispatch_members(session, dispatch, run.id)
            parallel = True
    elif root["kind"] == "increment":
        expected_ids = {run.id}
    else:
        raise ValueError("PLATFORM_NATIVE_ROUTE_INVALID")
    if not expected_ids or expected_ids != {rid for rid, _ in members}:
        raise ValueError("PLATFORM_NATIVE_POOL_NOT_READY")
    selected = None
    bound_pool = []
    selected_material = None
    async with asyncio.timeout_at(deadline):
        # Preclaim and claimed preparation each get fresh evidence. Recheck
        # every member, price, allocation and input hash inside the original deadline.
        with account_history_evidence_scope(session, registration_limit=512):
            for run_id, job_id in members:
                if monotonic() >= deadline:
                    raise ValueError("CODEX_CAPACITY_PRECLAIM_TIMEOUT")
                route = root if run_id == run.id else await selected_route(session, job_id)
                member = await session.get(AgentResearchRunRecord, run_id)
                if route is None or member is None or route.get("platform_binding") is None:
                    raise ValueError("PLATFORM_NATIVE_ROUTE_INVALID")
                model = await session.get(AgentModelConfigRecord, member.model_config_id)
                if (
                    model is None
                    or not sol_business_model_matches(model)
                    or model.model_id != settings.openai_reasoning_model
                    or model.model_id != settings.openai_extraction_model
                    or model.id != settings.agent_paper_formal_model_config_id
                    or member.model_config_id != run.model_config_id
                    or member.model_hash != run.model_hash
                    or member.pricing_version != run.pricing_version
                ):
                    raise ValueError("PLATFORM_NATIVE_MODEL_BINDING_INVALID")
                if member.status not in (
                    {"prepared", "running", "completed"} if parallel else {"prepared", "completed"}
                ):
                    raise ValueError("PLATFORM_NATIVE_POOL_NOT_READY")
                bound_pool.append(
                    dict(
                        run_id=str(run_id),
                        allocation_hash=route["platform_binding"]["allocation_hash"],
                    )
                )
                binding, allocation = await read_native_allocation(session, run=member)
                if member.status == "completed":
                    continue
                if credential.binding_hash != binding["credential_binding_hash"]:
                    raise ValueError("PLATFORM_HTTP_CREDENTIAL_CHANGED")
                assert model.platform_profile is not None
                price = sol_price_record(model.platform_profile["price_record"])
                at = await session.scalar(text("SELECT clock_timestamp()"))
                from nexus.agents.sol_price_authority import require_sol_paid_price

                await require_sol_paid_price(
                    session,
                    model_id=model.id,
                    now=at,
                    owner_created_at=member.created_at,
                )
                # Running peers have their own checked claims and compile their own inputs.
                if run_id in running_peers:
                    continue
                if run_id == run.id and prepared is not None:
                    source_id, model_id, result = prepared
                    if source_id != run_id or model_id != model.id or not parallel:
                        raise ValueError("PLATFORM_NATIVE_INPUT_CHANGED")
                    fresh, material = result
                else:
                    fresh, material = await _material_and_allocation(
                        session, member, model, allocation, price
                    )
                compiler, request, refs, inputs = material
                if (
                    fresh != allocation
                    or native_platform_input_hash(
                        compiler, request=request, evidence_refs=refs, inputs=inputs
                    )
                    != allocation.input_hash
                ):
                    raise ValueError("PLATFORM_NATIVE_INPUT_CHANGED")
                if run_id == run.id:
                    selected_material = (request, refs, inputs)
                    selected = StructuredStagedCodexCommittee(
                        prompts=compiler._prompts,
                        tools=compiler._tools,
                        deadline=deadline,
                        aggregate_input_tokens=sum(allocation.stage_input_upper_bounds),
                        max_wire_bytes=max(allocation.stage_input_upper_bounds) - 8192,
                        inline_citations=True,
                        paper_stage_scope=True,
                        stage_time_budget=True,
                        stage_budget_version=BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
                        platform_allocation=allocation,
                        platform_price_record=price,
                    )
        if selected is None or selected_material is None or monotonic() >= deadline:
            raise ValueError("PLATFORM_NATIVE_PREPARATION_REQUIRED")
        from nexus.agents.codex_sdk import codex_request_hash
        from nexus.agents.platform_wire import _hash

        request, refs, inputs = selected_material
        selected._capacity_pool_manifest = _hash(dict(scope_id=str(owner), members=bound_pool))
        selected._capacity_pool_request = request
        selected._capacity_pool_evidence = refs
        selected._capacity_research_hash = codex_request_hash(
            *selected.build_stage_request(
                stage="research",
                request=request,
                evidence_refs=refs,
                frozen_inputs=inputs,
                previous=[],
            )
        )
        if request_record is not None and request_record.contract_version in {
            4,
            5,
            6,
            OFF_SESSION_VERSION,
        }:
            from nexus.monitoring.host import INCREMENT_ACTION_HEADROOM_SECONDS
            from nexus.paper.research_request import database_now
            from nexus.paper.single_sol_research import recheck_single_sol

            # Still inside the caller's bounded preclaim transaction; no HTTP or new right yet.
            await recheck_single_sol(
                session,
                settings,
                request_record,
                run_id=run.id,
                cleanup_deadline=await database_now(session)
                + timedelta(seconds=INCREMENT_ACTION_HEADROOM_SECONDS),
            )
        # Material is supplied only by the whole-manifest worker after its
        # final account check and confirmed claim commit. The pool and each
        # lease above are still read afresh. Other entry points check here.
        if request_record is not None and request_record.contract_version == 3 and prepared is None:
            from nexus.monitoring.host import INCREMENT_ACTION_HEADROOM_SECONDS
            from nexus.paper.independent_history_scope import recheck
            from nexus.paper.research_request import database_now

            checked = await database_now(session)
            await recheck(
                session,
                request_record,
                now=checked,
                run_id=run.id,
                cleanup_deadline=checked + timedelta(seconds=INCREMENT_ACTION_HEADROOM_SECONDS),
            )
        return selected


def native_http_client() -> Any:
    import httpx

    return httpx.AsyncClient(timeout=None, follow_redirects=False, auth=None, trust_env=True)


async def native_platform_semantics(
    session: AsyncSession, run: AgentResearchRunRecord, model: AgentModelConfigRecord
) -> bool:
    """Select original staged audit/synthesis semantics only for a native Sol owner."""
    from nexus.agents.research_stages.routes import selected_run_route

    if not sol_business_model_matches(model):
        return False
    route = await selected_run_route(session, run.id)
    if (
        run.model_hash != model.config_hash
        or run.pricing_version != model.version
        or route is None
        or route.get("platform_binding") is None
        or route["kind"] == "comparison"
    ):
        raise ValueError("PLATFORM_NATIVE_SYNTHESIS_AUTHORITY_INVALID")
    await read_native_allocation(session, run=run)
    return True
