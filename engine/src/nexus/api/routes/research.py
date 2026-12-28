"""Authenticated internal routes for append-only, read-only Agent research state."""

import hashlib
import json
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack
from datetime import datetime
from re import fullmatch
from typing import Annotated, Literal, cast
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.responses import JSONResponse
from nexus.agents.budget import BudgetExhausted
from nexus.agents.codex_versions import (
    CANDIDATE_BUDGET_CONFIG_VERSION,
    FORMAL_STAGE_CAPACITY_CONFIG_VERSION,
    ISOLATED_CAPACITY_CONFIG_VERSIONS,
    PORTFOLIO_DECISION_CONFIG_VERSION,
    SDK_CONFIG_VERSIONS,
    STAGED_CONFIG_VERSIONS,
)
from nexus.agents.committee import (
    StageInputIdentity,
)
from nexus.agents.concentration import condition_evaluations_match
from nexus.agents.execution_authority import load_frozen_evidence
from nexus.agents.models import ResearchRequest
from nexus.agents.observation_readback import ObservationReadback, readable_semantics
from nexus.agents.paper_context import (
    AgentPaperResearchContext,
    read_frozen_daily_monitoring_context,
)
from nexus.agents.persistence import (
    admit_research_run,
    load_complete_prompt_authority,
    select_authoritative_snapshot,
)
from nexus.agents.portfolio_context import PortfolioResearchContext, read_portfolio_context
from nexus.api.auth import VerifiedServiceActor
from nexus.api.dependencies import (
    get_session_factory,
    get_settings,
    require_service_actor,
    transactional_session,
)
from nexus.api.durable_sec import (
    read_bound_daily_sec_reviews,
    read_daily_sec_reviews,
    read_durable_sec_view,
)
from nexus.api.errors import ErrorCode, NexusError
from nexus.api.monitoring_applicability import read_applicability
from nexus.api.price_check_windows import read_run_price_windows
from nexus.api.research_disclosure_monitoring import (
    explain_disclosure_gap,
    read_disclosure_monitoring_view,
)
from nexus.api.research_inputs import read_research_inputs
from nexus.api.research_monitoring import explain_price_gap, read_monitoring_view
from nexus.api.research_stages import read_stage_trace, read_stage_trace_with_outputs
from nexus.api.saved_sec_bucket import read_saved_sec_bucket
from nexus.api.schemas.agents import (
    AgentRunStatus,
    DailyMonitoringPartitionView,
    DailySecInputGap,
    DailySecInputIssue,
    ResearchAdmissionEnvelope,
    ResearchAdmissionResponse,
    ResearchRunCreateRequest,
    ResearchRunEnvelope,
    ResearchRunResponse,
    utc_now,
)
from nexus.api.schemas.durable_sec import SavedSecBucketEnvelope
from nexus.api.schemas.integrations import NexusErrorEnvelope, SuccessMetaResponse
from nexus.domain.decimal import decimal_to_string
from nexus.domain.evidence import EvidenceRef
from nexus.domain.time import require_utc
from nexus.market.current_identity import identity_parse_scope
from nexus.monitoring.source_qualification import verified_qualified_source_scope
from nexus.persistence.models.agents import (
    AgentModelConfigRecord,
    AgentResearchOutputEvidenceRecord,
    AgentResearchOutputRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.market import Instrument
from nexus.reconciliation.persistence_errors import IdempotencyConflict
from nexus.research.artifact_read_scope import artifact_read_scope
from nexus.research.identity_sources import identity_source_parse_scope
from nexus.settings import AgentRuntimeMode, EngineSettings
from nexus.strategy.intents import ResearchIntent
from nexus.workbench.evidence_read_scope import evidence_read_scope
from pydantic import ValidationError
from sqlalchemy import desc, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

router = APIRouter()

# Billing display follows the stored exact SDK version, independently of admission.
_SUBSCRIPTION_RESEARCH_VERSIONS = (
    SDK_CONFIG_VERSIONS
    | ISOLATED_CAPACITY_CONFIG_VERSIONS
    | {
        CANDIDATE_BUDGET_CONFIG_VERSION,
        FORMAL_STAGE_CAPACITY_CONFIG_VERSION,
    }
)


@router.get(
    "/internal/v1/instruments/{instrument_id}/research-admission",
    response_model=ResearchAdmissionEnvelope,
    operation_id="getResearchAdmission",
    responses={401: {"model": NexusErrorEnvelope}, 422: {"model": NexusErrorEnvelope}},
)
async def get_research_admission(
    request: Request,
    instrument_id: UUID,
    as_of: Annotated[datetime, Query()],
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
) -> ResearchAdmissionEnvelope:
    """Select the frozen first-run body exclusively from point-in-time database authority."""
    try:
        bounded_as_of = require_utc(as_of)
    except ValueError as error:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR, "as_of must be canonical UTC.", status_code=422
        ) from error
    clock = getattr(request.app.state, "utc_clock", None)
    now = utc_now() if clock is None else require_utc(clock())
    reason: (
        Literal[
            "instrument_not_found",
            "decision_time_in_future",
            "data_snapshot_unavailable",
            "prompt_authority_unavailable",
            "model_pricing_unavailable",
        ]
        | None
    ) = None
    snapshot = None
    if bounded_as_of > now:
        reason = "decision_time_in_future"
    elif await session.get(Instrument, instrument_id) is None:
        reason = "instrument_not_found"
    else:
        snapshot = await select_authoritative_snapshot(
            session, instrument_id=instrument_id, as_of=bounded_as_of
        )
        if snapshot is None:
            reason = "data_snapshot_unavailable"
        elif await load_complete_prompt_authority(session) is None:
            reason = "prompt_authority_unavailable"
        elif not await session.scalar(
            select(AgentModelConfigRecord.id)
            .where(
                AgentModelConfigRecord.pricing_available_at <= now,
                AgentModelConfigRecord.pricing_expires_at > now,
                AgentModelConfigRecord.version.not_in(
                    (
                        *STAGED_CONFIG_VERSIONS,
                        CANDIDATE_BUDGET_CONFIG_VERSION,
                        "codex-sdk-strategy-rnd-v1",
                        PORTFOLIO_DECISION_CONFIG_VERSION,
                    )
                ),
            )
            .order_by(desc(AgentModelConfigRecord.created_at))
            .limit(1)
        ):
            reason = "model_pricing_unavailable"
    response = ResearchAdmissionResponse(
        eligible=reason is None,
        reason=reason,
        instrument_id=instrument_id,
        data_snapshot_id=None if snapshot is None else snapshot.id,
        decision_time=bounded_as_of,
        inputs=(
            await read_research_inputs(
                session, snapshot_id=snapshot.id, instrument_id=instrument_id, as_of=bounded_as_of
            )
            if snapshot is not None
            else None
        ),
    )
    return ResearchAdmissionEnvelope(
        data=response,
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=bounded_as_of),
    )


def _research_wire(
    payload: ResearchRunEnvelope,
    view_version: str | None,
    *,
    status: int = 200,
    headers: dict[str, str] | None = None,
    include_sec_notices: bool = False,
    include_sec_notice_permit: bool = False,
    include_sec_handset: bool = False,
    include_sec_notice_closeout: bool = False,
    include_sec_research: bool = False,
    include_sec_event_ids: bool = False,
    include_sec_collection: bool = False,
    include_sec_preparation: bool = False,
    include_daily_monitoring_gap: bool = False,
    include_daily_monitoring_partition: bool = False,
    include_daily_sec_input_gap: bool = False,
    include_daily_sec_reviews: bool = False,
) -> JSONResponse:
    # A previous BFF rejects unknown keys. Negotiate the additive fields so
    # either service can roll back independently, including the create receipt.
    exclude = (
        None
        if view_version in {"1", "2", "3"}
        else {"data": {"monitoring_applicability", "price_check_windows"}}
    )
    content = payload.model_dump(mode="json", exclude=exclude)
    if not include_daily_monitoring_gap:
        content["data"].pop("daily_monitoring_gap", None)
    if not include_daily_monitoring_partition:
        content["data"].pop("daily_monitoring_partition", None)
    if not include_daily_sec_input_gap:
        content["data"].pop("daily_sec_input_gap", None)
    if not include_daily_sec_reviews:
        content["data"].pop("daily_sec_reviews", None)
    legacy_disclosure = content["data"].get("disclosure_monitoring")
    if legacy_disclosure is not None and not include_sec_notice_closeout:
        for trigger in legacy_disclosure["triggers"]:
            trigger.pop("notification_closeout_reason", None)
    discovery = content["data"].get("durable_disclosure")
    if discovery is not None:
        if not include_sec_notice_permit:
            discovery.pop("notice_permit", None)
        if not include_sec_collection:
            discovery.pop("latest_collection", None)
        for event in discovery["events"]:
            if not include_sec_notices:
                event.pop("notice", None)
            elif event.get("notice") is not None:
                if not include_sec_notice_closeout:
                    event["notice"].pop("closeout_reason", None)
                if not include_sec_handset:
                    event["notice"].pop("handset_receipt", None)
            if not include_sec_research:
                event.pop("research_status", None)
            if not include_sec_preparation or not include_sec_research:
                event.pop("preparation_rejection", None)
            if not include_sec_event_ids:
                event.pop("event_id", None)
    return JSONResponse(
        status_code=status,
        headers=headers,
        content=content,
    )


@router.post(
    "/internal/v1/research-runs",
    response_model=ResearchRunEnvelope,
    status_code=202,
    operation_id="createResearchRun",
    responses={
        401: {"model": NexusErrorEnvelope},
        409: {"model": NexusErrorEnvelope},
        422: {"model": NexusErrorEnvelope},
    },
)
async def create_research_run(
    body: ResearchRunCreateRequest,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)],
    monitor_view: Annotated[str | None, Header(alias="X-Nexus-Monitor-View")] = None,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    settings: EngineSettings = Depends(get_settings),
    session: AsyncSession = Depends(transactional_session),
) -> JSONResponse:
    """Append a prepared local run only when immutable prompt/model pricing authority exists."""
    now = utc_now()
    input_hash = hashlib.sha256(
        json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    try:
        admission = await admit_research_run(
            session,
            actor_id=actor.actor_id,
            route="/internal/v1/research-runs",
            idempotency_key=idempotency_key,
            request_hash=input_hash,
            request=ResearchRequest.model_validate(body.model_dump()),
            prompt_version_id=None,
            model_config_id=None,
            daily_limit_usd=settings.agent_daily_budget_usd,
            now=now,
            allow_fixture_price_authority=(
                settings.research_admission_mode is AgentRuntimeMode.FIXTURE
            ),
        )
    except BudgetExhausted as error:
        raise NexusError(
            ErrorCode.BUDGET_EXHAUSTED, "Research budget is exhausted.", status_code=409
        ) from error
    except IdempotencyConflict as error:
        raise NexusError(
            ErrorCode.IDEMPOTENCY_CONFLICT,
            "Idempotency key has a different request body.",
            status_code=409,
        ) from error
    except ValueError as error:
        raise NexusError(
            ErrorCode.DATA_PARTIAL,
            "Point-in-time Agent authority is unavailable.",
            status_code=409,
        ) from error
    run = admission.run
    payload = ResearchRunEnvelope(
        data=_response(run, None),
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )
    return _research_wire(
        payload,
        monitor_view,
        status=202,
        headers={"Location": f"/api/v1/research-runs/{run.id}"},
    )


async def _research_read_session(
    factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> AsyncIterator[AsyncSession]:
    # HMAC nonce registration remains in the authentication transaction.
    async with factory() as session, session.begin():
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        yield session


@router.get(
    "/internal/v1/research-runs/{run_id}",
    response_model=ResearchRunEnvelope,
    operation_id="getResearchRun",
    responses={
        401: {"model": NexusErrorEnvelope},
        404: {"model": NexusErrorEnvelope},
        422: {"model": NexusErrorEnvelope},
    },
)
async def get_research_run(
    run_id: UUID,
    monitor_view: Annotated[str | None, Header(alias="X-Nexus-Monitor-View")] = None,
    sec_notice_view: Annotated[str | None, Header(alias="X-Nexus-SEC-Notice-View")] = None,
    sec_notice_permit_view: Annotated[
        str | None, Header(alias="X-Nexus-SEC-Notice-Permit-View")
    ] = None,
    sec_notice_closeout_view: Annotated[
        str | None, Header(alias="X-Nexus-SEC-Notice-Closeout-View")
    ] = None,
    sec_handset_view: Annotated[str | None, Header(alias="X-Nexus-SEC-Handset-View")] = None,
    sec_research_view: Annotated[str | None, Header(alias="X-Nexus-SEC-Research-View")] = None,
    sec_event_id_view: Annotated[str | None, Header(alias="X-Nexus-SEC-Event-Id-View")] = None,
    sec_collection_view: Annotated[str | None, Header(alias="X-Nexus-SEC-Collection-View")] = None,
    sec_preparation_view: Annotated[
        str | None, Header(alias="X-Nexus-SEC-Preparation-View")
    ] = None,
    daily_monitoring_view: Annotated[
        str | None, Header(alias="X-Nexus-Daily-Monitoring-View")
    ] = None,
    daily_monitoring_partition_view: Annotated[
        str | None, Header(alias="X-Nexus-Daily-Monitoring-Partition-View")
    ] = None,
    daily_sec_input_view: Annotated[
        str | None, Header(alias="X-Nexus-Daily-SEC-Input-View")
    ] = None,
    daily_sec_review_view: Annotated[
        str | None, Header(alias="X-Nexus-Daily-SEC-Review-View")
    ] = None,
    bound_daily_sec_review_view: Annotated[
        str | None, Header(alias="X-Nexus-Bound-Daily-SEC-Review-View")
    ] = None,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(_research_read_session),
) -> JSONResponse:
    """Return one persisted run and its latest schema-validated immutable output."""
    run = await session.get(AgentResearchRunRecord, run_id)
    if run is None:
        raise NexusError(ErrorCode.NOT_FOUND, "Research run was not found.", status_code=404)
    output = await _latest_output(session, run.id)
    return _research_wire(
        ResearchRunEnvelope(
            data=await _hydrate_response(
                session,
                run,
                output,
                window_summary=monitor_view in {"1", "2", "3"},
                price_detail=monitor_view in {"2", "3"},
                disclosure_detail=monitor_view == "3",
                reuse_qualified_source_proofs=True,
                include_sec_notices=sec_notice_view == "1",
                include_sec_notice_permit=sec_notice_permit_view == "1",
                include_sec_handset=sec_handset_view == "1",
                include_sec_research=sec_research_view == "1",
                include_sec_collection=sec_collection_view == "1",
                include_sec_preparation=sec_preparation_view == "1",
                include_daily_monitoring_gap=daily_monitoring_view == "1",
                include_daily_monitoring_partition=daily_monitoring_partition_view == "1",
                include_daily_sec_input_gap=daily_sec_input_view == "1",
                include_daily_sec_reviews=daily_sec_review_view == "1",
                include_bound_daily_sec_reviews=(
                    daily_sec_review_view == "1" and bound_daily_sec_review_view == "1"
                ),
            ),
            meta=SuccessMetaResponse(request_id=actor.request_id, as_of=run.decision_time),
        ),
        monitor_view,
        include_sec_notices=sec_notice_view == "1",
        include_sec_notice_permit=sec_notice_permit_view == "1",
        include_sec_handset=sec_handset_view == "1",
        include_sec_notice_closeout=sec_notice_closeout_view == "1",
        include_sec_research=sec_research_view == "1",
        include_sec_event_ids=sec_event_id_view == "1",
        include_sec_collection=sec_collection_view == "1",
        include_sec_preparation=sec_preparation_view == "1",
        include_daily_monitoring_gap=daily_monitoring_view == "1",
        include_daily_monitoring_partition=daily_monitoring_partition_view == "1",
        include_daily_sec_input_gap=daily_sec_input_view == "1",
        include_daily_sec_reviews=daily_sec_review_view == "1",
    )


@router.get(
    "/internal/v1/research-runs/{run_id}/sec-check",
    response_model=SavedSecBucketEnvelope,
    operation_id="getSavedResearchSecBucket",
    responses={
        401: {"model": NexusErrorEnvelope},
        404: {"model": NexusErrorEnvelope},
        422: {"model": NexusErrorEnvelope},
    },
)
async def get_saved_research_sec_bucket(
    run_id: UUID,
    request: Request,
    scheduled_at: Annotated[str, Query()],
    actor: VerifiedServiceActor = Depends(require_service_actor),
    factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> SavedSecBucketEnvelope:
    """Read one original SEC bucket without replacing current research detail."""
    if (
        list(request.query_params.keys()) != ["scheduled_at"]
        or len(request.query_params.getlist("scheduled_at")) != 1
        or fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d[05]:00(?:\.000)?Z", scheduled_at) is None
    ):
        raise NexusError(ErrorCode.VALIDATION_ERROR, "The SEC bucket is invalid.", status_code=422)
    # The shared auth dependency handles its nonce in a separate transaction.
    async with factory() as session, session.begin():
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        now = await session.scalar(select(func.transaction_timestamp()))
        assert isinstance(now, datetime)
        run = await session.get(AgentResearchRunRecord, run_id)
        if run is None:
            raise NexusError(ErrorCode.NOT_FOUND, "Research rule was not found.", status_code=404)
        try:
            result = await read_saved_sec_bucket(
                session, run, now=now, scheduled_at=datetime.fromisoformat(scheduled_at)
            )
        except ValueError as error:
            raise NexusError(
                ErrorCode.VALIDATION_ERROR, "The SEC bucket is invalid.", status_code=422
            ) from error
        if result is None:
            raise NexusError(ErrorCode.NOT_FOUND, "Research rule was not found.", status_code=404)
    return SavedSecBucketEnvelope(
        data=result, meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now)
    )


@router.get(
    "/internal/v1/instruments/{instrument_id}/research",
    response_model=ResearchRunEnvelope,
    operation_id="getInstrumentResearch",
    responses={
        401: {"model": NexusErrorEnvelope},
        404: {"model": NexusErrorEnvelope},
        422: {"model": NexusErrorEnvelope},
    },
)
async def get_instrument_research(
    instrument_id: UUID,
    as_of: Annotated[datetime, Query()],
    monitor_view: Annotated[str | None, Header(alias="X-Nexus-Monitor-View")] = None,
    sec_notice_view: Annotated[str | None, Header(alias="X-Nexus-SEC-Notice-View")] = None,
    sec_notice_permit_view: Annotated[
        str | None, Header(alias="X-Nexus-SEC-Notice-Permit-View")
    ] = None,
    sec_notice_closeout_view: Annotated[
        str | None, Header(alias="X-Nexus-SEC-Notice-Closeout-View")
    ] = None,
    sec_handset_view: Annotated[str | None, Header(alias="X-Nexus-SEC-Handset-View")] = None,
    sec_research_view: Annotated[str | None, Header(alias="X-Nexus-SEC-Research-View")] = None,
    sec_event_id_view: Annotated[str | None, Header(alias="X-Nexus-SEC-Event-Id-View")] = None,
    sec_collection_view: Annotated[str | None, Header(alias="X-Nexus-SEC-Collection-View")] = None,
    sec_preparation_view: Annotated[
        str | None, Header(alias="X-Nexus-SEC-Preparation-View")
    ] = None,
    daily_monitoring_view: Annotated[
        str | None, Header(alias="X-Nexus-Daily-Monitoring-View")
    ] = None,
    daily_monitoring_partition_view: Annotated[
        str | None, Header(alias="X-Nexus-Daily-Monitoring-Partition-View")
    ] = None,
    daily_sec_input_view: Annotated[
        str | None, Header(alias="X-Nexus-Daily-SEC-Input-View")
    ] = None,
    daily_sec_review_view: Annotated[
        str | None, Header(alias="X-Nexus-Daily-SEC-Review-View")
    ] = None,
    bound_daily_sec_review_view: Annotated[
        str | None, Header(alias="X-Nexus-Bound-Daily-SEC-Review-View")
    ] = None,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(_research_read_session),
) -> JSONResponse:
    """Select the immutable run as of the query. Monitoring has its own read time."""
    try:
        bounded_as_of = require_utc(as_of)
    except ValueError as error:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR, "as_of must be canonical UTC.", status_code=422
        ) from error
    run = await session.scalar(
        select(AgentResearchRunRecord)
        .where(
            AgentResearchRunRecord.instrument_id == instrument_id,
            AgentResearchRunRecord.decision_time <= bounded_as_of,
            # Archive normalization becomes visible only when actually imported.
            (AgentResearchRunRecord.actor_id != "historical-archive-consumer-v1")
            | (AgentResearchRunRecord.created_at <= bounded_as_of),
        )
        .order_by(desc(AgentResearchRunRecord.decision_time), desc(AgentResearchRunRecord.id))
        .limit(1)
    )
    if run is None:
        raise NexusError(ErrorCode.NOT_FOUND, "Instrument research was not found.", status_code=404)
    output = await _latest_output(session, run.id)
    if (
        run.actor_id == "historical-archive-consumer-v1"
        and output is not None
        and output.created_at > bounded_as_of
    ):
        output = None
    return _research_wire(
        ResearchRunEnvelope(
            data=await _hydrate_response(
                session,
                run,
                output,
                window_summary=monitor_view in {"1", "2", "3"},
                price_detail=monitor_view in {"2", "3"},
                disclosure_detail=monitor_view == "3",
                reuse_qualified_source_proofs=True,
                include_sec_notices=sec_notice_view == "1",
                include_sec_notice_permit=sec_notice_permit_view == "1",
                include_sec_handset=sec_handset_view == "1",
                include_sec_research=sec_research_view == "1",
                include_sec_collection=sec_collection_view == "1",
                include_sec_preparation=sec_preparation_view == "1",
                include_daily_monitoring_gap=daily_monitoring_view == "1",
                include_daily_monitoring_partition=daily_monitoring_partition_view == "1",
                include_daily_sec_input_gap=daily_sec_input_view == "1",
                include_daily_sec_reviews=daily_sec_review_view == "1",
                include_bound_daily_sec_reviews=(
                    daily_sec_review_view == "1" and bound_daily_sec_review_view == "1"
                ),
            ),
            meta=SuccessMetaResponse(request_id=actor.request_id, as_of=bounded_as_of),
        ),
        monitor_view,
        include_sec_notices=sec_notice_view == "1",
        include_sec_notice_permit=sec_notice_permit_view == "1",
        include_sec_handset=sec_handset_view == "1",
        include_sec_notice_closeout=sec_notice_closeout_view == "1",
        include_sec_research=sec_research_view == "1",
        include_sec_event_ids=sec_event_id_view == "1",
        include_sec_collection=sec_collection_view == "1",
        include_sec_preparation=sec_preparation_view == "1",
        include_daily_monitoring_gap=daily_monitoring_view == "1",
        include_daily_monitoring_partition=daily_monitoring_partition_view == "1",
        include_daily_sec_input_gap=daily_sec_input_view == "1",
        include_daily_sec_reviews=daily_sec_review_view == "1",
    )


async def _latest_output(session: AsyncSession, run_id: UUID) -> AgentResearchOutputRecord | None:
    return cast(
        AgentResearchOutputRecord | None,
        await session.scalar(
            select(AgentResearchOutputRecord)
            .where(AgentResearchOutputRecord.run_id == run_id)
            .order_by(desc(AgentResearchOutputRecord.sequence))
            .limit(1)
        ),
    )


def _research_usage_unavailable() -> NexusError:
    return NexusError(
        ErrorCode.DATA_PARTIAL,
        "Research usage evidence is incomplete.",
        status_code=409,
    )


async def _hydrate_response(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    output: AgentResearchOutputRecord | None,
    *,
    observation_reader: ObservationReadback | None = None,
    window_summary: bool = False,
    price_detail: bool = False,
    disclosure_detail: bool = False,
    include_sec_notices: bool = False,
    include_sec_notice_permit: bool = False,
    include_sec_handset: bool = False,
    include_sec_research: bool = False,
    include_sec_collection: bool = False,
    include_sec_preparation: bool = False,
    include_daily_monitoring_gap: bool = False,
    include_daily_monitoring_partition: bool = False,
    include_daily_sec_input_gap: bool = False,
    include_daily_sec_reviews: bool = False,
    reuse_qualified_source_proofs: bool = False,
    include_bound_daily_sec_reviews: bool = False,
) -> ResearchRunResponse:
    async with AsyncExitStack() as read_scopes:
        read_scopes.enter_context(identity_parse_scope())
        read_scopes.enter_context(identity_source_parse_scope())
        read_scopes.enter_context(evidence_read_scope(session))
        read_scopes.enter_context(artifact_read_scope(session))
        if reuse_qualified_source_proofs:
            await read_scopes.enter_async_context(verified_qualified_source_scope(session))
        from nexus.agents.platform_profile import SOL_BUSINESS_CONTRACT
        from nexus.api.research_failure import verify_original_increment_failure

        try:
            original_failure = run.status == "failed" and await verify_original_increment_failure(
                session,
                run_id=run.id,
                now=observation_reader.read_at if observation_reader is not None else utc_now(),
            )
        except ValueError as error:
            raise _research_usage_unavailable() from error

        evidence_records: tuple[AgentResearchOutputEvidenceRecord, ...] = ()
        context = None
        if not original_failure:
            if output is not None:
                evidence_records = tuple(
                    await session.scalars(
                        select(AgentResearchOutputEvidenceRecord)
                        .where(AgentResearchOutputEvidenceRecord.output_id == output.id)
                        .order_by(AgentResearchOutputEvidenceRecord.evidence_ref_id)
                    )
                )
            if _declares_current_trends(run) and not await load_frozen_evidence(
                session, run, allow_fixture_evidence=False
            ):
                # A saved conclusion cannot outlive the exact supplemental source it declares.
                # _response turns the now-unbound output into the existing safe abstained view.
                evidence_records = ()
            context = await read_portfolio_context(
                session, run.data_snapshot_id, run.instrument_id, run.decision_time
            )
        reader = observation_reader or ObservationReadback(session, read_at=utc_now())
        observation_verified = not original_failure and await reader.verified(
            run, output, evidence_records
        )
        response = _response(
            run,
            output,
            evidence_records,
            portfolio_context=context,
            observation_verified=observation_verified,
        )
        if original_failure:
            # The exact disposition validates the frozen failed output and proves
            # there are no stage authorizations or observations to reassemble.
            if response.intent is not None:
                raise _research_usage_unavailable()
            response = response.model_copy(update={"billing_mode": "platform_responses"})
        elif run.pricing_version.startswith(SOL_BUSINESS_CONTRACT + "-") and run.status in {
            "completed",
            "abstained",
            "failed",
        }:
            from nexus.agents.platform_native import native_platform_semantics
            from nexus.agents.platform_profile import read_sol_business_profile
            from nexus.agents.research_stages.proof import read_terminal_proof
            from nexus.api.research_failure import read_unused_native_cancellation

            try:
                model = await read_sol_business_profile(
                    session, model_config_id=run.model_config_id
                )
                if model is None or not await native_platform_semantics(session, run, model):
                    raise ValueError("PLATFORM_NATIVE_SYNTHESIS_AUTHORITY_INVALID")
                unused = await read_unused_native_cancellation(
                    session, run=run, output=output, now=reader.read_at
                )
                proof = (
                    None
                    if unused
                    else await read_terminal_proof(session, run_id=run.id, now=reader.read_at)
                )
                if not unused and (
                    proof is None or (run.settled_cost_usd is not None and not proof.budget_settled)
                ):
                    raise ValueError("STAGED_TERMINAL_PROOF_INVALID")
            except ValueError as error:
                raise _research_usage_unavailable() from error
            response = response.model_copy(update={"billing_mode": "platform_responses"})
            if (
                response.status == "failed"
                and response.abstention_reason == "model_research_stopped"
                and proof is not None
            ):
                from nexus.api.research_failure import read_output_limit_reason

                reason = await read_output_limit_reason(session, proof)
                if reason is not None:
                    response = response.model_copy(update={"abstention_reason": reason})
        monitoring = (
            await read_monitoring_view(session, run, now=reader.read_at)
            if _declares_monitoring(run)
            else None
        )
        disclosure_view = (
            await read_disclosure_monitoring_view(session, run, now=reader.read_at)
            if _declares_disclosure_monitoring(run)
            else None
        )
        if (
            (
                (price_detail and monitoring is not None)
                or (disclosure_detail and disclosure_view is not None)
            )
            and response.status == "completed"
            and response.intent is not None
            and not original_failure
        ):
            trace, roles = await read_stage_trace_with_outputs(session, run)
            if price_detail and monitoring is not None:
                monitoring = explain_price_gap(monitoring, roles, response.intent)
            if disclosure_detail and disclosure_view is not None:
                disclosure_view = explain_disclosure_gap(disclosure_view, roles, response.intent)
        else:
            trace = None if original_failure else await read_stage_trace(session, run)
        sec_proposal = (
            response.intent.durable_sec_pending_proposal
            if include_daily_sec_reviews and response.intent is not None
            else None
        )
        bound_sec_proposal = (
            response.intent.daily_pending_proposal
            if include_bound_daily_sec_reviews and response.intent is not None
            else None
        )
        daily_context = (
            await read_frozen_daily_monitoring_context(
                session,
                run,
                include_sec_reviews=sec_proposal is not None,
                include_bound_sec_reviews=bound_sec_proposal is not None,
            )
            if include_daily_monitoring_gap
            or include_daily_monitoring_partition
            or include_daily_sec_input_gap
            or sec_proposal is not None
            or bound_sec_proposal is not None
            else None
        )
        daily_sec_reviews = None
        if (
            daily_context is not None
            and daily_context.pending_durable_sec is not None
            and sec_proposal is not None
            and output is not None
        ):
            daily_sec_reviews = await read_daily_sec_reviews(
                session,
                run,
                output_id=output.id,
                context=daily_context.pending_durable_sec,
                proposal=sec_proposal,
                evidence=response.evidence,
                now=reader.read_at,
            )
        if (
            daily_context is not None
            and daily_context.pending_monitoring_v2 is not None
            and bound_sec_proposal is not None
            and output is not None
        ):
            bound_sec_reviews = await read_bound_daily_sec_reviews(
                session,
                run,
                output_id=output.id,
                context=daily_context.pending_monitoring_v2,
                proposal=bound_sec_proposal,
                evidence=response.evidence,
                now=reader.read_at,
            )
            if bound_sec_reviews:
                reviewed = daily_sec_reviews or ()
                reviewed_ids = {item.event_id for item in reviewed}
                daily_sec_reviews = reviewed + tuple(
                    item for item in bound_sec_reviews if item.event_id not in reviewed_ids
                )
        partition_view = None
        if include_daily_monitoring_partition and daily_context is not None:
            typed_context = daily_context.pending_monitoring_v2
            if typed_context is not None and typed_context.partition is not None:
                from nexus.persistence.models.monitoring import MonitorDailyEventReceipt

                included = tuple(item.trigger_id for item in typed_context.trigger_checks)
                consumed = set(
                    await session.scalars(
                        select(MonitorDailyEventReceipt.trigger_id).where(
                            MonitorDailyEventReceipt.run_id == run.id,
                            MonitorDailyEventReceipt.context_hash == typed_context.content_hash,
                            MonitorDailyEventReceipt.trigger_id.in_(included),
                        )
                    )
                )
                partition_view = DailyMonitoringPartitionView(
                    observed_at=typed_context.decision_time,
                    included_trigger_ids=included,
                    consumed_trigger_ids=tuple(item for item in included if item in consumed),
                    deferred=typed_context.partition.deferred,
                )
        return response.model_copy(
            update={
                "monitoring": monitoring,
                "price_check_windows": (
                    await read_run_price_windows(session, run, monitoring.plan_id, reader.read_at)
                    if window_summary and monitoring is not None and monitoring.plan_id is not None
                    else None
                ),
                "disclosure_monitoring": disclosure_view,
                "durable_disclosure": await read_durable_sec_view(
                    session,
                    run,
                    now=reader.read_at,
                    include_notice=include_sec_notices,
                    include_notice_permit=include_sec_notice_permit,
                    include_handset=include_sec_handset,
                    include_research=include_sec_research,
                    include_collection=include_sec_collection,
                    include_preparation=include_sec_preparation,
                ),
                "stage_trace": trace,
                "daily_monitoring_gap": (
                    daily_context.pending_monitoring_v2_gap
                    if daily_context is not None and include_daily_monitoring_gap
                    else None
                ),
                "daily_monitoring_partition": partition_view,
                "daily_sec_input_gap": (
                    _daily_sec_input_gap(daily_context)
                    if daily_context is not None and include_daily_sec_input_gap
                    else None
                ),
                "daily_sec_reviews": daily_sec_reviews,
                "inputs": await read_research_inputs(
                    session,
                    snapshot_id=run.data_snapshot_id,
                    instrument_id=run.instrument_id,
                    as_of=run.decision_time,
                ),
            }
        )


def _daily_sec_input_gap(context: AgentPaperResearchContext) -> DailySecInputGap | None:
    gap = context.pending_durable_sec_gap
    pending = context.pending_durable_sec
    if gap is not None:
        count, issues = gap.pending_count, gap.issues
    elif pending is not None and pending.issues:
        count, issues = len(pending.issues), pending.issues
    else:
        return None
    return DailySecInputGap(
        observed_at=context.decision_time,
        pending_count=count,
        reason=gap.reason if gap is not None else None,
        issues=tuple(
            DailySecInputIssue(event_key=item.event_key, reason=item.reason) for item in issues
        ),
    )


def _declares_disclosure_monitoring(run: AgentResearchRunRecord) -> bool:
    return read_applicability(run.prompt_manifest).disclosure == "applicable"


def _declares_monitoring(run: AgentResearchRunRecord) -> bool:
    return read_applicability(run.prompt_manifest).price == "applicable"


def _declares_current_trends(run: AgentResearchRunRecord) -> bool:
    manifest = run.evidence_manifest
    return isinstance(manifest, list) and any(
        isinstance(item, dict) and item.get("source") == "alpaca_current_trends"
        for item in manifest
    )


def _response(
    run: AgentResearchRunRecord,
    output: AgentResearchOutputRecord | None,
    evidence_records: tuple[AgentResearchOutputEvidenceRecord, ...] = (),
    *,
    portfolio_context: PortfolioResearchContext | None = None,
    observation_verified: bool = False,
) -> ResearchRunResponse:
    intent = None
    abstention_reason = None
    failed_stage_input = None
    if output is not None and output.intent is not None:
        try:
            intent = ResearchIntent.model_validate(output.intent)
        except ValidationError:
            abstention_reason = "invalid_intent_schema"
    evidence = tuple(
        EvidenceRef(
            source=record.source,
            object_id=record.provider_object_id,
            available_at=record.available_at,
            location=record.location,
            content_hash=record.content_hash,
        )
        for record in evidence_records
    )
    if intent is not None and (
        intent.instrument_id != run.instrument_id
        or intent.data_snapshot_id != run.data_snapshot_id
        or intent.decision_time != run.decision_time
        or not _intent_is_authority_bound(intent, evidence)
    ):
        intent = None
        evidence = ()
        abstention_reason = "evidence_authority_invalid"
    if intent is not None and not condition_evaluations_match(intent, portfolio_context):
        intent = None
        abstention_reason = "condition_evaluation_invalid"
    semantics_invalid = intent is not None and not readable_semantics(
        intent, run.pricing_version, observation_verified=observation_verified
    )
    if semantics_invalid:
        intent = None
        abstention_reason = "staged_action_semantics_unverified"
    if output is not None and output.intent is None:
        raw_reason = output.payload.get("reason")
        if isinstance(raw_reason, str) and len(raw_reason) <= 100:
            abstention_reason = raw_reason
        if run.status in {"failed", "abstained"} and output.payload.get("stage_input"):
            try:
                failed_stage_input = StageInputIdentity.model_validate(
                    output.payload["stage_input"]
                )
            except ValidationError:
                pass
    status = run.status
    if abstention_reason is not None and status == "completed" and not semantics_invalid:
        status = "abstained"
    return ResearchRunResponse(
        monitoring_applicability=read_applicability(run.prompt_manifest),
        run_id=run.id,
        instrument_id=run.instrument_id,
        data_snapshot_id=run.data_snapshot_id,
        decision_time=run.decision_time,
        status=cast(AgentRunStatus, status),
        retry_count=run.retry_count,
        billing_mode="chatgpt_subscription"
        if run.pricing_version in _SUBSCRIPTION_RESEARCH_VERSIONS
        else None,
        input_tokens=run.input_tokens,
        output_tokens=run.output_tokens,
        reserved_cost_usd=decimal_to_string(run.reserved_cost_usd),
        settled_cost_usd=None
        if run.settled_cost_usd is None
        else decimal_to_string(run.settled_cost_usd),
        intent=intent,
        evidence=evidence,
        role_votes=() if intent is None else intent.role_votes,
        disagreement=None if intent is None else intent.disagreement,
        invalidation_conditions=() if intent is None else intent.invalidation_conditions,
        quality_status="partial"
        if semantics_invalid
        else (None if intent is None else intent.quality_status),
        budget_reason="budget_exhausted" if abstention_reason == "budget_exhausted" else None,
        abstention_reason=abstention_reason,
        failed_stage_input=failed_stage_input,
    )


def _intent_is_authority_bound(intent: ResearchIntent, evidence: tuple[EvidenceRef, ...]) -> bool:
    authority = {_evidence_identity(ref) for ref in evidence}
    if not authority or {_evidence_identity(ref) for ref in intent.evidence_refs} != authority:
        return False
    nested = (
        ref
        for collection in (
            intent.theses,
            intent.counter_theses,
            intent.invalidation_conditions,
            intent.entry_conditions,
            intent.exit_conditions,
            () if intent.synthesis_assessment is None else intent.synthesis_assessment.claims,
            () if intent.synthesis_assessment is None else intent.synthesis_assessment.reviews,
            tuple(item.condition for item in intent.condition_evaluations or ()),
        )
        for item in collection
        for ref in item.evidence_refs
    )
    return all(_evidence_identity(ref) in authority for ref in nested)


def _evidence_identity(ref: EvidenceRef) -> tuple[str, str, datetime, str, str]:
    return (ref.source, ref.object_id, ref.available_at, ref.location, ref.content_hash)
