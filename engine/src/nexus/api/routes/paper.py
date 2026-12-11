"""Authenticated internal-paper reads and versioned user cancellation."""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Header, Query, Request
from nexus.agents.codex_candidate import require_candidate_consumer_profile
from nexus.api.auth import VerifiedServiceActor
from nexus.api.dependencies import (
    get_session_factory,
    get_settings,
    require_service_actor,
    transactional_session,
)
from nexus.api.errors import ErrorCode, NexusError
from nexus.api.routes.portfolios import _utc_now
from nexus.api.schemas.economic_pair import EconomicLaneEnvelope, EconomicPairEnvelope
from nexus.api.schemas.integrations import NexusErrorEnvelope, SuccessMetaResponse
from nexus.api.schemas.paper import (
    AgentPaperCycleDetailEnvelope,
    AgentPaperCycleEnvelope,
    AgentPaperCyclePageEnvelope,
    AgentPaperManagementCycleEnvelope,
    PaperActualEnvelope,
    PaperCancelEnvelope,
    PaperCancelRequest,
    PaperCancelResponse,
    PaperCancelResultEnvelope,
    PaperManagementSummaryEnvelope,
    PaperOrderPageEnvelope,
    PaperPlanEnvelope,
    PaperPortfolioEnvelope,
    PortfolioEconomicEvidenceEnvelope,
)
from nexus.domain.decimal import decimal_to_string
from nexus.paper.economic_read import read_economic_lane, read_economic_pair
from nexus.paper.errors import PaperExecutionError
from nexus.paper.execution_service import cancel_internal_paper_order
from nexus.paper.models import InternalOrderStatus
from nexus.paper.read_service import PaperReadService
from nexus.settings import EngineSettings
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def _candidate_read_policy(
    request: Request,
    session: AsyncSession = Depends(transactional_session),
    settings: EngineSettings = Depends(get_settings),
) -> None:
    if not settings.candidate_stage_capacity_reads:
        return
    if request.method not in {"GET", "HEAD"}:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR, "Candidate Paper API is read-only.", status_code=409
        )
    try:
        await require_candidate_consumer_profile(session, candidate_stage_capacity=True)
    except ValueError as error:
        raise NexusError(
            ErrorCode.DATA_PARTIAL,
            "Candidate Paper database isolation is unavailable.",
            status_code=409,
        ) from error


router = APIRouter(dependencies=[Depends(_candidate_read_policy)])
_ERROR_RESPONSES: dict[int | str, dict[str, Any]] = {
    status: {"model": NexusErrorEnvelope, "description": "Stable NEXUS error envelope."}
    for status in (401, 404, 409, 422)
}
_IdempotencyKey = Annotated[
    str,
    Header(alias="Idempotency-Key", min_length=1, max_length=255),
]


def _cursor_secrets(settings: EngineSettings) -> tuple[str, ...]:
    return tuple(
        value.get_secret_value()
        for value in (
            settings.engine_hmac_current_secret,
            settings.engine_hmac_previous_secret,
        )
        if value is not None
    )


def _read_service(
    session: AsyncSession, now: datetime, settings: EngineSettings
) -> PaperReadService:
    return PaperReadService(
        session,
        now,
        cursor_signing_secrets=_cursor_secrets(settings),
        candidate_stage_capacity=settings.candidate_stage_capacity_reads,
    )


@router.get(
    "/internal/v1/paper/cycles",
    operation_id="listInternalAgentPaperCycles",
    response_model=AgentPaperCyclePageEnvelope,
    responses=_ERROR_RESPONSES,
)
async def list_agent_paper_cycles(
    decision_session: date | None = None,
    limit: Annotated[int, Query(ge=1, le=20)] = 20,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> AgentPaperCyclePageEnvelope:
    data = await _read_service(session, now, settings).agent_cycles(
        decision_session=decision_session,
        limit=limit,
    )
    return AgentPaperCyclePageEnvelope(
        data=data,
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/paper/portfolio",
    operation_id="getInternalPaperPortfolio",
    response_model=PaperPortfolioEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_paper_portfolio(
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> PaperPortfolioEnvelope:
    data = await _read_service(session, now, settings).portfolio()
    return PaperPortfolioEnvelope(
        data=data,
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/paper/economic-evidence",
    operation_id="getInternalPortfolioEconomicEvidence",
    response_model=PortfolioEconomicEvidenceEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_portfolio_economic_evidence(
    request: Request,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> PortfolioEconomicEvidenceEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR, "The evidence query is invalid.", status_code=422
        )
    return PortfolioEconomicEvidenceEnvelope(
        data=await _read_service(session, now, settings).portfolio_economic_evidence(),
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/paper/actual",
    operation_id="getInternalPaperCurrentActual",
    response_model=PaperActualEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_paper_current_actual(
    request: Request,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> PaperActualEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR,
            "The paper actual query is invalid.",
            status_code=422,
        )
    return PaperActualEnvelope(
        data=await _read_service(session, now, settings).current_actual(),
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/paper/cycles/latest",
    operation_id="getLatestInternalAgentPaperCycle",
    response_model=AgentPaperCycleEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_latest_agent_paper_cycle(
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> AgentPaperCycleEnvelope:
    data = await _read_service(session, now, settings).latest_agent_cycle()
    if data is None:
        raise NexusError(
            ErrorCode.NOT_FOUND,
            "The Agent paper cycle was not found.",
            status_code=404,
        )
    return AgentPaperCycleEnvelope(
        data=data,
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/paper/cycles/{cycle_id}",
    operation_id="getInternalAgentPaperCycleDetail",
    response_model=AgentPaperCycleDetailEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_agent_paper_cycle_detail(
    cycle_id: UUID,
    request: Request,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> AgentPaperCycleDetailEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR,
            "The Agent paper cycle query is invalid.",
            status_code=422,
        )
    data = await _read_service(session, now, settings).agent_cycle_detail(cycle_id)
    if data is None:
        raise NexusError(
            ErrorCode.NOT_FOUND,
            "The Agent paper cycle was not found.",
            status_code=404,
        )
    return AgentPaperCycleDetailEnvelope(
        data=data,
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/paper/management/cycles/{cycle_id}",
    operation_id="getInternalPaperManagementCycle",
    response_model=AgentPaperManagementCycleEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_agent_paper_management_cycle(
    cycle_id: UUID,
    request: Request,
    synthesis_reservation_view: Annotated[
        str | None, Header(alias="X-Nexus-Synthesis-Reservation-View")
    ] = None,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> AgentPaperManagementCycleEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR,
            "The Agent paper management cycle query is invalid.",
            status_code=422,
        )
    data = await _read_service(session, now, settings).management_cycle_detail(
        cycle_id, include_synthesis_reservation=synthesis_reservation_view == "1"
    )
    if data is None:
        raise NexusError(
            ErrorCode.NOT_FOUND,
            "The Agent paper management cycle was not found.",
            status_code=404,
        )
    return AgentPaperManagementCycleEnvelope(
        data=data,
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/paper/management/portfolio",
    operation_id="getInternalPaperManagementSummary",
    response_model=PaperManagementSummaryEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_paper_management_summary(
    request: Request,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> PaperManagementSummaryEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR,
            "The paper management summary query is invalid.",
            status_code=422,
        )
    return PaperManagementSummaryEnvelope(
        data=await _read_service(session, now, settings).management_summary(),
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/paper/orders",
    operation_id="listInternalPaperOrders",
    response_model=PaperOrderPageEnvelope,
    responses=_ERROR_RESPONSES,
)
async def list_paper_orders(
    limit: Annotated[int, Query(ge=1, le=50)] = 50,
    status: InternalOrderStatus | None = None,
    cursor: Annotated[str | None, Query(min_length=1, max_length=2048)] = None,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    settings: EngineSettings = Depends(get_settings),
    now: datetime = Depends(_utc_now),
) -> PaperOrderPageEnvelope:
    data, as_of = await _read_service(session, now, settings).orders(
        status=status, cursor=cursor, limit=limit
    )
    return PaperOrderPageEnvelope(
        data=data,
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=as_of),
    )


@router.get(
    "/internal/v1/paper/orders/{order_id}/cancel-result",
    operation_id="getInternalPaperOrderCancelResult",
    response_model=PaperCancelResultEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_paper_order_cancel_result(
    order_id: UUID,
    request: Request,
    idempotency_key: _IdempotencyKey,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> PaperCancelResultEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR,
            "The paper cancellation result query is invalid.",
            status_code=422,
        )
    data = await _read_service(session, now, settings).cancel_result(order_id, idempotency_key)
    if data is None:
        raise NexusError(
            ErrorCode.NOT_FOUND,
            "The internal paper order was not found.",
            status_code=404,
        )
    return PaperCancelResultEnvelope(
        data=data,
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/paper/plans/{batch_id}",
    operation_id="getInternalPaperPlan",
    response_model=PaperPlanEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_paper_plan(
    batch_id: UUID,
    request: Request,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> PaperPlanEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR,
            "The paper plan query is invalid.",
            status_code=422,
        )
    data = await _read_service(session, now, settings).plan(batch_id)
    if data is None:
        raise NexusError(
            ErrorCode.NOT_FOUND,
            "The internal paper plan was not found.",
            status_code=404,
        )
    return PaperPlanEnvelope(
        data=data,
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.post(
    "/internal/v1/paper/orders/{order_id}/cancel",
    operation_id="cancelInternalPaperOrder",
    response_model=PaperCancelEnvelope,
    responses=_ERROR_RESPONSES,
)
async def cancel_paper_order(
    order_id: UUID,
    idempotency_key: _IdempotencyKey,
    body: PaperCancelRequest = Body(),
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(transactional_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> PaperCancelEnvelope:
    reader = _read_service(session, now, settings)
    if not await reader.owns_order(order_id):
        raise NexusError(
            ErrorCode.NOT_FOUND,
            "The internal paper order was not found.",
            status_code=404,
        )
    try:
        result = await cancel_internal_paper_order(
            session,
            order_id=order_id,
            expected_event_seq=body.expected_event_seq,
            requested_at=now,
            idempotency_key=idempotency_key,
        )
    except PaperExecutionError as error:
        if error.code == "PAPER_EXECUTION_IDEMPOTENCY_CONFLICT":
            raise NexusError(
                ErrorCode.IDEMPOTENCY_CONFLICT,
                error.safe_message,
                status_code=409,
            ) from error
        raise NexusError(
            ErrorCode.VERSION_CONFLICT,
            error.safe_message,
            status_code=409,
        ) from error
    return PaperCancelEnvelope(
        data=PaperCancelResponse(
            order_id=result.order_id,
            status="cancelled",
            filled_quantity=decimal_to_string(result.filled_quantity),
            remaining_quantity=decimal_to_string(result.unfilled_quantity),
            result_event_seq=result.result_event_seq,
            replayed=result.replayed,
        ),
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/paper/economic-pairs/{pair_slot_id}",
    operation_id="getInternalEconomicPair",
    response_model=EconomicPairEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_economic_pair(
    pair_slot_id: UUID,
    request: Request,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    settings: EngineSettings = Depends(get_settings),
    now: datetime = Depends(_utc_now),
) -> EconomicPairEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR, "The economic pair query is invalid.", status_code=422
        )
    try:
        expected = make_url(settings.database_url or "").database
        if expected is None:
            raise ValueError("ECONOMIC_PROTOCOL_DATABASE_MISMATCH")
        async with factory.begin() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            data = await read_economic_pair(
                session, pair_slot_id=pair_slot_id, expected_database=expected, now=now
            )
    except ValueError as error:
        raise NexusError(
            ErrorCode.DATA_PARTIAL, "The economic pair authority is unavailable.", status_code=409
        ) from error
    if data is None:
        raise NexusError(ErrorCode.NOT_FOUND, "The economic pair is unavailable.", status_code=404)
    return EconomicPairEnvelope(
        data=data, meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now)
    )


@router.get(
    "/internal/v1/paper/economic-pairs/{pair_slot_id}/lanes/{lane}",
    operation_id="getInternalEconomicLane",
    response_model=EconomicLaneEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_economic_lane(
    pair_slot_id: UUID,
    lane: Literal["incumbent", "challenger"],
    request: Request,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
    settings: EngineSettings = Depends(get_settings),
    now: datetime = Depends(_utc_now),
) -> EconomicLaneEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR, "The economic lane query is invalid.", status_code=422
        )
    try:
        expected = make_url(settings.database_url or "").database
        if expected is None:
            raise ValueError("ECONOMIC_PROTOCOL_DATABASE_MISMATCH")
        async with factory.begin() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            data = await read_economic_lane(
                session, pair_slot_id=pair_slot_id, lane=lane, expected_database=expected, now=now
            )
    except ValueError as error:
        raise NexusError(
            ErrorCode.DATA_PARTIAL, "The economic lane authority is unavailable.", status_code=409
        ) from error
    if data is None:
        raise NexusError(ErrorCode.NOT_FOUND, "The economic lane is unavailable.", status_code=404)
    return EconomicLaneEnvelope(
        data=data, meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now)
    )
