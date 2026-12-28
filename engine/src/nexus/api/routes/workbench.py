"""Authenticated read-only internal-paper workbench."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime
from time import perf_counter
from typing import Any

from fastapi import APIRouter, Depends, Request, Response
from nexus.api.auth import VerifiedServiceActor
from nexus.api.dependencies import get_session_factory, get_settings, require_service_actor
from nexus.api.errors import ErrorCode, NexusError
from nexus.api.routes.portfolios import _utc_now
from nexus.api.schemas.integrations import NexusErrorEnvelope, SuccessMetaResponse
from nexus.api.schemas.workbench import WorkbenchEnvelope, WorkbenchReviewEnvelope
from nexus.paper.history_seal import terminal_proof_read_scope
from nexus.settings import EngineSettings
from nexus.workbench.history_versions import history_inputs
from nexus.workbench.read_service import WorkbenchReadService
from nexus.workbench.snapshot_rows import snapshot_rows
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

router = APIRouter()
_ERROR_RESPONSES: dict[int | str, dict[str, Any]] = {
    status: {"model": NexusErrorEnvelope, "description": "Stable NEXUS error envelope."}
    for status in (401, 409, 422)
}


async def workbench_read_session(
    factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> AsyncIterator[AsyncSession]:
    # Authentication keeps its own nonce transaction; business projection is a
    # separate consistent snapshot and cannot write any business state.
    async with factory() as session, session.begin():
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        async with history_inputs(session), snapshot_rows(session):
            with terminal_proof_read_scope(session):
                yield session


@router.get(
    "/internal/v1/workbench",
    operation_id="getInternalPaperWorkbench",
    response_model=WorkbenchEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_internal_paper_workbench(
    request: Request,
    response: Response,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(workbench_read_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> WorkbenchEnvelope:
    return await _project(request, response, actor, session, now, settings, include_activity=True)


@router.get(
    "/internal/v1/workbench/overview",
    operation_id="getInternalPaperWorkbenchOverview",
    response_model=WorkbenchEnvelope,
    responses=_ERROR_RESPONSES,
)
async def get_internal_paper_workbench_overview(
    request: Request,
    response: Response,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(workbench_read_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> WorkbenchEnvelope:
    """Current facts only. An absent activity here does not establish an idle account."""
    return await _project(request, response, actor, session, now, settings, include_activity=False)


async def _project(
    request: Request,
    response: Response,
    actor: VerifiedServiceActor,
    session: AsyncSession,
    now: datetime,
    settings: EngineSettings,
    *,
    include_activity: bool,
) -> WorkbenchEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR,
            "The workbench query is invalid.",
            status_code=422,
        )
    started = perf_counter()
    data = await WorkbenchReadService(
        session,
        now,
        expected_release_revision=settings.release_revision,
    ).read(include_activity=include_activity)
    response.headers["Server-Timing"] = f"workbench;dur={(perf_counter() - started) * 1000:.1f}"
    return WorkbenchEnvelope(
        data=data,
        meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now),
    )


@router.get(
    "/internal/v1/workbench/review",
    operation_id="reviewInternalPaperActivity",
    response_model=WorkbenchReviewEnvelope,
    responses=_ERROR_RESPONSES,
)
async def review_internal_paper_activity(
    request: Request,
    response: Response,
    actor: VerifiedServiceActor = Depends(require_service_actor),
    session: AsyncSession = Depends(workbench_read_session),
    now: datetime = Depends(_utc_now),
    settings: EngineSettings = Depends(get_settings),
) -> WorkbenchReviewEnvelope:
    if request.url.query:
        raise NexusError(
            ErrorCode.VALIDATION_ERROR, "The workbench query is invalid.", status_code=422
        )
    started = perf_counter()
    data = await WorkbenchReadService(
        session, now, expected_release_revision=settings.release_revision
    ).review()
    response.headers["Cache-Control"] = "no-store"
    response.headers["Server-Timing"] = f"workbench;dur={(perf_counter() - started) * 1000:.1f}"
    return WorkbenchReviewEnvelope(
        data=data, meta=SuccessMetaResponse(request_id=actor.request_id, as_of=now)
    )
