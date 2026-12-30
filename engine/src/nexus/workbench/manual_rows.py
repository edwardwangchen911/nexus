"""Bounded raw inputs for one mode of a workbench activity scan."""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm.util import object_state

from nexus.agents.paper_context import current_daily_sec_parses
from nexus.paper.research_request import _observed_members, _pending_reader
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.manual_paper import (
    ManualPaperRequest,
    ManualPaperRequestEvent,
    ResearchRequestManifest,
    ResearchRequestMember,
)
from nexus.persistence.models.paper import AgentPaperCandidateBatchRecord
from nexus.persistence.models.runtime import Job
from nexus.workbench.history_inputs import prefetch_history

MANUAL_ROW_LIMIT = 21


@dataclass(slots=True)
class _Rows:
    owner: object
    request: ManualPaperRequest
    events: list[ManualPaperRequestEvent] = field(default_factory=list)
    manifest: ResearchRequestManifest | None = None
    # Hold a strong reference for the normal session.get and canonical hash check.
    candidate: AgentPaperCandidateBatchRecord | None = None
    members: list[
        tuple[ResearchRequestMember, AgentResearchRunRecord | None, Job | None, object, object]
    ] = field(default_factory=list)


_active: ContextVar[_Rows | None] = ContextVar("workbench_manual_rows", default=None)


@contextmanager
def use_manual_rows(rows: _Rows | None) -> Iterator[None]:
    token = _active.set(rows)
    try:
        yield
    finally:
        _active.reset(token)


def _loaded(session: AsyncSession, obj: object) -> bool:
    state = object_state(obj)
    return state.persistent and state.session is session.sync_session and not state.unloaded


def current_manual_rows(session: AsyncSession, request: ManualPaperRequest) -> _Rows | None:
    rows = _active.get()
    if (
        rows is None
        or rows.request is not request
        or _pending_reader.get() is session
        or current_daily_sec_parses(session) is not rows.owner
    ):
        return None
    for obj in (request, *rows.events, rows.manifest, rows.candidate):
        if obj is not None and not _loaded(session, obj):
            return None
    for member, run, job, _, _ in rows.members:
        for related in (member, run, job):
            if related is not None and not _loaded(session, related):
                return None
    return rows


async def prefetch_manual_history(
    session: AsyncSession, inputs: dict[UUID, _Rows], *, before: datetime, released: set[UUID]
) -> None:
    """Only suggest snapshot IDs after a cold manual proof was actually requested."""
    runs = []
    for key, rows in inputs.items():
        if key in released:
            continue
        with use_manual_rows(rows):
            if current_manual_rows(session, rows.request) is None:
                return
        if (
            rows.request.requested_at >= before
            or not rows.events
            or rows.events[-1].status not in {"completed", "unavailable", "unknown"}
        ):
            continue
        for member, run, job, _, _ in rows.members:
            if run is None or job is None or member.data_snapshot_id != run.data_snapshot_id:
                return
            runs.append(run)
    if len(runs) > 1:
        await prefetch_history(session, runs)


async def load_manual_rows(
    session: AsyncSession, requests: dict[UUID, ManualPaperRequest]
) -> dict[UUID, _Rows]:
    owner = current_daily_sec_parses(session)
    if (
        owner is None
        or not 2 <= len(requests) <= MANUAL_ROW_LIMIT
        or _pending_reader.get() is session
        or any(
            not isinstance(row, ManualPaperRequest) or not _loaded(session, row) or row.id != key
            for key, row in requests.items()
        )
    ):
        return {}
    rows = {key: _Rows(owner, row) for key, row in requests.items()}
    # A valid chain has at most queued, preparing, active, terminal. Read all
    # times, including future events. Overflow falls back, never truncates.
    limit = len(rows) * 4
    events = tuple(
        await session.scalars(
            select(ManualPaperRequestEvent)
            .where(ManualPaperRequestEvent.request_id.in_(requests.keys()))
            .order_by(ManualPaperRequestEvent.request_id, ManualPaperRequestEvent.sequence)
            .limit(limit + 1)
        )
    )
    if len(events) > limit or current_daily_sec_parses(session) is not owner:
        return {}
    for event in events:
        if event.request_id not in rows:
            return {}
        rows[event.request_id].events.append(event)
    research = [key for key, row in requests.items() if row.contract_version != 1]
    if not research:
        return rows
    # One manifest per request. Missing candidates must reach the verifier.
    manifests = await session.execute(
        select(ResearchRequestManifest, AgentPaperCandidateBatchRecord)
        .select_from(ResearchRequestManifest)
        .join(ManualPaperRequest, ManualPaperRequest.id == ResearchRequestManifest.request_id)
        .outerjoin(
            AgentPaperCandidateBatchRecord,
            AgentPaperCandidateBatchRecord.id == ManualPaperRequest.candidate_batch_id,
        )
        .where(ResearchRequestManifest.request_id.in_(research))
    )
    by_manifest = {}
    for manifest, candidate in manifests:
        if manifest.request_id not in research:
            return {}
        target = rows[manifest.request_id]
        if target.manifest is not None or manifest.id in by_manifest:
            return {}
        target.manifest = manifest
        target.candidate = candidate
        by_manifest[manifest.id] = target
    if by_manifest and current_daily_sec_parses(session) is owner:
        # Member ordinals are unique per manifest and constrained to 0..4.
        for item in await _observed_members(session, tuple(by_manifest), refresh=False):
            if item[0].manifest_id not in by_manifest:
                return {}
            by_manifest[item[0].manifest_id].members.append(item)
    return rows if current_daily_sec_parses(session) is owner else {}
