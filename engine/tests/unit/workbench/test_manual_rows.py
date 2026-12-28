"""The activity batch supplies raw rows, never an accepted request or a wake proof."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.paper.candidate_batch import _canonical_hash
from nexus.paper.manual_request import _event_hash, manual_request_hash, read_manual_request
from nexus.paper.research_request import manifest_hash, member_hash, pending_manifest_reads
from nexus.persistence.models.agents import AgentResearchRunRecord as Run
from nexus.persistence.models.manual_paper import ManualPaperRequest as Request
from nexus.persistence.models.manual_paper import ManualPaperRequestEvent as Event
from nexus.persistence.models.manual_paper import ResearchRequestManifest as Manifest
from nexus.persistence.models.manual_paper import ResearchRequestMember as Member
from nexus.persistence.models.paper import AgentPaperCandidateBatchRecord as Batch
from nexus.persistence.models.runtime import Job
from nexus.workbench.manual_rows import (
    current_manual_rows,
    load_manual_rows,
    prefetch_manual_history,
    use_manual_rows,
)
from sqlalchemy import inspect
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import make_transient_to_detached

NOW = datetime(2026, 12, 14, 14, tzinfo=UTC)


def _persist(session, model, **values):
    record = model(**{**dict.fromkeys(inspect(model).column_attrs.keys()), "id": uuid4(), **values})
    make_transient_to_detached(record)
    session.add(record)
    return record


@asynccontextmanager
async def _scan(*, enabled=True, bad=None):
    async with AsyncSession() as session, session.begin():
        account, universe, instrument = uuid4(), uuid4(), uuid4()
        batch = _persist(
            session,
            Batch,
            account_id=account,
            universe_snapshot_id=universe,
            candidate_instrument_ids=[instrument],
            source="explicit_research_scope",
            batch_hash=_canonical_hash(
                account_id=account, universe_snapshot_id=universe, instrument_ids=(instrument,)
            ),
            created_at=NOW,
        )
        requests, events, manifests, members = {}, [], [], []
        for _ in range(2):
            req = _persist(
                session,
                Request,
                account_id=account,
                candidate_batch_id=batch.id,
                requested_at=NOW,
                contract_version=2,
                mode="research_only",
                batch_hash=batch.batch_hash,
                request_hash=manual_request_hash(
                    account_id=account, batch_id=batch.id, mode="research_only", contract_version=2
                ),
            )
            requests[req.id] = req
            previous = None
            for sequence, (status, code) in enumerate(
                (
                    ("queued", "MANUAL_REQUEST_QUEUED"),
                    ("preparing", "MANUAL_PREPARATION_STARTED"),
                    ("active", "MANUAL_RESEARCH_STARTED"),
                ),
                1,
            ):
                event = Event(
                    request_id=req.id, sequence=sequence, status=status, code=code, occurred_at=NOW
                )
                digest = _event_hash(req, event, previous)
                events.append(
                    _persist(
                        session,
                        Event,
                        request_id=req.id,
                        sequence=sequence,
                        status=status,
                        code=code,
                        occurred_at=NOW,
                        created_at=NOW,
                        event_hash="broken" if bad == "event" and sequence == 2 else digest,
                    )
                )
                previous = digest
            run = _persist(
                session,
                Run,
                instrument_id=instrument,
                data_snapshot_id=uuid4(),
                decision_time=NOW,
                status="completed",
                reserved_cost_usd=Decimal("1"),
                actor_id="local-research-only-v2",
                idempotency_key=f"research-only:{req.id}:{instrument}",
            )
            job = _persist(
                session,
                Job,
                job_type="agent.paper.research",
                scope_id=str(instrument),
                effective_at=NOW,
                payload={"run_id": str(run.id)},
            )
            digest = member_hash(run, job)
            manifest = _persist(
                session,
                Manifest,
                request_id=req.id,
                member_count=1,
                research_as_of=NOW,
                manifest_hash=manifest_hash(req, NOW, [digest]),
            )
            member = _persist(
                session,
                Member,
                manifest_id=manifest.id,
                ordinal=0,
                instrument_id=instrument,
                run_id=run.id,
                job_id=job.id,
                data_snapshot_id=run.data_snapshot_id,
                member_hash=digest,
            )
            if bad != "manifest":
                manifests.append((manifest, batch))
                members.append(
                    (member, run, None if bad == "job" else job, "research_only_v2", "partial")
                )
        session.scalar = AsyncMock(side_effect=["repeatable read", "on"])
        session.scalars = AsyncMock(return_value=events if bad != "overflow" else events * 2)
        session.execute = AsyncMock(side_effect=[manifests, members])
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=enabled):
            yield session, requests, events, manifests, members


@pytest.mark.asyncio
async def test_all_events_and_members_in_three_queries_match_individual_reads():
    async with _scan() as (session, requests, events, manifests, members):
        inputs = await load_manual_rows(session, requests)
        views = []
        for row in requests.values():
            with use_manual_rows(inputs[row.id]):
                view = await read_manual_request(session, row)
                assert view.research.members[0].quality == "partial"
                views.append(view)
        assert session.scalar.await_count == 2  # Only the snapshot checks.
        assert session.scalars.await_count == 1 and session.execute.await_count == 2
        event_sql = str(session.scalars.await_args.args[0].compile(dialect=postgresql.dialect()))
        assert (
            "ORDER BY manual_paper_request_events.request_id, manual_paper_request_events.sequence"
            in event_sql
        )
        assert "occurred_at <" not in event_sql and "created_at <" not in event_sql
        member_sql = str(session.execute.await_args.args[0].compile(dialect=postgresql.dialect()))
        assert "research_request_members.manifest_id IN" in member_sql
        assert member_sql.count("LEFT OUTER JOIN") == 3
        assert "ORDER BY research_request_members.ordinal" in member_sql
        for row, view, (manifest, _), member in zip(
            requests.values(), views, manifests, members, strict=True
        ):
            assert current_manual_rows(session, row) is None
            session.scalar = AsyncMock(return_value=manifest)
            session.scalars = AsyncMock(
                return_value=SimpleNamespace(
                    all=lambda: [e for e in events if e.request_id == row.id]
                )
            )
            session.execute = AsyncMock(return_value=[member])
            assert await read_manual_request(session, row) == view
            assert (
                session.scalar.await_count
                == session.scalars.await_count
                == session.execute.await_count
                == 1
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["event", "manifest", "job"])
async def test_missing_binding_or_bad_event_still_rejected(bad):
    async with _scan(bad=bad) as (session, requests, *_):
        inputs = await load_manual_rows(session, requests)
        for row in requests.values():
            with (
                use_manual_rows(inputs[row.id]),
                pytest.raises(ValueError, match="MANUAL_RESULT_UNKNOWN"),
            ):
                await read_manual_request(session, row)


@pytest.mark.asyncio
async def test_scope_stays_local_and_wake_refreshes_even_within_workbench():
    async with _scan() as (session, requests, events, manifests, members):
        row, other = requests.values()
        inputs = await load_manual_rows(session, requests)
        prepared = inputs[row.id]
        with use_manual_rows(prepared):
            assert current_manual_rows(session, row) is inputs[row.id]
            assert current_manual_rows(session, other) is None

            async def child():
                return current_manual_rows(session, row)

            assert await asyncio.create_task(child()) is None
            async with session.begin_nested():
                assert current_manual_rows(session, row) is None
                assert await load_manual_rows(session, requests) == {}
            with pending_manifest_reads(session):
                assert current_manual_rows(session, row) is None
                assert await load_manual_rows(session, requests) == {}
                session.scalar = AsyncMock(return_value=manifests[0][0])
                session.scalars = AsyncMock(return_value=SimpleNamespace(all=lambda: events[:3]))
                joined = [(*manifests[0], *members[0])]
                session.execute = AsyncMock(return_value=joined)
                await read_manual_request(session, row)
                session.execute.assert_awaited_once()
                assert session.execute.await_args.args[0].get_execution_options()[
                    "populate_existing"
                ]
            session.expire(events[0])
            assert current_manual_rows(session, row) is None
    with use_manual_rows(prepared):
        assert current_manual_rows(session, row) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [True, False])
async def test_no_truncated_or_untrusted_batch(enabled):
    async with _scan(enabled=enabled, bad="overflow") as (session, requests, *_):
        row = next(iter(requests.values()))
        assert await load_manual_rows(session, {row.id: row}) == {}
        assert await load_manual_rows(session, requests) == {}
        assert session.scalars.await_count == int(enabled)
        session.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("skip", ["warm", "today", "active", "expired", "pending", None])
async def test_only_cold_terminal_manual_rows_suggest_snapshot_keys(monkeypatch, skip):
    prefetch = AsyncMock()
    monkeypatch.setattr("nexus.workbench.manual_rows.prefetch_history", prefetch)
    async with _scan() as (session, requests, events, _, members):
        if skip != "active":
            events.extend(
                _persist(session, Event, request_id=key, status="unknown", sequence=4)
                for key in requests
            )
        inputs = await load_manual_rows(session, requests)
        if skip == "expired":
            session.expire(members[0][1])
        before = NOW if skip == "today" else NOW + timedelta(days=1)
        released = {next(iter(requests))} if skip == "warm" else set()
        if skip == "pending":
            with pending_manifest_reads(session):
                await prefetch_manual_history(session, inputs, before=before, released=released)
        else:
            await prefetch_manual_history(session, inputs, before=before, released=released)
        if skip:
            prefetch.assert_not_awaited()
        else:
            prefetch.assert_awaited_once_with(session, [member[1] for member in members])
        assert current_manual_rows(session, next(iter(requests.values()))) is None
