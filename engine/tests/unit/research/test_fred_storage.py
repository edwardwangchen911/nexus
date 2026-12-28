"""Storage rejects caller-supplied normalized facts that disagree with originals."""

from dataclasses import replace

import pytest


@pytest.mark.asyncio
async def test_import_reparses_original_instead_of_trusting_collection_fields():
    from nexus.research.fred_storage import import_fred_vintage

    # Kept separate from the independently deliverable collection tests.
    from unit.research.test_fred_observations import parse

    class Forbidden:
        def __getattr__(self, name):
            raise AssertionError("invalid collection must not touch DB or store")

    with pytest.raises(ValueError, match="FRED_COLLECTION_MISMATCH"):
        await import_fred_vintage(
            Forbidden(), collection=replace(parse(), unit="lin"), store=Forbidden()
        )


@pytest.mark.asyncio
async def test_batch_reuses_immutable_registrations_but_rechecks_late_ties(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from nexus.agents.snapshots import _macro_context_ids
    from nexus.persistence.models.data import DataArtifact, DataSnapshot
    from nexus.research import fred_storage as fred
    from nexus.research.artifact_read_scope import artifact_read_scope
    from sqlalchemy.ext.asyncio import AsyncSession
    from unit.research.test_fred_observations import captured_payloads, parse

    at = parse().received_at
    monkeypatch.setattr(fred, "_calendar", AsyncMock(return_value=({}, at, at, "calendar")))
    saved, artifacts, candidates = {}, {}, []

    async def store(collection):
        def add(item):
            item.id, item.created_at = uuid4(), at
            saved[item.id] = item
            if isinstance(item, DataArtifact):
                artifacts[item.sha256] = item

        async def lookup(query):
            if query.column_descriptions[0]["entity"] is DataArtifact:
                return artifacts.get(next(iter(query.compile().params.values())))
            return None

        writer = SimpleNamespace(add=add, flush=AsyncMock(), scalar=lookup)
        ids = await fred.import_fred_vintage(
            writer,
            collection=collection,
            store=SimpleNamespace(put_if_absent=AsyncMock(return_value="local")),
        )
        row = saved[ids[-1]]
        ref = saved[row.evidence_ref_id]
        snapshot = next(
            item
            for item in saved.values()
            if isinstance(item, DataSnapshot) and item.revision == ref.content_hash
        )
        candidates.append((row, ref, snapshot))

    class Stream:
        async def __aiter__(self):
            for item in candidates:
                yield item

        async def close(self):
            pass

    async def registrations(query):
        digests = next(iter(query.compile().params.values()))
        return [artifacts[key] for key in digests]

    await store(parse())
    async with AsyncSession() as session, session.begin():
        monkeypatch.setattr(session, "stream", AsyncMock(return_value=Stream()))
        monkeypatch.setattr(session, "scalars", AsyncMock(side_effect=registrations))
        monkeypatch.setattr(session, "get", AsyncMock(side_effect=lambda _, key: saved[key]))

        async def read():
            return await fred.read_fred_observations(session, as_of=at, latest_per_series=True)

        with artifact_read_scope(session):
            expected = _macro_context_ids(await read())
            assert len(expected) == 2 and _macro_context_ids(await read()) == expected
            assert session.scalars.await_count == 1 and session.stream.await_count == 2
            metadata, page = captured_payloads()
            page["observations"][-1]["value"] = "1"
            await store(parse(metadata, page))
            tied = await read()
            assert len(tied) == 2 and not _macro_context_ids(tied)
            assert session.scalars.await_count == 2
            candidates[-1][-1].payload["calendar"] = {"bad": True}
            assert _macro_context_ids(await read()) == expected
        with artifact_read_scope(session):
            assert _macro_context_ids(await read()) == expected
            assert session.scalars.await_count == 3
