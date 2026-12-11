from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.paper_context import AgentPaperResearchContext
from nexus.monitoring import source_qualification
from nexus.workbench.evidence_read_scope import evidence_read_scope


def _session(*, read_only="on", isolation="repeatable read"):
    transaction = SimpleNamespace(is_active=True)
    return SimpleNamespace(
        sync_session=SimpleNamespace(get_transaction=lambda: transaction),
        in_nested_transaction=lambda: False,
        is_active=True,
        new=set(),
        dirty=set(),
        deleted=set(),
        info={},
        scalar=AsyncMock(
            side_effect=lambda query: (read_only if "read_only" in str(query) else isolation)
        ),
    )


@pytest.mark.asyncio
async def test_qualified_source_rechecks_even_one_exact_read_snapshot(monkeypatch):
    session = _session()
    account, output = uuid4(), uuid4()
    as_of = datetime(2026, 12, 10, tzinfo=UTC)
    original = AsyncMock(side_effect=lambda *_args, **_kwargs: _source())
    monkeypatch.setattr(source_qualification, "_load_qualified_source", original)

    async with source_qualification.verified_qualified_source_scope(session):
        first = await source_qualification.load_qualified_source(
            session, account_id=account, output_id=output, now=as_of
        )
        exact = await source_qualification.load_qualified_source(
            session, account_id=account, output_id=output, now=as_of
        )
        later = await source_qualification.load_qualified_source(
            session, account_id=account, output_id=output, now=as_of + timedelta(microseconds=1)
        )
        other_account = await source_qualification.load_qualified_source(
            session, account_id=uuid4(), output_id=output, now=as_of
        )
    outside = await source_qualification.load_qualified_source(
        session, account_id=account, output_id=output, now=as_of
    )
    assert exact is not first
    assert all(value is not first for value in (later, other_account, outside))
    assert original.await_count == 5


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "read_only,isolation", [("off", "repeatable read"), ("on", "read committed")]
)
async def test_qualified_source_reuse_is_disabled_without_a_read_only_snapshot(
    monkeypatch, read_only, isolation
):
    session = _session(read_only=read_only, isolation=isolation)
    account, output = uuid4(), uuid4()
    as_of = datetime(2026, 12, 10, tzinfo=UTC)
    original = AsyncMock(side_effect=lambda *_args, **_kwargs: _source())
    monkeypatch.setattr(source_qualification, "_load_qualified_source", original)

    async with source_qualification.verified_qualified_source_scope(session):
        for _ in range(2):
            await source_qualification.load_qualified_source(
                session, account_id=account, output_id=output, now=as_of
            )
    assert original.await_count == 2


@pytest.mark.asyncio
async def test_nested_source_scope_never_skips_full_eligibility(monkeypatch):
    session = _session()
    session.info["sec_exhibit_store"] = object()
    key = {"account_id": uuid4(), "output_id": uuid4(), "now": datetime(2026, 12, 10, tzinfo=UTC)}
    original = AsyncMock(side_effect=lambda *_args, **_kwargs: _source())
    monkeypatch.setattr(source_qualification, "_load_qualified_source", original)

    with evidence_read_scope(session):
        async with source_qualification.verified_qualified_source_scope(session):
            first = await source_qualification.load_qualified_source(session, **key)
            with evidence_read_scope(session), evidence_read_scope(session):
                nested = await source_qualification.load_qualified_source(session, **key)
            session.info["sec_exhibit_store"] = object()
            replaced = await source_qualification.load_qualified_source(session, **key)
    assert nested is not first
    assert replaced is not first
    assert original.await_count == 3


def _source(**context):
    # The loader is mocked: exercise only the cache boundary, not source validation.
    return SimpleNamespace(context=AgentPaperResearchContext.model_construct(**context))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind", ["pending_monitoring", "pending_monitoring_v2", "other_context", "leaf"]
)
async def test_dynamic_source_eligibility_is_rechecked_even_in_same_snapshot(monkeypatch, kind):
    session = _session()
    source = (
        _source(**({} if kind == "leaf" else {kind: object()}))
        if kind != "other_context"
        else SimpleNamespace(context=object())
    )
    original = AsyncMock(side_effect=[source, ValueError("current-source-rejected")])
    monkeypatch.setattr(source_qualification, "_load_qualified_source", original)
    key = dict(account_id=uuid4(), output_id=uuid4(), now=datetime(2026, 12, 10, tzinfo=UTC))
    async with source_qualification.verified_qualified_source_scope(session):
        assert await source_qualification.load_qualified_source(session, **key) is source
        with pytest.raises(ValueError, match="current-source-rejected"):
            await source_qualification.load_qualified_source(session, **key)
    assert original.await_count == 2
