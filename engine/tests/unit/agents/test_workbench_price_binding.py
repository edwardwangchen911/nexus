"""Keep price-owner refreshes, late-row rejection and ordinary write-path reads."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents import price_authority as prices
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.agents.price_authority import FrozenPriceAuthorityStatus as Status
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession

AT = datetime(2026, 12, 14, 17, tzinfo=UTC)


@pytest.fixture
def case(monkeypatch):
    run = SimpleNamespace(
        id=uuid4(), data_snapshot_id=uuid4(), instrument_id=uuid4(), decision_time=AT
    )
    fields = dict(
        provider_object_id="price-bar-set:example",
        location="db://price-bar-set/example",
        source="fixture",
        revision="v1",
        content_hash="b" * 64,
        available_at=AT,
    )
    evidence = SimpleNamespace(id=uuid4(), **fields)
    snapshot = SimpleNamespace(available_at=AT, received_at=AT)
    binding = SimpleNamespace(
        authority_kind="price", selected_at=AT, evidence_ref_id=evidence.id, **fields
    )
    match = AsyncMock(return_value=True)
    monkeypatch.setattr(prices, "_valid_owner", lambda *args, **kwargs: True)
    monkeypatch.setattr(prices, "_prepared_owner_matches", match)
    return SimpleNamespace(
        run=run,
        evidence=evidence,
        snapshot=snapshot,
        binding=binding,
        identity=(run.id, run.data_snapshot_id, run.instrument_id, run.decision_time),
        authority=(object(), evidence, object(), object()),
        match=match,
    )


async def _check(session, case, *, evidence=True):
    return await prices.revalidate_frozen_price_authority(
        session,
        run=case.run,
        evidence_records=(case.evidence,) if evidence else (),
        allow_fixture=False,
    )


@pytest.mark.asyncio
async def test_pair_reloads_both_entities_and_preserves_later_authority_checks(case):
    async with AsyncSession() as session, session.begin():
        session.scalar = AsyncMock(side_effect=["repeatable read", "on"])
        session.execute = AsyncMock(
            side_effect=[
                SimpleNamespace(one_or_none=lambda: case.identity),
                SimpleNamespace(one_or_none=lambda: (case.snapshot, case.binding)),
                SimpleNamespace(all=lambda: [case.authority]),
            ]
            * 2
        )
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
            assert await _check(session, case) == Status.VALID
            case.binding.content_hash = "changed"
            assert await _check(session, case) == Status.INVALID
        case.match.assert_awaited_once()
        assert session.execute.await_count == 6
        for start in (0, 3):
            identity, joined, owner = [
                item.args[0] for item in session.execute.await_args_list[start : start + 3]
            ]
            assert not identity.get_execution_options().get("populate_existing")
            assert joined.get_execution_options()["populate_existing"] is True
            assert owner.get_execution_options()["populate_existing"] is True
            assert [d["expr"] for d in joined.column_descriptions] == [
                prices.DataSnapshot,
                prices.AgentDataSnapshotEvidenceRecord,
            ]
            statement = joined.compile(dialect=postgresql.dialect())
            assert "agent_data_snapshot_evidence.selected_at <=" in str(statement)
            assert "agent_data_snapshot_evidence.selected_at IS NOT NULL" in str(statement)
            assert set(statement.params.values()) == {
                case.run.data_snapshot_id,
                case.run.instrument_id,
                case.evidence.id,
                AT,
                "price",
            }


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["ordinary", "missing", "owner_changed"])
async def test_ordinary_incomplete_or_changed_scope_keeps_both_original_reloads(case, mode):
    async with AsyncSession() as session, session.begin():

        def pair():
            if mode == "owner_changed":
                session.info["sec_exhibit_store"] = object()
                return case.snapshot, case.binding
            return None

        session.execute = AsyncMock(
            side_effect=[
                SimpleNamespace(one_or_none=lambda: case.identity),
                SimpleNamespace(one_or_none=pair),
            ]
        )
        session.get = AsyncMock(return_value=case.snapshot)
        session.scalar = AsyncMock(side_effect=["repeatable read", "on", None])
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=mode != "ordinary"):
            assert await _check(session, case) == Status.INVALID
        assert session.execute.await_count == (1 if mode == "ordinary" else 2)
        session.get.assert_awaited_once_with(
            prices.DataSnapshot, case.run.data_snapshot_id, populate_existing=True
        )
        assert (
            session.scalar.await_args.args[0].get_execution_options()["populate_existing"] is True
        )
        case.match.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["identity", "no_evidence", "late_snapshot", "late_binding"])
async def test_identity_and_late_data_still_stop_before_authority(case, mode):
    if mode == "identity":
        case.identity = (uuid4(), *case.identity[1:])
    elif mode == "late_snapshot":
        case.snapshot.received_at += timedelta(seconds=1)
    elif mode == "late_binding":
        case.binding.selected_at += timedelta(seconds=1)
    async with AsyncSession() as session, session.begin():
        session.scalar = AsyncMock(side_effect=["repeatable read", "on"])
        session.execute = AsyncMock(
            side_effect=[
                SimpleNamespace(one_or_none=lambda: case.identity),
                SimpleNamespace(one_or_none=lambda: (case.snapshot, case.binding)),
            ]
        )
        async with verified_paper_context_scope(session, reuse_daily_sec_parses=True):
            result = await _check(session, case, evidence=mode != "no_evidence")
        assert result == (Status.MISSING if mode == "no_evidence" else Status.INVALID)
        assert session.execute.await_count == (1 if mode in {"identity", "no_evidence"} else 2)
        case.match.assert_not_awaited()
