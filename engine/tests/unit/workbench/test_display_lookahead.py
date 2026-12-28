"""Pinned historical reads can batch raw inputs, never the qualification."""

import asyncio
import json
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents.paper_context import verified_paper_context_scope
from nexus.persistence.models.agents import AgentResearchOutputRecord as Output
from nexus.research.current_identity_storage import read_identity_bindings
from nexus.research.current_price_trends_storage import _identity, read_current_price_trends
from nexus.workbench import history_evidence_rows as reader
from nexus.workbench import history_selectors, snapshot_rows
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import asyncpg
from sqlalchemy.engine.result import IteratorResult, SimpleResultMetaData
from sqlalchemy.ext.asyncio import AsyncSession

_AT = datetime(2026, 12, 2, 1, tzinfo=UTC)


def _key(stmt):
    compiled = stmt._generate_cache_key()
    return (compiled.key, repr(([b.value for b in compiled.bindparams], None))), compiled


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["ordered", "single", "overflow", "mismatch", "lost_owner"])
async def test_ordered_outputs_batch_only_cold_unknown_runs(monkeypatch, case):
    first, second, settled, outside = (uuid4() for _ in range(4))
    groups = {
        uuid4(): SimpleNamespace(
            research=[SimpleNamespace(id=k) for k in keys], jobs=(), stage_jobs=(), synthesis=()
        )
        for keys in ((first, settled), (second,))
    }
    hints = {first, outside} if case == "single" else {first, second, outside}
    monkeypatch.setattr(history_selectors, "prefetch_history", AsyncMock(return_value=None))
    reads = []

    def query(key):
        return select(Output).where(Output.run_id == key).order_by(Output.sequence)

    def invoke(statement):
        sql = statement.compile(dialect=asyncpg.dialect())
        reads.append(sql)
        assert set(next(v for v in sql.params.values() if isinstance(v, list))) == {first, second}
        assert f"ORDER BY {Output.__tablename__}.sequence" in str(sql)
        if case == "lost_owner":
            monkeypatch.setattr(history_selectors, "current_daily_sec_parses", lambda _: None)
        rows = [(SimpleNamespace(run_id=first, sequence=n), first) for n in (1, 3)]
        if case == "overflow":
            rows *= 17
        elif case == "mismatch":
            rows[0][0].run_id = settled
        return IteratorResult(SimpleResultMetaData(("output", "run_id")), iter(rows))

    state = SimpleNamespace(parameters=None, invoke_statement=invoke)
    async with AsyncSession() as db, db.begin():
        db.scalar = AsyncMock(side_effect=["repeatable read", "on"])

        def grouped(stmt):
            return history_selectors.grouped_rows(db, state, Output, _key(stmt)[1])

        async with (
            verified_paper_context_scope(db, reuse_daily_sec_parses=True),
            history_selectors.history_selectors(db, groups, output_runs=hints),
        ):
            assert grouped(query(outside)) is None
            assert grouped(query(settled)) is None
            assert grouped(query(first).where(Output.status == "failed")) is None
            assert not reads
            result = grouped(query(first))
            if case == "ordered":
                assert set(result) == {_key(query(k))[0] for k in (first, second)}
                assert [r.sequence for r in result[_key(query(first))[0]]().scalars()] == [1, 3]
                assert not result[_key(query(second))[0]]().all()
            else:
                assert result is None
            assert len(reads) == (0 if case == "single" else 1)
        assert grouped(query(first)) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("source", [reader.IDENTITY, reader.TRENDS])
async def test_pinned_pairs_match_original_reader_and_preserve_cutoffs(source):
    hints = reader.Hints()
    instrument, ref = uuid4(), uuid4()
    later = _AT + timedelta(days=1)
    for at in (_AT, later):
        hints.pair(source, ref, instrument, at)
    db = SimpleNamespace(execute=AsyncMock(return_value=[]), no_autoflush=nullcontext())
    read = read_identity_bindings if source == reader.IDENTITY else read_current_price_trends

    async def key(at, ids):
        await read(db, instrument_id=instrument, as_of=at, evidence_ids=ids)
        return _key(db.execute.await_args.args[0])

    captured = []

    def invoke(statement):
        sql = statement.compile(dialect=asyncpg.dialect())
        captured.append(sql)
        assert "research_evidence_refs.id = lookups.ref" in str(sql)
        assert "data_snapshots.created_at <= lookups.cutoff" in str(sql)
        assert "research_evidence_refs.created_at <= lookups.cutoff" in str(sql)
        if source == reader.TRENDS:
            assert "data_snapshots.available_at <= lookups.cutoff" in str(sql)
            assert "data_snapshots.received_at <= lookups.cutoff" in str(sql)
        else:
            assert "2026-12-01" in sql.params.values()  # New York, not UTC
        return IteratorResult(
            SimpleResultMetaData(("snapshot", "reference", "n")),
            iter([("first", ref, 0), ("second", ref, 1)]),
        )

    state = SimpleNamespace(invoke_statement=invoke)
    for args in [(_AT, None), (_AT + timedelta(seconds=1), (ref,))]:
        assert reader.grouped_evidence_rows(state, hints, *await key(*args), False) is None
    assert not captured
    original = await key(_AT, (ref,))
    grouped = reader.grouped_evidence_rows(state, hints, *original, False)
    assert set(grouped) == {original[0], (await key(later, (ref,)))[0]}
    assert {tuple(v().one()) for v in grouped.values()} == {("first", ref), ("second", ref)}
    for frozen in grouped.values():
        assert tuple(frozen().keys()) == ("snapshot", "reference")
        assert frozen().one()._mapping["reference"] == ref
    assert reader.grouped_evidence_rows(state, hints, *original, False) is None
    assert len(captured) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("duplicate", [False, True])
async def test_alias_batch_cannot_hide_conflicts_or_escape_owner(monkeypatch, duplicate):
    instrument, symbol = uuid4(), "ABC"
    reads = []
    payload = dict(
        symbol=symbol,
        instrument_id=str(instrument),
        identity_asof="2026-12-01",
        originals=[{"raw_text": json.dumps({"identity_resolved_at": _AT.isoformat()})}],
    )
    archive = SimpleNamespace(
        request=SimpleNamespace(instrument_id=instrument),
        symbol=symbol,
        identity_asof=datetime.fromisoformat(payload["identity_asof"]).date(),
        originals=[SimpleNamespace(content=payload["originals"][0]["raw_text"].encode())],
    )
    fake = SimpleNamespace(get=AsyncMock(return_value=None), scalars=AsyncMock(return_value=[]))
    with pytest.raises(ValueError, match="CURRENT_TRENDS_IDENTITY_INVALID"):
        await _identity(fake, archive)
    key, compiled = _key(fake.scalars.await_args.args[0])

    async def prefetch(session, runs, *, lookups):
        lookups.alias(payload)
        lookups.alias(dict(payload, symbol="XYZ"))
        return {(uuid4(),)}

    monkeypatch.setattr(history_selectors, "prefetch_history", prefetch)

    def invoke(statement):
        sql = str(statement.compile(dialect=asyncpg.dialect()))
        assert "instrument_aliases.symbol = lookups.symbol" in sql
        assert "instrument_aliases.created_at <= lookups.cutoff" in sql
        reads.append(sql)
        return IteratorResult(
            SimpleResultMetaData(("alias", "n")),
            iter([("one", 0), ("other", 0 if duplicate else 1)]),
        )

    state = SimpleNamespace(parameters=None, invoke_statement=invoke)
    groups = {
        uuid4(): SimpleNamespace(research=(), jobs=(), stage_jobs=(), synthesis=())
        for _ in range(2)
    }
    async with AsyncSession() as db, db.begin():

        def load():
            return history_selectors.evidence_rows(db, state, key, compiled, True)

        async def foreign_task():
            assert load() is None

        db.scalar = AsyncMock(side_effect=["repeatable read", "on"])
        async with history_selectors.history_selectors(db, groups):
            assert load() is None
        async with (
            verified_paper_context_scope(db, reuse_daily_sec_parses=True),
            history_selectors.history_selectors(db, groups),
        ):
            await asyncio.create_task(foreign_task())
            result = load()
            if duplicate:
                assert result is None
            else:
                alias = result[key]().scalar_one()
                assert alias in ("one", "other")
                # The size and freshness guards must inspect the mapped entity,
                # not the one-column SQLAlchemy Row that wraps it.
                assert snapshot_rows._objects(result[key].data[0], 1) == (alias,)
            assert load() is None
        assert load() is None
    assert len(reads) == 1


def test_bad_or_excess_alias_suggestions_never_grant_a_read():
    hints = reader.Hints()
    for item in (
        None,
        {},
        {"symbol": "ABC", "originals": [{"raw_text": "{"}]},
        {"symbol": "XYZ", "originals": []},
    ):
        hints.alias(item)
    assert not hints.aliases
    for _ in range(205):
        hints.pair(reader.IDENTITY, uuid4(), uuid4(), _AT)
    assert len(hints.pairs[reader.IDENTITY]) == 201
