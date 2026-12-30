"""Repeated daily event checks within a workbench read still verify each original."""

import asyncio
import json
from collections import Counter
from copy import deepcopy
from datetime import UTC, datetime
from hashlib import sha256
from types import SimpleNamespace as Obj
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.agents import paper_context as paper
from nexus.monitoring import durable_sec_daily as daily
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.sec_monitor import SecDiscoveryEvent, SecMonitorRule
from nexus.research import current_identity_archive as archive
from nexus.research import durable_sec_index as index
from nexus.research import identity_sources as sources
from nexus.workbench import activity_read
from unit import test_durable_sec_index as sec
from unit.research import test_current_identity_archive as identity


@pytest.fixture
def sample(monkeypatch):
    now = datetime(2026, 1, 1, 15, 2, tzinfo=UTC)
    raw, receipt = sec.originals()
    documents = identity.originals(now)
    args = sec.arguments()
    instrument = args["instrument_id"]
    capture = index.build_durable_index(raw, receipt, **args, now=now)
    entry = capture.index.entries[0]
    account, cycle_id, rule_id = uuid4(), uuid4(), uuid4()
    rule = Obj(account_id=account, instrument_id=instrument, issuer_cik=args["issuer_cik"])
    content = Obj(snapshot_id=uuid4(), archive=Obj(**vars(rule), entry=entry))
    common = dict(
        rule_id=rule_id,
        event_key=f"sec:{rule.issuer_cik}:{entry.accession_number}",
        metadata_hash="a" * 64,
        entry=entry.model_dump(mode="json"),
        first_seen_at=now,
    )
    events = {}
    items = []
    for _ in range(2):
        key = uuid4()
        events[key] = Obj(
            **common, account_id=account, instrument_id=instrument, observation_receipt_id=None
        )
        items.append(
            Obj(**common, event_id=key, capture_id=uuid4(), capture_hash="b" * 64, content=content)
        )
    pending = Obj(
        cycle_id=cycle_id,
        account_id=account,
        instrument_id=instrument,
        decision_time=now,
        events=tuple(items),
        issues=(),
    )
    context = Obj(
        cycle_id=cycle_id,
        decision_time=now,
        longbridge_observation=None,
        pending_durable_sec=pending,
        pending_monitoring=None,
        pending_monitoring_v2=None,
        disclosure_monitoring=None,
        model_copy=lambda *, deep: deepcopy(context),
    )
    state = Obj(
        tx=Obj(is_active=True),
        isolation="repeatable read",
        readonly="on",
        nested=False,
        raw=raw,
        receipt=receipt,
    )

    async def get(model, key):
        if model is SecDiscoveryEvent:
            return events[key]
        return {AgentPaperCycleRecord: Obj(account_id=account), SecMonitorRule: rule}.get(model)

    async def scalar(statement):
        return {
            "SHOW transaction_isolation": state.isolation,
            "SHOW transaction_read_only": state.readonly,
        }.get(str(statement), Obj(id=uuid4()))

    session = Obj(
        get=get,
        scalar=scalar,
        info={},
        new=[],
        dirty=[],
        deleted=[],
        is_active=True,
        sync_session=Obj(get_transaction=lambda: state.tx, get_nested_transaction=lambda: None),
        in_nested_transaction=lambda: state.nested,
    )
    counts = Counter()
    parse_rows = index._parse_durable_rows
    parse_source = sources.parse_identity_source

    def rows(*values):
        counts["rows"] += 1
        return parse_rows(*values)

    def source(value):
        parsed = parse_source(value)
        counts[
            "receipt"
            if "http_status" in parsed
            else "directory"
            if "fields" in parsed
            else "submissions"
        ] += 1
        return parsed

    async def read_capture(_session, _store, *, snapshot_id, as_of):
        counts["capture"] += 1
        assert as_of == now
        identity.check(documents, as_of)
        result = index.build_durable_index(state.raw, state.receipt, **args, now=as_of)
        return Obj(revision="b" * 64), result

    monkeypatch.setattr(index, "_parse_durable_rows", rows)
    monkeypatch.setattr(sources, "parse_identity_source", source)
    monkeypatch.setattr(archive, "parse_identity_source", source)
    monkeypatch.setattr(
        "nexus.research.durable_sec_index_storage.read_durable_index_capture", read_capture
    )
    monkeypatch.setattr(
        "nexus.research.sec_exhibit_storage.configured_exhibit_store", lambda _: None
    )
    monkeypatch.setattr(daily, "read_filing_content", AsyncMock(return_value=content))
    monkeypatch.setattr(paper, "_parse_frozen_snapshot_context", lambda *a, **kw: context)
    monkeypatch.setattr(paper, "_content", lambda _: b"synthetic")

    async def check():
        return (
            await paper.read_agent_paper_research_context(
                session, snapshot_id=uuid4(), instrument_id=instrument, as_of=now
            )
            is not None
        )

    return Obj(
        state=state,
        session=session,
        pending=pending,
        check=check,
        counts=counts,
        events=events,
        now=now,
    )


@pytest.mark.asyncio
async def test_repeated_daily_read_keeps_all_receipts_and_ownership_checks(sample):
    async with paper.verified_paper_context_scope(sample.session, reuse_daily_sec_parses=True):
        for _ in range(4):
            assert await sample.check()
        assert sample.counts == dict(rows=1, directory=1, submissions=1, receipt=16, capture=8)
        assert daily.read_filing_content.await_count == 8
        last = sample.events[sample.pending.events[-1].event_id]
        last.account_id = uuid4()
        assert not await sample.check()
        last.account_id = sample.pending.account_id
        sample.state.raw += b" "
        assert not await sample.check()
        sample.state.raw = sample.state.raw[:-1]
        receipt = json.loads(sample.state.receipt)
        for received in ("2026-01-01T14:59:00Z", "2026-01-01T15:03:00Z"):
            sample.state.receipt = json.dumps(receipt | {"received_at": received}).encode()
            assert not await sample.check()
        sample.state.receipt = b"{}"
        assert not await sample.check()


@pytest.mark.asyncio
async def test_daily_reuse_isolated_from_write_consumer_tasks_and_other_reads(sample):
    async with paper.verified_paper_context_scope(sample.session, reuse_daily_sec_parses=True):
        assert await sample.check() and await sample.check()
        assert sample.counts["rows"] == 1
        assert await daily.validate_durable_sec_pending(sample.session, sample.pending)
        assert await asyncio.create_task(sample.check())
        assert sample.counts["rows"] == 3
        assert await sample.check()
        assert sample.counts["rows"] == 3
        sample.state.tx = Obj(is_active=True)
        assert await sample.check() and await sample.check()
        assert sample.counts["rows"] == 5
    async with paper.verified_paper_context_scope(sample.session, reuse_daily_sec_parses=True):
        assert await sample.check()
        assert sample.counts["rows"] == 6
    async with paper.verified_paper_context_scope(sample.session):
        assert await sample.check() and await sample.check()
        assert sample.counts["rows"] == 8


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field,value", [("readonly", "off"), ("isolation", "read committed"), ("nested", True)]
)
async def test_unverified_read_or_write_keeps_per_call_parsing(sample, field, value):
    setattr(sample.state, field, value)
    async with paper.verified_paper_context_scope(sample.session, reuse_daily_sec_parses=True):
        assert await sample.check() and await sample.check()
    assert sample.counts == dict(rows=2, directory=2, submissions=2, receipt=8, capture=4)


@pytest.mark.asyncio
async def test_activity_single_and_grouped_events_share_syntax_but_recheck_receipts(
    sample, monkeypatch
):
    async def body(session, **kwargs):
        events = sample.pending.events
        for group in (events[:1], events, events[1:]):
            sample.pending.events = group
            assert await sample.check()
        assert sample.counts == dict(rows=1, directory=1, submissions=1, receipt=8, capture=4)
        assert daily.read_filing_content.await_count == 4

        # An earlier receipt crosses the acceptance boundary of the same raw filing.
        original = sample.state.receipt
        sample.state.receipt = json.dumps(
            json.loads(original) | {"received_at": "2026-01-01T14:59:00Z"}
        ).encode()
        assert not await sample.check()
        sample.state.receipt = original
        sample.pending.events = events
        assert await sample.check()
        assert sample.counts["rows"] == 3
        sample.state.raw += b" "
        assert not await sample.check()

    monkeypatch.setattr(activity_read, "_read_activity", body)
    await activity_read.read_activity(sample.session, read_at=sample.now, decision_session=None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field,value", [("readonly", "off"), ("isolation", "read committed"), ("nested", True)]
)
async def test_activity_needs_verified_snapshot_to_share_between_single_and_grouped(
    sample, monkeypatch, field, value
):
    setattr(sample.state, field, value)

    async def body(session, **kwargs):
        assert paper.current_daily_sec_parses(session) is None
        assert await sample.check()
        sample.pending.events = sample.pending.events[:1]
        assert await sample.check()
        assert sample.counts == dict(rows=2, directory=2, submissions=2, receipt=6, capture=3)

    monkeypatch.setattr(activity_read, "_read_activity", body)
    await activity_read.read_activity(sample.session, read_at=sample.now, decision_session=None)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["task", "transaction", "store", "dirty", "nested"])
async def test_activity_single_event_syntax_stays_with_verified_reader(sample, monkeypatch, change):
    async def body(session, **kwargs):
        sample.pending.events = sample.pending.events[:1]
        assert await sample.check()
        if change == "task":
            assert await asyncio.create_task(sample.check())
        else:
            if change == "transaction":
                sample.state.tx = Obj(is_active=True)
            elif change == "store":
                session.info["sec_exhibit_store"] = object()
            elif change == "dirty":
                session.dirty.append(object())
            else:
                sample.state.nested = True
            assert await sample.check()
        assert sample.counts == dict(rows=2, directory=2, submissions=2, receipt=4, capture=2)
        if change == "task":
            assert await sample.check()
            assert sample.counts["rows"] == 2

    monkeypatch.setattr(activity_read, "_read_activity", body)
    await activity_read.read_activity(sample.session, read_at=sample.now, decision_session=None)


@pytest.mark.asyncio
async def test_activity_read_releases_parses_on_cancel_and_never_leaks_into_other_consumers(
    sample, monkeypatch
):
    owner = []

    async def body(session, **kwargs):
        read = paper._active_context_read(session)
        owner.append(read.daily_sec_parses)
        assert await sample.check() and await sample.check()
        assert sample.counts["rows"] == (1 if len(owner) == 1 else 3)
        assert await daily.validate_durable_sec_pending(session, sample.pending)
        if len(owner) == 1:
            raise asyncio.CancelledError

    monkeypatch.setattr(activity_read, "_read_activity", body)
    with pytest.raises(asyncio.CancelledError):
        await activity_read.read_activity(sample.session, read_at=sample.now, decision_session=None)
    await activity_read.read_activity(sample.session, read_at=sample.now, decision_session=None)
    assert sample.counts["rows"] == 4
    assert len(owner) == 2 and owner[0] is not owner[1]
    for item in owner:
        assert not item.usable()
        assert not item.mappings.directory and not item.mappings.submissions and not item.index.rows


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["transaction", "store", "dirty", "nested"])
async def test_parse_guard_rechecked_after_each_event_await(sample, change):
    async def mutate(*args, **kwargs):
        if change == "transaction":
            sample.state.tx = Obj(is_active=True)
        elif change == "store":
            sample.session.info["sec_exhibit_store"] = object()
        elif change == "dirty":
            sample.session.dirty.append(object())
        else:
            sample.state.nested = True
        return sample.pending.events[0].content

    daily.read_filing_content.side_effect = mutate
    async with paper.verified_paper_context_scope(sample.session, reuse_daily_sec_parses=True):
        assert await sample.check()
        assert sample.counts == dict(rows=2, directory=2, submissions=2, receipt=4, capture=2)


@pytest.mark.asyncio
async def test_daily_reuse_preserves_size_and_lru_limits(sample):
    raw, receipt = sample.state.raw, json.loads(sample.state.receipt)
    async with paper.verified_paper_context_scope(sample.session, reuse_daily_sec_parses=True):
        parses = paper._active_context_read(sample.session).daily_sec_parses
        for padding in [*range(25), 0, 512 * 1024]:
            sample.state.raw = raw + b" " * padding
            sample.state.receipt = json.dumps(
                receipt
                | {
                    "sha256": sha256(sample.state.raw).hexdigest(),
                    "byte_length": len(sample.state.raw),
                }
            ).encode()
            assert await sample.check()
        assert len(parses.index.rows) == 24
        # 25 distinct sources, the evicted first one, then two uncacheable large reads.
        assert sample.counts["rows"] == 28


@pytest.mark.asyncio
async def test_daily_identity_mappings_keep_per_kind_limit(sample):
    directory, _, submissions, _ = identity.originals(sample.now)
    async with paper.verified_paper_context_scope(sample.session, reuse_daily_sec_parses=True):
        parses = paper._active_context_read(sample.session).daily_sec_parses
        for pad in [*range(129), 128, 0]:
            with sources.identity_source_parse_scope(reuse=parses.mappings):
                cik, exchange = sources.directory_binding_from_raw(directory + b" " * pad, "AAPL")
                sources.require_submissions_from_raw(
                    submissions + b" " * pad, "AAPL", cik, exchange
                )
        assert len(parses.mappings.directory) == len(parses.mappings.submissions) == 128
        assert sample.counts == dict(directory=130, submissions=130)


@pytest.mark.asyncio
async def test_nested_history_reader_inherits_only_its_own_verified_parse_scope(sample):
    async def nested(**kwargs):
        async with paper.verified_paper_context_scope(
            sample.session, reuse_native_semantics=True, reuse_active=True, **kwargs
        ):
            return paper.can_reuse_batch_registrations(sample.session)

    assert not await nested()
    async with paper.verified_paper_context_scope(
        sample.session, reuse_native_semantics=True, reuse_daily_sec_parses=True
    ):
        assert await nested()
        assert not await nested(reuse_daily_sec_parses=False)
        assert not await asyncio.create_task(nested())
        assert await nested()
        sample.session.info["sec_exhibit_store"] = object()
        assert not await nested()
    assert not await nested()


@pytest.mark.asyncio
async def test_capture_reuse_requires_exact_body_revision_and_same_snapshot(sample, monkeypatch):
    from nexus.research.durable_sec_index_storage import DurableIndexCapture, _capture_syntax
    from nexus.research.sec_index_storage import IndexArchiveBinding

    evidence = index.build_durable_index(*sec.originals(), **sec.arguments(), now=sample.now)
    original = IndexArchiveBinding(artifact_id=uuid4(), uri="fixture", sha256="a" * 64, byte_size=1)
    capture = DurableIndexCapture(**evidence.model_dump(), originals=(original,) * 4)
    row = Obj(
        payload=capture.model_dump(mode="json"), revision=sha256(capture.canonical()).hexdigest()
    )

    async def parse():
        return _capture_syntax(sample.session, row)

    async with paper.verified_paper_context_scope(sample.session, reuse_daily_sec_parses=True):
        scope = paper.current_daily_sec_parses(sample.session)
        first = await parse()
        assert first == capture and await parse() is first
        assert await asyncio.create_task(parse()) is not first
        from nexus.research import sec_disclosure_index

        class Earlier(datetime):
            @classmethod
            def now(cls, tz):
                return datetime(2025, 1, 1, tzinfo=tz)

        with monkeypatch.context() as clock:
            clock.setattr(sec_disclosure_index, "datetime", Earlier)
            with pytest.raises(ValueError, match="SEC_INDEX_BINDING_INVALID"):
                await parse()
        row.revision = "d" * 64
        with pytest.raises(ValueError, match="SEC_INDEX_CAPTURE_INVALID"):
            await parse()
        row.revision = sha256(capture.canonical()).hexdigest()
        row.payload["originals"][0]["uri"] = "changed"
        with pytest.raises(ValueError, match="SEC_INDEX_CAPTURE_INVALID"):
            await parse()
        row.payload = capture.model_dump(mode="json")
        assert await parse() is first
        for i in range(25):
            changed = capture.model_copy(
                update={"originals": (original.model_copy(update={"uri": str(i)}),) * 4}
            )
            other = Obj(
                payload=changed.model_dump(mode="json"),
                revision=sha256(changed.canonical()).hexdigest(),
            )
            assert _capture_syntax(sample.session, other) == changed
        assert len(scope.captures) == 24
        sample.state.tx = Obj(is_active=True)
        assert await parse() is not first
    assert not scope.captures
    assert await parse() is not first


@pytest.mark.asyncio
async def test_new_receipts_share_only_matching_frozen_metadata(sample):
    from nexus.research.durable_sec_index_storage import DurableIndexCapture, _capture_syntax
    from nexus.research.sec_index_storage import IndexArchiveBinding

    evidence = index.build_durable_index(*sec.originals(), **sec.arguments(), now=sample.now)
    original = IndexArchiveBinding(artifact_id=uuid4(), uri="one", sha256="a" * 64, byte_size=1)
    first = DurableIndexCapture(**evidence.model_dump(), originals=(original,) * 4)
    second = first.model_copy(
        update={"originals": (original.model_copy(update={"uri": "two"}),) * 4}
    )

    def record(value):
        return Obj(
            payload=value.model_dump(mode="json"), revision=sha256(value.canonical()).hexdigest()
        )

    async with paper.verified_paper_context_scope(sample.session, reuse_daily_sec_parses=True):
        parsed = _capture_syntax(sample.session, record(first))
        row = record(second)
        row.revision = "f" * 64
        with pytest.raises(ValueError, match="SEC_INDEX_CAPTURE_INVALID"):
            _capture_syntax(sample.session, row)

        next_capture = _capture_syntax(sample.session, record(second))
        assert next_capture == second and next_capture != parsed
        assert next_capture.metadata_entries[0] is parsed.metadata_entries[0]

        row = record(second)
        row.payload["metadata_entries"][0]["form"] = "changed"
        with pytest.raises(ValueError, match="SEC_INDEX_CAPTURE_INVALID"):
            _capture_syntax(sample.session, row)
        changed = DurableIndexCapture.model_validate(row.payload)
        assert _capture_syntax(sample.session, record(changed)) == changed

        row = record(second)
        del row.payload["metadata_entries"]
        with pytest.raises(ValueError):
            _capture_syntax(sample.session, row)
