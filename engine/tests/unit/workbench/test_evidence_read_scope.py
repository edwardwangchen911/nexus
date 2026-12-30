"""Read-local frozen bytes reuse cannot cross versions, stores or requests."""

import asyncio
import hashlib
from dataclasses import replace
from types import SimpleNamespace

import pytest
from nexus.workbench.evidence_read_scope import (
    ObjectManifest,
    evidence_manifest,
    evidence_read_scope,
    verify_evidence_manifest,
)


class Store:
    def __init__(self):
        self.calls = 0
        self.value = b"original"
        self.fail = False

    async def read_raw(self, key, *, uri):
        self.calls += 1
        if self.fail:
            raise ValueError("original unavailable")
        return self.value

    read_evidence = read_raw


@pytest.mark.asyncio
async def test_exact_frozen_bytes_reused_only_within_scope():
    source = Store()
    session = SimpleNamespace(info={"sec_exhibit_store": source})
    uri = "s3://bucket/evidence/a?versionId=v1"
    with evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        assert await reader.read_evidence("evidence/a", uri=uri) == b"original"
        assert await reader.read_evidence("evidence/a", uri=uri) == b"original"
        assert source.calls == 1
        await reader.read_evidence("evidence/a", uri=uri.replace("v1", "v2"))
        assert source.calls == 2
        with pytest.raises(ValueError, match="WORKBENCH_READ_ONLY"):
            await reader.put_if_absent(key="evidence/a", content=b"changed")
    assert session.info["sec_exhibit_store"] is source
    source.value = b"changed"
    with evidence_read_scope(session):
        assert (
            await session.info["sec_exhibit_store"].read_evidence("evidence/a", uri=uri)
            == b"changed"
        )
    assert source.calls == 3
    # A retained wrapper cannot carry successful cached bytes past its scope.
    assert await reader.read_evidence("evidence/a", uri=uri) == b"changed"
    assert source.calls == 4


@pytest.mark.asyncio
async def test_unversioned_and_failed_reads_are_never_cached():
    source = Store()
    session = SimpleNamespace(info={"sec_exhibit_store": source})
    with evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        for uri in ("s3://bucket/raw/a", "s3://bucket/raw/a?versionId=null"):
            await reader.read_raw("raw/a", uri=uri)
            await reader.read_raw("raw/a", uri=uri)
        assert source.calls == 4
        source.fail = True
        for _ in range(2):
            with pytest.raises(ValueError, match="original unavailable"):
                await reader.read_raw("raw/a", uri="s3://bucket/raw/a?versionId=v1")
        assert source.calls == 6
    assert session.info["sec_exhibit_store"] is source


@pytest.mark.asyncio
async def test_bounded_cache_and_exception_restoration():
    source = Store()
    session = SimpleNamespace(info={"sec_exhibit_store": source})
    with pytest.raises(RuntimeError):
        with evidence_read_scope(session, max_bytes=8, max_entries=1):
            reader = session.info["sec_exhibit_store"]
            for version in ("a", "b", "b"):
                await reader.read_raw("raw/a", uri=f"s3://bucket/raw/a?versionId={version}")
            assert source.calls == 3
            raise RuntimeError()
    assert session.info["sec_exhibit_store"] is source


def test_no_store_configuration_preserves_existing_empty_state_reads():
    from nexus.settings import EngineSettings

    settings = EngineSettings().model_copy(update={"object_store_endpoint": None})
    session = SimpleNamespace(info={"engine_settings": settings})
    with evidence_read_scope(session):
        assert session.info == {"engine_settings": settings}
    assert session.info == {"engine_settings": settings}


@pytest.mark.asyncio
async def test_nested_reuse_preserves_source_identity_and_outer_lifetime():
    source = Store()
    session = SimpleNamespace(info={"sec_exhibit_store": source})
    uri = "s3://bucket/raw/a?versionId=v1"
    with evidence_read_scope(session):
        outer = session.info["sec_exhibit_store"]
        with evidence_read_scope(session, reuse_active=True):
            assert session.info["sec_exhibit_store"] is outer
            await outer.read_raw("raw/a", uri=uri)
        await outer.read_raw("raw/a", uri=uri)
        assert outer.active and source.calls == 1
        # An explicit stricter bound still gets its own scope.
        with evidence_read_scope(session, reuse_active=True, max_entries=1):
            assert session.info["sec_exhibit_store"] is not outer
        assert session.info["sec_exhibit_store"] is outer
        other = Store()
        session.info["sec_exhibit_store"] = other
        with evidence_read_scope(session, reuse_active=True):
            assert session.info["sec_exhibit_store"] is not outer
            await session.info["sec_exhibit_store"].read_raw("raw/a", uri=uri)
        assert other.calls == 1
    assert not outer.active and session.info["sec_exhibit_store"] is source


@pytest.fixture
def configured(monkeypatch):
    from nexus.settings import EngineSettings
    from nexus.workbench import evidence_read_scope as evidence

    class FakeDefaultStore:
        def __init__(self):
            self.calls = []
            self.open = 0
            self.peak = 0
            self.value = b"original"
            self.fail = None

        async def read_raw(self, key, *, uri):
            self.calls.append((key, uri))
            self.open += 1
            self.peak = max(self.peak, self.open)
            try:
                await asyncio.sleep(0)
                if key == self.fail:
                    raise RuntimeError(f"read error {uri}")
                return self.value
            finally:
                self.open -= 1

        read_evidence = read_raw

    source = FakeDefaultStore()
    settings = EngineSettings.for_test().model_copy(update={"object_store_bucket": "bucket"})
    session = SimpleNamespace(info={"engine_settings": settings})
    monkeypatch.setattr(
        evidence,
        "exhibit_store_factory",
        lambda s: (lambda store=s.info.get("sec_exhibit_store", source): store),
    )
    return session, source


def _uri(key, version="v1"):
    return f"s3://bucket/provider/market/{key}?versionId={version}"


@pytest.mark.asyncio
async def test_inventory_covers_all_nested_readers_and_omits_sensitive_data(configured):
    session, source = configured
    assert evidence_manifest(session) is None
    with evidence_read_scope(session):
        outer = session.info["sec_exhibit_store"]
        await outer.read_raw("raw/a", uri=_uri("raw/a"))
        with evidence_read_scope(session, reuse_active=True):
            await outer.read_raw("raw/a", uri=_uri("raw/a", "v2"))
        with evidence_read_scope(session, max_entries=2):
            nested = session.info["sec_exhibit_store"]
            await nested.read_evidence("evidence/b", uri=_uri("evidence/b"))
            manifest = evidence_manifest(session)
        assert manifest == evidence_manifest(session) and len(manifest) == 3
        assert all(obj.sha256 == hashlib.sha256(b"original").hexdigest() for obj in manifest)
        assert {obj.identity[0] for obj in manifest} == {"raw", "evidence"}
        assert isinstance(manifest, tuple)
        assert all(
            "bucket" not in repr(x) and "original" not in repr(x) for x in (manifest, *manifest)
        )
        assert evidence_manifest(SimpleNamespace(info=session.info.copy())) is None
        with pytest.raises(AttributeError):
            manifest[0].identity = ()
    assert not outer.cache and not nested.cache and len(source.calls) == 3
    assert evidence_manifest(session) is None and set(session.info) == {"engine_settings"}
    assert not await verify_evidence_manifest(session, manifest)


@pytest.mark.asyncio
async def test_verification_reopens_exact_versions_once_and_bounds_concurrency(configured):
    session, source = configured
    with evidence_read_scope(session):
        for index in range(10):
            key = f"raw/{index}"
            await session.info["sec_exhibit_store"].read_raw(key, uri=_uri(key))
        manifest = evidence_manifest(session)
    initial = list(source.calls)
    with evidence_read_scope(session):
        assert await verify_evidence_manifest(session, manifest)
        assert await verify_evidence_manifest(session, manifest)
        assert evidence_manifest(session) == manifest
        assert 1 < source.peak <= 4 and source.open == 0
        assert sorted(source.calls) == sorted(initial * 2)
    source.value = b"changed"
    with evidence_read_scope(session):
        assert not await verify_evidence_manifest(session, manifest)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode", ["overflow", "entries", "unversioned", "ambiguous", "error", "namespace"]
)
async def test_any_partial_nested_capture_invalidates_entire_scope(configured, mode):
    session, source = configured
    with evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        await reader.read_raw("raw/a", uri=_uri("raw/a"))
        with evidence_read_scope(session, max_bytes=1 if mode == "overflow" else 32, max_entries=1):
            nested = session.info["sec_exhibit_store"]
            if mode == "entries":
                await nested.read_raw("raw/other", uri=_uri("raw/other"))
            if mode == "error":
                source.fail = "raw/b"
                with pytest.raises(RuntimeError):
                    await nested.read_raw("raw/b", uri=_uri("raw/b"))
            else:
                uri = {
                    "unversioned": _uri("raw/b", "null"),
                    "ambiguous": _uri("raw/b") + "&versionId=",
                    "namespace": _uri("raw/other"),
                }.get(mode, _uri("raw/b"))
                await nested.read_raw("raw/b", uri=uri)
        assert evidence_manifest(session) is None


@pytest.mark.asyncio
async def test_read_error_is_closed_sanitized_and_never_retried(configured):
    session, source = configured
    with evidence_read_scope(session):
        await session.info["sec_exhibit_store"].read_raw("raw/a", uri=_uri("raw/a"))
        manifest = evidence_manifest(session)
    source.fail = "raw/a"
    with evidence_read_scope(session):
        with pytest.raises(ValueError, match="^WORKBENCH_ACTIVITY_UNVERIFIED$") as failure:
            await verify_evidence_manifest(session, manifest)
        assert failure.value.__cause__ is None and failure.value.__suppress_context__
        assert evidence_manifest(session) is None
        assert not await verify_evidence_manifest(session, manifest)
        # A later mode can fall back to ordinary evidence reads. The failed
        # version stays unavailable for this whole request, even if recovered.
        source.fail = None
        with evidence_read_scope(session):
            store = session.info["sec_exhibit_store"]
            with pytest.raises(ValueError, match="^WORKBENCH_ACTIVITY_UNVERIFIED$"):
                await store.read_raw("raw/a", uri=_uri("raw/a"))
            assert len(source.calls) == 2
            assert await store.read_raw("raw/a", uri=_uri("raw/a", "v2")) == b"original"
    with evidence_read_scope(session):
        store = session.info["sec_exhibit_store"]
        assert await store.read_raw("raw/a", uri=_uri("raw/a")) == b"original"
    assert len(source.calls) == 4


@pytest.mark.asyncio
async def test_corrupt_manifests_and_foreign_stores_never_trigger_object_reads(configured):
    session, source = configured
    with evidence_read_scope(session):
        await session.info["sec_exhibit_store"].read_raw("raw/a", uri=_uri("raw/a"))
        manifest = evidence_manifest(session)
    entry = manifest[0]
    with evidence_read_scope(session):
        for bad in (
            ObjectManifest((entry, entry)),
            ObjectManifest((replace(entry, sha256="not-a-sha"),)),
            ObjectManifest((replace(entry, identity=("raw", "raw/a", _uri("raw/a", "null"))),)),
            ObjectManifest((replace(entry, identity=("raw", "raw/a", _uri("raw/b"))),)),
        ):
            assert not await verify_evidence_manifest(session, bad)
        session.info["engine_settings"] = session.info["engine_settings"].model_copy()
        assert not await verify_evidence_manifest(session, manifest)
    session.info["sec_exhibit_store"] = Store()
    with evidence_read_scope(session):
        assert evidence_manifest(session) is None
        assert not await verify_evidence_manifest(session, manifest)
    assert len(source.calls) == 1


def test_nested_store_replacement_taints_default_scope_even_after_restore(configured):
    session, _ = configured
    with evidence_read_scope(session):
        outer = session.info["sec_exhibit_store"]
        with evidence_read_scope(session, reuse_active=True):
            session.info["sec_exhibit_store"] = Store()
        session.info["sec_exhibit_store"] = outer
        assert evidence_manifest(session) is None


@pytest.mark.asyncio
async def test_large_original_does_not_block_other_slots(configured):
    session, source = configured
    with evidence_read_scope(session):
        for i in range(6):
            key = f"raw/{i}"
            await session.info["sec_exhibit_store"].read_raw(key, uri=_uri(key))
        manifest = evidence_manifest(session)
    fifth = asyncio.Event()
    read = source.read_raw
    started = []

    async def delayed(key, *, uri):
        started.append(key)
        if key == "raw/0":
            await asyncio.wait_for(fifth.wait(), 2)
        if key == "raw/4":
            fifth.set()
        return await read(key, uri=uri)

    source.read_raw = delayed
    with evidence_read_scope(session):
        assert await verify_evidence_manifest(session, manifest)
        assert evidence_manifest(session) == manifest
        assert len(set(started)) == len(started) == 6


@pytest.mark.asyncio
async def test_probe_failure_drains_other_slots_and_stops_dispatch(configured):
    session, source = configured
    with evidence_read_scope(session):
        for i in range(8):
            key = f"raw/{i}"
            await session.info["sec_exhibit_store"].read_raw(key, uri=_uri(key))
        manifest = evidence_manifest(session)
    source.calls.clear()
    source.fail = "raw/0"
    with evidence_read_scope(session):
        with pytest.raises(ValueError, match="^WORKBENCH_ACTIVITY_UNVERIFIED$"):
            await verify_evidence_manifest(session, manifest)
        assert source.open == 0 and len(source.calls) == 4
        assert evidence_manifest(session) is None


@pytest.mark.asyncio
async def test_cancellation_keeps_concurrent_failure_closed_in_same_request(configured):
    session, source = configured
    with evidence_read_scope(session):
        for key in ("raw/a", "raw/b"):
            await session.info["sec_exhibit_store"].read_raw(key, uri=_uri(key))
        manifest = evidence_manifest(session)

    async def interrupted(key, *, uri):
        await asyncio.sleep(0)
        if key == "raw/a":
            raise RuntimeError("original unavailable")
        raise asyncio.CancelledError

    read = source.read_raw
    source.read_raw = interrupted
    with evidence_read_scope(session):
        with pytest.raises(asyncio.CancelledError):
            await verify_evidence_manifest(session, manifest)
        assert evidence_manifest(session) is None
        source.read_raw = read
        reader = session.info["sec_exhibit_store"]
        assert not reader.pending
        for key in ("raw/a", "raw/b"):
            with pytest.raises(ValueError, match="^WORKBENCH_ACTIVITY_UNVERIFIED$"):
                await reader.read_raw(key, uri=_uri(key))
        assert len(source.calls) == 2


@pytest.mark.asyncio
async def test_cold_reader_reuses_one_daemon_and_manifest_keeps_four(configured):
    from nexus.market.object_store import _run_object_io, track_object_readers

    session, source = configured
    fetched = []

    def fetch(key, uri):
        fetched.append((key, uri))
        return b"original"

    async def read(key, *, uri):
        return await _run_object_io(fetch, key, uri)

    source.read_raw = read
    with track_object_readers() as cold, evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        for index in range(16):
            key = f"raw/{index}"
            assert await reader.read_raw(key, uri=_uri(key)) == b"original"
        manifest = evidence_manifest(session)
    with track_object_readers() as hot, evidence_read_scope(session):
        assert await verify_evidence_manifest(session, manifest)
    assert len(cold) == 1 and len(hot) == 4
    assert len(fetched) == 32 and len(set(fetched)) == 16
    for daemon in cold + hot:
        daemon.join(0.5)
        assert not daemon.is_alive()


@pytest.mark.asyncio
async def test_concurrent_or_nested_miss_fetches_exact_version_once_per_request(configured):
    session, source = configured
    key = "raw/one"
    with evidence_read_scope(session):
        outer = session.info["sec_exhibit_store"]
        with evidence_read_scope(session, max_entries=2):
            nested = session.info["sec_exhibit_store"]
            values = await asyncio.gather(
                outer.read_raw(key, uri=_uri(key)),
                nested.read_raw(key, uri=_uri(key)),
                nested.read_raw(key, uri=_uri(key)),
                nested.read_raw(key, uri=_uri(key, "v2")),
                outer.read_raw(key, uri=_uri(key, "v2")),
            )
            assert nested.bytes == 2 * len(source.value)
        assert values == [source.value] * 5
        assert len(source.calls) == 2 and outer.bytes == 2 * len(source.value)
        manifest = evidence_manifest(session)
        assert len(manifest) == 2
    source.value = b"modified"
    with evidence_read_scope(session):
        assert not await verify_evidence_manifest(session, manifest)
    assert len(source.calls) == 4


@pytest.mark.asyncio
async def test_cancelling_a_waiter_neither_stops_the_owner_nor_retries(configured):
    session, source = configured
    key = "raw/one"
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def read(key, *, uri):
        nonlocal calls
        calls += 1
        entered.set()
        await release.wait()
        return b"original"

    source.read_raw = read
    with evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        owner = asyncio.create_task(reader.read_raw(key, uri=_uri(key)))
        await asyncio.wait_for(entered.wait(), 1)
        waiter = asyncio.create_task(reader.read_raw(key, uri=_uri(key)))
        peer = asyncio.create_task(reader.read_raw(key, uri=_uri(key)))
        await asyncio.sleep(0)
        assert evidence_manifest(session) is None
        waiter.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        assert await owner == await peer == b"original"
        assert calls == 1 and not reader.pending
        assert evidence_manifest(session) is None


@pytest.mark.asyncio
async def test_concurrent_failed_fetch_never_replayed_by_waiter(configured):
    session, source = configured
    key = "raw/one"
    source.fail = key
    with evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        first, second = await asyncio.gather(
            reader.read_raw(key, uri=_uri(key)),
            reader.read_raw(key, uri=_uri(key)),
            return_exceptions=True,
        )
        assert isinstance(first, RuntimeError)
        assert isinstance(second, ValueError) and str(second) == "WORKBENCH_ACTIVITY_UNVERIFIED"
        assert not reader.pending and not reader.cache and len(source.calls) == 1
        assert evidence_manifest(session) is None


@pytest.mark.asyncio
async def test_manifest_reuses_sha_only_for_the_same_request_body(configured, monkeypatch):
    session, source = configured
    key = "raw/one"
    with evidence_read_scope(session):
        await session.info["sec_exhibit_store"].read_raw(key, uri=_uri(key))
        manifest = evidence_manifest(session)
    from nexus.workbench import evidence_read_scope as evidence

    calls = []
    sha = hashlib.sha256

    def digest(body):
        calls.append(len(body))
        return sha(body)

    monkeypatch.setattr(evidence, "hashlib", SimpleNamespace(sha256=digest))
    with evidence_read_scope(session):
        assert await verify_evidence_manifest(session, manifest)
        assert evidence_manifest(session) == manifest
        assert len(calls) == 1
        reader = session.info["sec_exhibit_store"]
        reader.cache[manifest[0].identity] = b"corrupt!"
        assert not await verify_evidence_manifest(session, manifest)
        assert len(calls) == 2
    with evidence_read_scope(session):
        assert await verify_evidence_manifest(session, manifest)
    assert len(source.calls) == len(calls) == 3


@pytest.mark.asyncio
async def test_parallel_scopes_cannot_borrow_another_requests_get(configured):
    session, source = configured
    second = SimpleNamespace(info=session.info.copy())
    with evidence_read_scope(session), evidence_read_scope(second):
        await asyncio.gather(
            *(
                operation.info["sec_exhibit_store"].read_raw("raw/a", uri=_uri("raw/a"))
                for operation in (session, second, session, second)
            )
        )
        assert len(source.calls) == 2
        assert evidence_manifest(session) == evidence_manifest(second)


@pytest.mark.asyncio
async def test_pending_probe_does_not_inherit_an_idle_read_worker(configured):
    import threading

    from nexus.market.object_store import _run_object_io
    from nexus.ops.pending_probe import bounded_probe

    session, source = configured
    workers = []

    async def read(key, *, uri):
        workers.append(await _run_object_io(threading.current_thread))
        return b"original"

    source.read_raw = read

    async def probe():
        with evidence_read_scope(session):
            for key in ("raw/a", "raw/b"):
                await session.info["sec_exhibit_store"].read_raw(key, uri=_uri(key))
            return workers[0] is not workers[1]

    assert await bounded_probe(probe, asyncio.timeout(2)) is True


@pytest.mark.asyncio
async def test_over_budget_concurrent_gets_still_use_the_uncached_path(configured):
    session, source = configured
    with evidence_read_scope(session, max_bytes=1):
        reader = session.info["sec_exhibit_store"]
        assert await asyncio.gather(
            reader.read_raw("raw/a", uri=_uri("raw/a")),
            reader.read_raw("raw/a", uri=_uri("raw/a")),
        ) == [source.value, source.value]
        assert len(source.calls) == 2 and not reader.cache and not reader.fetches
        assert evidence_manifest(session) is None


@pytest.mark.asyncio
async def test_owner_cancellation_fails_waiters_without_replaying(configured):
    session, source = configured
    started = asyncio.Event()
    calls = 0

    async def read(key, *, uri):
        nonlocal calls
        calls += 1
        started.set()
        await asyncio.sleep(2)
        return b"original"

    source.read_raw = read
    with evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        owner = asyncio.create_task(reader.read_raw("raw/a", uri=_uri("raw/a")))
        await asyncio.wait_for(started.wait(), 1)
        waiter = asyncio.create_task(reader.read_raw("raw/a", uri=_uri("raw/a")))
        await asyncio.sleep(0)
        owner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await owner
        with pytest.raises(ValueError, match="^WORKBENCH_ACTIVITY_UNVERIFIED$"):
            await asyncio.wait_for(waiter, 1)
        assert calls == 1 and not reader.fetches and not reader.pending
        assert evidence_manifest(session) is None


@pytest.fixture
def cold_group(configured, monkeypatch):
    from datetime import UTC, datetime
    from uuid import uuid4

    from nexus.agents import paper_context
    from nexus.research.artifact_read_scope import ArtifactRegistration
    from nexus.research.sec_index_storage import IndexArchiveBinding
    from nexus.workbench import history_versions

    session, source = configured
    now = datetime.now(UTC)
    group = tuple(
        IndexArchiveBinding(
            artifact_id=uuid4(),
            uri=_uri(f"raw/{n}"),
            sha256=hashlib.sha256(source.value).hexdigest(),
            byte_size=len(source.value),
        )
        for n in range(4)
    )
    records = {
        item.artifact_id: ArtifactRegistration(
            item.artifact_id,
            item.uri,
            item.sha256,
            item.byte_size,
            "application/json",
            "v1",
            "sec",
            now,
            now,
            now,
            now,
        )
        for item in group
    }
    monkeypatch.setattr(paper_context, "current_daily_sec_parses", lambda _: session)
    monkeypatch.setattr(history_versions, "inputs_supported", lambda _: True)
    return session, source, group, records, now


@pytest.mark.asyncio
async def test_one_cold_group_parallelizes_only_registered_originals(cold_group):
    from nexus.paper.history_seal import terminal_proof_read_scope
    from nexus.research.sec_index_storage import _original, _prefetch_index_originals

    session, source, group, registrations, now = cold_group
    with terminal_proof_read_scope(session), evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        for _ in range(2):
            await _prefetch_index_originals(session, reader, group, registrations, now)
            assert [await _original(reader, binding) for binding in group] == [source.value] * 4
        assert source.peak == 4 and len(source.calls) == len(evidence_manifest(session)) == 4
        bad = group[0].model_copy(update={"sha256": "0" * 64})
        with pytest.raises(ValueError, match="SEC_INDEX_ARTIFACT_INVALID"):
            await _original(reader, bad)
    source.value = b"tampered"
    with terminal_proof_read_scope(session), evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
            await _prefetch_index_originals(session, reader, group, registrations, now)
        assert not reader.pending and evidence_manifest(session) is None
        assert len(source.calls) > 4


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault", ["unbound", "future", "wrong_sha", "unversioned", "budget", "other_task", "pending"]
)
async def test_cold_prefetch_invalid_or_unsupported_group_uses_ordered_path(
    cold_group, monkeypatch, fault
):
    from datetime import timedelta

    from nexus.agents import paper_context
    from nexus.paper.history_seal import terminal_proof_read_scope
    from nexus.research.sec_index_storage import _prefetch_index_originals
    from nexus.workbench import evidence_read_scope as evidence

    session, source, group, records, at = cold_group
    key = group[-1].artifact_id
    if fault == "unbound":
        del records[key]
    elif fault == "future":
        records[key] = replace(records[key], available_at=at + timedelta(seconds=1))
    elif fault == "wrong_sha":
        records[key] = replace(records[key], sha256="0" * 64)
    elif fault == "unversioned":
        uri = group[-1].uri.split("?")[0]
        records[key] = replace(records[key], uri=uri)
        group = (*group[:-1], group[-1].model_copy(update={"uri": uri}))
    elif fault == "other_task":
        monkeypatch.setattr(paper_context, "current_daily_sec_parses", lambda _: None)
    elif fault == "pending":
        monkeypatch.setattr(evidence, "pending_probe", SimpleNamespace(get=lambda: object()))
    with (
        terminal_proof_read_scope(session),
        evidence_read_scope(session, max_entries=3 if fault == "budget" else 4),
    ):
        reader = session.info["sec_exhibit_store"]
        await _prefetch_index_originals(session, reader, group, records, at)
        assert source.calls == []


@pytest.mark.asyncio
async def test_cold_prefetch_does_not_retry_failed_version(cold_group):
    from nexus.paper.history_seal import terminal_proof_read_scope
    from nexus.research.sec_index_storage import _original, _prefetch_index_originals

    session, source, group, records, at = cold_group
    source.fail = "raw/0"
    with terminal_proof_read_scope(session), evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
            await _prefetch_index_originals(session, reader, group, records, at)
        with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
            await _original(reader, group[0])
        assert source.calls.count(("raw/0", group[0].uri)) == 1
        assert not reader.pending and not reader.fetches and evidence_manifest(session) is None


@pytest.mark.asyncio
async def test_cold_group_workers_are_bounded_retired_and_request_local(cold_group):
    from nexus.market.object_store import _run_object_io, track_object_readers
    from nexus.paper.history_seal import terminal_proof_read_scope
    from nexus.workbench.evidence_read_scope import prefetch_bound_originals

    session, source, group, _, _ = cold_group
    visited = []

    async def read(key, *, uri):
        visited.append((key, uri))
        return await _run_object_io(lambda: source.value)

    source.read_raw = read
    previous = []
    for _ in range(2):
        with (
            track_object_readers() as workers,
            terminal_proof_read_scope(session),
            evidence_read_scope(session),
        ):
            reader = session.info["sec_exhibit_store"]
            for batch in range(6):
                bindings = tuple(
                    (_uri(f"raw/{batch}/{i}"), item.sha256, item.byte_size)
                    for i, item in enumerate(group)
                )
                await prefetch_bound_originals(session, reader, bindings)
            assert len(evidence_manifest(session)) == 24
            assert len(workers) == 4 and not set(previous).intersection(workers)
        for thread in workers:
            thread.join(0.5)
            assert not thread.is_alive()
        previous = workers
    assert len(visited) == 48 and len(set(visited)) == 24


@pytest.mark.asyncio
async def test_cold_group_scope_invalidated_during_fetch_is_never_published(
    cold_group, monkeypatch
):
    from nexus.paper.history_seal import terminal_proof_read_scope
    from nexus.research.sec_index_storage import _prefetch_index_originals
    from nexus.workbench import history_versions

    session, source, group, records, at = cold_group
    monkeypatch.setattr(history_versions, "inputs_supported", lambda _: not source.calls)
    with terminal_proof_read_scope(session), evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
            await _prefetch_index_originals(session, reader, group, records, at)
        assert not reader.pending and not reader.fetches and evidence_manifest(session) is None


@pytest.mark.asyncio
async def test_cold_group_cancelled_during_fetch_closes_and_never_replays(cold_group):
    from nexus.paper.history_seal import terminal_proof_read_scope
    from nexus.research.sec_index_storage import _original, _prefetch_index_originals

    session, source, group, records, at = cold_group
    started = asyncio.Event()

    async def read(key, *, uri):
        source.calls.append((key, uri))
        if len(source.calls) == 4:
            started.set()
        await asyncio.Event().wait()

    source.read_raw = read
    with terminal_proof_read_scope(session), evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        task = asyncio.create_task(_prefetch_index_originals(session, reader, group, records, at))
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not reader.pending and not reader.fetches and evidence_manifest(session) is None
        for item in group:
            with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
                await _original(reader, item)
        assert len(source.calls) == 4


@pytest.mark.asyncio
async def test_observation_source_group_requires_current_registrations_without_extra_sql(
    cold_group,
):
    from unittest.mock import AsyncMock

    from nexus.paper.history_seal import terminal_proof_read_scope
    from nexus.research.artifact_read_scope import artifact_read_scope, read_artifacts
    from nexus.research.current_identity_storage import _binding, _prefetch_identity_originals
    from sqlalchemy.ext.asyncio import AsyncSession

    configured_session, source, _, records, now = cold_group
    values = {row.uri: str(i).encode() for i, row in enumerate(records.values())}
    rows = [
        replace(row, byte_size=1, sha256=hashlib.sha256(values[row.uri]).hexdigest())
        for row in records.values()
    ]
    bindings = tuple(_binding(row) for row in rows)

    async def read(key, *, uri):
        source.calls.append(key)
        return values[uri]

    source.read_raw = read
    async with AsyncSession(info=configured_session.info) as session:
        session.scalars = AsyncMock(return_value=rows)
        with (
            terminal_proof_read_scope(session),
            evidence_read_scope(session),
            artifact_read_scope(session),
        ):
            reader = session.info["sec_exhibit_store"]
            await _prefetch_identity_originals(session, reader, bindings, now)
            assert not source.calls
            await read_artifacts(session, (item.sha256 for item in bindings))
            bad = (*bindings[:-1], bindings[-1].model_copy(update={"source": "unexpected"}))
            await _prefetch_identity_originals(session, reader, bad, now)
            assert not source.calls
            await _prefetch_identity_originals(session, reader, bindings, now)
            assert len(source.calls) == len(evidence_manifest(session)) == 4
            session.scalars.assert_awaited_once()


@pytest.mark.asyncio
async def test_checked_receipt_group_revalidates_every_receipt_and_cutoff(cold_group, monkeypatch):
    from datetime import timedelta
    from unittest.mock import AsyncMock, Mock

    from nexus.paper.history_seal import terminal_proof_read_scope
    from nexus.research import observation_identity_storage as storage

    session, source, _, records, now = cold_group
    source.value = b'{"source_url":"different"}'
    receipts = [
        replace(
            row,
            schema_version=storage.RECEIPT_SCHEMA,
            byte_size=len(source.value),
            sha256=hashlib.sha256(source.value).hexdigest(),
        )
        for row in records.values()
    ]
    stale = [replace(receipts[0], observed_at=now + timedelta(seconds=1)), *receipts[1:]]
    session.scalars = AsyncMock(side_effect=[receipts, [], receipts, [], stale])
    document = SimpleNamespace(issuer_cik="0000000001")
    parse = Mock(wraps=storage.parse_identity_source)
    monkeypatch.setattr(storage, "parse_identity_source", parse)
    with terminal_proof_read_scope(session), evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        for _ in range(2):
            await storage._check_known_sources(session, reader, document, now)
        assert len(source.calls) == 4 and source.peak == 4 and parse.call_count == 8
        with pytest.raises(ValueError, match="RESEARCH_IDENTITY_ARTIFACT_INVALID"):
            await storage._check_known_sources(session, reader, document, now)
        assert len(source.calls) == 4


@pytest.mark.asyncio
async def test_grouped_identity_documents_verify_exact_versions_and_never_retry(cold_group):
    from nexus.paper.history_seal import terminal_proof_read_scope
    from nexus.workbench.evidence_read_scope import prefetch_bound_originals

    session, source, group, _, _ = cold_group
    bindings = tuple((_uri(f"evidence/{i}"), b.sha256, b.byte_size) for i, b in enumerate(group))
    with terminal_proof_read_scope(session), evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        await prefetch_bound_originals(session, reader, bindings)
        assert not source.calls
        await prefetch_bound_originals(session, reader, bindings, kind="evidence")
        assert source.peak == 4
        for i, (uri, _, _) in enumerate(bindings):
            assert await reader.read_evidence(f"evidence/{i}", uri=uri) == b"original"
        assert len(source.calls) == len(evidence_manifest(session)) == 4
    source.fail = "evidence/0"
    with terminal_proof_read_scope(session), evidence_read_scope(session):
        reader = session.info["sec_exhibit_store"]
        with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
            await prefetch_bound_originals(session, reader, bindings, kind="evidence")
        with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
            await reader.read_evidence(source.fail, uri=bindings[0][0])
        assert source.calls.count((source.fail, bindings[0][0])) == 2
        assert evidence_manifest(session) is None
