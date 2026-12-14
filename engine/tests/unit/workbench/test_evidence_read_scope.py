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
