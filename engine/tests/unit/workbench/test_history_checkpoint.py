"""Only completed, current, private checkpoints survive a process boundary."""

import os

import pytest
from nexus.settings import EngineSettings
from nexus.workbench import history_checkpoint as cache

REV = "a" * 40


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(cache, "gettempdir", lambda: str(tmp_path))
    return cache.checkpoint(
        EngineSettings(release_revision=REV, engine_hmac_current_secret="fixture-one"), REV
    )


def test_only_latest_completed_publisher_and_consume_before_reuse(store):
    assert store is not None
    first, body = store.begin()
    assert body is None
    newer, body = store.begin()
    assert body is None
    assert not store.publish(first, b"stale")
    assert store.publish(newer, b"current")
    interrupted, body = store.begin()
    assert body == b"current"
    latest, body = store.begin()
    assert body is None
    assert not store.publish(interrupted, b"late")
    assert store.publish(latest, b"final")
    assert not store.publish(latest, b"again")
    assert store.begin()[1] == b"final"


def test_no_revision_or_key_no_checkpoint():
    assert cache.checkpoint(EngineSettings(), None) is None
    assert cache.checkpoint(EngineSettings(release_revision=REV), REV) is None
    assert (
        cache.checkpoint(
            EngineSettings(release_revision=REV, engine_hmac_current_secret="fixture"), "b" * 40
        )
        is None
    )


def test_bad_signature_changed_key_release_or_oversize(store, tmp_path):
    def save():
        ticket, _ = store.begin()
        assert store.publish(ticket, b"proof")

    save()
    file = next(p for p in tmp_path.rglob("*") if p.is_file() and b"proof" in p.read_bytes())
    assert file.stat().st_mode & 0o777 == 0o600
    assert file.parent.stat().st_mode & 0o777 == 0o700
    file.write_bytes(file.read_bytes().replace(b"proof", b"bogus"))
    assert store.begin()[1] is None
    for rev, secret in ((REV, "fixture-two"), ("b" * 40, "fixture-one")):
        save()
        changed = cache.checkpoint(
            EngineSettings(release_revision=rev, engine_hmac_current_secret=secret), rev
        )
        assert changed.begin()[1] is None
    ticket, _ = store.begin()
    assert not store.publish(ticket, b"x" * (cache.MAX_BYTES + 1))
    assert store.begin()[1] is None


def test_unsafe_path_never_reads_or_writes_target(store, tmp_path):
    ticket, _ = store.begin()
    assert store.publish(ticket, b"proof")
    file = next(p for p in tmp_path.rglob("*") if p.is_file() and b"proof" in p.read_bytes())
    outside = tmp_path / "untouched"
    outside.write_bytes(b"unrelated")
    file.unlink()
    file.symlink_to(outside)
    assert store.begin()[1] is None
    assert outside.read_bytes() == b"unrelated"
    file.unlink(missing_ok=True)
    os.link(outside, file)
    assert store.begin()[1] is None
    assert outside.read_bytes() == b"unrelated"
    file.parent.chmod(0o755)
    assert store.begin() == (None, None)


def test_lock_conflict_revokes_inflight_writer_and_old_reader_cannot_revoke_newer(store):
    ticket, _ = store.begin()
    with cache._private_directory():
        assert store.begin() == (None, None)
    assert not store.publish(ticket, b"old")
    current, old = store.begin()
    assert old is None and store.publish(current, b"current")
    assert store.current(current)
    newer, body = store.begin()
    assert body == b"current" and not store.current(current)
    assert store.publish(newer, b"newer")
    store.revoke(current)
    assert store.current(newer)
    store.revoke(newer)
    assert not store.current(newer)
    assert store.begin()[1] is None


def test_failed_publication_leaves_no_borrowable_result(store, monkeypatch):
    ticket, _ = store.begin()

    def fail(*args, **kwargs):
        raise OSError

    with monkeypatch.context() as scope:
        scope.setattr(cache.os, "replace", fail)
        assert not store.publish(ticket, b"incomplete")
    assert store.begin()[1] is None


def test_partial_change_requires_all_owners_and_full_read():
    from dataclasses import replace
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from nexus.workbench.evidence_read_scope import ObjectManifest
    from nexus.workbench.history_delta import _affected, _Witness
    from nexus.workbench.history_versions import Versions

    now = datetime.now(UTC)
    first, second, one, two, other = [uuid4() for _ in range(5)]
    v = Versions(b"old", now, 10, None, None, b"shared", {one: "a", two: "b"})
    prior = _Witness(
        uuid4(),
        b"settings",
        now,
        v,
        ObjectManifest(),
        frozenset([first, second]),
        frozenset(),
        frozenset(),
        frozenset(),
        {one: first, two: second},
        {first: frozenset([one]), second: frozenset([two])},
    )
    changed = replace(v, fingerprint=b"changed", events={one: "c", two: "b"})
    assert _affected(prior, changed, now, allow_partial=False) is None
    assert _affected(prior, changed, now, allow_partial=True) == {first}
    assert _affected(prior, replace(changed, events={one: "a"}), now, allow_partial=True) == {
        second
    }
    assert _affected(prior, replace(changed, events={two: "d"}), now, allow_partial=True) == {
        first,
        second,
    }
    for bad in (
        replace(changed, events={other: "new"}),
        replace(changed, shared=b"other"),
        replace(changed, xid=9),
        replace(changed, clock=now - timedelta(seconds=1)),
    ):
        assert _affected(prior, bad, now, allow_partial=True) is None
    for expired in (replace(v, next_read=now), replace(v, next_clock=now)):
        assert _affected(replace(prior, versions=expired), changed, now, allow_partial=True) is None


def test_conflict_during_recovery_and_stale_revocation(store, monkeypatch):
    with cache._private_directory():
        assert store.begin() == (None, None)
    replace_file = cache._replace

    def raced(directory, body):
        assert store.begin() == (None, None)
        replace_file(directory, body)

    with monkeypatch.context() as scope:
        scope.setattr(cache, "_replace", raced)
        old, body = store.begin()
        assert old and not body
    assert not store.publish(old, b"late")
    current, body = store.begin()
    assert not body and store.publish(current, b"new")
    with cache._private_directory():
        store.revoke(old)
    assert store.current(current)
