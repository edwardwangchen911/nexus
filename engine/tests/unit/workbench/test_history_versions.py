from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from nexus.workbench.history_versions import Versions, _stamp


def test_read_and_database_time_boundaries_and_wrap():
    now = datetime(2026, 1, 2, tzinfo=UTC)
    tick = timedelta(microseconds=1)
    version = Versions(b"a", now, 5, now + tick, now + tick)
    assert version.unchanged(version, now)
    assert not version.unchanged(version, now + tick)
    assert not replace(version, clock=now + tick).unchanged(version, now)
    assert not replace(version, clock=now - tick).unchanged(version, now)
    assert not replace(version, xid=4).unchanged(version, now)
    assert not replace(version, xid=5 + 2**31).unchanged(version, now)
    assert not replace(version, fingerprint=b"b").unchanged(version, now)


def test_relation_names_are_not_sql():
    with pytest.raises(ValueError):
        _stamp('jobs" --')
