"""Clean monitor succession retains only the original restricted hold contract."""

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from nexus.paper.host_probe_state import MonitorReplacement


@pytest.mark.parametrize("research", [False, True])
def test_stopped_natural_holds_require_complete_restricted_source(research):
    source = MonitorReplacement(
        uuid4(),
        "worker",
        "version",
        "digest",
        exited_at=datetime(2026, 12, 12, tzinfo=UTC),
        sealed_history="s" * 64,
        clean_stop=None if research else "c" * 64,
        source_is_research=research,
        source_exit_hash="e" * 64 if research else None,
    )
    assert source.allows_proven_natural_monitor_holds
    for missing in ("exited_at", "sealed_history"):
        assert not source._replace(**{missing: None}).allows_proven_natural_monitor_holds
    assert not source._replace(source_is_research=not research).allows_proven_natural_monitor_holds
    if research:
        assert not source._replace(source_exit_hash=None).allows_proven_natural_monitor_holds
    else:
        assert not source._replace(clean_stop=None).allows_proven_natural_monitor_holds
