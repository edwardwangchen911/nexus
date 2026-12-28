from datetime import UTC, datetime

from nexus.paper.sec_capture_close import stop_is_ordered


def test_capture_close_needs_ordered_same_instance_stop():
    started = datetime(2026, 12, 7, 16, tzinfo=UTC)
    claim = datetime(2026, 12, 7, 17, tzinfo=UTC)
    heartbeat = datetime(2026, 12, 8, 2, tzinfo=UTC)
    stopped = datetime(2026, 12, 8, 3, tzinfo=UTC)
    recorded = datetime(2026, 12, 8, 4, tzinfo=UTC)

    assert stop_is_ordered(started, claim, heartbeat, stopped, recorded)
    assert not stop_is_ordered(started, claim, heartbeat, heartbeat, recorded)
    assert not stop_is_ordered(started, claim, heartbeat, stopped, stopped)
    assert not stop_is_ordered(started, claim, claim, stopped, recorded)
