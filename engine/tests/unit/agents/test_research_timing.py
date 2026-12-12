"""Claim-relative native timings must not confer any response or billing facts."""

import asyncio
from types import SimpleNamespace

import pytest
from nexus.agents import research_timing as timing
from nexus.ops.research_budget_diagnostic import timing_metadata


@pytest.mark.asyncio
async def test_offsets_use_one_anchor_and_ignore_late_events(monkeypatch):
    now = 101.0
    clock = SimpleNamespace(time=lambda: now)
    monkeypatch.setattr(timing, "asyncio", SimpleNamespace(get_running_loop=lambda: clock))
    wake = asyncio.Event()

    async def late():
        await wake.wait()
        timing.mark("terminal_seen")

    with timing.observe_claim(100.0):
        now = 102.5
        with timing.observe_stage(1):
            timing.mark("first_body_chunk")
            pending = asyncio.create_task(late())
            now = 103.0
            timing.mark("first_body_chunk")
        now = 104.0
        with timing.observe_stage(2):
            wake.set()
            await pending
            timing.mark("send_started")
        trace = timing.native_timeline().model_dump()
        assert trace["preparation"] == {"executor_entered": 1000}
        assert trace["research"] == {
            "invocation": 2500,
            "first_body_chunk": 2500,
            "invocation_finished": 3000,
        }
        assert trace["critique"]["send_started"] == 4000
        assert "terminal_seen" not in trace["critique"]
    assert timing.native_timeline() is None


@pytest.mark.asyncio
async def test_parallel_claims_do_not_share_marks_on_cancellation():
    async def capture(step):
        with timing.observe_claim(asyncio.get_running_loop().time()):
            with pytest.raises(asyncio.CancelledError), timing.observe_stage(1):
                timing.mark(step)
                await asyncio.sleep(0)
                raise asyncio.CancelledError
            return timing.native_timeline().model_dump()["research"]

    left, right = await asyncio.gather(capture("send_started"), capture("terminal_seen"))
    assert set(left) == {"invocation", "send_started", "invocation_finished"}
    assert set(right) == {"invocation", "terminal_seen", "invocation_finished"}


def test_legacy_output_has_no_inferred_timing():
    assert timing_metadata([SimpleNamespace(payload={"reason": "model_usage_uncertain"})]) == {
        "stage_timings": {},
        "failure_diagnostic": None,
    }


@pytest.mark.parametrize(
    "invalid",
    [
        {"research": {"send_started": -1}},
        {"research": {"headers_received": False}},
        {"research": {"terminal_seen": "private-canary"}},
        {"research": {"private-canary": 1}},
        {"private-canary": {"first_event": 1}},
    ],
)
def test_reader_rejects_untrusted_timing_without_echo(invalid):
    with pytest.raises(ValueError, match="^DIAGNOSTIC_TIMING_INVALID$"):
        timing_metadata([SimpleNamespace(payload={"native_timeline_ms": invalid})])
