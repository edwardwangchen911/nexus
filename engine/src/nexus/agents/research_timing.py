"""Local observations only. All offsets use the existing monotonic claim anchor."""

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Annotated, Literal

from pydantic import Field, RootModel

type Section = Literal["preparation", "research", "critique", "synthesis"]
type Step = Literal[
    "executor_entered",
    "route_checked",
    "handler_entered",
    "qualified",
    "pool_ready",
    "inputs_ready",
    "protocol_installed",
    "invocation",
    "authorization_started",
    "authorized",
    "pre_send_started",
    "pre_send_returned",
    "fence_started",
    "fence_acquired",
    "send_started",
    "headers_received",
    "first_body_chunk",
    "first_event",
    "terminal_seen",
    "stream_wait_ended",
    "client_cleanup_returned",
    "invocation_finished",
]
Millis = Annotated[int, Field(strict=True, ge=0)]
type Offsets = dict[Step, Millis]


class NativeTimeline(RootModel[dict[Section, Offsets]]):
    """An absent observation is unknown. Neither bytes nor timing prove usage."""


@dataclass
class _Span:
    start: float
    points: Offsets
    sections: dict[Section, Offsets]
    active: bool = True


_SPAN: ContextVar[_Span | None] = ContextVar("native_research_span", default=None)


@contextmanager
def _observe(span: _Span) -> Iterator[None]:
    token = _SPAN.set(span)
    try:
        yield
    finally:
        # A cancelled transport can outlive its caller with a copied context.
        span.active = False
        _SPAN.reset(token)


@contextmanager
def observe_claim(start: float) -> Iterator[None]:
    points: Offsets = {}
    with _observe(_Span(start, points, {"preparation": points})):
        mark("executor_entered")
        yield


@contextmanager
def observe_stage(number: int) -> Iterator[None]:
    parent = _SPAN.get()
    names: tuple[Section, ...] = ("research", "critique", "synthesis")
    if parent is None or not parent.active or not 1 <= number <= len(names):
        yield
        return
    points: Offsets = {}
    parent.sections[names[number - 1]] = points
    with _observe(_Span(parent.start, points, parent.sections)):
        mark("invocation")
        try:
            yield
        finally:
            mark("invocation_finished")


def mark(step: Step) -> None:
    span = _SPAN.get()
    if span is not None and span.active and step not in span.points:
        span.points[step] = max(0, int((asyncio.get_running_loop().time() - span.start) * 1000))


def native_timeline() -> NativeTimeline | None:
    span = _SPAN.get()
    if span is None or not span.active:
        return None
    return NativeTimeline.model_validate(span.sections)
