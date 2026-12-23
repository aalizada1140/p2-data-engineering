"""Pure event-time windowing, watermark and lateness logic.

This module deliberately has no Kafka, database, pandas or environment
dependencies, so every rule here can be unit tested without a running broker.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass

# Student ID mod 3 -> (window size in seconds, allowed lateness in seconds).
# The table is copied verbatim from the project brief.
PARAMETERS_BY_REMAINDER: dict[int, tuple[int, int]] = {
    0: (30, 10),
    1: (60, 30),
    2: (120, 60),
}


@dataclass(frozen=True, slots=True)
class Window:
    """A half-open tumbling window [start_ms, end_ms)."""

    start_ms: int
    end_ms: int


@dataclass(frozen=True, slots=True)
class WindowAggregate:
    """The complete aggregate for one entity and one window."""

    event_count: int
    value_sum: float
    value_avg: float


def parameters_for_student_id(student_id: str) -> tuple[int, int]:
    """Return (window_seconds, lateness_seconds) for a student ID.

    The remainder is taken over the decimal digits of the ID; letters such as
    an ``M`` prefix carry no numeric value and are ignored.
    """

    digits = "".join(character for character in student_id if character.isdigit())
    if not digits:
        raise ValueError(f"student ID {student_id!r} contains no digits")
    remainder = int(digits) % 3
    return PARAMETERS_BY_REMAINDER[remainder]


def assign_window(event_ts_ms: int, window_size_ms: int) -> Window:
    """Assign an event timestamp to the tumbling window that contains it."""

    if window_size_ms <= 0:
        raise ValueError("window_size_ms must be positive")
    start_ms = (event_ts_ms // window_size_ms) * window_size_ms
    return Window(start_ms=start_ms, end_ms=start_ms + window_size_ms)


def watermark_ms(max_event_ts_ms: int, allowed_lateness_ms: int) -> int:
    """Watermark: the newest event time seen, shifted back by the allowance."""

    if allowed_lateness_ms < 0:
        raise ValueError("allowed_lateness_ms must not be negative")
    return max_event_ts_ms - allowed_lateness_ms


def window_closes_at_ms(window: Window, allowed_lateness_ms: int) -> int:
    """The newest observed event time at which this window becomes closed.

    Once an event with timestamp T is observed, the watermark is
    ``T - allowed_lateness``.  The window closes when the watermark reaches its
    end, i.e. when ``T >= window.end + allowed_lateness``.
    """

    if allowed_lateness_ms < 0:
        raise ValueError("allowed_lateness_ms must not be negative")
    return window.end_ms + allowed_lateness_ms


def is_window_closed(
    window: Window,
    max_event_ts_ms: int,
    allowed_lateness_ms: int,
) -> bool:
    """Whether a window has already closed given the newest observed event time."""

    return watermark_ms(max_event_ts_ms, allowed_lateness_ms) >= window.end_ms


def aggregate_values(values: Iterable[float]) -> WindowAggregate:
    """Compute count, sum and average for the values of one window."""

    materialised = list(values)
    if not materialised:
        raise ValueError("cannot aggregate an empty window")
    event_count = len(materialised)
    value_sum = math.fsum(materialised)
    return WindowAggregate(
        event_count=event_count,
        value_sum=value_sum,
        value_avg=value_sum / event_count,
    )
