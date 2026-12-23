"""The validated event shape shared by the simulator and the consumer."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Event:
    """A validated input event.

    Timestamps are integer milliseconds since the Unix epoch so that event-time
    arithmetic stays exact and independent of the database timestamp type.
    """

    event_id: str
    entity_id: str
    event_ts_ms: int
    value: float
