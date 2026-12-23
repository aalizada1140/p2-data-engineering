"""Validation rules for raw Kafka payloads.

Every rejection returns one or more machine-readable reasons so the consumer can
store them next to the raw payload in the dead-letter table.  This module is
pure and has no Kafka or database dependency.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass

from app.events import Event

# Sanity bounds for event timestamps: 2000-01-01 .. 2100-01-01 in epoch ms.
MIN_EVENT_TS_MS = 946_684_800_000
MAX_EVENT_TS_MS = 4_102_444_800_000
MAX_ID_LENGTH = 128


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """Result of validating one raw payload."""

    event: Event | None
    reasons: tuple[str, ...]

    @property
    def is_valid(self) -> bool:
        return self.event is not None


def payload_text(payload: bytes) -> str:
    """Decode a payload for storage, never failing on bad UTF-8."""

    return payload.decode("utf-8", errors="replace")


def validate_payload(payload: bytes) -> ValidationResult:
    """Validate raw bytes against the event schema.

    Required fields:

    * ``event_id``: non-empty string, at most 128 characters, unique per event
    * ``entity_id``: non-empty string, at most 128 characters
    * ``event_ts``: integer milliseconds since the Unix epoch, inside the
      sanity range above
    * ``value``: finite JSON number (booleans are rejected)

    Unknown extra fields are ignored.
    """

    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError:
        return ValidationResult(None, ("invalid_utf8",))

    try:
        document = json.loads(text)
    except (json.JSONDecodeError, RecursionError):
        return ValidationResult(None, ("invalid_json",))

    if not isinstance(document, dict):
        return ValidationResult(None, ("not_a_json_object",))

    reasons: list[str] = []

    event_id = document.get("event_id")
    if "event_id" not in document:
        reasons.append("missing_event_id")
    elif (
        not isinstance(event_id, str)
        or not event_id
        or len(event_id) > MAX_ID_LENGTH
    ):
        reasons.append("invalid_event_id")

    entity_id = document.get("entity_id")
    if "entity_id" not in document:
        reasons.append("missing_entity_id")
    elif (
        not isinstance(entity_id, str)
        or not entity_id
        or len(entity_id) > MAX_ID_LENGTH
    ):
        reasons.append("invalid_entity_id")

    event_ts = document.get("event_ts")
    if "event_ts" not in document:
        reasons.append("missing_event_ts")
    elif isinstance(event_ts, bool) or not isinstance(event_ts, int):
        reasons.append("invalid_event_ts")
    elif not MIN_EVENT_TS_MS <= event_ts <= MAX_EVENT_TS_MS:
        reasons.append("event_ts_out_of_range")

    value = document.get("value")
    if "value" not in document:
        reasons.append("missing_value")
    elif isinstance(value, bool) or not isinstance(value, (int, float)):
        reasons.append("invalid_value")
    elif not math.isfinite(float(value)):
        reasons.append("non_finite_value")

    if reasons:
        return ValidationResult(None, tuple(reasons))

    # The checks above guarantee the types, but the explicit casts keep the
    # dataclass fields exactly as annotated.
    return ValidationResult(
        event=Event(
            event_id=str(event_id),
            entity_id=str(entity_id),
            event_ts_ms=int(event_ts),
            value=float(value),
        ),
        reasons=(),
    )
