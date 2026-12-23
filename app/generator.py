"""Deterministic event simulator with reproducible fault injection.

The simulator produces events in event-time order, then injects faults into
that event stream with a seeded RNG.  Faulty events are delayed by removing
them from their original position and releasing them later, after newer events
of the same entity have been published.  This is what makes an event both
out-of-order and late with respect to its entity's event-time watermark.

All randomness comes from ``ReplaySettings.seed``; with the same settings the
payload bytes, publish times and ordering are identical on every run.
"""

from __future__ import annotations

import bisect
import hashlib
import json
import math
import random
from dataclasses import dataclass
from pathlib import Path

from app.events import Event
from app.windowing import assign_window


@dataclass(frozen=True, slots=True)
class ReplaySettings:
    seed: int
    start_ts_ms: int
    horizon_seconds: int
    entities: tuple[str, ...]
    events_per_entity_per_second: int
    window_size_ms: int
    allowed_lateness_ms: int
    malformed_fraction: float
    late_fraction: float
    late_beyond_share: float


@dataclass(frozen=True, slots=True)
class ReplayRecord:
    """One line of the replay file.

    ``message_id`` is the stable source identity of the message.  It is written
    to the replay file and sent as a Kafka header for every message, including
    malformed ones, so that dead letters stay idempotent even when the same
    deterministic stream is replayed at new Kafka offsets.  ``source`` is
    generator metadata used by tests; it is deliberately not written to the
    replay file.
    """

    publish_at_ms: int
    message_id: str
    key: str
    payload: str
    event_ts_ms: int
    source: str


@dataclass(frozen=True, slots=True)
class ReplayStats:
    total_messages: int
    valid_events: int
    malformed: int
    late: int
    late_within_allowance: int
    late_after_allowance: int
    earliest_event_ts_ms: int
    latest_event_ts_ms: int


@dataclass(frozen=True, slots=True)
class ReplayPlan:
    records: tuple[ReplayRecord, ...]
    stats: ReplayStats


def _validate_settings(settings: ReplaySettings) -> None:
    if settings.horizon_seconds <= 0:
        raise ValueError("horizon_seconds must be positive")
    if not settings.entities:
        raise ValueError("at least one entity is required")
    if len(set(settings.entities)) != len(settings.entities):
        raise ValueError("entity IDs must be unique")
    if settings.events_per_entity_per_second < 1:
        raise ValueError("events_per_entity_per_second must be at least 1")
    if settings.window_size_ms <= 0:
        raise ValueError("window_size_ms must be positive")
    if settings.allowed_lateness_ms < 0:
        raise ValueError("allowed_lateness_ms must not be negative")
    for name, value in (
        ("malformed_fraction", settings.malformed_fraction),
        ("late_fraction", settings.late_fraction),
        ("late_beyond_share", settings.late_beyond_share),
    ):
        if not 0.0 <= value <= 1.0:
            raise ValueError(f"{name} must be between 0 and 1")
    if settings.malformed_fraction + settings.late_fraction >= 1.0:
        raise ValueError(
            "malformed_fraction + late_fraction must be less than 1 "
            "so that normal events remain to act as anchors"
        )


def _share_count(total: int, fraction: float) -> int:
    """Round a fault share up so a non-zero share always injects a fault.

    The brief requires at least 5% late and at least 1% malformed events with
    the default settings.  ``ceil`` guarantees the lower bound instead of
    silently rounding a small stream down to zero.
    """

    if fraction <= 0.0 or total == 0:
        return 0
    return min(total, max(1, math.ceil(total * fraction)))


def generate_base_events(settings: ReplaySettings) -> list[Event]:
    """Generate correct events in non-decreasing event-time order."""

    rng = random.Random(settings.seed)
    events: list[Event] = []
    sequence = 0
    entity_count = len(settings.entities)
    for second in range(settings.horizon_seconds):
        for sub_second in range(settings.events_per_entity_per_second):
            event_ts_ms = (
                settings.start_ts_ms
                + second * 1000
                + (sub_second * 1000) // settings.events_per_entity_per_second
            )
            for entity_index, entity_id in enumerate(settings.entities):
                # A slowly changing signal plus seeded noise.  Both the sine
                # phase and the noise draw are part of the deterministic stream.
                phase = second / 600.0 + entity_index / entity_count
                value = (
                    50.0
                    + 10.0 * math.sin(2.0 * math.pi * phase)
                    + rng.gauss(0.0, 2.0)
                )
                events.append(
                    Event(
                        event_id=f"evt-{sequence:08d}",
                        entity_id=entity_id,
                        event_ts_ms=event_ts_ms,
                        value=round(value, 3),
                    )
                )
                sequence += 1
    return events


def _valid_payload(event: Event) -> str:
    return json.dumps(
        {
            "event_id": event.event_id,
            "entity_id": event.entity_id,
            "event_ts": event.event_ts_ms,
            "value": event.value,
        },
        separators=(",", ":"),
        allow_nan=False,
    )


def _malformed_payload(event: Event, variant: int) -> str:
    """Return one of a fixed set of malformed payload shapes."""

    document = {
        "event_id": event.event_id,
        "entity_id": event.entity_id,
        "event_ts": event.event_ts_ms,
        "value": event.value,
    }

    if variant == 0:  # syntactically broken JSON
        return _valid_payload(event)[:-5]
    if variant == 1:  # missing required field
        document.pop("value")
        return json.dumps(document, separators=(",", ":"))
    if variant == 2:  # numeric field has the wrong type
        document["value"] = "not-a-number"
        return json.dumps(document, separators=(",", ":"))
    if variant == 3:  # timestamp has the wrong type
        document["event_ts"] = str(event.event_ts_ms)
        return json.dumps(document, separators=(",", ":"))
    if variant == 4:  # empty entity id
        document["entity_id"] = ""
        return json.dumps(document, separators=(",", ":"))
    if variant == 5:  # timestamp outside the accepted range
        document["event_ts"] = -1
        return json.dumps(document, separators=(",", ":"))
    if variant == 6:  # not JSON at all
        return "this is not json"
    # Empty event id.
    document["event_id"] = ""
    return json.dumps(document, separators=(",", ":"))


@dataclass(frozen=True, slots=True)
class _Anchor:
    within_ts_ms: int | None
    beyond_ts_ms: int | None


def _normal_times(
    base: list[Event],
    malformed: set[int],
    late: set[int],
) -> dict[str, list[int]]:
    """Map each entity to the event times of its normal (non-faulty) events.

    Anchors must belong to the event's own entity: the consumer uses a
    per-entity event-time watermark, and all events of one entity share a key
    and therefore a partition.  A newer event of another entity must not be
    allowed to close this entity's window.
    """

    times_by_entity: dict[str, list[int]] = {}
    for index, event in enumerate(base):
        if index not in malformed and index not in late:
            times_by_entity.setdefault(event.entity_id, []).append(event.event_ts_ms)
    return times_by_entity


def _find_anchor(
    normal_times_by_entity: dict[str, list[int]],
    event: Event,
    settings: ReplaySettings,
) -> _Anchor:
    """Find a normal event of the same entity that can safely release a late event.

    * ``within_ts_ms`` is the timestamp of the first same-entity normal event
      whose timestamp is strictly newer than ``event_ts + allowed_lateness``
      but still before the window closes.  Releasing at that timestamp makes
      the event late for this entity's watermark (watermark > event_ts) while
      the window is still open.
    * ``beyond_ts_ms`` is the first same-entity normal event whose timestamp
      closes the window.  Releasing at that timestamp guarantees the event is
      late after the allowance expired.

    Anchors are normal events (not malformed and not delayed), so they are
    published at their own event time and are guaranteed to be visible before
    the delayed event is released.
    """

    normal_times = normal_times_by_entity.get(event.entity_id, [])
    window = assign_window(event.event_ts_ms, settings.window_size_ms)
    closure_ts_ms = window.end_ms + settings.allowed_lateness_ms

    within_ts_ms: int | None = None
    within_position = bisect.bisect_right(
        normal_times, event.event_ts_ms + settings.allowed_lateness_ms
    )
    if within_position < len(normal_times):
        candidate = normal_times[within_position]
        if candidate < closure_ts_ms:
            within_ts_ms = candidate

    beyond_ts_ms: int | None = None
    beyond_position = bisect.bisect_left(normal_times, closure_ts_ms)
    if beyond_position < len(normal_times):
        beyond_ts_ms = normal_times[beyond_position]

    return _Anchor(within_ts_ms=within_ts_ms, beyond_ts_ms=beyond_ts_ms)


def _choose_late_anchors(
    base: list[Event],
    settings: ReplaySettings,
    malformed: set[int],
    late: set[int],
    replacement_pool: list[int],
) -> dict[int, _Anchor]:
    """Replace late events that cannot be anchored, then return their anchors.

    A delayed event must be released at the timestamp of some normal event so
    the required watermark state is deterministic and provable.  In the very
    unlikely case that a randomly chosen event has no such anchor, it is
    swapped for another eligible event.
    """

    attempts = 0
    while True:
        normal_times = _normal_times(base, malformed, late)
        anchors = {
            index: _find_anchor(normal_times, base[index], settings)
            for index in sorted(late)
        }
        unanchored = [
            index
            for index, anchor in anchors.items()
            if anchor.within_ts_ms is None and anchor.beyond_ts_ms is None
        ]
        if not unanchored:
            return anchors
        if not replacement_pool:
            raise ValueError(
                "not enough normal events to anchor all late events; "
                "reduce late_fraction/malformed_fraction or increase horizon"
            )
        for index in unanchored:
            late.remove(index)
        for _ in unanchored:
            late.add(replacement_pool.pop())
        attempts += 1
        if attempts > len(base) + 1:
            raise RuntimeError("could not find anchors for late events")


def build_replay(settings: ReplaySettings) -> ReplayPlan:
    """Build the full deterministic replay stream and its exact fault counts."""

    _validate_settings(settings)
    base = generate_base_events(settings)
    total = len(base)
    if total == 0:
        raise ValueError("the simulator generated no events")

    rng = random.Random(settings.seed + 1)
    malformed_count = _share_count(total, settings.malformed_fraction)
    malformed = (
        set(rng.sample(range(total), malformed_count)) if malformed_count else set()
    )

    eligible = [index for index in range(total) if index not in malformed]
    late_count = _share_count(total, settings.late_fraction)
    if late_count > len(eligible):
        raise ValueError("late_fraction leaves too few eligible events")
    late = set(rng.sample(eligible, late_count)) if late_count else set()
    replacement_pool = [index for index in eligible if index not in late]
    rng.shuffle(replacement_pool)

    anchors: dict[int, _Anchor] = {}
    if late:
        anchors = _choose_late_anchors(
            base, settings, malformed, late, replacement_pool
        )

    # Decide which late events arrive after the window already closed.
    beyond_target = 0
    if late and settings.late_beyond_share > 0.0:
        beyond_target = min(
            len(late), max(1, int(round(len(late) * settings.late_beyond_share)))
        )
    beyond: set[int] = {
        index
        for index in late
        if anchors[index].within_ts_ms is None
    }
    if beyond_target > 0:
        # Prefer events that can be released after closure; events that can
        # only be released while the window is open stay within the allowance.
        for index in sorted(late):
            if len(beyond) >= beyond_target:
                break
            if anchors[index].beyond_ts_ms is not None:
                beyond.add(index)

    if late and settings.late_beyond_share > 0.0 and not beyond:
        raise ValueError(
            "no normal event is available after any window closes; increase "
            "the generation horizon"
        )

    release_ts: dict[int, int] = {}
    for index in late:
        if index in beyond:
            beyond_ts = anchors[index].beyond_ts_ms
            if beyond_ts is None:  # defensive: only-beyond events always have one
                raise RuntimeError("late event has no beyond anchor")
            release_ts[index] = beyond_ts
        else:
            within_ts = anchors[index].within_ts_ms
            if within_ts is None:
                raise RuntimeError("late event has no within-allowance anchor")
            release_ts[index] = within_ts

    records: list[ReplayRecord] = []
    variant_rng = random.Random(settings.seed + 2)
    for index, event in enumerate(base):
        if index in malformed:
            variant = variant_rng.randrange(8)
            records.append(
                ReplayRecord(
                    publish_at_ms=event.event_ts_ms,
                    message_id=event.event_id,
                    key=event.entity_id,
                    payload=_malformed_payload(event, variant),
                    event_ts_ms=event.event_ts_ms,
                    source="malformed",
                )
            )
        elif index in late:
            records.append(
                ReplayRecord(
                    publish_at_ms=release_ts[index],
                    message_id=event.event_id,
                    key=event.entity_id,
                    payload=_valid_payload(event),
                    event_ts_ms=event.event_ts_ms,
                    source=(
                        "late_beyond" if index in beyond else "late_within"
                    ),
                )
            )
        else:
            records.append(
                ReplayRecord(
                    publish_at_ms=event.event_ts_ms,
                    message_id=event.event_id,
                    key=event.entity_id,
                    payload=_valid_payload(event),
                    event_ts_ms=event.event_ts_ms,
                    source="normal",
                )
            )

    # Normal events at the anchor timestamp must be published before any
    # delayed event that is released at that timestamp.  Python's sort is
    # stable, so equal keys keep the base-event order chosen above.
    records.sort(
        key=lambda record: (
            record.publish_at_ms,
            0 if record.source in ("normal", "malformed") else 1,
        )
    )

    late_within = sum(1 for index in late if index not in beyond)
    late_beyond = len(late) - late_within
    stats = ReplayStats(
        total_messages=len(records),
        valid_events=len(records) - len(malformed),
        malformed=len(malformed),
        late=len(late),
        late_within_allowance=late_within,
        late_after_allowance=late_beyond,
        earliest_event_ts_ms=base[0].event_ts_ms,
        latest_event_ts_ms=base[-1].event_ts_ms,
    )
    return ReplayPlan(records=tuple(records), stats=stats)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_replay(
    plan: ReplayPlan,
    settings: ReplaySettings,
    replay_file: Path,
    manifest_file: Path,
    student_id: str,
) -> dict[str, object]:
    """Write the replay JSONL atomically and return its manifest."""

    replay_file.parent.mkdir(parents=True, exist_ok=True)
    manifest_file.parent.mkdir(parents=True, exist_ok=True)

    temporary_replay = replay_file.with_name(replay_file.name + ".tmp")
    with temporary_replay.open("w", encoding="utf-8", newline="\n") as handle:
        for record in plan.records:
            handle.write(
                json.dumps(
                    {
                        "publish_at_ms": record.publish_at_ms,
                        "message_id": record.message_id,
                        "key": record.key,
                        "payload": record.payload,
                    },
                    separators=(",", ":"),
                    ensure_ascii=False,
                )
                + "\n"
            )
    temporary_replay.replace(replay_file)

    manifest: dict[str, object] = {
        "seed": settings.seed,
        "student_id": student_id,
        "start_ts_ms": settings.start_ts_ms,
        "horizon_seconds": settings.horizon_seconds,
        "entities": list(settings.entities),
        "events_per_entity_per_second": settings.events_per_entity_per_second,
        "window_size_seconds": settings.window_size_ms / 1000.0,
        "allowed_lateness_seconds": settings.allowed_lateness_ms / 1000.0,
        "fault_injection": {
            "malformed_fraction": settings.malformed_fraction,
            "late_fraction": settings.late_fraction,
            "late_beyond_share": settings.late_beyond_share,
        },
        "counts": {
            "total_messages": plan.stats.total_messages,
            "valid_events": plan.stats.valid_events,
            "malformed": plan.stats.malformed,
            "late": plan.stats.late,
            "late_within_allowance": plan.stats.late_within_allowance,
            "late_after_allowance": plan.stats.late_after_allowance,
            "earliest_event_ts_ms": plan.stats.earliest_event_ts_ms,
            "latest_event_ts_ms": plan.stats.latest_event_ts_ms,
        },
        "replay_file": replay_file.name,
        "sha256": _sha256(replay_file),
        "format": "jsonl: publish_at_ms,message_id,key,payload",
    }

    temporary_manifest = manifest_file.with_name(manifest_file.name + ".tmp")
    with temporary_manifest.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(manifest, handle, indent=2, sort_keys=True)
        handle.write("\n")
    temporary_manifest.replace(manifest_file)
    return manifest
