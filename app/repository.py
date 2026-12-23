"""PostgreSQL sink for the event consumer.

The batch transaction is the heart of the delivery guarantee:

* valid events are inserted with ``ON CONFLICT DO NOTHING`` keyed by event_id;
* a window aggregate is always recomputed in Python from the persisted events
  and upserted as a complete value, never incremented;
* malformed messages are keyed by the stable source ``message_id`` Kafka
  header (falling back to the Kafka position), and after-the-fact late events
  by event_id;
* each entity's event-time watermark (the max event time seen for that key) is
  persisted in the same transaction.

Therefore re-running a batch after a crash can only reproduce the same rows.
The consumer commits its Kafka offsets only after this transaction commits.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Sequence

import psycopg

from app.events import Event
from app.validation import payload_text, validate_payload
from app.windowing import (
    aggregate_values,
    assign_window,
    is_window_closed,
    watermark_ms,
)

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class KafkaRecord:
    """The Kafka metadata and bytes needed to process one message."""

    topic: str
    partition: int
    kafka_offset: int
    key: bytes | None
    payload: bytes
    message_id: str


@dataclass(slots=True)
class BatchStats:
    records: int = 0
    accepted: int = 0
    late: int = 0
    malformed: int = 0
    duplicates: int = 0
    windows_updated: int = 0
    dead_letters_inserted: int = 0


def _to_timestamp(epoch_ms: int) -> datetime:
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc)


def _to_ms(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(round(value.timestamp() * 1000.0))


@dataclass(frozen=True, slots=True)
class _ValidatedRecord:
    record: KafkaRecord
    event: Event | None
    reasons: tuple[str, ...]


class WindowSink:
    """Idempotent batch writer for events, windows, late events and dead letters."""

    def __init__(
        self,
        database_url: str,
        window_size_ms: int,
        allowed_lateness_ms: int,
    ) -> None:
        self._database_url = database_url
        self._window_size_ms = window_size_ms
        self._allowed_lateness_ms = allowed_lateness_ms
        self._connection: psycopg.Connection | None = None

    def connect(self) -> None:
        if self._connection is None:
            self._connection = psycopg.connect(
                self._database_url,
                autocommit=False,
            )

    def close(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def _require_connection(self) -> psycopg.Connection:
        if self._connection is None:
            self.connect()
        assert self._connection is not None
        return self._connection

    def apply_batch(self, records: Sequence[KafkaRecord]) -> BatchStats:
        """Apply a batch atomically.  Raises if the transaction cannot commit."""

        stats = BatchStats(records=len(records))
        if not records:
            return stats

        connection = self._require_connection()
        validated = [
            _ValidatedRecord(
                record=record,
                event=result.event,
                reasons=result.reasons,
            )
            for record in records
            for result in (validate_payload(record.payload),)
        ]
        valid_ids = sorted(
            {item.event.event_id for item in validated if item.event is not None}
        )

        with connection.transaction():
            entity_ids = sorted(
                {item.event.entity_id for item in validated if item.event is not None}
            )
            max_event_ts_by_entity: dict[str, int] = {}
            if entity_ids:
                watermark_rows = connection.execute(
                    """
                    SELECT entity_id, max_event_ts
                    FROM watermark_state
                    WHERE entity_id = ANY(%s)
                    FOR UPDATE
                    """,
                    (entity_ids,),
                ).fetchall()
                max_event_ts_by_entity = {
                    row[0]: _to_ms(row[1]) for row in watermark_rows
                }

            existing_ids: set[str] = set()
            if valid_ids:
                rows = connection.execute(
                    """
                    SELECT event_id FROM events WHERE event_id = ANY(%s)
                    UNION
                    SELECT event_id FROM late_events WHERE event_id = ANY(%s)
                    """,
                    (valid_ids, valid_ids),
                ).fetchall()
                existing_ids = {row[0] for row in rows}

            seen_in_batch: set[str] = set()
            affected_windows: set[tuple[str, int, int]] = set()

            for item in validated:
                if item.event is None:
                    stats.malformed += 1
                    inserted = connection.execute(
                        """
                        INSERT INTO dead_letters (
                            message_id, topic, partition_no, kafka_offset,
                            raw_payload, reason
                        )
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (message_id) DO NOTHING
                        RETURNING id
                        """,
                        (
                            item.record.message_id,
                            item.record.topic,
                            item.record.partition,
                            item.record.kafka_offset,
                            payload_text(item.record.payload),
                            ";".join(item.reasons),
                        ),
                    ).fetchone()
                    if inserted is not None:
                        stats.dead_letters_inserted += 1
                    continue

                event = item.event

                # A retry after a DB commit but before the Kafka offset commit
                # must not turn an already accepted event into a late event.
                if event.event_id in existing_ids or event.event_id in seen_in_batch:
                    stats.duplicates += 1
                    previous_max = max_event_ts_by_entity.get(event.entity_id)
                    if previous_max is None or event.event_ts_ms > previous_max:
                        max_event_ts_by_entity[event.entity_id] = event.event_ts_ms
                    continue

                previous_max = max_event_ts_by_entity.get(event.entity_id)
                new_max_event_ts_ms = (
                    event.event_ts_ms
                    if previous_max is None
                    else max(previous_max, event.event_ts_ms)
                )
                window = assign_window(
                    event.event_ts_ms, self._window_size_ms
                )

                if is_window_closed(
                    window,
                    new_max_event_ts_ms,
                    self._allowed_lateness_ms,
                ):
                    inserted = connection.execute(
                        """
                        INSERT INTO late_events (
                            event_id, entity_id, event_ts, value,
                            window_start, window_end,
                            arrival_max_event_ts, watermark_at_arrival, reason
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING event_id
                        """,
                        (
                            event.event_id,
                            event.entity_id,
                            _to_timestamp(event.event_ts_ms),
                            event.value,
                            _to_timestamp(window.start_ms),
                            _to_timestamp(window.end_ms),
                            _to_timestamp(new_max_event_ts_ms),
                            _to_timestamp(
                                watermark_ms(
                                    new_max_event_ts_ms,
                                    self._allowed_lateness_ms,
                                )
                            ),
                            "window_closed_at_arrival",
                        ),
                    ).fetchone()
                    if inserted is None:
                        stats.duplicates += 1
                    else:
                        stats.late += 1
                else:
                    inserted = connection.execute(
                        """
                        INSERT INTO events (event_id, entity_id, event_ts, value)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING event_id
                        """,
                        (
                            event.event_id,
                            event.entity_id,
                            _to_timestamp(event.event_ts_ms),
                            event.value,
                        ),
                    ).fetchone()
                    if inserted is None:
                        stats.duplicates += 1
                    else:
                        stats.accepted += 1
                        affected_windows.add(
                            (event.entity_id, window.start_ms, window.end_ms)
                        )

                if previous_max is None or new_max_event_ts_ms > previous_max:
                    max_event_ts_by_entity[event.entity_id] = new_max_event_ts_ms
                seen_in_batch.add(event.event_id)

            self._refresh_windows(
                connection,
                stats,
                affected_windows,
            )

            for entity_id, max_ts_ms in max_event_ts_by_entity.items():
                connection.execute(
                    """
                    INSERT INTO watermark_state (entity_id, max_event_ts)
                    VALUES (%s, %s)
                    ON CONFLICT (entity_id) DO UPDATE SET
                        max_event_ts = GREATEST(
                            watermark_state.max_event_ts,
                            EXCLUDED.max_event_ts
                        ),
                        updated_at = now()
                    """,
                    (entity_id, _to_timestamp(max_ts_ms)),
                )

        return stats

    def _refresh_windows(
        self,
        connection: psycopg.Connection,
        stats: BatchStats,
        affected_windows: set[tuple[str, int, int]],
    ) -> None:
        """Recompute complete aggregates for every window touched by a batch."""

        if not affected_windows:
            return

        entity_ids = sorted({entity for entity, _, _ in affected_windows})
        min_start_ms = min(start for _, start, _ in affected_windows)
        max_end_ms = max(end for _, _, end in affected_windows)

        rows = connection.execute(
            """
            SELECT entity_id, event_ts, value
            FROM events
            WHERE entity_id = ANY(%s)
              AND event_ts >= %s
              AND event_ts < %s
            """,
            (
                entity_ids,
                _to_timestamp(min_start_ms),
                _to_timestamp(max_end_ms),
            ),
        ).fetchall()

        affected_keys = {
            (entity, start) for entity, start, _ in affected_windows
        }
        values_by_window: dict[tuple[str, int], list[float]] = defaultdict(list)
        for entity_id, event_ts, value in rows:
            event_ts_ms = _to_ms(event_ts)
            window = assign_window(event_ts_ms, self._window_size_ms)
            key = (entity_id, window.start_ms)
            if key in affected_keys:
                values_by_window[key].append(float(value))

        for entity_id, start_ms, end_ms in sorted(affected_windows):
            values = values_by_window.get((entity_id, start_ms), [])
            if not values:
                # Should be impossible: a window is only added after an event
                # for that window was inserted successfully.
                continue
            aggregate = aggregate_values(values)
            connection.execute(
                """
                INSERT INTO window_results (
                    entity_id, window_start, window_end,
                    event_count, value_sum, value_avg
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (entity_id, window_start) DO UPDATE SET
                    window_end = EXCLUDED.window_end,
                    event_count = EXCLUDED.event_count,
                    value_sum = EXCLUDED.value_sum,
                    value_avg = EXCLUDED.value_avg,
                    updated_at = now()
                """,
                (
                    entity_id,
                    _to_timestamp(start_ms),
                    _to_timestamp(end_ms),
                    aggregate.event_count,
                    aggregate.value_sum,
                    aggregate.value_avg,
                ),
            )
            stats.windows_updated += 1

    def record_metric(
        self,
        records_total: int,
        batch_records: int,
        batch_seconds: float,
    ) -> None:
        """Persist one throughput sample without failing the consumer."""

        if batch_records <= 0 or batch_seconds <= 0:
            return
        connection = self._require_connection()
        with connection.transaction():
            connection.execute(
                """
                INSERT INTO consumer_metrics (
                    records_total, batch_records,
                    batch_seconds, records_per_second
                )
                VALUES (%s, %s, %s, %s)
                """,
                (
                    records_total,
                    batch_records,
                    batch_seconds,
                    batch_records / batch_seconds,
                ),
            )
