"""Kafka consumer: validate, window, aggregate and commit offsets last.

The order in the main loop is intentional:

1. poll a batch of messages;
2. apply the whole batch in one PostgreSQL transaction (idempotent by design);
3. only then commit the Kafka offsets of that batch;
4. only then record a throughput sample.

If the process dies between 2 and 3, Kafka redelivers the batch.  The sink
recognises every already-applied event, window, late event and dead letter, so
the tables end up exactly as they were.
"""

from __future__ import annotations

import logging
import signal
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, TopicPartition

from app.config import ConsumerSettings
from app.kafka_utils import ensure_topic
from app.repository import KafkaRecord, WindowSink

LOGGER = logging.getLogger(__name__)


def consumer_config(settings: ConsumerSettings) -> dict[str, object]:
    return {
        "bootstrap.servers": settings.kafka.bootstrap,
        "group.id": settings.kafka.consumer_group,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 30_000,
        "max.poll.interval.ms": 300_000,
        "fetch.wait.max.ms": 100,
        "partition.assignment.strategy": "cooperative-sticky",
    }


def _rewind(
    consumer: Consumer,
    first_offsets: dict[tuple[str, int], int],
) -> None:
    for (topic, partition), offset in first_offsets.items():
        consumer.seek(TopicPartition(topic, partition, offset))


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = ConsumerSettings.from_env()
    LOGGER.info(
        "starting consumer: topics=%s group=%s window=%ds lateness=%ds "
        "batch_size=%d",
        settings.kafka.topic,
        settings.kafka.consumer_group,
        settings.window.window_size_ms // 1000,
        settings.window.allowed_lateness_ms // 1000,
        settings.batch_size,
    )

    ensure_topic(
        settings.kafka.bootstrap,
        settings.kafka.topic,
        settings.kafka.partitions,
        settings.kafka.replication_factor,
    )
    sink = WindowSink(
        database_url=settings.database_url,
        window_size_ms=settings.window.window_size_ms,
        allowed_lateness_ms=settings.window.allowed_lateness_ms,
    )
    sink.connect()
    consumer = Consumer(consumer_config(settings))
    consumer.subscribe([settings.kafka.topic])

    heartbeat_file: Path = settings.healthcheck_file
    heartbeat_file.parent.mkdir(parents=True, exist_ok=True)

    running = True

    def request_stop(sign: int, _frame: object) -> None:
        nonlocal running
        running = False
        LOGGER.info("signal %s received; shutting down after current batch", sign)

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    records_total = 0
    batch_number = 0

    try:
        while running:
            messages = consumer.consume(
                num_messages=settings.batch_size,
                timeout=settings.poll_timeout_seconds,
            )
            try:
                heartbeat_file.write_text(
                    f"{time.time()}\n", encoding="utf-8"
                )
            except OSError:
                LOGGER.exception("could not update heartbeat file")

            if not messages:
                continue

            records: list[KafkaRecord] = []
            first_offsets: dict[tuple[str, int], int] = {}
            last_offsets: dict[tuple[str, int], int] = {}

            for message in messages:
                error = message.error()
                if error is not None:
                    if error.code() == KafkaError._PARTITION_EOF:
                        continue
                    LOGGER.warning(
                        "Kafka error on %s[%s]@%s: %s",
                        message.topic(),
                        message.partition(),
                        message.offset(),
                        error,
                    )
                    continue
                payload = message.value()
                if payload is None:
                    payload = b""
                message_id = ""
                for header_key, header_value in message.headers() or []:
                    if header_key == "message_id" and header_value is not None:
                        message_id = header_value.decode("utf-8", errors="replace")
                        break
                if not message_id:
                    # Fallback for messages not produced by our producer: a
                    # Kafka position is stable across consumer retries.
                    message_id = (
                        f"offset:{message.topic()}:"
                        f"{message.partition()}:{message.offset()}"
                    )
                records.append(
                    KafkaRecord(
                        topic=message.topic(),
                        partition=message.partition(),
                        kafka_offset=message.offset(),
                        key=message.key(),
                        payload=payload,
                        message_id=message_id,
                    )
                )
                key = (message.topic(), message.partition())
                first_offsets.setdefault(key, message.offset())
                last_offsets[key] = message.offset()

            if not records:
                continue

            processing_started = time.perf_counter()
            try:
                stats = sink.apply_batch(records)
            except Exception:
                LOGGER.exception(
                    "database batch failed; rewinding the batch for retry"
                )
                try:
                    _rewind(consumer, first_offsets)
                except Exception:
                    LOGGER.exception("rewind after database failure failed")
                    raise
                try:
                    sink.close()
                except Exception:
                    LOGGER.exception("closing failed database connection")
                time.sleep(1.0)
                continue

            commit_offsets = [
                TopicPartition(topic, partition, offset + 1)
                for (topic, partition), offset in last_offsets.items()
            ]
            try:
                # This line is deliberately after the DB transaction commit.
                consumer.commit(offsets=commit_offsets, asynchronous=False)
            except Exception:
                LOGGER.exception(
                    "Kafka offset commit failed; rewinding the batch "
                    "(idempotent replay is safe)"
                )
                try:
                    _rewind(consumer, first_offsets)
                except Exception:
                    LOGGER.exception("rewind after commit failure failed")
                    raise
                time.sleep(1.0)
                continue

            processing_seconds = max(
                time.perf_counter() - processing_started, 1e-9
            )
            records_total += len(records)
            batch_number += 1
            rate = len(records) / processing_seconds
            LOGGER.info(
                "batch=%d records=%d accepted=%d late=%d malformed=%d "
                "duplicates=%d windows=%d dead_letters_inserted=%d "
                "processing_rate=%.1f ev/s total=%d",
                batch_number,
                len(records),
                stats.accepted,
                stats.late,
                stats.malformed,
                stats.duplicates,
                stats.windows_updated,
                stats.dead_letters_inserted,
                rate,
                records_total,
            )

            try:
                sink.record_metric(
                    records_total=records_total,
                    batch_records=len(records),
                    batch_seconds=processing_seconds,
                )
            except Exception:
                LOGGER.exception(
                    "metric insert failed; forcing a reconnect on the next batch"
                )
                try:
                    sink.close()
                except Exception:
                    LOGGER.exception("closing failed database connection")
    finally:
        consumer.close()
        sink.close()
        LOGGER.info(
            "consumer stopped after %d batches and %d Kafka records",
            batch_number,
            records_total,
        )


if __name__ == "__main__":
    main()
