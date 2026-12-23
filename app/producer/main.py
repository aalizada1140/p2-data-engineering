"""Generate the deterministic replay file, then publish it to Kafka."""

from __future__ import annotations

import logging
import signal
import time

from confluent_kafka import Producer

from app.config import ProducerSettings
from app.generator import ReplaySettings, build_replay, write_replay
from app.kafka_utils import ensure_topic

LOGGER = logging.getLogger(__name__)


def replay_settings(settings: ProducerSettings) -> ReplaySettings:
    return ReplaySettings(
        seed=settings.seed,
        start_ts_ms=settings.start_ts_ms,
        horizon_seconds=settings.horizon_seconds,
        entities=settings.entities,
        events_per_entity_per_second=settings.events_per_entity_per_second,
        window_size_ms=settings.window.window_size_ms,
        allowed_lateness_ms=settings.window.allowed_lateness_ms,
        malformed_fraction=settings.malformed_fraction,
        late_fraction=settings.late_fraction,
        late_beyond_share=settings.late_beyond_share,
    )


def producer_config(settings: ProducerSettings) -> dict[str, object]:
    return {
        "bootstrap.servers": settings.kafka.bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 0,
        "message.timeout.ms": 300_000,
    }


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = ProducerSettings.from_env()
    generation = replay_settings(settings)

    LOGGER.info(
        "generating deterministic replay: seed=%d window=%ds lateness=%ds "
        "horizon=%ds entities=%d",
        settings.seed,
        generation.window_size_ms // 1000,
        generation.allowed_lateness_ms // 1000,
        generation.horizon_seconds,
        len(generation.entities),
    )
    plan = build_replay(generation)
    manifest = write_replay(
        plan,
        generation,
        settings.replay_file,
        settings.manifest_file,
        settings.window.student_id,
    )
    LOGGER.info(
        "replay saved to %s: total=%d valid=%d malformed=%d late=%d "
        "(within_allowance=%d, after_allowance=%d)",
        settings.replay_file,
        plan.stats.total_messages,
        plan.stats.valid_events,
        plan.stats.malformed,
        plan.stats.late,
        plan.stats.late_within_allowance,
        plan.stats.late_after_allowance,
    )
    LOGGER.info(
        "manifest written to %s with sha256=%s",
        settings.manifest_file,
        manifest["sha256"],
    )

    ensure_topic(
        settings.kafka.bootstrap,
        settings.kafka.topic,
        settings.kafka.partitions,
        settings.kafka.replication_factor,
    )

    stop_requested = False

    def request_stop(sign: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True
        LOGGER.info("signal %s received; finishing current produce calls", sign)

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    producer = Producer(producer_config(settings))
    delivered = 0
    delivery_errors: list[str] = []

    def on_delivery(error: object, message: object) -> None:
        nonlocal delivered
        if error is not None:
            delivery_errors.append(str(error))
            LOGGER.error("delivery failed: %s", error)
            return
        delivered += 1

    started = time.monotonic()
    first_publish_at_ms = plan.records[0].publish_at_ms if plan.records else 0
    paused = settings.replay_speed <= 0.0

    for index, record in enumerate(plan.records):
        if stop_requested:
            break
        if not paused:
            due_seconds = (
                (record.publish_at_ms - first_publish_at_ms)
                / 1000.0
                / settings.replay_speed
            )
            delay = due_seconds - (time.monotonic() - started)
            if delay > 0:
                time.sleep(delay)
        while True:
            try:
                producer.produce(
                    settings.kafka.topic,
                    key=record.key.encode("utf-8"),
                    value=record.payload.encode("utf-8"),
                    headers=[("message_id", record.message_id.encode("utf-8"))],
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0.0)
        if (index + 1) % 5_000 == 0:
            LOGGER.info("queued %d/%d messages", index + 1, len(plan.records))

    remaining = producer.flush(120.0)
    if remaining:
        raise RuntimeError(f"producer flush left {remaining} undelivered messages")
    if delivery_errors:
        raise RuntimeError(f"{len(delivery_errors)} messages failed delivery")

    elapsed = time.monotonic() - started
    LOGGER.info(
        "published %d messages to topic %s in %.2f s (%.1f messages/s wall clock)",
        delivered,
        settings.kafka.topic,
        elapsed,
        delivered / elapsed if elapsed > 0 else 0.0,
    )


if __name__ == "__main__":
    main()
