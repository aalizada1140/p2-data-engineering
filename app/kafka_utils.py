"""Create the topic explicitly and wait until its partitions have leaders."""

from __future__ import annotations

import logging
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

LOGGER = logging.getLogger(__name__)


def ensure_topic(
    bootstrap: str,
    topic: str,
    num_partitions: int,
    replication_factor: int = 1,
    timeout_seconds: float = 60.0,
) -> None:
    """Ensure ``topic`` exists with exactly ``num_partitions`` partitions.

    Both producer and consumer call this, so the pipeline works no matter which
    process starts first.  Topic auto-creation is disabled in docker-compose,
    making the explicit partition count in code the single source of truth.
    """

    deadline = time.monotonic() + timeout_seconds
    admin = AdminClient({"bootstrap.servers": bootstrap})

    while True:
        try:
            metadata = admin.list_topics(timeout=5.0)
        except KafkaException as error:
            if time.monotonic() >= deadline:
                raise
            LOGGER.info("waiting for Kafka at %s: %s", bootstrap, error)
            time.sleep(1.0)
            continue

        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            try:
                futures = admin.create_topics(
                    [
                        NewTopic(
                            topic,
                            num_partitions=num_partitions,
                            replication_factor=replication_factor,
                        )
                    ],
                    request_timeout=15.0,
                )
                for future in futures.values():
                    try:
                        future.result(timeout=15.0)
                        LOGGER.info(
                            "created topic %s with %d partitions",
                            topic,
                            num_partitions,
                        )
                    except KafkaException as error:
                        broker_error = error.args[0] if error.args else None
                        if not (
                            isinstance(broker_error, KafkaError)
                            and broker_error.code()
                            == KafkaError.TOPIC_ALREADY_EXISTS
                        ):
                            LOGGER.warning(
                                "topic creation attempt failed: %s", error
                            )
            except KafkaException as error:
                LOGGER.warning("topic creation attempt failed: %s", error)

            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"topic {topic!r} was not created within the timeout"
                )
            time.sleep(0.5)
            continue

        partitions = topic_metadata.partitions
        if len(partitions) != num_partitions:
            raise RuntimeError(
                f"topic {topic!r} has {len(partitions)} partitions, "
                f"expected {num_partitions}; recreate the topic"
            )
        if any(partition.leader < 0 for partition in partitions.values()):
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"topic {topic!r} has partitions without a leader"
                )
            time.sleep(0.5)
            continue

        LOGGER.info("topic %s is ready with %d partitions", topic, len(partitions))
        return
