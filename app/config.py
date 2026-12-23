"""Environment-driven settings for every process in the pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from app.windowing import parameters_for_student_id

DEFAULT_STUDENT_ID = "M2026200728"
DEFAULT_ENTITIES = ("sensor-001", "sensor-002", "sensor-003", "sensor-004")
DEFAULT_DATABASE_URL = "postgresql://pipeline@postgres:5432/pipeline"


def _env_str(name: str, default: str) -> str:
    value = os.getenv(name)
    return value if value else default


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return default if raw is None or raw == "" else int(raw)


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return default if raw is None or raw == "" else float(raw)


def parse_iso8601_to_ms(value: str) -> int:
    """Parse an ISO-8601 timestamp into epoch milliseconds (UTC if naive)."""

    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


@dataclass(frozen=True, slots=True)
class KafkaSettings:
    bootstrap: str
    topic: str
    partitions: int
    replication_factor: int
    consumer_group: str

    @classmethod
    def from_env(cls) -> "KafkaSettings":
        return cls(
            bootstrap=_env_str("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            topic=_env_str("KAFKA_TOPIC", "events"),
            partitions=_env_int("KAFKA_PARTITIONS", 3),
            replication_factor=_env_int("KAFKA_REPLICATION_FACTOR", 1),
            consumer_group=_env_str("CONSUMER_GROUP", "window-aggregator"),
        )


@dataclass(frozen=True, slots=True)
class WindowSettings:
    """Student-specific parameters required by the project brief."""

    student_id: str
    window_size_ms: int
    allowed_lateness_ms: int

    @classmethod
    def from_env(cls) -> "WindowSettings":
        student_id = _env_str("STUDENT_ID", DEFAULT_STUDENT_ID)
        window_seconds, lateness_seconds = parameters_for_student_id(student_id)
        return cls(
            student_id=student_id,
            window_size_ms=window_seconds * 1000,
            allowed_lateness_ms=lateness_seconds * 1000,
        )


@dataclass(frozen=True, slots=True)
class ProducerSettings:
    kafka: KafkaSettings
    window: WindowSettings
    seed: int
    start_ts_ms: int
    horizon_seconds: int
    entities: tuple[str, ...]
    events_per_entity_per_second: int
    replay_speed: float
    malformed_fraction: float
    late_fraction: float
    late_beyond_share: float
    replay_file: Path
    manifest_file: Path

    @classmethod
    def from_env(cls) -> "ProducerSettings":
        replay_dir = Path(_env_str("REPLAY_DIR", "/data/replay"))
        replay_file = Path(
            _env_str("REPLAY_FILE", str(replay_dir / "events.jsonl"))
        )
        manifest_file = Path(
            _env_str(
                "REPLAY_MANIFEST",
                str(replay_file.with_name("manifest.json")),
            )
        )
        raw_entities = _env_str("ENTITIES", ",".join(DEFAULT_ENTITIES))
        entities = tuple(part.strip() for part in raw_entities.split(",") if part.strip())
        return cls(
            kafka=KafkaSettings.from_env(),
            window=WindowSettings.from_env(),
            seed=_env_int("SEED", 42),
            start_ts_ms=parse_iso8601_to_ms(
                _env_str("GEN_START", "2026-01-01T00:00:00Z")
            ),
            horizon_seconds=_env_int("GENERATE_SECONDS", 3600),
            entities=entities,
            events_per_entity_per_second=_env_int(
                "EVENTS_PER_ENTITY_PER_SECOND", 1
            ),
            replay_speed=_env_float("REPLAY_SPEED", 60.0),
            malformed_fraction=_env_float("MALFORMED_FRACTION", 0.01),
            late_fraction=_env_float("LATE_FRACTION", 0.05),
            late_beyond_share=_env_float("LATE_BEYOND_SHARE", 0.5),
            replay_file=replay_file,
            manifest_file=manifest_file,
        )


@dataclass(frozen=True, slots=True)
class ConsumerSettings:
    database_url: str
    kafka: KafkaSettings
    window: WindowSettings
    batch_size: int
    poll_timeout_seconds: float
    healthcheck_file: Path

    @classmethod
    def from_env(cls) -> "ConsumerSettings":
        return cls(
            database_url=_env_str("DATABASE_URL", DEFAULT_DATABASE_URL),
            kafka=KafkaSettings.from_env(),
            window=WindowSettings.from_env(),
            batch_size=_env_int("BATCH_SIZE", 500),
            poll_timeout_seconds=_env_float("POLL_TIMEOUT_SECONDS", 1.0),
            healthcheck_file=Path(
                _env_str("HEALTHCHECK_FILE", "consumer_heartbeat")
            ),
        )


@dataclass(frozen=True, slots=True)
class VerifySettings:
    database_url: str
    replay_file: Path
    window: WindowSettings
    wait_seconds: float
    poll_interval_seconds: float

    @classmethod
    def from_env(cls) -> "VerifySettings":
        replay_dir = Path(_env_str("REPLAY_DIR", "/data/replay"))
        return cls(
            database_url=_env_str("DATABASE_URL", DEFAULT_DATABASE_URL),
            replay_file=Path(
                _env_str("REPLAY_FILE", str(replay_dir / "events.jsonl"))
            ),
            window=WindowSettings.from_env(),
            wait_seconds=_env_float("VERIFY_WAIT_SECONDS", 0.0),
            poll_interval_seconds=_env_float(
                "VERIFY_POLL_INTERVAL_SECONDS", 2.0
            ),
        )


def database_url_from_env() -> str:
    """DATABASE_URL with a local-development default."""

    return _env_str("DATABASE_URL", DEFAULT_DATABASE_URL)
