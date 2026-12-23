"""Independent Pandas verification of the PostgreSQL results.

The expected state is recomputed from the replay JSONL file with Pandas.  This
script does not read ``window_results`` to derive expectations and does not
import the pipeline's validation or windowing modules: it re-implements the
small set of rules below so a bug in the consumer logic cannot hide itself.

Rules re-implemented here:

* a valid event has the same required fields and numeric bounds as the brief;
* windows are tumbling, anchored at the Unix epoch;
* the watermark input is the running maximum valid event timestamp **per
  entity** (the Kafka key), in replay order; one entity's progress never
  closes another entity's window;
* a window is closed once ``entity_running_max >= window_end + allowed_lateness``;
* valid events for a closed window belong in ``late_events``, not in
  ``window_results``;
* valid events for an open window belong in ``window_results`` as count, sum
  and average per entity and window.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import time
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import psycopg

from app.config import VerifySettings

LOGGER = logging.getLogger(__name__)

MIN_EVENT_TS_MS = 946_684_800_000
MAX_EVENT_TS_MS = 4_102_444_800_000
MAX_ID_LENGTH = 128

WINDOW_COLUMNS = [
    "entity_id",
    "window_start_ms",
    "window_end_ms",
    "event_count",
    "value_sum",
    "value_avg",
]


@dataclass(frozen=True, slots=True)
class ExpectedState:
    windows: pd.DataFrame
    late_event_ids: frozenset[str]
    dead_letter_payloads: tuple[str, ...]
    total_rows: int
    valid_rows: int
    malformed_rows: int


@dataclass(frozen=True, slots=True)
class DbState:
    windows: pd.DataFrame
    late_event_ids: frozenset[str]
    dead_letter_payloads: tuple[str, ...]


def parse_valid_event(payload: object) -> tuple[str, str, int, float] | None:
    """Return (event_id, entity_id, event_ts_ms, value) or None if invalid."""

    if not isinstance(payload, str):
        return None
    try:
        document = json.loads(payload)
    except (json.JSONDecodeError, RecursionError):
        return None
    if not isinstance(document, dict):
        return None

    event_id = document.get("event_id")
    entity_id = document.get("entity_id")
    event_ts = document.get("event_ts")
    value = document.get("value")

    if not isinstance(event_id, str) or not event_id or len(event_id) > MAX_ID_LENGTH:
        return None
    if not isinstance(entity_id, str) or not entity_id or len(entity_id) > MAX_ID_LENGTH:
        return None
    if isinstance(event_ts, bool) or not isinstance(event_ts, int):
        return None
    if not MIN_EVENT_TS_MS <= event_ts <= MAX_EVENT_TS_MS:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(float(value)):
        return None
    return event_id, entity_id, int(event_ts), float(value)


def load_replay(path: Path) -> pd.DataFrame:
    """Read the replay JSONL with Pandas."""

    frame = pd.read_json(path, lines=True, dtype=False)
    missing = {"publish_at_ms", "key", "payload"} - set(frame.columns)
    if missing:
        raise ValueError(
            f"replay file {path} is missing columns: {sorted(missing)}"
        )
    return frame


def compute_expected(
    frame: pd.DataFrame,
    window_size_ms: int,
    allowed_lateness_ms: int,
) -> ExpectedState:
    """Recompute the expected window, late and dead-letter state with Pandas."""

    if window_size_ms <= 0:
        raise ValueError("window_size_ms must be positive")
    if allowed_lateness_ms < 0:
        raise ValueError("allowed_lateness_ms must not be negative")

    valid_rows: list[tuple[str, str, int, float]] = []
    dead_letter_payloads: list[str] = []
    for record in frame.itertuples(index=False):
        payload = record.payload
        parsed = parse_valid_event(payload)
        if parsed is None:
            dead_letter_payloads.append(
                payload if isinstance(payload, str) else str(payload)
            )
        else:
            valid_rows.append(parsed)

    columns = ["event_id", "entity_id", "event_ts_ms", "value"]
    if not valid_rows:
        return ExpectedState(
            windows=pd.DataFrame(columns=WINDOW_COLUMNS),
            late_event_ids=frozenset(),
            dead_letter_payloads=tuple(dead_letter_payloads),
            total_rows=len(frame),
            valid_rows=0,
            malformed_rows=len(dead_letter_payloads),
        )

    events = pd.DataFrame(valid_rows, columns=columns)
    # The consumer skips a repeated event_id (Kafka retry safety); the replay
    # file itself has unique ids, but keeping this rule makes verification
    # faithful for hand-crafted duplicates too.
    events = events.drop_duplicates(subset=["event_id"], keep="first").reset_index(
        drop=True
    )
    events["event_ts_ms"] = events["event_ts_ms"].astype("int64")
    events["value"] = pd.to_numeric(events["value"], errors="raise").astype("float64")
    events["window_start_ms"] = (
        events["event_ts_ms"] // window_size_ms
    ) * window_size_ms
    events["window_end_ms"] = events["window_start_ms"] + window_size_ms
    events["running_max_event_ts_ms"] = events.groupby("entity_id")[
        "event_ts_ms"
    ].cummax()
    closed = events["running_max_event_ts_ms"] >= (
        events["window_end_ms"] + allowed_lateness_ms
    )

    accepted = events.loc[~closed]
    late = events.loc[closed]

    if accepted.empty:
        windows = pd.DataFrame(columns=WINDOW_COLUMNS)
    else:
        windows = (
            accepted.groupby(
                ["entity_id", "window_start_ms", "window_end_ms"],
                as_index=False,
            )
            .agg(
                event_count=("value", "size"),
                value_sum=("value", "sum"),
                value_avg=("value", "mean"),
            )
            .loc[:, WINDOW_COLUMNS]
            .sort_values(["entity_id", "window_start_ms"])
            .reset_index(drop=True)
        )

    return ExpectedState(
        windows=windows,
        late_event_ids=frozenset(late["event_id"].astype(str)),
        dead_letter_payloads=tuple(dead_letter_payloads),
        total_rows=len(frame),
        valid_rows=len(valid_rows),
        malformed_rows=len(dead_letter_payloads),
    )


def _timestamp_to_ms(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(round(value.timestamp() * 1000))


def fetch_db_state(connection: psycopg.Connection) -> DbState:
    """Read the four tables needed for comparison."""

    window_rows = connection.execute(
        """
        SELECT entity_id, window_start, window_end,
               event_count, value_sum, value_avg
        FROM window_results
        """
    ).fetchall()
    windows = pd.DataFrame(
        [
            {
                "entity_id": row[0],
                "window_start_ms": _timestamp_to_ms(row[1]),
                "window_end_ms": _timestamp_to_ms(row[2]),
                "event_count": int(row[3]),
                "value_sum": float(row[4]),
                "value_avg": float(row[5]),
            }
            for row in window_rows
        ],
        columns=WINDOW_COLUMNS,
    )
    if not windows.empty:
        windows = windows.sort_values(
            ["entity_id", "window_start_ms"]
        ).reset_index(drop=True)

    late_ids = {
        row[0] for row in connection.execute("SELECT event_id FROM late_events")
    }
    dead_letter_payloads = tuple(
        row[0]
        for row in connection.execute(
            """
            SELECT raw_payload
            FROM dead_letters
            ORDER BY topic, partition_no, kafka_offset
            """
        )
    )
    return DbState(
        windows=windows,
        late_event_ids=frozenset(late_ids),
        dead_letter_payloads=dead_letter_payloads,
    )


def compare_states(
    expected: ExpectedState,
    actual: DbState,
    relative_tolerance: float = 1e-9,
    absolute_tolerance: float = 1e-6,
) -> list[str]:
    """Return human-readable mismatches; an empty list means verification passed."""

    failures: list[str] = []

    expected_windows = expected.windows
    actual_windows = actual.windows
    merged = expected_windows.merge(
        actual_windows,
        on=["entity_id", "window_start_ms"],
        how="outer",
        suffixes=("_expected", "_actual"),
        indicator=True,
    )
    for row in merged.to_dict("records"):
        key = f"{row['entity_id']}@{row['window_start_ms']}"
        merge_state = row["_merge"]
        if merge_state == "left_only":
            failures.append(f"window {key} is missing from window_results")
            continue
        if merge_state == "right_only":
            failures.append(f"window {key} is unexpectedly present in window_results")
            continue
        if row["window_end_ms_expected"] != row["window_end_ms_actual"]:
            failures.append(
                f"window {key} has end {row['window_end_ms_actual']}, "
                f"expected {row['window_end_ms_expected']}"
            )
        if int(row["event_count_expected"]) != int(row["event_count_actual"]):
            failures.append(
                f"window {key} has count {row['event_count_actual']}, "
                f"expected {row['event_count_expected']}"
            )
        for column in ("value_sum", "value_avg"):
            expected_value = float(row[f"{column}_expected"])
            actual_value = float(row[f"{column}_actual"])
            if not math.isclose(
                expected_value,
                actual_value,
                rel_tol=relative_tolerance,
                abs_tol=absolute_tolerance,
            ):
                failures.append(
                    f"window {key} has {column} {actual_value}, "
                    f"expected {expected_value}"
                )

    missing_late = expected.late_event_ids - actual.late_event_ids
    extra_late = actual.late_event_ids - expected.late_event_ids
    if missing_late:
        failures.append(
            f"{len(missing_late)} expected late events are missing from "
            f"late_events, e.g. {sorted(missing_late)[:5]}"
        )
    if extra_late:
        failures.append(
            f"{len(extra_late)} unexpected late events are present in "
            f"late_events, e.g. {sorted(extra_late)[:5]}"
        )

    expected_payloads = Counter(expected.dead_letter_payloads)
    actual_payloads = Counter(actual.dead_letter_payloads)
    if expected_payloads != actual_payloads:
        failures.append(
            "dead_letters payloads differ: "
            f"expected {sum(expected_payloads.values())} rows, "
            f"found {sum(actual_payloads.values())} rows"
        )

    return failures


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser(
        description="Verify PostgreSQL results against the replay file with Pandas"
    )
    parser.add_argument(
        "--wait-seconds",
        type=float,
        default=None,
        help="retry until the expected state is present, or fail after this many seconds",
    )
    args = parser.parse_args()

    settings = VerifySettings.from_env()
    wait_seconds = (
        args.wait_seconds
        if args.wait_seconds is not None
        else settings.wait_seconds
    )

    LOGGER.info("loading replay file %s with Pandas", settings.replay_file)
    frame = load_replay(settings.replay_file)
    expected = compute_expected(
        frame,
        settings.window.window_size_ms,
        settings.window.allowed_lateness_ms,
    )
    LOGGER.info(
        "expected state: rows=%d valid=%d malformed=%d windows=%d late=%d",
        expected.total_rows,
        expected.valid_rows,
        expected.malformed_rows,
        len(expected.windows),
        len(expected.late_event_ids),
    )

    deadline = time.monotonic() + max(wait_seconds, 0.0)
    last_failures: list[str] = []
    while True:
        try:
            with psycopg.connect(settings.database_url) as connection:
                actual = fetch_db_state(connection)
            last_failures = compare_states(expected, actual)
        except psycopg.OperationalError as error:
            last_failures = [f"database is not reachable: {error}"]

        if not last_failures:
            LOGGER.info(
                "VERIFICATION PASSED: %d windows, %d late events and "
                "%d dead letters match the Pandas recomputation",
                len(expected.windows),
                len(expected.late_event_ids),
                len(expected.dead_letter_payloads),
            )
            return

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        LOGGER.info(
            "verification not complete yet (%d mismatches); retrying in %.1fs",
            len(last_failures),
            settings.poll_interval_seconds,
        )
        time.sleep(min(settings.poll_interval_seconds, remaining))

    LOGGER.error("VERIFICATION FAILED with %d mismatches", len(last_failures))
    for failure in last_failures[:20]:
        LOGGER.error(" - %s", failure)
    raise SystemExit(1)


if __name__ == "__main__":
    main()
