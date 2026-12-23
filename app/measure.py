"""Print throughput statistics from the consumer's per-batch samples."""

from __future__ import annotations

import argparse
import logging

import psycopg

from app.config import database_url_from_env

LOGGER = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(
        description="Report consumer throughput from consumer_metrics"
    )
    parser.add_argument(
        "--minutes",
        type=float,
        default=30.0,
        help="only include samples from the last N minutes (0 means all samples)",
    )
    args = parser.parse_args()

    with psycopg.connect(database_url_from_env()) as connection:
        if args.minutes > 0:
            row = connection.execute(
                """
                SELECT count(*),
                       COALESCE(sum(batch_records), 0),
                       COALESCE(sum(batch_seconds), 0),
                       COALESCE(
                           percentile_cont(0.5) WITHIN GROUP (
                               ORDER BY records_per_second
                           ),
                           0
                       ),
                       COALESCE(max(records_per_second), 0),
                       min(measured_at),
                       max(measured_at)
                FROM consumer_metrics
                WHERE measured_at >= now() - (%s * interval '1 minute')
                """,
                (args.minutes,),
            ).fetchone()
        else:
            row = connection.execute(
                """
                SELECT count(*),
                       COALESCE(sum(batch_records), 0),
                       COALESCE(sum(batch_seconds), 0),
                       COALESCE(
                           percentile_cont(0.5) WITHIN GROUP (
                               ORDER BY records_per_second
                           ),
                           0
                       ),
                       COALESCE(max(records_per_second), 0),
                       min(measured_at),
                       max(measured_at)
                FROM consumer_metrics
                """
            ).fetchone()

    if row is None or row[0] == 0:
        LOGGER.info("No consumer_metrics samples found.")
        return

    sample_count, total_records, total_seconds, median_rate, max_rate, first, last = row
    total_records = int(total_records)
    total_seconds = float(total_seconds)
    median_rate = float(median_rate)
    max_rate = float(max_rate)
    overall_rate = total_records / total_seconds if total_seconds else 0.0
    LOGGER.info("Samples: %d", sample_count)
    LOGGER.info("Window: %s .. %s", first, last)
    LOGGER.info("Processed records: %d", total_records)
    LOGGER.info("Time spent processing (DB transaction + offset commit): %.3f s", total_seconds)
    LOGGER.info(
        "Throughput: overall=%.1f ev/s, median batch=%.1f ev/s, max batch=%.1f ev/s",
        overall_rate,
        median_rate,
        max_rate,
    )


if __name__ == "__main__":
    main()
