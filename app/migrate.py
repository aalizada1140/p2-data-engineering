"""Apply SQL migrations in filename order, recording each one exactly once."""

from __future__ import annotations

import logging
import time
from pathlib import Path

import psycopg

from app.config import database_url_from_env

LOGGER = logging.getLogger(__name__)
MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"


def apply_migrations(database_url: str, migrations_dir: Path = MIGRATIONS_DIR) -> list[str]:
    """Apply every not-yet-applied migration and return their filenames."""

    applied_now: list[str] = []
    migration_files = sorted(migrations_dir.glob("*.sql"))
    if not migration_files:
        raise FileNotFoundError(f"no .sql migrations found in {migrations_dir}")

    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version TEXT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
        applied = {
            row[0]
            for row in connection.execute("SELECT version FROM schema_migrations")
        }
        for path in migration_files:
            if path.name in applied:
                continue
            LOGGER.info("applying migration %s", path.name)
            sql = path.read_text(encoding="utf-8")
            with connection.transaction():
                connection.execute(sql)
                connection.execute(
                    "INSERT INTO schema_migrations (version) VALUES (%s)",
                    (path.name,),
                )
            applied_now.append(path.name)

    return applied_now


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    database_url = database_url_from_env()
    last_error: Exception | None = None
    for attempt in range(1, 31):
        try:
            applied = apply_migrations(database_url)
            LOGGER.info(
                "database is up to date; applied this run: %s",
                ", ".join(applied) if applied else "none",
            )
            return
        except psycopg.OperationalError as error:
            last_error = error
            LOGGER.warning(
                "database not ready (attempt %d/30): %s", attempt, error
            )
            time.sleep(2)
    raise RuntimeError("could not apply migrations") from last_error


if __name__ == "__main__":
    main()
