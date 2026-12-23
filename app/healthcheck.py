"""Docker healthcheck for the consumer: is its heartbeat file fresh?"""

from __future__ import annotations

import os
import time
from pathlib import Path


def main() -> None:
    path = Path(os.getenv("HEALTHCHECK_FILE", "/tmp/consumer_heartbeat"))
    max_age_seconds = float(os.getenv("HEALTHCHECK_MAX_AGE_SECONDS", "60"))
    try:
        age = time.time() - path.stat().st_mtime
    except FileNotFoundError:
        raise SystemExit(1)
    raise SystemExit(0 if age <= max_age_seconds else 1)


if __name__ == "__main__":
    main()
