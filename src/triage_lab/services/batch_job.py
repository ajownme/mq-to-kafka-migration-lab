"""Stand-in for the heavy scheduled batch job (Quartz in the real world).
Periodically updates a large block of rows in chunks, producing a CDC burst.
UNVERIFIED."""
import time

import psycopg

from .common import env


def run_once(db, rows: int, chunk: int = 1000) -> None:
    for start in range(0, rows, chunk):
        db.execute("UPDATE records SET version = version + 1, updated_at = now() "
                   "WHERE id > %s AND id <= %s", (start, start + chunk))
        db.commit()


def main() -> None:
    db = psycopg.connect(env("LEGACY_DSN"))
    interval, rows = int(env("BATCH_INTERVAL_S", "600")), int(env("BATCH_ROWS", "5000"))
    while True:
        time.sleep(interval)
        run_once(db, rows)


if __name__ == "__main__":
    main()
