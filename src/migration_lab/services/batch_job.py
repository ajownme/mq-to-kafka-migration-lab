"""Stand-in for the heavy scheduled batch job (Quartz in the real world).
Periodically updates a large block of rows in chunks, producing a CDC burst. The injector can
request an extra run through control.json (`batch_request`), which is how S01 is driven live
(run on the live stack, B1)."""
import time

import psycopg

from .common import env, read_control


def run_once(db, rows: int, chunk: int = 1000, duration_s: float = 0.0) -> None:
    """Update `rows` rows in chunks, wrapping over the table; spread over duration_s if given."""
    n = db.execute("SELECT max(id) FROM records").fetchone()[0]
    db.commit()
    pause = duration_s / max(1, rows // chunk)
    for start in range(0, rows, chunk):
        t0, lo = time.time(), start % n
        db.execute("UPDATE records SET version = version + 1, origin = 'legacy', updated_at = now() "
                   "WHERE id > %s AND id <= %s", (lo, lo + chunk))
        db.commit()
        time.sleep(max(0.0, pause - (time.time() - t0)))


def main() -> None:
    db = psycopg.connect(env("LEGACY_DSN"), application_name="legacy.batch_job")
    interval, rows = int(env("BATCH_INTERVAL_S", "600")), int(env("BATCH_ROWS", "5000"))
    next_run = time.time() + interval
    last_request = (read_control().get("batch_request") or {}).get("id")   # ignore stale requests
    while True:
        req = read_control().get("batch_request") or {}
        if req.get("id") is not None and req["id"] != last_request:
            last_request = req["id"]
            run_once(db, int(req["rows"]), duration_s=float(req.get("duration_s", 0)))
        elif time.time() >= next_run:
            run_once(db, rows)
            next_run = time.time() + interval
        time.sleep(1)


if __name__ == "__main__":
    main()
