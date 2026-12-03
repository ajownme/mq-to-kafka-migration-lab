"""Fault injector for the LIVE stack. UNVERIFIED. Runs on the host (not in a container).
Fault switches for services go through telemetry/control.json (read by the services)."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

CONTROL = Path(os.environ.get("CONTROL_PATH", "telemetry/control.json"))
LEGACY_DSN = os.environ.get("LEGACY_DSN_HOST", "postgresql://legacy:legacy@localhost:5433/legacy")


def set_control(**updates) -> None:
    cur = json.loads(CONTROL.read_text()) if CONTROL.exists() else {}
    CONTROL.parent.mkdir(parents=True, exist_ok=True)
    CONTROL.write_text(json.dumps({**cur, **updates}))


def clear() -> None:
    CONTROL.write_text("{}")


def burst(rows: int = 500_000, chunk: int = 5000) -> None:               # S01
    import psycopg
    with psycopg.connect(LEGACY_DSN) as db:
        for start in range(0, rows, chunk):
            db.execute("UPDATE records SET version = version + 1 WHERE id > %s AND id <= %s",
                       (start % 20000, start % 20000 + chunk))
            db.commit()


def slow_consumer(ms: int = 800) -> None:                                  # S02
    set_control(extra_latency_ms=ms)


def ramp(start: int = 50, end: int = 400, seconds: int = 1080, step: int = 10) -> None:   # S03
    for t in range(0, seconds + 1, step):
        set_control(events_per_s=start + (end - start) * t / seconds)
        time.sleep(step)


def stale_lock(hold_s: int = 1800) -> None:                                # S04
    """Open a transaction, lock rows, then sit idle: an idle-in-transaction session."""
    import psycopg
    with psycopg.connect(LEGACY_DSN) as db:
        db.execute("SELECT * FROM records WHERE id <= 50 FOR UPDATE")
        time.sleep(hold_s)


def outage(seconds: int = 240, error_class: str = "connection_refused") -> None:   # S05
    set_control(fail=True, fail_class=error_class)
    time.sleep(seconds)
    set_control(fail=False)
