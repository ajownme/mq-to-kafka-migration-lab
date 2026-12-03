"""Fault injector for the LIVE stack. Every fault has run (B1, scripts/fault_smoke.sh).
Runs on the host (not in a container).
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


def burst(rows: int = 500_000, duration_s: int = 300) -> None:            # S01
    """Ask the real batch job for an oversized run, so DB stats attribute the writes to it."""
    set_control(batch_request={"id": time.time(), "rows": rows, "duration_s": duration_s})


def slow_consumer(ms: int = 800) -> None:                                  # S02
    set_control(extra_latency_ms=ms)


def ramp(start: int = 50, end: int = 900, seconds: int = 1080, step: int = 10) -> None:   # S03
    """Live S03: end=900 because the bridge (0.15 CPU) backs up near 770 eps, around t=915 s."""
    for t in range(0, seconds + 1, step):
        set_control(events_per_s=start + (end - start) * t / seconds)
        time.sleep(step)


def stale_lock(hold_s: int = 1800) -> None:                                # S04
    """Open a transaction, lock rows, then sit idle: an idle-in-transaction session."""
    import psycopg
    with psycopg.connect(LEGACY_DSN, application_name="injector.stale_lock") as db:
        db.execute("SELECT * FROM records WHERE id <= 50 FOR UPDATE")
        time.sleep(hold_s)


def outage(seconds: int = 240, error_class: str = "connection_refused") -> None:   # S05
    set_control(fail=True, fail_class=error_class)
    time.sleep(seconds)
    set_control(fail=False)
