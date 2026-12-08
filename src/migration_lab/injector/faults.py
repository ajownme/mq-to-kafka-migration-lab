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


def stale_lock(hold_s: int = 1800, rows: int = 1000) -> None:             # S04
    """Open a transaction, lock rows, then sit idle: an idle-in-transaction session.
    1,000 of 20,000 rows: the legacy app (5 eps) hits one every ~4 s. With the original 50 rows it
    hit one only every ~80 s, so the lock signals were too intermittent to diagnose (B1)."""
    import psycopg
    with psycopg.connect(LEGACY_DSN, application_name="injector.stale_lock") as db:
        db.execute("SELECT * FROM records WHERE id <= %s FOR UPDATE", (rows,))
        time.sleep(hold_s)


def schema_drift(fraction: float = 0.3) -> None:                          # S06
    """A share of new legacy events ships with an unsupported schema_version; they keep failing
    validation in the modern service until `clear`."""
    set_control(bad_fraction=fraction)


def reverse_reject(fraction: float = 0.3) -> None:                       # S07
    """A share of modern-app updates sets a status the legacy business rule forbids; legacy-sync
    dead-letters them on the reverse lane until `clear`."""
    set_control(bad_status_fraction=fraction)


def conflict(keys: int = 20) -> None:                                      # S09
    """The legacy app and the modern app both concentrate their updates on rec-1..rec-<keys>, so
    the two systems update the same records at nearly the same time, until `clear`."""
    set_control(conflict_keys=keys)


def resync() -> int:
    """Lab reset, not a fault and not something an agent may do: make every modern record match
    the legacy one (version, last writer), so one scenario's divergence (S07, S09) does not leak
    into the next recording. Run it with the modern app stopped and the reverse lane drained
    (record_live.py does). Returns the number of records changed. The modern consumer keeps
    applying batches meanwhile, so the bulk UPDATE can deadlock with it: retry (data-v1.2
    recording, 2026-12-09, a deadlock here stopped the run)."""
    import psycopg
    for attempt in range(5):
        try:
            return _resync()
        except psycopg.errors.DeadlockDetected:
            print(f"resync: deadlock with the consumer, retry {attempt + 1}", flush=True)
            time.sleep(5)
    return _resync()


def _resync() -> int:
    import psycopg
    modern_dsn = os.environ.get("MODERN_DSN_HOST", "postgresql://modern:modern@localhost:5434/modern")
    with psycopg.connect(LEGACY_DSN) as leg, psycopg.connect(modern_dsn) as mod:
        rows = leg.execute("SELECT entity_id, version, origin FROM records").fetchall()
        with mod.cursor() as cur:
            cur.execute("CREATE TEMP TABLE src (entity_id TEXT, version INT, origin TEXT)")
            with cur.copy("COPY src FROM STDIN") as cp:
                for r in rows:
                    cp.write_row(r)
            cur.execute("UPDATE records m SET version = s.version, origin = s.origin, updated_at = now() "
                        "FROM src s WHERE m.entity_id = s.entity_id "
                        "AND (m.version, m.origin) IS DISTINCT FROM (s.version, s.origin) "
                        # a pending outbox event will still reach legacy and converge on its own
                        "AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.event->>'entity_id' = m.entity_id)")
            return cur.rowcount


def stall() -> None:                                                       # S08
    """The modern consumer stops fetching but stays in its group: no errors, lag grows."""
    set_control(stall=True)


def outage(seconds: int = 240, error_class: str = "connection_refused") -> None:   # S05
    set_control(fail=True, fail_class=error_class)
    time.sleep(seconds)
    set_control(fail=False)
