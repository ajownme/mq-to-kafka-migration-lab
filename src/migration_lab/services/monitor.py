"""Read-only telemetry collector for the legacy DB and the CDC connector.

Samples pg_stat_activity every second and emits 10 s aggregates:
  legacy_write_rate_per_s     row writes/s on `records` (pg_stat_user_tables counter delta)
  db_lock_wait_ms_p95         p95 over lock waits seen in the window (each wait counted once, at
                              its longest observed duration); 0 if none
  db_blocking_session_age_s   max transaction age of any session that blocked another; 0 if none
  db_blocking_session_idle_s  max time that blocker sat idle in its transaction; 0 if none
  cdc_source_lag_s            Debezium MilliSecondsBehindSource / 1000, read via Jolokia
  records_diverged            reconciliation (B3): records whose version or last writer differs
                              between the legacy and the modern DB, counting only records neither
                              side changed in the last 30 s (so in-flight events are not counted)
and the facts top_writer (the application_name seen running write statements most often over the
last 300 s; sampled, so it measures time spent writing, not row counts) and conflicting_versions
(of the diverged records, how many have the SAME version written by different systems: a write
conflict, S09, which no version guard can resolve).

It only reads statistics views. It is not an agent: agents only ever see Snapshots."""
from __future__ import annotations

import json
import re
import time
import urllib.request
from collections import Counter, deque

from ..telemetry.emitter import Telemetry
from .common import env, p95

ACTIVITY_SQL = """
SELECT pid, application_name, state, wait_event_type, query_start, query,
       extract(epoch FROM now() - query_start) AS query_s,
       extract(epoch FROM now() - xact_start) AS xact_s,
       extract(epoch FROM now() - state_change) AS state_s,
       pg_blocking_pids(pid) AS blockers
FROM pg_stat_activity
WHERE datname = current_database() AND pid <> pg_backend_pid() AND backend_type = 'client backend'
"""
WRITES_SQL = ("SELECT n_tup_ins + n_tup_upd + n_tup_del AS writes FROM pg_stat_user_tables "
               "WHERE relname = 'records'")
CDC_LAG_MBEAN = ("debezium.postgres:type=connector-metrics,context=streaming,server=cdc"
                 "/MilliSecondsBehindSource")
WRITE_STMT = re.compile(r"^\s*(update|insert|delete)\b", re.IGNORECASE)
TOP_WRITER_WINDOW_S = 300
RECONCILE_SQL = ("SELECT entity_id, version, origin, extract(epoch FROM now() - updated_at) AS age_s "
                 "FROM records")
SETTLE_S = 30
READ_ONLY = "-c default_transaction_read_only=on"     # the monitor never writes, by construction


def reconcile(legacy: list[tuple], modern: list[tuple], settle_s: float = SETTLE_S) -> tuple[int, int]:
    """(records_diverged, conflicting_versions) from (entity_id, version, origin, age_s) rows.
    Records missing on the modern side count as diverged once settled on the legacy side."""
    mod = {e: (v, o, a) for e, v, o, a in modern}
    diverged = conflicts = 0
    for e, v, o, a in legacy:
        mv, mo, ma = mod.get(e, (None, None, settle_s))
        if a < settle_s or ma < settle_s or (mv, mo) == (v, o):
            continue
        diverged += 1
        conflicts += mv == v and mo != o
    return diverged, conflicts


def summarize_locks(samples: list[list[dict]]) -> dict:
    """Aggregate one window of pg_stat_activity samples into the db_* signals."""
    waits: dict[tuple, float] = {}           # (pid, query_start) -> longest observed wait, ms
    age = idle = 0.0
    for rows in samples:
        by_pid = {r["pid"]: r for r in rows}
        blockers: set[int] = set()
        for r in rows:
            if r["state"] == "active" and r["wait_event_type"] == "Lock":
                key = (r["pid"], r["query_start"])
                waits[key] = max(waits.get(key, 0.0), float(r["query_s"] or 0) * 1000)
                blockers.update(r["blockers"] or [])
        for pid in blockers:
            b = by_pid.get(pid)
            if b is None:
                continue
            age = max(age, float(b["xact_s"] or 0))
            if b["state"] == "idle in transaction":
                idle = max(idle, float(b["state_s"] or 0))
    return {"db_lock_wait_ms_p95": p95(list(waits.values())),
            "db_blocking_session_age_s": age, "db_blocking_session_idle_s": idle}


def writers(rows: list[dict]) -> list[str]:
    """application_name of every session currently running a write statement. A session waiting
    on a lock is not writing: before P4 it was counted, and in live S04 the batch job, blocked for
    22 min behind the stale lock, became top_writer while it wrote nothing."""
    return [r["application_name"] or "unknown" for r in rows
            if r["state"] == "active" and r.get("wait_event_type") != "Lock"
            and WRITE_STMT.match(r["query"] or "")]


def top_writer(seen: deque, now: float, window_s: float = TOP_WRITER_WINDOW_S) -> str | None:
    """Most frequently sampled writer over the trailing window; `seen` holds (ts, name)."""
    while seen and seen[0][0] < now - window_s:
        seen.popleft()
    counts = Counter(name for _, name in seen)
    return counts.most_common(1)[0][0] if counts else None


def cdc_source_lag_s(base_url: str) -> float | None:
    try:
        with urllib.request.urlopen(f"{base_url}/read/{CDC_LAG_MBEAN}", timeout=2) as r:
            ms = json.load(r).get("value")
    except Exception:  # noqa: BLE001  metrics probe must never crash the monitor
        return None
    return ms / 1000 if isinstance(ms, (int, float)) and ms >= 0 else None


def main() -> None:
    import psycopg
    from psycopg.rows import dict_row

    tel = Telemetry(env("TELEMETRY_PATH", "/telemetry/monitor.jsonl"), "monitor")
    jolokia = env("CONNECT_JOLOKIA", "http://connect:8778/jolokia")
    db = psycopg.connect(env("LEGACY_DSN"), autocommit=True, application_name="monitor",
                         row_factory=dict_row, options=READ_ONLY)
    modern = psycopg.connect(env("MODERN_DSN"), autocommit=True, application_name="monitor",
                             options=READ_ONLY)
    legacy_plain = psycopg.connect(env("LEGACY_DSN"), autocommit=True, application_name="monitor",
                                   options=READ_ONLY)
    seen: deque = deque()
    prev_writes, prev_t = db.execute(WRITES_SQL).fetchone()["writes"], time.time()
    while True:
        samples = []
        for _ in range(10):
            rows = db.execute(ACTIVITY_SQL).fetchall()
            samples.append(rows)
            now = time.time()
            seen.extend((now, name) for name in writers(rows))
            time.sleep(1)
        writes, t = db.execute(WRITES_SQL).fetchone()["writes"], time.time()
        diverged, conflicts = reconcile(legacy_plain.execute(RECONCILE_SQL).fetchall(),
                                        modern.execute(RECONCILE_SQL).fetchall())
        tel.emit(facts={"top_writer": top_writer(seen, t), "conflicting_versions": conflicts},
                 records_diverged=diverged,
                 legacy_write_rate_per_s=(writes - prev_writes) / (t - prev_t),
                 cdc_source_lag_s=cdc_source_lag_s(jolokia), **summarize_locks(samples))
        prev_writes, prev_t = writes, t


if __name__ == "__main__":
    main()
