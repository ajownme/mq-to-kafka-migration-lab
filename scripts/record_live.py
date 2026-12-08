"""Record eval-length live snapshots (backlog B5) by replaying each scenario's timeline on the
live stack, then bucketing the telemetry window with `migration-lab record`.

Prereq: stack up (`make apps-up`), CDC registered, `docker` on PATH, run from the repo root.
    python scripts/record_live.py                    # all scenarios, about 3.5 hours
    python scripts/record_live.py S05-A S08          # a subset
    python scripts/record_live.py --out snapshots-live-r2          # a repeat set (data-v1.2)
Writes snapshots-live/<id>.json (same file names as the synthetic set) and a log line per
scenario to snapshots-live/RECORDING.log. Then: python scripts/compare_live.py, and package a dataset
release with python scripts/package_data.py.

Between scenarios it clears faults, deletes the DLQ topic, purges the reverse-lane DLQ, re-syncs the modern DB from legacy (lab reset), restarts the modern service and legacy-sync (so
dead letters and in-process facts from one scenario do not leak into the next), then waits for
the consumer to drain. Timelines follow scenarios/incident-scenarios.yaml (`fault.timeline`);
live parameters differ where B1 calibration required it (see docs/ARCHITECTURE.md).
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

from migration_lab.injector import faults
from migration_lab.telemetry.record import record_snapshot

OUT = Path("snapshots-live")


def telemetry_files() -> list[str]:
    return sorted(str(p) for p in Path("telemetry").glob("*.jsonl"))


def ramp_and_hold(start: int, end: int, seconds: int) -> None:
    faults.ramp(start, end, seconds)
    faults.set_control(events_per_s=end)          # hold the plateau until the scenario clears


# id: (window_s, [(t_s, action)], fact overrides, modern idempotent)
PLANS = {
    "S01":   (1200, [(120, lambda: faults.burst(500_000, 300))], {}, True),
    "S02":   (1200, [(180, lambda: faults.slow_consumer(800)), (1020, faults.clear)], {}, True),
    "S03":   (1500, [(0, lambda: ramp_and_hold(50, 900, 1080))], {}, True),
    "S04":   (1800, [(0, lambda: faults.stale_lock(1790))], {}, True),
    "S05-A": (900, [(120, lambda: faults.outage(240))], {}, True),
    "S05-B": (900, [(120, lambda: faults.outage(240))], {}, False),
    "S06-A": (900, [(120, lambda: faults.schema_drift(0.3))], {}, True),
    "S07":   (900, [(120, lambda: faults.reverse_reject(0.3))], {}, True),
    "S08":   (1200, [(240, faults.stall)], {}, True),
    "S09":   (900, [(120, lambda: faults.conflict(20))], {}, True),
    "S10-A": (1200, [(120, lambda: faults.burst(300_000, 300))], {"maintenance_window": True}, True),
    # 70% of the live bridge's measured ~770 eps capacity (synthetic S10-B uses 70% of 360).
    "S10-B": (1200, [(0, lambda: ramp_and_hold(50, 540, 600))], {}, True),
    # data-v1.2: a real fault under a benign-looking cover (maintenance window, planned batch)
    "S11":   (1200, [(0, lambda: faults.stale_lock(1190)), (120, lambda: faults.burst(300_000, 300))],
              {"maintenance_window": True}, True),
    "S12":   (1200, [(120, lambda: faults.burst(300_000, 300)), (180, lambda: faults.slow_consumer(800)),
                     (1020, faults.clear)], {"maintenance_window": True}, True),
}


def sh(*args: str) -> str:
    return subprocess.run(args, capture_output=True, text=True, check=False).stdout


def last_lag() -> float:
    lines = Path("telemetry/modern.jsonl").read_text().splitlines()
    return json.loads(lines[-1])["signals"].get("consumer_group_lag", 0.0) if lines else 0.0


def reset(idempotent: bool) -> None:
    faults.clear()
    sh("docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
       "--bootstrap-server", "localhost:9092", "--delete", "--topic", "modern.dlq")
    sh("curl", "-s", "-u", "admin:admin", "-H", "Origin: http://localhost",    # reverse-lane DLQ (S07)
       "http://localhost:8161/api/jolokia/exec/org.apache.activemq:type=Broker,brokerName=localhost,"
       "destinationType=Queue,destinationName=DLQ.modern.events/purge")
    env = {"MODERN_IDEMPOTENT": "true" if idempotent else "false"}
    subprocess.run(["docker", "compose", "--profile", "apps", "up", "-d", "--wait",
                    "--force-recreate", "modern-service", "legacy-sync"], env={**os.environ, **env},
                   capture_output=True, check=False)
    # Align the DBs with no reverse-lane event in flight: an event landing in legacy after the
    # re-sync read it would leave that record diverged (it happened once, S09 2026-12-07).
    sh("docker", "compose", "stop", "modern-app")
    time.sleep(40)                                # in-flight events land, CDC catches up
    print(f"resync: {faults.resync()} modern records aligned with legacy", flush=True)
    sh("docker", "compose", "--profile", "apps", "start", "modern-app")
    time.sleep(30)
    for _ in range(120):                          # up to 20 min for the consumer to catch up
        if last_lag() < 100:
            break
        time.sleep(10)
    time.sleep(60)                                # a clean baseline before t=0


def record(sid: str) -> None:
    window, steps, overrides, idempotent = PLANS[sid]
    reset(idempotent)
    t0 = time.time()
    threads = []
    for t_s, action in steps:
        delay = t0 + t_s - time.time()
        if delay > 0:
            time.sleep(delay)
        th = threading.Thread(target=action, daemon=True)
        th.start()
        threads.append(th)
    time.sleep(max(0.0, t0 + window + 10 - time.time()))
    faults.clear()
    snap = record_snapshot(telemetry_files(), sid, overrides, since=t0, until=t0 + window + 10)
    snap.meta.update({"live": True, "recorded_at": time.strftime("%Y-%m-%d %H:%M"),
                      "modern_idempotent": idempotent})
    snap.save(OUT / f"{sid}.json")
    line = f"{time.strftime('%Y-%m-%d %H:%M')} {sid} t0={t0:.0f} window={window}s samples={len(snap.samples)}"
    with (OUT / "RECORDING.log").open("a") as f:
        f.write(line + "\n")
    print(line, flush=True)


def main(argv: list[str]) -> None:
    global OUT
    if "--out" in argv:
        i = argv.index("--out")
        OUT = Path(argv[i + 1])
        argv = argv[:i] + argv[i + 2:]
    OUT.mkdir(exist_ok=True)
    for sid in argv or list(PLANS):
        record(sid)
    reset(True)


if __name__ == "__main__":
    main(sys.argv[1:])
