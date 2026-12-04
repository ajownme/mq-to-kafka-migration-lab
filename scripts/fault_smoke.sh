#!/usr/bin/env bash
# Live smoke test for the fault injector (backlog B1): runs every fault once with short durations
# and waits for the modern consumer to drain between faults, so phases do not contaminate each
# other. This checks that the expected signals move; it does not record eval snapshots (B5).
#
# Prereq: stack up (`make apps-up`), CDC registered, run from the repo root, ~45 min.
#   PY=.venv/bin/python scripts/fault_smoke.sh            # phases -> results/fault-smoke.phases
#   python scripts/phase_report.py results/fault-smoke.phases
# RAMP_END (default 900): the 0.15-CPU bridge backs up near 770 eps, see docs/ARCHITECTURE.md.
set -u
PY="${PY:-python}"
PHASES="${1:-results/fault-smoke.phases}"
RAMP_END="${RAMP_END:-900}"
mkdir -p "$(dirname "$PHASES")"
: > "$PHASES"

inj() { "$PY" -m migration_lab.injector "$@"; }
phase() { echo "$(date +%s) $1" >> "$PHASES"; echo "[$(date +%T)] $1"; }
lag() {
  tail -n 1 telemetry/modern.jsonl | "$PY" -c \
    "import sys, json; print(int(json.loads(sys.stdin.read())['signals']['consumer_group_lag']))"
}
drain() {   # up to 20 min for the consumer to catch up
  for _ in $(seq 1 120); do
    l=$(lag); [ "$l" -lt 100 ] && { echo "  drained (lag $l)"; return; }; sleep 10
  done
  echo "  WARNING: consumer still lagging ($l), next phase is contaminated"
}

inj clear; drain
phase baseline;     sleep 120
phase S02_slow;     inj slow-consumer --n 800; sleep 180
phase S02_recover;  inj clear; sleep 60; drain
phase S01_burst;    inj burst; sleep 300                   # batch job: 500k rows over 300 s
phase S01_recover;  sleep 120; drain
phase S05_outage;   inj outage --n 120                     # blocks for the outage
phase S05_recover;  sleep 120; drain
phase S04_lock;     inj stale-lock --n 240                 # blocks while holding the lock
phase S04_recover;  sleep 60; drain
phase S03_ramp;     "$PY" -c "from migration_lab.injector import faults; faults.ramp(50, $RAMP_END, 300)"
phase S03_recover;  inj clear; sleep 120
phase end
