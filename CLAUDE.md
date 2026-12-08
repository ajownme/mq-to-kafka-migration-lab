# CLAUDE.md: project guide

## What this is
`mq-to-kafka-migration-lab`: a legacy MQ + modern Kafka pipeline (strangler-fig migration) in
Docker, with Debezium CDC, a fault injector, a read-only monitor, and a recorder that turns live
incidents into a versioned dataset. Public portfolio project. The companion repo
`ai-incident-triage-agents` consumes the dataset. Read `README.md`, then `docs/BACKLOG.md`.

## Hard rules (do not break these)
1. **Synthetic only.** Never add real company names, code, schemas, topic names, hostnames or
   numbers. The bridge is called `mq-kafka-bridge`. Keep names generic.
2. **Monitoring is read-only.** The monitor and the recorder read statistics and telemetry; they
   never write to a system under observation.
3. **Do not fit the data to a result.** Live recordings are never edited. If a synthetic model
   disagrees with live, fix the model from the measured data and say so in docs.
4. **Ground truth must be machine-checkable** (signals, tags, taxonomy values). Free text goes in
   `notes`. A ground-truth change means a new dataset release with notes (`docs/DATA-CONTRACT.md`).
5. **Label verified vs unverified.** Anything not actually run must say so in docs.
6. **No unverified claims about results.** Any number in docs must come from a command in the repo.
   Check the full series, not a few sampled points.

## Commands
```
make install | install-all | test | lint | snapshots | dataset
make infra-up | register-cdc | apps-up | down | fault-smoke | record-live   # live stack
migration-lab gen-snapshots | record telemetry/*.jsonl --scenario ID --out FILE
migration-lab contract-check                       # event schemas (registry.yaml); in CI
python -m migration_lab.injector burst|slow-consumer|ramp|stale-lock|outage|schema-drift|reverse-reject|conflict|stall|clear
python scripts/record_live.py [S01 S05-A ...]      # live snapshots, ~3.5 h for all
python scripts/compare_live.py                     # live vs synthetic table
python scripts/delivery_test.py [--targets activemq,kafka --backlog 8 --persistent]   # crash test, ~7 min
python scripts/reverse_crash_test.py              # B13: reverse lane under kills, ~6 min
python scripts/reverse_crash_test.py --crashes 0 --hold-lock 90 --replay   # P5: stale lock, ~9 min
migration-lab replay-reverse-dlq [--classes lock_timeout,write_conflict] [--since TS]   # operator action
python scripts/mq_persistence_probe.py [--persistent]   # does a queued message survive a broker restart
python scripts/package_data.py 1.1                 # dataset release -> dist/
```
Python 3.11+. `pytest -q` must stay green. CI: `.github/workflows/ci.yml`. On Windows without
make, see `docs/SETUP.md`.

## Conventions
- Scenarios: edit `scenarios/incident-scenarios.yaml`, then add a generator in
  `telemetry/synth.py` (deterministic, seeded, noisy baselines, a look-alike confounder where one
  exists) and a live fault in `injector/faults.py`.
- Every event carries `event_id` + `origin` (see `services/common.py: envelope`). Keep it.
- Event schemas live in `src/migration_lab/schemas/`. Never edit a published version: add the
  next one, pin its sha256 in `registry.yaml`, and run `migration-lab contract-check`.
- New signal or fact: add it to the taxonomy first (`test_scenarios.py` enforces this).

## Current focus
`docs/BACKLOG.md`: stale-write prevention, repeat live runs (data-v1.2), the replay divergence. Dashboards:
`--profile observability` (edit `scripts/gen_dashboard.py`, never the generated JSON).
