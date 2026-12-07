# Backlog

IDs are kept from the original combined project. Agent, eval and autonomy items (B2, B6-B8, B12)
moved to [ai-incident-triage-agents](https://github.com/ajownme/ai-incident-triage-agents).

## Done
- [x] **B1. Live stack** on Docker Desktop / WSL 2: ActiveMQ, Kafka (KRaft), Debezium, two Postgres
      databases, the bridge, the modern service, the batch job and a read-only monitor. Pinned
      images, health checks, restart policies. Every taxonomy signal and fact has a live emitter.
- [x] **B4. Scenarios** S01-S06, S08, S10 (with variants), each with a live fault.
- [x] **B5. Live recordings.** All 10 recordable scenarios recorded live (2026-12-03), compared with
      synthetic (`scripts/compare_live.py`). S03 calibrated (bridge 0.15 CPU, 2026-11-18).
      Ground truth corrected after the live run (S01, S03), logged in the AI repo's change log.
- [x] **Data contract + release `data-v1`** (`docs/DATA-CONTRACT.md`, `scripts/package_data.py`).
- [x] **B10. CI** green on GitHub.
- [x] **P1. Delivery-guarantees test** (2026-12-04, `scripts/delivery_test.py`): 20 SIGKILLs of the
      bridge and the modern service under 200 events/s. 59,999 events, 0 lost, 0 out of order,
      0 applied twice. With the guard off, 110 were applied twice.
- [x] **P1b. Broker crashes** (2026-12-04): killing ActiveMQ and Kafka lost 47% of confirmed events
      with non-persistent STOMP sends, and 0 with `persistent:true`. Also: offsets stored after the
      DB write, and an idempotent bridge producer. Kafka needs 47-66 s to serve again after a
      SIGKILL on this disk.
- [x] **B3. Reverse lane** (2026-12-07): modern app with a transactional outbox, bridge reverse
      lane (offset commit after broker receipt), legacy-sync with a version guard, write-conflict
      parking and a reverse DLQ, echo guards on every hop, read-only reconciliation of both DBs.
      S07 and S09 recorded live; released in `data-v1.1`.
- [x] **P1c. Modern-DB crash** (2026-12-07): before the fix, the consumer never reconnected and
      dead-lettered 80% of events. Now it reconnects and retries: 0 dead letters, 0 wrong final
      versions, but 157 applies lost to `synchronous_commit=off` (P1d).
- [x] **P1d. Durable apply** (2026-12-07): batches of up to 500 events in one synchronous-commit
      transaction, offsets stored after it. Modern-DB kills: 0 missing (was 157). 20 process
      kills: still clean.

- [x] **P2. Schema contract** (2026-12-07): file-based registry, JSON Schema 2020-12, immutable
      versions, FULL_TRANSITIVE, consumer-driven reader schemas; `migration-lab contract-check` in
      CI. Flags S06's drift and S07's root cause statically; modern-service validates at runtime
      (docs/EVENT-CONTRACT.md).

- [x] **B13. Reverse-lane correctness** (2026-12-07): inbox dedupe by event_id plus optimistic
      concurrency on `base_version` (schema v2). Fixed a silent lost update: a modern write on a
      stale copy used to be dropped as a redelivery. Reverse-lane crash test, 15 kills: 5,246
      events, 0 lost, 32 conflicts all parked, outbox empty (RESULTS 7a).

- [x] **P3. Observability** (2026-12-07): `e2e_lag_s_p95` (source commit -> modern DB), a
      read-only exporter over the telemetry files, Prometheus and a generated Grafana dashboard
      (`--profile observability`). A 150k-row burst: CDC lag max 1.3 s, end-to-end p95 2.4 -> 4.8 s
      (RESULTS 9).

- [x] **P4. S04 lock-wait magnitude** (2026-12-08): real, and it is the batch job (no
      `lock_timeout`, first chunk always on the locked ids), confirmed live. Fixed `top_writer`
      counting lock-blocked sessions as writers. Found legacy-sync stalling the reverse lane.
- [x] **Crash-test spread** (2026-12-08): 3 runs each, forward and reverse lane: 0 lost in all
      (RESULTS 6e).

## Next
- [ ] **Reverse lane behind a stale lock.** legacy-sync has no `lock_timeout`, so one locked
      legacy row stalls every modern -> legacy event (RESULTS 1, P4). Options: a lock timeout plus
      a per-record retry queue (keeps per-key order, frees the others), or parking with a
      `lock_timeout` error class. Add it to S04's expected signature.
- [ ] **Stale-write prevention / ownership policy.** B13 detects and parks conflicts; avoiding
      them needs a per-record or per-field owner, or modern writes gated on forward-lane lag.
- [ ] **Repeat live runs** (3x per scenario, ~10 h) for spread, then release `data-v1.2` (adds
      `e2e_lag_s_p95`, the corrected `top_writer`, base-version conflicts in S09).
- [ ] **B5 leftovers:**
  - The S03 live confounder: the scheduled batch job fires during the ramp. Keep it, or pause it
    while recording.
  - Facts are static per snapshot (`--facts-at`).
- [ ] **B9. Demo recording** of a live fault: inject, watch the signals move, record.
- [ ] **B11. Publish checklist:** the employer/IP items in `docs/PUBLISHING-CHECKLIST.md` (owner to
      confirm) and a fresh-clone test.
