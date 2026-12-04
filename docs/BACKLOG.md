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

## Next
- [ ] **P1. Delivery-guarantees test.** Under load, kill and restart the bridge and the modern
      service repeatedly (e.g. 20 times), then count end to end: events published vs applied,
      duplicates, and per-key ordering. Target: a measured "0 lost, 0 double-applied, order kept
      per key across N crashes", or an honest report of what breaks. Needs a per-event audit (the
      `event_id` already on every event) and a reconciliation script.
- [ ] **B3. Reverse lane (modern -> legacy)** through the bridge, plus S07 (reverse-lane failure)
      and S09 (write conflict from near-simultaneous updates on both sides). Add a reconciliation
      check that both databases agree. This is the core of running two systems side by side.
- [ ] **P2. Schema contract.** Versioned event schemas (JSON Schema or Avro) with a compatibility
      check in CI. S06 (schema drift) then becomes a contract violation the pipeline can catch.
- [ ] **P3. Observability.** Prometheus + Grafana for the signals the monitor emits. Include an
      end-to-end lag panel (source commit to consumer apply). S01 showed CDC lag alone hides
      incidents.
- [ ] **P4. Resolve the S04 lock-wait magnitude** (live p95 451 s against a 5 s lock timeout;
      docs/RESULTS.md section 1): check which sessions the monitor counts.
- [ ] **Repeat live runs** (3x per scenario) for spread, then release `data-v1.1`.
- [ ] **B5 leftovers:**
  - The S03 live confounder: the scheduled batch job fires during the ramp. Keep it, or pause it
    while recording.
  - Facts are static per snapshot (`--facts-at`).
- [ ] **B9. Demo recording** of a live fault: inject, watch the signals move, record.
- [ ] **B11. Publish checklist:** the employer/IP items in `docs/PUBLISHING-CHECKLIST.md` (owner to
      confirm) and a fresh-clone test.
