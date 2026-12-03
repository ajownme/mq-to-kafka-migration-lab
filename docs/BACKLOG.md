# Backlog (in priority order)

- [ ] **B1. Bring the live stack up and fix what breaks.**
  - [x] Stack cold-starts from scratch (2026-10-30, Docker Desktop / WSL 2): image tags pinned,
        health checks + restart policies, `synchronous_commit=off` (fsync ~565 ms on this disk),
        CDC registered, telemetry JSONL appears. Fixed: modern-service crash on missing DLQ topic,
        bridge zombie after a failed produce (now exits and is restarted), bridge latency measured
        as inter-message gap, consumer not seeing a late-created CDC topic for 5 min.
  - [ ] Run each injector fault (`burst`, `slow-consumer`, `ramp`, `stale-lock`, `outage`) once and
        confirm the expected signals move. Exercise the batch job (first run is after 600 s).
  - [ ] Add emitters for `legacy_write_rate_per_s` and the `db_*` signals (query
        `pg_stat_activity` / `pg_locks`), and `facts` such as `top_writer` and `dlq_error_class`.
- [ ] **B2. Run the LLM agent for real.** `make eval-llm`, k >= 5 runs, inspect failures, record
      mean/spread, tokens, latency. Do not edit scenarios to help it.
- [ ] **B3. Modern -> legacy bridge lane** (lighter, fewer event types), with a unit test for the
      echo guard (origin tagging) and a conflict-detection hook.
- [ ] **B4. Scenarios S06-S10** (see `docs/SCENARIOS.md` notes), each with a look-alike where possible.
- [ ] **B5. Record real snapshots** from live runs of S01-S05 and add them next to the synthetic ones.
- [ ] **B6. Eval hardening:** noise sweeps, dropped samples, held-out scenarios, precision penalty
      for over-citation, per-scenario report (`results/REPORT.md`).
- [ ] **B7. Feedback loop:** labels table + metrics aggregation (accuracy, false-positive rate,
      coverage, time-to-triage). Check labeling bias.
- [ ] **B8. Graduated-autonomy sandbox** (`executor/`): dead-letter replay behind guards, audit log,
      kill switch, promote/demote logic. See `docs/AUTONOMY.md`.
- [ ] **B9. Demo:** short terminal recording of inject -> diagnose -> score.
- [ ] **B10. CI:** push to GitHub, confirm `.github/workflows/ci.yml` passes (never run).
- [ ] **B11. Publish:** complete `docs/PUBLISHING-CHECKLIST.md`, pick a license.
- [ ] **B12. Watch mode:** run an agent periodically against live telemetry files, not just snapshots.
