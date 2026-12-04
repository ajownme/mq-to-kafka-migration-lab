# Backlog (in priority order)

- [x] **B1. Bring the live stack up and fix what breaks.**
  - [x] Stack cold-starts from scratch (2026-10-30, Docker Desktop / WSL 2): image tags pinned,
        health checks + restart policies, `synchronous_commit=off` (fsync ~565 ms on this disk),
        CDC registered, telemetry JSONL appears. Fixed: modern-service crash on missing DLQ topic,
        bridge zombie after a failed produce (now exits and is restarted), bridge latency measured
        as inter-message gap, consumer not seeing a late-created CDC topic for 5 min.
  - [x] Every injector fault runs and moves its scenario's required signals (`make fault-smoke`,
        `scripts/phase_report.py`). S03 is the exception: see the S03 item under B5.
        Fixed on the way: `read_control()` read per message capped the consumer near 330 msg/s
        (now cached 1 s); legacy app pacing ignored work time (capped ~165 eps); `--n` was passed
        to the wrong parameter for `ramp`; `burst` now triggers the real batch job.
  - [x] Emitters: new read-only `monitor` service (`legacy_write_rate_per_s`, `cdc_source_lag_s`
        via Debezium Jolokia, `db_*`, fact `top_writer`); modern service emits facts
        `consumer_idempotent`, `dlq_error_class`, `dlq_event_age_s`; `record` merges emitted facts.
- [ ] **B2. Run the LLM agent for real.** `make eval-llm`, k >= 5 runs, inspect failures, record
      mean/spread, tokens, latency. Do not edit scenarios to help it.
- [ ] **B3. Modern -> legacy bridge lane** (lighter, fewer event types), with a unit test for the
      echo guard (origin tagging) and a conflict-detection hook.
- [ ] **B4. Scenarios S06-S10** (see `docs/SCENARIOS.md` notes), each with a look-alike where possible.
- [x] **B5. Record real snapshots.** 10 scenarios recorded live (2026-12-03, `scripts/record_live.py`,
      `snapshots-live/`) and scored: rules 0.865 in-sample / 0.363 held-out live vs 0.991 / 0.479
      synthetic. See `docs/RESULTS.md` section 5. Open decisions from what live showed:
  - [ ] **S01 ground truth.** Live, the backlog is consumer lag, not CDC lag. Decide whether
        `required_signals` should name `consumer_group_lag` and whether the synthetic generator should
        follow the live shape. (Changing it after seeing scores must be written up as such.)
  - [ ] **Throttle semantics.** A pinned throttle is not saturation (S10-B live: 0.99 throttle,
        3 queued). Decide whether S03/S10-B ground truth should require queue growth or a
        throughput ceiling rather than throttle alone.
  - [x] **Chunked DLQ replay.** Live S05-A left 7,401 dead letters, over the 5,000 guard cap. The
        executor now replays in chunks of <= 5,000 (budget 4), kill switch re-checked per chunk.
  - [ ] **Repeat runs.** One recording per scenario; record each 3x for spread.
      Earlier live-vs-synthetic notes from B1 (see `docs/ARCHITECTURE.md`, known gaps):
  - [x] **S03 calibrated live (2026-11-18).** Bridge limit 1.0 -> 0.15 CPU and live ramp 50 -> 900
        eps over 1080 s: throttle 0.61 by t=300 s, pinned at 1.0 from 540 s, queue backs up from
        ~960 s (spec onset 960 s). The bridge batches harder under pressure, so it keeps up long
        after it is fully throttled; a 360 eps saturation would have pinned throttle at 1.0 from
        ~200 eps and erased the warning gradient. Synthetic S03 and its ground truth unchanged.
  - [ ] S03 live confounder: the batch job's scheduled 10-min run fires during the ramp (write
        rate spikes at t=420 and 1020 s). Keep it (a realistic look-alike) or pause the schedule
        while recording.
  - [ ] S04: lock signals are intermittent (50 locked rows of 20,000, so the app hits one about
        every 80 s). Decide whether the injector should lock a larger row set.
  - [ ] Facts are static per snapshot and `record` keeps the last emitted value; `top_writer` can
        change over a recording. Record windows that end at the evaluation time, or add
        `--facts-at`.
- [x] **B6. Eval hardening:** noise sweeps and dropped samples (`triage-lab robustness`), held-out
      scenarios (S06, S08, S10), precision penalty for over-citation, `evidence_departed` for lead
      time, per-scenario report (`triage-lab report` -> `results/REPORT.md`).
- [x] **B7. Feedback loop:** `triage-lab report`: root-cause and action accuracy, false-positive
      rate (benign controls), miss rate, coverage, hard fails and a confusion table, split into
      in-sample vs held-out because the labels and the rules agent share an author (labeling bias).
      Not done: time-to-triage (needs a watch mode, B12) and labels from a second person.
- [x] **B8. Graduated-autonomy sandbox** (`executor/`): dead-letter replay behind six guards, audit
      log, kill switch, promote/demote logic, `triage-lab autonomy-demo`. Dry run only: the replay
      itself is not wired to Kafka. See `docs/AUTONOMY.md`.
- [~] **B9. Demo:** `scripts/demo.sh` (replay mode, ~2 min) is built and runs. Not done: the
      recording itself (`asciinema rec -c scripts/demo.sh`) and a live-stack version.
- [x] **B10. CI:** pushed to github.com/ajownme/mq-to-kafka-triage-lab (renamed from strangler-triage-lab, 2026-12-04); CI passes (first run green, 2026-12-03).
- [ ] **B11. Publish:** complete `docs/PUBLISHING-CHECKLIST.md`, pick a license.
- [ ] **B12. Watch mode:** run an agent periodically against live telemetry files, not just snapshots.
