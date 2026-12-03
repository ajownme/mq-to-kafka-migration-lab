# Architecture

```mermaid
flowchart LR
  subgraph Legacy
    APP[Legacy app] --> MQ[(ActiveMQ)]
    APP --> LDB[(Legacy DB)]
    BATCH[Batch job] --> LDB
  end
  subgraph Middle
    BR[mq-kafka-bridge]
    CDC[Debezium CDC]
  end
  subgraph Modern
    K[(Kafka)]
    MS[Modern service]
    MDB[(Modern DB)]
    DLQ[(Dead-letter topic)]
  end
  MQ -->|heavy lane: legacy to modern| BR --> K
  K -.->|light lane: modern to legacy, planned| BR
  BR -.-> MQ
  LDB --> CDC --> K
  K --> MS --> MDB
  MS -->|failures| DLQ
  FI{{Fault injector}} -.-> BATCH
  FI -.-> BR
  FI -.-> MS
  FI -.-> LDB
  TEL[[Read-only telemetry]]
  BR --> TEL
  MS --> TEL
  LDB --> TEL
  TEL --> TA[Triage agent: tier 2, read-only]
  TA --> EV[Eval harness]
```

## Components
| Component | Role | Status |
|---|---|---|
| legacy app | updates rows, publishes events to ActiveMQ; 5 s `lock_timeout` | runs (verified 2026-10-30), including the injector's rate ramp |
| batch job | periodic large update (CDC burst source); `burst` triggers an extra run | runs (verified 2026-10-30) |
| mq-kafka-bridge | ActiveMQ -> Kafka, echo guard on `origin`, **fixed 1 CPU / 512 MB** | legacy->modern lane runs (verified 2026-10-30), survives an ActiveMQ restart; echo guard not exercised; reverse lane planned (B3) |
| Debezium CDC | legacy DB -> Kafka topic `cdc.public.records` (one-way) | runs (verified 2026-10-30): 20,000-row snapshot + live changes |
| modern service | consumes bridge events and CDC, upserts modern DB, DLQs failures | runs (verified 2026-10-30), including the DLQ path and fault switches |
| monitor | read-only collector: legacy DB stats (`pg_stat_activity`, `pg_stat_user_tables`) and Debezium lag (Jolokia) -> telemetry | runs (verified 2026-10-30) |
| fault injector | host-side CLI + `telemetry/control.json` runtime switches | every fault has run (`make fault-smoke`) |
| triage agent | reads a `Snapshot`, returns a `Diagnosis` | rules/naive tested; LLM untested live |
| eval harness | replays snapshots, scores diagnoses | built, tested |

## Design decisions that matter
- **Bidirectional but asymmetric.** Legacy->modern is the heavy lane (more event types); modern->legacy is light (few event types). This mirrors strangler-fig migrations.
- **Fixed capacity, no autoscaling.** Container CPU/memory limits are hard, so load bursts cause realistic breakage instead of the platform quietly absorbing them.
- **Origin on every event** (`origin`, `event_id`, `version`) from day one. It enables echo-loop prevention and write-conflict triage once both lanes exist.
- **Two modes.** *Live*: real containers, telemetry written as JSONL. *Replay*: recorded or synthetic `Snapshot` files, so reviewers can run the evals in seconds with no infrastructure.
- **Read-only observability.** The agent sees metrics, lag, queue depth, session info and facts. It cannot reach the systems.

## Telemetry signals
See `taxonomy.telemetry_signals` and `fact_keys` in `scenarios/incident-scenarios.yaml`. Services emit
them via `telemetry/emitter.py`; `triage-lab record` buckets them into a `Snapshot`.

## Known gaps
- Docker Desktop on a slow disk: per-commit fsync measured ~565 ms, so both Postgres containers run with
  `synchronous_commit=off`. Fine for a lab; it means DB timings are not production-like.
- Live faults vs synthetic snapshots (`RAMP_END=1500 make fault-smoke`, 2026-10-30, dev laptop with HDD; short phases, not eval-length recordings):
  - S02: process p95 1.3 -> 803 ms, consumer lag up to 1,554, CDC lag and write rate flat. Close to synthetic.
  - S01: write rate 5 -> 1,603/s, `top_writer` = `legacy.batch_job`, consumer lag up to 8,660.
    CDC lag peaks at 2.7 s (synthetic: ~120 s): Debezium keeps up with this burst. The bridge's send
    latency also spiked (to 3.5 s) while Kafka absorbed the burst, an S03-like signal inside S01.
  - S05: 10.2 errors/s, 1,203 dead letters, facts `connection_refused` + age + idempotent. Close to synthetic.
  - S04: lock wait p95 up to 4,846 ms (the app's 5 s lock timeout), blocker age/idle up to 181 s, but
    intermittent: the app only hits one of the 50 locked rows about every 80 s.
  - S03: **not reproduced.** Ramping the legacy app to 1,442 eps, the bridge's CPU throttle peaked at
    0.05 and send latency p95 at 48 ms; the modern consumer saturated first (lag up to 84,443). See B5.
