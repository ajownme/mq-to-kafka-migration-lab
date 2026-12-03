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
| legacy app | updates rows, publishes events to ActiveMQ | runs (verified 2026-10-30); `control.json` rate switch not exercised |
| batch job | periodic large update (CDC burst source) | container starts; first run is after 600 s, never reached in tests: unverified |
| mq-kafka-bridge | ActiveMQ -> Kafka, echo guard on `origin`, **fixed 1 CPU / 512 MB** | legacy->modern lane runs (verified 2026-10-30), survives an ActiveMQ restart; echo guard not exercised; reverse lane planned (B3) |
| Debezium CDC | legacy DB -> Kafka topic `cdc.public.records` (one-way) | runs (verified 2026-10-30): 20,000-row snapshot + live changes |
| modern service | consumes bridge events and CDC, upserts modern DB, DLQs failures | consume + upsert runs (verified 2026-10-30); DLQ path and fault switches not exercised |
| fault injector | host-side CLI + `telemetry/control.json` runtime switches | written, unverified |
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
- `legacy_write_rate_per_s` and `db_*` signals have no live emitter yet (backlog B1). The services currently emit bridge and consumer signals only.
