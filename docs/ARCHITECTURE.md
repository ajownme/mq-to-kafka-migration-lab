# Architecture

```mermaid
flowchart LR
  subgraph Legacy
    APP[Legacy app] --> MQ[(ActiveMQ)]
    APP --> LDB[(Legacy DB)]
    BATCH[Batch job] --> LDB
    SYNC[legacy-sync] --> LDB
    SYNC -->|rejected| RDLQ[(Reverse DLQ)]
  end
  subgraph Middle
    BR[mq-kafka-bridge]
    CDC[Debezium CDC]
  end
  subgraph Modern
    K[(Kafka)]
    MS[Modern service]
    MDB[(Modern DB + outbox)]
    MAPP[Modern app] --> MDB
    DLQ[(Dead-letter topic)]
  end
  MQ -->|forward lane: legacy.events| BR --> K
  K -->|reverse lane: modern.events.v1| BR -->|modern.events| SYNC
  LDB --> CDC --> K
  K --> MS --> MDB
  MDB -->|outbox relay| K
  MS -->|failures| DLQ
  FI{{Fault injector}} -.-> BATCH & BR & MS & LDB & MAPP
  MON[[Read-only monitor + reconciliation]] -.-> LDB & MDB & CDC
  MON --> REC[Recorder: snapshots] --> DS[(Incident dataset release)]
  DS -.->|consumed by| AI[AI triage agents repo]
```

## Components
| Component | Role | Status |
|---|---|---|
| legacy app | updates rows, publishes events to ActiveMQ (persistent); 5 s `lock_timeout` | runs (verified 2026-10-30), including the injector's rate ramp |
| batch job | periodic large update (CDC burst source); `burst` triggers an extra run | runs (verified 2026-10-30) |
| mq-kafka-bridge | both lanes, echo guard on `origin` per lane, **fixed 0.15 CPU / 512 MB** (calibrated for S03). Forward: ActiveMQ -> Kafka, MQ ack after Kafka confirms. Reverse: Kafka -> ActiveMQ (persistent), Kafka offset committed after the broker's receipt | forward lane verified 2026-10-30 and crash-tested (RESULTS 6); reverse lane verified 2026-12-07 |
| Debezium CDC | legacy DB -> Kafka topic `cdc.public.records` (one-way) | runs (verified 2026-10-30): 20,000-row snapshot + live changes |
| modern service | consumes bridge events and CDC in batches of up to 500, one durable transaction per batch, offsets after commit; drops CDC echoes of reverse-lane writes; validates bridge events against its registered reader schema; DLQs failed events | verified, crash-tested (RESULTS 6) |
| modern app | modern-side writer, 2 updates/s; record + event in one transaction (**transactional outbox**), relay publishes and deletes only after Kafka confirms | runs (verified 2026-12-07) |
| legacy-sync | reverse-lane sink: dedupes by `event_id` in an inbox table and applies a modern event only if legacy is still at its `base_version` (optimistic concurrency, B13); parks write conflicts (S09, stale-base writes) and business-rule rejections (S07) in the reverse DLQ; a row locked past 200 ms (one retry) parks the event as `lock_timeout` instead of stalling the lane (P5); `migration-lab replay-reverse-dlq` sends parked events back in order | runs (verified 2026-12-07; P5 2026-12-09) |
| monitor | read-only collector (read-only sessions): legacy DB stats, Debezium lag, and a reconciliation of both DBs every 10 s (`records_diverged`, `conflicting_versions`) | runs (verified 2026-10-30; reconciliation 2026-12-07) |
| fault injector | host-side CLI + `telemetry/control.json` runtime switches | every fault has run (`make fault-smoke`); `reverse-reject` and `conflict` added for B3 |
| recorder + dataset | telemetry JSONL -> `Snapshot`; `scripts/record_live.py`, `scripts/package_data.py` | 10 scenarios recorded live (2026-12-03), released as `data-v1`; S07/S09 added in `data-v1.1` |

## Design decisions that matter
- **Bidirectional but asymmetric.** Legacy->modern is the heavy lane (5 events/s plus CDC and batch bursts); modern->legacy is light (2 updates/s). This mirrors strangler-fig migrations, where the modern side takes over writes gradually.
- **No dual writes.** The modern app writes its record and its event in one transaction (outbox); the legacy app's DB write and MQ send are still two steps, as in many real legacy apps, and CDC is the safety net for that side.
- **Echo guards on every hop.** Each lane carries only events from its own side, and the modern consumer drops CDC rows whose current version came from the reverse lane. Without that, every modern write would come back to the modern side through CDC.
- **Conflicts are detected, not resolved.** When both systems write the same version, no guard can pick a winner. legacy-sync counts the conflict and the monitor's reconciliation reports the diverged records; the fix is an ownership policy (S09).
- **Fixed capacity, no autoscaling.** Container CPU/memory limits are hard, so load bursts cause realistic breakage instead of the platform quietly absorbing them.
- **Origin on every event and row** (`origin`, `event_id`, `version`). It drives the echo guards and lets reconciliation tell a write conflict (same version, different writer) from plain lag.
- **Two modes.** *Live*: real containers, telemetry written as JSONL. *Replay*: recorded or synthetic `Snapshot` files, so anyone can work with the incidents in seconds with no infrastructure.
- **Read-only observability.** The monitor and the recorder only read: statistics views, JMX, telemetry files. Whatever consumes the dataset (for example the triage agents) never gets a handle on the systems.
- **Event contracts in CI.** Each event type has registered, immutable schema versions, FULL_TRANSITIVE compatibility and a reader schema per consumer ([EVENT-CONTRACT.md](EVENT-CONTRACT.md)). A producer change that would break a consumer fails the build instead of filling a dead-letter queue.
- **Incidents as a product.** Recorded snapshots are published as a versioned, checksummed dataset ([DATA-CONTRACT.md](DATA-CONTRACT.md)), so consumers depend on a contract, not on this repo's code.

## Telemetry signals
See `taxonomy.telemetry_signals` and `fact_keys` in `scenarios/incident-scenarios.yaml`. Services emit
them via `telemetry/emitter.py`; `migration-lab record` buckets them into a `Snapshot`.

## Known gaps
- Docker Desktop on a slow disk: per-commit fsync measured ~565 ms, so both Postgres containers run with
  `synchronous_commit=off`. Fine for a lab; it means DB timings are not production-like. The
  modern consumer turns synchronous commit back on for its own session and batches its writes,
  because it moves Kafka offsets after a commit (docs/RESULTS.md sections 6c-6d).
- Live faults vs synthetic snapshots (`RAMP_END=1500 make fault-smoke`, 2026-10-30, dev laptop with HDD; short phases, not eval-length recordings):
  - S02: process p95 1.3 -> 803 ms, consumer lag up to 1,554, CDC lag and write rate flat. Close to synthetic.
  - S01: write rate 5 -> 1,603/s, `top_writer` = `legacy.batch_job`, consumer lag up to 8,660.
    CDC lag peaks at 2.7 s (synthetic: ~120 s): Debezium keeps up with this burst. The bridge's send
    latency also spiked (to 3.5 s) while Kafka absorbed the burst, an S03-like signal inside S01.
  - S05: 10.2 errors/s, 1,203 dead letters, facts `connection_refused` + age + idempotent. Close to synthetic.
  - S04: lock wait p95 up to 4,846 ms (the app's 5 s lock timeout), blocker age/idle up to 181 s, but
    intermittent: the app only hits one of the 50 locked rows about every 80 s.
  - S03 at the original 1.0 CPU: **not reproduced**. Ramping to 1,442 eps, throttle peaked at 0.05 and
    send latency p95 at 48 ms; the modern consumer saturated first (lag up to 84,443).
  - S03 after calibration (2026-11-18, bridge 0.15 CPU, ramp 50 -> 900 eps over 1080 s, one run):
    throttle 0.06 -> 0.61 by t=300 s -> 1.0 from 540 s; send p95 ~9 -> ~95 ms (540 s) -> ~200 ms
    (720 s); queue backs up from ~960 s (718 -> 4,336 -> 15,789 by 1080 s), matching the spec's
    onset. Consumer lag stayed under ~1,300 until then, so the bridge now saturates first.
    Step tests: at 0.15 CPU the bridge is fully throttled from ~480 eps but only backs up near
    ~770 eps, because it batches more under pressure. Throttle ratio is a leading signal, not a
    saturation signal.
